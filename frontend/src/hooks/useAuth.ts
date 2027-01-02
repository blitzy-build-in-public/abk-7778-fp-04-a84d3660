/**
 * The dashboard's session state machine (plan 0.4.5, 0.4.7, 0.7.1).
 *
 * This module owns three things every other screen asks for: which user is
 * signed in, what that user may do, and when the access token is replaced. The
 * store is module-scoped — a plain state object plus a listener set, read
 * through React's own `useSyncExternalStore` — because the session outlives
 * every screen and plan 0.9.2 rules out a state-management library, a context
 * and a provider.
 *
 * The access token is a module-scoped `let` and nothing else: it is never
 * written to `localStorage`, `sessionStorage`, a cookie, `window`, a URL or
 * the exported state (plan 0.4.5, 0.4.7). `api/client.ts` borrows it through
 * the bridge installed below, and the refresh credential is an HttpOnly cookie
 * this module never reads.
 *
 * The one item this module does store is the non-secret session-presence hint
 * in `localStorage` (`SESSION_HINT_STORAGE_KEY`): a locally computed expiry
 * instant, and no token, secret, session id, user id or server-supplied value
 * of any kind. It exists for one reason. The refresh credential is HttpOnly, so
 * no script can see whether the browser still holds one, and the only question
 * that answers it — `POST /auth/refresh` — is answered `401` when it does not.
 * Chrome records every non-2xx response as a console error line that JavaScript
 * cannot suppress, so a signed-out page load would log one on every load before
 * the sign-in screen appears. The hint therefore gates that probe, and only that
 * probe: nothing else in the module reads it. A hint that is absent, unparsable
 * or past its expiry means "nothing to restore", and every refusal clears it so
 * the next load stays quiet too.
 */
import { useEffect, useMemo, useSyncExternalStore } from 'react';

import { ApiRequestError, request, setAuthBridge } from '../api/client';
import type { AuthBridge } from '../api/client';
import type { AuthUser, LoginResponse, Role } from '../api/types';

/** Where the session stands: not yet resolved, no session, or signed in. */
export type AuthStatus = 'unknown' | 'anonymous' | 'authenticated';

/**
 * The session as screens see it. It carries no token and no refresh token: the
 * access token never leaves module scope, and `expiresAt` is only the moment
 * the client expects the token to be replaced.
 */
export interface AuthState {
  status: AuthStatus;
  user: AuthUser | null;
  /** Absolute ms epoch of the access token's expiry, or `null` with no token. */
  expiresAt: number | null;
  /** Human-readable, for a banner; never a token, a payload or a URL. */
  lastError: string | null;
}

/** The session state plus the actions and role helpers a screen uses. */
export interface UseAuthResult extends AuthState {
  login: (email: string, password: string) => Promise<AuthUser>;
  logout: () => Promise<void>;
  isAdmin: boolean;
  isOperator: boolean;
  canAct: (required: Role) => boolean;
}

/**
 * How much of the access token's lifetime passes before the timed refresh.
 * Refreshing at ~80% leaves headroom for a request that is already in flight
 * when the timer fires, so it still carries a valid bearer and never sees 401.
 */
const REFRESH_AT_FRACTION = 0.8;

/** Floor on the refresh delay, so a very short token lifetime cannot spin. */
const MIN_REFRESH_DELAY_MS = 5_000;

/**
 * The `localStorage` key of the non-secret session-presence hint: the one item
 * this module stores anywhere (see the module header). Its value is an absolute
 * ms epoch after which the browser is assumed to hold no refresh session, so a
 * signed-out page load issues no probe whose `401` Chrome logs as a console
 * error.
 */
const SESSION_HINT_STORAGE_KEY = 'fleetview.auth.session-hint';

/**
 * How long a hint stays valid: the refresh cookie's documented 7-day sliding
 * lifetime — `REFRESH_TTL = timedelta(days=7)` in `backend/app/security/jwt.py`,
 * `docs/api.md`'s 7-day TTL for `fleetview_refresh`.
 *
 * The two stay in step because the same events re-arm both: the backend sets
 * `max_age=int(REFRESH_TTL.total_seconds())` on every login and on every
 * rotation (`_set_refresh_cookie` in `backend/app/api/routes_auth.py`), and
 * `applyToken` re-arms this hint on every answer that carried one of those
 * tokens. So a hint can only fall behind the cookie if the client clock jumps
 * forward, which is the same clock the timed refresh already trusts, and a
 * refusal clears the hint at once. The hazard to keep in mind is an
 * under-estimate: expiring the hint before the cookie would skip the restore
 * probe for a live session, so this value must never be shortened below the
 * cookie's lifetime.
 */
const SESSION_HINT_TTL_MS = 7 * 24 * 60 * 60 * 1000;

/** Shown when a live session ends without the operator ending it. */
const SESSION_EXPIRED_MESSAGE = 'Your session has expired. Sign in again.';

/** Shown for a failure that brings no readable message of its own. */
const UNEXPECTED_ERROR_MESSAGE = 'The control plane could not be reached. Try again.';

/** Role ranks: admin ≥ operator ≥ viewer (plan 0.7.3). */
const ROLE_RANK: Record<Role, number> = {
  viewer: 1,
  operator: 2,
  admin: 3,
};

/** A fresh initial state; never shared, so every reset gets its own object. */
function initialState(): AuthState {
  return { status: 'unknown', user: null, expiresAt: null, lastError: null };
}

let state: AuthState = initialState();

const listeners = new Set<() => void>();

/**
 * Replace the snapshot and tell every subscriber. The state is always a new
 * object: `useSyncExternalStore` compares snapshots by identity, so a
 * mutated-in-place state would never re-render a consumer.
 */
function setState(patch: Partial<AuthState>): void {
  state = { ...state, ...patch };
  // A copy of the set, because a listener that unsubscribes during delivery
  // would otherwise shorten the loop that is still running.
  for (const listener of [...listeners]) {
    listener();
  }
}

/**
 * The snapshot `useSyncExternalStore` reads during render. It returns the
 * stored object itself rather than a copy: React compares snapshots by
 * identity, and a freshly built object on every call would re-render forever.
 */
function getSnapshot(): AuthState {
  return state;
}

function subscribe(listener: () => void): () => void {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

/**
 * Follow the session status from module scope: `listener` is called with the
 * new status whenever `state.status` actually changes, and never for the other
 * fields — a token refresh moves `expiresAt` every twelve minutes and a fault
 * writes `lastError`, and neither of those began or ended a session.
 *
 * Outside React this is the only way to hear a session end, and a module that
 * owns connection state has to hear it. Signing out unmounts every signed-in
 * screen — and with it every hook that could have reported the change — in the
 * same commit that publishes `'anonymous'`, so a listener inside an effect
 * would never run for that transition while the module it belonged to still
 * held the previous session's state (plan 0.4.5: logout closes the user's
 * sockets server-side). Returns the disposer for a caller that stops following.
 */
export function subscribeAuthStatus(listener: (status: AuthStatus) => void): () => void {
  let previous = state.status;
  return subscribe(() => {
    if (state.status === previous) {
      return;
    }
    previous = state.status;
    listener(state.status);
  });
}

/**
 * The access token, in module scope and nowhere else. Written only by
 * `applyToken`, cleared only by `forgetToken`, so a request always carries the
 * token of the session that is current.
 */
let accessToken: string | null = null;

/**
 * The timed refresh. There is one timer at a time — scheduling clears the
 * previous one — and every path that ends a session clears it too, so a timer
 * that outlived its session can never resurrect it.
 */
let refreshTimer: ReturnType<typeof setTimeout> | null = null;

/** The in-flight `bootstrapAuth()`, shared by every concurrent caller. */
let bootstrapPromise: Promise<void> | null = null;

/** The in-flight `refreshNow()`, shared by the timer and any explicit caller. */
let refreshPromise: Promise<void> | null = null;

/**
 * Session epoch. Every write that replaces the session's token — `applyToken`,
 * `forgetToken` and the test reset — advances it, and an attempt that started
 * under an older epoch discards its result instead of writing a token into a
 * session that has moved on. Two races need it: a logout (or a test reset)
 * while a refresh is in flight, and a timer refresh racing the API client's
 * transparent refresh over a refresh cookie the backend rotates on use.
 */
let sessionEpoch = 0;

/** Cancel the pending refresh, if any. */
function clearRefreshTimer(): void {
  if (refreshTimer !== null) {
    clearTimeout(refreshTimer);
    refreshTimer = null;
  }
}

/**
 * Arm the single refresh timer for a token that lives `expiresInSeconds`.
 * `Date.now()` and `setTimeout` are the only clock either: tests drive them
 * with `vi.useFakeTimers()` and `vi.setSystemTime()`.
 */
function scheduleRefresh(expiresInSeconds: number): void {
  clearRefreshTimer();
  const delayMs = Math.max(
    MIN_REFRESH_DELAY_MS,
    Math.floor(expiresInSeconds * 1000 * REFRESH_AT_FRACTION),
  );
  refreshTimer = setTimeout(() => {
    refreshTimer = null;
    // A one-shot timer: it refreshes only while a session is live.
    if (state.status !== 'authenticated') {
      return;
    }
    void refreshNow();
  }, delayMs);
}

/**
 * Whether a failure is a refused credential — the refresh cookie absent,
 * expired or revoked, which the API answers with `401`/`403` — as opposed to a
 * genuine fault such as a network failure or a `5xx`. Only a refusal means the
 * session is over; a fault says nothing about the cookie and keeps it alive.
 */
function isSessionRefusal(error: unknown): boolean {
  return error instanceof ApiRequestError && (error.status === 401 || error.status === 403);
}

/**
 * A short sentence for `lastError`. It uses the error the API client already
 * normalised — its `message`, or its stable `code` when the message is blank —
 * so a raw response body, a token or a URL never reaches a banner.
 */
function errorMessage(error: unknown): string {
  if (error instanceof ApiRequestError) {
    const message = error.message.trim();
    return message === '' ? error.code : message;
  }
  return UNEXPECTED_ERROR_MESSAGE;
}

/**
 * Whether the signed-in user holds `required` or better. Pure and side-effect
 * free, so a screen can render *why* an action is unavailable rather than a
 * control that looks dead (plan 0.7.5).
 */
function canAct(required: Role): boolean {
  const user = state.user;
  if (user === null) {
    return false;
  }
  return ROLE_RANK[user.role] >= ROLE_RANK[required];
}

/**
 * Whether a `localStorage` call threw during this page load: a browser that
 * blocks site data throws on the property access itself, and an exhausted quota
 * throws on the write. `armSessionHint` and `clearSessionHint` raise it, and
 * `sessionHintPresent` reads it as "hint present".
 *
 * The distinction matters because a hint's absence has two possible causes: the
 * browser never signed in, or it could not record the hint. Only the first
 * justifies skipping the probe, so a store that has already refused a call is
 * treated as one that cannot hold evidence either way and the load falls back to
 * the probing this module did before the hint existed. Module state does not
 * survive a reload, so a browser that refuses writes while allowing reads still
 * looks hint-less after one; nothing can be persisted in a store that refuses
 * writes, and a browser that blocks site data refuses both.
 */
let sessionHintStoreUnusable = false;

/**
 * Whether the browser may still hold a refresh session, according to the hint
 * `armSessionHint` writes. Read by `runBootstrap` alone, before it decides to
 * probe.
 *
 * A hint that is absent, unparsable or already in the past means there is
 * nothing to restore, so the probe is skipped and the load resolves anonymous
 * without a request. Storage this browser refuses to open is the reverse case:
 * a hint cannot be trusted to say "no session" there, and answering "no
 * session" would silently strand a live one, so an unreadable store is treated
 * as "hint present" and the page falls back to probing.
 */
function sessionHintPresent(): boolean {
  if (sessionHintStoreUnusable) {
    return true;
  }
  try {
    const raw = localStorage.getItem(SESSION_HINT_STORAGE_KEY);
    if (raw === null) {
      return false;
    }
    const expiresAt = Number(raw);
    // `Number('')` and `Number('garbage')` are `0` and `NaN`, neither of which
    // is a future instant, so a corrupted value reads as "no hint".
    return Number.isFinite(expiresAt) && expiresAt > Date.now();
  } catch {
    // No readable storage: fall back to probing rather than refuse a restore.
    return true;
  }
}

/**
 * Write the hint: the instant this browser stops believing a session can be
 * restored, computed here on the client. No token, secret, session id, user id
 * or server-supplied expiry goes into the value.
 *
 * Called from `applyToken`, which is every token adoption — login, bootstrap,
 * the timed refresh and the API client's own transparent refresh — and so the
 * same set of answers on which the backend re-issues the refresh cookie with a
 * fresh 7-day `Max-Age`. A store that refuses the write leaves this page load
 * probing, which is the pre-hint behaviour and never hides a session.
 */
function armSessionHint(): void {
  const expiresAt = Date.now() + SESSION_HINT_TTL_MS;
  try {
    localStorage.setItem(SESSION_HINT_STORAGE_KEY, String(expiresAt));
  } catch {
    // Storage is full, blocked or unavailable: the browser probes instead of
    // trusting a hint it cannot keep.
    sessionHintStoreUnusable = true;
  }
}

/**
 * Drop the hint, so the next page load issues no probe. Called only where the
 * session is *known* dead — a refusal (`401`/`403`), a logout, or the test
 * reset. A genuine fault (a network failure or a `5xx`) deliberately keeps it:
 * such a failure says nothing about the refresh cookie, and clearing the hint
 * would drop the banner on the next reload and strand a live session's restore
 * path.
 */
function clearSessionHint(): void {
  try {
    localStorage.removeItem(SESSION_HINT_STORAGE_KEY);
  } catch {
    // Nothing to clear in a store that cannot be opened, and a store that has
    // just refused a call is treated as "hint present" from here on.
    sessionHintStoreUnusable = true;
  }
}

/**
 * Adopt a token this module just received — from login, from bootstrap, from
 * the timer, or from the API client's own transparent refresh — and arm the
 * timer that replaces it.
 */
function applyToken(response: LoginResponse): void {
  accessToken = response.access_token;
  const expiresAt = Date.now() + response.expires_in * 1000;
  sessionEpoch += 1;
  // Every token adoption is also a moment the backend re-armed the refresh
  // cookie, so the presence hint is re-armed here with it and never drifts
  // behind a session that is still alive.
  armSessionHint();
  // The client keeps the token from its own transparent refresh in an override
  // that outranks `getAccessToken()`. Reinstalling the bridge drops it, so the
  // token a request carries is always the one this module holds.
  installBridge();
  // A token means the session is healthy again, so a fault an earlier failed
  // refresh recorded does not outlive it: the client's own transparent refresh
  // after a transient failure arrives here, and the banner it raised must clear.
  setState({ expiresAt, lastError: null });
  scheduleRefresh(response.expires_in);
}

/**
 * Retire everything the current session left running: the refresh timer, any
 * refresh or bootstrap still in flight (through the epoch) and the client's
 * refreshed-token override. The token itself is left to the caller, because a
 * login retires the old session's timer without being a logout.
 */
function beginSession(): void {
  clearRefreshTimer();
  sessionEpoch += 1;
  installBridge();
}

/** Drop the session's token as well as everything `beginSession` retires. */
function forgetToken(): void {
  accessToken = null;
  beginSession();
}

/**
 * Called by `api/client.ts` when a request was refused even after its own
 * single transparent refresh, so the session really is over.
 */
function onUnauthorized(): void {
  const wasAuthenticated = state.status === 'authenticated';
  forgetToken();
  // The client's own refresh was refused too, so the session is over: drop the
  // presence hint with it and the next page load probes nothing.
  clearSessionHint();
  setState({
    status: 'anonymous',
    user: null,
    expiresAt: null,
    // A cold start has no session to lose, so it stays silent and a fresh page
    // load with no cookie shows no banner; a session that was live is told why
    // it went back to the login screen, and a second failure while already
    // anonymous does not erase that message.
    lastError: wasAuthenticated ? SESSION_EXPIRED_MESSAGE : state.lastError,
  });
}

/**
 * The callbacks `api/client.ts` borrows. The bridge object itself never
 * changes: it reads this module's state through closures, so it stays correct
 * across logins, logouts and resets.
 */
const authBridge: AuthBridge = {
  getAccessToken: () => accessToken,
  onUnauthorized,
  // The client refreshed by itself; adopt that token so the schedule and
  // `expiresAt` stay right without a second refresh call.
  onTokenRefreshed: (token, expiresInSeconds) => {
    applyToken({ access_token: token, expires_in: expiresInSeconds });
  },
};

/**
 * Install the bridge. Called once at module load — before any request can run
 * — and again at every session boundary, because `setAuthBridge` is also what
 * clears the client's own refreshed-token override.
 */
function installBridge(): void {
  setAuthBridge(authBridge);
}

installBridge();

/** Resolve the session once: refresh with the cookie, then read who it is. */
async function runBootstrap(): Promise<void> {
  // The probe is the whole cost of a signed-out page load: the API answers it
  // `401`, and Chrome logs every non-2xx response as a console error line no
  // script can suppress. With no hint there is no session the browser could
  // restore, so the load resolves anonymous without a request at all — the
  // state the refusal path would have produced, and the only place the hint
  // gates anything.
  if (!sessionHintPresent()) {
    setState({ status: 'anonymous', user: null, expiresAt: null, lastError: null });
    return;
  }
  let epoch = sessionEpoch;
  // A page load begins with a token this module has not seen; reinstalling the
  // bridge keeps any override from a previous session off the request.
  installBridge();
  try {
    // The refresh credential is the HttpOnly cookie, which the client sends on
    // every same-origin request; `skipAuth` keeps a stale bearer off the call.
    const response = await request<LoginResponse>('/auth/refresh', {
      method: 'POST',
      skipAuth: true,
    });
    if (sessionEpoch !== epoch) {
      return;
    }
    applyToken(response);
    epoch = sessionEpoch;
    const user = await request<AuthUser>('/auth/me');
    if (sessionEpoch !== epoch) {
      return;
    }
    setState({ status: 'authenticated', user, expiresAt: state.expiresAt, lastError: null });
  } catch (error) {
    if (sessionEpoch !== epoch) {
      return;
    }
    forgetToken();
    // A refused credential here is the normal cold start — the hint outlived
    // the refresh cookie — so it is neither an error nor something to retry,
    // and the hint goes with it: the session is known dead, so the next load
    // makes no probe. A genuine fault (network, 5xx) says nothing about the
    // cookie and keeps the hint, so the banner below still shows on reload and
    // a session that is merely unreachable keeps its restore path.
    if (isSessionRefusal(error)) {
      clearSessionHint();
    }
    setState({
      status: 'anonymous',
      user: null,
      expiresAt: null,
      lastError: isSessionRefusal(error) ? null : errorMessage(error),
    });
  }
}

/**
 * Resolve the session for this page load. Idempotent: every concurrent and
 * repeated caller shares one promise, so React StrictMode's double-invoked
 * effect, `App.tsx`'s own call and a route guard mounting later produce exactly
 * one `POST /auth/refresh` — or none at all, when the browser holds no
 * session-presence hint and so has no session to restore.
 */
export function bootstrapAuth(): Promise<void> {
  if (state.status === 'authenticated') {
    return Promise.resolve();
  }
  if (bootstrapPromise !== null) {
    return bootstrapPromise;
  }
  const pending = runBootstrap().finally(() => {
    if (bootstrapPromise === pending) {
      bootstrapPromise = null;
    }
  });
  bootstrapPromise = pending;
  return pending;
}

/**
 * Refresh the access token and make sure the session is fully populated. A
 * refused credential ends the session; a genuine fault (network, 5xx) keeps it
 * alive and only records the readable message, because the cookie it presented
 * may still be valid.
 */
async function runRefresh(): Promise<void> {
  let epoch = sessionEpoch;
  try {
    const response = await request<LoginResponse>('/auth/refresh', {
      method: 'POST',
      skipAuth: true,
    });
    if (sessionEpoch !== epoch) {
      // Another path — a login, the client's transparent refresh, a logout —
      // replaced the session while this attempt was in flight. Its cookie was
      // rotated by that winner (or revoked), so this answer is stale.
      return;
    }
    applyToken(response);
    epoch = sessionEpoch;
    let user = state.user;
    if (user === null) {
      user = await request<AuthUser>('/auth/me');
      if (sessionEpoch !== epoch) {
        return;
      }
    }
    setState({ status: 'authenticated', user, expiresAt: state.expiresAt, lastError: null });
  } catch (error) {
    if (sessionEpoch !== epoch) {
      return;
    }
    if (!isSessionRefusal(error)) {
      // A network failure or a 5xx says nothing about the refresh cookie: the
      // session stays signed in on the token it already holds, and the banner
      // names the real fault instead of claiming the session expired. What
      // happens past the token's life is the next timer's decision or the API
      // client's own 401 refresh path's, so no retry is scheduled here.
      setState({ lastError: errorMessage(error) });
      return;
    }
    forgetToken();
    // The timed refresh was refused, so the refresh cookie is gone: clear the
    // presence hint too, or the next page load would spend a 401 on it.
    clearSessionHint();
    setState({
      status: 'anonymous',
      user: null,
      expiresAt: null,
      lastError: SESSION_EXPIRED_MESSAGE,
    });
  }
}

/**
 * Replace the access token now. Never rejects: a failure is reported through
 * state, so a caller inside a timer callback cannot leave an unhandled
 * rejection behind. A refused credential ends the session and says why; a
 * network failure or a 5xx keeps the session and records the fault in
 * `lastError`.
 */
export function refreshNow(): Promise<void> {
  if (refreshPromise !== null) {
    return refreshPromise;
  }
  const pending = runRefresh().finally(() => {
    if (refreshPromise === pending) {
      refreshPromise = null;
    }
  });
  refreshPromise = pending;
  return pending;
}

/**
 * Re-read the identity this session belongs to — `GET /auth/me` (plan 0.7.3's
 * `{id, email, role}`) — and adopt it, so every `useAuth` consumer re-evaluates
 * the role it holds. A screen that lets an operator take their own admin access
 * away calls this after such a save: the access token still names the session,
 * but the backend authorises on the account row, so a store still holding the
 * old role would keep admitting screens whose requests the server refuses.
 *
 * Only the identity is touched: the access token, its expiry and the refresh
 * timer belong to the token's lifetime, not to who the session is for. A
 * refused identity — `401`/`403`, where a deactivated account answers `403`
 * "this account is deactivated" — means the session is over, so it ends and the
 * server's own reason travels in `lastError` for the sign-in screen; a genuine
 * fault (network, `5xx`) keeps the session signed in and records the message,
 * exactly as `runRefresh` does. Never rejects: callers use
 * `void refreshSessionUser()`.
 */
export async function refreshSessionUser(): Promise<void> {
  if (state.status !== 'authenticated') {
    // No session to re-read: nothing can be known to have changed.
    return;
  }
  // The identity this read speaks for. A login, a logout or a test reset
  // replaces it, so an answer arriving afterwards describes an identity the
  // session no longer has and must be discarded rather than written over the
  // newer session. A token refresh — the timed one or the API client's own —
  // is the opposite case: `applyToken` keeps the same `user` object, because
  // the new token belongs to the same identity the token it replaced did. The
  // session epoch cannot make that distinction (it advances on a token refresh
  // too), so a refresh landing mid-read would discard the one answer that says
  // the role changed and leave the store holding the role it was re-reading.
  const identity = state.user;
  const superseded = (): boolean => state.status !== 'authenticated' || state.user !== identity;
  try {
    const user = await request<AuthUser>('/auth/me');
    if (superseded()) {
      return;
    }
    setState({ status: 'authenticated', user, lastError: null });
  } catch (error) {
    if (superseded()) {
      return;
    }
    if (!isSessionRefusal(error)) {
      // A network failure or a 5xx says nothing about the session: keep it and
      // name the real fault, as `runRefresh` does.
      setState({ lastError: errorMessage(error) });
      return;
    }
    // The account behind the session was refused — a deactivated one answers
    // `403` — so the session is over and the server's own reason is what the
    // sign-in screen shows. The presence hint goes with it: the account will
    // not answer a refresh cookie until an operator re-enables it, so a reload
    // has nothing to restore.
    forgetToken();
    clearSessionHint();
    setState({
      status: 'anonymous',
      user: null,
      expiresAt: null,
      lastError: errorMessage(error),
    });
  }
}

/** Sign in with email and password, then pin down who the session belongs to. */
async function login(email: string, password: string): Promise<AuthUser> {
  // A login replaces whatever session was there: the previous session's timer,
  // in-flight refresh and the client's token override are retired before the
  // credentials are sent, so nothing from it rides on this request or fires
  // behind the new session.
  beginSession();
  try {
    const response = await request<LoginResponse>('/auth/login', {
      method: 'POST',
      body: { email, password },
      skipAuth: true,
    });
    applyToken(response);
    const user = await request<AuthUser>('/auth/me');
    setState({ status: 'authenticated', user, expiresAt: state.expiresAt, lastError: null });
    return user;
  } catch (error) {
    forgetToken();
    // The presence hint is deliberately left alone here. A failed sign-in — a
    // wrong password, a rate limit, or a control plane that never answered —
    // says nothing about any refresh cookie the browser still holds, and
    // clearing the hint would drop this banner on the next reload and hide a
    // live session's restore path behind a quiet anonymous load.
    setState({
      status: 'anonymous',
      user: null,
      expiresAt: null,
      lastError: errorMessage(error),
    });
    // Re-thrown as it arrived: the login screen renders the 429 wait from the
    // error's `status` and `retryAfterSeconds` (plan 0.7.3), which a flattened
    // message would lose.
    throw error instanceof Error ? error : new Error(UNEXPECTED_ERROR_MESSAGE);
  }
}

/**
 * End the session. The local session is always cleared — a network failure or
 * an already-dead session is still a logout — and nothing is re-thrown.
 */
async function logout(): Promise<void> {
  try {
    // The backend revokes the refresh session and clears the cookie; `request`
    // answers `undefined` for the 204 it sends.
    await request<void>('/auth/logout', { method: 'POST' });
  } catch {
    // The local session is cleared below whatever the backend answered; a
    // failed call must not leave the operator holding a live dashboard.
  } finally {
    // No socket is touched here. Logout revokes the outstanding tickets and
    // closes the user's WebSockets server-side, and `useStream` stops its own
    // socket when it sees the status change (plan 0.4.5).
    forgetToken();
    // The session is over whatever the server answered: the hint goes too, so
    // the next page load after signing out issues no probe.
    clearSessionHint();
    setState({ status: 'anonymous', user: null, expiresAt: null, lastError: null });
  }
}

/**
 * Put the module back to its initial state for a test. The token, the timer,
 * the memoised promises, the client's override and the stored session-presence
 * hint are all cleared, so nothing one test did can reach the next
 * (plan 0.14.2). A case that drives the bootstrap probe seeds the hint itself.
 */
export function resetAuthForTests(): void {
  accessToken = null;
  clearRefreshTimer();
  bootstrapPromise = null;
  refreshPromise = null;
  sessionEpoch += 1;
  clearSessionHint();
  sessionHintStoreUnusable = false;
  // The bridge stays installed — it holds only closures over this module's
  // state — and reinstalling it clears any refreshed-token override the client
  // still had from the test that just ended.
  installBridge();
  setState(initialState());
}

/**
 * The session as a screen reads it. Every action is a module-level function, so
 * its identity is stable across renders and a consumer's effect can list it as
 * a dependency without re-running on every render.
 */
export function useAuth(): UseAuthResult {
  const snapshot = useSyncExternalStore(subscribe, getSnapshot);

  // The session may be resolved by this hook or by `App.tsx`; either may run
  // first. `bootstrapAuth` memoises its promise, so asking here is free.
  useEffect(() => {
    if (snapshot.status === 'unknown') {
      void bootstrapAuth();
    }
  }, [snapshot.status]);

  return useMemo(
    () => ({
      ...snapshot,
      login,
      logout,
      isAdmin: snapshot.user?.role === 'admin',
      isOperator: canAct('operator'),
      canAct,
    }),
    [snapshot],
  );
}

