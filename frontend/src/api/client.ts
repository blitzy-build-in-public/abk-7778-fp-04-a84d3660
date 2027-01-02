/**
 * Fleetview dashboard HTTP and WebSocket-URL boundary.
 *
 * Every request the SPA makes goes through `request<T>()`, every browser
 * socket URL is produced by `wsUrl()`, and the one streamed HTTP body (image
 * pull progress) is read by `streamNdjson<T>()`. Nothing else in `frontend/src`
 * calls `fetch` or builds a `ws://`/`wss://` string, so authentication, the
 * uniform error envelope and the build-time API base live in one module
 * (plan 0.4.5, 0.4.7, 0.7.1, 0.7.3).
 *
 * No session state is kept here that would survive a page load: the access
 * token is owned by `hooks/useAuth.ts`, the refresh token is an HttpOnly
 * cookie the SPA never reads, and this module writes nothing into browser
 * storage, cookies or a URL.
 */
import type {
  ApiErrorBody,
  ApiErrorEnvelope,
  LoginResponse,
  StreamTicket,
  TicketParams,
  TicketResource,
} from './types';

/** Path prefix every API route lives under. */
export const API_PREFIX = '/api/v1';

/**
 * The build-time API base — the only environment variable the dashboard reads
 * (plan 0.4.7). It is compiled into the bundle in clear text, so it is not a
 * secret. Empty means same-origin, which is how the composed stack serves the
 * SPA and the API from one address.
 */
const API_BASE_URL = (import.meta.env.VITE_API_BASE_URL ?? '').replace(/\/+$/, '');

/** HTTP verbs the API uses. */
export type HttpMethod = 'GET' | 'POST' | 'PATCH' | 'PUT' | 'DELETE';

/**
 * The dashboard's session callbacks, installed by `hooks/useAuth.ts`.
 *
 * `getAccessToken` returns the token the hook holds in module scope;
 * `onUnauthorized` is called when a request is still refused after the one
 * transparent refresh, so the hook can drop the session and route to login;
 * `onTokenRefreshed` lets the hook adopt a token refreshed here and reschedule
 * its own refresh timer.
 */
export interface AuthBridge {
  getAccessToken(): string | null;
  onUnauthorized(): void;
  onTokenRefreshed?(accessToken: string, expiresInSeconds: number): void;
}

/** Options accepted by `request<T>()`. */
export interface RequestOptions {
  /** HTTP method; defaults to `GET`. */
  method?: HttpMethod;
  /** Request body, JSON-serialised when it is not `undefined`. */
  body?: unknown;
  /** Caller-owned cancellation; an aborted request rejects with the abort error. */
  signal?: AbortSignal;
  /** Extra headers merged over the defaults, so a caller can override any of them. */
  headers?: Record<string, string>;
  /** Leave the bearer header off, for the two endpoints that authenticate without one. */
  skipAuth?: boolean;
}

/**
 * A failed request, whether it never reached the server or came back non-2xx.
 *
 * `code` is the backend envelope's own `code` when one parsed, otherwise one
 * of the client codes:
 * - `network_error` — the request never reached the server (`status` is `0`):
 *   DNS failure, offline browser or CORS refusal.
 * - `invalid_response` — a 2xx body could not be read as JSON, or a streamed
 *   response arrived without a body.
 * - `http_<status>` — a non-2xx response whose body was not the error envelope
 *   (an HTML error page from a proxy, an empty body).
 *
 * `retryAfterSeconds` carries the `Retry-After` wait of a `429` and is `null`
 * for every other status and for an absent or unparsable header.
 */
export class ApiRequestError extends Error {
  /** HTTP status of the response, or `0` when the request never reached the server. */
  readonly status: number;
  /** Stable machine-readable code: the backend's, or one of the client codes above. */
  readonly code: string;
  /** Context the backend attached to its error, when it sent any. */
  readonly details: Record<string, unknown> | null;
  /** Seconds the server asked the caller to wait on a throttled response, or `null`. */
  readonly retryAfterSeconds: number | null;

  constructor(
    message: string,
    init: {
      status: number;
      code: string;
      details?: Record<string, unknown> | null;
      retryAfterSeconds?: number | null;
    },
  ) {
    super(message);
    this.name = 'ApiRequestError';
    this.status = init.status;
    this.code = init.code;
    this.details = init.details ?? null;
    this.retryAfterSeconds = init.retryAfterSeconds ?? null;
  }
}

/** Options accepted by `streamNdjson<T>()`. */
export interface StreamNdjsonOptions {
  /** HTTP method; defaults to `POST`. */
  method?: HttpMethod;
  /** Request body, JSON-serialised when it is not `undefined`. */
  body?: unknown;
  /** Caller-owned cancellation; aborting stops the read and resolves. */
  signal?: AbortSignal;
}

/**
 * The auth bridge installed by `hooks/useAuth.ts`. The hook owns the access
 * token; this module only borrows it through `getAccessToken()`.
 */
let authBridge: AuthBridge | null = null;

/**
 * The installed session's generation: `setAuthBridge` bumps it on every
 * bootstrap, login and logout, and a refresh captures it when it starts. The
 * token a refresh mints belongs to the session that asked for it, so a refresh
 * that settles after the generation moved is discarded instead of writing its
 * token into `refreshedToken` or reporting it through `onTokenRefreshed`. A
 * counter is what makes that decision: `useAuth` may reinstall the *same*
 * bridge object across a logout and the next login, so comparing objects would
 * read the previous session's refresh as the current session's.
 */
let authGeneration = 0;

/**
 * The token from the most recent transparent refresh performed here. It
 * outranks `authBridge.getAccessToken()` because `useAuth` owns the token but
 * a refresh minted here produces a newer one than the hook has seen yet, and
 * the replayed request must carry the token that was just minted.
 * `setAuthBridge` clears it on every login, logout and bootstrap, so ownership
 * always returns to `useAuth` and a stale override cannot outlive the session
 * that produced it. Nothing here is persisted: a page reload starts from the
 * hook's state.
 */
let refreshedToken: string | null = null;

/**
 * Single-flight refresh: ten parallel requests that all receive `401` share
 * this one promise and produce exactly one refresh call. `setAuthBridge`
 * clears the slot when the session is replaced, so a request refused in the
 * new session starts its own refresh rather than joining one that answers for
 * the previous session.
 */
let refreshPromise: Promise<string | null> | null = null;

/**
 * Install the session callbacks. `useAuth` calls this on bootstrap, login and
 * logout; each call discards the module-scoped refreshed token and any refresh
 * still in flight for the previous session, so the new session, not the
 * previous one, decides which token a request carries.
 */
export function setAuthBridge(bridge: AuthBridge): void {
  authBridge = bridge;
  authGeneration += 1;
  refreshedToken = null;
  refreshPromise = null;
}

/**
 * The API path for `path`, carrying the `/api/v1` prefix exactly once. A
 * caller may pass a path without it (`/hosts`) or with it already (the
 * `ws_url` a terminal-session response returns), and both resolve to the same
 * route.
 */
function apiPath(path: string): string {
  const withSlash = path.startsWith('/') ? path : `/${path}`;
  if (
    withSlash === API_PREFIX ||
    withSlash.startsWith(`${API_PREFIX}/`) ||
    withSlash.startsWith(`${API_PREFIX}?`)
  ) {
    return withSlash;
  }
  return `${API_PREFIX}${withSlash}`;
}

/** The full request URL: build-time base plus the prefixed path. */
function buildUrl(path: string): string {
  return `${API_BASE_URL}${apiPath(path)}`;
}

/**
 * True for the two routes that authenticate without a bearer token. Their
 * `401` is a wrong password or a dead session, never a cue to refresh.
 */
function isAuthRoute(path: string): boolean {
  const [pathname = ''] = apiPath(path).split('?', 1);
  return pathname === `${API_PREFIX}/auth/login` || pathname === `${API_PREFIX}/auth/refresh`;
}

/** The bearer token a request carries: the refreshed override first, the bridge second. */
function resolveAccessToken(): string | null {
  if (refreshedToken !== null) {
    return refreshedToken;
  }
  return authBridge?.getAccessToken() ?? null;
}

/**
 * Perform one refresh call and adopt its token. Resolves the new access token,
 * or `null` when the refresh failed or the session was replaced while it was
 * in flight.
 */
async function runRefresh(): Promise<string | null> {
  // Captured before the call so the comparison below is against the session
  // that asked for this refresh, not whatever session exists when it settles.
  const generation = authGeneration;
  try {
    // `skipAuth` keeps the refresh from trying to refresh itself; the route
    // check in `request` also refuses to refresh a 401 from this endpoint.
    const response = await request<LoginResponse>('/auth/refresh', {
      method: 'POST',
      skipAuth: true,
    });
    if (authGeneration !== generation) {
      // The session was replaced (logout or a new login) while the refresh was
      // in flight; the token belongs to a session that no longer exists, so it
      // must neither override the current session's token nor be handed to the
      // current session's bridge.
      return null;
    }
    refreshedToken = response.access_token;
    authBridge?.onTokenRefreshed?.(response.access_token, response.expires_in);
    return response.access_token;
  } catch {
    // A failed refresh resolves null: the original request is replayed once
    // and its 401 becomes the authorisation failure.
    return null;
  }
}

/**
 * One refresh at a time across the whole module. Every caller that arrives
 * while a refresh is in flight awaits the same promise, and the slot is always
 * cleared when the attempt settles — or by `setAuthBridge` when the session is
 * replaced — so a failed or superseded refresh cannot wedge every later
 * request. Comparing the slot against `pending` keeps an attempt that settled
 * after `setAuthBridge` had already cleared its slot from clearing the next
 * session's attempt.
 */
function refreshAccessToken(): Promise<string | null> {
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
 * Request headers shared by `request` and `streamNdjson`: the accept type, a
 * JSON content type only when a body is present, the bearer token unless the
 * caller opted out, and caller headers merged last so they win.
 */
function buildHeaders(
  accept: string,
  hasBody: boolean,
  skipAuth: boolean,
  extra?: Record<string, string>,
): Record<string, string> {
  const headers: Record<string, string> = { Accept: accept };
  if (hasBody) {
    headers['Content-Type'] = 'application/json';
  }
  if (!skipAuth) {
    const token = resolveAccessToken();
    if (token !== null) {
      headers['Authorization'] = `Bearer ${token}`;
    }
  }
  if (extra !== undefined) {
    Object.assign(headers, extra);
  }
  return headers;
}

/** Narrow an unknown JSON value to an object with string keys. */
function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/**
 * The parsed error envelope, or `null` when the body is not one. The envelope
 * is `{"error": {"code", "message", "details"}}` (plan 0.7.3).
 */
function asErrorEnvelope(value: unknown): ApiErrorEnvelope | null {
  if (!isRecord(value)) {
    return null;
  }
  const error = value['error'];
  if (!isRecord(error)) {
    return null;
  }
  const code = error['code'];
  const message = error['message'];
  const details = error['details'];
  if (typeof code !== 'string' || typeof message !== 'string') {
    return null;
  }
  if (details !== undefined && details !== null && !isRecord(details)) {
    return null;
  }
  const body: ApiErrorBody = {
    code,
    message,
    // A body that omits `details`, or sends it as null, is normalised to the
    // server's own default: `ErrorDetail` always serialises an object.
    details: isRecord(details) ? details : {},
  };
  return { error: body };
}

type JsonResult = { ok: true; value: unknown } | { ok: false };

/** Parse a body as JSON; a blank or malformed body is `{ ok: false }`. */
function parseJson(text: string): JsonResult {
  if (text.trim() === '') {
    return { ok: false };
  }
  try {
    return { ok: true, value: JSON.parse(text) as unknown };
  } catch {
    return { ok: false };
  }
}

/** Whether a rejection is an abort, which is the caller retiring a request. */
function isAbortError(error: unknown): boolean {
  if (typeof error !== 'object' || error === null) {
    return false;
  }
  return 'name' in error && error.name === 'AbortError';
}

/**
 * Re-throw a rejection exactly as it arrived: an abort or a stream error must
 * reach the caller with the original type, name and message.
 */
function rethrow(error: unknown): never {
  throw error as Error;
}

/**
 * Read a response body as text, treating a body that cannot be read as absent
 * so the caller reports `invalid_response` or `http_<status>` rather than
 * leaking a stream error.
 */
async function readBodyText(response: Response): Promise<string> {
  try {
    return await response.text();
  } catch (error) {
    if (isAbortError(error)) {
      rethrow(error);
    }
    return '';
  }
}

/**
 * The wait a `Retry-After` header asks for, in whole seconds. RFC 9110 allows
 * either a non-negative integer count of seconds or an HTTP-date; a date turns
 * into the rounded-up delta from now and is never negative. Absent or
 * unparsable values are `null`, and the caller only reads this on a `429`.
 */
function parseRetryAfter(header: string | null): number | null {
  if (header === null) {
    return null;
  }
  const value = header.trim();
  if (value === '') {
    return null;
  }
  if (/^\d+$/.test(value)) {
    const seconds = Number.parseInt(value, 10);
    return Number.isFinite(seconds) ? seconds : null;
  }
  // A signed or fractional number is neither an integer count nor a date.
  if (/^[+-]?\d+(\.\d+)?$/.test(value)) {
    return null;
  }
  const at = Date.parse(value);
  if (Number.isNaN(at)) {
    return null;
  }
  return Math.max(0, Math.ceil((at - Date.now()) / 1000));
}

/**
 * The error a request that never reached the server maps to. `status` is `0`
 * because there is no HTTP status to report: DNS, offline and CORS failures
 * all land here.
 */
function networkError(): ApiRequestError {
  return new ApiRequestError('Network request failed', {
    status: 0,
    code: 'network_error',
    details: null,
    retryAfterSeconds: null,
  });
}

/** Map a non-2xx response to the `ApiRequestError` the caller sees. */
async function errorFromResponse(response: Response): Promise<ApiRequestError> {
  const status = response.status;
  // Only a throttled response asks for a wait; every other status keeps null.
  const retryAfterSeconds = status === 429 ? parseRetryAfter(response.headers.get('retry-after')) : null;
  const text = await readBodyText(response);
  const parsed = parseJson(text);
  const envelope = parsed.ok ? asErrorEnvelope(parsed.value) : null;
  if (envelope !== null) {
    return new ApiRequestError(envelope.error.message, {
      status,
      code: envelope.error.code,
      details: envelope.error.details,
      retryAfterSeconds,
    });
  }
  const label = response.statusText === '' ? `HTTP ${status}` : `HTTP ${status} ${response.statusText}`;
  return new ApiRequestError(`Request failed with ${label}`, {
    status,
    code: `http_${status}`,
    details: null,
    retryAfterSeconds,
  });
}

/** Read a 2xx body as JSON. 204 and 205 carry none. */
async function parseSuccess<T>(response: Response): Promise<T> {
  // 204 and 205 have no body at all. Callers of those endpoints type T as
  // void, so undefined is the only faithful value; the cast is the one
  // unavoidable narrowing in this module.
  if (response.status === 204 || response.status === 205) {
    return undefined as unknown as T;
  }
  const text = await readBodyText(response);
  const parsed = parseJson(text);
  if (!parsed.ok) {
    // A 2xx body that is not JSON (an HTML fallback page, a truncated proxy
    // response) is a broken response, never an empty success.
    throw new ApiRequestError('Response body was not valid JSON', {
      status: response.status,
      code: 'invalid_response',
      details: null,
      retryAfterSeconds: null,
    });
  }
  return parsed.value as T;
}

/**
 * Send one HTTP request and return the raw response. A rejection that is not
 * an abort becomes `network_error`; an abort is re-thrown untouched because
 * retiring a request (usually on unmount) is not an auth failure.
 */
async function sendRequest(path: string, options: RequestOptions): Promise<Response> {
  const method = options.method ?? 'GET';
  const hasBody = options.body !== undefined;
  const headers = buildHeaders('application/json', hasBody, options.skipAuth === true, options.headers);

  const init: RequestInit = {
    method,
    headers,
    // The refresh token is an HttpOnly cookie the SPA never sees, so every
    // request has to carry same-origin credentials or `/auth/refresh` would
    // arrive without it.
    credentials: 'same-origin',
  };
  if (hasBody) {
    init.body = JSON.stringify(options.body);
  }
  if (options.signal !== undefined) {
    init.signal = options.signal;
  }

  try {
    return await fetch(buildUrl(path), init);
  } catch (error) {
    if (isAbortError(error)) {
      rethrow(error);
    }
    throw networkError();
  }
}

/**
 * Send an API request and read its JSON body.
 *
 * A `401` from an authenticated route triggers exactly one transparent refresh
 * and one replay; a second `401` ends the session through `onUnauthorized`
 * rather than looping. `useAuth` also refreshes on a timer at about 80% of the
 * token's lifetime, so a `401` here is the exception path, not the main one.
 */
export async function request<T>(path: string, options: RequestOptions = {}): Promise<T> {
  const response = await sendRequest(path, options);

  if (response.status === 401 && options.skipAuth !== true && !isAuthRoute(path)) {
    // Single-flight: every request refused in the same window shares one
    // refresh call, then replays once carrying the refreshed token.
    await refreshAccessToken();
    const replayed = await sendRequest(path, options);
    if (!replayed.ok) {
      if (replayed.status === 401) {
        // The replay was refused too, so the session is over: never a second
        // refresh, never a second replay.
        authBridge?.onUnauthorized();
      }
      throw await errorFromResponse(replayed);
    }
    return parseSuccess<T>(replayed);
  }

  if (!response.ok) {
    throw await errorFromResponse(response);
  }
  return parseSuccess<T>(response);
}

/**
 * Send a request whose 2xx body is a stream of newline-delimited JSON frames
 * and hand each frame to `onFrame`. Used for image pull progress, which the
 * backend streams as NDJSON rather than over a socket.
 *
 * A `401` is not refreshed or replayed here: the request body has already been
 * consumed by the stream, so the caller retries through its own action. An
 * abort (the operator closing the panel) ends the read and resolves.
 */
export async function streamNdjson<T>(
  path: string,
  options: StreamNdjsonOptions,
  onFrame: (frame: T) => void,
): Promise<void> {
  const method = options.method ?? 'POST';
  const hasBody = options.body !== undefined;
  const headers = buildHeaders('application/x-ndjson', hasBody, false);

  const init: RequestInit = { method, headers, credentials: 'same-origin' };
  if (hasBody) {
    init.body = JSON.stringify(options.body);
  }
  if (options.signal !== undefined) {
    init.signal = options.signal;
  }

  let response: Response;
  try {
    response = await fetch(buildUrl(path), init);
  } catch (error) {
    if (isAbortError(error)) {
      // Aborting before the response arrives is the same quiet end as an abort
      // mid-stream.
      return;
    }
    throw networkError();
  }

  if (!response.ok) {
    throw await errorFromResponse(response);
  }
  if (response.body === null) {
    throw new ApiRequestError('Streamed response carried no body', {
      status: response.status,
      code: 'invalid_response',
      details: null,
      retryAfterSeconds: null,
    });
  }

  const responseStatus = response.status;
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let buffer = '';
  let reachedEnd = false;

  const emit = (line: string, tolerateMalformed: boolean): void => {
    const trimmed = line.trim();
    if (trimmed === '') {
      return;
    }
    let frame: unknown;
    try {
      frame = JSON.parse(trimmed) as unknown;
    } catch {
      if (tolerateMalformed) {
        // A trailing fragment with no newline may have been cut short by the
        // server or a proxy; a pull that already streamed its progress is not
        // failed for it.
        return;
      }
      throw new ApiRequestError('Streamed frame was not valid JSON', {
        status: responseStatus,
        code: 'invalid_response',
        details: null,
        retryAfterSeconds: null,
      });
    }
    onFrame(frame as T);
  };

  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) {
        reachedEnd = true;
        break;
      }
      buffer += decoder.decode(value, { stream: true });
      let newlineAt = buffer.indexOf('\n');
      while (newlineAt !== -1) {
        emit(buffer.slice(0, newlineAt), false);
        buffer = buffer.slice(newlineAt + 1);
        newlineAt = buffer.indexOf('\n');
      }
    }
    // Flush whatever the decoder held back and parse an unterminated tail.
    buffer += decoder.decode();
    emit(buffer, true);
  } catch (error) {
    if (isAbortError(error)) {
      return;
    }
    rethrow(error);
  } finally {
    if (!reachedEnd) {
      try {
        await reader.cancel();
      } catch {
        // The stream already errored or closed; there is nothing left to cancel.
      }
    }
    reader.releaseLock();
  }
}

/**
 * Mint a single-use ticket for a browser socket (`POST /api/v1/stream/tickets`).
 *
 * The ticket is single-use, valid for 60 seconds, and bound to the caller and
 * the resource (plan 0.4.5), so the result must be used immediately and must
 * never be cached, memoised or stored. The backend checks the role of the
 * surface the ticket is for — `stream` needs viewer or above, `logs` and
 * `containers` need operator or above — so a `403` here means the ticket
 * refused the surface, not that a socket failed to open.
 */
export function mintTicket(input: {
  resource: TicketResource;
  params?: TicketParams;
}): Promise<StreamTicket> {
  return request<StreamTicket>('/stream/tickets', { method: 'POST', body: input });
}

/**
 * The `ws(s)://` origin and path prefix of the API. It comes from the
 * build-time base when that is absolute, and from the page itself when the
 * base is empty, so a same-origin deployment behind TLS upgrades to `wss://`
 * on its own.
 */
function websocketBase(): string {
  const parsed = new URL(
    API_BASE_URL === '' ? window.location.origin : API_BASE_URL,
    window.location.origin,
  );
  const protocol = parsed.protocol === 'https:' ? 'wss:' : 'ws:';
  const basePath = parsed.pathname === '/' ? '' : parsed.pathname.replace(/\/+$/, '');
  return `${protocol}//${parsed.host}${basePath}`;
}

/**
 * The absolute socket URL for a browser endpoint, carrying the single-use
 * ticket the server expects. Only a ticket ever appears in a query string: no
 * socket accepts the access token (plan 0.4.5), so the token must never be
 * appended here (plan 0.4.7).
 */
export function wsUrl(path: string, ticket: string): string {
  const prefixed = apiPath(path);
  const base = websocketBase();
  if (/[?&]ticket=/.test(prefixed)) {
    // The caller already put a ticket on the URL; a second one would be a
    // duplicate parameter and is never added.
    return `${base}${prefixed}`;
  }
  const separator = prefixed.includes('?') ? '&' : '?';
  return `${base}${prefixed}${separator}ticket=${encodeURIComponent(ticket)}`;
}

