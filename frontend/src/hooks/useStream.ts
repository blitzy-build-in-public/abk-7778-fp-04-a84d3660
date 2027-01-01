/**
 * The dashboard's single push channel: one WebSocket on `/api/v1/stream` shared
 * by every screen (plan 0.4.5, plan 0.7.1).
 *
 * Two rules shape this module:
 *
 * - It never stores a payload. An envelope is parsed, turned into the query-key
 *   prefixes it invalidates, and dropped: server state lives in TanStack Query
 *   and is only ever invalidated from here (plan 0.14.1). The one thing that
 *   outlives an envelope is a count of what the server reported dropped, so a
 *   screen can say its view may be stale (plan 0.4.5, plan 0.7.5).
 * - The connection is one per app, not one per screen, so the store is
 *   module-scoped and read through `useSyncExternalStore` — no provider, no
 *   context and no state-management library (plan 0.9.2).
 *
 * A ticket is single-use and lives 60 seconds, so every connection attempt —
 * the first and each reconnect — mints its own (plan 0.4.5). The access token
 * never reaches this module or a socket URL: the only credential in a URL is
 * the short-lived ticket `wsUrl()` appends (plan 0.4.7).
 *
 * The connection follows the session from module scope, never from a screen's
 * effect: signing out unmounts every signed-in screen in the commit that
 * publishes `'anonymous'`, and the sign-in that follows must mint a fresh
 * ticket and open a new socket with nothing of the previous session left on
 * screen (plan 0.4.5, plan 0.7.3, plan 0.14.1).
 */
import { useQueryClient } from '@tanstack/react-query';
import type { QueryClient } from '@tanstack/react-query';
import { useEffect, useMemo, useSyncExternalStore } from 'react';

import { ApiRequestError, mintTicket, wsUrl } from '../api/client';
import { queryKeys } from '../api/queries';
import type { StreamClientMessage, StreamEnvelope, StreamLaggedPayload } from '../api/types';
import { subscribeAuthStatus, useAuth } from './useAuth';
import type { AuthStatus } from './useAuth';

/**
 * Lifecycle of the shared dashboard socket. There is no stopped state: the store
 * is either following the session — `idle` with nobody signed in, then
 * `connecting`, `open` and `reconnecting` while one is — or it has stopped on a
 * refusal it explains in `lastError` (`error`). A socket close alone never ends
 * the session a socket belongs to.
 */
export type StreamStatus = 'idle' | 'connecting' | 'open' | 'reconnecting' | 'error';

/**
 * What the server reported dropped for this subscriber (plan 0.4.5): how many
 * times its bounded queue overflowed, how many envelopes were lost in total and
 * when that last happened. A screen uses it to tell the operator the view may
 * be stale rather than presenting lagged data as live (plan 0.7.5).
 */
export interface StreamLagState {
  /** `stream.lagged` envelopes received since the snapshot was last idle. */
  count: number;
  /** Envelopes the server reported dropped across those overflows. */
  dropped: number;
  /** ms epoch of the most recent `stream.lagged` envelope, or `null` before one. */
  lastAt: number | null;
}

/**
 * What a screen sees of the stream. `status`, `lastEventAt`, `lastError` and
 * `lagged` are the only state this hook exposes; the payloads themselves never
 * appear here.
 */
export interface UseStreamResult {
  status: StreamStatus;
  /** ms epoch of the last envelope received, or `null` before the first one. */
  lastEventAt: number | null;
  /** Human-readable: topic cap, refused ticket, expired session. Never a secret. */
  lastError: string | null;
  /** Aggregate of the server's `stream.lagged` reports; never a payload copy. */
  lagged: StreamLagState;
  /**
   * Hold topics for a screen's lifetime; the returned disposer is idempotent.
   * A request that would exceed the 50-topic cap adds nothing, records the
   * limit in `lastError` and returns a no-op disposer — it never throws, so it
   * is safe to call from a screen's effect.
   */
  subscribe: (topics: readonly string[]) => () => void;
  /** Release topics held without a disposer. */
  unsubscribe: (topics: readonly string[]) => void;
}

/** The dashboard stream endpoint; `wsUrl()` prefixes it with `/api/v1`. */
const STREAM_PATH = '/stream';

/** The server pings every 25 s, and one client ping per interval keeps the link honest. */
const PING_INTERVAL_MS = 25_000;

/**
 * Topic cap mirrored from the server (plan 0.4.5: at most 50 topics per
 * connection). Refusing locally with a clear error beats a server that drops
 * the excess while the screen believes it is subscribed.
 */
const MAX_TOPICS = 50;

/** Backoff: `min(30 s, 1 s * 2 ** attempt)` times a factor in [0.8, 1.2). */
const RECONNECT_BASE_MS = 1_000;
const RECONNECT_CAP_MS = 30_000;
const JITTER_MIN = 0.8;
const JITTER_SPAN = 0.4;

/** Session and ticket refusals: retrying cannot help, so the hook stops and says why. */
const SESSION_EXPIRED_MESSAGE = 'Your session expired — sign in again.';
const TICKET_REJECTED_MESSAGE = 'Your stream ticket was rejected — sign in again.';
const TICKET_FOREIGN_MESSAGE = 'Your stream ticket belongs to another session — sign in again.';

/** The refusal names the limit, so the operator knows what to close. */
const TOPIC_LIMIT_MESSAGE = `stream topic limit reached (${MAX_TOPICS}) — close another panel`;

/** Topic namespaces on the wire (plan 0.4.5): `fleet`, `alerts`, `host:<id>`, `deploy:<id>`. */
const HOST_TOPIC_PREFIX = 'host:';
const DEPLOY_TOPIC_PREFIX = 'deploy:';

/**
 * Filter-agnostic root prefixes. `queryKeys.hosts()` appends a `null` filter
 * segment (`['hosts', null]`), which would match only the unfiltered list, so
 * the root is the first segment alone — the exact literals `api/queries.ts`
 * documents as the ones the stream hook invalidates by.
 */
const HOSTS_PREFIX = ['hosts'] as const;
const ALERTS_PREFIX = ['alerts'] as const;
const SERVICES_PREFIX = ['services'] as const;
const DEPLOYMENTS_PREFIX = ['deployments'] as const;

interface StreamSnapshot {
  status: StreamStatus;
  lastEventAt: number | null;
  lastError: string | null;
  lagged: StreamLagState;
}

/** A fresh idle snapshot; a new object every time so identity comparisons see a change. */
function idleSnapshot(): StreamSnapshot {
  return {
    status: 'idle',
    lastEventAt: null,
    lastError: null,
    lagged: { count: 0, dropped: 0, lastAt: null },
  };
}

let snapshot: StreamSnapshot = idleSnapshot();

const listeners = new Set<() => void>();

/**
 * The query client `useStream()` handed over. A TanStack Query client is only
 * reachable through React context, so this module-scoped store cannot create
 * one: the hook attaches the client of the tree that mounted it and the latest
 * one wins. `null` until then, which makes invalidation a silent no-op rather
 * than an exception.
 */
let attachedClient: QueryClient | null = null;

/**
 * The session status this store last acted on: `'unknown'` until the auth store
 * reports one. Kept in step by the module-level subscription in the connection
 * lifecycle below, so the socket follows the session whether or not a screen is
 * mounted to report it.
 */
let authStatus: AuthStatus = 'unknown';

/** The current socket, or `null`. A replaced socket's late events are ignored by identity. */
let socket: WebSocket | null = null;

let reconnectTimer: ReturnType<typeof setTimeout> | null = null;
let pingTimer: ReturnType<typeof setInterval> | null = null;

/**
 * Window over which `host.metric_summary` envelopes share one fleet-list
 * invalidation. Every host reports once per report interval, so invalidating
 * `['hosts']` per envelope would refetch the fleet list and the fleet summary
 * once per host report — a cost that grows with the size of the fleet (plan
 * 0.1.3 sizes the deployment at 200 hosts). One fleet refresh per two seconds
 * keeps the fleet view well inside the one-report-interval bound of N5 while
 * capping the refresh rate independently of how many hosts report (plan 0.4.5).
 */
const FLEET_REFRESH_COALESCE_MS = 2_000;

/** Re-arms the coalesced fleet refresh; `null` while no window is open. */
let fleetRefreshTimer: ReturnType<typeof setTimeout> | null = null;

/** Whether a `mintTicket` call is in flight, so two attempts cannot race for one socket. */
let mintingTicket = false;

/** Consecutive failed attempts since the last successful open; drives the backoff. */
let attempt = 0;

/**
 * Bumped by every teardown (logout, a close that stops the connection, test
 * reset). A ticket mint that settles under an older epoch is discarded instead
 * of opening a socket for a session that has already ended.
 */
let connectionEpoch = 0;

/**
 * Topic reference counts. Two screens watching `host:<id>` keep it registered
 * until both let go, which is the shared topic model plan 0.4.5 relies on.
 */
const topicCounts = new Map<string, number>();

/**
 * Clock, randomness and timers sit behind these helpers so a test can drive
 * the backoff and the ping with `vi.useFakeTimers()`. Sockets are always built
 * from the global `WebSocket` at call time, never from a reference captured at
 * module load, because a test swaps that global per test.
 */
function nowMs(): number {
  return Date.now();
}

function randomUnit(): number {
  return Math.random();
}

function scheduleTimeout(callback: () => void, delayMs: number): ReturnType<typeof setTimeout> {
  return setTimeout(callback, delayMs);
}

function cancelTimeout(handle: ReturnType<typeof setTimeout>): void {
  clearTimeout(handle);
}

function scheduleInterval(callback: () => void, delayMs: number): ReturnType<typeof setInterval> {
  return setInterval(callback, delayMs);
}

function cancelInterval(handle: ReturnType<typeof setInterval>): void {
  clearInterval(handle);
}

/**
 * Replace the snapshot and tell every subscriber. The state is always a new
 * object: `useSyncExternalStore` compares snapshots by identity, so a
 * mutated-in-place state would never re-render a consumer.
 */
function setSnapshot(patch: Partial<StreamSnapshot>): void {
  snapshot = { ...snapshot, ...patch };
  notify();
}

function notify(): void {
  // A copy of the set, because a listener that unsubscribes during delivery
  // would otherwise shorten the loop that is still running.
  for (const listener of [...listeners]) {
    listener();
  }
}

/**
 * The snapshot `useSyncExternalStore` reads during render. It returns the
 * stored object itself rather than a copy: React compares snapshots by
 * identity, and a fresh object on every call would re-render forever.
 */
function getSnapshot(): StreamSnapshot {
  return snapshot;
}

function subscribeToStore(listener: () => void): () => void {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

/* ============================================================================
 * Connection lifecycle
 * ========================================================================== */

function attachQueryClient(client: QueryClient): void {
  attachedClient = client;
}

/**
 * Follow the session: connect while authenticated, stop on anything else.
 *
 * The auth store is the one authority on a session ending. Signing out publishes
 * `'anonymous'` in the same commit that the server revokes this browser's
 * tickets and closes its sockets, so this transition is what ends the connection
 * and leaves no socket and no timer behind; a socket the server closed before
 * that commit landed is only a close, and the hook reconnects from it. The
 * session that follows a sign-out starts from a fresh single-use ticket and its
 * own socket rather than from whatever the previous one's close left behind
 * (plan 0.4.5, plan 0.7.3).
 */
function setAuthStatus(next: AuthStatus): void {
  if (next === authStatus) {
    // The same status reported twice — StrictMode's double-invoked effects, a
    // remount, a test reset — must not open a second socket, mint a second
    // ticket or reset anything.
    return;
  }
  authStatus = next;
  if (next === 'authenticated') {
    void openConnection();
    return;
  }
  teardown();
  if (snapshot.status !== 'idle' || snapshot.lastEventAt !== null || snapshot.lastError !== null) {
    setSnapshot(idleSnapshot());
  }
}

/**
 * Follow the session from module scope. A sign-out unmounts every signed-in
 * screen — and so every `useStream()` consumer — in the same commit that
 * publishes `'anonymous'`, so a listener inside a consumer's effect would never
 * see the session end: the store would keep believing it was still
 * authenticated, and the sign-in that follows would find the connection still
 * held by a session that had gone (plan 0.4.5, plan 0.7.3, plan 0.14.1).
 */
subscribeAuthStatus(setAuthStatus);

/**
 * Drop the socket and every timer and invalidate any ticket request still in
 * flight. Safe at any time, including when nothing is connected. The caller
 * decides the snapshot that follows: `idle` for logout, `error` for a refused
 * ticket.
 */
function teardown(): void {
  connectionEpoch += 1;
  mintingTicket = false;
  clearReconnectTimer();
  clearFleetRefreshTimer();
  stopPing();
  const current = socket;
  // Cleared before closing: `close()` fires the close handler synchronously in
  // some environments, and that handler must see the socket is no longer current.
  socket = null;
  attempt = 0;
  if (
    current !== null &&
    (current.readyState === WebSocket.CONNECTING || current.readyState === WebSocket.OPEN)
  ) {
    current.close(1000);
  }
}

/**
 * One connection attempt: mint a fresh single-use ticket, then open the socket.
 * Every attempt mints again because a ticket is spent or expired by the time a
 * reconnect runs (plan 0.4.5).
 */
async function openConnection(): Promise<void> {
  if (authStatus !== 'authenticated' || socket !== null || mintingTicket) {
    return;
  }
  clearReconnectTimer();
  setSnapshot({ status: attempt === 0 ? 'connecting' : 'reconnecting' });
  mintingTicket = true;
  const epoch = connectionEpoch;
  try {
    const ticket = await mintTicket({ resource: 'stream' });
    if (epoch !== connectionEpoch || authStatus !== 'authenticated') {
      return;
    }
    mintingTicket = false;
    openSocket(ticket.ticket);
  } catch (error) {
    if (epoch !== connectionEpoch || authStatus !== 'authenticated') {
      return;
    }
    mintingTicket = false;
    if (error instanceof ApiRequestError && (error.status === 401 || error.status === 403)) {
      // An auth failure retried in a loop is the defect plan 0.4.5's close-code
      // rules exist to prevent: stop and say so instead.
      setSnapshot({ status: 'error', lastError: SESSION_EXPIRED_MESSAGE });
      return;
    }
    // A network failure, a 5xx or a throttled ticket is transient.
    scheduleReconnect();
  }
}

function openSocket(ticket: string): void {
  const next = new WebSocket(wsUrl(STREAM_PATH, ticket));
  socket = next;

  next.onopen = () => {
    if (socket !== next) {
      return;
    }
    attempt = 0;
    setSnapshot({ status: 'open', lastError: null });
    const topics = [...topicCounts.keys()];
    if (topics.length > 0) {
      // One message with the whole set is the resubscribe a reconnect owes.
      sendFrame(next, { action: 'subscribe', topics });
    }
    startPing(next);
  };

  next.onmessage = (event) => {
    if (socket !== next) {
      return;
    }
    const envelope = parseEnvelope(event.data);
    if (envelope === null) {
      // A malformed frame is dropped: the socket stays open, nothing throws
      // and nothing is logged.
      return;
    }
    snapshot = { ...snapshot, lastEventAt: nowMs() };
    dispatch(envelope);
    notify();
  };

  next.onclose = (event) => {
    // A close from a socket that was already replaced or torn down is a late
    // event from the previous connection; acting on it would stack a second
    // timer and sooner or later a second socket.
    if (socket !== next) {
      return;
    }
    socket = null;
    stopPing();
    handleClose(event.code);
  };

  next.onerror = () => {
    // The close event that follows carries the diagnosis. Marking the status
    // `error` here would mislabel a normal network blip.
  };
}

function sendFrame(target: WebSocket, message: StreamClientMessage): void {
  if (target.readyState !== WebSocket.OPEN) {
    // The handshake is still in flight: `onopen` sends the whole topic set, and
    // the ping interval only exists while the socket is open.
    return;
  }
  target.send(JSON.stringify(message));
}

function startPing(target: WebSocket): void {
  stopPing();
  pingTimer = scheduleInterval(() => {
    if (socket !== target) {
      return;
    }
    sendFrame(target, { action: 'ping' });
  }, PING_INTERVAL_MS);
}

function stopPing(): void {
  if (pingTimer !== null) {
    cancelInterval(pingTimer);
    pingTimer = null;
  }
}

function clearReconnectTimer(): void {
  if (reconnectTimer !== null) {
    cancelTimeout(reconnectTimer);
    reconnectTimer = null;
  }
}

function clearFleetRefreshTimer(): void {
  if (fleetRefreshTimer !== null) {
    cancelTimeout(fleetRefreshTimer);
    fleetRefreshTimer = null;
  }
}

/**
 * `min(30 s, 1 s * 2 ** attempt)` with a jitter factor in [0.8, 1.2), so a
 * fleet of dashboards reconnecting after a backend restart does not arrive in
 * lockstep (plan 0.2.1).
 */
function nextBackoffDelay(attemptNumber: number): number {
  const base = Math.min(RECONNECT_CAP_MS, RECONNECT_BASE_MS * 2 ** attemptNumber);
  const jitter = JITTER_MIN + randomUnit() * JITTER_SPAN;
  return Math.round(base * jitter);
}

function scheduleReconnect(): void {
  if (authStatus !== 'authenticated') {
    return;
  }
  // One timer only: a close arriving while a retry is pending must not stack a
  // second attempt on top of it.
  clearReconnectTimer();
  const delayMs = nextBackoffDelay(attempt);
  attempt += 1;
  setSnapshot({ status: 'reconnecting' });
  const epoch = connectionEpoch;
  reconnectTimer = scheduleTimeout(() => {
    reconnectTimer = null;
    if (epoch !== connectionEpoch) {
      return;
    }
    void openConnection();
  }, delayMs);
}

/**
 * The close-code policy of plan 0.4.5 in full. `4401` and `4403` mean the
 * ticket was missing, spent, expired, or minted for another user, another
 * surface or another parameter set, so a retry would only repeat the refusal:
 * the hook stops and says why.
 *
 * Every other close is transient and retried with backoff, minting a new ticket
 * and resubscribing on open. That includes `1012` (backend restart), `1006` and
 * the other transport codes (network loss), and `1000`: the server closes this
 * socket with `1000` when it revokes the user's tickets and closes the user's
 * sockets (plan 0.4.5, plan 0.7.3), which says nothing about the session of the
 * browser whose socket it is — the auth store decides when a session ends, and
 * `setAuthStatus` tears this connection down when it does. Treating `1000` as
 * final leaves a dashboard whose own session is still valid on a stopped notice
 * until a manual page reload. A reconnect whose session really has ended mints
 * nothing: the ticket call answers `401`/`403`, which ends the session through
 * the API client and leaves this hook idle.
 */
function handleClose(code: number): void {
  switch (code) {
    case 4401:
      teardown();
      setSnapshot({ status: 'error', lastError: TICKET_REJECTED_MESSAGE });
      return;
    case 4403:
      teardown();
      setSnapshot({ status: 'error', lastError: TICKET_FOREIGN_MESSAGE });
      return;
    default:
      scheduleReconnect();
  }
}

/* ============================================================================
 * Envelope parsing and dispatch
 * ========================================================================== */

/** Narrow an unknown JSON value to an object with string keys. */
function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/** Whether an envelope `type` is one this build knows how to dispatch. */
function isKnownEnvelopeType(type: string): type is StreamEnvelope['type'] {
  switch (type) {
    case 'host.status':
    case 'host.metric_summary':
    case 'alert.state':
    case 'alert.event':
    case 'service.health':
    case 'deployment.status':
    case 'action.result':
    case 'stream.lagged':
      return true;
    default:
      return false;
  }
}

/**
 * Parse one frame. A frame that is not JSON, not an object, carries no known
 * envelope `type` or carries no `data` object is ignored: a type a newer
 * backend adds must not throw here (plan 0.14.1 forward compatibility).
 */
function parseEnvelope(data: unknown): StreamEnvelope | null {
  if (typeof data !== 'string' || data === '') {
    return null;
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(data) as unknown;
  } catch {
    return null;
  }
  if (!isRecord(parsed)) {
    return null;
  }
  const type = parsed['type'];
  if (typeof type !== 'string' || !isKnownEnvelopeType(type)) {
    return null;
  }
  if (!isRecord(parsed['data'])) {
    return null;
  }
  // The checks above are the runtime guard; the two-step assertion is how a
  // validated record becomes the union the switch narrows over.
  return parsed as unknown as StreamEnvelope;
}

/**
 * Turn one envelope into the query-key prefixes it invalidates. Nothing is
 * stored and nothing is returned: the query cache is the only home server
 * state has (plan 0.14.1).
 */
function dispatch(envelope: StreamEnvelope): void {
  switch (envelope.type) {
    case 'host.status':
      invalidate(HOSTS_PREFIX);
      invalidate(queryKeys.host(envelope.data.host_id));
      return;
    case 'host.metric_summary':
      // A report's headline values land every interval and are what the fleet
      // overview's consumer panels and sparklines read, under the `['hosts']`
      // prefix the aggregate summary query sits in. That list is coalesced: a
      // fleet-sized burst of reports must not turn into one fleet refetch per
      // host, so the first report of a window refreshes the fleet view at push
      // latency and the rest of the window rides on it (N5 bounds the staleness
      // by one report interval, far longer than the window). The reporting
      // host's own subtree is not shared and stays immediate.
      invalidateFleetList();
      invalidate(queryKeys.host(envelope.data.host_id));
      return;
    case 'alert.state':
    case 'alert.event':
      invalidate(ALERTS_PREFIX);
      return;
    case 'service.health':
      // The payload names the service and never the host (plan 0.4.5): the
      // changed host is the envelope's `host:<host_id>` topic, which expands
      // into the services root and that host's query subtree.
      invalidateTopic(envelope.topic);
      return;
    case 'deployment.status':
      invalidate(DEPLOYMENTS_PREFIX);
      return;
    case 'action.result':
      invalidate(queryKeys.host(envelope.data.host_id));
      return;
    case 'stream.lagged':
      handleLagged(envelope.data);
      return;
    default: {
      // Every member of the union is handled above, so this is unreachable at
      // compile time; at runtime it is how an unknown envelope type is ignored.
      const unknownEnvelope: never = envelope;
      void unknownEnvelope;
    }
  }
}

/**
 * Invalidate every query whose key starts with `queryKey`. TanStack Query
 * matches prefixes, so `['hosts']` reaches every filtered fleet list and
 * `['host', id]` reaches that host's whole subtree.
 */
function invalidate(queryKey: readonly unknown[]): void {
  if (attachedClient === null) {
    return;
  }
  void attachedClient.invalidateQueries({ queryKey });
}

/**
 * Invalidate the fleet-list prefixes at most once per coalesce window. The
 * first call after the window closes invalidates immediately, so one host's
 * report still reaches the fleet view at push latency; calls inside the window
 * return without invalidation, because the refresh that opened the window
 * either is in flight or has just landed. Only `host.metric_summary` uses this
 * — a rare `host.status` transition invalidates `['hosts']` directly.
 */
function invalidateFleetList(): void {
  if (fleetRefreshTimer !== null) {
    return;
  }
  invalidate(HOSTS_PREFIX);
  fleetRefreshTimer = scheduleTimeout(() => {
    fleetRefreshTimer = null;
  }, FLEET_REFRESH_COALESCE_MS);
}

/**
 * The subscriber's bounded queue overflowed and the server dropped envelopes:
 * the view may be wrong, so everything the listed or currently held topics
 * cover is refetched. The aggregate record rides the snapshot as a fresh object
 * — `useSyncExternalStore` compares snapshots by identity, so a record mutated
 * in place would never reach a screen — and any stale error clears in the same
 * write, because the link is up and only the data lagged (plan 0.4.5).
 */
function handleLagged(payload: StreamLaggedPayload): void {
  const topics = new Set<string>();
  if (Array.isArray(payload.topics)) {
    for (const topic of payload.topics) {
      topics.add(topic);
    }
  }
  for (const topic of topicCounts.keys()) {
    topics.add(topic);
  }
  for (const topic of topics) {
    invalidateTopic(topic);
  }
  // A payload whose `dropped` is missing or not a finite count still records the
  // overflow: the operator must be told the view may be stale, and a NaN in the
  // count a screen renders would say nothing at all.
  const dropped =
    typeof payload.dropped === 'number' && Number.isFinite(payload.dropped) && payload.dropped > 0
      ? payload.dropped
      : 0;
  setSnapshot({
    lagged: {
      count: snapshot.lagged.count + 1,
      dropped: snapshot.lagged.dropped + dropped,
      lastAt: nowMs(),
    },
    lastError: null,
  });
}

/** Expand one topic name into the query prefixes it covers (plan 0.4.5). */
function invalidateTopic(topic: string): void {
  if (topic === 'fleet') {
    invalidate(HOSTS_PREFIX);
    return;
  }
  if (topic === 'alerts') {
    invalidate(ALERTS_PREFIX);
    return;
  }
  if (topic.startsWith(HOST_TOPIC_PREFIX)) {
    const hostId = topic.slice(HOST_TOPIC_PREFIX.length);
    if (hostId !== '') {
      invalidate(queryKeys.host(hostId));
      invalidate(SERVICES_PREFIX);
    }
    return;
  }
  if (topic.startsWith(DEPLOY_TOPIC_PREFIX)) {
    const deploymentRef = topic.slice(DEPLOY_TOPIC_PREFIX.length);
    if (deploymentRef !== '') {
      // The deployments list is the only deployment query key (plan 0.7.3
      // defines no single-deployment read), so a `deploy:<id>` topic
      // invalidates that prefix and nothing else.
      invalidate(DEPLOYMENTS_PREFIX);
    }
  }
}

/* ============================================================================
 * Topics
 * ========================================================================== */

/**
 * Add topics and return a disposer that releases exactly what this call added.
 * Each topic is reference counted, so two screens holding `host:<id>` keep it
 * registered until both let go.
 *
 * A request that would exceed the connection's 50-topic cap adds none of the
 * topics, records the limit in `lastError` and returns a no-op disposer. It
 * never throws: the call belongs in a screen's effect, where an uncaught throw
 * reaches the nearest error boundary and could unmount a working screen, while
 * a silent partial subscribe would show stale data as live (plan 0.4.5).
 */
function subscribeToTopics(topics: readonly string[]): () => void {
  const unique = [...new Set(topics)];
  if (unique.length === 0) {
    return () => {};
  }
  const added = unique.filter((topic) => !topicCounts.has(topic));
  if (topicCounts.size + added.length > MAX_TOPICS) {
    setSnapshot({ lastError: TOPIC_LIMIT_MESSAGE });
    return () => {};
  }
  for (const topic of unique) {
    topicCounts.set(topic, (topicCounts.get(topic) ?? 0) + 1);
  }
  if (added.length > 0 && socket !== null) {
    sendFrame(socket, { action: 'subscribe', topics: added });
  }
  let disposed = false;
  return () => {
    if (disposed) {
      return;
    }
    disposed = true;
    unsubscribeFromTopics(unique);
  };
}

/**
 * Release one reference per topic and tell the server only about the topics
 * that actually left the set; a topic still held elsewhere stays registered.
 */
function unsubscribeFromTopics(topics: readonly string[]): void {
  const removed: string[] = [];
  for (const topic of new Set(topics)) {
    const count = topicCounts.get(topic);
    if (count === undefined) {
      continue;
    }
    if (count <= 1) {
      topicCounts.delete(topic);
      removed.push(topic);
    } else {
      topicCounts.set(topic, count - 1);
    }
  }
  if (removed.length > 0 && socket !== null) {
    sendFrame(socket, { action: 'unsubscribe', topics: removed });
  }
}

/* ============================================================================
 * The hook
 * ========================================================================== */

/**
 * The shared dashboard stream as a screen sees it. Every consumer shares the
 * one socket: a second mount attaches the same query client and reads the same
 * snapshot, both of which are no-ops (plan 0.9.2 — no second socket per
 * screen). The connection itself belongs to the session, not to this hook: the
 * auth-status subscription above starts and stops it, so unmounting the
 * consumers on sign-out leaves no stale session state behind.
 */
export function useStream(): UseStreamResult {
  const queryClient = useQueryClient();

  // A TanStack Query client is only reachable through React context, so the
  // module-scoped store receives the latest one from the mounted hook. No detach
  // is needed: whichever client is current is the one invalidation must reach.
  useEffect(() => {
    attachQueryClient(queryClient);
  }, [queryClient]);

  // The session itself is asked for once while its status is `unknown`, so a
  // screen that mounts the stream before anything else still resolves the
  // identity it is signed in as; the connection follows the status from module
  // scope and does not depend on this hook staying mounted.
  useAuth();

  const state = useSyncExternalStore(subscribeToStore, getSnapshot);

  return useMemo(
    () => ({
      status: state.status,
      lastEventAt: state.lastEventAt,
      lastError: state.lastError,
      lagged: state.lagged,
      subscribe: subscribeToTopics,
      unsubscribe: unsubscribeFromTopics,
    }),
    [state],
  );
}

/**
 * Return the module to its post-import state for a test: no socket, no timer,
 * no topics, no query client and a fresh idle snapshot, so one test cannot
 * reach the next (plan 0.14.2). The auth-status subscription stays installed —
 * there is one per module instance and its listener is a no-op while the status
 * is `unknown`, which is what this reset puts the store back to.
 */
export function resetStreamForTests(): void {
  authStatus = 'unknown';
  teardown();
  topicCounts.clear();
  attachedClient = null;
  setSnapshot(idleSnapshot());
}

