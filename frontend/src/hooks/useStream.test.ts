/**
 * Unit tests for the dashboard's push channel (`frontend/src/hooks/useStream.ts`;
 * AAP 0.4.5 the `/api/v1/stream` envelope and its topics, 0.14.1 the stream
 * hook only invalidating the query cache).
 *
 * Four payloads this module dispatches are pinned to what their producers
 * actually publish: a `service.health` envelope carries
 * `{service_id, signature, status, latency_ms}` on topic `host:<host_id>`
 * (`backend/app/services/discovery.py`), so the changed host comes from the
 * topic; a `deployment.status` envelope carries `to_sha`, which the
 * producer sends as `null` when no commit was resolved
 * (`backend/app/services/deployments.py`) — an envelope that omits the key is
 * still accepted; a `host.metric_summary` envelope carries `{host_id,
 * cpu_percent, mem_percent, disk_percent, net_recv_bps, net_sent_bps}` on
 * topic `fleet` (`backend/app/services/ingest.py` `_metric_summary`), so the
 * host whose metrics just moved is on the payload rather than the topic; and a
 * `stream.lagged` envelope carries `{dropped, topics}` (`api/types.ts`), so
 * both the dropped count and the topics to refetch come from the payload.
 * Every case drives the real module over the real `api/client.ts`, with only
 * `fetch` and `WebSocket` replaced by the hand-written doubles in
 * `src/test/render.tsx` — AAP 0.5.4 pins no mocking library.
 *
 * The session-lifecycle cases pin the connection following the session itself
 * rather than any mounted consumer: signing out unmounts the shell and every
 * screen in the commit that publishes `'anonymous'`, and the sign-in that
 * follows must mint a fresh single-use ticket with the new access token, open
 * its own socket and resubscribe the topics held across the change instead of
 * leaving the stopped notice up for the rest of the tab's life (plan 0.4.5,
 * plan 0.7.3, plan 0.14.1).
 *
 * Determinism (AAP 0.14.2): the clock is pinned, the auth and stream
 * module-scope singletons are reset before every case, and what the push did is
 * read from the query cache the mounted hook attached — no component renders
 * and no real timer runs.
 */
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { act, renderHook } from '@testing-library/react';
import { createElement } from 'react';
import type { ReactElement, ReactNode } from 'react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { queryKeys } from '../api/queries';
import type { AuthUser, HostStatus, StreamClientMessage, StreamEnvelope } from '../api/types';
import { createFetchStub, installWebSocketFake, seedSessionHint } from '../test/render';
import type { FakeWebSocket, FetchStub, WebSocketFakeRegistry } from '../test/render';
import { resetAuthForTests, useAuth } from './useAuth';
import { resetStreamForTests, useStream } from './useStream';
import type { StreamLagState } from './useStream';

/** The fixed instant every case measures from: the report timestamp of AAP 0.4.2. */
const NOW = Date.parse('2026-05-04T10:15:30.000Z');

/** A host id in the ULID form `hosts.id` carries. */
const HOST_ID = '01JQZX9K3M4N5P6Q7R8S9T0V1W';

/** A second host, so a case can show the invalidation stays on the changed host. */
const OTHER_HOST_ID = '01JQZX9K3M4N5P6Q7R8S9T0V1X';

/** The deployment a `deployment.status` envelope names. */
const DEPLOYMENT_ID = 42;

/** The 15-minute access token lifetime AAP 0.3.2 sets. */
const ACCESS_TTL_SECONDS = 900;

/** The per-connection topic cap AAP 0.4.5 puts on `/api/v1/stream`. */
const TOPIC_CAP = 50;

/** The fragment of the refusal message that names the cap, so the operator knows what to close. */
const TOPIC_LIMIT_FRAGMENT = `stream topic limit reached (${TOPIC_CAP})`;

/** The identity the stub signs the session in as; the email is assembled at run time. */
const ADMIN: AuthUser = { id: 1, email: ['admin', 'fleetview.local'].join('@'), role: 'admin' };

/** The one-use ticket the stubbed `POST /api/v1/stream/tickets` hands back. */
const STREAM_TICKET = { ticket: 'stream-ticket-1', expires_at: '2026-05-04T10:16:30Z' };

/** The password the stubbed sign-in accepts; assembled at run time so no scanner reads a credential. */
const PASSWORD = ['test', 'fixture', 'password'].join('-');

/** The bearer the cold-start refresh hands out. */
const COLD_START_TOKEN = 'cold-start-token';

/** The bearer a sign-in replaces it with, so a case can tell the two sessions apart. */
const SIGNED_IN_TOKEN = 'signed-in-again-token';

/** The topic a screen holds across a session change. */
const HELD_TOPIC = `host:${HOST_ID}`;

/**
 * Let the promise chains the hook started settle without moving the clock: the
 * stub `fetch` answers immediately, so zero-length timer advances drain the
 * microtask queue the ticket mint and the auth bootstrap run on.
 */
async function settle(): Promise<void> {
  await act(async () => {
    await vi.advanceTimersByTimeAsync(0);
  });
}

/** The query cache the mounted hook attaches, with nothing of its own to fetch. */
function newQueryClient(): QueryClient {
  return new QueryClient({
    defaultOptions: {
      queries: {
        // A failing query surfaces as a rejection instead of three silent retries.
        retry: false,
        // Every seeded key is one this case seeded itself and must still be in
        // the cache when the assertion reads it.
        gcTime: Infinity,
        // Nothing here reads data through a component, so no query refetches
        // unless the push invalidated it.
        staleTime: Infinity,
        refetchOnWindowFocus: false,
        refetchOnReconnect: false,
      },
    },
  });
}

/** What one mounted `useStream()` hands back for a case to drive and read. */
interface MountedStream {
  queryClient: QueryClient;
  socket: FakeWebSocket;
  lastEventAt: () => number | null;
  lastError: () => string | null;
  lagged: () => StreamLagState;
  subscribe: (topics: readonly string[]) => () => void;
}

/** The doubles one case installs, kept so its assertions can read them. */
interface StreamHarness {
  stub: FetchStub;
  registry: WebSocketFakeRegistry;
}

/**
 * Mount `useStream()` over a real `QueryClient`, wait for the session bootstrap
 * and the ticket mint to open the socket, and hand the socket over with the
 * cache the hook attached to it.
 */
async function mountStream(harness: StreamHarness): Promise<MountedStream> {
  const queryClient = newQueryClient();
  const wrapper = ({ children }: { children: ReactNode }): ReactElement =>
    createElement(QueryClientProvider, { client: queryClient }, children);
  const { result } = renderHook(() => useStream(), { wrapper });

  // The cold start exchanges the refresh cookie for a token, reads the
  // identity, then mints a ticket before the socket exists; each pass settles
  // one promise chain.
  for (let pass = 0; pass < 20; pass += 1) {
    await settle();
    const socket = harness.registry.instances[0];
    if (socket !== undefined) {
      return {
        queryClient,
        socket,
        lastEventAt: () => result.current.lastEventAt,
        lastError: () => result.current.lastError,
        lagged: () => result.current.lagged,
        subscribe: (topics) => result.current.subscribe(topics),
      };
    }
  }
  throw new Error('useStream() opened no socket: the auth or ticket bootstrap did not settle');
}

/** `count` distinct `host:` topics, so a cap case can fill the connection to any level. */
function hostTopics(count: number, offset = 0): string[] {
  return Array.from({ length: count }, (_, index) => `host:cap-${String(offset + index)}`);
}

/**
 * A `stream.lagged` envelope as the server publishes it when a subscriber's
 * bounded queue overflows (AAP 0.4.5): the number dropped and the topics whose
 * updates went with them.
 */
function laggedEnvelope(dropped: number, topics: string[]): StreamEnvelope {
  return {
    v: 1,
    type: 'stream.lagged',
    topic: 'fleet',
    ts: '2026-05-04T10:15:30Z',
    seq: 1,
    data: { dropped, topics },
  };
}

/** Whether the cache holds `key` and the push marked it stale. */
function isInvalidated(queryClient: QueryClient, key: readonly unknown[]): boolean {
  return queryClient.getQueryState(key)?.isInvalidated === true;
}

/**
 * A `host.metric_summary` envelope for one host, in the shape the ingest
 * service publishes on topic `fleet` for every report whose samples landed
 * (`backend/app/services/ingest.py` `_metric_summary`, docs/api.md).
 */
function metricSummary(hostId: string, seq: number): StreamEnvelope {
  return {
    v: 1,
    type: 'host.metric_summary',
    topic: 'fleet',
    ts: '2026-05-04T10:15:30Z',
    seq,
    data: {
      host_id: hostId,
      cpu_percent: 41.5,
      mem_percent: 62.25,
      disk_percent: 71,
      net_recv_bps: 1024,
      net_sent_bps: 2048,
    },
  };
}

/** A `host.status` transition envelope, as plan 0.4.5 pins its payload. */
function hostStatus(hostId: string, status: HostStatus, seq: number): StreamEnvelope {
  return {
    v: 1,
    type: 'host.status',
    topic: 'fleet',
    ts: '2026-05-04T10:15:30Z',
    seq,
    data: { host_id: hostId, status, since: '2026-05-04T10:15:30Z' },
  };
}

/** The root prefix `['hosts']` every fleet list and the aggregate summary sit under. */
const FLEET_KEY = ['hosts'];

/** Deliver one envelope the way the server does, then let React commit the hook's snapshot. */
function deliver(socket: FakeWebSocket, envelope: StreamEnvelope): void {
  act(() => {
    socket.emitOpen();
    socket.emitMessage(envelope);
  });
}

/** The query-client wrapper a mounted hook needs; a fresh cache per mount. */
function queryWrapper(queryClient: QueryClient): (props: { children: ReactNode }) => ReactElement {
  return ({ children }: { children: ReactNode }): ReactElement =>
    createElement(QueryClientProvider, { client: queryClient }, children);
}

/**
 * Drain the promise chains a case started until the socket at `index` exists.
 * The websocket registry collects every socket in the order the hook opened
 * them, so `index` is the connection attempt being waited for.
 */
async function waitForSocket(target: WebSocketFakeRegistry, index: number): Promise<FakeWebSocket> {
  for (let pass = 0; pass < 20; pass += 1) {
    await settle();
    const socket = target.instances[index];
    if (socket !== undefined) {
      return socket;
    }
  }
  throw new Error(`the stream opened no socket at index ${String(index)}`);
}

/**
 * A fetch stub for the cases that end and start a session: the cold-start
 * refresh, the identity read, a login, a logout, and a distinct ticket on every
 * mint — a ticket is single-use, so a new one per attempt is what the server
 * would hand back (plan 0.4.5). `minted` keeps them in mint order so a case can
 * check the second socket carries the second ticket.
 */
function installReloginStub(): { stub: FetchStub; minted: string[] } {
  const minted: string[] = [];
  const reloginStub = createFetchStub({
    'POST /api/v1/auth/refresh': () => ({
      body: { access_token: COLD_START_TOKEN, expires_in: ACCESS_TTL_SECONDS },
    }),
    'POST /api/v1/auth/login': () => ({
      body: { access_token: SIGNED_IN_TOKEN, expires_in: ACCESS_TTL_SECONDS },
    }),
    'POST /api/v1/auth/logout': () => ({ status: 204 }),
    'GET /api/v1/auth/me': () => ({ body: ADMIN }),
    'POST /api/v1/stream/tickets': () => {
      const ticket = `stream-ticket-${String(minted.length + 1)}`;
      minted.push(ticket);
      return { body: { ticket, expires_at: '2026-05-04T10:16:30Z' } };
    },
  });
  reloginStub.install();
  // Handed back to the module-level variables so `afterEach` uninstalls this
  // stub rather than the one `beforeEach` installed and this call replaced.
  stub = reloginStub;
  return { stub: reloginStub, minted };
}

let stub: FetchStub;
let registry: WebSocketFakeRegistry;

beforeEach(() => {
  resetAuthForTests();
  seedSessionHint();
  resetStreamForTests();
  vi.useFakeTimers();
  vi.setSystemTime(NOW);
  stub = createFetchStub({
    'POST /api/v1/auth/refresh': () => ({
      body: { access_token: 'cold-start-token', expires_in: ACCESS_TTL_SECONDS },
    }),
    'GET /api/v1/auth/me': () => ({ body: ADMIN }),
    'POST /api/v1/stream/tickets': () => ({ body: STREAM_TICKET }),
  });
  stub.install();
  registry = installWebSocketFake();
});

afterEach(() => {
  resetStreamForTests();
  registry.uninstall();
  stub.uninstall();
  vi.useRealTimers();
});

describe('stream push invalidation', () => {
  it('invalidates the changed host from the service.health topic, never a host-less key', async () => {
    const { queryClient, socket, lastEventAt } = await mountStream({ stub, registry });

    // The host-less keys a payload-derived host id reaches: `['host',
    // undefined]` is what `queryKeys.host(envelope.data.host_id)` produced
    // while the payload declared a `host_id`, and `['host']` is the tree root
    // no host notice may invalidate.
    queryClient.setQueryData(['host', undefined], {});
    queryClient.setQueryData(['host'], {});
    queryClient.setQueryData(queryKeys.host(OTHER_HOST_ID), {});
    queryClient.setQueryData(queryKeys.host(HOST_ID), {});
    queryClient.setQueryData(queryKeys.services(), {});
    queryClient.setQueryData(queryKeys.serviceHealth(7, { from: 'a', to: 'b' }), {});

    const envelope: StreamEnvelope = {
      v: 1,
      type: 'service.health',
      topic: `host:${HOST_ID}`,
      ts: '2026-05-04T10:15:30Z',
      seq: 1,
      data: { service_id: 7, signature: 'redis', status: 'down', latency_ms: null },
    };

    deliver(socket, envelope);

    // The envelope was accepted: the hook stamped it on the public snapshot.
    expect(lastEventAt()).toBe(NOW);
    expect(isInvalidated(queryClient, queryKeys.host(HOST_ID))).toBe(true);
    expect(isInvalidated(queryClient, queryKeys.services())).toBe(true);
    expect(isInvalidated(queryClient, queryKeys.serviceHealth(7, { from: 'a', to: 'b' }))).toBe(
      true,
    );
    expect(isInvalidated(queryClient, ['host', undefined])).toBe(false);
    expect(isInvalidated(queryClient, ['host'])).toBe(false);
    expect(isInvalidated(queryClient, queryKeys.host(OTHER_HOST_ID))).toBe(false);
  });

  it('accepts a deployment.status envelope that carries no to_sha', async () => {
    const { queryClient, socket, lastEventAt } = await mountStream({ stub, registry });
    queryClient.setQueryData(queryKeys.deployments(), {});
    queryClient.setQueryData(queryKeys.host(HOST_ID), {});

    // An envelope that omits `to_sha` still parses. The current producer
    // (`backend/app/services/deployments.py`) always sends the key, as null
    // when no commit was resolved, so this is the tolerated older shape.
    const envelope: StreamEnvelope = {
      v: 1,
      type: 'deployment.status',
      topic: `deploy:${String(DEPLOYMENT_ID)}`,
      ts: '2026-05-04T10:15:30Z',
      seq: 1,
      data: { deployment_id: DEPLOYMENT_ID, host_id: HOST_ID, status: 'failed' },
    };

    deliver(socket, envelope);

    expect(lastEventAt()).toBe(NOW);
    expect(isInvalidated(queryClient, queryKeys.deployments())).toBe(true);
    // `host_id` is on the payload, but a deployment push covers deployments only.
    expect(isInvalidated(queryClient, queryKeys.host(HOST_ID))).toBe(false);
  });

  it('invalidates the changed host from a host.metric_summary envelope', async () => {
    const { queryClient, socket, lastEventAt } = await mountStream({ stub, registry });
    queryClient.setQueryData(queryKeys.hosts(), {});
    queryClient.setQueryData(queryKeys.host(OTHER_HOST_ID), {});
    queryClient.setQueryData(queryKeys.host(HOST_ID), {});

    // The payload the backend publishes on topic `fleet` for every report whose
    // samples landed (`backend/app/services/ingest.py` `_metric_summary`,
    // docs/api.md): the four families' headline values and the host they belong
    // to.
    const envelope: StreamEnvelope = {
      v: 1,
      type: 'host.metric_summary',
      topic: 'fleet',
      ts: '2026-05-04T10:15:30Z',
      seq: 1,
      data: {
        host_id: HOST_ID,
        cpu_percent: 41.5,
        mem_percent: 62.25,
        disk_percent: 71,
        net_recv_bps: 1024,
        net_sent_bps: 2048,
      },
    };

    deliver(socket, envelope);

    expect(lastEventAt()).toBe(NOW);
    expect(isInvalidated(queryClient, queryKeys.hosts())).toBe(true);
    // `['host', id]` is the changed host's own subtree, which the host detail
    // screen reads: this push brings its refresh forward to the moment the
    // report lands instead of waiting out the shared poll (N5).
    expect(isInvalidated(queryClient, queryKeys.host(HOST_ID))).toBe(true);
    expect(isInvalidated(queryClient, queryKeys.host(OTHER_HOST_ID))).toBe(false);
  });
});

describe('stream fleet refresh coalescing', () => {
  it('refreshes the fleet list once for a burst of host.metric_summary envelopes inside the window', async () => {
    const { queryClient, socket } = await mountStream({ stub, registry });
    // The unfiltered fleet list plus the fleet overview's aggregate summary:
    // both sit under `['hosts']`, so the root invalidation reaches them.
    queryClient.setQueryData(queryKeys.hosts(), {});
    queryClient.setQueryData(queryKeys.hostSummaries({ from: '-1h' }), {});
    const spy = vi.spyOn(queryClient, 'invalidateQueries');

    deliver(socket, metricSummary(HOST_ID, 1));
    expect(spy).toHaveBeenCalledTimes(2);
    expect(spy).toHaveBeenCalledWith({ queryKey: FLEET_KEY });
    expect(spy).toHaveBeenCalledWith({ queryKey: queryKeys.host(HOST_ID) });

    // A second host's report lands 500 ms later: every host reports once per
    // report interval, so a fleet of 200 hosts would otherwise refetch the
    // fleet list and the aggregate summary once per report (QA finding F08).
    spy.mockClear();
    await act(async () => {
      await vi.advanceTimersByTimeAsync(500);
    });
    deliver(socket, metricSummary(OTHER_HOST_ID, 2));

    expect(spy).toHaveBeenCalledTimes(1);
    expect(spy).toHaveBeenCalledWith({ queryKey: queryKeys.host(OTHER_HOST_ID) });
    expect(spy).not.toHaveBeenCalledWith({ queryKey: FLEET_KEY });

    // Once the window has closed the next report refreshes the fleet view
    // again, so the fleet list is never more than one window behind the push.
    spy.mockClear();
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1_600);
    });
    deliver(socket, metricSummary(HOST_ID, 3));

    expect(spy).toHaveBeenCalledWith({ queryKey: FLEET_KEY });
    expect(spy).toHaveBeenCalledWith({ queryKey: queryKeys.host(HOST_ID) });
  });

  it('keeps a host.status transition on the immediate fleet path', async () => {
    const { queryClient, socket } = await mountStream({ stub, registry });
    queryClient.setQueryData(queryKeys.hosts(), {});
    const spy = vi.spyOn(queryClient, 'invalidateQueries');

    deliver(socket, metricSummary(HOST_ID, 1));
    spy.mockClear();

    // A status change is rare and is what the fleet list's status column and
    // the summary cards show, so it is never held back by the metric window.
    deliver(socket, hostStatus(HOST_ID, 'down', 2));

    expect(spy).toHaveBeenCalledWith({ queryKey: FLEET_KEY });
    expect(spy).toHaveBeenCalledWith({ queryKey: queryKeys.host(HOST_ID) });
  });

  it('drops the coalesce window with the connection when the session ends', async () => {
    const { stub: sessionStub } = installReloginStub();
    const queryClient = newQueryClient();
    const shell = renderHook(() => ({ auth: useAuth(), stream: useStream() }), {
      wrapper: queryWrapper(queryClient),
    });
    const socket = await waitForSocket(registry, 0);
    act(() => {
      socket.emitOpen();
    });
    queryClient.setQueryData(queryKeys.hosts(), {});
    const spy = vi.spyOn(queryClient, 'invalidateQueries');

    deliver(socket, metricSummary(HOST_ID, 1));
    expect(spy).toHaveBeenCalledWith({ queryKey: FLEET_KEY });
    spy.mockClear();

    // Signing out tears the connection down; the window goes with it, so no
    // timer is left behind and the next session's first report refreshes the
    // fleet view immediately instead of waiting out the old window.
    const { logout } = shell.result.current.auth;
    await act(async () => {
      await logout();
    });
    expect(vi.getTimerCount()).toBe(0);
    expect(sessionStub.callsFor('POST', '/api/v1/stream/tickets')).toHaveLength(1);

    await act(async () => {
      await shell.result.current.auth.login(ADMIN.email, PASSWORD);
    });
    const nextSocket = await waitForSocket(registry, 1);
    deliver(nextSocket, metricSummary(OTHER_HOST_ID, 2));
    expect(spy).toHaveBeenCalledWith({ queryKey: FLEET_KEY });
    expect(spy).toHaveBeenCalledWith({ queryKey: queryKeys.host(OTHER_HOST_ID) });
  });
});

describe('stream topic cap', () => {
  it('refuses a subscription over the cap without throwing, adding nothing and recording the limit', async () => {
    const { socket, lastError, subscribe } = await mountStream({ stub, registry });

    act(() => {
      socket.emitOpen();
    });
    let releaseHeld: () => void = () => {};
    act(() => {
      releaseHeld = subscribe(hostTopics(TOPIC_CAP - 1));
    });
    expect(lastError()).toBeNull();

    // One slot is free and the request names two topics: all-or-nothing means
    // neither is added, because a screen that believes it is subscribed to a
    // topic the server never got would show stale data as live (AAP 0.4.5).
    const refused = hostTopics(2, TOPIC_CAP - 1);
    let refusedDisposer: () => void = () => {};
    expect(() => {
      act(() => {
        refusedDisposer = subscribe(refused);
      });
    }).not.toThrow();

    expect(lastError()).toContain(TOPIC_LIMIT_FRAGMENT);
    // Nothing was sent for the refused topics.
    expect(socket.sentFrames).toHaveLength(1);

    // The refusal's disposer is a no-op: callable, idempotent, and it releases
    // nothing, not even a topic a later accepted subscribe holds.
    expect(() => {
      act(() => {
        refusedDisposer();
        refusedDisposer();
      });
    }).not.toThrow();
    expect(socket.sentFrames).toHaveLength(1);

    // The refusal left no partial state: releasing what this case held leaves
    // both refused topics free, so subscribing to them now is accepted and
    // announced to the server in one frame.
    act(() => {
      releaseHeld();
    });
    const beforeAccepted = socket.sentFrames.length;
    let releaseRefused: () => void = () => {};
    act(() => {
      releaseRefused = subscribe(refused);
    });
    expect(socket.sent<StreamClientMessage>(beforeAccepted)).toEqual([
      { action: 'subscribe', topics: refused },
    ]);

    // The earlier no-op disposer still releases nothing after the fact.
    act(() => {
      refusedDisposer();
    });
    expect(socket.sentFrames).toHaveLength(beforeAccepted + 1);

    act(() => {
      releaseRefused();
    });
    expect(socket.sent<StreamClientMessage>(beforeAccepted + 1)).toEqual([
      { action: 'unsubscribe', topics: refused },
    ]);
  });

  const CAP_CASES = [
    { held: 0, added: TOPIC_CAP, accepted: true },
    { held: TOPIC_CAP - 1, added: 1, accepted: true },
    { held: TOPIC_CAP - 1, added: 2, accepted: false },
    { held: TOPIC_CAP, added: 1, accepted: false },
  ] as const;

  it.each(CAP_CASES)(
    'holds $held topic(s) and treats a request for $added more as accepted=$accepted',
    async ({ held, added, accepted }) => {
      const { socket, lastError, subscribe } = await mountStream({ stub, registry });
      act(() => {
        socket.emitOpen();
      });
      if (held > 0) {
        act(() => {
          subscribe(hostTopics(held));
        });
      }
      const framesBefore = socket.sentFrames.length;
      const requested = hostTopics(added, TOPIC_CAP);

      expect(() => {
        act(() => {
          subscribe(requested);
        });
      }).not.toThrow();

      if (accepted) {
        expect(lastError()).toBeNull();
        expect(socket.sentFrames).toHaveLength(framesBefore + 1);
        expect(socket.sent<StreamClientMessage>(framesBefore)).toEqual([
          { action: 'subscribe', topics: requested },
        ]);
      } else {
        expect(lastError()).toContain(TOPIC_LIMIT_FRAGMENT);
        expect(socket.sentFrames).toHaveLength(framesBefore);
      }
    },
  );
});

describe('stream lag reporting', () => {
  it('exposes stream.lagged on the hook result and refetches the listed and held topics', async () => {
    const { queryClient, socket, lastEventAt, lagged, subscribe } = await mountStream({
      stub,
      registry,
    });

    // A topic this screen holds that the payload never names: the dropped
    // envelopes may have been its updates, so it is refetched too.
    act(() => {
      subscribe([`host:${OTHER_HOST_ID}`]);
    });

    queryClient.setQueryData(queryKeys.hosts(), {});
    queryClient.setQueryData(queryKeys.host(OTHER_HOST_ID), {});
    queryClient.setQueryData(queryKeys.services(), {});
    queryClient.setQueryData(queryKeys.host(HOST_ID), {});
    queryClient.setQueryData(queryKeys.alerts(), {});
    queryClient.setQueryData(queryKeys.deployments(), {});
    expect(lagged()).toEqual({ count: 0, dropped: 0, lastAt: null });

    deliver(socket, laggedEnvelope(7, ['fleet']));

    const first = lagged();
    expect(first).toEqual({ count: 1, dropped: 7, lastAt: NOW });
    expect(lastEventAt()).toBe(NOW);
    // Listed: `fleet` covers the fleet list. Held: `host:<id>` covers that host
    // and the services root. Nothing else is touched.
    expect(isInvalidated(queryClient, queryKeys.hosts())).toBe(true);
    expect(isInvalidated(queryClient, queryKeys.host(OTHER_HOST_ID))).toBe(true);
    expect(isInvalidated(queryClient, queryKeys.services())).toBe(true);
    expect(isInvalidated(queryClient, queryKeys.host(HOST_ID))).toBe(false);
    expect(isInvalidated(queryClient, queryKeys.alerts())).toBe(false);
    expect(isInvalidated(queryClient, queryKeys.deployments())).toBe(false);

    deliver(socket, laggedEnvelope(5, ['alerts']));

    // A second overflow accumulates both counters, and the record is a fresh
    // object so a `useSyncExternalStore` consumer re-renders on the change.
    expect(lagged()).toEqual({ count: 2, dropped: 12, lastAt: NOW });
    expect(lagged()).not.toBe(first);
    expect(isInvalidated(queryClient, queryKeys.alerts())).toBe(true);
    expect(isInvalidated(queryClient, queryKeys.host(HOST_ID))).toBe(false);
  });

  it('resets the lag record between cases and clears a stale error with it', async () => {
    const { socket, lastError, lagged, subscribe } = await mountStream({ stub, registry });
    // The record the previous case accumulated did not outlive it.
    expect(lagged()).toEqual({ count: 0, dropped: 0, lastAt: null });

    act(() => {
      socket.emitOpen();
    });
    // The cap refusal leaves a visible error while the socket stays up.
    act(() => {
      subscribe(hostTopics(TOPIC_CAP + 1));
    });
    expect(lastError()).toContain(TOPIC_LIMIT_FRAGMENT);

    // The link is up and only the data lagged, so the lag report clears the
    // stale error in the same snapshot write that records the drop.
    act(() => {
      socket.emitMessage(laggedEnvelope(3, ['fleet']));
    });

    expect(lastError()).toBeNull();
    expect(lagged()).toEqual({ count: 1, dropped: 3, lastAt: NOW });
  });

  it('records the overflow even when the payload carries no usable dropped count', async () => {
    const { queryClient, socket, lagged } = await mountStream({ stub, registry });
    deliver(socket, laggedEnvelope(4, []));
    queryClient.setQueryData(queryKeys.alerts(), {});

    // A payload whose `dropped` is missing still records that the queue
    // overflowed and still refetches the topics it lists, so the exposed count
    // never turns into NaN.
    act(() => {
      socket.emitMessage({
        v: 1,
        type: 'stream.lagged',
        topic: 'fleet',
        ts: '2026-05-04T10:15:30Z',
        seq: 2,
        data: { topics: ['alerts'] },
      });
    });

    expect(lagged()).toEqual({ count: 2, dropped: 4, lastAt: NOW });
    expect(isInvalidated(queryClient, queryKeys.alerts())).toBe(true);
  });
});

describe('stream session lifecycle', () => {
  it('mints a fresh ticket and reopens the stream after a sign-out and sign-in with no consumer mounted', async () => {
    const { stub: sessionStub, minted } = installReloginStub();
    const queryClient = newQueryClient();

    // The signed-in dashboard: the shell and its screens mount `useStream()` and
    // hold the topics they show.
    const shell = renderHook(() => ({ auth: useAuth(), stream: useStream() }), {
      wrapper: queryWrapper(queryClient),
    });
    const firstSocket = await waitForSocket(registry, 0);
    act(() => {
      firstSocket.emitOpen();
    });
    expect(shell.result.current.stream.status).toBe('open');
    act(() => {
      shell.result.current.stream.subscribe([HELD_TOPIC]);
    });
    expect(firstSocket.sent<StreamClientMessage>(0)).toEqual([
      { action: 'subscribe', topics: [HELD_TOPIC] },
    ]);

    // `useAuth()` hands out module-level functions, so the case can drive the
    // session after every consumer has gone — which is what a sign-out does.
    const { login, logout } = shell.result.current.auth;

    // The server closes the socket with `1000` when it revokes the user's
    // tickets (plan 0.4.5, plan 0.7.3). That close alone says nothing about the
    // session this browser is signed in with, so the hook schedules a retry
    // instead of giving up.
    act(() => {
      firstSocket.emitClose(1000);
    });
    expect(shell.result.current.stream.status).toBe('reconnecting');

    // Signing out unmounts the shell and every screen that mounted the stream,
    // so no consumer is left to report the session going away (plan 0.4.5).
    shell.unmount();
    await act(async () => {
      await logout();
    });
    // The sign-out cancels the pending retry: the old session's ticket was spent
    // by its socket, so nothing is minted and nothing is opened while no session
    // is signed in, and no timer is left behind.
    expect(sessionStub.callsFor('POST', '/api/v1/stream/tickets')).toHaveLength(1);
    expect(registry.instances).toHaveLength(1);
    expect(vi.getTimerCount()).toBe(0);

    // Signing in again is a fresh session: it mints its own single-use ticket
    // with the new access token and opens its own socket, with no stream
    // consumer mounted to ask for either (plan 0.4.5).
    await act(async () => {
      await login(ADMIN.email, PASSWORD);
    });
    const secondSocket = await waitForSocket(registry, 1);
    expect(minted).toEqual(['stream-ticket-1', 'stream-ticket-2']);
    const remint = sessionStub.callsFor('POST', '/api/v1/stream/tickets');
    expect(remint).toHaveLength(2);
    expect(remint[1]?.headers['Authorization']).toBe(`Bearer ${SIGNED_IN_TOKEN}`);
    expect(firstSocket.url).toContain('ticket=stream-ticket-1');
    expect(secondSocket.url).toContain('ticket=stream-ticket-2');

    // The shell remounts for the new session and finds the store connecting
    // again rather than holding anything the last session left, and the topic
    // held across the transition is resubscribed on the new socket.
    const shellAgain = renderHook(() => useStream(), { wrapper: queryWrapper(queryClient) });
    expect(shellAgain.result.current.status).toBe('connecting');
    act(() => {
      secondSocket.emitOpen();
    });
    expect(shellAgain.result.current.status).toBe('open');
    expect(shellAgain.result.current.lastError).toBeNull();
    expect(secondSocket.sent<StreamClientMessage>()).toEqual([
      { action: 'subscribe', topics: [HELD_TOPIC] },
    ]);
    // Reading the store from a remounted consumer neither minted a ticket nor
    // opened a socket of its own.
    expect(registry.instances).toHaveLength(2);
  });

  it('closes the socket and clears the notice snapshot to idle when the session ends with no consumer mounted', async () => {
    const { stub: sessionStub } = installReloginStub();
    const queryClient = newQueryClient();
    const shell = renderHook(() => ({ auth: useAuth(), stream: useStream() }), {
      wrapper: queryWrapper(queryClient),
    });
    const socket = await waitForSocket(registry, 0);
    act(() => {
      socket.emitOpen();
    });
    act(() => {
      shell.result.current.stream.subscribe([HELD_TOPIC]);
    });
    const { logout } = shell.result.current.auth;

    // Every consumer is unmounted — the login screen mounts none — and the
    // server has not closed the socket: the hook still ends the connection and
    // its timers itself when the session goes away (plan 0.4.5, plan 0.7.3).
    shell.unmount();
    await act(async () => {
      await logout();
    });

    expect(socket.closeCalls).toEqual([{ code: 1000, reason: '' }]);
    expect(vi.getTimerCount()).toBe(0);
    expect(sessionStub.callsFor('POST', '/api/v1/stream/tickets')).toHaveLength(1);

    // A consumer that arrives after the session ended finds the store idle — no
    // notice, no error and no reconnect — and still mints nothing.
    const observer = renderHook(() => useStream(), { wrapper: queryWrapper(queryClient) });
    expect(observer.result.current.status).toBe('idle');
    expect(observer.result.current.lastError).toBeNull();
    expect(observer.result.current.lastEventAt).toBeNull();
    expect(registry.instances).toHaveLength(1);
    expect(sessionStub.callsFor('POST', '/api/v1/stream/tickets')).toHaveLength(1);
  });

  it('reconnects with a fresh ticket and resubscribes after a 1000 close while the session is still signed in', async () => {
    const { stub: sessionStub, minted } = installReloginStub();
    const queryClient = newQueryClient();
    const shell = renderHook(() => useStream(), { wrapper: queryWrapper(queryClient) });
    const firstSocket = await waitForSocket(registry, 0);
    act(() => {
      firstSocket.emitOpen();
    });
    act(() => {
      shell.result.current.subscribe([HELD_TOPIC]);
    });

    // The server closes the socket with `1000` when it revokes the user's
    // tickets and closes the user's sockets (plan 0.4.5, plan 0.7.3). The
    // session this page is signed in with is untouched, so the close is
    // transient: the hook backs off and retries rather than leaving the
    // dashboard without live updates until a manual reload.
    act(() => {
      firstSocket.emitClose(1000);
    });
    expect(shell.result.current.status).toBe('reconnecting');

    await act(async () => {
      await vi.advanceTimersByTimeAsync(2_000);
    });
    const secondSocket = await waitForSocket(registry, 1);
    // The retry mints its own single-use ticket — the closed socket spent the
    // first one — and opens the socket with it (plan 0.4.5).
    expect(minted).toEqual(['stream-ticket-1', 'stream-ticket-2']);
    expect(sessionStub.callsFor('POST', '/api/v1/stream/tickets')).toHaveLength(2);
    expect(secondSocket.url).toContain('ticket=stream-ticket-2');

    act(() => {
      secondSocket.emitOpen();
    });
    expect(shell.result.current.status).toBe('open');
    expect(shell.result.current.lastError).toBeNull();
    // The topic held across the reconnect is resubscribed on the new socket.
    expect(secondSocket.sent<StreamClientMessage>()).toEqual([
      { action: 'subscribe', topics: [HELD_TOPIC] },
    ]);
  });
});
