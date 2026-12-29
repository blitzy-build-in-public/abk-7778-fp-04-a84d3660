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
import type { AuthUser, StreamClientMessage, StreamEnvelope } from '../api/types';
import { createFetchStub, installWebSocketFake } from '../test/render';
import type { FakeWebSocket, FetchStub, WebSocketFakeRegistry } from '../test/render';
import { resetAuthForTests } from './useAuth';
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

/** Deliver one envelope the way the server does, then let React commit the hook's snapshot. */
function deliver(socket: FakeWebSocket, envelope: StreamEnvelope): void {
  act(() => {
    socket.emitOpen();
    socket.emitMessage(envelope);
  });
}

let stub: FetchStub;
let registry: WebSocketFakeRegistry;

beforeEach(() => {
  resetAuthForTests();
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
    queryClient.setQueryData(queryKeys.deployment(DEPLOYMENT_ID), {});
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
    expect(isInvalidated(queryClient, queryKeys.deployment(DEPLOYMENT_ID))).toBe(true);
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
    // `['host', id]` is the key the fleet overview's top-consumer panels read
    // with no poll interval of their own: this push is what keeps those metrics
    // within one report interval of the host (N5).
    expect(isInvalidated(queryClient, queryKeys.host(HOST_ID))).toBe(true);
    expect(isInvalidated(queryClient, queryKeys.host(OTHER_HOST_ID))).toBe(false);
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
    queryClient.setQueryData(queryKeys.deployment(DEPLOYMENT_ID), {});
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
    expect(isInvalidated(queryClient, queryKeys.deployment(DEPLOYMENT_ID))).toBe(false);

    deliver(socket, laggedEnvelope(5, ['alerts']));

    // A second overflow accumulates both counters, and the record is a fresh
    // object so a `useSyncExternalStore` consumer re-renders on the change.
    expect(lagged()).toEqual({ count: 2, dropped: 12, lastAt: NOW });
    expect(lagged()).not.toBe(first);
    expect(isInvalidated(queryClient, queryKeys.alerts())).toBe(true);
    expect(isInvalidated(queryClient, queryKeys.host(HOST_ID))).toBe(false);
    expect(isInvalidated(queryClient, queryKeys.deployment(DEPLOYMENT_ID))).toBe(false);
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
