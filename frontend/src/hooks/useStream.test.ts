/**
 * Unit tests for the dashboard's push channel (`frontend/src/hooks/useStream.ts`;
 * AAP 0.4.5 the `/api/v1/stream` envelope and its topics, 0.14.1 the stream
 * hook only invalidating the query cache).
 *
 * Two payloads this module dispatches are pinned to what their producers
 * actually publish: a `service.health` envelope carries
 * `{service_id, signature, status, latency_ms}` on topic `host:<host_id>`
 * (`backend/app/services/discovery.py`), so the changed host comes from the
 * topic; and a `deployment.status` envelope carries `to_sha`, which the
 * producer sends as `null` when no commit was resolved
 * (`backend/app/services/deployments.py`) — an envelope that omits the key is
 * still accepted. Both cases drive the real
 * module over the real `api/client.ts`, with only `fetch` and `WebSocket`
 * replaced by the hand-written doubles in `src/test/render.tsx` — AAP 0.5.4
 * pins no mocking library.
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
import type { AuthUser, StreamEnvelope } from '../api/types';
import { createFetchStub, installWebSocketFake } from '../test/render';
import type { FakeWebSocket, FetchStub, WebSocketFakeRegistry } from '../test/render';
import { resetAuthForTests } from './useAuth';
import { resetStreamForTests, useStream } from './useStream';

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
      return { queryClient, socket, lastEventAt: () => result.current.lastEventAt };
    }
  }
  throw new Error('useStream() opened no socket: the auth or ticket bootstrap did not settle');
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
});
