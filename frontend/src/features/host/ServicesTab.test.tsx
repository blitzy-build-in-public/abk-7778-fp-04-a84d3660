/**
 * Behavioural tests for the host-detail services tab (`ServicesTab.tsx`) —
 * the failure state that must stay on screen across the 30-second poll
 * (AAP 0.4.5, 0.7.5, 0.14.1).
 *
 * The tab reads `GET /api/v1/services?host_id=` on the 30 s cadence the plan
 * pairs with the pushed `host:<id>` invalidation. A failed read that holds no
 * rows kept its error sentence only until the next poll: query-core clears
 * `error` and reports `status: 'pending'` while it fetches a query that holds no
 * `data` (`fetchState`), so the card fell back to the loading table for the
 * length of the request. The case below holds the poll's answer open and
 * asserts the error state survives the whole request, with no loading table and
 * no loading marker on screen, then recovers to the rows when the poll answers.
 *
 * Determinism (AAP 0.14.2): each case installs its own fetch stub through
 * `test/render.tsx` and renders through `renderWithProviders` inside a fresh
 * query cache under a route supplying the host id, so no cache, handler table
 * or route entry outlives it; the auth and stream stores are reset around every
 * case, and the clock is Vitest's fake clock rather than the wall clock.
 */
import { act, screen, within } from '@testing-library/react';
import { Route, Routes } from 'react-router';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import type { ServiceWithStatus } from '../../api/types';
import { resetAuthForTests } from '../../hooks/useAuth';
import { resetStreamForTests } from '../../hooks/useStream';
import { createFetchStub, renderWithProviders } from '../../test/render';
import type { FetchStub, StubResponse } from '../../test/render';
import { ServicesTab } from './ServicesTab';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** The host the services belong to: a ULID, as `hosts.id` is. */
const HOST_ID = '01J9Z0HOST0000000000000001';

/** The path the services endpoint answers on (AAP 0.7.3). */
const SERVICES_PATH = '/api/v1/services';

/**
 * The 30-second services poll cadence `useServices` carries (AAP 0.4.5). It is
 * the hook's own constant in `api/queries.ts`; the case advances the fake clock
 * by exactly this interval so the cadence is asserted, not changed.
 */
const SERVICES_POLL_MS = 30_000;

/** The uniform error envelope the API sends on a non-2xx response (AAP 0.7.3). */
function errorEnvelope(code: string, message: string): object {
  return { error: { code, message, details: {} } };
}

/** The server's own sentence for the failed read this case stages. */
const SERVICES_FAILURE = 'The service inventory for this host could not be read.';

/** The default loading sentence of a `StateMessage kind="loading"` (Table's own). */
const LOADING_MESSAGE = 'Loading…';

/** One discovered service, as `GET /api/v1/services` reports it. */
function serviceRow(
  id: number,
  signature: string,
  displayName: string,
  status: ServiceWithStatus['status'],
): ServiceWithStatus {
  return {
    service: {
      id,
      signature,
      display_name: displayName,
      // Every simulated host reports no systemd unit (AAP 0.4.3, 0.10.1).
      unit: null,
      first_seen_at: '2026-05-04T09:00:00.000Z',
      last_seen_at: '2026-05-04T10:15:00.000Z',
      status,
      ports: [80],
    },
    status,
    last_check: '2026-05-04T10:15:00.000Z',
  };
}

/** The two services the held poll answers with. */
const SERVICE_NGINX = serviceRow(1, 'nginx', 'nginx', 'ok');
const SERVICE_REDIS = serviceRow(2, 'redis', 'redis', 'degraded');

/* ============================================================================
 * Harness
 * ========================================================================== */

/** One services answer the case decides when to send. */
interface HeldResponse {
  /** Handed back to the stub, which awaits it before it builds a `Response`. */
  readonly promise: Promise<StubResponse>;
  /** Sends the answer, letting the in-flight request finish. */
  readonly release: (response: StubResponse) => void;
}

/** Builds a response the case releases when it has finished asserting. */
function holdResponse(): HeldResponse {
  let send: ((response: StubResponse) => void) | null = null;
  const promise = new Promise<StubResponse>((resolve) => {
    send = resolve;
  });
  return {
    promise,
    release: (response: StubResponse): void => {
      send?.(response);
    },
  };
}

/**
 * Let the promise chains a case started settle, and run the zero-delay
 * `setTimeout` TanStack Query schedules its notifications with: the fake clock
 * runs a timer scheduled at the current instant only once it moves past it, so
 * the advance is one millisecond rather than none, and a held poll still leaves
 * the 30 s cadence untouched (AAP 0.14.2).
 */
async function settle(): Promise<void> {
  await act(async () => {
    await vi.advanceTimersByTimeAsync(1);
  });
}

/**
 * Poll `assert` across those advances until it stops throwing, so a case waits
 * for the state it describes rather than for a duration. The assertion's own
 * failure is re-thrown once the passes run out.
 */
async function waitUntil(assert: () => void, passes = 50): Promise<void> {
  for (let pass = 0; ; pass += 1) {
    try {
      assert();
      return;
    } catch (error) {
      if (pass >= passes) {
        throw error instanceof Error ? error : new Error(String(error));
      }
    }
    await settle();
  }
}

/** Installs a fetch stub over the case's services handler and renders the tab at its route. */
function mountTab(services: () => StubResponse | Promise<StubResponse>): FetchStub {
  const stub = createFetchStub({ 'GET /api/v1/services': services });
  stub.install();
  renderWithProviders(
    <Routes>
      <Route path="/hosts/:id/services" element={<ServicesTab />} />
    </Routes>,
    { route: `/hosts/${HOST_ID}/services` },
  );
  return stub;
}

beforeEach(() => {
  // The auth and stream stores are module-scoped singletons, so neither may
  // carry over from an earlier case (AAP 0.14.2).
  resetAuthForTests();
  resetStreamForTests();
  // AAP 0.14.2: no wall clock. The 30 s poll starts only when a case advances
  // the fake clock, and the answer a case holds open pins the in-flight state.
  vi.useFakeTimers();
});

afterEach(() => {
  vi.useRealTimers();
  resetStreamForTests();
  resetAuthForTests();
  // The stub is installed with `vi.stubGlobal`, so removing it here keeps a
  // later case from answering through this one's handler table.
  vi.unstubAllGlobals();
});

/* ============================================================================
 * A failed read keeps its state while the poll is in flight
 * ========================================================================== */

describe('ServicesTab: a failed read stays on screen while its poll is in flight', () => {
  it('keeps the error state and shows no loading table until the poll answers', async () => {
    const held = holdResponse();
    let reads = 0;
    const stub = mountTab(() => {
      reads += 1;
      if (reads === 1) {
        return {
          status: 503,
          body: errorEnvelope('services_unavailable', SERVICES_FAILURE),
        };
      }
      // The 30 s poll: the case decides when the answer arrives.
      return reads === 2 ? held.promise : { body: [SERVICE_NGINX, SERVICE_REDIS] };
    });

    // The first read fails: the card states the server's own sentence with a
    // retry and no table (AAP 0.7.5, 0.14.1).
    await waitUntil(() => {
      expect(screen.getByRole('alert')).toHaveTextContent(SERVICES_FAILURE);
    });
    expect(screen.queryByRole('table')).toBeNull();
    expect(stub.callsFor('GET', SERVICES_PATH)).toHaveLength(1);

    // Advance one poll interval: the second read is issued and held open.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(SERVICES_POLL_MS);
    });
    await waitUntil(() => {
      expect(stub.callsFor('GET', SERVICES_PATH)).toHaveLength(2);
    });

    // WHILE that poll is in flight the query holds no data and query-core has
    // cleared its error and reported `pending`. The card must keep the failure
    // instead of swapping to the loading table (AAP 0.4.5, 0.7.5, 0.14.1).
    expect(screen.getByRole('alert')).toHaveTextContent(SERVICES_FAILURE);
    expect(screen.queryByRole('table')).toBeNull();
    // Neither the loading table nor a loading state message is on screen.
    expect(document.querySelector('[aria-busy="true"]')).toBeNull();
    expect(screen.queryByText(LOADING_MESSAGE)).toBeNull();

    // The held poll answers with the inventory: the failure clears and the rows
    // render with no loading marker beside them.
    await act(async () => {
      held.release({ body: [SERVICE_NGINX, SERVICE_REDIS] });
      await vi.advanceTimersByTimeAsync(0);
    });
    await waitUntil(() => {
      expect(screen.getByRole('table')).toBeInTheDocument();
    });
    const table = screen.getByRole('table');
    expect(within(table).getAllByRole('row')).toHaveLength(3);
    expect(table).toHaveTextContent('nginx');
    expect(table).toHaveTextContent('redis');
    expect(screen.queryByRole('alert')).toBeNull();
    expect(screen.queryByText(SERVICES_FAILURE)).toBeNull();
    expect(document.querySelector('[aria-busy="true"]')).toBeNull();
  });
});
