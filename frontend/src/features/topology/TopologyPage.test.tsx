/**
 * Behavioural tests for the topology page (`TopologyPage.tsx`) — the failure
 * state that must stay on screen across the 30-second poll (AAP 0.4.5, 0.7.5,
 * 0.14.1).
 *
 * The page reads `GET /api/v1/topology` on the 30 s cadence `useTopology`
 * carries. A failed read that holds no snapshot kept its error sentence only
 * until the next poll: query-core clears `error` and reports `status: 'pending'`
 * while it fetches a query that holds no `data` (`fetchState`), so the page fell
 * back to the loading message for the length of the request. The case below
 * holds the poll's answer open and asserts the error state and its retry stay on
 * screen with no loading message or loading marker, then recovers to the graph
 * and the node list when the poll answers.
 *
 * Determinism (AAP 0.14.2): each case installs its own fetch stub through
 * `test/render.tsx` and renders through `renderWithProviders` inside a fresh
 * query cache, so no cache or handler table outlives it; the auth and stream
 * stores are reset around every case, and the clock is Vitest's fake clock
 * rather than the wall clock.
 */
import { act, screen, within } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import type { TopologyLink, TopologyNode, TopologySnapshot } from '../../api/types';
import { resetAuthForTests } from '../../hooks/useAuth';
import { resetStreamForTests } from '../../hooks/useStream';
import { createFetchStub, renderWithProviders } from '../../test/render';
import type { FetchStub, StubResponse } from '../../test/render';
import { TopologyPage } from './TopologyPage';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** The path the topology endpoint answers on (AAP 0.7.3). */
const TOPOLOGY_PATH = '/api/v1/topology';

/**
 * The 30-second topology poll cadence `useTopology` carries (AAP 0.4.5). It is
 * the hook's own constant in `api/queries.ts`; the case advances the fake clock
 * by exactly this interval so the cadence is asserted, not changed.
 */
const TOPOLOGY_POLL_MS = 30_000;

/** The uniform error envelope the API sends on a non-2xx response (AAP 0.7.3). */
function errorEnvelope(code: string, message: string): object {
  return { error: { code, message, details: {} } };
}

/** The server's own sentence for the failed read this case stages. */
const TOPOLOGY_FAILURE = 'The topology snapshot could not be read from the store.';

/** The loading sentence the page states while it holds no snapshot (AAP 0.7.5). */
const LOADING_MESSAGE = 'Loading the topology snapshot…';

/** The label of the retry action the error state carries. */
const RETRY_LABEL = 'Retry';

/** One managed host node in the snapshot the held poll answers with. */
const HOST_NODE: TopologyNode = {
  id: 'host-a',
  kind: 'host',
  label: 'sim-host-a',
  status: 'up',
  ports: [8080],
  stale: false,
};

/** The external leaf the host connected to. */
const EXTERNAL_NODE: TopologyNode = {
  id: 'external-1',
  kind: 'external',
  label: '203.0.113.7',
  status: null,
  ports: [],
  stale: false,
};

/** The snapshot's one established connection. */
const LINK: TopologyLink = {
  source: HOST_NODE.id,
  target: EXTERNAL_NODE.id,
  ports: [443],
  established_count: 2,
};

/** The snapshot the held poll answers with. */
const SNAPSHOT: TopologySnapshot = {
  nodes: [HOST_NODE, EXTERNAL_NODE],
  links: [LINK],
  generated_at: '2026-05-04T10:15:00.000Z',
  stale: false,
};

/* ============================================================================
 * Harness
 * ========================================================================== */

/** One topology answer the case decides when to send. */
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

/** Installs a fetch stub over the case's topology handler and renders the page. */
function mountPage(topology: () => StubResponse | Promise<StubResponse>): FetchStub {
  const stub = createFetchStub({ 'GET /api/v1/topology': topology });
  stub.install();
  renderWithProviders(<TopologyPage />);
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

describe('TopologyPage: a failed read stays on screen while its poll is in flight', () => {
  it('keeps the error state and its retry, with no loading message, until the poll answers', async () => {
    const held = holdResponse();
    let reads = 0;
    const stub = mountPage(() => {
      reads += 1;
      if (reads === 1) {
        return { status: 503, body: errorEnvelope('store_unavailable', TOPOLOGY_FAILURE) };
      }
      // The 30 s poll: the case decides when the answer arrives.
      return reads === 2 ? held.promise : { body: SNAPSHOT };
    });

    // The first read fails: the page states the server's own sentence with a
    // retry and no loading message (AAP 0.7.5, 0.14.1).
    await waitUntil(() => {
      expect(screen.getByRole('alert')).toHaveTextContent(TOPOLOGY_FAILURE);
    });
    expect(screen.getByRole('button', { name: RETRY_LABEL })).toBeInTheDocument();
    expect(screen.queryByText(LOADING_MESSAGE)).toBeNull();
    expect(stub.callsFor('GET', TOPOLOGY_PATH)).toHaveLength(1);

    // Advance one poll interval: the second read is issued and held open.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(TOPOLOGY_POLL_MS);
    });
    await waitUntil(() => {
      expect(stub.callsFor('GET', TOPOLOGY_PATH)).toHaveLength(2);
    });

    // WHILE that poll is in flight the query holds no data and query-core has
    // cleared its error and reported `pending`. The page must keep the failure
    // and its retry instead of swapping to the loading message (AAP 0.4.5,
    // 0.7.5, 0.14.1).
    expect(screen.getByRole('alert')).toHaveTextContent(TOPOLOGY_FAILURE);
    expect(screen.getByRole('button', { name: RETRY_LABEL })).toBeInTheDocument();
    expect(screen.queryByText(LOADING_MESSAGE)).toBeNull();
    // The loading state message renders with `role="status"` and `aria-busy`, so
    // neither may be on screen while the failure is being shown.
    expect(screen.queryByRole('status')).toBeNull();
    expect(document.querySelector('[aria-busy="true"]')).toBeNull();

    // The held poll answers with the snapshot: the failure clears, the graph
    // and the node list render and no loading marker remains.
    await act(async () => {
      held.release({ body: SNAPSHOT });
      await vi.advanceTimersByTimeAsync(0);
    });
    await waitUntil(() => {
      expect(screen.getByRole('table')).toBeInTheDocument();
    });
    const nodeList = screen.getByRole('table');
    expect(within(nodeList).getByText(HOST_NODE.label)).toBeInTheDocument();
    expect(within(nodeList).getAllByRole('row')).toHaveLength(3);
    expect(nodeList).toHaveTextContent(EXTERNAL_NODE.label);
    expect(screen.getByRole('img')).toHaveAttribute(
      'aria-label',
      'Topology graph: 1 host, 1 external endpoint, 1 connection',
    );
    expect(screen.queryByRole('alert')).toBeNull();
    expect(screen.queryByText(TOPOLOGY_FAILURE)).toBeNull();
    expect(screen.queryByText(LOADING_MESSAGE)).toBeNull();
    expect(document.querySelector('[aria-busy="true"]')).toBeNull();
  });
});
