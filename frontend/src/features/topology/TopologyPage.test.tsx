/**
 * Behavioural tests for the topology page (`TopologyPage.tsx`) — the failure
 * state that must stay on screen across the 30-second poll (AAP 0.4.5, 0.7.5,
 * 0.14.1) and the heading structure every state of the screen states (AAP 0.6.5
 * accessible semantics, 0.7.5 Topology row).
 *
 * The page reads `GET /api/v1/topology` on the 30 s cadence `useTopology`
 * carries. A failed read that holds no snapshot kept its error sentence only
 * until the next poll: query-core clears `error` and reports `status: 'pending'`
 * while it fetches a query that holds no `data` (`fetchState`), so the page fell
 * back to the loading message for the length of the request. The first case
 * holds the poll's answer open and asserts the error state and its retry stay on
 * screen with no loading message or loading marker, then recovers to the graph
 * and the node list when the poll answers.
 *
 * The page passed its title to the panel as a plain string, and `Card` renders
 * its own `<h2>` for a title that is not already a heading, so the screen's only
 * heading was a second-level one. The parameterised case below walks the three
 * states the screen has before a snapshot is on it and asserts each starts the
 * heading order at a single h1 whose words name the page's one region.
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

/** The page's own title, which every state states as its single level-1 heading (AAP 0.7.5). */
const PAGE_TITLE = 'Topology';

/** Every heading element, so an assertion can read the document's heading order as a whole. */
const HEADING_ELEMENTS = 'h1, h2, h3, h4, h5, h6';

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

/* ============================================================================
 * The heading order starts at h1 in every state
 * ========================================================================== */

/** One state the screen can be in on its first read, with the way to reach it. */
interface ScreenState {
  /** The state's name, interpolated into the case's title. */
  readonly name: string;
  /** Mounts the page on a stub that produces the state and waits for it to show. */
  readonly stage: () => Promise<void>;
}

/**
 * The three states the screen has before a snapshot is on it: `useTopology`
 * holds no data while the first read is in flight, reports the failure when
 * that read fails, and hands over the snapshot once it answers (AAP 0.7.5,
 * 0.14.1). Each stage asserts the state it staged is on screen, so the heading
 * assertions below run against a screen that has settled.
 */
const SCREEN_STATES: readonly ScreenState[] = [
  {
    name: 'first read held open',
    stage: async () => {
      // The answer is never released, so the in-flight state is what stays.
      const held = holdResponse();
      mountPage(() => held.promise);
      await waitUntil(() => {
        expect(screen.getByRole('status')).toHaveTextContent(LOADING_MESSAGE);
      });
    },
  },
  {
    name: 'first read failed',
    stage: async () => {
      mountPage(() => ({
        status: 503,
        body: errorEnvelope('store_unavailable', TOPOLOGY_FAILURE),
      }));
      await waitUntil(() => {
        expect(screen.getByRole('alert')).toHaveTextContent(TOPOLOGY_FAILURE);
      });
    },
  },
  {
    name: 'first read answered',
    stage: async () => {
      mountPage(() => ({ body: SNAPSHOT }));
      await waitUntil(() => {
        expect(screen.getByRole('table')).toBeInTheDocument();
      });
    },
  },
];

/**
 * The level of every heading in the document, in document order — `1` for an
 * `h1`, `2` for an `h2` and so on — so a case can state the order of the whole
 * page rather than one element of it (AAP 0.6.5 accessible semantics).
 */
function headingLevels(): number[] {
  return Array.from(document.querySelectorAll(HEADING_ELEMENTS), (element) =>
    Number(element.tagName.slice(1)),
  );
}

describe('TopologyPage: the heading order starts at h1 in every state', () => {
  it.each(SCREEN_STATES)('states the page title as its single h1 ($name)', async (state) => {
    await state.stage();

    // One level-1 heading, and it is the page title: the card's own `<h2>` is
    // gone, so the screen no longer starts at level 2 with no level-1 heading
    // above it (AAP 0.6.5, 0.7.5).
    const levelOne = screen.getAllByRole('heading', { level: 1 });
    expect(levelOne).toHaveLength(1);
    expect(levelOne[0]?.textContent).toBe(PAGE_TITLE);

    // The page's heading order starts at level 1, and nothing precedes the h1:
    // the first heading in document order is the page title, and no second
    // level-1 heading follows it.
    const levels = headingLevels();
    expect(levels[0]).toBe(1);
    expect(levels.filter((level) => level === 1)).toHaveLength(1);

    // The page's outer section is the one landmark named "Topology" — the card
    // inside it carries no name of its own once it renders the caller's heading,
    // which is what keeps `getByRole` from finding two landmarks by that name —
    // and it holds the h1: the landmark and the heading announce the same words
    // (AAP 0.6.5, 0.7.5). The table's own scroll region is named for its caption
    // rather than for the page, so it is not a second page landmark.
    const region = screen.getByRole('region', { name: PAGE_TITLE });
    const regionLevelOne = within(region).getAllByRole('heading', { level: 1 });
    expect(regionLevelOne).toHaveLength(1);
    expect(regionLevelOne[0]).toBe(levelOne[0]);
  });
});
