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
 * The page renders exactly one level-1 heading and it is the page title: the
 * panel renders that heading rather than a level-2 heading of its own, so the
 * page's heading order starts at level 1. The parameterised case below walks
 * the three states the screen has before a snapshot is on it and asserts each
 * starts the heading order at a single h1 whose words name the page's one
 * region.
 *
 * Selecting a node — through the node list's keyboard activation or a pointer
 * click on its row — opens the node-detail panel for that node (AAP 0.10.2 row
 * 8). A host node shows the host summary read from `GET /api/v1/hosts/{id}`,
 * its listening ports sorted and deduplicated, and the link to its own page; a
 * host that stopped reporting keeps its last known ports and says so; an
 * external leaf states that no host detail exists for it and reads no host; the
 * panel's close control clears the selection; and a failed host read states the
 * server's sentence with a retry, or that the host was deleted for a `404`.
 *
 * Determinism (AAP 0.14.2): each case installs its own fetch stub through
 * `test/render.tsx` and renders through `renderWithProviders` inside a fresh
 * query cache, so no cache or handler table outlives it; the auth and stream
 * stores are reset around every case, and the clock is Vitest's fake clock
 * rather than the wall clock, pinned with `vi.setSystemTime` where a case
 * asserts a report age.
 */
import { act, fireEvent, screen, within } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import type {
  HostDetailResponse,
  HostSummary,
  TopologyLink,
  TopologyNode,
  TopologySnapshot,
} from '../../api/types';
import { resetAuthForTests } from '../../hooks/useAuth';
import { resetStreamForTests } from '../../hooks/useStream';
import { createFetchStub, renderWithProviders } from '../../test/render';
import type { FetchStub, StubHandler, StubResponse } from '../../test/render';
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

/** A second host reachable from `sim-host-a`, and the host it in turn reaches. */
const FILTER_HOST_B_NODE: TopologyNode = {
  id: 'host-b',
  kind: 'host',
  label: 'sim-host-b',
  status: 'up',
  ports: [8080, 5432],
  stale: false,
};

const FILTER_HOST_C_NODE: TopologyNode = {
  id: 'host-c',
  kind: 'host',
  label: 'sim-host-c',
  status: 'up',
  ports: [22],
  stale: false,
};

/** The two inter-host connections the filter cases narrow. */
const HOST_A_TO_B_LINK: TopologyLink = {
  source: HOST_NODE.id,
  target: FILTER_HOST_B_NODE.id,
  ports: [5432],
  established_count: 1,
};

const HOST_B_TO_C_LINK: TopologyLink = {
  source: FILTER_HOST_B_NODE.id,
  target: FILTER_HOST_C_NODE.id,
  ports: [22],
  established_count: 1,
};

/**
 * A four-node snapshot — three hosts in a chain and the external leaf
 * `sim-host-a` reaches — so a host filter narrows it the way a real snapshot
 * narrows: `sim-host-a` keeps itself, `sim-host-b` and the external leaf, and
 * drops `sim-host-c` with the edge that touches it.
 */
const FILTER_SNAPSHOT: TopologySnapshot = {
  nodes: [HOST_NODE, FILTER_HOST_B_NODE, FILTER_HOST_C_NODE, EXTERNAL_NODE],
  links: [HOST_A_TO_B_LINK, HOST_B_TO_C_LINK, LINK],
  generated_at: SNAPSHOT.generated_at,
  stale: false,
};

/** The footer summary of {@link FILTER_SNAPSHOT} with no filter applied. */
const UNFILTERED_FOOTER =
  '3 hosts · 1 external endpoint · 2 inter-host connections · 3 connections in total';

/** The footer summary once the host filter has narrowed it to `sim-host-a`. */
const HOST_FILTERED_FOOTER =
  '2 hosts · 1 external endpoint · 1 inter-host connection · 2 connections shown';

/** The status sentence the same host filter puts under the toolbar. */
const HOST_FILTERED_STATUS = 'Showing 3 of 4 nodes and 2 of 3 connections.';

/** The graph's accessible name for the same filtered view. */
const HOST_FILTERED_GRAPH_LABEL = 'Topology graph: 2 hosts, 1 external endpoint, 2 connections';

/** The labels of the toolbar's host and port filter fields. */
const HOST_FILTER_LABEL = 'Host';
const PORT_FILTER_LABEL = 'Port';

/** The graph's accessible name for the whole {@link SNAPSHOT}. */
const FULL_GRAPH_LABEL = 'Topology graph: 1 host, 1 external endpoint, 1 connection';

/** The field message a port entry with a leading zero earns (AAP 0.14.1). */
const LEADING_ZERO_MESSAGE = 'Enter the port without leading zeros, for example 8080.';

/** The field message a non-integer or out-of-range port entry earns. */
const RANGE_MESSAGE = 'Enter a port number between 1 and 65535.';

/** One port entry the field must refuse, and the message it states for it. */
interface InvalidPortEntry {
  /** The entry's name, interpolated into the case's title. */
  readonly name: string;
  /** The text typed into the port field. */
  readonly text: string;
  /** The message the field must state for that text. */
  readonly error: string;
}

/**
 * The port texts the field refuses without applying a filter: digits with a
 * leading zero are not a canonical port literal, `99999` is above the range and
 * a bare `0` is below it (AAP 0.7.5, 0.14.1).
 */
const INVALID_PORT_ENTRIES: readonly InvalidPortEntry[] = [
  { name: 'leading zeros', text: '000001', error: LEADING_ZERO_MESSAGE },
  { name: 'above the port range', text: '99999', error: RANGE_MESSAGE },
  { name: 'zero', text: '0', error: RANGE_MESSAGE },
];

/** The port text that matches {@link HOST_NODE}'s one listening port. */
const MATCHING_PORT = '8080';

/** The status sentence, graph label and footer summary once {@link MATCHING_PORT} filters {@link SNAPSHOT}. */
const PORT_FILTERED_STATUS = 'Showing 1 of 2 nodes and 0 of 1 connections.';
const PORT_FILTERED_GRAPH_LABEL = 'Topology graph: 1 host, 0 external endpoints, 0 connections';
const PORT_FILTERED_FOOTER =
  '1 host · 0 external endpoints · 0 inter-host connections · 0 connections shown';

/** The path pattern the detail panel's host-summary read answers on (AAP 0.7.3). */
const HOST_DETAIL_PATH = '/api/v1/hosts/:id';

/** The caption of the node-list table the page renders beneath the graph. */
const NODE_LIST_CAPTION = 'Nodes in this snapshot';

/** The caption of the detail panel's listening-ports table. */
const LISTENING_PORTS_CAPTION = 'Listening ports';

/** The accessible-name prefix of the detail panel's region. */
const DETAIL_REGION_PREFIX = 'Node detail: ';

/** The panel's close control and its link to the host's own page. */
const CLOSE_DETAIL_LABEL = 'Close detail';
const OPEN_HOST_LINK_LABEL = 'Open host detail';

/** The report sentence a host with no receipt time earns, with no clock in it (AAP 0.14.2). */
const NO_REPORT_SENTENCE = 'No report received yet (interval 30 s)';

/** The facts the host summary answers with, so the panel asserts concrete values. */
const AGENT_VERSION = '1.4.2';
const OPEN_ALERTS = 3;

/** The default report interval every host row answers with (AAP 0.4.2). */
const REPORT_INTERVAL_SECONDS = 30;

/**
 * The host row the panel's own read answers with for the selected host. The
 * receipt time is `null` so the report line is the deterministic "no report
 * received yet" sentence rather than an age measured against the clock.
 */
const PANEL_HOST: HostSummary = {
  id: HOST_NODE.id,
  name: HOST_NODE.label,
  status: 'up',
  last_report_at: null,
  report_interval_seconds: REPORT_INTERVAL_SECONDS,
  clock_offset_ms: 0,
  agent_version: AGENT_VERSION,
  token_last_four: null,
  token_created_at: null,
  token_revoked_at: null,
  open_alerts: OPEN_ALERTS,
  labels: {},
};

/** `GET /api/v1/hosts/:id` as the healthy host answers it (AAP 0.7.3). */
const PANEL_HOST_DETAIL: HostDetailResponse = {
  host: PANEL_HOST,
  counts: { open_alerts: OPEN_ALERTS, services: 2, deployments: 1, log_sources: 1 },
  latest_metrics: {
    collected_at: null,
    cpu_percent: null,
    mem_percent: null,
    disk_percent: null,
    net_recv_bps: null,
    net_sent_bps: null,
  },
};

/**
 * A host node whose ports arrive unsorted with a duplicate and a non-positive
 * entry: the detail panel must list the positive, unique ports in ascending
 * order (AAP 0.10.2 row 8 — "each host's open ports listed").
 */
const SELECTED_HOST_NODE: TopologyNode = {
  id: HOST_NODE.id,
  kind: 'host',
  label: HOST_NODE.label,
  status: 'up',
  ports: [8443, 443, 8443, 80, 0],
  stale: false,
};

/** The port cells the detail panel must list for {@link SELECTED_HOST_NODE}. */
const SORTED_PORTS = ['80', '443', '8443'];

/** The snapshot the node-detail cases select from: the host node and the external leaf it reached. */
const DETAIL_SNAPSHOT: TopologySnapshot = {
  nodes: [SELECTED_HOST_NODE, EXTERNAL_NODE],
  links: [LINK],
  generated_at: SNAPSHOT.generated_at,
  stale: false,
};

/** The receipt time the stopped host's last report carries. */
const STOPPED_LAST_REPORT_AT = '2026-05-04T10:12:00.000Z';

/** The pinned clock: 210 s (seven 30 s intervals) after that report. */
const STOPPED_NOW = new Date('2026-05-04T10:15:30.000Z');

/** The report age the panel must state at {@link STOPPED_NOW}. */
const STOPPED_REPORT_SENTENCE = 'Last report 3 m 30 s ago (interval 30 s)';

/** A host node the liveness sweep marked down, still carrying the ports it last reported. */
const STOPPED_HOST_NODE: TopologyNode = {
  id: 'host-b',
  kind: 'host',
  label: 'sim-host-b',
  status: 'down',
  ports: [8080, 443],
  stale: false,
};

/** The staleness marker the panel states beside a down host's last known ports (AAP 0.10.2 row 8). */
const STOPPED_PORTS_NOTE = 'This host is down — these are the last known ports.';

/** `GET /api/v1/hosts/:id` as the stopped host answers it. */
const STOPPED_HOST_DETAIL: HostDetailResponse = {
  ...PANEL_HOST_DETAIL,
  host: {
    ...PANEL_HOST,
    id: STOPPED_HOST_NODE.id,
    name: STOPPED_HOST_NODE.label,
    status: 'down',
    last_report_at: STOPPED_LAST_REPORT_AT,
  },
};

/** The snapshot the stopped-host case selects from: one down host and no links. */
const STOPPED_SNAPSHOT: TopologySnapshot = {
  nodes: [STOPPED_HOST_NODE],
  links: [],
  generated_at: SNAPSHOT.generated_at,
  stale: false,
};

/** The sentence an external leaf's detail panel states instead of host fields (AAP 0.7.5). */
const EXTERNAL_SENTENCE = `${EXTERNAL_NODE.label} is an external endpoint, not a managed host, so no host detail exists for it.`;

/** The server's own sentence for the failed host-summary read the error case stages. */
const HOST_DETAIL_FAILURE = 'The host summary could not be read from the store.';

/** The sentence a `404` host read earns: the host was deleted after the snapshot was built. */
const HOST_DELETED_SENTENCE = `Host ${HOST_NODE.id} no longer exists — it was deleted after this topology snapshot was built.`;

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

/** Installs a fetch stub over the case's topology and host-detail handlers and renders the page. */
function mountPageWithHostDetail(
  topology: () => StubResponse | Promise<StubResponse>,
  hostDetail: StubHandler,
): FetchStub {
  const stub = createFetchStub({
    'GET /api/v1/topology': topology,
    [`GET ${HOST_DETAIL_PATH}`]: hostDetail,
  });
  stub.install();
  renderWithProviders(<TopologyPage />);
  return stub;
}

/**
 * The node-list table, named by its caption. Queries must scope to it: once a
 * node is selected the panel adds its own `Listening ports` table, and the
 * node's label also appears in the panel's heading.
 */
function nodeListTable(): HTMLElement {
  return screen.getByRole('table', { name: NODE_LIST_CAPTION });
}

/** The node-list row whose Node cell reads `label`. */
function nodeRow(label: string): HTMLElement {
  const row = within(nodeListTable()).getByText(label).closest('tr');
  if (row === null) {
    throw new Error(`the node list holds no row for ${label}`);
  }
  return row;
}

/** The node-detail panel's region for `label`, named by the panel's aria-label. */
function detailRegion(label: string): HTMLElement {
  return screen.getByRole('region', { name: `${DETAIL_REGION_PREFIX}${label}` });
}

/** Waits for the node list to be on screen with the case's snapshot. */
async function waitForNodeList(): Promise<void> {
  await waitUntil(() => {
    expect(nodeListTable()).toBeInTheDocument();
  });
}

/** One way an operator activates a node-list row, and the event that carries it (AAP 0.6.5). */
interface RowActivation {
  readonly name: string;
  readonly activate: (row: HTMLElement) => void;
}

/**
 * The three paths the `Table` primitive gives an interactive row: Enter and
 * Space on the row itself, and a pointer click anywhere in it (AAP 0.6.5). The
 * page passes the same `selectNode` to the graph's `onSelect` and the list's
 * `onRowClick`, so any one of them opens the selected node's detail panel (AAP
 * 0.10.2 row 8 — "node click opens the host").
 */
const ROW_ACTIVATIONS: readonly RowActivation[] = [
  {
    name: 'Enter on the row',
    activate: (row) => {
      fireEvent.keyDown(row, { key: 'Enter' });
    },
  },
  {
    name: 'Space on the row',
    activate: (row) => {
      fireEvent.keyDown(row, { key: ' ' });
    },
  },
  {
    name: 'a pointer click',
    activate: (row) => {
      fireEvent.click(row);
    },
  },
];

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
 * The footer reports the counts the status line and the graph label report
 * ========================================================================== */

describe('TopologyPage: the footer reports the counts of the shown nodes', () => {
  it('counts the filtered view in the footer once a host filter is applied', async () => {
    mountPage(() => ({ body: FILTER_SNAPSHOT }));
    await waitForNodeList();

    // With no filter the shown arrays are the snapshot, so the footer states the
    // snapshot's totals "in total" and no narrowed-view status sentence appears
    // (AAP 0.7.5).
    expect(screen.getByText(UNFILTERED_FOOTER)).toBeInTheDocument();
    expect(screen.queryByRole('status')).toBeNull();

    fireEvent.change(screen.getByLabelText(HOST_FILTER_LABEL), {
      target: { value: HOST_NODE.id },
    });

    // With the host filter applied, the status line, the graph's accessible
    // name and the footer all count the same shown nodes and connections, the
    // footer names its connection count as the shown one, and the node list
    // holds the same three rows (AAP 0.7.5).
    expect(screen.getByRole('status')).toHaveTextContent(HOST_FILTERED_STATUS);
    expect(screen.getByRole('img')).toHaveAttribute('aria-label', HOST_FILTERED_GRAPH_LABEL);
    expect(screen.getByText(HOST_FILTERED_FOOTER)).toBeInTheDocument();
    expect(screen.queryByText(/in total/)).toBeNull();
    expect(within(nodeListTable()).getAllByRole('row')).toHaveLength(4);
  });
});

/* ============================================================================
 * The port filter validates its text before it filters
 * ========================================================================== */

describe('TopologyPage: the port filter refuses text that is not a canonical port', () => {
  it.each(INVALID_PORT_ENTRIES)(
    'refuses $name ($text) with a message and applies no filter',
    async ({ text, error }) => {
      mountPage(() => ({ body: SNAPSHOT }));
      await waitForNodeList();

      fireEvent.change(screen.getByLabelText(PORT_FILTER_LABEL), { target: { value: text } });

      // The field states the message on its live region and marks the input
      // invalid, so the refusal is visible instead of a silent coercion (AAP
      // 0.14.1, 0.7.5).
      expect(screen.getByRole('alert')).toHaveTextContent(error);
      expect(screen.getByLabelText(PORT_FILTER_LABEL)).toHaveAttribute('aria-invalid', 'true');

      // No filter is applied: no "Showing" sentence appears, the whole snapshot
      // stays on the graph and in the node list, and the empty-filter state is
      // never reached.
      expect(screen.queryByRole('status')).toBeNull();
      expect(screen.getByRole('img')).toHaveAttribute('aria-label', FULL_GRAPH_LABEL);
      expect(within(nodeListTable()).getAllByRole('row')).toHaveLength(3);
      expect(screen.queryByText(/No nodes match the active filters/)).toBeNull();
    },
  );

  it('applies a canonical port and narrows the graph, the list and both counts', async () => {
    mountPage(() => ({ body: SNAPSHOT }));
    await waitForNodeList();

    fireEvent.change(screen.getByLabelText(PORT_FILTER_LABEL), {
      target: { value: MATCHING_PORT },
    });

    // The port is accepted with no message and no invalid state, and it narrows
    // the graph, the node list, the status sentence and the footer together
    // (AAP 0.7.5).
    expect(screen.queryByRole('alert')).toBeNull();
    expect(screen.getByLabelText(PORT_FILTER_LABEL)).not.toHaveAttribute('aria-invalid', 'true');
    expect(screen.getByRole('status')).toHaveTextContent(PORT_FILTERED_STATUS);
    expect(screen.getByRole('img')).toHaveAttribute('aria-label', PORT_FILTERED_GRAPH_LABEL);
    expect(screen.getByText(PORT_FILTERED_FOOTER)).toBeInTheDocument();
    expect(within(nodeListTable()).getAllByRole('row')).toHaveLength(2);
    expect(nodeListTable()).toHaveTextContent(HOST_NODE.label);
    expect(nodeListTable()).not.toHaveTextContent(EXTERNAL_NODE.label);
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

    // The page renders exactly one level-1 heading and it is the page title:
    // the card renders that heading rather than a level-2 heading of its own
    // (AAP 0.6.5, 0.7.5).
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

/* ============================================================================
 * Selecting a node opens the node-detail panel
 * ========================================================================== */

describe('TopologyPage: selecting a node opens the node-detail panel', () => {
  it.each(ROW_ACTIVATIONS)(
    'opens a host node with its host summary, sorted ports and host link ($name)',
    async ({ activate }) => {
      const stub = mountPageWithHostDetail(
        () => ({ body: DETAIL_SNAPSHOT }),
        () => ({ body: PANEL_HOST_DETAIL }),
      );
      await waitForNodeList();

      activate(nodeRow(SELECTED_HOST_NODE.label));

      // The panel's region, its heading and the host summary read from the API
      // all name the node the operator selected (AAP 0.10.2 row 8, 0.7.5).
      await waitUntil(() => {
        const region = detailRegion(SELECTED_HOST_NODE.label);
        expect(
          within(region).getByRole('heading', { level: 2, name: SELECTED_HOST_NODE.label }),
        ).toBeInTheDocument();
        expect(within(region).getByText(NO_REPORT_SENTENCE)).toBeInTheDocument();
      });
      const region = detailRegion(SELECTED_HOST_NODE.label);

      // The host summary's own facts: the snapshot's status, the agent version
      // and the open-alert count the host read answered with.
      expect(within(region).getByText('up')).toBeInTheDocument();
      expect(within(region).getByText('Agent version')).toBeInTheDocument();
      expect(within(region).getByText(AGENT_VERSION)).toBeInTheDocument();
      const alertsTerm = within(region).getByText('Open alerts');
      expect(alertsTerm.nextElementSibling?.textContent).toBe(String(OPEN_ALERTS));

      // The listening ports are the node's positive, unique ports in ascending
      // order, in a table captioned for its screen-reader name.
      const portsTable = within(region).getByRole('table', { name: LISTENING_PORTS_CAPTION });
      expect(
        within(portsTable).getByRole('columnheader', { name: 'Port' }),
      ).toBeInTheDocument();
      expect(within(portsTable).getAllByRole('cell').map((cell) => cell.textContent)).toEqual(
        SORTED_PORTS,
      );

      // The link targets the host's own page, and the panel issued exactly one
      // read of the host it describes.
      expect(within(region).getByRole('link', { name: OPEN_HOST_LINK_LABEL })).toHaveAttribute(
        'href',
        `/hosts/${SELECTED_HOST_NODE.id}`,
      );
      expect(stub.callsFor('GET', HOST_DETAIL_PATH)).toHaveLength(1);
      expect(stub.callsFor('GET', HOST_DETAIL_PATH)[0]?.path).toBe(
        `/api/v1/hosts/${SELECTED_HOST_NODE.id}`,
      );
    },
  );

  it('keeps a down host\'s last known ports and marks them stale in the panel', async () => {
    // AAP 0.14.2: the report age is derived at read time, so the case pins the
    // clock the age is measured against.
    vi.setSystemTime(STOPPED_NOW);
    mountPageWithHostDetail(
      () => ({ body: STOPPED_SNAPSHOT }),
      () => ({ body: STOPPED_HOST_DETAIL }),
    );
    await waitForNodeList();

    fireEvent.keyDown(nodeRow(STOPPED_HOST_NODE.label), { key: 'Enter' });

    await waitUntil(() => {
      const region = detailRegion(STOPPED_HOST_NODE.label);
      expect(within(region).getByText(STOPPED_REPORT_SENTENCE)).toBeInTheDocument();
      expect(within(region).getByText('report missing')).toBeInTheDocument();
    });
    const region = detailRegion(STOPPED_HOST_NODE.label);

    // The staleness marker sits inside the panel beside the ports that are
    // still listed: a host that stopped reporting keeps its last known ports
    // and says so (AAP 0.10.2 row 8, N3).
    expect(within(region).getByRole('status')).toHaveTextContent(STOPPED_PORTS_NOTE);
    const portsTable = within(region).getByRole('table', { name: LISTENING_PORTS_CAPTION });
    expect(within(portsTable).getAllByRole('cell').map((cell) => cell.textContent)).toEqual([
      '443',
      '8080',
    ]);
  });

  it('says an external leaf has no host detail and reads no host for it', async () => {
    const hostDetail = vi.fn((): StubResponse => ({ body: PANEL_HOST_DETAIL }));
    const stub = mountPageWithHostDetail(() => ({ body: SNAPSHOT }), hostDetail);
    await waitForNodeList();

    fireEvent.keyDown(nodeRow(EXTERNAL_NODE.label), { key: 'Enter' });

    await waitUntil(() => {
      expect(detailRegion(EXTERNAL_NODE.label)).toBeInTheDocument();
    });
    const region = detailRegion(EXTERNAL_NODE.label);

    // The leaf is an address, not a managed host: one sentence, no host fields
    // and no link to a host page that does not exist (AAP 0.7.5, 0.10.2 row 8).
    expect(within(region).getByText(EXTERNAL_SENTENCE)).toBeInTheDocument();
    expect(within(region).queryByRole('link', { name: OPEN_HOST_LINK_LABEL })).toBeNull();
    expect(within(region).queryByRole('table')).toBeNull();
    expect(hostDetail).not.toHaveBeenCalled();
    expect(stub.calls.filter((call) => call.path.startsWith('/api/v1/hosts'))).toHaveLength(0);
  });

  it('clears the selection when the panel\'s Close detail control is pressed', async () => {
    mountPageWithHostDetail(
      () => ({ body: DETAIL_SNAPSHOT }),
      () => ({ body: PANEL_HOST_DETAIL }),
    );
    await waitForNodeList();

    fireEvent.keyDown(nodeRow(SELECTED_HOST_NODE.label), { key: 'Enter' });
    await waitUntil(() => {
      expect(detailRegion(SELECTED_HOST_NODE.label)).toBeInTheDocument();
    });

    fireEvent.click(
      within(detailRegion(SELECTED_HOST_NODE.label)).getByRole('button', {
        name: CLOSE_DETAIL_LABEL,
      }),
    );

    // The panel is gone: the page's own close handler cleared the selection it
    // owns, and the node list stays on screen.
    await waitUntil(() => {
      expect(
        screen.queryByRole('region', {
          name: `${DETAIL_REGION_PREFIX}${SELECTED_HOST_NODE.label}`,
        }),
      ).toBeNull();
    });
    expect(nodeListTable()).toBeInTheDocument();
  });
});

/* ============================================================================
 * A failed host read is stated in the detail panel
 * ========================================================================== */

describe('TopologyPage: a failed host-summary read is stated in the detail panel', () => {
  it('shows the server\'s message with a retry that reads the host again', async () => {
    let reads = 0;
    const stub = mountPageWithHostDetail(
      () => ({ body: DETAIL_SNAPSHOT }),
      () => {
        reads += 1;
        if (reads === 1) {
          return { status: 500, body: errorEnvelope('store_unavailable', HOST_DETAIL_FAILURE) };
        }
        return { body: PANEL_HOST_DETAIL };
      },
    );
    await waitForNodeList();

    fireEvent.keyDown(nodeRow(SELECTED_HOST_NODE.label), { key: 'Enter' });

    await waitUntil(() => {
      const region = detailRegion(SELECTED_HOST_NODE.label);
      expect(within(region).getByRole('alert')).toHaveTextContent(HOST_DETAIL_FAILURE);
    });
    const region = detailRegion(SELECTED_HOST_NODE.label);
    // The snapshot's ports stay on screen through the failed host read.
    expect(
      within(region).getByRole('table', { name: LISTENING_PORTS_CAPTION }),
    ).toBeInTheDocument();

    fireEvent.click(within(region).getByRole('button', { name: RETRY_LABEL }));

    await waitUntil(() => {
      const retried = detailRegion(SELECTED_HOST_NODE.label);
      expect(within(retried).queryByRole('alert')).toBeNull();
      expect(within(retried).getByText(AGENT_VERSION)).toBeInTheDocument();
    });
    expect(stub.callsFor('GET', HOST_DETAIL_PATH)).toHaveLength(2);
  });

  it('states a deleted host and offers no retry for a 404', async () => {
    const stub = mountPageWithHostDetail(
      () => ({ body: DETAIL_SNAPSHOT }),
      () => ({ status: 404, body: errorEnvelope('not_found', 'Host not found') }),
    );
    await waitForNodeList();

    fireEvent.keyDown(nodeRow(SELECTED_HOST_NODE.label), { key: 'Enter' });

    await waitUntil(() => {
      const region = detailRegion(SELECTED_HOST_NODE.label);
      expect(within(region).getByRole('alert')).toHaveTextContent(HOST_DELETED_SENTENCE);
    });
    const region = detailRegion(SELECTED_HOST_NODE.label);
    expect(within(region).queryByRole('button', { name: RETRY_LABEL })).toBeNull();
    expect(
      within(region).getByRole('table', { name: LISTENING_PORTS_CAPTION }),
    ).toBeInTheDocument();
    expect(stub.callsFor('GET', HOST_DETAIL_PATH)).toHaveLength(1);
  });
});
