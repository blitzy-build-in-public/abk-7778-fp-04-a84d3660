/**
 * Behavioural tests for `HostDetailPage.tsx` — the `/hosts/:id` layout route of
 * the dashboard (AAP 0.7.5 host detail rows, 0.7.1 `features/host/*`, 0.14.2
 * component tests for every screen that performs an action).
 *
 * The screen is the frame the six action-bearing host sections are mounted in
 * (metrics, containers, services, logs, deployments, terminal), and four things
 * it owns are pinned here:
 *
 * 1. The three states that stand in place of the whole layout: the loading
 *    message while the host read is in flight, "does not exist or was removed"
 *    under a level-1 heading for a `404` (or a route with no id at all), and
 *    the server's sentence with a Retry for any other failed read (AAP 0.14.1).
 *    A `404` is the server stating the host is gone, never a failed read to
 *    retry.
 * 2. The loaded layout: the breadcrumb link back to the fleet overview, the
 *    host header, the six section tabs as real links whose selection comes from
 *    the URL alone, and the child route rendered through `<Outlet/>` inside the
 *    `role="tabpanel"` every tab points `aria-controls` at and the panel names
 *    its selected tab after (finding CR2-F03). A refresh that fails while the
 *    host is on screen keeps the last data the server sent and says the view
 *    may be stale (AAP 0.14.1).
 * 3. The single `host:<id>` push subscription: held while the host is on
 *    screen, released through the disposer on unmount, and never held for a
 *    host the server said does not exist.
 * 4. The two pure route helpers, `tabItems` and `activeTabForPath`.
 *
 * Every case drives the real component, the real query hooks and the real
 * session and stream stores over the hand-written fetch and WebSocket doubles
 * in `src/test/render.tsx` (AAP 0.5.4 pins no mocking library). The module
 * stores are reset around each case, the doubles are uninstalled afterwards
 * and no clock is advanced, so no case depends on another's order or on a real
 * timer (AAP 0.14.2).
 */
import { act, fireEvent, screen, waitFor, within } from '@testing-library/react';
import type { ReactElement } from 'react';
import { Route, Routes } from 'react-router';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';

import { queryKeys } from '../../api/queries';
import type {
  AuthUser,
  HostDetailResponse,
  HostSummary,
  MetricResponse,
  StreamClientMessage,
} from '../../api/types';
import { resetAuthForTests } from '../../hooks/useAuth';
import { useSharedMetricRange } from '../../hooks/useMetricRange';
import { resetStreamForTests } from '../../hooks/useStream';
import { createFetchStub, installWebSocketFake, renderWithProviders, seedSessionHint } from '../../test/render';
import type {
  FetchStub,
  FetchStubHandlers,
  StubResponse,
  WebSocketFakeRegistry,
} from '../../test/render';
import { HostDetailPage, activeTabForPath, tabItems } from './HostDetailPage';
import type { HostTabSegment } from './HostDetailPage';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** A host id in the ULID form `hosts.id` carries. */
const HOST_ID = '01JQZX9K3M4N5P6Q7R8S9T0V1W';

/** The host's name: the header heading and the page region's label both carry it. */
const HOST_NAME = 'sim-a';

/** The 15-minute access token lifetime AAP 0.3.2 sets. */
const ACCESS_TTL_SECONDS = 900;

/** The bearer the session bootstrap hands out; never asserted as a secret, only sent. */
const ACCESS_TOKEN = ['test', 'access', 'token'].join('-');

/** The identity the stub signs the session in as; the email is assembled at run time. */
const ADMIN: AuthUser = { id: 1, email: ['admin', 'fleetview.local'].join('@'), role: 'admin' };

/** The single-use ticket the stubbed `POST /api/v1/stream/tickets` hands back. */
const STREAM_TICKET = { ticket: 'stream-ticket-1', expires_at: '2026-05-04T10:16:30Z' };

/** A host row that is reporting: `up` earns no header state message of its own. */
const HOST: HostSummary = {
  id: HOST_ID,
  name: HOST_NAME,
  status: 'up',
  last_report_at: '2026-05-04T10:15:00.000Z',
  report_interval_seconds: 30,
  clock_offset_ms: 0,
  agent_version: '1.0.0',
  token_last_four: null,
  token_created_at: null,
  token_revoked_at: null,
  open_alerts: 2,
  labels: {},
};

/** `GET /api/v1/hosts/:id` as a healthy host answers it. */
const HOST_DETAIL: HostDetailResponse = {
  host: HOST,
  counts: { open_alerts: 2, services: 4, deployments: 3, log_sources: 2 },
  latest_metrics: {
    collected_at: '2026-05-04T10:15:00.000Z',
    cpu_percent: 12.5,
    mem_percent: 40.1,
    disk_percent: 55,
    net_recv_bps: 1024,
    net_sent_bps: 512,
  },
};

/** An empty metrics answer: the header then reports `measuring…`, never a fabricated number. */
const EMPTY_METRICS: MetricResponse = { resolution: 'raw', series: [] };

/**
 * The sentences the screen shows, spelled here rather than imported: the copy
 * is what the operator reads, so the case that asserts it asserts the wording.
 */
const LOADING_MESSAGE = 'Loading host…';
const NOT_FOUND_MESSAGE = 'This host does not exist or was removed.';
const BACK_TO_FLEET_LABEL = 'Back to fleet';
const ERROR_FALLBACK_MESSAGE = 'The host could not be loaded.';
const REFRESH_FAILED_MESSAGE = 'Could not refresh this host. Showing the last data received.';

/** The server's own sentence for the `500` the stub answers with. */
const FAULT_MESSAGE = 'Database is unavailable';

/** Accessible names the screen and its primitives give the regions and the tab list. */
const STATE_REGION_LABEL = 'Host detail';
const HEADER_REGION_LABEL = 'Host status';
const TAB_LIST_LABEL = 'Host sections';
const BREADCRUMB_LABEL = 'Breadcrumb';

/** Where the breadcrumb's link lands: the fleet overview at the site root. */
const FLEET_PATH = '/';

/** The heading the unknown-host screen carries. */
const NOT_FOUND_HEADING = 'Host not found';

/** The witness each child route renders, so what the outlet mounted is identifiable. */
const METRICS_WITNESS = 'host metrics section witness';
const LOGS_WITNESS = 'host logs section witness';
const CONTAINER_WITNESS = 'container log view witness';
const RANGE_WITNESS = 'host range section witness';
const FLEET_WITNESS = 'fleet overview witness';

/**
 * Three raw samples one report interval apart: enough for the host header to
 * measure the 30 s cadence the host reports at (AAP 0.10.2 row 1).
 */
const CADENCE_METRICS: MetricResponse = {
  resolution: 'raw',
  series: [
    {
      field: 'usage_idle',
      tag: { cpu: 'cpu-total' },
      points: [
        ['2026-05-04T10:14:00.000Z', 88],
        ['2026-05-04T10:14:30.000Z', 88],
        ['2026-05-04T10:15:00.000Z', 88],
      ],
    },
  ],
};

/** The cadence line that raw series earns in the header. */
const MEASURED_CADENCE = 'measured 30 s (declared 30 s)';

/** The `401` an absent refresh cookie produces: the normal anonymous cold start. */
const UNAUTHORIZED: StubResponse = {
  status: 401,
  body: { error: { code: 'unauthorized', message: 'Not authenticated', details: {} } },
};

/** The `404` a host that never registered or has been removed answers with. */
const HOST_NOT_FOUND: StubResponse = {
  status: 404,
  body: { error: { code: 'not_found', message: 'Host not found', details: {} } },
};

/** A `500` carrying the uniform error envelope (AAP 0.7.3). */
const SERVER_ERROR: StubResponse = {
  status: 500,
  body: { error: { code: 'internal_error', message: FAULT_MESSAGE, details: {} } },
};

/**
 * A `500` whose envelope message is empty. The API client normalises the
 * envelope as it stands, so the screen has to supply a sentence of its own
 * rather than render an empty box (AAP 0.14.1).
 */
const EMPTY_MESSAGE_ERROR: StubResponse = {
  status: 500,
  body: { error: { code: 'internal_error', message: '', details: {} } },
};

/** The six sections in screen order, with the label and URL each tab carries. */
const EXPECTED_TABS: readonly { readonly label: string; readonly href: string }[] = [
  { label: 'Metrics', href: `/hosts/${HOST_ID}/metrics` },
  { label: 'Containers', href: `/hosts/${HOST_ID}/containers` },
  { label: 'Services', href: `/hosts/${HOST_ID}/services` },
  { label: 'Logs', href: `/hosts/${HOST_ID}/logs` },
  { label: 'Deployments', href: `/hosts/${HOST_ID}/deployments` },
  { label: 'Terminal', href: `/hosts/${HOST_ID}/terminal` },
];

/* ============================================================================
 * Harness
 * ========================================================================== */

/** The anonymous session: the refresh cookie is absent, so the bootstrap is refused silently. */
function anonymousHandlers(): FetchStubHandlers {
  return { 'POST /api/v1/auth/refresh': () => UNAUTHORIZED };
}

/** The signed-in session: bootstrap, identity read, then the single-use stream ticket. */
function authenticatedHandlers(): FetchStubHandlers {
  return {
    'POST /api/v1/auth/refresh': () => ({
      body: { access_token: ACCESS_TOKEN, expires_in: ACCESS_TTL_SECONDS },
    }),
    'GET /api/v1/auth/me': () => ({ body: ADMIN }),
    'POST /api/v1/stream/tickets': () => ({ body: STREAM_TICKET }),
  };
}

/** The reads a loaded host detail screen makes in an anonymous session. */
function loadedHostHandlers(): FetchStubHandlers {
  return {
    ...anonymousHandlers(),
    'GET /api/v1/hosts/:id': () => ({ body: HOST_DETAIL }),
    'GET /api/v1/hosts/:id/metrics': () => ({ body: EMPTY_METRICS }),
  };
}

let stub: FetchStub | null = null;
let sockets: WebSocketFakeRegistry | null = null;

/** Installs a fetch stub for one case; the afterEach hook restores the global. */
function installStub(handlers: FetchStubHandlers): FetchStub {
  const installed = createFetchStub(handlers);
  installed.install();
  stub = installed;
  return installed;
}

/** Replaces the global `WebSocket` for one case; the afterEach hook restores it. */
function installSockets(): WebSocketFakeRegistry {
  const registry = installWebSocketFake();
  sockets = registry;
  return registry;
}

/**
 * A child section that holds a metric range for the host the way `MetricsTab`
 * does, so a case can check that the page's header follows the range its
 * section owns rather than keeping a window of its own (AAP 0.4.5).
 */
function RangeHoldingSection(): ReactElement {
  const { range } = useSharedMetricRange(HOST_ID, { initialRange: '6h' });
  return <p>{`${RANGE_WITNESS} ${range}`}</p>;
}

/**
 * The `/hosts/:id` route with the sections a case can land on — the index
 * (metrics), the logs section, one container's log view and a section that
 * holds its own metric range — plus the fleet overview root the `404` state
 * sends the visitor back to.
 */
function renderHostPage(route: string): ReturnType<typeof renderWithProviders> {
  return renderWithProviders(
    <Routes>
      <Route path="/hosts/:id" element={<HostDetailPage />}>
        <Route index element={<p>{METRICS_WITNESS}</p>} />
        <Route path="logs" element={<p>{LOGS_WITNESS}</p>} />
        <Route path="range" element={<RangeHoldingSection />} />
        <Route path="containers/:containerId" element={<p>{CONTAINER_WITNESS}</p>} />
      </Route>
      <Route path="/" element={<p>{FLEET_WITNESS}</p>} />
    </Routes>,
    { route },
  );
}

/** The tab list of the loaded host screen, found by its accessible name. */
function hostTabList(): HTMLElement {
  return screen.getByRole('tablist', { name: TAB_LIST_LABEL });
}

/** The accessible labels of the tabs that carry `aria-selected="true"`. */
function selectedTabLabels(tablist: HTMLElement): (string | null)[] {
  return within(tablist)
    .getAllByRole('tab')
    .filter((tab) => tab.getAttribute('aria-selected') === 'true')
    .map((tab) => tab.textContent);
}

beforeEach(() => {
  resetAuthForTests();
  seedSessionHint();
  resetStreamForTests();
});

afterEach(() => {
  resetAuthForTests();
  resetStreamForTests();
  sockets?.uninstall();
  stub?.uninstall();
  sockets = null;
  stub = null;
});

/* ============================================================================
 * The states that stand in for the host
 * ========================================================================== */

describe('HostDetailPage: the host read states', () => {
  it('shows the loading state, with no tab list, while the host read is in flight', () => {
    installStub({
      ...loadedHostHandlers(),
      // A read that never answers: the screen has nothing of the host yet.
      'GET /api/v1/hosts/:id': () => new Promise<StubResponse>(() => undefined),
    });

    renderHostPage(`/hosts/${HOST_ID}`);

    const region = screen.getByRole('region', { name: STATE_REGION_LABEL });
    expect(within(region).getByRole('status')).toHaveTextContent(LOADING_MESSAGE);
    expect(screen.queryByRole('tablist')).toBeNull();
    expect(screen.queryByRole('heading', { level: 1 })).toBeNull();
  });

  it('reports a 404 as a host that does not exist and returns to the fleet from its button', async () => {
    const installed = installStub({
      ...loadedHostHandlers(),
      'GET /api/v1/hosts/:id': () => HOST_NOT_FOUND,
    });

    renderHostPage(`/hosts/${HOST_ID}`);

    const region = screen.getByRole('region', { name: STATE_REGION_LABEL });
    const alert = await within(region).findByRole('alert');
    expect(alert).toHaveTextContent(NOT_FOUND_MESSAGE);
    // The server's own 404 wording is not what the operator is shown.
    expect(alert).not.toHaveTextContent('Host not found');
    // The screen carries its own heading, and neither the heading nor the
    // message echoes the id that was asked for.
    const heading = within(region).getByRole('heading', { level: 1, name: NOT_FOUND_HEADING });
    expect(heading).not.toHaveTextContent(HOST_ID);
    expect(within(region).getAllByRole('heading')).toHaveLength(1);
    expect(screen.queryByRole('tablist')).toBeNull();
    // A 404 is an answer, not a failure to retry: one read and no loop.
    expect(installed.callsFor('GET', '/api/v1/hosts/:id')).toHaveLength(1);

    fireEvent.click(within(region).getByRole('button', { name: BACK_TO_FLEET_LABEL }));

    expect(await screen.findByText(FLEET_WITNESS)).toBeInTheDocument();
  });

  it('treats a route rendered without a host id as a host that does not exist, reading nothing', () => {
    const installed = installStub(anonymousHandlers());

    renderWithProviders(<HostDetailPage />, { route: '/hosts' });

    const region = screen.getByRole('region', { name: STATE_REGION_LABEL });
    expect(within(region).getByRole('alert')).toHaveTextContent(NOT_FOUND_MESSAGE);
    expect(installed.callsFor('GET')).toHaveLength(0);
    expect(screen.queryByRole('tablist')).toBeNull();
  });

  it('shows the server sentence for a failed read and loads the host once Retry succeeds', async () => {
    let attempts = 0;
    const installed = installStub({
      ...loadedHostHandlers(),
      'GET /api/v1/hosts/:id': () => {
        attempts += 1;
        return attempts === 1 ? SERVER_ERROR : { body: HOST_DETAIL };
      },
    });

    renderHostPage(`/hosts/${HOST_ID}`);

    const region = screen.getByRole('region', { name: STATE_REGION_LABEL });
    expect(await within(region).findByRole('alert')).toHaveTextContent(FAULT_MESSAGE);
    expect(screen.queryByRole('tablist')).toBeNull();

    fireEvent.click(screen.getByRole('button', { name: 'Retry' }));

    expect(await screen.findByRole('heading', { level: 1, name: HOST_NAME })).toBeInTheDocument();
    expect(screen.queryByRole('alert')).toBeNull();
    expect(installed.callsFor('GET', '/api/v1/hosts/:id')).toHaveLength(2);
    // The header mounted, so the screen made the one metrics read it owns.
    expect(installed.callsFor('GET', '/api/v1/hosts/:id/metrics')).toHaveLength(1);
  });

  it('falls back to a plain sentence when the failed read carries no message', async () => {
    installStub({
      ...loadedHostHandlers(),
      'GET /api/v1/hosts/:id': () => EMPTY_MESSAGE_ERROR,
    });

    renderHostPage(`/hosts/${HOST_ID}`);

    const alert = await screen.findByRole('alert');
    expect(alert).toHaveTextContent(ERROR_FALLBACK_MESSAGE);
  });

  it('keeps the last host data on screen and says a refresh failed', async () => {
    let failing = false;
    const installed = installStub({
      ...loadedHostHandlers(),
      'GET /api/v1/hosts/:id': () => (failing ? SERVER_ERROR : { body: HOST_DETAIL }),
    });
    const { queryClient } = renderHostPage(`/hosts/${HOST_ID}`);

    expect(await screen.findByRole('heading', { level: 1, name: HOST_NAME })).toBeInTheDocument();

    // The next 15 s poll, driven through the cache the page is reading.
    failing = true;
    await act(async () => {
      await queryClient.invalidateQueries({ queryKey: queryKeys.host(HOST_ID) });
    });

    await waitFor(() => {
      expect(screen.getByRole('status')).toHaveTextContent(REFRESH_FAILED_MESSAGE);
    });

    // The header and the sections stay on the last data the server sent
    // instead of blanking or falling back to the loading panel, and the
    // failure is a notice rather than the error state that replaces the page.
    expect(screen.getByRole('heading', { level: 1, name: HOST_NAME })).toBeInTheDocument();
    expect(hostTabList()).toBeInTheDocument();
    expect(screen.queryByRole('alert')).toBeNull();
    expect(installed.callsFor('GET', '/api/v1/hosts/:id')).toHaveLength(2);
  });
});

/* ============================================================================
 * The loaded layout
 * ========================================================================== */

describe('HostDetailPage: the loaded host', () => {
  it('renders the host header, the six section tabs and the active section below them', async () => {
    const installed = installStub(loadedHostHandlers());

    renderHostPage(`/hosts/${HOST_ID}`);

    const page = await screen.findByRole('region', { name: `Host ${HOST_NAME}` });

    const header = within(page).getByRole('region', { name: HEADER_REGION_LABEL });
    expect(within(header).getByRole('heading', { level: 1, name: HOST_NAME })).toBeInTheDocument();
    expect(within(header).getByText('up')).toBeInTheDocument();
    expect(Array.from(header.querySelectorAll('dt')).map((term) => term.textContent)).toEqual([
      'Report cadence',
      'Last report',
      'Agent version',
      'Open alerts',
    ]);
    expect(within(header).getByText('1.0.0')).toBeInTheDocument();

    const tablist = within(page).getByRole('tablist', { name: TAB_LIST_LABEL });
    const tabs = within(tablist).getAllByRole('tab');
    expect(tabs.map((tab) => tab.textContent)).toEqual(EXPECTED_TABS.map((tab) => tab.label));
    expect(tabs.map((tab) => tab.getAttribute('href'))).toEqual(
      EXPECTED_TABS.map((tab) => tab.href),
    );
    // The index route selects Metrics and only Metrics. `aria-selected` is the
    // tab list's single state, so no tab carries `aria-current`.
    expect(tabs.map((tab) => tab.getAttribute('aria-selected'))).toEqual([
      'true',
      'false',
      'false',
      'false',
      'false',
      'false',
    ]);
    expect(tabs.map((tab) => tab.hasAttribute('aria-current'))).toEqual([
      false,
      false,
      false,
      false,
      false,
      false,
    ]);

    // The tab list and the section panel are one tab/panel pair: every tab
    // points `aria-controls` at the panel's id, and the panel names the tab
    // that is selected.
    const panel = within(page).getByRole('tabpanel');
    expect(panel.id).not.toBe('');
    expect(tabs.map((tab) => tab.getAttribute('aria-controls'))).toEqual(
      EXPECTED_TABS.map(() => panel.id),
    );
    const metricsTab = within(tablist).getByRole('tab', { name: 'Metrics' });
    expect(panel).toHaveAttribute('aria-labelledby', metricsTab.id);

    // The index child renders through the outlet inside the panel, and the
    // header made its own one metrics read for the host.
    expect(within(panel).getByText(METRICS_WITNESS)).toBeInTheDocument();
    expect(installed.callsFor('GET', '/api/v1/hosts/:id/metrics')).toHaveLength(1);
  });

  it('reads the cpu range a routed section holds for the host, with one live cpu entry', async () => {
    const installed = installStub({
      ...anonymousHandlers(),
      'GET /api/v1/hosts/:id': () => ({ body: HOST_DETAIL }),
      'GET /api/v1/hosts/:id/metrics': () => ({ body: CADENCE_METRICS }),
    });

    const { queryClient } = renderHostPage(`/hosts/${HOST_ID}/range`);

    const header = await screen.findByRole('region', { name: HEADER_REGION_LABEL });
    expect(await within(header).findByText(MEASURED_CADENCE)).toBeInTheDocument();

    // The child section holds six hours, and the header followed it: the cpu
    // read for that window was made, and the one cpu cache entry anything
    // observes is that window's entry (AAP 0.4.5).
    const windowsHours = installed
      .callsFor('GET', '/api/v1/hosts/:id/metrics')
      .filter((call) => new URL(call.url).searchParams.get('family') === 'cpu')
      .map((call) => {
        const params = new URL(call.url).searchParams;
        return (
          (Date.parse(params.get('to') ?? '') - Date.parse(params.get('from') ?? '')) / 3_600_000
        );
      });
    expect(windowsHours).toContain(6);

    const observedCpuQueries = queryClient
      .getQueryCache()
      .findAll({ queryKey: ['host', HOST_ID, 'metrics', 'cpu'] })
      .filter((query) => query.getObserversCount() > 0);
    expect(observedCpuQueries.map((query) => query.queryKey)).toEqual([
      ['host', HOST_ID, 'metrics', 'cpu', '6h'],
    ]);
  });

  it('offers the fleet overview from a breadcrumb link above the host header', async () => {
    installStub(loadedHostHandlers());

    renderHostPage(`/hosts/${HOST_ID}`);

    const page = await screen.findByRole('region', { name: `Host ${HOST_NAME}` });
    const breadcrumb = within(page).getByRole('navigation', { name: BREADCRUMB_LABEL });
    const backLink = within(breadcrumb).getByRole('link', { name: BACK_TO_FLEET_LABEL });
    expect(backLink).toHaveAttribute('href', FLEET_PATH);

    // The breadcrumb sits above the host header, as the page's first content.
    const header = within(page).getByRole('region', { name: HEADER_REGION_LABEL });
    expect(
      breadcrumb.compareDocumentPosition(header) & Node.DOCUMENT_POSITION_FOLLOWING,
    ).toBeTruthy();

    fireEvent.click(backLink);

    expect(await screen.findByText(FLEET_WITNESS)).toBeInTheDocument();
  });

  const SELECTION_CASES: readonly {
    readonly name: string;
    readonly route: string;
    readonly selected: string;
    readonly witness: string;
  }[] = [
    {
      name: 'the index route',
      route: `/hosts/${HOST_ID}`,
      selected: 'Metrics',
      witness: METRICS_WITNESS,
    },
    {
      name: 'the logs section',
      route: `/hosts/${HOST_ID}/logs`,
      selected: 'Logs',
      witness: LOGS_WITNESS,
    },
    {
      name: 'a container log view below the containers section',
      route: `/hosts/${HOST_ID}/containers/c-42`,
      selected: 'Containers',
      witness: CONTAINER_WITNESS,
    },
  ];

  it.each(SELECTION_CASES)(
    'selects $selected on $name and renders that child inside the outlet',
    async ({ route, selected, witness }) => {
      installStub(loadedHostHandlers());

      renderHostPage(route);

      const tablist = await screen.findByRole('tablist', { name: TAB_LIST_LABEL });
      expect(selectedTabLabels(tablist)).toEqual([selected]);
      const selectedTab = within(tablist).getByRole('tab', { name: selected });
      expect(selectedTab).toHaveAttribute('aria-selected', 'true');
      expect(selectedTab.hasAttribute('aria-current')).toBe(false);
      // The panel the tabs control exists, is the one the selected tab points
      // at, is named by that tab and holds the routed section inside it.
      const panel = screen.getByRole('tabpanel');
      expect(panel.id).not.toBe('');
      expect(selectedTab).toHaveAttribute('aria-controls', panel.id);
      expect(panel).toHaveAttribute('aria-labelledby', selectedTab.id);
      expect(within(panel).getByText(witness)).toBeInTheDocument();
    },
  );

  it('moves the selection and the outlet when the Logs tab is activated', async () => {
    installStub(loadedHostHandlers());

    renderHostPage(`/hosts/${HOST_ID}`);

    const tablist = await screen.findByRole('tablist', { name: TAB_LIST_LABEL });
    expect(screen.getByText(METRICS_WITNESS)).toBeInTheDocument();

    fireEvent.click(within(tablist).getByRole('tab', { name: 'Logs' }));

    expect(await screen.findByText(LOGS_WITNESS)).toBeInTheDocument();
    expect(screen.queryByText(METRICS_WITNESS)).toBeNull();

    const moved = hostTabList();
    expect(selectedTabLabels(moved)).toEqual(['Logs']);
    const logsTab = within(moved).getByRole('tab', { name: 'Logs' });
    const metricsTab = within(moved).getByRole('tab', { name: 'Metrics' });
    expect(logsTab).toHaveAttribute('aria-selected', 'true');
    expect(metricsTab).toHaveAttribute('aria-selected', 'false');
    expect(logsTab.hasAttribute('aria-current')).toBe(false);
    expect(metricsTab.hasAttribute('aria-current')).toBe(false);
    // The panel stays the one both tabs control and now names the Logs tab.
    const panel = screen.getByRole('tabpanel');
    expect(panel).toHaveAttribute('aria-labelledby', logsTab.id);
    expect(logsTab).toHaveAttribute('aria-controls', panel.id);
    expect(metricsTab).toHaveAttribute('aria-controls', panel.id);
    expect(within(panel).getByText(LOGS_WITNESS)).toBeInTheDocument();
  });
});

/* ============================================================================
 * The push subscription
 * ========================================================================== */

describe('HostDetailPage: the host push subscription', () => {
  it('subscribes the host topic once the socket opens and releases it on unmount', async () => {
    const installed = installStub({
      ...authenticatedHandlers(),
      'GET /api/v1/hosts/:id': () => ({ body: HOST_DETAIL }),
      'GET /api/v1/hosts/:id/metrics': () => ({ body: EMPTY_METRICS }),
    });
    const registry = installSockets();
    const { unmount } = renderHostPage(`/hosts/${HOST_ID}`);

    expect(await screen.findByRole('heading', { level: 1, name: HOST_NAME })).toBeInTheDocument();
    await waitFor(() => {
      expect(registry.instances).toHaveLength(1);
    });
    const socket = registry.last();

    act(() => {
      socket.emitOpen();
    });

    const topic = `host:${HOST_ID}`;
    // One topic, for this host only.
    expect(socket.sent<StreamClientMessage>()).toEqual([{ action: 'subscribe', topics: [topic] }]);

    unmount();

    // The disposer released exactly the reference this screen added, so the
    // server stops sending for a host nothing is watching.
    expect(socket.sent<StreamClientMessage>()).toEqual([
      { action: 'subscribe', topics: [topic] },
      { action: 'unsubscribe', topics: [topic] },
    ]);
    expect(installed.callsFor('POST', '/api/v1/stream/tickets')).toHaveLength(1);
  });

  it('subscribes nothing for a host the server said does not exist, even once the socket opens', async () => {
    // The 404 is answered before the stream ticket mints, so the socket opens
    // after the screen has already let the topic go; without the gate the two
    // races would decide the assertion.
    const gate: { release: () => void } = { release: () => undefined };
    const ticketGate = new Promise<void>((resolve) => {
      gate.release = resolve;
    });
    const installed = installStub({
      ...authenticatedHandlers(),
      'POST /api/v1/stream/tickets': () => ticketGate.then(() => ({ body: STREAM_TICKET })),
      'GET /api/v1/hosts/:id': () => {
        gate.release();
        return HOST_NOT_FOUND;
      },
      'GET /api/v1/hosts/:id/metrics': () => ({ body: EMPTY_METRICS }),
    });
    const registry = installSockets();

    renderHostPage(`/hosts/${HOST_ID}`);

    expect(await screen.findByRole('alert')).toHaveTextContent(NOT_FOUND_MESSAGE);
    await waitFor(() => {
      expect(registry.instances).toHaveLength(1);
    });
    const socket = registry.last();

    act(() => {
      socket.emitOpen();
    });

    expect(socket.sentFrames).toEqual([]);
    expect(installed.callsFor('GET', '/api/v1/hosts/:id')).toHaveLength(1);
  });
});

/* ============================================================================
 * Pure route helpers
 * ========================================================================== */

describe('HostDetailPage helpers', () => {
  it('builds the six tab items in screen order, encoding the host id in every path', () => {
    expect(tabItems('host 1/2')).toEqual([
      { value: 'metrics', label: 'Metrics', to: '/hosts/host%201%2F2/metrics' },
      { value: 'containers', label: 'Containers', to: '/hosts/host%201%2F2/containers' },
      { value: 'services', label: 'Services', to: '/hosts/host%201%2F2/services' },
      { value: 'logs', label: 'Logs', to: '/hosts/host%201%2F2/logs' },
      { value: 'deployments', label: 'Deployments', to: '/hosts/host%201%2F2/deployments' },
      { value: 'terminal', label: 'Terminal', to: '/hosts/host%201%2F2/terminal' },
    ]);
  });

  const ACTIVE_TAB_CASES: readonly {
    readonly pathname: string;
    readonly expected: HostTabSegment;
  }[] = [
    { pathname: `/hosts/${HOST_ID}`, expected: 'metrics' },
    { pathname: `/hosts/${HOST_ID}/logs`, expected: 'logs' },
    { pathname: `/hosts/${HOST_ID}/deployments`, expected: 'deployments' },
    { pathname: `/hosts/${HOST_ID}/terminal`, expected: 'terminal' },
    { pathname: `/hosts/${HOST_ID}/services/42`, expected: 'services' },
    { pathname: `/hosts/${HOST_ID}/bogus`, expected: 'metrics' },
    { pathname: '/', expected: 'metrics' },
  ];

  it.each(ACTIVE_TAB_CASES)('selects $expected for $pathname', ({ pathname, expected }) => {
    expect(activeTabForPath(pathname)).toBe(expected);
  });
});
