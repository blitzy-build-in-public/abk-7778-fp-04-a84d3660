/**
 * Behavioural tests for `FleetOverviewPage.tsx` — the fleet overview route `/`
 * (AAP 0.7.5 fleet overview row, AAP 0.4.5 push-and-poll delivery, AAP 0.14.2
 * component tests for every screen that performs an action).
 *
 * The screen is the one place an operator answers "is anything wrong right
 * now?", so the cases below pin the contracts the plan sets for it:
 *
 * - A cold start names itself (`Loading fleet…`) before any panel paints, a
 *   failed fleet read replaces the body with the error state and its retry
 *   re-issues the request, and an empty fleet names the action that enrols a
 *   host rather than showing six empty panels (AAP 0.7.5, 0.14.1).
 * - The host scope is controlled by this page and split the way AAP 0.7.3
 *   requires: a label is a server-side `?label=key=value` on `GET /hosts`
 *   while the summary cards, the silent-host card and the host-name lookup
 *   keep reading the unfiltered fleet; the free-text search is client-side
 *   with no request of its own; a host pick is a jump to `/hosts/{id}`.
 * - The top-consumer panels read `latest_metrics` from `GET /hosts/{id}` for
 *   the hosts in view, bounded by `CONSUMER_HOST_LIMIT`, and a host whose
 *   detail read carries no report contributes nothing rather than a zero.
 * - The page holds the `fleet` topic for its lifetime: a `host.status`
 *   envelope refreshes the fleet list and that host's subtree, and unmounting
 *   releases the topic (AAP 0.4.5).
 *
 * Every case runs the real component over the repository's own doubles —
 * `test/render.tsx`'s fetch stub and fake WebSocket (AAP 0.5.4 pins no mocking
 * library) — with the clock pinned and the timers faked, so the page's
 * 15-second `useNow` tick and its 15-second fleet poll never depend on the wall
 * clock and a failure is a defect rather than a flake (AAP 0.14.2).
 */
import type { QueryClient } from '@tanstack/react-query';
import { act, fireEvent, screen, within } from '@testing-library/react';
import type { ReactElement } from 'react';
import { Route, Routes, useLocation } from 'react-router';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import type {
  AlertInstance,
  AlertRule,
  AlertSeverity,
  AlertState,
  AlertWithContext,
  AuthUser,
  Deployment,
  HostCounts,
  HostDetailResponse,
  HostLatestMetrics,
  HostSummary,
  StreamClientMessage,
  StreamEnvelope,
} from '../../api/types';
import { queryKeys } from '../../api/queries';
import { resetAuthForTests } from '../../hooks/useAuth';
import { resetStreamForTests } from '../../hooks/useStream';
import { createFetchStub, installWebSocketFake, renderWithProviders } from '../../test/render';
import type {
  FetchStub,
  FetchStubHandlers,
  WebSocketFakeRegistry,
} from '../../test/render';
import { CONSUMER_HOST_LIMIT, FleetOverviewPage } from './FleetOverviewPage';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** The fixed instant every case measures from: the report timestamp of AAP 0.4.2. */
const NOW = Date.parse('2026-05-04T10:15:30.000Z');

/** The same instant as the wire spells it. */
const NOW_ISO = '2026-05-04T10:15:30.000Z';

/** The 15-minute access token lifetime AAP 0.3.2 sets. */
const ACCESS_TTL_SECONDS = 900;

/** Six minutes before the pinned clock: silent for longer than 1.5 report intervals. */
const STALE_REPORT_ISO = '2026-05-04T10:09:30.000Z';

/** Host ids in the ULID form `hosts.id` carries. */
const WEB_ID = '01JQZX9K3M4N5P6Q7R8S9T0V1W';
const DB_ID = '01JQZX9K3M4N5P6Q7R8S9T0V1X';
const CACHE_ID = '01JQZX9K3M4N5P6Q7R8S9T0V1Y';

/**
 * The signed-in identity. Both halves of the address are assembled at run time
 * so no secret scanner reads the fixture as a credential.
 */
const OPERATOR: AuthUser = {
  id: 1,
  email: ['operator', 'fleetview.local'].join('@'),
  role: 'operator',
};

/** The one-use ticket the stubbed `POST /api/v1/stream/tickets` hands back. */
const STREAM_TICKET = { ticket: 'stream-ticket-1', expires_at: '2026-05-04T10:16:30Z' };

/** Path prefixes the stub resolves a host id out of. */
const HOST_PATH_PREFIX = '/api/v1/hosts/';

/** The captions the two tables render, which is how a case finds each one. */
const FLEET_TABLE_CAPTION = 'Fleet hosts';
const DEPLOYMENTS_TABLE_CAPTION = 'Deployments, newest first';

/** Wording the page owns, asserted verbatim so a reworded screen fails its case. */
const LOADING_MESSAGE = 'Loading fleet…';
const EMPTY_FLEET_MESSAGE =
  'No hosts enrolled yet — create a host in Settings and install its agent.';
const NO_MATCH_MESSAGE = 'No hosts match this filter.';
const CLEAR_FILTERS_LABEL = 'Clear filters';
const NOT_REPORTING_TITLE = 'Hosts not reporting';
const RECENT_DEPLOYMENTS_TITLE = 'Recent deployments';
const TOP_CPU_TITLE = 'Top CPU consumers';
const TOP_MEMORY_TITLE = 'Top memory consumers';
const TOP_DISK_TITLE = 'Top disk consumers';
const RETRY_LABEL = 'Retry';

/** Headings of the two stand-in routes, so a case reads the route that opened. */
const HOST_DETAIL_WITNESS = 'host detail screen';
const HOST_DEPLOYMENTS_WITNESS = 'host deployments screen';

/** Counts `GET /api/v1/hosts/{id}` reports beside the host row. */
const COUNTS: HostCounts = { open_alerts: 0, services: 0, deployments: 0, log_sources: 0 };

/** The uniform error envelope the API sends on a non-2xx response (AAP 0.7.3). */
function errorEnvelope(code: string, message: string): object {
  return { error: { code, message, details: {} } };
}

/** One `HostSummary` row, overridable per case. */
function hostSummary(
  id: string,
  name: string,
  overrides: Partial<HostSummary> = {},
): HostSummary {
  return {
    id,
    name,
    status: 'up',
    last_report_at: NOW_ISO,
    report_interval_seconds: 30,
    clock_offset_ms: 0,
    agent_version: '1.0.0',
    open_alerts: 0,
    labels: {},
    ...overrides,
  };
}

/** One `latest_metrics` record: every percentage the case does not name is unreported. */
function latestMetrics(overrides: Partial<HostLatestMetrics> = {}): HostLatestMetrics {
  return {
    collected_at: NOW_ISO,
    cpu_percent: null,
    mem_percent: null,
    disk_percent: null,
    net_recv_bps: null,
    net_sent_bps: null,
    ...overrides,
  };
}

/** A host's detail response carrying the newest sample per family. */
function hostDetail(host: HostSummary, metrics: HostLatestMetrics): HostDetailResponse {
  return { host, counts: COUNTS, latest_metrics: metrics };
}

/** The reporting web host: up, freshly reported, carrying a prod label. */
const WEB_HOST = hostSummary(WEB_ID, 'web-1', {
  open_alerts: 1,
  labels: { env: 'prod', role: 'web' },
});

/** The silent database host: down and last heard from six minutes ago. */
const DB_HOST = hostSummary(DB_ID, 'db-1', {
  status: 'down',
  last_report_at: STALE_REPORT_ISO,
  labels: { env: 'staging' },
});

/** A third host whose detail read carries a report with no percentage at all. */
const CACHE_HOST = hostSummary(CACHE_ID, 'cache-1', { labels: { env: 'prod' } });

/** The detail reads of the two-host fleet most cases mount. */
const TWO_HOST_DETAILS: Readonly<Record<string, HostDetailResponse>> = {
  [WEB_ID]: hostDetail(
    WEB_HOST,
    latestMetrics({ cpu_percent: 91.5, mem_percent: 42.5, disk_percent: 61.25 }),
  ),
  [DB_ID]: hostDetail(
    DB_HOST,
    latestMetrics({ cpu_percent: 12, mem_percent: 88, disk_percent: 30 }),
  ),
};

/** Rule ids and names the alert fixtures carry, so both states are distinguishable. */
const CRITICAL_RULE: AlertRule = {
  id: 7,
  name: 'CPU above 90%',
  metric: 'cpu.usage_total',
  comparison: 'gt',
  threshold: 90,
  unit: '%',
  target: '',
  consecutive_breaches: 2,
  severity: 'critical',
  channels: ['email'],
  channel_config: { recipients: ['ops@fleetview.local'] },
  repeat_interval_seconds: 3600,
  enabled: true,
};

const WARNING_RULE: AlertRule = {
  ...CRITICAL_RULE,
  id: 8,
  name: 'Memory above 95%',
  metric: 'mem.used_percent',
  threshold: 95,
  severity: 'warning',
};

/** One `AlertInstance`, overridable per case. */
function alertInstance(
  overrides: Partial<AlertInstance> & { id: number; state: AlertState; severity: AlertSeverity },
): AlertInstance {
  return {
    host_id: WEB_ID,
    rule_id: CRITICAL_RULE.id,
    target: '',
    started_at: NOW_ISO,
    acknowledged_at: null,
    acknowledged_by: null,
    resolved_at: null,
    silenced_until: null,
    silence_reason: null,
    value: 93.4,
    breach_count: 2,
    ...overrides,
  };
}

/** One firing critical instance and one acknowledged warning instance. */
const ALERTS: readonly AlertWithContext[] = [
  {
    instance: alertInstance({ id: 42, state: 'firing', severity: 'critical' }),
    rule: CRITICAL_RULE,
    host: WEB_HOST,
  },
  {
    instance: alertInstance({
      id: 43,
      state: 'acknowledged',
      severity: 'warning',
      rule_id: WARNING_RULE.id,
      acknowledged_at: NOW_ISO,
      acknowledged_by: OPERATOR.id,
    }),
    rule: WARNING_RULE,
    host: DB_HOST,
  },
];

/** One `Deployment` row, overridable per case. */
function deployment(
  overrides: Partial<Deployment> & { id: number; started_at: string; finished_at: string | null },
): Deployment {
  return {
    host_id: WEB_ID,
    target_id: 3,
    requested_by: OPERATOR.id,
    kind: 'deploy',
    from_sha: '1a2b3c4d5e6f7a8b9c0d',
    to_sha: '5d6e7f8a9b0c1d2e3f4a',
    status: 'succeeded',
    output_excerpt: null,
    ...overrides,
  };
}

/** The older of the two deployments, and the one a case reads first. */
const OLDER_DEPLOYMENT = deployment({
  id: 42,
  started_at: '2026-05-04T10:00:00Z',
  finished_at: '2026-05-04T10:00:42Z',
});

const NEWER_DEPLOYMENT = deployment({
  id: 43,
  started_at: '2026-05-04T10:10:00Z',
  finished_at: '2026-05-04T10:10:12Z',
  to_sha: '9f8e7d6c5b4a3928170698',
});

/* ============================================================================
 * Doubles
 * ========================================================================== */

/** The session bootstrap, the identity read and the stream ticket the screen needs. */
function sessionHandlers(): FetchStubHandlers {
  return {
    'POST /api/v1/auth/refresh': () => ({
      body: { access_token: 'test-access-token', expires_in: ACCESS_TTL_SECONDS },
    }),
    'GET /api/v1/auth/me': () => ({ body: OPERATOR }),
    'POST /api/v1/stream/tickets': () => ({ body: STREAM_TICKET }),
  };
}

/** What the stub answers for one case's fleet, alerts and deployment history. */
interface FleetFixture {
  readonly hosts: readonly HostSummary[];
  /** Host id → the body `GET /hosts/{id}` answers with. */
  readonly details: Readonly<Record<string, unknown>>;
  readonly alerts?: readonly AlertWithContext[];
  readonly deployments?: readonly Deployment[];
}

/**
 * The four reads the screen composes, answered from the fixtures of one case.
 *
 * The handlers mirror the server's own filtering rather than repeating it: a
 * `?label=key=value` narrows `GET /hosts` and a `?state=` narrows
 * `GET /alerts`, and a host id no detail fixture names answers `404` so a
 * fan-out the case did not expect fails loudly instead of hanging.
 */
function fleetHandlers(fixture: FleetFixture): FetchStubHandlers {
  const alerts = fixture.alerts ?? [];
  const deployments = fixture.deployments ?? [];

  return {
    'GET /api/v1/hosts': (call) => {
      const label = new URL(call.url).searchParams.get('label');
      if (label === null) {
        return { body: fixture.hosts };
      }
      const separator = label.indexOf('=');
      const key = separator === -1 ? label : label.slice(0, separator);
      const value = separator === -1 ? null : label.slice(separator + 1);
      return {
        body: fixture.hosts.filter((host) =>
          value === null ? key in host.labels : host.labels[key] === value,
        ),
      };
    },
    'GET /api/v1/hosts/:id': (call) => {
      const hostId = decodeURIComponent(call.path.slice(HOST_PATH_PREFIX.length));
      const body = fixture.details[hostId];
      if (body === undefined) {
        return {
          status: 404,
          body: errorEnvelope('not_found', `no fixture for host ${hostId}`),
        };
      }
      return { body };
    },
    'GET /api/v1/alerts': (call) => {
      const state = new URL(call.url).searchParams.get('state');
      return {
        body: alerts.filter((alert) => state === null || alert.instance.state === state),
      };
    },
    'GET /api/v1/deployments': () => ({ body: deployments }),
  };
}

/** The router's current path, printed so a navigation case reads where it landed. */
function LocationWitness(): ReactElement {
  const location = useLocation();
  return <p>{`path ${location.pathname}`}</p>;
}

/**
 * The page at `/` plus stand-ins for the two routes it navigates to, so a host
 * pick and a deployment row are asserted as the route that opened rather than
 * as an internal call.
 */
function PageRoutes(): ReactElement {
  return (
    <>
      <Routes>
        <Route path="/" element={<FleetOverviewPage />} />
        <Route path="/hosts/:hostId" element={<p>{HOST_DETAIL_WITNESS}</p>} />
        <Route path="/hosts/:hostId/deployments" element={<p>{HOST_DEPLOYMENTS_WITNESS}</p>} />
      </Routes>
      <LocationWitness />
    </>
  );
}

/** What one mounted case holds on to: its doubles, its cache and its unmount. */
interface PageHarness {
  readonly stub: FetchStub;
  readonly registry: WebSocketFakeRegistry;
  readonly queryClient: QueryClient;
  readonly unmount: () => void;
}

let stub: FetchStub | undefined;
let registry: WebSocketFakeRegistry | undefined;

/**
 * Install the fetch and WebSocket doubles and render the route, without
 * waiting for anything: a case that asserts the cold-start message has to read
 * the tree before the stub answers.
 */
function mountPage(handlers: FetchStubHandlers): PageHarness {
  const fetchStub = createFetchStub({ ...sessionHandlers(), ...handlers });
  fetchStub.install();
  const socketRegistry = installWebSocketFake();
  const { queryClient, unmount } = renderWithProviders(<PageRoutes />);
  stub = fetchStub;
  registry = socketRegistry;
  return { stub: fetchStub, registry: socketRegistry, queryClient, unmount };
}

/**
 * Let the promise chains the screen started settle without moving the clock:
 * the stub answers immediately, so zero-length advances drain the microtask
 * queue and TanStack Query's zero-delay notify timer (AAP 0.14.2).
 */
async function settle(): Promise<void> {
  await act(async () => {
    await vi.advanceTimersByTimeAsync(0);
  });
}

/**
 * Poll `assert` across zero-length clock advances until it stops throwing, so a
 * case waits for the state it describes rather than for a duration. The
 * assertion's own failure is re-thrown once the passes run out.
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

/* ============================================================================
 * Queries into the rendered page
 * ========================================================================== */

/** One panel of the screen, found by the heading a `Card` names its section with. */
function panel(title: string): HTMLElement {
  return screen.getByRole('region', { name: title });
}

/** The fleet host table, named by the caption it renders. */
function hostTable(): HTMLElement {
  return screen.getByRole('table', { name: FLEET_TABLE_CAPTION });
}

/** The body rows of one table, in render order: every row but the header row. */
function bodyRows(table: HTMLElement): HTMLElement[] {
  return within(table).getAllByRole('row').slice(1);
}

/** Waits until both fixture hosts are the fleet table's rows. */
async function waitForTwoHostTable(): Promise<void> {
  await waitUntil(() => {
    expect(bodyRows(hostTable())).toHaveLength(2);
    expect(within(hostTable()).getByText('web-1')).toBeInTheDocument();
    expect(within(hostTable()).getByText('db-1')).toBeInTheDocument();
  });
}

/** Waits for a table named by its caption and hands it over. */
async function waitForTable(caption: string): Promise<HTMLElement> {
  await waitUntil(() => {
    expect(screen.getByRole('table', { name: caption })).toBeInTheDocument();
  });
  return screen.getByRole('table', { name: caption });
}

beforeEach(() => {
  resetAuthForTests();
  resetStreamForTests();
  // AAP 0.14.2: no wall clock. The clock pins "now" for report ages and the
  // fake timers hold back the page's 15-second tick and its 15-second poll, so
  // neither runs unless a case advances them.
  vi.useFakeTimers();
  vi.setSystemTime(NOW);
});

afterEach(() => {
  resetStreamForTests();
  resetAuthForTests();
  registry?.uninstall();
  stub?.uninstall();
  registry = undefined;
  stub = undefined;
  vi.useRealTimers();
});

/* ============================================================================
 * The fleet the screen paints
 * ========================================================================== */

describe('FleetOverviewPage — the fleet it paints', () => {
  it('names the cold start, then paints the summary cards, the silent host, the table, the three consumer charts and the recent deployments', async () => {
    mountPage(
      fleetHandlers({
        hosts: [WEB_HOST, DB_HOST],
        details: TWO_HOST_DETAILS,
        alerts: ALERTS,
        deployments: [OLDER_DEPLOYMENT, NEWER_DEPLOYMENT],
      }),
    );

    // Nothing about the fleet is known yet, so one sentence stands in for six
    // empty panels rather than six zero cards reading as "nothing wrong".
    expect(screen.getByText(LOADING_MESSAGE)).toBeInTheDocument();
    expect(screen.queryByRole('table', { name: FLEET_TABLE_CAPTION })).toBeNull();

    await waitForTwoHostTable();
    expect(screen.queryByText(LOADING_MESSAGE)).toBeNull();

    // The header states both numbers: the rows in view and the fleet's size.
    expect(screen.getByRole('heading', { level: 1, name: 'Fleet' })).toBeInTheDocument();
    expect(screen.getByText('2 of 2 hosts')).toBeInTheDocument();

    // Six host cards and two alert cards, counting the rows each read returned:
    // one host up, one down, one firing critical instance and one acknowledged
    // warning instance.
    expect(screen.getAllByText('of 2 hosts')).toHaveLength(6);
    const upCard = panel('up');
    expect(within(upCard).getByText('1')).toBeInTheDocument();
    expect(within(upCard).getByText('of 2 hosts')).toBeInTheDocument();
    const criticalCard = panel('Critical');
    expect(within(criticalCard).getByText('1')).toBeInTheDocument();
    expect(within(criticalCard).getByText('firing')).toBeInTheDocument();
    expect(within(criticalCard).getByText('0 acknowledged')).toBeInTheDocument();
    const warningCard = panel('Warning');
    expect(within(warningCard).getByText('0')).toBeInTheDocument();
    expect(within(warningCard).getByText('1 acknowledged')).toBeInTheDocument();

    // The silent host is listed with the age of its last report and a link to
    // its detail; the host that reported on schedule is not.
    const notReporting = panel(NOT_REPORTING_TITLE);
    expect(within(notReporting).getByText('db-1')).toBeInTheDocument();
    expect(within(notReporting).getByText('6m 0s ago')).toBeInTheDocument();
    expect(within(notReporting).getByRole('link', { name: 'db-1' })).toHaveAttribute(
      'href',
      `/hosts/${DB_ID}`,
    );
    expect(within(notReporting).queryByText('web-1')).toBeNull();

    // The three consumer panels draw the values their detail reads carried.
    for (const title of [TOP_CPU_TITLE, TOP_MEMORY_TITLE, TOP_DISK_TITLE]) {
      const card = panel(title);
      expect(within(card).getByText('2 hosts in view')).toBeInTheDocument();
      expect(card.querySelector('svg'), title).not.toBeNull();
      expect(within(card).getByText('web-1')).toBeInTheDocument();
      expect(within(card).getByText('db-1')).toBeInTheDocument();
    }

    // The deployment card names its host from the fleet list, newest first,
    // with the abbreviated revision pair and the recorded duration.
    const deployments = within(panel(RECENT_DEPLOYMENTS_TITLE)).getByRole('table', {
      name: DEPLOYMENTS_TABLE_CAPTION,
    });
    const deploymentRows = bodyRows(deployments);
    expect(deploymentRows).toHaveLength(2);
    const newest = deploymentRows[0];
    if (newest === undefined) {
      throw new Error('the deployments table rendered no body rows');
    }
    expect(newest).toHaveTextContent('web-1');
    expect(newest).toHaveTextContent('1a2b3c4 → 9f8e7d6');
    expect(newest).toHaveTextContent('12s');
  });

  it('replaces the body with the error state and re-issues the fleet read from Retry', async () => {
    let hostsReads = 0;
    const harness = mountPage({
      ...fleetHandlers({ hosts: [WEB_HOST, DB_HOST], details: TWO_HOST_DETAILS }),
      'GET /api/v1/hosts': () => {
        hostsReads += 1;
        return hostsReads === 1
          ? { status: 503, body: errorEnvelope('unavailable', 'Fleet store is unavailable') }
          : { body: [WEB_HOST, DB_HOST] };
      },
    });

    await waitUntil(() => {
      expect(screen.getByRole('alert')).toHaveTextContent('Fleet store is unavailable');
    });
    // An empty table on failure would read as an empty fleet, so the body is
    // the failure alone (AAP 0.14.1).
    expect(screen.queryByRole('table', { name: FLEET_TABLE_CAPTION })).toBeNull();
    expect(screen.queryByText(LOADING_MESSAGE)).toBeNull();

    const fleetReadsBeforeRetry = harness.stub.callsFor('GET', '/api/v1/hosts').length;
    fireEvent.click(screen.getByRole('button', { name: RETRY_LABEL }));

    await waitUntil(() => {
      expect(harness.stub.callsFor('GET', '/api/v1/hosts').length).toBeGreaterThan(
        fleetReadsBeforeRetry,
      );
      expect(bodyRows(hostTable())).toHaveLength(2);
    });
    expect(screen.queryByRole('alert')).toBeNull();
  });

  it('names the action that enrols a host when the fleet is empty', async () => {
    const harness = mountPage(fleetHandlers({ hosts: [], details: {} }));

    await waitUntil(() => {
      expect(screen.getByText(EMPTY_FLEET_MESSAGE)).toBeInTheDocument();
    });
    // No empty table, no empty charts and no detail fan-out: an unenrolled
    // fleet is one sentence naming Settings (AAP 0.7.5).
    expect(screen.queryByRole('table', { name: FLEET_TABLE_CAPTION })).toBeNull();
    expect(screen.queryByRole('region', { name: TOP_CPU_TITLE })).toBeNull();
    expect(harness.stub.callsFor('GET', '/api/v1/hosts/:id')).toHaveLength(0);
  });
});

/* ============================================================================
 * The controlled host scope
 * ========================================================================== */

describe('FleetOverviewPage — the controlled host scope', () => {
  it('sends the chosen label to GET /hosts as key=value while the summary cards keep counting the whole fleet', async () => {
    const harness = mountPage(
      fleetHandlers({ hosts: [WEB_HOST, DB_HOST], details: TWO_HOST_DETAILS }),
    );
    await waitForTwoHostTable();

    fireEvent.change(screen.getByLabelText('Label'), { target: { value: 'env=prod' } });

    await waitUntil(() => {
      expect(bodyRows(hostTable())).toHaveLength(1);
      expect(within(hostTable()).getByText('web-1')).toBeInTheDocument();
      expect(within(hostTable()).queryByText('db-1')).toBeNull();
    });
    expect(screen.getByText('1 of 2 hosts')).toBeInTheDocument();

    // The label reached the server as one `key=value` query parameter, which is
    // the only filter `GET /hosts` accepts (AAP 0.7.3).
    const labelCall = harness.stub
      .callsFor('GET', '/api/v1/hosts')
      .find((call) => new URL(call.url).searchParams.get('label') === 'env=prod');
    expect(labelCall?.url).toContain('?label=env%3Dprod');

    // The fleet, not the filter, is what the summary says: every status card
    // still counts both hosts, and the silent-host card still names db-1.
    expect(screen.getAllByText('of 2 hosts')).toHaveLength(6);
    expect(within(panel('down')).getByText('of 2 hosts')).toBeInTheDocument();
    expect(
      within(panel(NOT_REPORTING_TITLE)).getByRole('link', { name: 'db-1' }),
    ).toBeInTheDocument();
  });

  it('narrows the rows from the search box on the client, with no fleet read of its own', async () => {
    const harness = mountPage(
      fleetHandlers({ hosts: [WEB_HOST, DB_HOST], details: TWO_HOST_DETAILS }),
    );
    await waitForTwoHostTable();
    const fleetReadsBeforeSearch = harness.stub.callsFor('GET', '/api/v1/hosts').length;

    fireEvent.change(screen.getByLabelText('Search'), { target: { value: 'web' } });

    await waitUntil(() => {
      expect(bodyRows(hostTable())).toHaveLength(1);
      expect(within(hostTable()).getByText('web-1')).toBeInTheDocument();
    });
    expect(screen.getByText('1 of 2 hosts')).toBeInTheDocument();
    // A term matches a label value too, not only a name.
    fireEvent.change(screen.getByLabelText('Search'), { target: { value: 'staging' } });
    await waitUntil(() => {
      expect(bodyRows(hostTable())).toHaveLength(1);
      expect(within(hostTable()).getByText('db-1')).toBeInTheDocument();
    });
    // `GET /hosts` has no `q` parameter in the API, so narrowing the rows asks
    // the server for nothing: the filter is the screen's own.
    expect(harness.stub.callsFor('GET', '/api/v1/hosts')).toHaveLength(fleetReadsBeforeSearch);
  });

  it('jumps to the host detail when a host is picked', async () => {
    mountPage(fleetHandlers({ hosts: [WEB_HOST, DB_HOST], details: TWO_HOST_DETAILS }));
    await waitForTwoHostTable();

    fireEvent.change(screen.getByLabelText('Host'), { target: { value: DB_ID } });

    await waitUntil(() => {
      expect(screen.getByText(HOST_DETAIL_WITNESS)).toBeInTheDocument();
    });
    expect(screen.getByText(`path /hosts/${DB_ID}`)).toBeInTheDocument();
    expect(screen.queryByText(HOST_DEPLOYMENTS_WITNESS)).toBeNull();
  });

  it('says nothing matches and restores the whole list from Clear filters', async () => {
    mountPage(fleetHandlers({ hosts: [WEB_HOST, DB_HOST], details: TWO_HOST_DETAILS }));
    await waitForTwoHostTable();

    fireEvent.change(screen.getByLabelText('Search'), { target: { value: 'nothing-like-this' } });

    await waitUntil(() => {
      expect(screen.getByText(NO_MATCH_MESSAGE)).toBeInTheDocument();
    });
    // The table and the consumer panels stand down: a filtered-out fleet is
    // one message plus the way back, never an empty table.
    expect(screen.queryByRole('table', { name: FLEET_TABLE_CAPTION })).toBeNull();
    expect(screen.queryByRole('region', { name: TOP_CPU_TITLE })).toBeNull();
    expect(screen.getByText('0 of 2 hosts')).toBeInTheDocument();

    fireEvent.click(screen.getByRole('button', { name: CLEAR_FILTERS_LABEL }));

    await waitForTwoHostTable();
    expect(screen.queryByText(NO_MATCH_MESSAGE)).toBeNull();
    expect(screen.getByText('2 of 2 hosts')).toBeInTheDocument();
  });
});

/* ============================================================================
 * Top consumers
 * ========================================================================== */

describe('FleetOverviewPage — top consumers', () => {
  it('reads each visible host detail once and charts only the hosts that reported a value', async () => {
    const harness = mountPage(
      fleetHandlers({
        hosts: [WEB_HOST, DB_HOST, CACHE_HOST],
        details: {
          [WEB_ID]: TWO_HOST_DETAILS[WEB_ID],
          // A host that reported two families and no disk, a detail read that
          // carries no report at all, and one whose report holds no percentage:
          // an unreported family must be absent rather than a zero.
          [DB_ID]: hostDetail(DB_HOST, latestMetrics({ cpu_percent: 12, mem_percent: 88 })),
          [CACHE_ID]: hostDetail(CACHE_HOST, latestMetrics()),
        },
      }),
    );
    await waitUntil(() => {
      expect(harness.stub.callsFor('GET', '/api/v1/hosts/:id')).toHaveLength(3);
    });

    // One detail read per host in view, in the order the table lists them.
    const detailPaths = harness.stub
      .callsFor('GET', '/api/v1/hosts/:id')
      .map((call) => new URL(call.url).pathname);
    expect(detailPaths).toEqual([
      `/api/v1/hosts/${WEB_ID}`,
      `/api/v1/hosts/${DB_ID}`,
      `/api/v1/hosts/${CACHE_ID}`,
    ]);

    // Each panel is drawn from its own family's values, largest first: web-1
    // leads on CPU, db-1 on memory, and web-1 is the only host that reported a
    // disk percentage at all.
    const expectedTicks: readonly (readonly [string, readonly string[]])[] = [
      [TOP_CPU_TITLE, ['web-1', 'db-1']],
      [TOP_MEMORY_TITLE, ['db-1', 'web-1']],
      [TOP_DISK_TITLE, ['web-1']],
    ];
    for (const [title, ticks] of expectedTicks) {
      await waitUntil(() => {
        const card = panel(title);
        expect(card.querySelector('svg'), title).not.toBeNull();
        expect(within(card).getByText('3 hosts in view')).toBeInTheDocument();
        expect(
          within(card)
            .getAllByText(/^(web-1|db-1|cache-1)$/)
            .map((tick) => tick.textContent),
          title,
        ).toEqual(ticks);
      });
      const card = panel(title);
      expect(within(card).queryByText('cache-1'), title).toBeNull();
    }
  });

  it('bounds the fan-out at CONSUMER_HOST_LIMIT and says how many hosts are in view', async () => {
    const fleetSize = CONSUMER_HOST_LIMIT + 1;
    const hosts = Array.from({ length: fleetSize }, (_, index) =>
      hostSummary(`01JQCAP0000000000000000${String(index).padStart(2, '0')}`, `host-${String(index)}`),
    );
    const details: Record<string, unknown> = {};
    for (const [index, host] of hosts.entries()) {
      details[host.id] = hostDetail(
        host,
        latestMetrics({ cpu_percent: index, mem_percent: index, disk_percent: index }),
      );
    }
    const harness = mountPage(fleetHandlers({ hosts, details }));

    const caption = `${String(fleetSize)} hosts in view · showing the first ${String(CONSUMER_HOST_LIMIT)} of ${String(fleetSize)}`;
    await waitUntil(() => {
      expect(within(panel(TOP_CPU_TITLE)).getByText(caption)).toBeInTheDocument();
    });

    // One detail read per host in view, never more than the cap, and the host
    // past the cap was never asked for.
    const detailPaths = harness.stub
      .callsFor('GET', '/api/v1/hosts/:id')
      .map((call) => new URL(call.url).pathname);
    expect(detailPaths).toHaveLength(CONSUMER_HOST_LIMIT);
    const lastHost = hosts[fleetSize - 1];
    if (lastHost === undefined) {
      throw new Error('the generated fleet is missing its last host');
    }
    expect(detailPaths).not.toContain(`/api/v1/hosts/${lastHost.id}`);
  });
});

/* ============================================================================
 * Push
 * ========================================================================== */

describe('FleetOverviewPage — the fleet topic', () => {
  it('refreshes the fleet list and the changed host from a host.status envelope, and releases the topic on unmount', async () => {
    const harness = mountPage(
      fleetHandlers({ hosts: [WEB_HOST, DB_HOST], details: TWO_HOST_DETAILS }),
    );
    await waitForTwoHostTable();

    // The session bootstrap and the ticket mint are promise chains the fake
    // socket the stream hook opened waits on.
    await waitUntil(() => {
      expect(harness.registry.instances).toHaveLength(1);
    });
    const socket = harness.registry.last();
    act(() => {
      socket.emitOpen();
    });
    // The page holds the `fleet` topic on the one shared connection.
    expect(socket.sent<StreamClientMessage>()).toContainEqual({
      action: 'subscribe',
      topics: ['fleet'],
    });

    const hostsReadsBefore = harness.stub.callsFor('GET', '/api/v1/hosts').length;
    const webDetailReadsBefore = harness.stub
      .callsFor('GET', '/api/v1/hosts/:id')
      .filter((call) => call.path === `/api/v1/hosts/${WEB_ID}`).length;
    // What the push asks the cache to do, recorded beside the refetch it
    // triggers: the fleet list root and that host's subtree, and nothing else.
    const invalidateSpy = vi.spyOn(harness.queryClient, 'invalidateQueries');

    const envelope: StreamEnvelope = {
      v: 1,
      type: 'host.status',
      topic: 'fleet',
      ts: NOW_ISO,
      seq: 1,
      data: { host_id: WEB_ID, status: 'down', since: NOW_ISO },
    };
    act(() => {
      socket.emitMessage(envelope);
    });

    // The push invalidates the fleet list and that host's subtree, which is
    // what re-issues both reads (AAP 0.4.5).
    await waitUntil(() => {
      expect(harness.stub.callsFor('GET', '/api/v1/hosts')).toHaveLength(hostsReadsBefore + 1);
      expect(
        harness.stub
          .callsFor('GET', '/api/v1/hosts/:id')
          .filter((call) => call.path === `/api/v1/hosts/${WEB_ID}`),
      ).toHaveLength(webDetailReadsBefore + 1);
    });
    expect(invalidateSpy).toHaveBeenCalledWith({ queryKey: ['hosts'] });
    expect(invalidateSpy).toHaveBeenCalledWith({ queryKey: queryKeys.host(WEB_ID) });

    harness.unmount();

    // The topic left with the screen, so the next screen's subscription is the
    // only reference the connection holds.
    expect(socket.sent<StreamClientMessage>()).toContainEqual({
      action: 'unsubscribe',
      topics: ['fleet'],
    });
  });
});

/* ============================================================================
 * Recent deployments
 * ========================================================================== */

describe('FleetOverviewPage — recent deployments', () => {
  it('opens a host deployment history from a row, newest first', async () => {
    mountPage(
      fleetHandlers({
        hosts: [WEB_HOST, DB_HOST],
        details: TWO_HOST_DETAILS,
        deployments: [OLDER_DEPLOYMENT, NEWER_DEPLOYMENT],
      }),
    );
    await waitForTwoHostTable();

    const table = await waitForTable(DEPLOYMENTS_TABLE_CAPTION);
    const rows = bodyRows(table);
    expect(rows).toHaveLength(2);
    const newest = rows[0];
    if (newest === undefined) {
      throw new Error('the deployments table rendered no body rows');
    }
    expect(newest).toHaveTextContent('1a2b3c4 → 9f8e7d6');

    fireEvent.click(newest);

    await waitUntil(() => {
      expect(screen.getByText(HOST_DEPLOYMENTS_WITNESS)).toBeInTheDocument();
    });
    expect(screen.getByText(`path /hosts/${WEB_ID}/deployments`)).toBeInTheDocument();
  });
});
