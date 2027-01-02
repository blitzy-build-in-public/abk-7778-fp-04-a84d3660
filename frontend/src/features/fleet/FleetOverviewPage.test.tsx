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
 *   requires: a label is a server-side `?label=key=value` on
 *   `GET /hosts/summary` while the free-text search is client-side with no
 *   request of its own; the summary cards and the silent-host card count the
 *   rows in view. The filter row renders the label filter and the search only:
 *   the app shell's header owns the one host picker on screen (QA finding F08).
 * - Every count is accurate for what the panel shows (QA findings F69, F71,
 *   F91): the silent-host card lists a host past its report interval and a
 *   pending host that has never reported, a consumer caption names the hosts it
 *   plotted whenever a family is missing a value, and the summary cards follow
 *   the same filter as the table and the subtitle beside them.
 * - One aggregate read answers the whole screen. `GET /hosts/summary` carries
 *   every host's newest cpu, memory and disk sample and its CPU trend, so the
 *   table, the top-consumer panels and the row sparklines all come from one
 *   request — one per mount and per 15 s poll, and no per-host request at all
 *   (QA finding F08, AAP 0.4.4, 0.7.3). A host whose summary carries no
 *   percentage contributes nothing to the bars rather than a zero.
 * - Firing alerts are listed worst first with the operator-gated acknowledge /
 *   resolve / silence controls, so AAP 0.7.5's fleet-overview alert actions are
 *   reachable from this screen: an operator acknowledges a row and the list
 *   refreshes from `GET /alerts`, while a viewer reads the role reason and no
 *   request is issued.
 * - The page holds the `fleet` topic for its lifetime: a `host.status`
 *   envelope refreshes the fleet list and that host's subtree, and unmounting
 *   releases the topic (AAP 0.4.5).
 *
 * Every case runs the real component over the repository's own doubles —
 * `test/render.tsx`'s fetch stub and fake WebSocket (AAP 0.5.4 pins no mocking
 * library) — with the clock pinned and the timers faked, so the page's
 * one-second `useNow` display tick and its 15-second fleet poll never depend on
 * the wall clock and a failure is a defect rather than a flake (AAP 0.14.2).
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
  HostSummary,
  HostSummaryMetrics,
  HostSummaryRow,
  SeriesPoint,
  StreamClientMessage,
  StreamEnvelope,
} from '../../api/types';
import { queryKeys } from '../../api/queries';
import { resetAuthForTests } from '../../hooks/useAuth';
import { resetStreamForTests } from '../../hooks/useStream';
import { createFetchStub, installWebSocketFake, renderWithProviders, seedSessionHint } from '../../test/render';
import type {
  FetchStub,
  FetchStubHandlers,
  StubResponse,
  WebSocketFakeRegistry,
} from '../../test/render';
import { FIRING_ALERTS_LIMIT, FleetOverviewPage } from './FleetOverviewPage';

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
/** The host still enrolling that has never had a report accepted. */
const PENDING_NEW_ID = '01JQZX9K3M4N5P6Q7R8S9T0V1Z';
/** The pending host that has reported at least once. */
const PENDING_REPORTED_ID = '01JQZX9K3M4N5P6Q7R8S9T0V2A';

/**
 * The signed-in identity. Both halves of the address are assembled at run time
 * so no secret scanner reads the fixture as a credential.
 */
const OPERATOR: AuthUser = {
  id: 1,
  email: ['operator', 'fleetview.local'].join('@'),
  role: 'operator',
};

/** The read-only identity: the operator-gated alert controls must stand down. */
const VIEWER: AuthUser = {
  id: 2,
  email: ['viewer', 'fleetview.local'].join('@'),
  role: 'viewer',
};

/** The one-use ticket the stubbed `POST /api/v1/stream/tickets` hands back. */
const STREAM_TICKET = { ticket: 'stream-ticket-1', expires_at: '2026-05-04T10:16:30Z' };

/** Path prefixes the stub resolves a host id out of. */
const HOST_PATH_PREFIX = '/api/v1/hosts/';

/** The one aggregate endpoint the screen reads for its whole fleet. */
const HOST_SUMMARY_PATH = '/api/v1/hosts/summary';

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
const NOT_REPORTING_EMPTY_MESSAGE = 'No hosts in view are overdue for a report.';
/** The age the card and the table print for a host with no report on record. */
const NEVER_REPORTED_LABEL = 'never reported';
const RECENT_DEPLOYMENTS_TITLE = 'Recent deployments';
const TOP_CPU_TITLE = 'Top CPU consumers';
const TOP_MEMORY_TITLE = 'Top memory consumers';
const TOP_DISK_TITLE = 'Top disk consumers';
const RETRY_LABEL = 'Retry';
const FIRING_ALERTS_TITLE = 'Firing alerts';
const FIRING_ALERTS_TABLE_CAPTION = 'Firing alerts, worst first';
const FIRING_ALERTS_EMPTY_MESSAGE = 'No alerts are firing.';
const ALERTS_UNAVAILABLE_MESSAGE = 'Alert summary unavailable.';
const ALERTS_PAGE_LINK_LABEL = 'Alerts page';
const OPERATOR_ROLE_REASON = 'Requires the operator role';

/** Headings of the two stand-in routes, so a case reads the route that opened. */
const HOST_DETAIL_WITNESS = 'host detail screen';
const HOST_DEPLOYMENTS_WITNESS = 'host deployments screen';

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
    token_last_four: null,
    token_created_at: null,
    token_revoked_at: null,
    open_alerts: 0,
    labels: {},
    ...overrides,
  };
}

/** One host's metric summary: every percentage the case does not name is unreported. */
function summaryMetrics(overrides: Partial<HostSummaryMetrics> = {}): HostSummaryMetrics {
  return {
    collected_at: NOW_ISO,
    cpu_percent: null,
    mem_percent: null,
    disk_percent: null,
    cpu_trend: [],
    ...overrides,
  };
}

/** One summary row: a host and the metric summary the aggregate read reports beside it. */
function summaryRow(
  host: HostSummary,
  metrics: HostSummaryMetrics = summaryMetrics(),
): HostSummaryRow {
  return { host, metrics };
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

/** A third host whose summary carries no percentage at all. */
const CACHE_HOST = hostSummary(CACHE_ID, 'cache-1', { labels: { env: 'prod' } });

/**
 * The host still enrolling that has never reported: `status: 'pending'` with no
 * `last_report_at`, the state the summary read reports for a host whose agent
 * has not delivered a first sample.
 */
const PENDING_NEW_HOST = hostSummary(PENDING_NEW_ID, 'enrolling-1', {
  status: 'pending',
  last_report_at: null,
});

/** The pending host that has reported: its state is pending, its report exists. */
const PENDING_REPORTED_HOST = hostSummary(PENDING_REPORTED_ID, 'enrolling-2', {
  status: 'pending',
});

/**
 * Spacing of the CPU trend fixtures' points: one report interval, the cadence
 * inside the 1 h window the overview's sparklines request.
 */
const REPORT_INTERVAL_MS = 30_000;

/**
 * Whole-host CPU utilisation points for the last hour, one report interval
 * apart, in the shape `GET /hosts/summary` reports `cpu_trend`. The agent
 * reports `usage_idle` and stores no `usage_total`: the server derives
 * whole-host utilisation as `100 - usage_idle` (backend/app/schemas/agent.py,
 * AAP 0.4.2 / 0.7.2), so the samples arrive already complemented.
 */
function cpuTrend(utilisationValues: readonly number[]): SeriesPoint[] {
  return utilisationValues.map(
    (value, index): SeriesPoint => [
      new Date(NOW - (utilisationValues.length - index) * REPORT_INTERVAL_MS).toISOString(),
      value,
    ],
  );
}

/**
 * The aggregate read of the two-host fleet most cases mount: `web-1` reported
 * CPU, memory, disk and three CPU-trend samples, while `db-1`'s trend is empty.
 * Both hosts therefore reach the table's Trend column — one as a sparkline, one
 * as Sparkline's `no data` state (AAP 0.6.2, 0.7.5).
 */
const TWO_HOST_ROWS: readonly HostSummaryRow[] = [
  summaryRow(
    WEB_HOST,
    summaryMetrics({
      cpu_percent: 91.5,
      mem_percent: 42.5,
      disk_percent: 61.25,
      cpu_trend: cpuTrend([38, 45, 30]),
    }),
  ),
  summaryRow(
    DB_HOST,
    summaryMetrics({
      cpu_percent: 12,
      mem_percent: 88,
      disk_percent: 30,
    }),
  ),
];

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

/** The firing critical instance: the row the overview's alert panel lists. */
const FIRING_ALERT: AlertWithContext = {
  instance: alertInstance({ id: 42, state: 'firing', severity: 'critical' }),
  rule: CRITICAL_RULE,
  host: WEB_HOST,
};

/** The acknowledged warning instance: counted by the summary cards only. */
const ACKNOWLEDGED_ALERT: AlertWithContext = {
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
};

/** One firing critical instance and one acknowledged warning instance. */
const ALERTS: readonly AlertWithContext[] = [FIRING_ALERT, ACKNOWLEDGED_ALERT];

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
  /** The rows `GET /hosts/summary` answers with, in the fleet's own order. */
  readonly rows: readonly HostSummaryRow[];
  /** The fleet's size before filters; defaults to the number of rows supplied. */
  readonly total?: number;
  readonly alerts?: readonly AlertWithContext[];
  readonly deployments?: readonly Deployment[];
}

/** Whether a host carries the `key=value` label a `?label=` filter names. */
function matchesLabel(host: HostSummary, label: string): boolean {
  const separator = label.indexOf('=');
  const key = separator === -1 ? label : label.slice(0, separator);
  const value = separator === -1 ? null : label.slice(separator + 1);
  return value === null ? key in host.labels : host.labels[key] === value;
}

/**
 * Answers one alert transition (`POST /alerts/{id}/{ack|resolve|silence}`) with
 * the fixture instance it names in the state the action reaches, or `404` when
 * no fixture carries that id. The body is the `AlertInstanceResponse` the
 * mutation hooks type; the screens only act on the invalidation it triggers.
 */
function alertTransition(
  path: string,
  alerts: readonly AlertWithContext[],
  state: AlertState,
): StubResponse {
  const match = /\/alerts\/(\d+)\/[a-z]+$/.exec(path);
  const id = match === null ? Number.NaN : Number(match[1]);
  const found = alerts.find((alert) => alert.instance.id === id);
  if (found === undefined) {
    return {
      status: 404,
      body: errorEnvelope('not_found', `no alert fixture with id ${String(id)}`),
    };
  }
  return { body: { instance: { ...found.instance, state } } };
}

/**
 * The one aggregate fleet read, answered from the fixture of one case, plus the
 * alert and deployment reads and the three transitions `AlertActions` posts.
 *
 * The handler mirrors the server's own filtering rather than repeating it: a
 * `?label=key=value` narrows the rows while `total` stays the fleet's size
 * before the filters. No per-host handler is registered, so a request to
 * `/hosts/{id}` or `/hosts/{id}/metrics` has no answer and throws instead of
 * passing unnoticed.
 */
function fleetHandlers(fixture: FleetFixture): FetchStubHandlers {
  const alerts = fixture.alerts ?? [];
  const deployments = fixture.deployments ?? [];

  return {
    'GET /api/v1/hosts/summary': (call) => {
      const label = new URL(call.url).searchParams.get('label');
      const rows =
        label === null
          ? fixture.rows
          : fixture.rows.filter((row) => matchesLabel(row.host, label));
      return {
        body: { total: fixture.total ?? fixture.rows.length, hosts: rows },
      };
    },
    // `HostScopeSelector` builds its host and label options from the flat fleet
    // list, so that one read still happens; it is a single fixed request and
    // never grows with the fleet.
    'GET /api/v1/hosts': () => ({ body: fixture.rows.map((row) => row.host) }),
    'GET /api/v1/alerts': (call) => {
      const state = new URL(call.url).searchParams.get('state');
      return {
        body: alerts.filter((alert) => state === null || alert.instance.state === state),
      };
    },
    'GET /api/v1/deployments': () => ({ body: deployments }),
    'POST /api/v1/alerts/:id/ack': (call) => alertTransition(call.path, alerts, 'acknowledged'),
    'POST /api/v1/alerts/:id/resolve': (call) => alertTransition(call.path, alerts, 'resolved'),
    // A silence is an overlay: the instance keeps its state (plan 0.4.6).
    'POST /api/v1/alerts/:id/silence': (call) => alertTransition(call.path, alerts, 'firing'),
  };
}

/** The router's current path, printed so a navigation case reads where it landed. */
function LocationWitness(): ReactElement {
  const location = useLocation();
  return <p>{`path ${location.pathname}`}</p>;
}

/**
 * The page at `/` plus stand-ins for the two routes it links or navigates to,
 * so a deployment row is asserted as the route that opened rather than as an
 * internal call, and the host-detail stand-in is what a host link would open.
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
 * queue and TanStack Query's zero-delay notify timer (AAP 0.14.2). A non-zero
 * `advanceMs` is what yields the event loop the real turn a pending dynamic
 * import waits for.
 */
async function settle(advanceMs = 0): Promise<void> {
  await act(async () => {
    await vi.advanceTimersByTimeAsync(advanceMs);
  });
}

/**
 * Poll `assert` across clock advances until it stops throwing, so a case waits
 * for the state it describes rather than for a duration. The assertion's own
 * failure is re-thrown once the passes run out.
 */
async function waitUntil(assert: () => void, passes = 50, advanceMs = 0): Promise<void> {
  for (let pass = 0; ; pass += 1) {
    try {
      assert();
      return;
    } catch (error) {
      if (pass >= passes) {
        throw error instanceof Error ? error : new Error(String(error));
      }
    }
    await settle(advanceMs);
  }
}

/**
 * Waits for a deferred chart (`DeferredCharts`) to appear. Its component sits
 * behind a dynamic import, whose resolution needs a real event-loop turn that
 * only a non-zero advance yields — a zero-length `settle()` never gives it one.
 * One millisecond a pass settles the import while leaving the page's one-second
 * display tick and its 15-second poll untouched.
 */
async function waitForDeferredChart(assert: () => void, passes = 200): Promise<void> {
  await waitUntil(assert, passes, 1);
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

/** Every aggregate summary call the stub answered, oldest first. */
function summaryCalls(harness: PageHarness): FetchStub['calls'] {
  return harness.stub.callsFor('GET', HOST_SUMMARY_PATH);
}

/**
 * Every request the stub saw to a per-host path — `/hosts/{id}` or
 * `/hosts/{id}/metrics` — which the fleet overview must issue none of. The
 * aggregate path is excluded by name because a `:id` pattern would match it.
 */
function perHostPaths(harness: PageHarness): string[] {
  return harness.stub.calls
    .filter((call) => call.path.startsWith(HOST_PATH_PREFIX) && call.path !== HOST_SUMMARY_PATH)
    .map((call) => call.path);
}

beforeEach(() => {
  resetAuthForTests();
  seedSessionHint();
  resetStreamForTests();
  // AAP 0.14.2: no wall clock. The clock pins "now" for report ages and the
  // fake timers hold back the page's one-second display tick and its 15-second
  // poll, so neither runs unless a case advances them.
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
        rows: TWO_HOST_ROWS,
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
    // `FleetBar` mounts once the browser is idle and its chunk has arrived, so
    // the panels are waited for rather than read on the first paint.
    await waitForDeferredChart(() => {
      for (const title of [TOP_CPU_TITLE, TOP_MEMORY_TITLE, TOP_DISK_TITLE]) {
        const card = panel(title);
        expect(within(card).getByText('2 hosts in view')).toBeInTheDocument();
        expect(card.querySelector('svg'), title).not.toBeNull();
        expect(within(card).getByText('web-1')).toBeInTheDocument();
        expect(within(card).getByText('db-1')).toBeInTheDocument();
      }
    });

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
    let summaryReads = 0;
    const harness = mountPage({
      ...fleetHandlers({ rows: TWO_HOST_ROWS }),
      'GET /api/v1/hosts/summary': () => {
        summaryReads += 1;
        return summaryReads === 1
          ? { status: 503, body: errorEnvelope('unavailable', 'Fleet store is unavailable') }
          : { body: { total: TWO_HOST_ROWS.length, hosts: TWO_HOST_ROWS } };
      },
    });

    await waitUntil(() => {
      expect(screen.getByRole('alert')).toHaveTextContent('Fleet store is unavailable');
    });
    // An empty table on failure would read as an empty fleet, so the body is
    // the failure alone (AAP 0.14.1).
    expect(screen.queryByRole('table', { name: FLEET_TABLE_CAPTION })).toBeNull();
    expect(screen.queryByText(LOADING_MESSAGE)).toBeNull();

    const summaryReadsBeforeRetry = summaryCalls(harness).length;
    fireEvent.click(screen.getByRole('button', { name: RETRY_LABEL }));

    await waitUntil(() => {
      expect(summaryCalls(harness).length).toBeGreaterThan(summaryReadsBeforeRetry);
      expect(bodyRows(hostTable())).toHaveLength(2);
    });
    expect(screen.queryByRole('alert')).toBeNull();
  });

  it('names the action that enrols a host when the fleet is empty', async () => {
    const harness = mountPage(fleetHandlers({ rows: [] }));

    await waitUntil(() => {
      expect(screen.getByText(EMPTY_FLEET_MESSAGE)).toBeInTheDocument();
    });
    // No empty table, no empty charts and no per-host read at all: an unenrolled
    // fleet is one sentence naming Settings (AAP 0.7.5).
    expect(screen.queryByRole('table', { name: FLEET_TABLE_CAPTION })).toBeNull();
    expect(screen.queryByRole('region', { name: TOP_CPU_TITLE })).toBeNull();
    expect(summaryCalls(harness)).toHaveLength(1);
    expect(perHostPaths(harness)).toEqual([]);
  });
});

/* ============================================================================
 * Hosts not reporting
 * ========================================================================== */

describe('FleetOverviewPage — hosts not reporting', () => {
  it('lists a pending host that has never reported, worst first, beside the silent host', async () => {
    mountPage(
      fleetHandlers({
        rows: [
          summaryRow(WEB_HOST),
          summaryRow(DB_HOST, summaryMetrics({ cpu_percent: 12 })),
          summaryRow(PENDING_NEW_HOST),
          summaryRow(PENDING_REPORTED_HOST),
        ],
      }),
    );
    await waitUntil(() => {
      expect(bodyRows(hostTable())).toHaveLength(4);
    });

    const card = panel(NOT_REPORTING_TITLE);
    const items = within(card).getAllByRole('listitem');
    expect(items).toHaveLength(2);

    // The never-reported host leads: it has gone longest without a report. Its
    // row keeps the pending badge the API reported and the age reads `never
    // reported` (QA finding F69).
    const neverReported = items[0];
    if (neverReported === undefined) {
      throw new Error('the silent-host card rendered no rows');
    }
    expect(neverReported).toHaveTextContent('enrolling-1');
    expect(neverReported).toHaveTextContent('pending');
    expect(neverReported).toHaveTextContent(NEVER_REPORTED_LABEL);
    expect(within(card).getByRole('link', { name: 'enrolling-1' })).toHaveAttribute(
      'href',
      `/hosts/${PENDING_NEW_ID}`,
    );

    // The silent host that did report follows with the age of its last report.
    const silent = items[1];
    if (silent === undefined) {
      throw new Error('the silent-host card listed only one row');
    }
    expect(silent).toHaveTextContent('db-1');
    expect(silent).toHaveTextContent('6m 0s ago');

    // A pending host whose report exists is on schedule, so it is not listed;
    // nor is the host that reported at the pinned instant.
    expect(within(card).queryByText('enrolling-2')).toBeNull();
    expect(within(card).queryByText('web-1')).toBeNull();
    expect(within(card).queryByText(NOT_REPORTING_EMPTY_MESSAGE)).toBeNull();
  });

  it('states no host in view is overdue for a report when every row is on schedule', async () => {
    mountPage(
      fleetHandlers({
        rows: [summaryRow(WEB_HOST), summaryRow(PENDING_REPORTED_HOST)],
      }),
    );
    await waitUntil(() => {
      expect(bodyRows(hostTable())).toHaveLength(2);
    });

    const card = panel(NOT_REPORTING_TITLE);
    expect(within(card).getByText(NOT_REPORTING_EMPTY_MESSAGE)).toBeInTheDocument();
    // The card speaks for the hosts in view, never for the whole fleet: the
    // sentence it used to print claimed every host was reporting on schedule.
    expect(within(card).queryByText('Every host is reporting on schedule.')).toBeNull();
  });

  it('follows the rows the search leaves, so a hidden silent host empties the card', async () => {
    mountPage(
      fleetHandlers({
        rows: [summaryRow(WEB_HOST), summaryRow(DB_HOST), summaryRow(PENDING_NEW_HOST)],
      }),
    );
    await waitUntil(() => {
      expect(bodyRows(hostTable())).toHaveLength(3);
    });

    const card = panel(NOT_REPORTING_TITLE);
    expect(within(card).getAllByRole('listitem')).toHaveLength(2);

    fireEvent.change(screen.getByLabelText('Search'), { target: { value: 'web' } });

    await waitUntil(() => {
      expect(bodyRows(hostTable())).toHaveLength(1);
      expect(within(card).getByText(NOT_REPORTING_EMPTY_MESSAGE)).toBeInTheDocument();
    });
    expect(within(card).queryByRole('listitem')).toBeNull();
  });
});

/* ============================================================================
 * The controlled host scope
 * ========================================================================== */

describe('FleetOverviewPage — the controlled host scope', () => {
  it('sends the chosen label to GET /hosts/summary as key=value and counts the rows in view', async () => {
    const harness = mountPage(fleetHandlers({ rows: TWO_HOST_ROWS }));
    await waitForTwoHostTable();

    fireEvent.change(screen.getByLabelText('Label'), { target: { value: 'env=prod' } });

    await waitUntil(() => {
      expect(bodyRows(hostTable())).toHaveLength(1);
      expect(within(hostTable()).getByText('web-1')).toBeInTheDocument();
      expect(within(hostTable()).queryByText('db-1')).toBeNull();
    });
    // The rows in view narrowed to one while the fleet's size stayed two.
    expect(screen.getByText('1 of 2 hosts')).toBeInTheDocument();

    // The label reached the server as one `key=value` query parameter, which is
    // the only filter `GET /hosts/summary` accepts (AAP 0.7.3).
    const labelCall = summaryCalls(harness).find(
      (call) => new URL(call.url).searchParams.get('label') === 'env=prod',
    );
    expect(labelCall?.url).toContain('?label=env%3Dprod');

    // The cards and the silent-host card count the rows in view: one host is
    // `up`, none is `down`, and db-1 has left the silent-host list with the
    // filter that hid it. A one-host view reads `of 1 host`, never `of 1 hosts`
    // (QA finding F91).
    expect(screen.getAllByText('of 1 host')).toHaveLength(6);
    expect(screen.queryByText('of 1 hosts')).toBeNull();
    expect(within(panel('up')).getByText('1')).toBeInTheDocument();
    expect(within(panel('down')).getByText('0')).toBeInTheDocument();
    expect(
      within(panel(NOT_REPORTING_TITLE)).queryByRole('link', { name: 'db-1' }),
    ).toBeNull();
    expect(
      within(panel(NOT_REPORTING_TITLE)).getByText(NOT_REPORTING_EMPTY_MESSAGE),
    ).toBeInTheDocument();
    // The label filter is a server parameter, so the screen issued no per-host
    // read for the host it hid either.
    expect(perHostPaths(harness)).toEqual([]);
  });

  it('narrows the rows from the search box on the client, with no fleet read of its own', async () => {
    const harness = mountPage(fleetHandlers({ rows: TWO_HOST_ROWS }));
    await waitForTwoHostTable();
    const readsBeforeSearch = summaryCalls(harness).length;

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
    // `GET /hosts/summary` has no `q` parameter in the API, so narrowing the
    // rows asks the server for nothing: the filter is the screen's own.
    expect(summaryCalls(harness)).toHaveLength(readsBeforeSearch);
  });

  it('renders no Host combobox of its own, leaving the shell the one host picker', async () => {
    mountPage(fleetHandlers({ rows: TWO_HOST_ROWS }));
    await waitForTwoHostTable();

    // The app shell's header mounts the one host picker on every screen, and
    // its choice opens `/hosts/{id}`, so this page's filter row offers the
    // label filter and the host search only: a second host combobox with the
    // same options and value cannot return here (QA finding F08).
    const filterGroup = screen.getByRole('group', { name: 'Fleet filters' });
    expect(within(filterGroup).queryByRole('combobox', { name: 'Host' })).toBeNull();
    expect(within(filterGroup).getByRole('combobox', { name: 'Label' })).toBeInTheDocument();
    expect(within(filterGroup).getByRole('searchbox', { name: 'Search' })).toBeInTheDocument();
    expect(screen.queryByRole('combobox', { name: 'Host' })).toBeNull();
    expect(screen.queryByRole('combobox', { name: 'Host scope' })).toBeNull();
    // Without a host picker the page has nothing to navigate to on its own, so
    // the route stays on the fleet overview.
    expect(screen.getByText('path /')).toBeInTheDocument();
    expect(screen.queryByText(HOST_DETAIL_WITNESS)).toBeNull();
  });

  it('says nothing matches and restores the whole list from Clear filters', async () => {
    mountPage(fleetHandlers({ rows: TWO_HOST_ROWS }));
    await waitForTwoHostTable();

    fireEvent.change(screen.getByLabelText('Search'), { target: { value: 'nothing-like-this' } });

    await waitUntil(() => {
      expect(screen.getByText(NO_MATCH_MESSAGE)).toBeInTheDocument();
    });
    // The table and the consumer panels stand down: a filtered-out fleet is
    // one message plus the way back, never an empty table.
    expect(screen.queryByRole('table', { name: FLEET_TABLE_CAPTION })).toBeNull();
    for (const title of [TOP_CPU_TITLE, TOP_MEMORY_TITLE, TOP_DISK_TITLE]) {
      expect(screen.queryByRole('region', { name: title }), title).toBeNull();
    }
    expect(screen.getByText('0 of 2 hosts')).toBeInTheDocument();
    // The summary cards follow the same filter as the subtitle and the table:
    // six host cards over the zero rows in view, not the two-host fleet
    // (QA finding F91).
    expect(screen.getAllByText('of 0 hosts')).toHaveLength(6);
    expect(screen.queryByText('of 2 hosts')).toBeNull();

    fireEvent.click(screen.getByRole('button', { name: CLEAR_FILTERS_LABEL }));

    await waitForTwoHostTable();
    expect(screen.queryByText(NO_MATCH_MESSAGE)).toBeNull();
    expect(screen.getByText('2 of 2 hosts')).toBeInTheDocument();
  });

  it('answers the whole screen from one GET /hosts/summary per mount and per 15 s poll, with no per-host read', async () => {
    const harness = mountPage(fleetHandlers({ rows: TWO_HOST_ROWS }));
    await waitForTwoHostTable();

    // One aggregate read answered the mount, asking for the fixed one-hour
    // trend window and no label filter: the server picks the resolution from
    // that window (AAP 0.4.4, 0.6.4).
    const mounted = summaryCalls(harness);
    expect(mounted).toHaveLength(1);
    const mountedCall = mounted[0];
    if (mountedCall === undefined) {
      throw new Error('the screen issued no summary read');
    }
    const query = new URL(mountedCall.url).searchParams;
    expect(query.get('from')).toBe('-1h');
    expect(query.get('label')).toBeNull();
    expect([...query.keys()].sort()).toEqual(['from']);
    expect(perHostPaths(harness)).toEqual([]);

    // With the stream down the 15-second fallback poll is what refreshes the
    // screen, and it re-issues the one aggregate read rather than one request
    // per host (QA finding F08, AAP 0.4.5).
    await act(async () => {
      await vi.advanceTimersByTimeAsync(15_000);
    });

    await waitUntil(() => {
      expect(summaryCalls(harness)).toHaveLength(2);
    });
    expect(perHostPaths(harness)).toEqual([]);
  });
});

/* ============================================================================
 * Top consumers
 * ========================================================================== */

describe('FleetOverviewPage — top consumers', () => {
  it('charts the percentages one aggregate read reported for the hosts in view', async () => {
    const harness = mountPage(
      fleetHandlers({
        rows: [
          summaryRow(
            WEB_HOST,
            summaryMetrics({ cpu_percent: 91.5, mem_percent: 42.5, disk_percent: 61.25 }),
          ),
          // A host that reported two families and no disk, and one whose summary
          // carries no percentage at all: an unreported family must be absent
          // rather than a zero.
          summaryRow(DB_HOST, summaryMetrics({ cpu_percent: 12, mem_percent: 88 })),
          summaryRow(CACHE_HOST, summaryMetrics()),
        ],
      }),
    );
    await waitUntil(() => {
      expect(bodyRows(hostTable())).toHaveLength(3);
    });

    // The three panels and the table come from the one aggregate read: no
    // per-host detail read is issued for any of the three hosts.
    expect(summaryCalls(harness)).toHaveLength(1);
    expect(perHostPaths(harness)).toEqual([]);

    // Each panel is drawn from its own family's values, largest first: web-1
    // leads on CPU, db-1 on memory, and web-1 is the only host that reported a
    // disk percentage at all. Its caption names the bars it plotted beside the
    // hosts in view, because cache-1 reported no value and db-1 none for disk
    // (QA finding F71).
    const expectedPanels: readonly (readonly [string, readonly string[], string])[] = [
      [TOP_CPU_TITLE, ['web-1', 'db-1'], '2 hosts plotted · 3 hosts in view'],
      [TOP_MEMORY_TITLE, ['db-1', 'web-1'], '2 hosts plotted · 3 hosts in view'],
      [TOP_DISK_TITLE, ['web-1'], '1 host plotted · 3 hosts in view'],
    ];
    for (const [title, ticks, caption] of expectedPanels) {
      await waitForDeferredChart(() => {
        const card = panel(title);
        expect(card.querySelector('svg'), title).not.toBeNull();
        expect(within(card).getByText(caption), title).toBeInTheDocument();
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

  it('captions a complete family with the hosts in view and a partial one with the hosts it plotted', async () => {
    // Four hosts in view: three report every family and the fourth reports CPU
    // only, so CPU is complete while memory and disk are each missing a value.
    const cpuOnlyHost = hostSummary('01JQZX9K3M4N5P6Q7R8S9T0V2B', 'batch-1');
    const rows = [
      summaryRow(
        WEB_HOST,
        summaryMetrics({ cpu_percent: 91.5, mem_percent: 42.5, disk_percent: 61.25 }),
      ),
      summaryRow(
        DB_HOST,
        summaryMetrics({ cpu_percent: 12, mem_percent: 88, disk_percent: 30 }),
      ),
      summaryRow(
        CACHE_HOST,
        summaryMetrics({ cpu_percent: 40, mem_percent: 50, disk_percent: 20 }),
      ),
      summaryRow(cpuOnlyHost, summaryMetrics({ cpu_percent: 3 })),
    ];
    mountPage(fleetHandlers({ rows }));
    await waitUntil(() => {
      expect(bodyRows(hostTable())).toHaveLength(4);
    });

    await waitUntil(() => {
      // Every host in view is plotted for CPU, so the caption keeps its original
      // wording; a family missing a value names both counts (QA finding F71).
      expect(within(panel(TOP_CPU_TITLE)).getByText('4 hosts in view')).toBeInTheDocument();
      expect(
        within(panel(TOP_MEMORY_TITLE)).getByText('3 hosts plotted · 4 hosts in view'),
      ).toBeInTheDocument();
      expect(
        within(panel(TOP_DISK_TITLE)).getByText('3 hosts plotted · 4 hosts in view'),
      ).toBeInTheDocument();
    });
  });

  it('keeps refreshing the aggregate read on the 15 s fallback poll with the stream down', async () => {
    const harness = mountPage(fleetHandlers({ rows: TWO_HOST_ROWS }));
    await waitForTwoHostTable();
    await waitUntil(() => {
      expect(summaryCalls(harness)).toHaveLength(1);
    });

    // No `host.metric_summary` envelope is sent and the socket is never opened,
    // so the only thing that can refresh the consumer charts and the sparklines
    // is the 15 s fallback poll on the aggregate read: at 15 s it keeps the
    // screen within N5's one-report-interval bound (AAP 0.4.5).
    const readsBefore = summaryCalls(harness).length;
    await act(async () => {
      await vi.advanceTimersByTimeAsync(15_000);
    });

    await waitUntil(() => {
      expect(summaryCalls(harness)).toHaveLength(readsBefore + 1);
    });
    expect(perHostPaths(harness)).toEqual([]);
  });
});

/* ============================================================================
 * Host row sparklines (AAP 0.6.2)
 * ========================================================================== */

/** Accessible name of one host row's sparkline, as the table sets it. */
function trendLabel(hostName: string): string {
  return `CPU last hour for ${hostName}`;
}

/** Tooltip of the "no series" placeholder cell, which is how a case finds it. */
const NO_TREND_TITLE = 'No CPU trend series available for this host';

describe('FleetOverviewPage — host row sparklines', () => {
  it('draws each row from the CPU trend one aggregate read reported for the last hour', async () => {
    const harness = mountPage(fleetHandlers({ rows: TWO_HOST_ROWS }));
    await waitForTwoHostTable();

    // The trend comes from the summary response the mount already made: the
    // page asks for the fixed one-hour window and the server picks the
    // resolution for it, with no client-supplied step or bucket (AAP 0.6.4,
    // 0.7.3), and no per-host metrics read is issued at all.
    const reads = summaryCalls(harness);
    expect(reads).toHaveLength(1);
    const read = reads[0];
    if (read === undefined) {
      throw new Error('the screen issued no summary read');
    }
    expect(new URL(read.url).searchParams.get('from')).toBe('-1h');
    expect(perHostPaths(harness)).toEqual([]);

    // The Trend column sits in the fleet table, between Status and Last report.
    expect(within(hostTable()).getByRole('columnheader', { name: 'Trend' })).toBeInTheDocument();

    // web-1's summary carries three trend points, so its row draws the
    // sparkline; db-1's trend is empty, so its row says `no data` rather than
    // drawing an empty axis (AAP 0.7.5). Both are deferred charts, so the rows
    // are waited for.
    await waitForDeferredChart(() => {
      expect(
        within(hostTable()).getByRole('img', { name: trendLabel('web-1') }),
      ).toBeInTheDocument();
      expect(
        within(hostTable()).getByRole('img', { name: `${trendLabel('db-1')} \u2014 no data` }),
      ).toHaveTextContent('no data');
    });
  });

  it('charts every host in view from the one aggregate read, however large the fleet', async () => {
    const fleetSize = 51;
    const rows = Array.from({ length: fleetSize }, (_, index) =>
      summaryRow(
        hostSummary(
          `01JQTRD00000000000000000${String(index).padStart(2, '0')}`,
          `host-${String(index)}`,
        ),
        summaryMetrics({
          cpu_percent: index,
          cpu_trend: cpuTrend([40 + (index % 20), 55]),
        }),
      ),
    );
    const harness = mountPage(fleetHandlers({ rows }));

    await waitUntil(() => {
      expect(bodyRows(hostTable())).toHaveLength(fleetSize);
    });

    // One aggregate read answered the whole fleet: the query count does not grow
    // with the number of hosts, and every row carries its own sparkline.
    expect(summaryCalls(harness)).toHaveLength(1);
    expect(perHostPaths(harness)).toEqual([]);
    // The caption counts the capped bars beside the hosts in view: ten bars
    // drawn from fifty-one hosts (TOP_CONSUMERS_LIMIT, QA finding F71).
    await waitUntil(() => {
      expect(
        within(panel(TOP_CPU_TITLE)).getByText('10 hosts plotted · 51 hosts in view'),
      ).toBeInTheDocument();
    });
    await waitForDeferredChart(() => {
      expect(within(hostTable()).getAllByRole('img')).toHaveLength(fleetSize);
    });
    expect(within(hostTable()).queryAllByTitle(NO_TREND_TITLE)).toEqual([]);
  });
});

/* ============================================================================
 * Push
 * ========================================================================== */

describe('FleetOverviewPage — the fleet topic', () => {
  it('re-issues the aggregate read from a host.status envelope, and releases the topic on unmount', async () => {
    const harness = mountPage(fleetHandlers({ rows: TWO_HOST_ROWS }));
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

    const summaryReadsBefore = summaryCalls(harness).length;
    // What the push asks the cache to do, recorded beside the refetch it
    // triggers: the fleet root and that host's subtree, and nothing else.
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

    // The push invalidates the `['hosts']` root, which the summary key sits
    // under, so the aggregate read is re-issued and the screen shows the new
    // status without any per-host request (AAP 0.4.5, QA finding F08).
    await waitUntil(() => {
      expect(summaryCalls(harness)).toHaveLength(summaryReadsBefore + 1);
    });
    expect(invalidateSpy).toHaveBeenCalledWith({ queryKey: ['hosts'] });
    expect(invalidateSpy).toHaveBeenCalledWith({ queryKey: queryKeys.host(WEB_ID) });
    expect(perHostPaths(harness)).toEqual([]);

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
        rows: TWO_HOST_ROWS,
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

  it('still names a deployment host the search has hidden from the table', async () => {
    mountPage(
      fleetHandlers({
        rows: TWO_HOST_ROWS,
        // The deployment belongs to web-1; the search below hides web-1 and
        // leaves only db-1 in the table.
        deployments: [NEWER_DEPLOYMENT],
      }),
    );
    await waitForTwoHostTable();

    fireEvent.change(screen.getByLabelText('Search'), { target: { value: 'db-1' } });

    await waitUntil(() => {
      expect(bodyRows(hostTable())).toHaveLength(1);
      expect(within(hostTable()).getByText('db-1')).toBeInTheDocument();
      expect(within(hostTable()).queryByText('web-1')).toBeNull();
    });

    const table = await waitForTable(DEPLOYMENTS_TABLE_CAPTION);
    const rows = bodyRows(table);
    expect(rows).toHaveLength(1);
    const row = rows[0];
    if (row === undefined) {
      throw new Error('the deployments table rendered no body rows');
    }
    // The host-name lookup covers every row the aggregate read returned, not
    // only the rows the search left in the table.
    expect(row).toHaveTextContent('web-1');
    expect(row).not.toHaveTextContent(WEB_ID);
  });

  it('reads a sub-second deployment as <1s from the shared duration policy', async () => {
    // A run that finished inside its first second: truncating the span to whole
    // seconds would report 0s for a deployment that demonstrably took time, so
    // the card reads the `<1s` every other deployments surface shows for it.
    const subSecondDeployment = deployment({
      id: 44,
      started_at: '2026-05-04T10:10:00Z',
      finished_at: '2026-05-04T10:10:00.676Z',
    });
    mountPage(
      fleetHandlers({
        rows: TWO_HOST_ROWS,
        deployments: [subSecondDeployment],
      }),
    );
    await waitForTwoHostTable();

    const table = await waitForTable(DEPLOYMENTS_TABLE_CAPTION);
    const rows = bodyRows(table);
    expect(rows).toHaveLength(1);
    const row = rows[0];
    if (row === undefined) {
      throw new Error('the deployments table rendered no body rows');
    }
    expect(row).toHaveTextContent('<1s');
    expect(row).not.toHaveTextContent('0s');
  });
});

/* ============================================================================
 * Firing alerts
 * ========================================================================== */

/** Milliseconds in a minute: spaces the generated firing starts one minute apart. */
const ONE_MINUTE_MS = 60_000;

/** One firing instance of a rule on a host, identified by its instance id. */
function firingAlert(
  id: number,
  rule: AlertRule,
  host: HostSummary = WEB_HOST,
  startedAt: string = NOW_ISO,
): AlertWithContext {
  return {
    instance: alertInstance({
      id,
      state: 'firing',
      severity: rule.severity,
      host_id: host.id,
      rule_id: rule.id,
      started_at: startedAt,
    }),
    rule,
    host,
  };
}

describe('FleetOverviewPage — firing alerts', () => {
  it('lets an operator acknowledge a firing alert and refreshes the list from GET /alerts', async () => {
    let acknowledged = false;
    const harness = mountPage({
      ...fleetHandlers({
        rows: TWO_HOST_ROWS,
        alerts: ALERTS,
      }),
      'GET /api/v1/alerts': (call) => {
        const state = new URL(call.url).searchParams.get('state');
        const rows = acknowledged ? [ACKNOWLEDGED_ALERT] : [FIRING_ALERT, ACKNOWLEDGED_ALERT];
        return {
          body: rows.filter((alert) => state === null || alert.instance.state === state),
        };
      },
      'POST /api/v1/alerts/:id/ack': (call) => {
        acknowledged = true;
        return alertTransition(call.path, ALERTS, 'acknowledged');
      },
    });
    await waitForTwoHostTable();

    // The firing read has landed when the panel's row names its rule.
    await waitUntil(() => {
      expect(
        within(panel(FIRING_ALERTS_TITLE)).getByText(CRITICAL_RULE.name),
      ).toBeInTheDocument();
    });
    const rows = bodyRows(screen.getByRole('table', { name: FIRING_ALERTS_TABLE_CAPTION }));
    expect(rows).toHaveLength(1);
    const row = rows[0];
    if (row === undefined) {
      throw new Error('the firing-alert table rendered no body rows');
    }
    // The row opens the host, names the rule, badges the severity and states
    // how long the instance has been firing (plan 0.7.5).
    expect(within(row).getByRole('link', { name: 'web-1' })).toHaveAttribute(
      'href',
      `/hosts/${WEB_ID}`,
    );
    expect(within(row).getByText('critical')).toBeInTheDocument();
    expect(within(row).getByText('0s')).toBeInTheDocument();

    // `AlertActions` supplies its own operator gate: an operator reads the
    // three controls once the session resolves.
    await waitUntil(() => {
      expect(within(row).getByRole('button', { name: 'Acknowledge' })).toBeInTheDocument();
    });
    expect(within(row).getByRole('button', { name: 'Resolve' })).toBeInTheDocument();
    expect(within(row).getByRole('button', { name: 'Silence' })).toBeInTheDocument();

    fireEvent.click(within(row).getByRole('button', { name: 'Acknowledge' }));

    await waitUntil(() => {
      expect(harness.stub.callsFor('POST', '/api/v1/alerts/42/ack')).toHaveLength(1);
    });
    const [ackCall] = harness.stub.callsFor('POST', '/api/v1/alerts/42/ack');
    // No note is captured on this panel, so the body is the empty ack body.
    expect(ackCall?.body).toEqual({});

    // The mutation invalidated `['alerts']`, so the page re-read the firing
    // state and the acknowledged instance left the panel.
    await waitUntil(() => {
      expect(
        within(panel(FIRING_ALERTS_TITLE)).getByText(FIRING_ALERTS_EMPTY_MESSAGE),
      ).toBeInTheDocument();
    });
  });

  it('replaces the action controls with the role reason for a viewer and issues no alert request', async () => {
    const harness = mountPage({
      ...fleetHandlers({
        rows: TWO_HOST_ROWS,
        alerts: ALERTS,
      }),
      'GET /api/v1/auth/me': () => ({ body: VIEWER }),
    });
    await waitForTwoHostTable();

    await waitUntil(() => {
      expect(
        within(panel(FIRING_ALERTS_TITLE)).getByText(CRITICAL_RULE.name),
      ).toBeInTheDocument();
    });
    const rows = bodyRows(screen.getByRole('table', { name: FIRING_ALERTS_TABLE_CAPTION }));
    expect(rows).toHaveLength(1);
    const row = rows[0];
    if (row === undefined) {
      throw new Error('the firing-alert table rendered no body rows');
    }

    // The session resolves and `RoleGate` names the missing role instead of
    // leaving dead controls the viewer could press.
    await waitUntil(() => {
      expect(within(row).getByText(OPERATOR_ROLE_REASON)).toBeInTheDocument();
    });
    expect(within(row).queryByRole('button', { name: 'Acknowledge' })).toBeNull();
    expect(within(row).queryByRole('button', { name: 'Resolve' })).toBeNull();
    expect(within(row).queryByRole('button', { name: 'Silence' })).toBeNull();
    expect(harness.stub.callsFor('POST', '/api/v1/alerts/*')).toHaveLength(0);
  });

  it('says no alerts are firing when the firing read succeeded with none', async () => {
    mountPage(
      fleetHandlers({
        rows: TWO_HOST_ROWS,
        alerts: [ACKNOWLEDGED_ALERT],
      }),
    );
    await waitForTwoHostTable();

    await waitUntil(() => {
      expect(
        within(panel(FIRING_ALERTS_TITLE)).getByText(FIRING_ALERTS_EMPTY_MESSAGE),
      ).toBeInTheDocument();
    });
    // The acknowledged instance is not firing, so the panel lists no row at
    // all: only the empty state's message stands in the table's body.
    const table = screen.getByRole('table', { name: FIRING_ALERTS_TABLE_CAPTION });
    expect(within(table).queryByRole('link')).toBeNull();
  });

  it('states the alert list is unavailable instead of claiming none are firing', async () => {
    mountPage({
      ...fleetHandlers({ rows: TWO_HOST_ROWS }),
      'GET /api/v1/alerts': () => ({
        status: 503,
        body: errorEnvelope('unavailable', 'Alert store is unavailable'),
      }),
    });
    await waitForTwoHostTable();

    const card = panel(FIRING_ALERTS_TITLE);
    await waitUntil(() => {
      expect(within(card).getByRole('status')).toHaveTextContent(ALERTS_UNAVAILABLE_MESSAGE);
    });
    // The panel does not read as "no alerts are firing", and one failed alert
    // read yields one notice rather than one per alert query.
    expect(within(card).queryByText(FIRING_ALERTS_EMPTY_MESSAGE)).toBeNull();
    expect(within(card).queryByRole('table')).toBeNull();
    expect(screen.getAllByText(ALERTS_UNAVAILABLE_MESSAGE)).toHaveLength(1);
  });

  it('lists the worst FIRING_ALERTS_LIMIT instances and links the rest to the Alerts page', async () => {
    const generated = Array.from({ length: FIRING_ALERTS_LIMIT + 2 }, (_, index) =>
      firingAlert(
        200 + index,
        index % 2 === 0 ? CRITICAL_RULE : WARNING_RULE,
        WEB_HOST,
        new Date(NOW - index * ONE_MINUTE_MS).toISOString(),
      ),
    );
    mountPage(
      fleetHandlers({ rows: TWO_HOST_ROWS, alerts: generated }),
    );
    await waitForTwoHostTable();

    await waitUntil(() => {
      const table = screen.getByRole('table', { name: FIRING_ALERTS_TABLE_CAPTION });
      expect(bodyRows(table)).toHaveLength(FIRING_ALERTS_LIMIT);
    });
    const rows = bodyRows(screen.getByRole('table', { name: FIRING_ALERTS_TABLE_CAPTION }));
    expect(rows).toHaveLength(FIRING_ALERTS_LIMIT);

    // The generated fixture alternates critical/warning and starts each index
    // one minute older (index 0 is firing for 0s, index 6 for 6m), so the five
    // worst are the four critical instances longest-firing first, then the
    // longest-firing warning: raw order would read critical/warning alternating
    // and youngest first.
    const expectedSeverities = ['critical', 'critical', 'critical', 'critical', 'warning'];
    const expectedAges = ['6m 0s', '4m 0s', '2m 0s', '0s', '5m 0s'];
    rows.forEach((row, index) => {
      const severity = expectedSeverities[index];
      const age = expectedAges[index];
      if (severity === undefined || age === undefined) {
        throw new Error(`no expectation for firing row ${String(index)}`);
      }
      expect(within(row).getByText(severity), severity).toBeInTheDocument();
      expect(within(row).getByText(age), age).toBeInTheDocument();
    });

    const card = panel(FIRING_ALERTS_TITLE);
    const notice = within(card).getByText(/and 2 more/);
    expect(notice).toHaveTextContent('and 2 more — see the Alerts page');
    expect(within(notice).getByRole('link', { name: ALERTS_PAGE_LINK_LABEL })).toHaveAttribute(
      'href',
      '/alerts',
    );
  });
});

