/**
 * Behavioural tests for the dashboard's route table and app shell —
 * `src/router.tsx` and the error boundary in `src/App.tsx` (AAP 0.7.5, 0.8.1,
 * 0.11.1; finding open25-spa-routes-absent).
 *
 * The route table is the only thing that decides which screen an address
 * renders, so every case here mounts the real `AppRoutes` inside a memory
 * router and the real query cache, drives it through the real `useAuth` store
 * and the real API client, and asserts what an operator sees at that URL. No
 * screen, guard or provider is replaced and no module is mocked (AAP 0.5.4 pins
 * no mocking library).
 *
 * What the cases pin:
 *
 * - **Public and guarded split** (0.7.3, `RequireAuth`): an anonymous deep link
 *   to `/alerts` lands on `/login?next=%2Falerts` with the sign-in form and no
 *   shell, while `/login` itself is reachable without a session.
 * - **The shell wraps every signed-in screen** (`AppShell`, file decisions for
 *   `AlertBanner`): `/alerts` renders the Alerts screen inside the primary
 *   navigation landmark, with the six links every role may reach and no
 *   Settings link for an operator.
 * - **The admin-only screen** (0.7.5, `RoleGate`): `/settings` tells an
 *   operator it requires the admin role and issues none of the panel reads,
 *   while an admin sees the page and its three panels.
 * - **Host detail and its six sections** (file decisions for
 *   `HostDetailPage`, `ContainerList`, `LogsTab`): `/hosts/:id` renders the
 *   layout with the index Metrics section, `/hosts/:id/containers` renders the
 *   Containers card with the route's host id in the request path, and
 *   `/hosts/:id/logs` renders the Logs tab's sources card and table from the
 *   sources read the route's host id names.
 * - **A lazily loaded screen** (code splitting in `router.tsx`): `/topology`
 *   resolves through the shell's suspense boundary and renders inside the
 *   shell once its chunk arrives.
 * - **Unknown addresses** (0.14.1): a path no route names renders the not-found
 *   state inside the shell rather than a blank document.
 * - **The error boundary** (`App.tsx`): a render failure is named through
 *   `StateMessage` and the retry action remounts the guarded tree, while a
 *   lazily imported screen whose chunk failed to load says so and reloads the
 *   page on retry, since `React.lazy` never re-runs a rejected import.
 *
 * Determinism (0.14.2): each case builds its own fetch stub, its own socket
 * registry and its own query cache through `test/render.tsx`; the two
 * module-scoped stores (`useAuth`, `useStream`) are reset before and after each
 * case; fixtures are fixed ULIDs and timestamps; no case reads the wall clock
 * and no case depends on another's order.
 */
import { configure, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { StrictMode, Suspense, lazy } from 'react';
import type { ComponentType, ReactElement } from 'react';
import { useLocation } from 'react-router';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import type {
  AlertRule,
  AlertRuleWithOverrides,
  AlertWithContext,
  AuthUser,
  ChannelStatus,
  HostDetailResponse,
  HostSummary,
  LogSearchResponse,
  LogSource,
  MetricResponse,
  StreamTicket,
  TopologyNode,
  TopologySnapshot,
} from './api/types';
import { App, AppErrorBoundary } from './App';
import { resetAuthForTests } from './hooks/useAuth';
import { resetStreamForTests } from './hooks/useStream';
import { AppRoutes } from './router';
import { createFetchStub, installWebSocketFake, renderWithProviders, seedSessionHint } from './test/render';
import type {
  FetchStub,
  FetchStubHandlers,
  StubResponse,
  WebSocketFakeRegistry,
} from './test/render';

/**
 * Async budget for every `findBy*` and `waitFor` in this file. Every case
 * mounts the whole `AppRoutes` inside the real shell and query cache, so a
 * query settles only after the suspense boundary's lazy chunk and the stubbed
 * reads behind it have resolved: the first render of the whole route tree has
 * been observed at 1.2-1.8s under coverage instrumentation or on a loaded host,
 * past Testing Library's 1000ms default. Five seconds raises that default here,
 * for this file only, and stays inside vitest's 10000ms `testTimeout`
 * (vitest.config.ts) without changing what any assertion expects.
 */
configure({ asyncUtilTimeout: 5_000 });

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** A host id in the ULID form `hosts.id` carries. */
const HOST_ID = '01JQZX9K3M4N5P6Q7R8S9T0V1W';

/** The host's name: the detail heading and the page region's label both carry it. */
const HOST_NAME = 'sim-a';

/** The 15-minute access token lifetime AAP 0.3.2 sets. */
const ACCESS_TTL_SECONDS = 900;

/** The bearer the session bootstrap hands out; assembled at run time, never a secret. */
const ACCESS_TOKEN = ['test', 'access', 'token'].join('-');

/** The two identities the cases sign in as; both addresses are assembled at run time. */
const OPERATOR: AuthUser = {
  id: 1,
  email: ['operator', 'fleetview.local'].join('@'),
  role: 'operator',
};
const ADMIN: AuthUser = { id: 2, email: ['admin', 'fleetview.local'].join('@'), role: 'admin' };

/** The single-use ticket the stubbed `POST /api/v1/stream/tickets` hands back. */
const STREAM_TICKET: StreamTicket = { ticket: 'stream-ticket-1', expires_at: '2026-05-04T10:16:30Z' };

/** A fleet row, as `GET /api/v1/hosts` answers it. */
const HOST: HostSummary = {
  id: HOST_ID,
  name: HOST_NAME,
  status: 'up',
  last_report_at: '2026-05-04T10:15:00.000Z',
  report_interval_seconds: 30,
  clock_offset_ms: 0,
  agent_version: '1.0.0',
  open_alerts: 1,
  labels: {},
  token_last_four: null,
  token_created_at: null,
  token_revoked_at: null,
};

/** `GET /api/v1/hosts/:id` as a healthy host answers it. */
const HOST_DETAIL: HostDetailResponse = {
  host: HOST,
  counts: { open_alerts: 1, services: 2, deployments: 1, log_sources: 2 },
  latest_metrics: {
    collected_at: '2026-05-04T10:15:00.000Z',
    cpu_percent: 12.5,
    mem_percent: 40.1,
    disk_percent: 55,
    net_recv_bps: 1024,
    net_sent_bps: 512,
  },
};

/** An empty metrics answer: the charts say the window holds no data. */
const EMPTY_METRICS: MetricResponse = { resolution: 'raw', series: [] };

/** The host's one configured log source, as `GET /api/v1/hosts/:id/log-sources` answers it. */
const LOG_SOURCE: LogSource = {
  id: 7,
  name: 'app',
  path: '/var/log/app.log',
  allowed_root: '/var/log',
  enabled: true,
  last_seen_size: 4096,
};

/** An empty log-search page: no retained line matches, and there is no older page. */
const EMPTY_LOG_SEARCH: LogSearchResponse = { items: [], next_cursor: null };

/** A percentage rule the Alerts screen lists. */
const CPU_RULE: AlertRule = {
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
  channel_config: { recipients: [ADMIN.email] },
  repeat_interval_seconds: 3600,
  enabled: true,
};

/** The rule table `GET /api/v1/alert-rules` answers with: one rule, no overrides. */
const RULE_ROWS: readonly AlertRuleWithOverrides[] = [{ rule: CPU_RULE, overrides: [] }];

/** The firing instance of that rule on the fleet's only host. */
const FIRING_ROW: AlertWithContext = {
  instance: {
    id: 42,
    host_id: HOST_ID,
    rule_id: CPU_RULE.id,
    target: '',
    state: 'firing',
    severity: 'critical',
    started_at: '2026-05-04T10:00:00Z',
    acknowledged_at: null,
    acknowledged_by: null,
    resolved_at: null,
    silenced_until: null,
    silence_reason: null,
    value: 93.4,
    breach_count: 2,
  },
  rule: CPU_RULE,
  host: HOST,
};

/** The channel status `GET /api/v1/settings/channels` answers with: no secret in it. */
const CHANNELS: ChannelStatus = {
  email: { enabled: true, from: ADMIN.email },
  slack: { enabled: false },
};

/** One managed host in the topology snapshot the lazy Topology screen reads. */
const TOPOLOGY_HOST_NODE: TopologyNode = {
  id: 'host-a',
  kind: 'host',
  label: 'sim-host-a',
  status: 'up',
  ports: [8080],
  stale: false,
};

/** The external leaf that host connected to. */
const TOPOLOGY_EXTERNAL_NODE: TopologyNode = {
  id: 'external-1',
  kind: 'external',
  label: '203.0.113.7',
  status: null,
  ports: [],
  stale: false,
};

/** The snapshot `GET /api/v1/topology` answers with: the host, its leaf and their link. */
const TOPOLOGY_SNAPSHOT: TopologySnapshot = {
  nodes: [TOPOLOGY_HOST_NODE, TOPOLOGY_EXTERNAL_NODE],
  links: [
    {
      source: TOPOLOGY_HOST_NODE.id,
      target: TOPOLOGY_EXTERNAL_NODE.id,
      ports: [443],
      established_count: 2,
    },
  ],
  generated_at: '2026-05-04T10:15:00.000Z',
  stale: false,
};

/** The `401` an absent refresh cookie produces: the normal anonymous cold start. */
const UNAUTHORIZED: StubResponse = {
  status: 401,
  body: { error: { code: 'unauthorized', message: 'Not authenticated', details: {} } },
};

/* ============================================================================
 * Wording the cases assert — spelled as the operator reads it
 * ========================================================================== */

/** Accessible name of the shell's primary navigation landmark. */
const PRIMARY_NAV_LABEL = 'Primary';

/** The six destinations every role sees, with the href each link carries. */
const PRIMARY_LINKS: readonly { readonly label: string; readonly href: string }[] = [
  { label: 'Fleet', href: '/' },
  { label: 'Logs', href: '/logs' },
  { label: 'Alerts', href: '/alerts' },
  { label: 'Topology', href: '/topology' },
  { label: 'Deployments', href: '/deployments' },
  { label: 'Uptime', href: '/uptime' },
];

/** The admin-only destination, and the reason a role below admin reads instead. */
const SETTINGS_LABEL = 'Settings';
const ADMIN_REASON = 'Requires the admin role';

/** The settings panels, in the order the page composes them. */
const PANEL_HEADINGS = ['Users', 'Host agent tokens', 'Notification channels'] as const;

/** Accessible name of the host detail tab list and its six labels, in screen order. */
const TAB_LIST_LABEL = 'Host sections';
const TAB_LABELS = ['Metrics', 'Containers', 'Services', 'Logs', 'Deployments', 'Terminal'] as const;

/** The Containers section's own copy. */
const CONTAINERS_TITLE = 'Containers';
const CONTAINERS_CAPTION = 'Containers on this host';
const CONTAINERS_EMPTY = 'No containers on this host.';

/** The Logs section's own copy: its sources card heading and the table's caption. */
const LOGS_SOURCES_TITLE = 'Log sources';

/** The not-found state's copy. */
const NOT_FOUND_MESSAGE = 'This screen does not exist.';
const NOT_FOUND_LINK_LABEL = 'Back to the fleet';

/**
 * The not-found screen's own name: its level-1 heading, and the screen name the
 * shell writes into `document.title` for the catch-all route.
 */
const NOT_FOUND_SCREEN_NAME = 'Page not found';
const NOT_FOUND_TITLE = 'Page not found — Fleetview';

/** The title `index.html` ships with, which a fresh page load carries into the tab. */
const INDEX_TITLE = 'Fleetview';

/** The lazily loaded Topology screen's title: its level-1 heading and its nav link's name. */
const TOPOLOGY_TITLE = 'Topology';

/** Accessible name of the Topology screen's node list table. */
const TOPOLOGY_NODE_LIST_CAPTION = 'Nodes in this snapshot';

/** The error boundary's copy and the witness its guarded child renders once healthy. */
const RENDER_FAILED_MESSAGE = 'This screen could not be rendered.';
const SCREEN_LOAD_FAILED_MESSAGE = 'This screen could not be loaded. Retry reloads the page.';
const BOUNDARY_RECOVERED_WITNESS = 'the guarded tree rendered again';

/** Test id of the component that publishes the router's current location. */
const LOCATION_TEST_ID = 'current-location';

/* ============================================================================
 * Harness
 * ========================================================================== */

let registry: WebSocketFakeRegistry;

beforeEach(() => {
  // Both stores are module-scoped singletons — the session holds the access
  // token, the stream holds its held topics — so neither may carry over.
  resetAuthForTests();
  resetStreamForTests();
  registry = installWebSocketFake();
  // The document survives between cases in one worker while the shell writes
  // `document.title` on every route it mounts, so each case starts from what a
  // fresh page load carries: a title an earlier case left behind is not proof
  // that the shell wrote one here (plan 0.14.2).
  document.title = INDEX_TITLE;
});

afterEach(() => {
  resetStreamForTests();
  resetAuthForTests();
  registry.uninstall();
  // The application case drives the browser history through `BrowserRouter`;
  // the address it navigated to must not outlive the case.
  window.history.replaceState({}, '', '/');
});

/** Installs a fetch stub for one case; the registry restores globals afterwards. */
function installStub(handlers: FetchStubHandlers): FetchStub {
  const stub = createFetchStub(handlers);
  stub.install();
  return stub;
}

/**
 * Installs the handlers of a signed-in browser: the session-presence hint the
 * bootstrap probe is gated on, then the handlers themselves. A case whose
 * subject is a signed-out visitor uses `installStub(anonymousHandlers())`
 * instead, which leaves the hint absent so the load sends no probe at all.
 */
function installSessionStub(handlers: FetchStubHandlers): FetchStub {
  seedSessionHint();
  return installStub(handlers);
}

/** Renders the real route table at `route` with a witness of the router's location. */
function mountRoutes(route: string): void {
  renderWithProviders(
    <>
      <LocationWitness />
      <AppRoutes />
    </>,
    { route },
  );
}

/**
 * Publishes the router's current path and query so a redirect case can assert
 * the address the operator was sent to instead of only what rendered there.
 */
function LocationWitness(): ReactElement {
  const location = useLocation();
  return <p data-testid={LOCATION_TEST_ID}>{`${location.pathname}${location.search}`}</p>;
}

/** The anonymous session: the refresh cookie is absent, so the bootstrap is refused silently. */
function anonymousHandlers(): FetchStubHandlers {
  return { 'POST /api/v1/auth/refresh': () => UNAUTHORIZED };
}

/**
 * The signed-in session: the refresh answers a token, the identity read names
 * the user, and the shared stream mints its single-use ticket.
 */
function sessionHandlers(user: AuthUser): FetchStubHandlers {
  return {
    'POST /api/v1/auth/refresh': () => ({
      body: { access_token: ACCESS_TOKEN, expires_in: ACCESS_TTL_SECONDS },
    }),
    'GET /api/v1/auth/me': () => ({ body: user }),
    'POST /api/v1/stream/tickets': () => ({ body: STREAM_TICKET }),
  };
}

/**
 * The reads `AppShell` itself makes on every signed-in route: the host scope
 * selector lists the fleet and the alert banner reads the firing instances.
 */
const SHELL_HANDLERS: FetchStubHandlers = {
  'GET /api/v1/hosts': () => ({ body: [HOST] }),
  'GET /api/v1/alerts': () => ({ body: [] }),
};

/** The reads the host detail layout, the header and the six sections make. */
const HOST_HANDLERS: FetchStubHandlers = {
  'GET /api/v1/hosts/:id': () => ({ body: HOST_DETAIL }),
  'GET /api/v1/hosts/:id/metrics': () => ({ body: EMPTY_METRICS }),
  'GET /api/v1/hosts/:id/containers': () => ({ body: [] }),
  'GET /api/v1/hosts/:id/log-sources': () => ({ body: [LOG_SOURCE] }),
  'GET /api/v1/logs': () => ({ body: EMPTY_LOG_SEARCH }),
  'GET /api/v1/alert-rules': () => ({ body: [] }),
};

/** The admin-only reads the Settings screen's three panels make. */
const SETTINGS_HANDLERS: FetchStubHandlers = {
  'GET /api/v1/users': () => ({ body: [] }),
  'GET /api/v1/settings/channels': () => ({ body: CHANNELS }),
};

/** Every request a test made for `pattern`, or a failure naming the read it never made. */
function callsForOrThrow(stub: FetchStub, pattern: string): readonly FetchStub['calls'][number][] {
  const calls = stub.callsFor('GET', pattern);
  if (calls.length === 0) {
    throw new Error(`No GET ${pattern} call was made`);
  }
  return calls;
}

/* ============================================================================
 * Public and guarded routes
 * ========================================================================== */

describe('AppRoutes: the public and guarded split', () => {
  it('sends an anonymous deep link to the sign-in form, keeping the address asked for', async () => {
    installStub(anonymousHandlers());

    mountRoutes('/alerts');

    expect(await screen.findByRole('button', { name: 'Sign in' })).toBeInTheDocument();
    expect(screen.getByTestId(LOCATION_TEST_ID)).toHaveTextContent('/login?next=%2Falerts');
    // The shell is not mounted for a visitor with no session.
    expect(screen.queryByRole('navigation', { name: PRIMARY_NAV_LABEL })).toBeNull();
  });

  it('serves the sign-in form at /login without a session and without the shell', async () => {
    installStub(anonymousHandlers());

    mountRoutes('/login');

    expect(await screen.findByRole('button', { name: 'Sign in' })).toBeInTheDocument();
    expect(screen.getByTestId(LOCATION_TEST_ID)).toHaveTextContent('/login');
    expect(screen.queryByRole('navigation', { name: PRIMARY_NAV_LABEL })).toBeNull();
  });
});

/* ============================================================================
 * The signed-in shell
 * ========================================================================== */

describe('AppRoutes: a signed-in screen inside the shell', () => {
  it('renders /alerts inside AppShell with the primary navigation and the Alerts screen', async () => {
    installSessionStub({
      ...sessionHandlers(OPERATOR),
      ...SHELL_HANDLERS,
      'GET /api/v1/alerts': () => ({ body: [FIRING_ROW] }),
      'GET /api/v1/alert-rules': () => ({ body: RULE_ROWS }),
    });

    mountRoutes('/alerts');

    const nav = await screen.findByRole('navigation', { name: PRIMARY_NAV_LABEL });
    for (const link of PRIMARY_LINKS) {
      const element = within(nav).getByRole('link', { name: link.label });
      expect(element).toHaveAttribute('href', link.href);
    }
    // Settings is hidden from a role that cannot open it rather than offered.
    expect(within(nav).queryByRole('link', { name: SETTINGS_LABEL })).toBeNull();

    // The screen rendered into the shell's main landmark, not beside it.
    const main = screen.getByRole('main');
    expect(
      await within(main).findByRole('heading', { level: 1, name: 'Alerts' }),
    ).toBeInTheDocument();

    // The Alerts screen's own content: it opens on the Active queue, so the
    // firing instance the API answered with is the row on screen.
    expect(screen.getByRole('tablist', { name: 'Alert views' })).toBeInTheDocument();
    const alertTable = await screen.findByRole('table', { name: 'Alert instances' });
    expect(await within(alertTable).findByText(CPU_RULE.name)).toBeInTheDocument();
    expect(screen.getByTestId(LOCATION_TEST_ID)).toHaveTextContent('/alerts');
  });
});

/* ============================================================================
 * The application composition
 * ========================================================================== */

describe('App: the composition main.tsx mounts', () => {
  it('serves a routed deep link through the providers with one session bootstrap', async () => {
    window.history.pushState({}, '', '/alerts');
    const stub = installSessionStub({
      ...sessionHandlers(OPERATOR),
      ...SHELL_HANDLERS,
      'GET /api/v1/alerts': () => ({ body: [FIRING_ROW] }),
      'GET /api/v1/alert-rules': () => ({ body: RULE_ROWS }),
    });

    // StrictMode is what the entry mounts, so its double-invoked effects are
    // part of the behaviour under test.
    render(
      <StrictMode>
        <App />
      </StrictMode>,
    );

    const nav = await screen.findByRole('navigation', { name: PRIMARY_NAV_LABEL });
    expect(within(nav).getByRole('link', { name: 'Alerts' })).toHaveAttribute('href', '/alerts');
    expect(
      await screen.findByRole('heading', { level: 1, name: 'Alerts' }),
    ).toBeInTheDocument();

    // `App`'s mount effect, `RequireAuth` and `useAuth` share one memoised
    // bootstrap, so the page load sends exactly one refresh even under StrictMode.
    expect(stub.callsFor('POST', '/api/v1/auth/refresh')).toHaveLength(1);
    expect(stub.callsFor('GET', '/api/v1/auth/me')).toHaveLength(1);
  });
});

/* ============================================================================
 * The admin-only screen
 * ========================================================================== */

describe('AppRoutes: /settings is admin-only', () => {
  it('tells an operator the screen requires the admin role and reads none of its panels', async () => {
    const stub = installSessionStub({
      ...sessionHandlers(OPERATOR),
      ...SHELL_HANDLERS,
      ...SETTINGS_HANDLERS,
    });

    mountRoutes('/settings');

    expect(await screen.findByText(ADMIN_REASON)).toBeInTheDocument();
    expect(screen.queryByRole('heading', { level: 1, name: SETTINGS_LABEL })).toBeNull();
    // Neither the page nor its panels mounted, so no admin-only read left the browser.
    expect(stub.callsFor('GET', '/api/v1/users')).toHaveLength(0);
    expect(stub.callsFor('GET', '/api/v1/settings/channels')).toHaveLength(0);
  });

  it('renders the Settings screen and its three panels for an admin', async () => {
    installSessionStub({ ...sessionHandlers(ADMIN), ...SHELL_HANDLERS, ...SETTINGS_HANDLERS });

    mountRoutes('/settings');

    expect(
      await screen.findByRole('heading', { level: 1, name: SETTINGS_LABEL }),
    ).toBeInTheDocument();
    for (const heading of PANEL_HEADINGS) {
      expect(
        await screen.findByRole('heading', { level: 2, name: heading }),
      ).toBeInTheDocument();
    }
    // The admin also sees the Settings link in the primary navigation.
    const nav = screen.getByRole('navigation', { name: PRIMARY_NAV_LABEL });
    expect(within(nav).getByRole('link', { name: SETTINGS_LABEL })).toHaveAttribute(
      'href',
      '/settings',
    );
  });
});

/* ============================================================================
 * Host detail and its section routes
 * ========================================================================== */

describe('AppRoutes: the host detail layout and its sections', () => {
  it('renders the host layout with the index Metrics section at /hosts/:id', async () => {
    installSessionStub({ ...sessionHandlers(OPERATOR), ...SHELL_HANDLERS, ...HOST_HANDLERS });

    mountRoutes(`/hosts/${HOST_ID}`);

    const page = await screen.findByRole('region', { name: `Host ${HOST_NAME}` });
    expect(
      within(page).getByRole('heading', { level: 1, name: HOST_NAME }),
    ).toBeInTheDocument();

    const tablist = within(page).getByRole('tablist', { name: TAB_LIST_LABEL });
    const tabs = within(tablist).getAllByRole('tab');
    expect(tabs.map((tab) => tab.textContent)).toEqual([...TAB_LABELS]);
    expect(tabs.map((tab) => tab.getAttribute('aria-selected'))).toEqual([
      'true',
      'false',
      'false',
      'false',
      'false',
      'false',
    ]);

    // The index child rendered the Metrics section through the outlet.
    expect(await screen.findByRole('heading', { level: 2, name: 'CPU' })).toBeInTheDocument();
  });

  it('routes /hosts/:id/containers to the Containers card with the route host id', async () => {
    const stub = installSessionStub({
      ...sessionHandlers(OPERATOR),
      ...SHELL_HANDLERS,
      ...HOST_HANDLERS,
    });

    mountRoutes(`/hosts/${HOST_ID}/containers`);

    const page = await screen.findByRole('region', { name: `Host ${HOST_NAME}` });
    const tablist = within(page).getByRole('tablist', { name: TAB_LIST_LABEL });
    const selected = within(tablist)
      .getAllByRole('tab')
      .filter((tab) => tab.getAttribute('aria-selected') === 'true')
      .map((tab) => tab.textContent);
    expect(selected).toEqual(['Containers']);

    expect(
      await screen.findByRole('heading', { level: 2, name: CONTAINERS_TITLE }),
    ).toBeInTheDocument();
    expect(await screen.findByRole('table', { name: CONTAINERS_CAPTION })).toBeInTheDocument();
    expect(await screen.findByText(CONTAINERS_EMPTY)).toBeInTheDocument();

    // The section read the containers of the host the address names, and no other.
    const containerCalls = callsForOrThrow(stub, '/api/v1/hosts/:id/containers');
    expect(
      containerCalls.every((call) => call.path === `/api/v1/hosts/${HOST_ID}/containers`),
    ).toBe(true);
  });

  it('routes /hosts/:id/logs to the Logs tab with the route host id', async () => {
    const stub = installSessionStub({
      ...sessionHandlers(OPERATOR),
      ...SHELL_HANDLERS,
      ...HOST_HANDLERS,
    });

    mountRoutes(`/hosts/${HOST_ID}/logs`);

    const page = await screen.findByRole('region', { name: `Host ${HOST_NAME}` });
    const tablist = within(page).getByRole('tablist', { name: TAB_LIST_LABEL });
    const selected = within(tablist)
      .getAllByRole('tab')
      .filter((tab) => tab.getAttribute('aria-selected') === 'true')
      .map((tab) => tab.textContent);
    expect(selected).toEqual(['Logs']);

    // The Logs section's own content: its sources card, the named table and the
    // configured path the agent follows.
    expect(
      await screen.findByRole('heading', { level: 2, name: LOGS_SOURCES_TITLE }),
    ).toBeInTheDocument();
    expect(await screen.findByRole('table', { name: LOGS_SOURCES_TITLE })).toBeInTheDocument();
    expect(await screen.findByText(LOG_SOURCE.path)).toBeInTheDocument();

    // The section read the sources of the host the address names, and no other.
    const sourceCalls = callsForOrThrow(stub, '/api/v1/hosts/:id/log-sources');
    expect(
      sourceCalls.every((call) => call.path === `/api/v1/hosts/${HOST_ID}/log-sources`),
    ).toBe(true);

    // The first page of stored lines was searched for that same host and source.
    await waitFor(() => {
      expect(stub.callsFor('GET', '/api/v1/logs').length).toBeGreaterThan(0);
    });
    const firstLogCall = callsForOrThrow(stub, '/api/v1/logs')[0];
    if (firstLogCall === undefined) {
      throw new Error('no GET /api/v1/logs call was made');
    }
    const search = new URL(firstLogCall.url).searchParams;
    expect(search.get('host_id')).toBe(HOST_ID);
    expect(search.get('source_id')).toBe(String(LOG_SOURCE.id));
  });
});

/* ============================================================================
 * The lazily loaded screens
 * ========================================================================== */

describe('AppRoutes: a screen split out of the initial bundle', () => {
  it('resolves /topology through the shell suspense boundary and renders it inside the shell', async () => {
    const stub = installSessionStub({
      ...sessionHandlers(OPERATOR),
      ...SHELL_HANDLERS,
      'GET /api/v1/topology': () => ({ body: TOPOLOGY_SNAPSHOT }),
    });

    mountRoutes('/topology');

    // The shell is eager, so it is on screen while the screen's chunk loads;
    // the lazy screen lands in its main landmark once the chunk has arrived.
    const nav = await screen.findByRole('navigation', { name: PRIMARY_NAV_LABEL });
    expect(within(nav).getByRole('link', { name: TOPOLOGY_TITLE })).toHaveAttribute(
      'href',
      '/topology',
    );

    const main = screen.getByRole('main');
    expect(
      await within(main).findByRole('heading', { level: 1, name: TOPOLOGY_TITLE }),
    ).toBeInTheDocument();

    // The screen's own read ran and its node list shows the snapshot's nodes.
    const nodeList = await within(main).findByRole('table', { name: TOPOLOGY_NODE_LIST_CAPTION });
    expect(await within(nodeList).findByText(TOPOLOGY_HOST_NODE.label)).toBeInTheDocument();
    expect(within(nodeList).getByText(TOPOLOGY_EXTERNAL_NODE.label)).toBeInTheDocument();
    expect(callsForOrThrow(stub, '/api/v1/topology').length).toBeGreaterThan(0);
    expect(screen.getByTestId(LOCATION_TEST_ID)).toHaveTextContent('/topology');
  });
});

/* ============================================================================
 * Unknown addresses
 * ========================================================================== */

describe('AppRoutes: an address no route names', () => {
  it.each([
    // An address of no route's making, and one whose single segment is the name
    // of a property every object inherits: the title map must not resolve the
    // latter to a function's source, so the same screen and title serve both.
    '/no-such-screen',
    '/toString',
  ])('renders the not-found state inside the shell at %s rather than a blank screen', async (route) => {
    installSessionStub({ ...sessionHandlers(OPERATOR), ...SHELL_HANDLERS });

    mountRoutes(route);

    expect(await screen.findByText(NOT_FOUND_MESSAGE)).toBeInTheDocument();
    const backLink = screen.getByRole('link', { name: NOT_FOUND_LINK_LABEL });
    expect(backLink).toHaveAttribute('href', '/');

    // The shell is still mounted, so the operator keeps the navigation.
    const nav = screen.getByRole('navigation', { name: PRIMARY_NAV_LABEL });
    expect(within(nav).getByRole('link', { name: 'Fleet' })).toHaveAttribute('href', '/');

    const main = screen.getByRole('main');
    expect(within(main).getByText(NOT_FOUND_MESSAGE)).toBeInTheDocument();

    // The screen names itself with the level-1 heading every other screen opens
    // with, and that heading is the only one on the page: no level 2 or 3 is
    // rendered, so heading navigation lands on the page's own name.
    expect(
      within(main).getByRole('heading', { level: 1, name: NOT_FOUND_SCREEN_NAME }),
    ).toBeInTheDocument();
    expect(within(main).getAllByRole('heading')).toHaveLength(1);

    // The tab names the screen as well instead of keeping `index.html`'s bare
    // brand. The shell writes the title in an effect, so the case waits for it.
    await waitFor(() => {
      expect(document.title).toBe(NOT_FOUND_TITLE);
    });
    expect(screen.getByTestId(LOCATION_TEST_ID)).toHaveTextContent(route);
  });
});

/* ============================================================================
 * The error boundary
 * ========================================================================== */

let boundaryShouldThrow = true;

/** A child that fails its first render and renders once the boundary has reset. */
function BoundaryProbe(): ReactElement {
  if (boundaryShouldThrow) {
    throw new Error('probe render failure');
  }
  return <p>{BOUNDARY_RECOVERED_WITNESS}</p>;
}

describe('AppErrorBoundary: a render failure in the routed tree', () => {
  it('names the failure and remounts the tree when the retry action runs', () => {
    // React reports the caught error through console.error; the case is the
    // recovery, not the log line, so the noise is silenced for this assertion.
    vi.spyOn(console, 'error').mockImplementation(() => undefined);
    const reloadPage = vi.fn();
    boundaryShouldThrow = true;

    renderWithProviders(
      <AppErrorBoundary reloadPage={reloadPage}>
        <BoundaryProbe />
      </AppErrorBoundary>,
    );

    expect(screen.getByRole('alert')).toHaveTextContent(RENDER_FAILED_MESSAGE);
    expect(screen.queryByText(BOUNDARY_RECOVERED_WITNESS)).toBeNull();

    boundaryShouldThrow = false;
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }));

    expect(screen.getByText(BOUNDARY_RECOVERED_WITNESS)).toBeInTheDocument();
    expect(screen.queryByRole('alert')).toBeNull();
    // A plain render failure is remounted in place and never reloaded: the
    // access token lives only in module scope, so a reload would drop the
    // session it is about to reuse.
    expect(reloadPage).not.toHaveBeenCalled();
  });

  // The two Chromium wordings a dynamic import raises: the network failure the
  // raised finding observed while the backend was restarting, and the MIME
  // failure the SPA fallback produces when it answers a missing hashed chunk
  // with index.html. Both are cached by `React.lazy` on the lazy component.
  it.each([
    {
      browser: 'Chromium network failure',
      message:
        'Failed to fetch dynamically imported module: http://localhost/assets/MetricsTab-BKCVYqyR.js',
    },
    {
      browser: 'Chromium MIME failure',
      message:
        'Failed to load module script: Expected a JavaScript module script but the server responded with a MIME type of "text/html". Strict MIME type checking is enforced for module scripts per HTML spec.',
    },
  ])(
    'reloads the page on retry when $browser rejects a lazy route chunk, without remounting the tree',
    async ({ message }) => {
      // React reports the caught error through console.error; this case is the
      // recovery, not the log line, so the noise is silenced as above.
      vi.spyOn(console, 'error').mockImplementation(() => undefined);
      let factoryInvocations = 0;
      const reloadPage = vi.fn();

      // A fresh lazy component per case: `React.lazy` caches the rejection on
      // the component, so a shared one would replay the earlier case's error
      // and hide whether this case's import factory ever ran.
      const RejectedScreen = lazy((): Promise<{ default: ComponentType }> => {
        factoryInvocations += 1;
        return Promise.reject(new Error(message));
      });

      renderWithProviders(
        <AppErrorBoundary reloadPage={reloadPage}>
          <Suspense fallback={null}>
            <RejectedScreen />
          </Suspense>
        </AppErrorBoundary>,
      );

      const alert = await screen.findByRole('alert');
      expect(alert).toHaveTextContent(SCREEN_LOAD_FAILED_MESSAGE);
      expect(screen.queryByText(RENDER_FAILED_MESSAGE)).toBeNull();
      expect(screen.queryByText(BOUNDARY_RECOVERED_WITNESS)).toBeNull();

      fireEvent.click(screen.getByRole('button', { name: 'Retry' }));

      // The retry reloads the document, and the boundary does not pretend a
      // remount recovered a chunk whose import `React.lazy` already rejected:
      // the alert stays and the import factory is never invoked a second time.
      expect(reloadPage).toHaveBeenCalledTimes(1);
      expect(factoryInvocations).toBe(1);
      expect(screen.getByRole('alert')).toHaveTextContent(SCREEN_LOAD_FAILED_MESSAGE);
      expect(screen.queryByText(BOUNDARY_RECOVERED_WITNESS)).toBeNull();
    },
  );
});
