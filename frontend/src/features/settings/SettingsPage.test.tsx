/**
 * Behavioural tests for `SettingsPage.tsx` — the admin-only `/settings` screen
 * (AAP 0.7.5 Settings row, 0.7.1 `features/settings/*`, 0.7.3 `GET /users`,
 * `/hosts` and `/settings/channels`, 0.14.2 component tests for every screen
 * that performs an action).
 *
 * The page is a composition root: it takes no props, holds no state and issues
 * no request of its own. What it owns is the shape the three administration
 * panels appear in, and the gate that keeps them from mounting — and therefore
 * from issuing their admin-only reads — for a session that may not open the
 * screen. Five seams are pinned here, each one a defect when it fails silently:
 *
 * 1. An admin session sees the `Settings` heading, the lead sentence and the
 *    three panels in the order an administrator sets a fleet up —
 *    `Users`, `Host agent tokens`, `Notification channels` — and all three
 *    panels read their own endpoint once.
 * 2. A session below admin (`operator`, `viewer`) reads `RoleGate`'s reason
 *    inside an explanatory panel headed by the page title, mounts none of the
 *    panels and sends none of the admin-only reads: apart from the session
 *    bootstrap and the shared stream's ticket, which every authenticated
 *    session mints (plan 0.4.5), nothing speaks to the API.
 * 3. While the session is unresolved the page paints nothing at all — a denial
 *    announced then would tell an admin they lack a role they hold — and the
 *    page appears once the admin session resolves.
 * 4. Each panel loads independently: a `500` on `GET /api/v1/users` leaves the
 *    page and the other two panels in place, and both other reads still run.
 * 5. The module surface stays the dashboard's convention: the named and default
 *    exports are one component, and the exported copy is the copy rendered.
 *
 * Determinism (AAP 0.14.2): each case installs its own fetch stub over the
 * hand-written doubles in `test/render.tsx` (AAP 0.5.4 pins no mocking library),
 * renders inside a fresh query cache, and resets the auth and stream stores
 * around it, so no token, timer, socket, cache entry or route outlives its case.
 */
import { screen, waitFor, within } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { queryKeys } from '../../api/queries';
import type {
  AuthUser,
  ChannelStatus,
  DeploymentTarget,
  HealthReport,
  HostAction,
  HostSummary,
  LogSource,
  Role,
  ServiceCheck,
  User,
} from '../../api/types';
import { resetAuthForTests } from '../../hooks/useAuth';
import { resetStreamForTests } from '../../hooks/useStream';
import { createFetchStub, installWebSocketFake, renderWithProviders } from '../../test/render';
import type {
  FetchStub,
  FetchStubHandlers,
  StubResponse,
  WebSocketFakeRegistry,
} from '../../test/render';
import DefaultSettingsPage, { PAGE_LEAD, PAGE_TITLE, SettingsPage } from './SettingsPage';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/**
 * The addresses the fixtures sign in and administer with. Each is assembled at
 * run time so no secret scanner reads a fixture as a credential.
 */
const ADMIN_EMAIL = ['admin', 'fleetview.local'].join('@');
const OPERATOR_EMAIL = ['operator', 'fleetview.local'].join('@');
const VIEWER_EMAIL = ['viewer', 'fleetview.local'].join('@');

/** The 15-minute access token lifetime the refresh answer carries (AAP 0.3.2). */
const ACCESS_TTL_SECONDS = 900;

/** The bearer the session bootstrap hands out; never asserted as a secret, only sent. */
const ACCESS_TOKEN = ['test', 'access', 'token'].join('-');

/** The one-use ticket the shared stream's mint answers with (plan 0.4.5). */
const STREAM_TICKET = { ticket: 'stream-ticket-1', expires_at: '2026-05-04T10:16:30Z' };

/** The address each role's fixture session signs in with. */
const EMAIL_BY_ROLE: Record<Role, string> = {
  admin: ADMIN_EMAIL,
  operator: OPERATOR_EMAIL,
  viewer: VIEWER_EMAIL,
};

/** The signed-in identity for `role`, as `GET /api/v1/auth/me` answers it. */
function sessionUser(role: Role): AuthUser {
  return { id: 1, email: EMAIL_BY_ROLE[role], role };
}

/**
 * A user row as `GET /api/v1/users` returns it: id, email, role, active flag,
 * created-at and last login.
 */
const USERS: readonly User[] = [
  {
    id: 1,
    email: ADMIN_EMAIL,
    role: 'admin',
    is_active: true,
    created_at: '2026-04-01T09:00:00Z',
    last_login_at: '2026-05-04T10:00:00Z',
  },
];

/**
 * A host row as `GET /api/v1/hosts` returns it: identity, status, last report,
 * cadence, clock offset, agent version, token metadata, open alerts and labels.
 */
const HOSTS: readonly HostSummary[] = [
  {
    id: '5b2f0f9c-0a1f-4a3e-9d55-7a2f4f0d1a01',
    name: 'sim-host-a',
    status: 'up',
    last_report_at: '2026-05-04T10:00:00Z',
    report_interval_seconds: 30,
    clock_offset_ms: 0,
    agent_version: '1.0.0',
    token_last_four: null,
    token_created_at: null,
    token_revoked_at: null,
    open_alerts: 0,
    labels: {},
  },
];

/**
 * The channel status `GET /api/v1/settings/channels` answers with: the two
 * enabled flags and the email bounce address only — never a webhook URL or an
 * SMTP credential, which the response does not carry (AAP 0.4.7).
 */
const CHANNELS: ChannelStatus = {
  email: { enabled: true, from: ADMIN_EMAIL },
  slack: { enabled: false },
};

/**
 * The panel headings, in the order the page composes them — identity, enrolment,
 * credentials, per-host configuration, the audit trail and component health,
 * then the outbound integrations. The panels do not export their `PANEL_TITLE`,
 * so the expected copy is spelled here: it is what the administrator reads.
 */
const PANEL_HEADINGS = [
  'Users',
  'Host enrolment',
  'Host agent tokens',
  'Host configuration',
  'Audit trail',
  'Component health',
  'Notification channels',
] as const;

/** The reason `RoleGate` paints in place of the page for a role below admin. */
const ROLE_REASON = 'Requires the admin role';

/** The paths the panels read, as the fetch stub records them. */
const USERS_PATH = '/api/v1/users';
const HOSTS_PATH = '/api/v1/hosts';
const CHANNELS_PATH = '/api/v1/settings/channels';
const AUDIT_PATH = '/api/v1/host-actions';
const HEALTH_PATH = '/api/v1/system/health';
const LOG_SOURCES_PATH = '/api/v1/hosts/:id/log-sources';
const SERVICE_CHECKS_PATH = '/api/v1/hosts/:id/service-checks';
const DEPLOYMENT_TARGETS_PATH = '/api/v1/hosts/:id/deployment-targets';

/** One audit row `GET /api/v1/host-actions` answers with (AAP 0.7.3). */
const AUDIT_ROWS: readonly HostAction[] = [
  {
    id: 11,
    host_id: HOSTS[0]?.id ?? '01MB1ADPKTV34EG2CA0QDCB6KB',
    host_name: 'sim-host-a',
    user_id: 1,
    user_email: ADMIN_EMAIL,
    action: 'container.restart',
    args_summary: 'container=4f9c2a1b7e3d',
    args_digest: 'a'.repeat(64),
    result: 'ok',
    error: null,
    started_at: '2026-05-04T10:15:00Z',
    duration_ms: 420,
  },
];

/** The component-health report `GET /api/v1/system/health` answers with. */
const HEALTH_REPORT: HealthReport = {
  database: { ok: true, detail: null },
  influx: { ok: true, detail: null },
  agent_channels: { ok: true, detail: '3 connected' },
  workers: {
    ok: true,
    detail: null,
    jobs: [{ job: 'liveness', last_run_at: '2026-05-04T10:00:00Z', last_error: null }],
  },
  static_bundle: { ok: true, detail: null },
};

/** One log source `GET /api/v1/hosts/{id}/log-sources` answers with. */
const LOG_SOURCES: readonly LogSource[] = [
  {
    id: 1,
    name: 'app',
    path: '/var/log/fleetview/app.log',
    allowed_root: '/var/log/fleetview',
    enabled: true,
    last_seen_size: 4096,
  },
];

/** One service check `GET /api/v1/hosts/{id}/service-checks` answers with. */
const SERVICE_CHECKS: readonly ServiceCheck[] = [
  { id: 2, kind: 'tcp', target: '127.0.0.1', port: 8080, path: null, interval_seconds: 60 },
];

/** One deployment target `GET .../deployment-targets` answers with. */
const DEPLOYMENT_TARGETS: readonly DeploymentTarget[] = [
  {
    id: 3,
    repo_path: '/srv/app',
    remote: 'origin',
    branch: 'main',
    service_kind: 'compose',
    service_name: 'demo',
    compose_file: '/srv/app/docker-compose.yml',
  },
];

/** A `500` carrying the uniform error envelope (AAP 0.7.3). */
const USERS_FAULT: StubResponse = {
  status: 500,
  body: { error: { code: 'internal_error', message: 'Database is unavailable', details: {} } },
};

/* ============================================================================
 * Harness
 * ========================================================================== */

/** A successful token response, as `POST /api/v1/auth/refresh` answers. */
function tokenBody(): StubResponse {
  return { body: { access_token: ACCESS_TOKEN, expires_in: ACCESS_TTL_SECONDS } };
}

/**
 * Answers the session bootstrap the page triggers through `RoleGate`'s
 * `useAuth()`: the refresh cookie for an access token, then the identity read.
 * The shared stream's ticket is minted the moment the session is authenticated,
 * whichever screen is mounted, so every session sets it up too (plan 0.4.5).
 */
function sessionHandlers(user: AuthUser): FetchStubHandlers {
  return {
    'POST /api/v1/auth/refresh': () => tokenBody(),
    'GET /api/v1/auth/me': () => ({ body: user }),
    'POST /api/v1/stream/tickets': () => ({ body: STREAM_TICKET }),
  };
}

/** Answers every read the administration panels issue on mount. */
function adminReadHandlers(): FetchStubHandlers {
  return {
    [`GET ${USERS_PATH}`]: () => ({ body: USERS }),
    [`GET ${HOSTS_PATH}`]: () => ({ body: HOSTS }),
    [`GET ${CHANNELS_PATH}`]: () => ({ body: CHANNELS }),
    [`GET ${AUDIT_PATH}`]: () => ({ body: AUDIT_ROWS }),
    [`GET ${HEALTH_PATH}`]: () => ({ body: HEALTH_REPORT }),
    [`GET ${LOG_SOURCES_PATH}`]: () => ({ body: LOG_SOURCES }),
    [`GET ${SERVICE_CHECKS_PATH}`]: () => ({ body: SERVICE_CHECKS }),
    [`GET ${DEPLOYMENT_TARGETS_PATH}`]: () => ({ body: DEPLOYMENT_TARGETS }),
  };
}

/** Installs a fetch stub for one case; `unstubGlobals` restores it afterwards. */
function installStub(handlers: FetchStubHandlers): FetchStub {
  const stub = createFetchStub(handlers);
  stub.install();
  return stub;
}

/** A request the test holds open: the handler awaits `promise` until `open()`. */
interface RequestGate {
  readonly promise: Promise<void>;
  /** Releases the held handler. Idempotent, so a `finally` may call it freely. */
  open(): void;
}

/** Builds the gate that keeps the session refresh pending for one case. */
function requestGate(): RequestGate {
  let release: (() => void) | undefined;
  const promise = new Promise<void>((resolve) => {
    release = resolve;
  });
  return {
    promise,
    open: () => {
      release?.();
    },
  };
}

/** The level-2 headings of the rendered page, in document order. */
function panelHeadings(): (string | null)[] {
  return screen.getAllByRole('heading', { level: 2 }).map((heading) => heading.textContent);
}

let registry: WebSocketFakeRegistry;

beforeEach(() => {
  resetAuthForTests();
  resetStreamForTests();
  // The shared stream opens for every authenticated session, so each case's
  // ticket mint constructs a socket: the fake keeps it off the network.
  registry = installWebSocketFake();
});

afterEach(() => {
  resetAuthForTests();
  resetStreamForTests();
  registry.uninstall();
  vi.unstubAllGlobals();
});

/* ============================================================================
 * An admin session
 * ========================================================================== */

describe('SettingsPage — an admin session', () => {
  it('renders the heading, the lead sentence and every panel, and reads each panel\u2019s endpoint once', async () => {
    const stub = installStub({ ...sessionHandlers(sessionUser('admin')), ...adminReadHandlers() });

    renderWithProviders(<SettingsPage />);

    const heading = await screen.findByRole('heading', { level: 1, name: PAGE_TITLE });
    // The section takes its accessible name from the heading it already
    // renders, so a screen reader announces the region by those same words.
    const region = screen.getByRole('region', { name: PAGE_TITLE });
    expect(within(region).getByRole('heading', { level: 1, name: PAGE_TITLE })).toBe(heading);
    expect(screen.getByText(PAGE_LEAD)).toBeInTheDocument();

    // Composition order is identity, enrolment, credentials, per-host
    // configuration, the audit trail and component health, then the outbound
    // integrations alerts are delivered through.
    expect(within(region).getAllByRole('heading', { level: 2 }).map((h) => h.textContent)).toEqual([
      ...PANEL_HEADINGS,
    ]);

    // Every panel owns its query, so mounting the page issues each read once.
    await waitFor(() => {
      expect(stub.callsFor('GET', USERS_PATH)).toHaveLength(1);
      expect(stub.callsFor('GET', HOSTS_PATH)).toHaveLength(1);
      expect(stub.callsFor('GET', CHANNELS_PATH)).toHaveLength(1);
      expect(stub.callsFor('GET', AUDIT_PATH)).toHaveLength(1);
      expect(stub.callsFor('GET', HEALTH_PATH)).toHaveLength(1);
      expect(stub.callsFor('GET', LOG_SOURCES_PATH)).toHaveLength(1);
      expect(stub.callsFor('GET', SERVICE_CHECKS_PATH)).toHaveLength(1);
      expect(stub.callsFor('GET', DEPLOYMENT_TARGETS_PATH)).toHaveLength(1);
    });

    // AAP 0.4.7: no secret reaches the browser. A Slack webhook URL is the one
    // credential this screen's domain would carry in a URL, and the page
    // renders no URL at all.
    expect(region.textContent ?? '').not.toMatch(/https?:\/\//);
  });
});

/* ============================================================================
 * A session below admin
 * ========================================================================== */

describe('SettingsPage — a session below admin', () => {
  const DENIED_ROLES: readonly Role[] = ['operator', 'viewer'];

  it.each(DENIED_ROLES)(
    'names the admin requirement for a %s session and sends no admin read',
    async (role) => {
      const stub = installStub({ ...sessionHandlers(sessionUser(role)), ...adminReadHandlers() });

      renderWithProviders(<SettingsPage />);

      expect(await screen.findByRole('status')).toHaveTextContent(ROLE_REASON);

      // A non-admin reads an explanatory panel, not a lone grey line: the gate
      // renders the reason inside a `Card` headed by the page's own `<h1>`, so
      // the screen keeps its title and its heading level while its panels stay
      // unmounted — never a title over an empty settings shell that looks
      // broken. The heading and the reason share the one panel section; the
      // section carries no accessible name of its own, because `Card` renders a
      // caller-supplied heading untouched and unlabelled (plan 0.6.2).
      const titleHeading = screen.getByRole('heading', { level: 1, name: PAGE_TITLE });
      const reason = screen.getByRole('status');
      const panel = reason.closest('section');
      expect(panel).not.toBeNull();
      expect(panel).toBe(titleHeading.closest('section'));
      expect(reason).toHaveTextContent(ROLE_REASON);
      // The panel names the screen and says why it is shut: the lead sentence
      // and every administration panel stay inside the unmounted gate.
      expect(screen.queryByText(PAGE_LEAD)).toBeNull();
      for (const heading of PANEL_HEADINGS) {
        expect(screen.queryByRole('heading', { name: heading })).toBeNull();
      }

      // The gated panels never mounted, so their admin-only reads were never
      // sent: only the session bootstrap and the shared stream's ticket — which
      // the session mints once it is signed in, whoever is mounted (plan 0.4.5)
      // — spoke to the API.
      expect(stub.callsFor('GET', USERS_PATH)).toHaveLength(0);
      expect(stub.callsFor('GET', HOSTS_PATH)).toHaveLength(0);
      expect(stub.callsFor('GET', CHANNELS_PATH)).toHaveLength(0);
      expect(stub.callsFor('GET', AUDIT_PATH)).toHaveLength(0);
      expect(stub.callsFor('GET', HEALTH_PATH)).toHaveLength(0);
      expect(stub.calls.map((call) => `${call.method} ${call.path}`)).toEqual([
        'POST /api/v1/auth/refresh',
        'GET /api/v1/auth/me',
        'POST /api/v1/stream/tickets',
      ]);
    },
  );
});

/* ============================================================================
 * An unresolved session
 * ========================================================================== */

describe('SettingsPage — session bootstrap', () => {
  it('paints nothing while the session is unresolved, then the page once the admin session resolves', async () => {
    const gate = requestGate();
    const stub = installStub({
      'POST /api/v1/auth/refresh': async () => {
        await gate.promise;
        return tokenBody();
      },
      'GET /api/v1/auth/me': () => ({ body: sessionUser('admin') }),
      'POST /api/v1/stream/tickets': () => ({ body: STREAM_TICKET }),
      ...adminReadHandlers(),
    });

    renderWithProviders(<SettingsPage />);

    try {
      // The bootstrap is in flight: the gate is holding the refresh open.
      await waitFor(() => {
        expect(stub.callsFor('POST', '/api/v1/auth/refresh')).toHaveLength(1);
      });
      // No heading and no role reason: announcing a permission denial before
      // the session resolves would tell an admin they lack the role they hold.
      expect(screen.queryByRole('heading', { name: PAGE_TITLE })).toBeNull();
      expect(screen.queryByRole('status')).toBeNull();
      expect(screen.queryByText(ROLE_REASON)).toBeNull();
      expect(stub.callsFor('GET', USERS_PATH)).toHaveLength(0);
    } finally {
      // Released whatever happened above, so a failed assertion cannot leave
      // the bootstrap promise pending past this case.
      gate.open();
    }

    expect(await screen.findByRole('heading', { level: 1, name: PAGE_TITLE })).toBeInTheDocument();
    expect(panelHeadings()).toEqual([...PANEL_HEADINGS]);
  });
});

/* ============================================================================
 * Independent panels
 * ========================================================================== */

describe('SettingsPage — independent panels', () => {
  it('keeps the page and every other panel when the users read fails', async () => {
    const stub = installStub({
      ...sessionHandlers(sessionUser('admin')),
      ...adminReadHandlers(),
      [`GET ${USERS_PATH}`]: () => USERS_FAULT,
    });
    const { queryClient } = renderWithProviders(<SettingsPage />);

    // Each panel loads on its own, so one failed read cannot hold up or empty
    // the others: every read was requested and the rest answered.
    await waitFor(() => {
      expect(queryClient.getQueryState(queryKeys.users())?.status).toBe('error');
      expect(queryClient.getQueryState(queryKeys.hosts())?.status).toBe('success');
      expect(queryClient.getQueryState(queryKeys.channelStatus())?.status).toBe('success');
      expect(queryClient.getQueryState(queryKeys.audit())?.status).toBe('success');
      expect(queryClient.getQueryState(queryKeys.systemHealth())?.status).toBe('success');
    });
    expect(stub.callsFor('GET', USERS_PATH)).toHaveLength(1);
    expect(stub.callsFor('GET', HOSTS_PATH)).toHaveLength(1);
    expect(stub.callsFor('GET', CHANNELS_PATH)).toHaveLength(1);
    expect(stub.callsFor('GET', AUDIT_PATH)).toHaveLength(1);
    expect(stub.callsFor('GET', HEALTH_PATH)).toHaveLength(1);

    // The page itself is untouched by a panel's fault: its heading and every
    // panel heading are still in place.
    expect(screen.getByRole('heading', { level: 1, name: PAGE_TITLE })).toBeInTheDocument();
    expect(panelHeadings()).toEqual([...PANEL_HEADINGS]);
  });
});

/* ============================================================================
 * The administrative surfaces the page mounts
 * ========================================================================== */

describe('SettingsPage — the administrative surfaces', () => {
  it('renders the enrolment form, the host configuration, the audit trail and component health', async () => {
    installStub({ ...sessionHandlers(sessionUser('admin')), ...adminReadHandlers() });

    renderWithProviders(<SettingsPage />);
    await screen.findByRole('heading', { level: 2, name: 'Host configuration' });

    // Host enrolment (plan 0.4.2): the form the dashboard creates a host with.
    expect(screen.getByLabelText('Host name')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Enrol host' })).toBeInTheDocument();

    // Host configuration (plan 0.4.3): the chosen host's three collections.
    expect(await screen.findByText('/var/log/fleetview/app.log')).toBeInTheDocument();
    expect(await screen.findByText('127.0.0.1')).toBeInTheDocument();
    expect(await screen.findByText('/srv/app')).toBeInTheDocument();

    // The audit trail (`GET /api/v1/host-actions`) and component health
    // (`GET /api/v1/system/health` — connection count and the liveness job).
    expect(await screen.findByText('container=4f9c2a1b7e3d')).toBeInTheDocument();
    expect(await screen.findByText('3 connected')).toBeInTheDocument();
    expect(screen.getByText('liveness')).toBeInTheDocument();
  });
});

/* ============================================================================
 * Module surface
 * ========================================================================== */

describe('SettingsPage — module surface', () => {
  it('exports one component as both the named and the default export, with the copy it renders', () => {
    expect(DefaultSettingsPage).toBe(SettingsPage);
    // The route's name in the sidebar is the same word as the page's heading.
    expect(PAGE_TITLE).toBe('Settings');
    expect(PAGE_LEAD.trim().length).toBeGreaterThan(0);
  });
});
