/**
 * Behavioural tests for `AlertsPage.tsx` — the `/alerts` screen (AAP 0.7.5
 * "Alerts" row, 0.7.3's alert endpoints, 0.14.2's component-test requirement
 * for every screen that performs an action).
 *
 * The screen is the composing surface of the alerts feature: it owns the three
 * reads, the view switch, the rule table and the two dialog mount points, and
 * delegates the queue, the row controls and the two forms to `AlertTable`,
 * `AlertActions`, `RuleEditor` and `OverrideEditor`. Every case here therefore
 * asserts what the operator sees or what leaves the browser through the real
 * child components — no child is replaced and no module is mocked (AAP 0.5.4
 * pins no mocking library).
 *
 * What the cases pin, each a clause of the plan:
 *
 * - **The screen opens on the open queue to work** (0.4.6, 0.7.5): the first
 *   read is `GET /api/v1/alerts` with no `state` parameter, narrowed
 *   client-side to the open states (pending, firing, acknowledged), while
 *   History asks the API for `state=resolved`; switching views rewrites `state`
 *   and keeps the host and window the operator already chose.
 * - **A chosen window is a relative look-back** (finding RF-24, 0.4.5, N5): a
 *   preset leaves the browser as `from=-<range>` with no `to` bound, so the
 *   server anchors the upper bound at each request and the 30 s poll and every
 *   `alerts` push refetch read the freshest window while the control keeps
 *   reading the preset.
 * - **Each instance reads as itself** (0.7.5 "active instances with age, silence
 *   state"): host, rule and target, the observed value and breach count, the age
 *   as a real `<time>`, and a silenced instance still in the queue with its
 *   expiry — silence suppresses delivery, never visibility (0.4.6).
 * - **The rule table answers "what is effective for each host"** (0.7.5): the
 *   Condition, Effective per host, Channels, Repeat and badge columns are read
 *   as the operator reads them, an override whose fields are all null says
 *   `inherits`, and an override for a host id the fleet list cannot name is
 *   shown verbatim rather than dropped.
 * - **Every action of the 0.7.5 row leaves the browser once**: create rule,
 *   edit rule, override per host, acknowledge and resolve, each followed by the
 *   dialog closing and the page's single Toast naming the outcome (0.7.5,
 *   0.14.1).
 * - **The tables own their scroll regions** (0.6.5): each table's direct parent
 *   is the `Table` primitive's focusable region, and no screen adds a second
 *   scroller around it.
 * - **Nothing is silently empty or silently failed** (0.14.1): an empty rule
 *   list and an empty queue say so, and a failed read shows the server's own
 *   message with a retry that re-runs the query. The empty queue's sentence
 *   names the view it is empty in — "No active alerts" or "No resolved
 *   alerts" — and adds the filter clause only when the operator's own filters
 *   are applied, never for History's default `state=resolved` (finding F42).
 * - **The incident link's `?alert=<id>` lands on its instance** (0.7.3
 *   `GET /incidents` returns `alert_id`, 0.7.5 "work the queue"): the id in the
 *   URL selects that instance — Active when it is open, History when it is
 *   resolved — shows that row alone with its note and a "Show all alerts"
 *   control, states an id the list does not hold, selects nothing for a value
 *   that is not a positive integer id, and is dropped by any view or filter
 *   change so the whole view returns.
 * - **Roles come from `RoleGate` and nowhere else** (0.7.3, 0.7.5): a viewer
 *   reads both tables and is told which role each control would need.
 * - **The rules table becomes two columns in a narrow card** (finding F66): a
 *   measured width below the wide threshold stacks each rule's description into
 *   one cell beside its actions, still offering Edit and Override to an admin
 *   and the role reason to a viewer.
 * - **Push invalidates, the screen reads no payload** (0.4.5): the screen holds
 *   the `alerts` topic for its lifetime and releases exactly that reference on
 *   unmount.
 *
 * Determinism (0.14.2): every case builds its own fetch stub, its own socket
 * registry and its own query cache through `test/render.tsx`; the two
 * module-scoped stores (`useAuth`, `useStream`) are reset before and after each
 * case; the fixture ids are fixed ULIDs; no case reads the wall clock (the
 * window cases assert the relative look-back the picker sends and that no upper
 * bound is sent rather than any instant, and the age is matched by its shape
 * rather than its value) and no case depends on another's order.
 */
import { act, fireEvent, screen, waitFor, within } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import type {
  AlertInstance,
  AlertRule,
  AlertRuleCreateRequest,
  AlertRuleUpdateRequest,
  AlertRuleWithOverrides,
  AlertWithContext,
  AuthUser,
  HostSummary,
  StreamClientMessage,
  StreamEnvelope,
  StreamTicket,
} from '../../api/types';
import { resetAuthForTests } from '../../hooks/useAuth';
import { resetStreamForTests } from '../../hooks/useStream';
import {
  createFetchStub,
  installWebSocketFake,
  renderWithProviders,
  seedSessionHint,
} from '../../test/render';
import type {
  FetchCall,
  FetchStub,
  FetchStubHandlers,
  StubResponse,
  WebSocketFakeRegistry,
} from '../../test/render';
import { alertTargetLabel } from './AlertTable';
import { AlertsPage } from './AlertsPage';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** The host ids, as `hosts.id` is: ULIDs, fixed so no case reads the clock. */
const HOST_A_ID = '01JQ8Z6T9K4M2X5V7B1C3D5E7F';
const HOST_B_ID = '01JQ8Z6T9K4M2X5V7B1C3D5E7G';

/**
 * A host id the fleet list does not hold: an override left behind by a host
 * that has since left the fleet, which the Effective column must still show.
 */
const UNKNOWN_HOST_ID = '01JQ8Z6T9K4M2X5V7B1C3D5E7H';

const HOST_A_NAME = 'web-1';
const HOST_B_NAME = 'web-2';

/** A fleet row, as `GET /api/v1/hosts` returns it. */
function host(id: string, name: string): HostSummary {
  return {
    id,
    name,
    status: 'up',
    last_report_at: '2026-05-04T10:15:30Z',
    report_interval_seconds: 30,
    clock_offset_ms: null,
    agent_version: '1.0.0',
    token_last_four: null,
    token_created_at: null,
    token_revoked_at: null,
    open_alerts: 1,
    labels: {},
  };
}

const HOST_A = host(HOST_A_ID, HOST_A_NAME);
const HOST_B = host(HOST_B_ID, HOST_B_NAME);

/** The fleet list the page's single `useHosts()` reads. */
const FLEET: readonly HostSummary[] = [HOST_A, HOST_B];

/** A percentage rule with overrides for two fleet hosts (plan 0.7.2). */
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
  channel_config: { recipients: ['ops@fleetview.local'] },
  repeat_interval_seconds: 3600,
  enabled: true,
};

/** An `absent` rule watching a systemd unit, disabled and notifying nobody. */
const PROCESS_RULE: AlertRule = {
  id: 8,
  name: 'nginx running',
  metric: 'process.present',
  comparison: 'absent',
  threshold: null,
  unit: '',
  target: 'nginx.service',
  consecutive_breaches: 1,
  severity: 'warning',
  channels: [],
  channel_config: null,
  repeat_interval_seconds: 60,
  enabled: false,
};

/** A rule with two recipients and no overrides: the override dialog's add case. */
const MEMORY_RULE: AlertRule = {
  id: 9,
  name: 'Memory high',
  metric: 'mem.used_percent',
  comparison: 'gt',
  threshold: 85,
  unit: '%',
  target: '',
  consecutive_breaches: 3,
  severity: 'critical',
  channels: ['email', 'slack'],
  channel_config: { recipients: ['ops@fleetview.local', 'oncall@fleetview.local'] },
  repeat_interval_seconds: 5400,
  enabled: true,
};

/**
 * A `lt` rule: a reading that has fallen suspiciously low is a fault of its
 * own, and it notifies Slack only (plan 0.4.6, 0.7.2).
 */
const LOW_MEMORY_RULE: AlertRule = {
  id: 10,
  name: 'Memory suspiciously low',
  metric: 'mem.used_percent',
  comparison: 'lt',
  threshold: 5,
  unit: '%',
  target: '',
  consecutive_breaches: 2,
  severity: 'warning',
  channels: ['slack'],
  channel_config: null,
  repeat_interval_seconds: 90,
  enabled: true,
};

/** A disk rule repeating once a day, the longest interval the API accepts (plan 0.7.2). */
const DISK_RULE: AlertRule = {
  id: 11,
  name: 'Disk filling up',
  metric: 'disk.used_percent',
  comparison: 'gt',
  threshold: 80,
  unit: '%',
  target: '',
  consecutive_breaches: 2,
  severity: 'critical',
  channels: ['email'],
  channel_config: { recipients: ['ops@fleetview.local'] },
  repeat_interval_seconds: 86_400,
  enabled: true,
};

/**
 * The five rule rows `GET /api/v1/alert-rules` answers with: a threshold rule
 * with one override per fleet host (one of them all-null, so it inherits), a
 * disabled `absent` rule carrying an override for a host the fleet no longer
 * lists and one that overrides the breach count and the enabled flag, a rule
 * with no override at all, a `lt` rule and a daily-repeat rule.
 */
const RULE_ROWS: readonly AlertRuleWithOverrides[] = [
  {
    rule: CPU_RULE,
    overrides: [
      {
        rule_id: CPU_RULE.id,
        host_id: HOST_A_ID,
        threshold: 95,
        consecutive_breaches: null,
        target: null,
        enabled: null,
      },
      {
        rule_id: CPU_RULE.id,
        host_id: HOST_B_ID,
        threshold: null,
        consecutive_breaches: null,
        target: null,
        enabled: null,
      },
    ],
  },
  {
    rule: PROCESS_RULE,
    overrides: [
      {
        rule_id: PROCESS_RULE.id,
        host_id: UNKNOWN_HOST_ID,
        threshold: null,
        consecutive_breaches: 3,
        target: 'worker',
        enabled: false,
      },
      {
        rule_id: PROCESS_RULE.id,
        host_id: HOST_B_ID,
        threshold: null,
        consecutive_breaches: 1,
        target: null,
        enabled: true,
      },
    ],
  },
  { rule: MEMORY_RULE, overrides: [] },
  { rule: LOW_MEMORY_RULE, overrides: [] },
  { rule: DISK_RULE, overrides: [] },
];

/** The firing instance of the CPU rule on `web-1` (plan 0.4.6). */
const FIRING_INSTANCE: AlertInstance = {
  id: 42,
  host_id: HOST_A_ID,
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
};

/** The firing instance the queue answers with, in either instance view. */
const FIRING_ROW: AlertWithContext = { instance: FIRING_INSTANCE, rule: CPU_RULE, host: HOST_A };

/** The queue `GET /api/v1/alerts` answers with unless a case says otherwise. */
const ALERT_ROWS: readonly AlertWithContext[] = [FIRING_ROW];

/**
 * A silenced instance of the process rule on `web-2`: silence is an overlay on
 * the state machine, so the row stays in the queue with its state and its
 * breach count (plan 0.4.6). The expiry is far enough out that no run can find
 * it elapsed.
 */
const SILENCED_ROW: AlertWithContext = {
  instance: {
    id: 43,
    host_id: HOST_B_ID,
    rule_id: PROCESS_RULE.id,
    target: 'worker',
    state: 'firing',
    severity: 'warning',
    started_at: '2026-05-04T09:00:00Z',
    acknowledged_at: null,
    acknowledged_by: null,
    resolved_at: null,
    silenced_until: '2099-01-01T00:00:00Z',
    silence_reason: 'planned maintenance',
    value: 1,
    breach_count: 3,
  },
  rule: PROCESS_RULE,
  host: HOST_B,
};

/** The single-use ticket the stubbed `POST /api/v1/stream/tickets` hands back. */
const TICKET: StreamTicket = { ticket: 't-1', expires_at: '2026-05-04T10:16:30Z' };

const OPERATOR: AuthUser = { id: 1, email: 'operator@fleetview.local', role: 'operator' };
const ADMIN: AuthUser = { id: 2, email: 'admin@fleetview.local', role: 'admin' };
const VIEWER: AuthUser = { id: 3, email: 'viewer@fleetview.local', role: 'viewer' };

/**
 * One instance of each of the other three states, so a case can read what the
 * Active queue keeps (`pending`, `acknowledged`) and what it leaves to History
 * (`resolved`). Each carries a rule of its own, so a row names itself by the
 * rule's name.
 */
const PENDING_ROW: AlertWithContext = {
  instance: {
    id: 44,
    host_id: HOST_A_ID,
    rule_id: MEMORY_RULE.id,
    target: '',
    state: 'pending',
    severity: 'critical',
    started_at: '2026-05-04T10:10:00Z',
    acknowledged_at: null,
    acknowledged_by: null,
    resolved_at: null,
    silenced_until: null,
    silence_reason: null,
    value: 96.2,
    breach_count: 1,
  },
  rule: MEMORY_RULE,
  host: HOST_A,
};

const ACKNOWLEDGED_ROW: AlertWithContext = {
  instance: {
    id: 45,
    host_id: HOST_B_ID,
    rule_id: DISK_RULE.id,
    target: '/mnt/data',
    state: 'acknowledged',
    severity: 'critical',
    started_at: '2026-05-04T10:05:00Z',
    acknowledged_at: '2026-05-04T10:07:00Z',
    acknowledged_by: OPERATOR.id,
    resolved_at: null,
    silenced_until: null,
    silence_reason: null,
    value: 88.1,
    breach_count: 3,
  },
  rule: DISK_RULE,
  host: HOST_B,
};

const RESOLVED_ROW: AlertWithContext = {
  instance: {
    id: 46,
    host_id: HOST_B_ID,
    rule_id: LOW_MEMORY_RULE.id,
    target: '',
    state: 'resolved',
    severity: 'warning',
    started_at: '2026-05-04T08:00:00Z',
    acknowledged_at: null,
    acknowledged_by: null,
    resolved_at: '2026-05-04T08:40:00Z',
    silenced_until: null,
    silence_reason: null,
    value: null,
    breach_count: null,
  },
  rule: LOW_MEMORY_RULE,
  host: HOST_B,
};

/** What `GET /api/v1/alerts` answers with when no `state` parameter is sent. */
const ALL_STATE_ROWS: readonly AlertWithContext[] = [
  PENDING_ROW,
  FIRING_ROW,
  ACKNOWLEDGED_ROW,
  RESOLVED_ROW,
];

/** The sentences and labels the screen renders, spelled as the operator reads them. */
const PAGE_INTRO = 'Thresholds evaluated against every agent report, and the instances they open.';
const RULES_CARD_TITLE = 'Alert rules';
const ACTIVE_CARD_TITLE = 'Active alerts';
const HISTORY_CARD_TITLE = 'Resolved alerts';
const EMPTY_RULES_MESSAGE = 'No alert rules yet.';
const EMPTY_ACTIVE_QUEUE_MESSAGE = 'No active alerts.';
const EMPTY_ACTIVE_FILTERED_MESSAGE = 'No active alerts match these filters.';
const EMPTY_HISTORY_QUEUE_MESSAGE = 'No resolved alerts.';
const EMPTY_HISTORY_FILTERED_MESSAGE = 'No resolved alerts match these filters.';
// A History queue narrowed to a state other than its `resolved` default holds
// none of those resolved alerts, so the sentence names the state asked for.
const EMPTY_HISTORY_FIRING_MESSAGE = 'No firing alerts match these filters.';
// History widened to every state holds the whole alert set, so its sentence
// names neither the active queue nor the resolved record.
const EMPTY_ANY_STATE_MESSAGE = 'No alerts.';
const EMPTY_ANY_STATE_FILTERED_MESSAGE = 'No alerts match these filters.';
const SHOW_ALL_ALERTS = 'Show all alerts';
const ADMIN_REASON = 'Requires the admin role';
const OPERATOR_REASON = 'Requires the operator role';

/** The two tables' accessible names: each is its own `<caption>`. */
const RULES_TABLE_CAPTION = 'Alert rules';
const ALERTS_TABLE_CAPTION = 'Alert instances';

/** The one sentence the uniform envelope carries for a failed read (plan 0.7.3). */
const SERVER_MESSAGE = 'Database is unavailable';

/** A `500` carrying the uniform error envelope (plan 0.7.3). */
const RULES_UNAVAILABLE: StubResponse = {
  status: 500,
  body: { error: { code: 'internal_error', message: SERVER_MESSAGE, details: {} } },
};

/* ============================================================================
 * Harness
 * ========================================================================== */

let registry: WebSocketFakeRegistry;

beforeEach(() => {
  // Both stores are module-scoped singletons — the session keeps the access
  // token and the stream keeps the held topics — so neither may carry over.
  resetAuthForTests();
  seedSessionHint();
  resetStreamForTests();
  registry = installWebSocketFake();
});

afterEach(() => {
  resetStreamForTests();
  resetAuthForTests();
  registry.uninstall();
  // A case that pins the system clock hands the real one back here, so no case
  // can inherit a pinned instant from another (plan 0.14.2).
  vi.useRealTimers();
});

/** Answers the session bootstrap `RoleGate` triggers: refresh cookie then `/auth/me`. */
function sessionHandlers(user: AuthUser): FetchStubHandlers {
  return {
    'POST /api/v1/auth/refresh': () => ({
      body: { access_token: 'test-access-token', expires_in: 900 },
    }),
    'GET /api/v1/auth/me': () => ({ body: user }),
  };
}

/**
 * The reads and the ticket mint every mount makes: the rule table, the queue,
 * the fleet list and the dashboard stream's single-use ticket.
 */
const SCREEN_HANDLERS: FetchStubHandlers = {
  'POST /api/v1/stream/tickets': () => ({ body: TICKET }),
  'GET /api/v1/alert-rules': () => ({ body: RULE_ROWS }),
  'GET /api/v1/alerts': () => ({ body: ALERT_ROWS }),
  'GET /api/v1/hosts': () => ({ body: FLEET }),
};

/** Installs the fetch double for one case: the session, the screen's reads, then the case's own routes. */
function installStub(extra: FetchStubHandlers, user: AuthUser): FetchStub {
  const stub = createFetchStub({ ...sessionHandlers(user), ...SCREEN_HANDLERS, ...extra });
  stub.install();
  return stub;
}

/** Installs the screen's stub and renders the page inside its own query cache and router. */
function mountPage(extra: FetchStubHandlers = {}, user: AuthUser = OPERATOR): FetchStub {
  const stub = installStub(extra, user);
  renderWithProviders(<AlertsPage />);
  return stub;
}

/**
 * The same mount at a route: for the cases that exercise the `alert` query
 * parameter the incident timeline's "View alert #N" link carries, so the page
 * opens on the URL the link builds.
 */
function mountPageAt(
  route: string,
  extra: FetchStubHandlers = {},
  user: AuthUser = OPERATOR,
): FetchStub {
  const stub = installStub(extra, user);
  renderWithProviders(<AlertsPage />, { route });
  return stub;
}

/**
 * Answers `GET /api/v1/alerts` the way the control plane does: every instance
 * when no `state` is sent, otherwise the exact state asked for.
 */
function answerByState(state: string | null): AlertWithContext[] {
  if (state === null) {
    return [...ALL_STATE_ROWS];
  }
  return ALL_STATE_ROWS.filter((row) => row.instance.state === state);
}

/**
 * The alerts stub a linked-alert case installs: `GET /api/v1/alerts` answers
 * by the `state` parameter the screen sends, so a view switch re-reads the
 * slice it asked for rather than the fixture it started on.
 */
const ALERTS_BY_STATE: FetchStubHandlers = {
  'GET /api/v1/alerts': (call) => ({
    body: answerByState(new URL(call.url).searchParams.get('state')),
  }),
};

/** Types `value` into the control its label names. */
function setField(label: string, value: string): void {
  fireEvent.change(screen.getByLabelText(label), { target: { value } });
}

/** The most recent `GET /api/v1/alerts` call, or a failure naming the read it never made. */
function lastAlertsCall(stub: FetchStub): FetchCall {
  const calls = stub.callsFor('GET', '/api/v1/alerts');
  const last = calls[calls.length - 1];
  if (last === undefined) {
    throw new Error('No GET /api/v1/alerts call was made');
  }
  return last;
}

/** The query parameters of the most recent `GET /api/v1/alerts` call. */
function lastAlertsParams(stub: FetchStub): URLSearchParams {
  return new URL(lastAlertsCall(stub).url).searchParams;
}

/** Switches the screen to the named view through the tab list. */
function openView(label: string): void {
  fireEvent.click(screen.getByRole('tab', { name: label }));
}

/** Waits for the rule table to render its first fixture row and returns it. */
async function findRuleTable(): Promise<HTMLElement> {
  const table = await screen.findByRole('table', { name: RULES_TABLE_CAPTION });
  await within(table).findByText(CPU_RULE.name);
  return table;
}

/** Waits for the queue to render its firing row and returns the table it sits in. */
async function findAlertTable(): Promise<HTMLElement> {
  const table = await screen.findByRole('table', { name: ALERTS_TABLE_CAPTION });
  await within(table).findByText(CPU_RULE.name);
  return table;
}

/**
 * Waits for the Toast carrying `message` and confirms it landed in the screen's
 * polite live region. Queried by its text rather than by role: a refetch that
 * keeps the rows on screen appends a second `role="status"` loading row, so the
 * outcome is named by its sentence.
 */
async function findToast(message: string): Promise<void> {
  const text = await screen.findByText(message);
  expect(text.closest('[role="status"]')).not.toBeNull();
}

/**
 * A `ResizeObserver` the case fires itself: it records when it is observing and
 * releases on disconnect, so a delivered width reaches exactly the tables that
 * are still mounted and no timer races the assertion.
 */
class ControlledResizeObserver implements ResizeObserver {
  private static readonly observing = new Set<ControlledResizeObserver>();
  private readonly callback: ResizeObserverCallback;

  constructor(callback: ResizeObserverCallback) {
    this.callback = callback;
  }

  observe(): void {
    ControlledResizeObserver.observing.add(this);
  }

  unobserve(): void {
    ControlledResizeObserver.observing.delete(this);
  }

  disconnect(): void {
    ControlledResizeObserver.observing.delete(this);
  }

  /** Delivers one container width to every observer still observing. */
  static deliver(width: number): void {
    const entry = { contentRect: { width } } as unknown as ResizeObserverEntry;
    for (const observer of ControlledResizeObserver.observing) {
      act(() => {
        observer.callback([entry], observer);
      });
    }
  }

  /** Drops any observer a previous case left behind. */
  static reset(): void {
    ControlledResizeObserver.observing.clear();
  }
}

/** Installs the controlled resize observer for one case (restored after it). */
function stubResizeObserver(): void {
  ControlledResizeObserver.reset();
  vi.stubGlobal('ResizeObserver', ControlledResizeObserver);
}

/* ============================================================================
 * Default mount
 * ========================================================================== */

describe('AlertsPage: the default mount', () => {
  it('opens on the Active queue, reads it with no state filter and shows an operator the row actions', async () => {
    const stub = mountPage(undefined, OPERATOR);

    expect(screen.getByRole('heading', { level: 1, name: 'Alerts' })).toBeInTheDocument();
    expect(screen.getByText(PAGE_INTRO)).toBeInTheDocument();

    const tablist = screen.getByRole('tablist', { name: 'Alert views' });
    const activeTab = within(tablist).getByRole('tab', { name: 'Active' });
    expect(activeTab).toHaveAttribute('aria-selected', 'true');
    // `aria-selected` is the tab list's single state: no tab carries `aria-current`.
    expect(activeTab.hasAttribute('aria-current')).toBe(false);
    expect(within(tablist).getByRole('tab', { name: 'Rules' })).toHaveAttribute(
      'aria-selected',
      'false',
    );
    expect(within(tablist).getByRole('tab', { name: 'History' })).toHaveAttribute(
      'aria-selected',
      'false',
    );

    // The tab list and the view body are one tab/panel pair (finding CR2-F03):
    // every view tab points `aria-controls` at the panel's id, the panel names
    // the selected tab, and the Active card renders inside the panel.
    const panel = screen.getByRole('tabpanel');
    expect(panel.id).not.toBe('');
    for (const name of ['Rules', 'Active', 'History']) {
      expect(within(tablist).getByRole('tab', { name })).toHaveAttribute(
        'aria-controls',
        panel.id,
      );
      expect(within(tablist).getByRole('tab', { name }).hasAttribute('aria-current')).toBe(false);
    }
    expect(panel).toHaveAttribute('aria-labelledby', activeTab.id);
    expect(
      within(panel).getByRole('heading', { level: 2, name: ACTIVE_CARD_TITLE }),
    ).toBeInTheDocument();

    // The queue is the first read, and it carries no `state` parameter: the API
    // matches `state` exactly and has no "open" value (plan 0.7.3), so the
    // Active view asks for every state and keeps the open ones itself.
    await waitFor(() => {
      expect(stub.callsFor('GET', '/api/v1/alerts')).toHaveLength(1);
    });
    expect(lastAlertsParams(stub).get('state')).toBeNull();
    expect(new URL(lastAlertsCall(stub).url).search).toBe('');

    const table = await findAlertTable();
    expect(within(table).getByRole('link', { name: HOST_A_NAME })).toBeInTheDocument();
    // An operator works the queue from the row: all three controls are present.
    expect(await within(table).findByRole('button', { name: 'Acknowledge' })).toBeEnabled();
    expect(within(table).getByRole('button', { name: 'Resolve' })).toBeInTheDocument();
    expect(within(table).getByRole('button', { name: 'Silence' })).toBeInTheDocument();
  });
});

/* ============================================================================
 * The queue
 * ========================================================================== */

describe('AlertsPage: the queue rows', () => {
  it('reads each instance with its host, age, observed value, breach count and silence state', async () => {
    mountPage({ 'GET /api/v1/alerts': () => ({ body: [FIRING_ROW, SILENCED_ROW] }) });
    const table = await findAlertTable();
    const queue = within(table);

    // The columns that answer "what is firing, for how long, and is it silenced".
    for (const header of ['Age', 'Observed value', 'Breach count', 'Silence']) {
      expect(queue.getByRole('columnheader', { name: header })).toBeInTheDocument();
    }

    // Both instances are firing; the second carries the silence badge beside it.
    expect(queue.getAllByText('Firing')).toHaveLength(2);
    expect(queue.getByText('silenced')).toBeInTheDocument();
    expect(queue.getByText('critical')).toBeInTheDocument();
    expect(queue.getByText('warning')).toBeInTheDocument();

    // The age is a real `<time>` carrying the instant the instance opened, so the
    // tooltip and the value cannot disagree. Its text is the compact age, which
    // the case matches by shape rather than against the wall clock (plan 0.14.2).
    const age = table.querySelector(`time[datetime="${FIRING_INSTANCE.started_at}"]`);
    expect(age?.getAttribute('title')).toMatch(/^started /u);
    expect(age?.textContent).toMatch(/^\d+[smhd]/u);

    // The observed reading and the breach count the evaluator recorded, and the
    // instance's own target beneath the rule's name.
    expect(queue.getByText('93.4%')).toBeInTheDocument();
    expect(queue.getByText('process worker')).toBeInTheDocument();
    expect(queue.getByText('3')).toBeInTheDocument();

    // Silence is shown, never filtered: the expiry in the column, its reason in
    // the tooltip, and the row still in the queue.
    const silencedUntil = queue.getByText(/^silenced until /u);
    expect(silencedUntil).toHaveAttribute('title', 'planned maintenance');
    expect(silencedUntil).toHaveAttribute('datetime', '2099-01-01T00:00:00Z');
    expect(queue.getByRole('link', { name: HOST_B_NAME })).toBeInTheDocument();
  });

  it('renders an em dash when the observed value arrives only under an undeclared name', async () => {
    // The row renders the instance's age from the clock, and the negative
    // assertion below it would otherwise turn on the machine's date: an age
    // whose day count happens to spell the drifted number — `242d 0h` — reads
    // as that number (plan 0.14.2: no wall clock, so the clock is pinned).
    // Two hours fifteen minutes after `FIRING_INSTANCE.started_at`, the age
    // reads `2h 15m` on every run and in every timezone.
    vi.setSystemTime(new Date('2026-05-04T12:15:00Z'));
    // `AlertInstance.value` is the only observed-value member the API declares
    // (`backend/app/schemas/alerts.py` serialises `value` alone), so a payload
    // that leaves `value` null and carries the number under `last_value` is
    // contract drift: the cell renders the em dash it uses for a missing value
    // rather than silently adopting the undeclared field (plan 0.14.1).
    // The drifted number is distinctive on purpose: the age cell renders the
    // elapsed time of `started_at` against the wall clock (for instance
    // "242d 1h"), so a two-digit sentinel such as 42 would collide with the
    // digits of a real age and fail this case on some run dates only.
    const drifted: AlertWithContext = {
      instance: { ...FIRING_INSTANCE, value: null, last_value: 987654 } as AlertInstance,
      rule: CPU_RULE,
      host: HOST_A,
    };
    mountPage({ 'GET /api/v1/alerts': () => ({ body: [drifted] }) });
    const table = await findAlertTable();

    const observedIndex = within(table)
      .getAllByRole('columnheader')
      .findIndex((header) => header.textContent === 'Observed value');
    expect(observedIndex).toBeGreaterThanOrEqual(0);
    const row = within(table).getByText(CPU_RULE.name).closest('tr');
    if (row === null) {
      throw new Error('The alert row did not render inside a table row');
    }
    const observedCell = within(row).getAllByRole('cell')[observedIndex];
    expect(observedCell).toBeDefined();
    // The reading is the em dash the cell uses for a missing value, the rule's
    // threshold still renders beneath it (finding F14), and the undeclared
    // field is never adopted as a reading.
    expect(observedCell?.textContent).toBe('—vs > 90 %');
    expect(row).not.toHaveTextContent('987654');
  });
});

/* ============================================================================
 * The view switch
 * ========================================================================== */

describe('AlertsPage: the view switch', () => {
  it('re-reads the queue at the History default and drops the Actions column', async () => {
    const stub = mountPage();
    const activeTable = await findAlertTable();
    expect(within(activeTable).getByRole('columnheader', { name: 'Actions' })).toBeInTheDocument();

    openView('History');

    expect(
      await screen.findByRole('heading', { level: 2, name: HISTORY_CARD_TITLE }),
    ).toBeInTheDocument();
    await waitFor(() => {
      expect(lastAlertsParams(stub).get('state')).toBe('resolved');
    });
    // A resolved instance has nothing left to acknowledge: the History view
    // passes no actions at all, so the column does not exist.
    const historyTable = await findAlertTable();
    expect(within(historyTable).queryByRole('columnheader', { name: 'Actions' })).toBeNull();
    expect(screen.queryByRole('button', { name: 'Acknowledge' })).toBeNull();
  });

  it('renders the rule table for the Rules view without re-reading the queue', async () => {
    const stub = mountPage();
    await findAlertTable();
    const alertsReads = stub.callsFor('GET', '/api/v1/alerts').length;

    openView('Rules');

    expect(
      await screen.findByRole('heading', { level: 2, name: RULES_CARD_TITLE }),
    ).toBeInTheDocument();
    // The one view panel now names the Rules tab, which points back at it.
    const panel = screen.getByRole('tabpanel');
    const rulesTab = screen.getByRole('tab', { name: 'Rules' });
    expect(rulesTab).toHaveAttribute('aria-selected', 'true');
    expect(rulesTab).toHaveAttribute('aria-controls', panel.id);
    expect(panel).toHaveAttribute('aria-labelledby', rulesTab.id);
    const rules = within(await findRuleTable());
    expect(rules.getByText('CPU total > 90 %')).toBeInTheDocument();
    // The Rules view reads the rule query alone: the instance queue is untouched.
    expect(stub.callsFor('GET', '/api/v1/alerts')).toHaveLength(alertsReads);
  });

  it('keeps the chosen host filter on the way back through Rules and rewrites the state to resolved', async () => {
    const stub = mountPage();
    await findAlertTable();

    setField('Host', HOST_B_ID);
    await waitFor(() => {
      expect(lastAlertsParams(stub).get('host_id')).toBe(HOST_B_ID);
    });

    // Rules leaves the filters alone, so the return trip still carries the host.
    openView('Rules');
    await findRuleTable();

    openView('History');
    await waitFor(() => {
      expect(new URL(lastAlertsCall(stub).url).search).toBe(
        `?state=resolved&host_id=${HOST_B_ID}`,
      );
    });
  });
});

/* ============================================================================
 * The queue filters
 * ========================================================================== */

describe('AlertsPage: the queue filters', () => {
  it('opens with no window applied and reads All time', async () => {
    const stub = mountPage();
    await findAlertTable();

    // `GET /api/v1/alerts` applies no window when neither bound is supplied, so
    // the Window control says `All time` while the request carries no window.
    expect(screen.getByLabelText('Window')).toHaveDisplayValue('All time');
    const params = lastAlertsParams(stub);
    expect(params.get('from')).toBeNull();
    expect(params.get('to')).toBeNull();
  });

  it('drops the window again when All time is chosen', async () => {
    const stub = mountPage();
    await findAlertTable();

    setField('Window', '6h');
    await waitFor(() => {
      expect(lastAlertsParams(stub).get('from')).not.toBeNull();
    });
    expect(screen.getByLabelText('Window')).toHaveDisplayValue('Last 6 hours');

    setField('Window', 'all');
    await waitFor(() => {
      expect(lastAlertsParams(stub).get('from')).toBeNull();
    });
    expect(lastAlertsParams(stub).get('to')).toBeNull();
    expect(screen.getByLabelText('Window')).toHaveDisplayValue('All time');
  });

  it('re-reads the queue with each filter chosen and keeps the others', async () => {
    const stub = mountPage();
    await findAlertTable();

    setField('State', 'acknowledged');
    await waitFor(() => {
      expect(lastAlertsParams(stub).get('state')).toBe('acknowledged');
    });

    // Choosing a host keeps the state the operator had already chosen.
    setField('Host', HOST_B_ID);
    await waitFor(() => {
      expect(lastAlertsParams(stub).get('host_id')).toBe(HOST_B_ID);
    });
    expect(lastAlertsParams(stub).get('state')).toBe('acknowledged');

    // Choosing a window sends that range's relative look-back as `from` with no
    // upper bound and drops neither of the other two filters.
    setField('Window', '6h');
    await waitFor(() => {
      expect(lastAlertsParams(stub).get('from')).toBe('-6h');
    });
    const params = lastAlertsParams(stub);
    expect(params.get('to')).toBeNull();
    expect(params.get('state')).toBe('acknowledged');
    expect(params.get('host_id')).toBe(HOST_B_ID);
  });

  it('sends a chosen window as a relative look-back with no upper bound and re-sends it on an alerts push', async () => {
    const stub = mountPage();
    await findAlertTable();

    setField('Window', '6h');
    await waitFor(() => {
      expect(lastAlertsParams(stub).get('from')).toBe('-6h');
    });
    // The server anchors the upper bound at the instant each request arrives,
    // so the browser sends none: the poll and every push refetch read the
    // freshest six hours and an alert fired after the choice still appears
    // (finding RF-24, plan 0.4.5, N5). The control keeps naming the range.
    expect(lastAlertsParams(stub).get('to')).toBeNull();
    expect(screen.getByLabelText('Window')).toHaveDisplayValue('Last 6 hours');

    await waitFor(() => {
      expect(registry.instances).toHaveLength(1);
    });
    const socket = registry.last();
    act(() => {
      socket.emitOpen();
    });
    const readsBefore = stub.callsFor('GET', '/api/v1/alerts').length;

    const envelope: StreamEnvelope = {
      v: 1,
      type: 'alert.state',
      topic: 'alerts',
      ts: '2026-05-04T10:15:30Z',
      seq: 1,
      data: {
        instance_id: FIRING_INSTANCE.id,
        host_id: HOST_A_ID,
        rule_id: CPU_RULE.id,
        state: 'firing',
        severity: 'critical',
      },
    };
    act(() => {
      socket.emitMessage(envelope);
    });

    // The push invalidates the `['alerts']` root, so the queue re-issues the
    // same relative window and the server anchors it again at this instant.
    await waitFor(() => {
      expect(stub.callsFor('GET', '/api/v1/alerts').length).toBeGreaterThan(readsBefore);
    });
    const reissued = lastAlertsParams(stub);
    expect(reissued.get('from')).toBe('-6h');
    expect(reissued.get('to')).toBeNull();
    expect(screen.getByLabelText('Window')).toHaveDisplayValue('Last 6 hours');
  });
});

/* ============================================================================
 * The tables' scroll regions
 * ========================================================================== */

describe('AlertsPage: the tables own their scroll regions', () => {
  /**
   * The `Table` primitive owns the focusable horizontal scroll region (plan
   * 0.6.5), so each table's direct parent is that region and nothing between it
   * and the card carries a second scroller, which would nest two scroll
   * containers and clip the region's focus ring.
   */
  function expectOwnedScrollRegion(table: HTMLElement, caption: string): void {
    const region = table.parentElement;
    expect(region).toHaveAttribute('role', 'region');
    expect(region).toHaveAttribute('aria-label', `Scrollable table: ${caption}`);
    expect(region?.style.overflowX).toBe('auto');
    expect(region?.parentElement?.style.overflowX).toBe('');
    expect(region?.parentElement?.style.overflowY).toBe('');
  }

  it('leaves the scroll region to the Table primitive in the queue and the rule table', async () => {
    mountPage();

    expectOwnedScrollRegion(await findAlertTable(), ALERTS_TABLE_CAPTION);

    openView('Rules');
    expectOwnedScrollRegion(await findRuleTable(), RULES_TABLE_CAPTION);
  });
});

/* ============================================================================
 * The Active view and the open states
 * ========================================================================== */

describe('AlertsPage: the Active view and the open states', () => {
  /** The labels the State filter offers, in the order it lists them. */
  function stateOptions(): (string | null)[] {
    return within(screen.getByLabelText('State'))
      .getAllByRole('option')
      .map((option) => option.textContent);
  }

  it('keeps the open states in Active with no state parameter, and asks for resolved in History', async () => {
    const stub = mountPage({
      'GET /api/v1/alerts': (call) => ({
        body: answerByState(new URL(call.url).searchParams.get('state')),
      }),
    });

    const activeTable = await findAlertTable();

    // (a) The Active view sends no `state` at all: the API takes one exact
    // state and has no "open" value to ask for (plan 0.7.3).
    expect(lastAlertsParams(stub).get('state')).toBeNull();
    expect(new URL(lastAlertsCall(stub).url).search).toBe('');

    // (b) Pending, firing and acknowledged are all still open in the state
    // machine (plan 0.4.6), so all three sit in the queue; the resolved
    // instance belongs to History alone.
    const queue = within(activeTable);
    expect(queue.getByText(MEMORY_RULE.name)).toBeInTheDocument();
    expect(queue.getByText(CPU_RULE.name)).toBeInTheDocument();
    expect(queue.getByText(DISK_RULE.name)).toBeInTheDocument();
    expect(queue.getByText('Pending')).toBeInTheDocument();
    expect(queue.getByText('Firing')).toBeInTheDocument();
    expect(queue.getByText('Acknowledged')).toBeInTheDocument();
    expect(queue.queryByText(LOW_MEMORY_RULE.name)).toBeNull();
    expect(queue.queryByText('Resolved')).toBeNull();

    // (c) The State filter offers only the states the Active view shows, with
    // "All open" as the no-state option and nothing selected.
    expect(stateOptions()).toEqual(['All open', 'Pending', 'Firing', 'Acknowledged']);
    expect(screen.getByLabelText('State')).toHaveValue('all');

    // (d) History asks the API for `resolved` and renders only the resolved
    // row, with the full four-state option set and Resolved selected.
    openView('History');
    expect(
      await screen.findByRole('heading', { level: 2, name: HISTORY_CARD_TITLE }),
    ).toBeInTheDocument();
    expect(stateOptions()).toEqual([
      'All states',
      'Pending',
      'Firing',
      'Acknowledged',
      'Resolved',
    ]);
    expect(screen.getByLabelText('State')).toHaveValue('resolved');
    await waitFor(() => {
      expect(lastAlertsParams(stub).get('state')).toBe('resolved');
    });
    const history = within(await screen.findByRole('table', { name: ALERTS_TABLE_CAPTION }));
    await history.findByText(LOW_MEMORY_RULE.name);
    expect(history.getByText('Resolved')).toBeInTheDocument();
    expect(history.queryByText(CPU_RULE.name)).toBeNull();
    expect(history.queryByText(MEMORY_RULE.name)).toBeNull();
    expect(history.queryByText(DISK_RULE.name)).toBeNull();

    // (e) Switching back to Active drops `state` again and brings the open
    // rows back.
    openView('Active');
    const back = within(await screen.findByRole('table', { name: ALERTS_TABLE_CAPTION }));
    expect(await back.findByText(CPU_RULE.name)).toBeInTheDocument();
    expect(back.queryByText(LOW_MEMORY_RULE.name)).toBeNull();
    await waitFor(() => {
      expect(lastAlertsParams(stub).get('state')).toBeNull();
    });
    expect(new URL(lastAlertsCall(stub).url).search).toBe('');
  });

  it('shows the empty state when the Active view is answered with only resolved rows', async () => {
    mountPage({ 'GET /api/v1/alerts': () => ({ body: [RESOLVED_ROW] }) });

    // A resolved row is not a queue row: the Active view narrows it away and
    // the table's own empty state says so rather than showing a fabricated row
    // (plan 0.7.5). No operator filter is applied, so the sentence names the
    // empty Active queue alone (finding F42).
    expect(await screen.findByText(EMPTY_ACTIVE_QUEUE_MESSAGE)).toBeInTheDocument();
    expect(screen.queryByText(LOW_MEMORY_RULE.name)).toBeNull();
    expect(screen.queryByRole('alert')).toBeNull();
  });
});

/* ============================================================================
 * The incident link's `alert` query parameter
 * ========================================================================== */

describe('AlertsPage: the incident link lands on its instance', () => {
  it('lands on the open instance the URL names, shows its row alone and widens back on Show all alerts', async () => {
    const stub = mountPageAt('/alerts?alert=42', ALERTS_BY_STATE);

    // #42 is firing, so it is an Active-view row and the screen stays on Active.
    const table = within(await screen.findByRole('table', { name: ALERTS_TABLE_CAPTION }));
    await table.findByText(CPU_RULE.name);

    // The lookup runs under the Active view's own query key, so landing on an
    // open instance costs no request beyond the queue's single read.
    expect(stub.callsFor('GET', '/api/v1/alerts')).toHaveLength(1);

    expect(screen.getByRole('tab', { name: 'Active' })).toHaveAttribute('aria-selected', 'true');
    expect(screen.getByRole('heading', { level: 2, name: ACTIVE_CARD_TITLE })).toBeInTheDocument();
    expect(screen.getByText('Showing alert #42.')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: SHOW_ALL_ALERTS })).toBeInTheDocument();

    // The queue is narrowed to the linked instance: the other open rows (the
    // pending and acknowledged instances) and the resolved one are not shown.
    expect(table.queryByText(MEMORY_RULE.name)).toBeNull();
    expect(table.queryByText(DISK_RULE.name)).toBeNull();
    expect(table.queryByText(LOW_MEMORY_RULE.name)).toBeNull();

    fireEvent.click(screen.getByRole('button', { name: SHOW_ALL_ALERTS }));

    // Dropping the parameter widens the queue back to every open instance and
    // takes the note and the control with it.
    const widened = within(await screen.findByRole('table', { name: ALERTS_TABLE_CAPTION }));
    expect(await widened.findByText(MEMORY_RULE.name)).toBeInTheDocument();
    expect(widened.getByText(CPU_RULE.name)).toBeInTheDocument();
    expect(widened.getByText(DISK_RULE.name)).toBeInTheDocument();
    expect(widened.queryByText(LOW_MEMORY_RULE.name)).toBeNull();
    expect(screen.queryByText('Showing alert #42.')).toBeNull();
    expect(screen.queryByRole('button', { name: SHOW_ALL_ALERTS })).toBeNull();
  });

  it('moves to the History view for a resolved instance and re-reads it with state=resolved', async () => {
    const stub = mountPageAt('/alerts?alert=46', ALERTS_BY_STATE);

    // #46 is resolved, so the resolved history is where it lives: the screen
    // switches views and asks the API for the resolved slice.
    expect(
      await screen.findByRole('heading', { level: 2, name: HISTORY_CARD_TITLE }),
    ).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: 'History' })).toHaveAttribute(
      'aria-selected',
      'true',
    );
    await waitFor(() => {
      expect(lastAlertsParams(stub).get('state')).toBe('resolved');
    });
    // Two reads and no more: the unfiltered lookup that found the row, then the
    // resolved slice the History view asks for.
    expect(
      stub
        .callsFor('GET', '/api/v1/alerts')
        .map((call) => new URL(call.url).searchParams.get('state')),
    ).toEqual([null, 'resolved']);

    const table = within(await screen.findByRole('table', { name: ALERTS_TABLE_CAPTION }));
    await table.findByText(LOW_MEMORY_RULE.name);
    expect(screen.getByText('Showing alert #46.')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: SHOW_ALL_ALERTS })).toBeInTheDocument();
    expect(table.queryByText(CPU_RULE.name)).toBeNull();
    expect(table.queryByText(MEMORY_RULE.name)).toBeNull();
    expect(table.queryByText(DISK_RULE.name)).toBeNull();
  });

  it('states an id the alert list does not hold instead of showing an empty queue', async () => {
    mountPageAt('/alerts?alert=999', ALERTS_BY_STATE);

    expect(await screen.findByText('Alert #999 is not in the alert list.')).toBeInTheDocument();
    expect(screen.queryByRole('table', { name: ALERTS_TABLE_CAPTION })).toBeNull();
    expect(screen.queryByText(EMPTY_ACTIVE_QUEUE_MESSAGE)).toBeNull();
    expect(screen.queryByText(/^Showing alert #/u)).toBeNull();

    // The control still returns the operator to the whole open queue.
    fireEvent.click(screen.getByRole('button', { name: SHOW_ALL_ALERTS }));
    const table = await findAlertTable();
    expect(within(table).getByText(MEMORY_RULE.name)).toBeInTheDocument();
    expect(screen.queryByText('Alert #999 is not in the alert list.')).toBeNull();
  });

  it.each(['abc', '0', '-3', '42.5', '99999999999999999999'])(
    'selects nothing for the malformed id %s',
    async (raw) => {
      mountPageAt(`/alerts?alert=${raw}`, ALERTS_BY_STATE);

      // The plain Active queue, exactly as it renders without the parameter: no
      // selection, no note and no Show all alerts control.
      const table = within(await screen.findByRole('table', { name: ALERTS_TABLE_CAPTION }));
      expect(await table.findByText(CPU_RULE.name)).toBeInTheDocument();
      expect(table.getByText(MEMORY_RULE.name)).toBeInTheDocument();
      expect(table.getByText(DISK_RULE.name)).toBeInTheDocument();
      expect(table.queryByText(LOW_MEMORY_RULE.name)).toBeNull();
      expect(screen.queryByText(/^Showing alert #/u)).toBeNull();
      expect(screen.queryByRole('button', { name: SHOW_ALL_ALERTS })).toBeNull();
    },
  );

  it('drops the selection when the operator switches views', async () => {
    mountPageAt('/alerts?alert=46', ALERTS_BY_STATE);

    // The resolved instance lands on History with its row alone...
    expect(await screen.findByText('Showing alert #46.')).toBeInTheDocument();
    const linked = within(await screen.findByRole('table', { name: ALERTS_TABLE_CAPTION }));
    await linked.findByText(LOW_MEMORY_RULE.name);

    // ...and leaving that view asks for the whole one: the selection does not
    // follow the operator and narrow the open queue to a row it would hide.
    openView('Active');
    const whole = within(await screen.findByRole('table', { name: ALERTS_TABLE_CAPTION }));
    expect(await whole.findByText(CPU_RULE.name)).toBeInTheDocument();
    expect(whole.getByText(MEMORY_RULE.name)).toBeInTheDocument();
    expect(whole.getByText(DISK_RULE.name)).toBeInTheDocument();
    expect(whole.queryByText(LOW_MEMORY_RULE.name)).toBeNull();
    expect(screen.queryByText('Showing alert #46.')).toBeNull();
    expect(screen.queryByRole('button', { name: SHOW_ALL_ALERTS })).toBeNull();
  });

  it('drops the selection when the operator changes a filter', async () => {
    const stub = mountPageAt('/alerts?alert=42', ALERTS_BY_STATE);
    expect(await screen.findByText('Showing alert #42.')).toBeInTheDocument();

    setField('State', 'pending');
    await waitFor(() => {
      expect(lastAlertsParams(stub).get('state')).toBe('pending');
    });

    // The filter the operator just chose rules the view: the whole pending slice
    // renders and the linked selection is gone.
    const table = within(await screen.findByRole('table', { name: ALERTS_TABLE_CAPTION }));
    expect(await table.findByText(MEMORY_RULE.name)).toBeInTheDocument();
    expect(table.queryByText(CPU_RULE.name)).toBeNull();
    expect(screen.queryByText('Showing alert #42.')).toBeNull();
    expect(screen.queryByRole('button', { name: SHOW_ALL_ALERTS })).toBeNull();
  });
});

/* ============================================================================
 * The rule table
 * ========================================================================== */

describe('AlertsPage: the rule table', () => {
  it('reads each rule as a condition, an effective value per host, channels, repeat and badges', async () => {
    mountPage();
    openView('Rules');
    const rules = within(await findRuleTable());

    // The columns the screen's "effective thresholds per host" insight needs.
    expect(rules.getByRole('columnheader', { name: 'Effective per host' })).toBeInTheDocument();

    expect(rules.getByText('CPU total > 90 %')).toBeInTheDocument();
    expect(rules.getByText('Memory > 85 %')).toBeInTheDocument();
    expect(rules.getByText('Memory < 5 %')).toBeInTheDocument();
    expect(rules.getByText('Disk > 80 %')).toBeInTheDocument();
    expect(rules.getByText('Process absent · unit nginx.service')).toBeInTheDocument();

    // The global value, then one override per host: a threshold, an all-null
    // row that inherits, an override for a host the fleet no longer lists, and
    // one that overrides the breach count and the enabled flag.
    expect(rules.getByText('all hosts 90 % · web-1 95 % · web-2 inherits')).toBeInTheDocument();
    expect(
      rules.getByText(
        `all hosts unit nginx.service · ${UNKNOWN_HOST_ID} 3 breaches, process worker, disabled · web-2 1 breach, enabled`,
      ),
    ).toBeInTheDocument();
    expect(rules.getByText('all hosts 85 %')).toBeInTheDocument();
    expect(rules.getByText('all hosts 80 %')).toBeInTheDocument();
    expect(rules.getByText('all hosts 5 %')).toBeInTheDocument();

    // Channels carry names and a recipient count, never an address.
    expect(rules.getAllByText('email → 1 recipient')).toHaveLength(2);
    expect(rules.getByText('email → 2 recipients, slack')).toBeInTheDocument();
    expect(rules.getByText('slack')).toBeInTheDocument();
    expect(rules.getByText('none')).toBeInTheDocument();
    expect(rules.queryByText(/fleetview\.local/u)).toBeNull();

    expect(rules.getByText('1h')).toBeInTheDocument();
    expect(rules.getByText('1m')).toBeInTheDocument();
    expect(rules.getByText('1m 30s')).toBeInTheDocument();
    expect(rules.getByText('1h 30m')).toBeInTheDocument();
    expect(rules.getByText('1d')).toBeInTheDocument();

    // Four rules are enabled and one disabled; three are critical and two warning.
    expect(rules.getAllByText('enabled')).toHaveLength(4);
    expect(rules.getByText('disabled')).toBeInTheDocument();
    expect(rules.getAllByText('critical')).toHaveLength(3);
    expect(rules.getAllByText('warning')).toHaveLength(2);
  });

  it('counts the recipients of the summary shape a caller below admin receives', async () => {
    // A viewer is answered `{recipient_count: n}` in place of the addresses, so the
    // Channels cell reads the count off that shape: the two-recipient memory rule
    // still words as "email → 2 recipients", exactly as it does for an admin.
    const summaryRule: AlertRule = { ...MEMORY_RULE, channel_config: { recipient_count: 2 } };
    mountPage(
      { 'GET /api/v1/alert-rules': () => ({ body: [{ rule: summaryRule, overrides: [] }] }) },
      VIEWER,
    );
    openView('Rules');
    const rules = within(await screen.findByRole('table', { name: RULES_TABLE_CAPTION }));
    expect(await rules.findByText(MEMORY_RULE.name)).toBeInTheDocument();

    expect(rules.getByText('email → 2 recipients, slack')).toBeInTheDocument();
    expect(rules.queryByText(/fleetview\.local/u)).toBeNull();
  });

  it("words a target by its rule metric and keeps a threshold rule's target in the all-hosts part", async () => {
    // Only an `absent` rule is required to carry a target, so the API can return
    // a threshold rule with one — a disk rule's mount path, or a per-host
    // override that replaces it (plan 0.4.6, 0.7.3). Both columns word that
    // value by the rule's metric, the way the queue does.
    const mountedDiskRule: AlertRule = {
      ...DISK_RULE,
      id: 21,
      name: 'Disk /var/lib/docker filling up',
      target: '/var/lib/docker',
    };
    const bareProcessRule: AlertRule = {
      ...PROCESS_RULE,
      id: 22,
      name: 'redis running',
      target: 'redis-server',
    };
    const rows: AlertRuleWithOverrides[] = [
      {
        rule: mountedDiskRule,
        overrides: [
          {
            rule_id: mountedDiskRule.id,
            host_id: HOST_A_ID,
            threshold: null,
            consecutive_breaches: null,
            target: '/mnt/data',
            enabled: null,
          },
        ],
      },
      { rule: bareProcessRule, overrides: [] },
    ];

    mountPage({ 'GET /api/v1/alert-rules': () => ({ body: rows }) });
    openView('Rules');
    const rules = within(await screen.findByRole('table', { name: RULES_TABLE_CAPTION }));
    await rules.findByText(mountedDiskRule.name);

    // A mount path is named a mount, never a process, and the rule-level target
    // travels with the all-hosts value it qualifies.
    expect(rules.getByText('Disk > 80 % · mount /var/lib/docker')).toBeInTheDocument();
    expect(
      rules.getByText('all hosts 80 %, mount /var/lib/docker · web-1 mount /mnt/data'),
    ).toBeInTheDocument();
    expect(rules.queryByText(/process \/var\/lib\/docker/u)).toBeNull();

    // A process rule's target is a unit when it names one and a process otherwise.
    expect(rules.getByText('Process absent · process redis-server')).toBeInTheDocument();
    expect(rules.getByText('all hosts process redis-server')).toBeInTheDocument();

    // The queue words the same target the way the rule table does.
    expect(
      alertTargetLabel({
        instance: { ...FIRING_INSTANCE, rule_id: mountedDiskRule.id, target: '/var/lib/docker' },
        rule: mountedDiskRule,
        host: HOST_A,
      }),
    ).toBe('mount /var/lib/docker');
  });
});

describe('AlertsPage: the compact rule table', () => {
  it('stacks each rule into one cell beside its actions when the card is narrow', async () => {
    stubResizeObserver();
    mountPage(undefined, ADMIN);
    openView('Rules');
    await findRuleTable();

    // The full nine-column layout is the default; the measured width switches it.
    act(() => {
      ControlledResizeObserver.deliver(400);
    });

    const rules = within(screen.getByRole('table', { name: RULES_TABLE_CAPTION }));
    expect(rules.getAllByRole('columnheader').map((header) => header.textContent)).toEqual([
      'Rule',
      'Actions',
    ]);

    // One cell carries the rule's whole description: name, condition, the
    // effective value per host, both badges and one meta line.
    expect(rules.getByText(CPU_RULE.name)).toBeInTheDocument();
    expect(rules.getByText('CPU total > 90 %')).toBeInTheDocument();
    expect(rules.getByText('all hosts 90 % · web-1 95 % · web-2 inherits')).toBeInTheDocument();
    expect(rules.getAllByText('enabled')).toHaveLength(4);
    expect(rules.getByText('disabled')).toBeInTheDocument();
    expect(rules.getByText('2 breaches · 1h · email → 1 recipient')).toBeInTheDocument();

    // The actions stay beside the rule cell, so an admin still reaches both.
    expect(await rules.findByRole('button', { name: `Edit ${CPU_RULE.name}` })).toBeInTheDocument();
    expect(
      rules.getByRole('button', { name: `Override ${CPU_RULE.name}` }),
    ).toBeInTheDocument();
  });

  it('keeps the role reason in the compact actions cell for a viewer', async () => {
    stubResizeObserver();
    mountPage(undefined, VIEWER);
    openView('Rules');
    await findRuleTable();

    act(() => {
      ControlledResizeObserver.deliver(400);
    });

    const rules = within(screen.getByRole('table', { name: RULES_TABLE_CAPTION }));
    expect(rules.getAllByRole('columnheader').map((header) => header.textContent)).toEqual([
      'Rule',
      'Actions',
    ]);
    expect(rules.getAllByText(ADMIN_REASON)).toHaveLength(RULE_ROWS.length);
    expect(rules.queryByRole('button', { name: /^Edit /u })).toBeNull();
    expect(rules.queryByRole('button', { name: /^Override /u })).toBeNull();
  });
});

/* ============================================================================
 * Creating and editing a rule
 * ========================================================================== */

describe('AlertsPage: creating a rule', () => {
  it('posts the new rule once, closes the dialog and reports the save', async () => {
    const stub = mountPage(
      {
        'POST /api/v1/alert-rules': (call) => {
          const body = call.body as AlertRuleCreateRequest;
          const rule: AlertRule = { ...CPU_RULE, id: 21, name: body.name, threshold: body.threshold };
          return { status: 201, body: { rule } };
        },
      },
      ADMIN,
    );

    openView('Rules');
    await findRuleTable();
    fireEvent.click(await screen.findByRole('button', { name: 'New rule' }));

    const dialog = await screen.findByRole('dialog', { name: 'Create alert rule' });
    fireEvent.change(within(dialog).getByLabelText('Name'), { target: { value: 'CPU high' } });
    fireEvent.change(within(dialog).getByLabelText('Threshold'), { target: { value: '90' } });
    fireEvent.change(within(dialog).getByLabelText('Channels'), { target: { value: 'email' } });
    fireEvent.change(within(dialog).getByLabelText('Recipients'), {
      target: { value: 'ops@fleetview.local' },
    });
    fireEvent.click(within(dialog).getByRole('button', { name: 'Save rule' }));

    await waitFor(() => {
      expect(stub.callsFor('POST', '/api/v1/alert-rules')).toHaveLength(1);
    });
    const [call] = stub.callsFor('POST', '/api/v1/alert-rules');
    expect(call?.body).toEqual({
      name: 'CPU high',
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
    });

    await waitFor(() => {
      expect(screen.queryByRole('dialog')).toBeNull();
    });
    await findToast('Rule “CPU high” saved');
  });
});

describe('AlertsPage: editing a rule', () => {
  it('patches the rule once with the changed field, closes the dialog and reports the save', async () => {
    const stub = mountPage(
      {
        'PATCH /api/v1/alert-rules/:id': (call) => {
          const patch = call.body as AlertRuleUpdateRequest;
          const rule: AlertRule = {
            ...CPU_RULE,
            name: patch.name ?? CPU_RULE.name,
            threshold: patch.threshold ?? CPU_RULE.threshold,
          };
          return { body: { rule } };
        },
      },
      ADMIN,
    );

    openView('Rules');
    await findRuleTable();
    fireEvent.click(await screen.findByRole('button', { name: `Edit ${CPU_RULE.name}` }));

    const dialog = await screen.findByRole('dialog', { name: 'Edit alert rule' });
    // The form opens on the rule it was given, never on a blank draft.
    expect(within(dialog).getByLabelText('Name')).toHaveValue(CPU_RULE.name);
    expect(within(dialog).getByLabelText('Threshold')).toHaveValue(90);

    fireEvent.change(within(dialog).getByLabelText('Name'), { target: { value: 'CPU above 95%' } });
    fireEvent.change(within(dialog).getByLabelText('Threshold'), { target: { value: '95' } });
    fireEvent.click(within(dialog).getByRole('button', { name: 'Save rule' }));

    await waitFor(() => {
      expect(stub.callsFor('PATCH', '/api/v1/alert-rules/7')).toHaveLength(1);
    });
    const [call] = stub.callsFor('PATCH', '/api/v1/alert-rules/7');
    expect(call?.body).toMatchObject({
      name: 'CPU above 95%',
      threshold: 95,
      metric: 'cpu.usage_total',
      comparison: 'gt',
    });
    // An edit patches the rule; it never creates a second one.
    expect(stub.callsFor('POST', '/api/v1/alert-rules')).toHaveLength(0);

    await waitFor(() => {
      expect(screen.queryByRole('dialog')).toBeNull();
    });
    await findToast('Rule “CPU above 95%” saved');
  });
});

/* ============================================================================
 * Overriding a rule for one host
 * ========================================================================== */

describe('AlertsPage: overriding a rule per host', () => {
  it('puts one override for the host chosen, closes the dialog and reports the save', async () => {
    const stub = mountPage(
      {
        'PUT /api/v1/alert-rules/:id/overrides/:host_id': () => ({
          body: {
            override: {
              rule_id: MEMORY_RULE.id,
              host_id: HOST_B_ID,
              threshold: 95,
              consecutive_breaches: null,
              target: null,
              enabled: null,
            },
          },
        }),
      },
      ADMIN,
    );

    openView('Rules');
    await findRuleTable();
    fireEvent.click(await screen.findByRole('button', { name: `Override ${MEMORY_RULE.name}` }));

    // The dialog opens on the first host of the fleet, and the stored override
    // (none for this rule) decides whether it reads as an add or an edit; the
    // title names the rule being overridden as well as the host.
    const dialog = await screen.findByRole('dialog', {
      name: `Add override — ${MEMORY_RULE.name} on ${HOST_A_NAME}`,
    });
    fireEvent.change(within(dialog).getByLabelText('Host'), { target: { value: HOST_B_ID } });
    expect(
      await screen.findByRole('dialog', {
        name: `Add override — ${MEMORY_RULE.name} on ${HOST_B_NAME}`,
      }),
    ).toBeInTheDocument();

    fireEvent.change(within(dialog).getByLabelText('Threshold'), { target: { value: '95' } });
    fireEvent.click(within(dialog).getByRole('button', { name: 'Save override' }));

    const overridePath = `/api/v1/alert-rules/${String(MEMORY_RULE.id)}/overrides/${HOST_B_ID}`;
    await waitFor(() => {
      expect(stub.callsFor('PUT', overridePath)).toHaveLength(1);
    });
    const [call] = stub.callsFor('PUT', overridePath);
    // An empty control means inherit, which is a null column rather than a zero.
    expect(call?.body).toEqual({
      threshold: 95,
      consecutive_breaches: null,
      target: null,
      enabled: null,
    });

    await waitFor(() => {
      expect(screen.queryByRole('dialog')).toBeNull();
    });
    await findToast(`Override for ${HOST_B_NAME} saved`);
  });
});

/* ============================================================================
 * Working the queue
 * ========================================================================== */

describe('AlertsPage: working the queue', () => {
  it('acknowledges the firing instance once and reports it in the page toast', async () => {
    const stub = mountPage(
      {
        'POST /api/v1/alerts/:id/ack': () => ({
          body: {
            instance: {
              ...FIRING_INSTANCE,
              state: 'acknowledged',
              acknowledged_at: '2026-05-04T10:16:00Z',
              acknowledged_by: OPERATOR.id,
            },
          },
        }),
      },
      OPERATOR,
    );

    fireEvent.click(await screen.findByRole('button', { name: 'Acknowledge' }));

    await waitFor(() => {
      expect(stub.callsFor('POST', '/api/v1/alerts/42/ack')).toHaveLength(1);
    });
    const [call] = stub.callsFor('POST', '/api/v1/alerts/42/ack');
    // No note is captured on this screen, so the ack body is the empty shape.
    expect(call?.body).toEqual({});
    const outcome = `${HOST_A_NAME} ${CPU_RULE.name} acknowledged`;
    await findToast(outcome);
    expect(stub.callsFor('POST', '/api/v1/alerts/42/resolve')).toHaveLength(0);

    // The outcome is transient: the operator dismisses it and the sentence goes.
    fireEvent.click(screen.getByRole('button', { name: 'Dismiss' }));
    await waitFor(() => {
      expect(screen.queryByText(outcome)).toBeNull();
    });
  });

  it('resolves the firing instance once and reports it in the page toast', async () => {
    const stub = mountPage(
      {
        'POST /api/v1/alerts/:id/resolve': () => ({
          body: {
            instance: {
              ...FIRING_INSTANCE,
              state: 'resolved',
              resolved_at: '2026-05-04T10:20:00Z',
            },
          },
        }),
      },
      OPERATOR,
    );

    fireEvent.click(await screen.findByRole('button', { name: 'Resolve' }));

    await waitFor(() => {
      expect(stub.callsFor('POST', '/api/v1/alerts/42/resolve')).toHaveLength(1);
    });
    await findToast(`${HOST_A_NAME} ${CPU_RULE.name} resolved`);
    expect(stub.callsFor('POST', '/api/v1/alerts/42/ack')).toHaveLength(0);
  });
});

/* ============================================================================
 * Empty and failed reads
 * ========================================================================== */

describe('AlertsPage: empty and failed reads', () => {
  it('says the rule list is empty rather than showing a blank panel', async () => {
    mountPage({ 'GET /api/v1/alert-rules': () => ({ body: [] }) });

    openView('Rules');

    expect(await screen.findByText(EMPTY_RULES_MESSAGE)).toBeInTheDocument();
    expect(screen.queryByRole('alert')).toBeNull();
  });

  /**
   * The three queue filters, each applied through the control the queue
   * renders. A state other than the view's default is the operator's own filter
   * while History's default `state=resolved` is not, and a host or a window is
   * always the operator's choice. `expectedHistory` is the History sentence the
   * choice produces: the state filter narrows History away from its resolved
   * default, so that sentence names the state instead of the resolved record.
   */
  const QUEUE_FILTER_CHOICES: readonly {
    readonly name: string;
    readonly apply: () => void;
    readonly expectedHistory: string;
  }[] = [
    {
      name: 'a host filter',
      apply: () => {
        setField('Host', HOST_B_ID);
      },
      expectedHistory: EMPTY_HISTORY_FILTERED_MESSAGE,
    },
    {
      name: 'a state filter other than the view default',
      apply: () => {
        setField('State', 'firing');
      },
      expectedHistory: EMPTY_HISTORY_FIRING_MESSAGE,
    },
    {
      name: 'a window filter',
      apply: () => {
        setField('Window', '24h');
      },
      expectedHistory: EMPTY_HISTORY_FILTERED_MESSAGE,
    },
  ];

  it('says the Active queue holds no active alerts when no filter is applied', async () => {
    mountPage({ 'GET /api/v1/alerts': () => ({ body: [] }) });

    expect(await screen.findByText(EMPTY_ACTIVE_QUEUE_MESSAGE)).toBeInTheDocument();
    expect(screen.queryByText(EMPTY_ACTIVE_FILTERED_MESSAGE)).toBeNull();
    expect(screen.queryByText(EMPTY_HISTORY_QUEUE_MESSAGE)).toBeNull();
    expect(screen.queryByRole('alert')).toBeNull();
  });

  it.each(QUEUE_FILTER_CHOICES)(
    'says the Active queue matched no alert once $name is chosen',
    async ({ apply }) => {
      mountPage({ 'GET /api/v1/alerts': () => ({ body: [] }) });

      expect(await screen.findByText(EMPTY_ACTIVE_QUEUE_MESSAGE)).toBeInTheDocument();
      apply();

      expect(await screen.findByText(EMPTY_ACTIVE_FILTERED_MESSAGE)).toBeInTheDocument();
      expect(screen.queryByText(EMPTY_ACTIVE_QUEUE_MESSAGE)).toBeNull();
    },
  );

  it('says the History holds no resolved alerts when no filter is applied', async () => {
    mountPage({ 'GET /api/v1/alerts': () => ({ body: [] }) });

    openView('History');

    // History's own default `state=resolved` is not an operator filter, so the
    // sentence names the resolved history without blaming the state filter.
    expect(await screen.findByText(EMPTY_HISTORY_QUEUE_MESSAGE)).toBeInTheDocument();
    expect(screen.queryByText(EMPTY_HISTORY_FILTERED_MESSAGE)).toBeNull();
    expect(screen.queryByText(EMPTY_ACTIVE_QUEUE_MESSAGE)).toBeNull();
  });

  it.each(QUEUE_FILTER_CHOICES)(
    'says the History matched no alert once $name is chosen',
    async ({ apply, expectedHistory }) => {
      mountPage({ 'GET /api/v1/alerts': () => ({ body: [] }) });

      openView('History');
      expect(await screen.findByText(EMPTY_HISTORY_QUEUE_MESSAGE)).toBeInTheDocument();
      apply();

      expect(await screen.findByText(expectedHistory)).toBeInTheDocument();
      expect(screen.queryByText(EMPTY_HISTORY_QUEUE_MESSAGE)).toBeNull();
    },
  );

  it('says the History holds no alerts at all once every state is asked for', async () => {
    mountPage({ 'GET /api/v1/alerts': () => ({ body: [] }) });

    openView('History');
    expect(await screen.findByText(EMPTY_HISTORY_QUEUE_MESSAGE)).toBeInTheDocument();

    setField('State', 'all');

    // Widened to every state the queue holds the whole alert set, so the
    // sentence names none of the narrower sets.
    expect(await screen.findByText(EMPTY_ANY_STATE_MESSAGE)).toBeInTheDocument();
    expect(screen.queryByText(EMPTY_HISTORY_QUEUE_MESSAGE)).toBeNull();
    expect(screen.queryByText(EMPTY_ANY_STATE_FILTERED_MESSAGE)).toBeNull();
  });

  it('says the History matched no alert at all once every state and a host are chosen', async () => {
    mountPage({ 'GET /api/v1/alerts': () => ({ body: [] }) });

    openView('History');
    expect(await screen.findByText(EMPTY_HISTORY_QUEUE_MESSAGE)).toBeInTheDocument();

    setField('State', 'all');
    expect(await screen.findByText(EMPTY_ANY_STATE_MESSAGE)).toBeInTheDocument();

    setField('Host', HOST_B_ID);

    expect(await screen.findByText(EMPTY_ANY_STATE_FILTERED_MESSAGE)).toBeInTheDocument();
    expect(screen.queryByText(EMPTY_ANY_STATE_MESSAGE)).toBeNull();
  });

  it('names the server message for a failed rule read and renders the table after a retry', async () => {
    let attempts = 0;
    const stub = mountPage({
      'GET /api/v1/alert-rules': () => {
        attempts += 1;
        return attempts === 1 ? RULES_UNAVAILABLE : { body: RULE_ROWS };
      },
    });

    openView('Rules');

    const failure = await screen.findByRole('alert');
    expect(failure).toHaveTextContent(SERVER_MESSAGE);
    // The failure replaces the table: a header over an empty body would read as
    // "no rules".
    expect(screen.queryByRole('table', { name: RULES_TABLE_CAPTION })).toBeNull();

    fireEvent.click(within(failure).getByRole('button', { name: 'Retry' }));

    const rules = within(await findRuleTable());
    expect(rules.getByText('CPU total > 90 %')).toBeInTheDocument();
    expect(stub.callsFor('GET', '/api/v1/alert-rules')).toHaveLength(2);
  });

  it('names the server message for a failed queue read and renders the rows after a retry', async () => {
    let attempts = 0;
    const stub = mountPage({
      'GET /api/v1/alerts': () => {
        attempts += 1;
        return attempts === 1 ? RULES_UNAVAILABLE : { body: ALERT_ROWS };
      },
    });

    const failure = await screen.findByRole('alert');
    expect(failure).toHaveTextContent(SERVER_MESSAGE);
    expect(screen.queryByRole('table', { name: ALERTS_TABLE_CAPTION })).toBeNull();

    fireEvent.click(within(failure).getByRole('button', { name: 'Retry' }));

    const table = await findAlertTable();
    expect(within(table).getByRole('link', { name: HOST_A_NAME })).toBeInTheDocument();
    expect(stub.callsFor('GET', '/api/v1/alerts')).toHaveLength(2);
  });

  it('falls back to its own sentence when a failed rule read carries no message', async () => {
    // The envelope is uniform but its message can be blank; an error state must
    // still explain itself rather than render an empty box (plan 0.14.1).
    mountPage({
      'GET /api/v1/alert-rules': () => ({
        status: 500,
        body: { error: { code: 'internal_error', message: '', details: {} } },
      }),
    });

    openView('Rules');

    expect(await screen.findByRole('alert')).toHaveTextContent(
      'The alert rules could not be loaded.',
    );
  });
});

/* ============================================================================
 * Role gates
 * ========================================================================== */

describe('AlertsPage: a viewer reads, and is told why they cannot act', () => {
  it('names the admin role where the rule controls would be and still renders the rules', async () => {
    mountPage(undefined, VIEWER);

    openView('Rules');
    const rules = within(await findRuleTable());
    expect(rules.getByText('CPU total > 90 %')).toBeInTheDocument();

    // The card's New rule control and each row's Edit/Override pair are replaced
    // by the reason the gate renders: one for the card and one per rule row.
    await waitFor(() => {
      expect(screen.getAllByText(ADMIN_REASON)).toHaveLength(RULE_ROWS.length + 1);
    });
    expect(screen.queryByRole('button', { name: 'New rule' })).toBeNull();
    expect(screen.queryByRole('button', { name: /^Edit /u })).toBeNull();
    expect(screen.queryByRole('button', { name: /^Override /u })).toBeNull();
  });

  it('names the operator role in the queue actions column and still renders the instances', async () => {
    mountPage(undefined, VIEWER);

    const table = await findAlertTable();
    expect(within(table).getByRole('link', { name: HOST_A_NAME })).toBeInTheDocument();

    expect(await within(table).findByText(OPERATOR_REASON)).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Acknowledge' })).toBeNull();
    expect(screen.queryByRole('button', { name: 'Resolve' })).toBeNull();
    expect(screen.queryByRole('button', { name: 'Silence' })).toBeNull();
  });
});

/* ============================================================================
 * The alerts topic
 * ========================================================================== */

describe('AlertsPage: the alerts topic', () => {
  it('holds the alerts topic while mounted and releases it when the screen unmounts', async () => {
    installStub({}, OPERATOR);
    const { unmount } = renderWithProviders(<AlertsPage />);

    await waitFor(() => {
      expect(registry.instances).toHaveLength(1);
    });
    const socket = registry.last();
    socket.emitOpen();

    await waitFor(() => {
      expect(socket.sentFrames).toHaveLength(1);
    });
    expect(socket.sent<StreamClientMessage>()).toEqual([
      { action: 'subscribe', topics: ['alerts'] },
    ]);

    unmount();

    // The effect's cleanup releases exactly the reference it took, so the server
    // stops pushing this screen's topic.
    expect(socket.sent<StreamClientMessage>()).toEqual([
      { action: 'subscribe', topics: ['alerts'] },
      { action: 'unsubscribe', topics: ['alerts'] },
    ]);
  });
});
