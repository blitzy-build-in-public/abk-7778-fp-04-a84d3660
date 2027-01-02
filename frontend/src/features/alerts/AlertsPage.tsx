/**
 * AlertsPage — the `/alerts` screen of the dashboard (plan 0.7.5 "Alerts",
 * plan 0.7.1 `features/alerts/*`, plan 0.7.3's alert endpoints, plan 0.4.5's
 * push-plus-poll delivery, plan 0.4.6's instance model).
 *
 * The route element `router.tsx` mounts for `/alerts`. It is the composing
 * screen of the alerts feature: it owns the queries, the view switch, the rule
 * table and the two dialog mount points, and delegates the instance queue to
 * `AlertTable`, the row controls to `AlertActions`, the rule form to
 * `RuleEditor` and the per-host form to `OverrideEditor`. Nothing those four
 * files do is re-implemented here.
 *
 * Decisions this file makes, each the plan's:
 *
 * - **One query per endpoint, owned here.** `useAlertRules()` returns the rules
 *   with their overrides, `useAlerts(filters)` the instance queue under the
 *   filters held below, and a single `useHosts()` the fleet list that the host
 *   filter, `AlertTable` and `OverrideEditor` all share — no child fetches the
 *   fleet again. The linked-alert selection adds one more `useAlerts` call, the
 *   unfiltered lookup that finds the row the URL names; its query key is the
 *   Active view's own default key, so it adds a second request only when that
 *   row is resolved and the History view also asks for `state=resolved`. Server
 *   state stays in TanStack Query (plan 0.14.1): this page holds only the view,
 *   the filters, which dialog is open and the one toast.
 * - **"Active" is the open queue and "History" the resolved history, over one
 *   query key.** `GET /api/v1/alerts` takes a single `state` parameter and
 *   matches it exactly over the four machine states (plan 0.7.3), so there is
 *   no `open` value to ask the API for: the Active view sends no `state` at all
 *   and keeps the open states (`pending`, `firing`, `acknowledged`, plan 0.4.6)
 *   client-side, while History asks the API for `resolved`. Both defaults sit
 *   in one constant so they cannot drift apart. Switching views rewrites
 *   `state` and keeps the host and window the operator already chose, and the
 *   Active view's State filter offers only the states it shows, so no filter on
 *   offer can be one the view would then hide. The chronological event timeline
 *   is `GET /api/v1/incidents` (plan 0.4.6) and belongs to the uptime screens;
 *   this page does not call it.
 * - **The screen lands on the instance an incident link names.** The incident
 *   timeline's "View alert #N" link carries `?alert=<id>` (`GET /incidents`
 *   returns `alert_id`, plan 0.7.3), and this screen is the reader of that
 *   parameter: a positive integer id selects that instance — the Active view
 *   when it is open, History when it is resolved — and the queue shows that row
 *   alone with a note naming it and a "Show all alerts" control that drops the
 *   parameter. An id the list does not hold is stated in place of the table
 *   rather than shown as an empty queue, and any view or filter change drops
 *   the selection so the whole view returns. A malformed or absent value
 *   selects nothing and the screen behaves exactly as it does without one. The
 *   row is looked up through the same `GET /api/v1/alerts` read and its view
 *   and default filter are derived from its state rather than written into
 *   state, so the screen follows the data in the same render and no effect has
 *   to catch up.
 * - **Push invalidates; this page reads no payload.** The page holds the
 *   `alerts` topic for its lifetime through `useStream`; the hook invalidates
 *   the `['alerts']` query root on `alert.state` and `alert.event` envelopes
 *   (plan 0.4.5). No envelope payload is read or stored here and no poll is
 *   added: the 30 s refetch inside `useAlerts` is the documented fallback.
 * - **The rules view answers "what is effective for each host".** `alert_rules`
 *   carries the global threshold and `alert_rule_overrides` may replace the
 *   threshold, breach count, target or enabled flag per host (plan 0.7.2), so
 *   the Effective column resolves every nullable override against its rule and
 *   says `inherits` for a row whose fields are all null.
 * - **The rules table chooses its columns from the room it has.** Below
 *   `WIDE_LAYOUT_MIN_WIDTH` measured card width the nine columns cannot fit
 *   and the `Table` primitive's scrollbar sits below the fold unmarked, so the
 *   table renders two columns — one cell carrying the rule's whole description
 *   and one carrying its actions — and the Edit, Override and role-reason
 *   controls stay on screen at 768 and 375 (plan 0.7.5: actions reachable).
 * - **Roles come from `RoleGate` and nowhere else** (plan 0.7.3, 0.7.5). Rules,
 *   instances and hosts are readable by every signed-in role; the New/Edit/
 *   Override controls sit inside `<RoleGate required="admin">` so a viewer reads
 *   why they are unavailable, and acknowledge/resolve/silence gate themselves
 *   inside `AlertActions` (`required="operator"`), which is why the actions
 *   column carries no second gate. Both dialogs mount inside the admin gate:
 *   neither editor renders a role check of its own.
 * - **Nothing is silently empty.** A failed read renders `StateMessage
 *   kind="error"` with a retry bound to the query's own `refetch`; an empty rule
 *   list and an empty queue are the primitives' own empty states rather than
 *   blank panels (plan 0.7.5, 0.14.1). The queue's own sentence names the view
 *   it is empty in and whether the operator's filters are applied, so an
 *   unfiltered queue never blames filters nobody chose (finding F42).
 * - **No secret passes through here.** The SMTP endpoint, its credentials and
 *   the Slack webhook are process environment on the backend (plan 0.4.7) and
 *   appear in no model this file reads; the Channels column shows the channel
 *   names and the recipient count, never an address.
 * - **The tab list and the view body are one tab/panel pair** (plan 0.6.5,
 *   finding CR2-F03). All three views render inside one `role="tabpanel"`
 *   element carrying `VIEW_PANEL_ID`: every tab points `aria-controls` at it
 *   and the panel names the selected view tab through `aria-labelledby`, so
 *   assistive technology can move from a tab to the view it switched to.
 *
 * Scope bounds follow plan 0.9.2: no escalation, on-call, grouping, inhibition,
 * maintenance-window, per-user preference, saved view, export or i18n control
 * exists on this screen, and the intro states nothing the product cannot do.
 *
 * Every colour, spacing and type value below comes from `theme.ts`
 * (plan 0.6.5). The controls are the `Tabs`, `Card`, `Table`, `Button`, `Toast`,
 * `StateMessage` and `StatusBadge` primitives and the two sibling dialogs; this
 * file writes no raw `<button>`, `<input>`, `<select>` or `<table>` and no
 * colour literal.
 */
import { useEffect, useState } from 'react';
import type { CSSProperties, ReactElement } from 'react';
import { useSearchParams } from 'react-router';

import type { AlertFilters } from '../../api/queries';
import { useAlertRules, useAlerts, useHosts } from '../../api/queries';
import type {
  AlertComparison,
  AlertMetric,
  AlertRule,
  AlertRuleOverride,
  AlertRuleWithOverrides,
  AlertState,
  AlertWithContext,
  HostSummary,
} from '../../api/types';
import { StatusBadge } from '../../components/ui/Badge';
import { Button } from '../../components/ui/Button';
import { Card } from '../../components/ui/Card';
import { StateMessage } from '../../components/ui/StateMessage';
import { Table } from '../../components/ui/Table';
import type { TableColumn } from '../../components/ui/Table';
import { Tabs, tabId } from '../../components/ui/Tabs';
import type { TabItem } from '../../components/ui/Tabs';
import { Toast } from '../../components/ui/Toast';
import type { ToastTone } from '../../components/ui/Toast';
import { useStream } from '../../hooks/useStream';
import { RoleGate } from '../auth/RoleGate';
import { colors, fonts, fontSizes, lineHeight, space } from '../../theme';
import { AlertActions } from './AlertActions';
import {
  AlertTable,
  alertSeverityTone,
  alertStateLabel,
  tableHeader,
  useWideLayout,
} from './AlertTable';
import type { AlertStateScope } from './AlertTable';
import { OverrideEditor } from './OverrideEditor';
import { RuleEditor } from './RuleEditor';

/* ============================================================================
 * Views and defaults
 * ========================================================================== */

/** The two views that read `GET /api/v1/alerts`; "Rules" reads the rule table instead. */
type InstanceView = 'active' | 'history';

/** The three views the tab list offers, in display order. */
type AlertsView = 'rules' | InstanceView;

/** The tab list: a local-state group, so no `to` and no per-view route. */
const VIEW_TAB_ITEMS: TabItem[] = [
  { value: 'rules', label: 'Rules' },
  { value: 'active', label: 'Active' },
  { value: 'history', label: 'History' },
];

/** The view the screen opens on, so an operator lands on the queue to work. */
const DEFAULT_VIEW: AlertsView = 'active';

/**
 * The states still open in the alert state machine (plan 0.4.6): an instance
 * the evaluator opened and nobody has resolved yet sits in the work queue.
 */
const OPEN_ALERT_STATES: readonly AlertState[] = ['pending', 'firing', 'acknowledged'];

/**
 * The default `state` filter of each instance view; `null` sends no `state`
 * parameter at all. One `GET /api/v1/alerts` query with one `state` parameter
 * serves both "Active" and "History", and the API matches that parameter
 * exactly over the four machine states (plan 0.7.3): there is no `open` value
 * to ask for, so the Active view requests every instance and keeps the open
 * states itself, while History asks the API for `resolved`. Keeping the pair in
 * one constant is what stops them drifting apart. Switching views sets the
 * incoming view's default and leaves the host and window selections untouched.
 */
const INSTANCE_VIEW_DEFAULT_STATE: Readonly<Record<InstanceView, AlertState | null>> = {
  active: null,
  history: 'resolved',
};

/**
 * The State filter the Active view offers: the open states only, with "All
 * open" as the option that sends no `state` parameter. A resolved instance
 * belongs to History, so the queue never offers a filter it would then hide.
 */
const ACTIVE_STATE_SCOPE: AlertStateScope = {
  states: OPEN_ALERT_STATES,
  anyLabel: 'All open',
};

/**
 * The filters the page mounts with: the Active view's default sends no `state`,
 * and no host or window is chosen.
 */
const INITIAL_FILTERS: AlertFilters = {};

/**
 * The filters the linked-alert lookup runs with: none at all. `GET
 * /api/v1/alerts` with no `state` returns every instance, open and resolved,
 * so the row the URL names is found whatever state it is in. The key is the one
 * the Active view uses by default, so an open linked instance adds no request
 * beyond the queue's own.
 */
const LINKED_LOOKUP_FILTERS: AlertFilters = {};

/** Narrows a `Tabs` callback value to a view this page renders. */
function isAlertsView(value: string): value is AlertsView {
  return value === 'rules' || value === 'active' || value === 'history';
}

/**
 * The filters with `state` dropped, leaving the object that was passed
 * untouched: the Active view asks for every state with the parameter absent, so
 * the key is removed rather than set to `undefined`.
 */
function withoutState(filters: AlertFilters): AlertFilters {
  const next: AlertFilters = { ...filters };
  delete next.state;
  return next;
}

/**
 * The filters with an instance view's default `state` applied — History asks
 * the API for `resolved`, the Active view drops the key — leaving the object
 * that was passed untouched. Both a tab switch and the linked alert's view use
 * it, so the two cannot drift apart.
 */
function withViewDefaultState(filters: AlertFilters, view: InstanceView): AlertFilters {
  const defaultState = INSTANCE_VIEW_DEFAULT_STATE[view];
  return defaultState === null ? withoutState(filters) : { ...filters, state: defaultState };
}

/**
 * The rows an instance view renders. History renders the query's rows as
 * returned, because it asked the API for the state it shows; the Active view
 * sends no `state` parameter (plan 0.7.3 has no `open` value) and keeps the
 * open states here, so a resolved instance never shows in the queue and a
 * window holding only resolved rows leaves the table's own empty state rather
 * than a fabricated row (plan 0.7.5).
 */
function viewAlertRows(view: InstanceView, rows: AlertWithContext[]): AlertWithContext[] {
  return view === 'history' ? rows : rows.filter((row) => row.instance.state !== 'resolved');
}

/* ============================================================================
 * Wording — copy, not design: every visual value is a `theme.ts` token below
 * ========================================================================== */

const PAGE_TITLE = 'Alerts';
const PAGE_INTRO = 'Thresholds evaluated against every agent report, and the instances they open.';
const VIEW_TAB_LIST_LABEL = 'Alert views';

/**
 * Id of the panel the view tabs control. The Rules card and the Active/History
 * alerts card replace each other inside this one `role="tabpanel"` element, so
 * every tab points `aria-controls` at the same id and the panel names the
 * selected view tab through `tabId(VIEW_PANEL_ID, activeView)`. One alerts screen
 * renders at a time, so the constant is unique in the document.
 */
const VIEW_PANEL_ID = 'fv-alerts-view-panel';

const RULES_CARD_TITLE = 'Alert rules';
const RULES_TABLE_CAPTION = 'Alert rules';
const ACTIVE_CARD_TITLE = 'Active alerts';
const HISTORY_CARD_TITLE = 'Resolved alerts';
const ALERTS_TABLE_CAPTION = 'Alert instances';

const NEW_RULE_LABEL = 'New rule';
const EDIT_RULE_LABEL = 'Edit';
const OVERRIDE_RULE_LABEL = 'Override';

const EMPTY_RULES_MESSAGE = 'No alert rules yet.';
const RULES_ERROR_FALLBACK = 'The alert rules could not be loaded.';
const ALERTS_ERROR_FALLBACK = 'The alerts could not be loaded.';

/**
 * The two stems of the empty-queue sentence: the Active view is the open work
 * queue and the History view is the resolved record, so one sentence cannot
 * name both (finding F42).
 */
const EMPTY_ACTIVE_ALERTS_STEM = 'No active alerts';
const EMPTY_RESOLVED_ALERTS_STEM = 'No resolved alerts';

/** Clause a stem takes when the operator narrowed the queue with a filter. */
const EMPTY_FILTERED_CLAUSE = ' match these filters.';

/** Terminator of an unfiltered empty sentence. */
const SENTENCE_END = '.';

/** Wrapper the state-named History stem is built in: "No firing alerts". */
const ALERTS_STEM_PREFIX = 'No ';
const ALERTS_STEM_SUFFIX = ' alerts';

/** Stem of a History queue the operator widened to every state: "No alerts". */
const EMPTY_ANY_STATE_ALERTS_STEM = `${ALERTS_STEM_PREFIX}alerts`;

/**
 * True when the operator has narrowed the queue with a filter of their own. The
 * view's own default `state` is not one: History always asks the API for
 * `resolved`, so that default alone must leave the sentence unfiltered, while a
 * state other than the view's default is the operator's choice. A host or a
 * window is always the operator's.
 */
function hasQueueFilter(view: InstanceView, filters: AlertFilters): boolean {
  return (
    filters.host_id !== undefined ||
    filters.from !== undefined ||
    filters.to !== undefined ||
    (filters.state !== undefined && filters.state !== INSTANCE_VIEW_DEFAULT_STATE[view])
  );
}

/**
 * The stem the empty sentence starts from. The view's own stem names what that
 * view holds — "No active alerts" for the open queue, "No resolved alerts" for
 * the History default. Because History's State filter also offers the other
 * three states, a History queue narrowed to one of them holds none of those
 * resolved alerts any more, so the stem names the state asked for instead:
 * "No firing alerts". Widened to every state ("All states") it names the whole
 * alert set: "No alerts".
 */
function alertsQueueStem(view: InstanceView, filters: AlertFilters): string {
  if (view === 'history') {
    if (filters.state === undefined) {
      return EMPTY_ANY_STATE_ALERTS_STEM;
    }
    if (filters.state !== INSTANCE_VIEW_DEFAULT_STATE[view]) {
      return `${ALERTS_STEM_PREFIX}${alertStateLabel(filters.state).toLowerCase()}${ALERTS_STEM_SUFFIX}`;
    }
  }
  return view === 'active' ? EMPTY_ACTIVE_ALERTS_STEM : EMPTY_RESOLVED_ALERTS_STEM;
}

/**
 * The sentence an empty queue shows: the view's own stem — "No active alerts"
 * or "No resolved alerts", or the state the History queue was narrowed to —
 * with the filter clause only when the operator narrowed the queue. An
 * unfiltered empty queue says there are none, and a filtered one says the
 * filters are why nothing matches (finding F42).
 */
function alertsEmptyMessage(view: InstanceView, filters: AlertFilters): string {
  const stem = alertsQueueStem(view, filters);
  return hasQueueFilter(view, filters)
    ? `${stem}${EMPTY_FILTERED_CLAUSE}`
    : `${stem}${SENTENCE_END}`;
}

/**
 * The query parameter the incident timeline's "View alert #N" link carries:
 * `IncidentTimeline` builds `/alerts?alert=<id>` from `Incident['alert_id']`
 * (plan 0.7.3), and this screen is its reader.
 */
const LINKED_ALERT_PARAM = 'alert';

/** Control that drops the linked-alert selection and returns to the whole view. */
const SHOW_ALL_ALERTS_LABEL = 'Show all alerts';

/** The only shape a usable linked alert id takes: digits, with no sign or decimal part. */
const LINKED_ALERT_ID_PATTERN = /^[0-9]+$/;

/**
 * The alert id the URL names, or `null` when it names none this screen can
 * select: the parameter absent, a value that is not digits, or a number that
 * is not a positive safe integer (`0`, a negative id, an id beyond
 * `Number.MAX_SAFE_INTEGER`). A `null` leaves the screen exactly as it is
 * without the parameter.
 */
function parseLinkedAlertId(raw: string | null): number | null {
  if (raw === null) {
    return null;
  }
  const digits = raw.trim();
  if (!LINKED_ALERT_ID_PATTERN.test(digits)) {
    return null;
  }
  const id = Number(digits);
  return Number.isSafeInteger(id) && id > 0 ? id : null;
}

/** The note above the queue while it is narrowed to the instance the URL named. */
function linkedAlertNote(id: number): string {
  return `Showing alert #${id}.`;
}

/**
 * What the instance card says when the URL names an id the alert list does not
 * hold: a sentence, not an empty table that would read as "no alerts at all".
 */
function linkedAlertMissing(id: number): string {
  return `Alert #${id} is not in the alert list.`;
}

const COLUMN_HEADERS = {
  name: 'Name',
  condition: 'Condition',
  effective: 'Effective per host',
  breaches: 'Breaches',
  severity: 'Severity',
  channels: 'Channels',
  repeat: 'Repeat',
  status: 'Status',
  actions: 'Actions',
} as const;

/**
 * Why the Breaches column exists at all (plan 0.4.6): a rule fires only after
 * this many consecutive breaching evaluations, and an evaluation happens once
 * per report, so two breaches at the default 30 s interval is about a minute.
 */
const BREACHES_HINT =
  'Consecutive breaching reports before the rule fires; at the 30 s report cadence, 2 breaches is about 60 s.';

/** The rule-level and override-level status words (plan 0.7.2 `enabled`). */
const ENABLED_LABEL = 'enabled';
const DISABLED_LABEL = 'disabled';

/** A value a rule or an override does not carry, rendered as reported and not as a zero. */
const EM_DASH = '—';
const NO_CHANNELS_LABEL = 'none';
const NO_TARGET_LABEL = 'no target';
const INHERITS_LABEL = 'inherits';
const ALL_HOSTS_LABEL = 'all hosts';

/** Suffix that marks a systemd unit rather than a bare process name (plan 0.4.6). */
const UNIT_SUFFIX = '.service';

/** Separator between the global value and each per-host override in the Effective column. */
const EFFECTIVE_SEPARATOR = '·';

/* ============================================================================
 * Unit conversions — not design values
 * ========================================================================== */

const SECONDS_PER_MINUTE = 60;
const SECONDS_PER_HOUR = 3_600;
const SECONDS_PER_DAY = 86_400;

/** Binary scale, matching the queue's observed-value formatter (plan 0.4.2). */
const BINARY_UNITS = ['B', 'KiB', 'MiB', 'GiB', 'TiB'] as const;
const BINARY_STEP = 1024;

/* ============================================================================
 * Formatting
 * ========================================================================== */

/** One entry per `AlertMetric`; a new metric is a compile error until it is named. */
const METRIC_LABELS: Readonly<Record<AlertMetric, string>> = {
  'cpu.usage_total': 'CPU total',
  'mem.used_percent': 'Memory',
  'disk.used_percent': 'Disk',
  'process.present': 'Process',
};

/** The comparison as the Condition column writes it (plan 0.4.6). */
function comparisonSymbol(comparison: AlertComparison): string {
  switch (comparison) {
    case 'gt':
      return '>';
    case 'lt':
      return '<';
    case 'absent':
      return 'absent';
    default: {
      const exhaustiveCheck: never = comparison;
      return exhaustiveCheck;
    }
  }
}

/** A byte count on the binary scale: `0 B`, `1.5 KiB`, `1.0 GiB`. */
function formatBinaryScale(value: number): string {
  const sign = value < 0 ? '-' : '';
  let magnitude = Math.abs(value);
  let unitIndex = 0;
  while (magnitude >= BINARY_STEP && unitIndex < BINARY_UNITS.length - 1) {
    magnitude /= BINARY_STEP;
    unitIndex += 1;
  }
  const unit: string = BINARY_UNITS[unitIndex] ?? 'B';
  const digits = unitIndex === 0 ? magnitude.toFixed(0) : magnitude.toFixed(1);
  return `${sign}${digits} ${unit}`;
}

/**
 * A quantity in the rule's own unit: `90 %` for a percentage metric, the binary
 * scale for `bytes`, and the number alone for an `absent` rule's empty unit. An
 * unrecognised unit is appended rather than dropped, and a missing value is an
 * em dash rather than a fabricated zero.
 */
function formatQuantity(value: number | null, unit: string): string {
  if (value === null || !Number.isFinite(value)) {
    return EM_DASH;
  }
  const trimmedUnit = unit.trim();
  if (trimmedUnit === '%') {
    return `${String(value)} %`;
  }
  if (trimmedUnit === 'bytes') {
    return formatBinaryScale(value);
  }
  if (trimmedUnit === '') {
    return String(value);
  }
  return `${String(value)} ${trimmedUnit}`;
}

/**
 * A duration as at most two of the largest units: `45s`, `1m`, `1m 30s`, `1h`,
 * `1h 30m`, `1d`. The wording matches the queue's compact ages, so the screen
 * reads a duration one way.
 */
function formatDurationSeconds(seconds: number): string {
  if (!Number.isFinite(seconds) || seconds <= 0) {
    return '0s';
  }
  const total = Math.round(seconds);
  if (total < SECONDS_PER_MINUTE) {
    return `${total}s`;
  }
  if (total < SECONDS_PER_HOUR) {
    const minutes = Math.floor(total / SECONDS_PER_MINUTE);
    const rest = total % SECONDS_PER_MINUTE;
    return rest === 0 ? `${minutes}m` : `${minutes}m ${rest}s`;
  }
  if (total < SECONDS_PER_DAY) {
    const hours = Math.floor(total / SECONDS_PER_HOUR);
    const rest = Math.floor((total % SECONDS_PER_HOUR) / SECONDS_PER_MINUTE);
    return rest === 0 ? `${hours}h` : `${hours}h ${rest}m`;
  }
  const days = Math.floor(total / SECONDS_PER_DAY);
  const restHours = Math.floor((total % SECONDS_PER_DAY) / SECONDS_PER_HOUR);
  return restHours === 0 ? `${days}d` : `${days}d ${restHours}h`;
}

/** A breach count with its unit: `1 breach`, `3 breaches`. */
function formatBreachCount(count: number): string {
  return `${count} ${count === 1 ? 'breach' : 'breaches'}`;
}

/**
 * A rule-level target by its kind, which the metric decides (plan 0.4.6): a
 * disk rule's target is the mount path the evaluator derives per filesystem, a
 * process rule's is a systemd unit when it ends `.service` and a process name
 * otherwise, and any other metric's is shown as the API returned it. Same
 * vocabulary `AlertTable` uses for an instance's target, so the rule table and
 * the queue word one value alike.
 */
function describeTarget(metric: AlertMetric, target: string): string {
  switch (metric) {
    case 'disk.used_percent':
      return `mount ${target}`;
    case 'process.present':
      return target.endsWith(UNIT_SUFFIX) ? `unit ${target}` : `process ${target}`;
    default:
      return target;
  }
}

/**
 * The rule's condition as one readable sentence: `CPU total > 90 %`,
 * `Disk > 85 %`, `Process absent · unit nginx.service`. An `absent` rule
 * compares presence, so it carries no number; its target names what must be
 * running.
 */
function describeCondition(rule: AlertRule): string {
  const label = METRIC_LABELS[rule.metric];
  const target = rule.target.trim();
  if (rule.comparison === 'absent') {
    const base = `${label} absent`;
    return target === ''
      ? base
      : `${base} ${EFFECTIVE_SEPARATOR} ${describeTarget(rule.metric, target)}`;
  }
  const base = `${label} ${comparisonSymbol(rule.comparison)} ${formatQuantity(rule.threshold, rule.unit)}`;
  return target === ''
    ? base
    : `${base} ${EFFECTIVE_SEPARATOR} ${describeTarget(rule.metric, target)}`;
}

/**
 * What the rule itself applies to every host: an `absent` rule's target, or a
 * threshold and the target the rule carries beside it. `alert_rules.target` is
 * empty for a metric rule by convention, but the API accepts one (a disk rule's
 * mount path) and the column must show it rather than drop it. A host's own
 * parts are comma-separated (`describeOverride` below), so a target travels
 * with the value it qualifies the same way here.
 */
function describeGlobalValue(rule: AlertRule): string {
  const target = rule.target.trim();
  if (rule.comparison === 'absent') {
    return target === '' ? EM_DASH : describeTarget(rule.metric, target);
  }
  const quantity = formatQuantity(rule.threshold, rule.unit);
  return target === '' ? quantity : `${quantity}, ${describeTarget(rule.metric, target)}`;
}

/**
 * One host's override, resolved against its rule (plan 0.7.2): every nullable
 * column that the override actually sets is named with its value, and an
 * override whose fields are all null is an inherit row — never printed raw as
 * `null`, and never mistaken for a threshold of zero.
 */
function describeOverride(rule: AlertRule, override: AlertRuleOverride, hostName: string): string {
  const parts: string[] = [];
  if (override.threshold !== null) {
    parts.push(formatQuantity(override.threshold, rule.unit));
  }
  if (override.consecutive_breaches !== null) {
    parts.push(formatBreachCount(override.consecutive_breaches));
  }
  if (override.target !== null) {
    const target = override.target.trim();
    parts.push(target === '' ? NO_TARGET_LABEL : describeTarget(rule.metric, target));
  }
  if (override.enabled !== null) {
    parts.push(override.enabled ? ENABLED_LABEL : DISABLED_LABEL);
  }
  if (parts.length === 0) {
    return `${hostName} ${INHERITS_LABEL}`;
  }
  return `${hostName} ${parts.join(', ')}`;
}

/**
 * The Effective per host cell: the global value then every override, e.g.
 * `all hosts 90 % · sim-host-a 95 % · sim-host-b 3 breaches`. A host id the
 * fleet list cannot name is shown verbatim rather than dropped, so an override
 * for a removed host is still visible.
 */
function describeEffective(
  entry: AlertRuleWithOverrides,
  hostNameFor: (hostId: string) => string,
): string {
  const parts = [`${ALL_HOSTS_LABEL} ${describeGlobalValue(entry.rule)}`];
  for (const override of entry.overrides) {
    parts.push(describeOverride(entry.rule, override, hostNameFor(override.host_id)));
  }
  return parts.join(` ${EFFECTIVE_SEPARATOR} `);
}

/**
 * The Channels cell: the channel names, and for email the recipient count only.
 * Recipient addresses never appear in the table (plan 0.4.7: no secret or
 * address is rendered here), and a rule with no channel says `none`.
 *
 * The count is read from whichever shape the API answered with: an admin
 * receives the recipient list and counts it, while a caller below admin receives
 * the count itself, because the addresses are withheld from that caller.
 */
function describeChannels(rule: AlertRule): string {
  if (rule.channels.length === 0) {
    return NO_CHANNELS_LABEL;
  }
  const config = rule.channel_config;
  const recipients =
    config === null
      ? 0
      : 'recipients' in config
        ? config.recipients.length
        : config.recipient_count;
  return rule.channels
    .map((channel) =>
      channel === 'email'
        ? `email → ${recipients} ${recipients === 1 ? 'recipient' : 'recipients'}`
        : channel,
    )
    .join(', ');
}

/**
 * The sentence a failed read shows: the server's own message when it sent one,
 * the caller's fallback otherwise, so an error state never renders an empty
 * box. `null` means the query has not failed.
 */
function messageOf(error: unknown, fallback: string): string | null {
  if (error === null || error === undefined) {
    return null;
  }
  if (error instanceof Error && error.message.trim() !== '') {
    return error.message;
  }
  return fallback;
}

/** A host id to its display name, from the page's single `useHosts()` result. */
function hostNameIndex(hosts: readonly HostSummary[]): ReadonlyMap<string, string> {
  const names = new Map<string, string>();
  for (const host of hosts) {
    names.set(host.id, host.name);
  }
  return names;
}

/** The `{id, name}` option list `AlertTable` and `OverrideEditor` both take. */
function hostOptionsFrom(hosts: readonly HostSummary[]): { id: string; name: string }[] {
  return hosts.map((host) => ({ id: host.id, name: host.name }));
}

/* ============================================================================
 * Rule table columns
 * ========================================================================== */

/**
 * Column widths of the full rules layout, as percentages of the table: the
 * caller's geometry, forwarded verbatim by `Table` to the header and body
 * cells. They sum to 100 so the nine columns fill the row.
 */
const RULE_COLUMN_WIDTHS = {
  name: '12%',
  condition: '14%',
  effective: '22%',
  breaches: '7%',
  severity: '8%',
  channels: '12%',
  repeat: '6%',
  status: '7%',
  actions: '12%',
} as const;

/**
 * Column widths of the compact rules layout: one cell carries the rule's whole
 * description and one carries the actions, so Edit and Override stay on screen
 * however narrow the container is. Geometry like the full widths above.
 */
const COMPACT_RULE_COLUMN_WIDTHS = {
  rule: '76%',
  actions: '24%',
} as const;

/** Header of the compact layout's single description column. */
const COMPACT_RULE_HEADER = 'Rule';

/**
 * The Edit and Override pair, gated per row by `RoleGate`: a viewer reads the
 * reason RoleGate renders instead of facing controls they cannot use (plan
 * 0.7.3, 0.7.5). Both layouts share it, so a rule offers the same controls in
 * either one.
 */
function renderRuleActions(
  entry: AlertRuleWithOverrides,
  onEdit: (rule: AlertRule) => void,
  onOverride: (entry: AlertRuleWithOverrides) => void,
): ReactElement {
  return (
    <RoleGate required="admin">
      <span style={ROW_ACTIONS_STYLE}>
        <Button
          variant="secondary"
          size="sm"
          onClick={() => {
            onEdit(entry.rule);
          }}
          aria-label={`${EDIT_RULE_LABEL} ${entry.rule.name}`}
        >
          {EDIT_RULE_LABEL}
        </Button>
        <Button
          variant="secondary"
          size="sm"
          onClick={() => {
            onOverride(entry);
          }}
          aria-label={`${OVERRIDE_RULE_LABEL} ${entry.rule.name}`}
        >
          {OVERRIDE_RULE_LABEL}
        </Button>
      </span>
    </RoleGate>
  );
}

/**
 * The rules table's full columns (plan 0.7.5 "rules with effective thresholds
 * per host"). The action column is the only gated one and carries its own
 * `<RoleGate required="admin">` per row, through `renderRuleActions`.
 */
function buildRuleColumns(
  hostNameFor: (hostId: string) => string,
  onEdit: (rule: AlertRule) => void,
  onOverride: (entry: AlertRuleWithOverrides) => void,
): TableColumn<AlertRuleWithOverrides>[] {
  return [
    {
      key: 'name',
      header: tableHeader(COLUMN_HEADERS.name),
      width: RULE_COLUMN_WIDTHS.name,
      render: (entry) => entry.rule.name,
    },
    {
      key: 'condition',
      header: tableHeader(COLUMN_HEADERS.condition),
      width: RULE_COLUMN_WIDTHS.condition,
      render: (entry) => describeCondition(entry.rule),
    },
    {
      key: 'effective',
      header: tableHeader(COLUMN_HEADERS.effective),
      width: RULE_COLUMN_WIDTHS.effective,
      render: (entry) => describeEffective(entry, hostNameFor),
    },
    {
      key: 'breaches',
      header: tableHeader(COLUMN_HEADERS.breaches, BREACHES_HINT),
      align: 'right',
      width: RULE_COLUMN_WIDTHS.breaches,
      render: (entry) => (
        <span style={NUMERIC_STYLE} title={BREACHES_HINT}>
          {entry.rule.consecutive_breaches}
        </span>
      ),
    },
    {
      key: 'severity',
      header: tableHeader(COLUMN_HEADERS.severity),
      width: RULE_COLUMN_WIDTHS.severity,
      // Colour here means severity and nothing else (plan 0.7.5); the tone map
      // is the queue's own `alertSeverityTone`, so one rule and its instances
      // can never disagree about what a critical rule looks like.
      render: (entry) => (
        <StatusBadge tone={alertSeverityTone(entry.rule.severity)} label={entry.rule.severity} />
      ),
    },
    {
      key: 'channels',
      header: tableHeader(COLUMN_HEADERS.channels),
      width: RULE_COLUMN_WIDTHS.channels,
      render: (entry) => describeChannels(entry.rule),
    },
    {
      key: 'repeat',
      header: tableHeader(COLUMN_HEADERS.repeat),
      align: 'right',
      width: RULE_COLUMN_WIDTHS.repeat,
      render: (entry) => (
        <span style={NUMERIC_STYLE}>{formatDurationSeconds(entry.rule.repeat_interval_seconds)}</span>
      ),
    },
    {
      key: 'status',
      header: tableHeader(COLUMN_HEADERS.status),
      width: RULE_COLUMN_WIDTHS.status,
      render: (entry) => (
        <StatusBadge
          tone={entry.rule.enabled ? 'up' : 'neutral'}
          label={entry.rule.enabled ? ENABLED_LABEL : DISABLED_LABEL}
        />
      ),
    },
    {
      key: 'actions',
      header: tableHeader(COLUMN_HEADERS.actions),
      width: RULE_COLUMN_WIDTHS.actions,
      render: (entry) => renderRuleActions(entry, onEdit, onOverride),
    },
  ];
}

/**
 * The rules table's compact columns: below `WIDE_LAYOUT_MIN_WIDTH` the nine
 * columns cannot fit the card, and the table's horizontal scrollbar sits below
 * the fold where nothing points to it, so one cell carries the rule's whole
 * description — name, condition, effective value per host, its badges, and one
 * meta line of breaches, repeat and channels — and the actions sit beside it
 * where they stay on screen. What each part says is unchanged: the same
 * formatters word both layouts.
 */
function buildCompactRuleColumns(
  hostNameFor: (hostId: string) => string,
  onEdit: (rule: AlertRule) => void,
  onOverride: (entry: AlertRuleWithOverrides) => void,
): TableColumn<AlertRuleWithOverrides>[] {
  return [
    {
      key: 'rule',
      header: tableHeader(COMPACT_RULE_HEADER),
      width: COMPACT_RULE_COLUMN_WIDTHS.rule,
      render: (entry) => (
        <span style={COMPACT_RULE_CELL_STYLE}>
          <span style={COMPACT_RULE_NAME_STYLE}>{entry.rule.name}</span>
          <span style={COMPACT_TEXT_STYLE}>{describeCondition(entry.rule)}</span>
          <span style={COMPACT_MUTED_TEXT_STYLE}>{describeEffective(entry, hostNameFor)}</span>
          <span style={RULE_BADGE_ROW_STYLE}>
            <StatusBadge
              tone={alertSeverityTone(entry.rule.severity)}
              label={entry.rule.severity}
            />
            <StatusBadge
              tone={entry.rule.enabled ? 'up' : 'neutral'}
              label={entry.rule.enabled ? ENABLED_LABEL : DISABLED_LABEL}
            />
          </span>
          <span style={COMPACT_MUTED_TEXT_STYLE}>
            {`${formatBreachCount(entry.rule.consecutive_breaches)} ${EFFECTIVE_SEPARATOR} ${formatDurationSeconds(entry.rule.repeat_interval_seconds)} ${EFFECTIVE_SEPARATOR} ${describeChannels(entry.rule)}`}
          </span>
        </span>
      ),
    },
    {
      key: 'actions',
      header: tableHeader(COLUMN_HEADERS.actions),
      width: COMPACT_RULE_COLUMN_WIDTHS.actions,
      render: (entry) => renderRuleActions(entry, onEdit, onOverride),
    },
  ];
}

/* ============================================================================
 * Styles — `theme.ts` tokens only (plan 0.6.5)
 * ========================================================================== */

const PAGE_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[4],
  minWidth: 0,
  color: colors.text,
  fontFamily: fonts.body,
};

const HEADER_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[1],
  minWidth: 0,
};

const TITLE_STYLE: CSSProperties = {
  margin: 0,
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.xl,
  lineHeight: lineHeight.tight,
  overflowWrap: 'break-word',
};

const INTRO_STYLE: CSSProperties = {
  margin: 0,
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  overflowWrap: 'break-word',
};

/**
/**
 * The view panel below the tabs. It lays the active view's card out exactly as
 * the page laid it out before the panel existed — a column flex item, full
 * width, free to shrink inside the page — so the `role="tabpanel"`
 * association changes nothing on screen.
 */
const PANEL_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  minWidth: 0,
};

/**
 * The sentence naming the instance the URL selected: the muted body text the
 * page intro uses, so the note reads as an annotation on the queue beneath it
 * rather than as a second heading.
 */
const LINKED_BANNER_STYLE: CSSProperties = {
  margin: 0,
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  overflowWrap: 'break-word',
};

/**
 * Body wrapper of the two instance views. It repeats `AlertTable`'s own
 * container rhythm (`space[3]` between its filters and its table) so the
 * linked-alert note sits above the queue at the spacing the table already uses
 * between its children, and it is no scroll container: the `Table` primitive
 * stays the only scroll region.
 */
const INSTANCE_BODY_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[3],
  minWidth: 0,
};

/** Digits that do not shift the layout as they change: the breach count and the repeat interval. */
const NUMERIC_STYLE: CSSProperties = {
  fontFamily: fonts.mono,
  fontVariantNumeric: 'tabular-nums',
  whiteSpace: 'nowrap',
};

/** Edit and Override share one row and wrap when the column is too narrow for both. */
const ROW_ACTIONS_STYLE: CSSProperties = {
  display: 'inline-flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  gap: space[2],
  minWidth: 0,
};

/**
 * The box the rules table is measured from: a plain block that adds no
 * scrolling of its own — the `Table` primitive stays the only scroll region —
 * and lets a narrow card shrink it.
 */
const MEASURED_TABLE_STYLE: CSSProperties = {
  minWidth: 0,
};

/** The compact rule cell: the rule's whole description stacks in one column. */
const COMPACT_RULE_CELL_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[1],
  minWidth: 0,
};

/**
 * Compact rule text breaks anywhere: the cell shares a narrow table with the
 * actions column, so a long unbroken rule name or host name must not set the
 * column's minimum width.
 */
const COMPACT_RULE_NAME_STYLE: CSSProperties = {
  color: colors.text,
  overflowWrap: 'anywhere',
};

const COMPACT_TEXT_STYLE: CSSProperties = {
  color: colors.text,
  overflowWrap: 'anywhere',
};

/** The compact rule's effective value and meta line: muted secondary text. */
const COMPACT_MUTED_TEXT_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.normal,
  overflowWrap: 'anywhere',
};

/** The compact rule's badges wrap rather than widen their column. */
const RULE_BADGE_ROW_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  gap: space[2],
  minWidth: 0,
};

/* ============================================================================
 * Local state shapes
 * ========================================================================== */

/** Which rule the rule editor is open for; `rule: null` opens it in create mode. */
interface RuleDialogState {
  readonly rule: AlertRule | null;
}

/** The page's single toast: `Toast` has no provider (plan 0.6.2), so the screen renders it. */
interface ToastState {
  readonly tone: ToastTone;
  readonly message: string;
}

/* ============================================================================
 * AlertsPage
 * ========================================================================== */

/**
 * The `/alerts` route: the three views over one rule query and the instance
 * queue's query — plus the unfiltered lookup that finds the alert the URL
 * names — the two admin-gated dialogs and the single toast. Takes no props —
 * the router mounts it as the route element — and reads every role decision
 * through `RoleGate`. It also consumes the `alert` query parameter the incident
 * timeline's "View alert #N" link carries: the named instance is landed on —
 * Active when it is open, History when it is resolved — shown alone with a note
 * and a "Show all alerts" control, reported as absent when the list does not
 * hold it, and dropped from the selection by any view or filter change. A value
 * that is not a positive integer id selects nothing.
 */
export function AlertsPage(): ReactElement {
  const [view, setView] = useState<AlertsView>(DEFAULT_VIEW);
  const [filters, setFilters] = useState<AlertFilters>(INITIAL_FILTERS);
  const [ruleDialog, setRuleDialog] = useState<RuleDialogState | null>(null);
  const [overrideDialog, setOverrideDialog] = useState<AlertRuleWithOverrides | null>(null);
  const [toast, setToast] = useState<ToastState | null>(null);

  /*
   * The link contract with the uptime screen: `IncidentTimeline` builds
   * `/alerts?alert=<id>` with `Link`, and this screen is the only reader of
   * that parameter. A value that is not a positive integer id selects nothing,
   * so a hand-edited or truncated URL leaves the queue exactly as it is without
   * the parameter.
   */
  const [searchParams, setSearchParams] = useSearchParams();
  const linkedAlertId = parseLinkedAlertId(searchParams.get(LINKED_ALERT_PARAM));

  const rulesQuery = useAlertRules();

  /*
   * The instance the URL names, looked up in the unfiltered list: `GET
   * /api/v1/alerts` with no `state` returns every instance, open and resolved,
   * so the linked row is found whatever state it is in, through the one
   * instance endpoint the screen already calls. The lookup runs only while the
   * URL names an alert, and its key is the Active view's own default key, so an
   * open linked instance costs no request beyond the queue's.
   */
  const linkedLookupQuery = useAlerts(LINKED_LOOKUP_FILTERS, {
    enabled: linkedAlertId !== null,
  });
  const linkedRow =
    linkedAlertId === null
      ? undefined
      : linkedLookupQuery.data?.find((row) => row.instance.id === linkedAlertId);

  /*
   * The view the screen shows and the filters its query runs under. A linked
   * instance decides the view: an open one (`pending`, `firing` or
   * `acknowledged`, plan 0.4.6) is an Active-view row and a resolved one belongs
   * to History; without a linked row the operator's own view stands. Both are
   * derived from the row rather than written into state, so the view follows
   * the data in the same render, nothing has to catch up in an effect, and a
   * refetch cannot loop. While the derived view differs from the operator's,
   * the query runs under that view's default `state` filter — History asks for
   * `resolved` — exactly as a tab switch would set it.
   */
  const linkedView: InstanceView | null =
    linkedRow === undefined
      ? null
      : linkedRow.instance.state === 'resolved'
        ? 'history'
        : 'active';
  const activeView: AlertsView = linkedView ?? view;
  const effectiveFilters: AlertFilters =
    linkedView !== null && linkedView !== view
      ? withViewDefaultState(filters, linkedView)
      : filters;

  const alertsQuery = useAlerts(effectiveFilters);
  const hostsQuery = useHosts();

  /*
   * The `alerts` topic for the lifetime of the screen. The stream hook only
   * invalidates the `['alerts']` query root on an `alert.state` or
   * `alert.event` envelope (plan 0.4.5): no payload reaches this component, and
   * the 30 s refetch inside `useAlerts` remains the fallback when the socket is
   * down. The cleanup releases exactly the reference this effect took.
   */
  const { subscribe, unsubscribe } = useStream();
  useEffect(() => {
    subscribe(['alerts']);
    return () => {
      unsubscribe(['alerts']);
    };
  }, [subscribe, unsubscribe]);

  const hosts = hostsQuery.data ?? [];
  const hostOptions = hostOptionsFrom(hosts);
  const hostNames = hostNameIndex(hosts);
  const hostNameFor = (hostId: string): string => hostNames.get(hostId) ?? hostId;

  const rulesError = messageOf(rulesQuery.error, RULES_ERROR_FALLBACK);
  // Either instance read failing fails the card: the queue's own read, or the
  // lookup that decides which row the URL names.
  const alertsError = messageOf(
    alertsQuery.error ?? linkedLookupQuery.error,
    ALERTS_ERROR_FALLBACK,
  );

  const showToast = (message: string, tone: ToastTone): void => {
    setToast({ tone, message });
  };

  const retryRules = (): void => {
    void rulesQuery.refetch();
  };

  const retryAlerts = (): void => {
    void alertsQuery.refetch();
    if (linkedAlertId !== null) {
      void linkedLookupQuery.refetch();
    }
  };

  /*
   * Dropping the linked-alert selection rewrites the URL in place: `replace` so
   * Back returns to where the operator came from (the incident timeline, say)
   * instead of stepping through the queue's own selection states, and the
   * functional updater so the deletion is applied to the parameters in force
   * when the update runs rather than to the ones this render read.
   */
  const clearLinkedAlert = (): void => {
    setSearchParams(
      (current) => {
        const next = new URLSearchParams(current);
        next.delete(LINKED_ALERT_PARAM);
        return next;
      },
      { replace: true },
    );
  };

  /*
   * Leaving a linked selection keeps the operator in the view the linked
   * instance opened: a resolved instance widens into the whole resolved history
   * rather than jumping to the open queue, so that view and its default `state`
   * filter are committed to state before the URL parameter goes.
   */
  const showAllAlerts = (): void => {
    if (linkedView !== null && linkedView !== view) {
      setView(linkedView);
      setFilters(effectiveFilters);
    }
    clearLinkedAlert();
  };

  /*
   * Switching views sets the incoming view's default `state` filter and keeps
   * the host and window the operator already chose: History asks the API for
   * `resolved`, while the Active view drops the key so the request carries no
   * `state` at all. The Rules view reads a different query, so it leaves the
   * filters alone for the return trip. Any view change drops the linked-alert
   * selection: the selection belongs to the view it landed on, and an operator
   * who leaves that view has asked for the whole one.
   */
  const handleViewChange = (value: string): void => {
    if (!isAlertsView(value)) {
      return;
    }
    if (linkedAlertId !== null) {
      clearLinkedAlert();
    }
    setView(value);
    if (value === 'rules') {
      return;
    }
    setFilters((current) => withViewDefaultState(current, value));
  };

  /*
   * A filter change is the operator asking for a different slice of the queue,
   * so it drops the linked-alert selection before applying the new filters: a
   * single row kept on screen under filters the operator just changed would
   * answer a different question than the one asked. The view the linked
   * instance opened stays, so a filter chosen in the resolved history is read
   * in the resolved history rather than in the queue the state would hide.
   */
  const handleFiltersChange = (next: AlertFilters): void => {
    if (linkedAlertId !== null) {
      if (linkedView !== null && linkedView !== view) {
        setView(linkedView);
      }
      clearLinkedAlert();
    }
    setFilters(next);
  };

  const openCreateRule = (): void => {
    setRuleDialog({ rule: null });
  };

  const openEditRule = (rule: AlertRule): void => {
    setRuleDialog({ rule });
  };

  const closeRuleDialog = (): void => {
    setRuleDialog(null);
  };

  const handleRuleSaved = (rule: AlertRule): void => {
    setRuleDialog(null);
    showToast(`Rule “${rule.name}” saved`, 'success');
  };

  const openOverrideEditor = (entry: AlertRuleWithOverrides): void => {
    setOverrideDialog(entry);
  };

  const closeOverrideEditor = (): void => {
    setOverrideDialog(null);
  };

  const handleOverrideSaved = (message: string): void => {
    setOverrideDialog(null);
    showToast(message, 'success');
  };

  /*
   * The queue's action column. `AlertActions` gates itself with
   * `required="operator"`, so no second gate is added here; `onResult` routes
   * each outcome to this page's single toast rather than a toast inside every
   * row.
   */
  const renderAlertActions = (row: AlertWithContext): ReactElement => (
    <AlertActions alert={row} onResult={showToast} />
  );

  const { measureRef: rulesMeasureRef, wide: rulesWide } = useWideLayout();
  const ruleColumns = rulesWide
    ? buildRuleColumns(hostNameFor, openEditRule, openOverrideEditor)
    : buildCompactRuleColumns(hostNameFor, openEditRule, openOverrideEditor);

  /*
   * What the instance views show for the URL's selection. The missing sentence
   * is produced only once the lookup has settled: a row that has not arrived
   * yet is loading, and a failed read keeps the table's own error surface with
   * its retry rather than claiming the id is not in the list.
   */
  const linkedMissingMessage =
    linkedAlertId !== null &&
    linkedRow === undefined &&
    !linkedLookupQuery.isLoading &&
    alertsError === null
      ? linkedAlertMissing(linkedAlertId)
      : null;

  const linkedBanner =
    linkedAlertId !== null && linkedRow !== undefined ? (
      <p style={LINKED_BANNER_STYLE}>{linkedAlertNote(linkedAlertId)}</p>
    ) : null;

  return (
    <>
      <div style={PAGE_STYLE}>
        <header style={HEADER_STYLE}>
          <h1 style={TITLE_STYLE}>{PAGE_TITLE}</h1>
          <p style={INTRO_STYLE}>{PAGE_INTRO}</p>
        </header>

        <Tabs
          items={VIEW_TAB_ITEMS}
          value={activeView}
          onChange={handleViewChange}
          aria-label={VIEW_TAB_LIST_LABEL}
          panelId={VIEW_PANEL_ID}
        />

        {/* The view the selected tab controls: one panel over all three views,
            named by whichever tab is selected, so a screen reader can move
            between the tab list and the view it shows. */}
        <div
          role="tabpanel"
          id={VIEW_PANEL_ID}
          aria-labelledby={tabId(VIEW_PANEL_ID, activeView)}
          style={PANEL_STYLE}
        >
          {activeView === 'rules' ? (
            <Card
              title={RULES_CARD_TITLE}
              actions={
                <RoleGate required="admin">
                  <Button variant="primary" onClick={openCreateRule}>
                    {NEW_RULE_LABEL}
                  </Button>
                </RoleGate>
              }
            >
              {rulesError === null ? (
                /* The `Table` primitive owns the focusable horizontal scroll
                   region, so the rules table adds no scroll wrapper of its own;
                   this box only carries the width the layout is measured from. */
                <div ref={rulesMeasureRef} style={MEASURED_TABLE_STYLE}>
                  <Table<AlertRuleWithOverrides>
                    columns={ruleColumns}
                    rows={rulesQuery.data ?? []}
                    rowKey={(entry) => String(entry.rule.id)}
                    loading={rulesQuery.isLoading}
                    empty={<StateMessage kind="empty" message={EMPTY_RULES_MESSAGE} />}
                    caption={RULES_TABLE_CAPTION}
                    /* The card heading already names the table, so the caption is not repeated. */
                    showCaption={false}
                  />
                </div>
              ) : (
                // The failure replaces the table rather than sitting inside it: a
                // column header over an empty body would read as "no rules".
                <StateMessage kind="error" message={rulesError} onRetry={retryRules} />
              )}
            </Card>
          ) : (
            <Card
              title={activeView === 'active' ? ACTIVE_CARD_TITLE : HISTORY_CARD_TITLE}
              actions={
                // The linked-alert selection is the only thing "Show all alerts"
                // clears, so the control exists only while a selection stands.
                linkedAlertId === null ? undefined : (
                  <Button variant="secondary" size="sm" onClick={showAllAlerts}>
                    {SHOW_ALL_ALERTS_LABEL}
                  </Button>
                )
              }
            >
              {linkedMissingMessage !== null ? (
                /*
                 * The id the URL names is not in the alert list: a sentence in
                 * place of the table, because an empty table would read as "no
                 * alerts at all" rather than "not this one".
                 */
                <StateMessage kind="empty" message={linkedMissingMessage} />
              ) : (
                <div style={INSTANCE_BODY_STYLE}>
                  {linkedBanner}
                  <AlertTable
                    // The rows the view renders: its own rows without a
                    // selection, and the linked row alone with one.
                    rows={
                      linkedAlertId === null
                        ? viewAlertRows(activeView, alertsQuery.data ?? [])
                        : linkedRow === undefined
                          ? []
                          : [linkedRow]
                    }
                    // Either instance read still in flight is the loading
                    // surface: the queue's own read, or the lookup that decides
                    // which row the URL names.
                    loading={alertsQuery.isLoading || linkedLookupQuery.isLoading}
                    error={alertsError}
                    onRetry={retryAlerts}
                    // The filters in force, so the State control reads the view's
                    // default (`resolved` in the resolved history) and the host
                    // and window the operator chose.
                    filters={effectiveFilters}
                    onFiltersChange={handleFiltersChange}
                    hosts={hostOptions}
                    caption={ALERTS_TABLE_CAPTION}
                    // The view's own empty sentence, naming the view and whether
                    // the operator's filters are what emptied it (finding F42).
                    emptyMessage={alertsEmptyMessage(activeView, effectiveFilters)}
                    // The Active view keeps only the open states, so its State
                    // filter offers those alone under "All open"; History passes
                    // no scope and keeps the default four-state filter.
                    stateScope={activeView === 'active' ? ACTIVE_STATE_SCOPE : undefined}
                    // A resolved instance has nothing left to acknowledge, so the
                    // History view passes no actions at all and the column is
                    // absent.
                    actions={activeView === 'active' ? renderAlertActions : undefined}
                  />
                </div>
              )}
            </Card>
          )}
        </div>
      </div>

      {/*
       * Both editors render nothing while closed, and `fallback={null}` keeps a
       * closed dialog from leaving a role reason on the page. Mounting them
       * inside the gate means a role withdrawn mid-session takes an open dialog
       * down with it. `OverrideEditor` opens in add mode: the Override row
       * action is the screen's only entry, and the dialog selects the host —
       * and loads that host's stored override — through its own selector, so no
       * `initialHostId` is passed.
       */}
      <RoleGate required="admin" fallback={null}>
        <RuleEditor
          open={ruleDialog !== null}
          rule={ruleDialog?.rule ?? null}
          onClose={closeRuleDialog}
          onSaved={handleRuleSaved}
        />
        <OverrideEditor
          open={overrideDialog !== null}
          ruleWithOverrides={overrideDialog}
          hosts={hostOptions}
          onClose={closeOverrideEditor}
          onSaved={handleOverrideSaved}
        />
      </RoleGate>

      {toast === null ? null : (
        <Toast
          tone={toast.tone}
          message={toast.message}
          onDismiss={() => {
            setToast(null);
          }}
        />
      )}
    </>
  );
}

/**
 * Default export alongside the named one: `router.tsx` may import either style,
 * and both resolve to the same component.
 */
export default AlertsPage;
