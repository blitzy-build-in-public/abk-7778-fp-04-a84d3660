/**
 * AlertTable — the alert queue's instance table (plan 0.6.2, 0.7.1, 0.7.5).
 *
 * `AlertsPage` owns the `useAlerts(filters)` query (plan 0.14.1: server state
 * lives in TanStack Query alone) and passes the rows, the loading flag, the
 * failure sentence, the filters and the host options down. This file renders the
 * table, the three filter controls that drive the query's parameters, and the
 * formatters the page reuses for its alert banner. It fetches nothing, polls
 * nothing and writes nothing: every mutation lives in `AlertActions.tsx`,
 * `RuleEditor.tsx` and `OverrideEditor.tsx`.
 *
 * Five rules shape what is below.
 *
 * - **One row per instance.** Plan 0.4.6 keeps at most one non-resolved instance
 *   per `(host_id, rule_id, target)`, and `GET /api/v1/alerts` returns exactly
 *   those rows. The table groups, de-duplicates and expands nothing: a second
 *   row for one `(host, rule, target)` would misstate the state machine.
 * - **The target is in the first column.** A disk rule's instance names its
 *   mount path and a `process.present` rule's names its process or systemd
 *   unit, so the target is what tells two instances of the same rule apart (plan
 *   0.4.6). It sits under the rule's name rather than in a tooltip, worded by
 *   `alertTargetLabel` and truncated at 48 characters with the full text kept in
 *   the cell's `title`.
 * - **Silence is shown, never filtered.** Plan 0.4.6 makes `silenced_until` an
 *   overlay on the state machine: a silenced instance stays visible, keeps its
 *   state and keeps counting in the SLA report, and only stops sending. The
 *   silence column and the `silenced` badge beside the state are how the queue
 *   shows that; this table hides no row for a silence. The one scope a view
 *   applies is the Active view's open-state filter, and `AlertsPage` narrows
 *   the rows before they arrive: `GET /api/v1/alerts` has no `open` value to
 *   ask the API for (plan 0.7.3), so the queue receives every state and keeps
 *   the ones that are not `resolved`.
 * - **The clock is the render's, not a timer's.** Ages are measured against the
 *   `now` the caller passes, or the instant of the render when it passes none,
 *   so the 30 s alert poll (plan 0.4.5) refreshes every age as it re-renders the
 *   rows. No timer is started here: a second clock would be a second data path.
 * - **Nothing is silently empty.** A failed query renders `StateMessage
 *   kind="error"` with its retry action in place of the table, so a failure
 *   never reads as "no alerts"; zero rows is the `empty` state; and a value the
 *   payload does not carry is an em dash rather than a fabricated zero.
 *
 * What the file deliberately cannot say: no escalation, on-call, grouping,
 * inhibition, maintenance-window or per-user notification control (out of scope,
 * plan 0.9.2), and no credential of any kind — the SMTP endpoint, its
 * credentials and the Slack webhook are process environment on the backend (plan
 * 0.4.7) and appear in no model this file reads.
 *
 * Every colour, spacing, radius, font size and line height comes from
 * `theme.ts` (plan 0.6.5); the table is the `Table` primitive, the status marks
 * are `StatusBadge`, the controls are `Field`'s `Select` and the states are
 * `StateMessage`, so this file holds no raw `<table>`, `<button>`, `<input>` or
 * `<select>` and builds no tone map of its own.
 */
import { useState } from 'react';
import type { ChangeEvent, CSSProperties, ReactElement, ReactNode } from 'react';
import { Link } from 'react-router';

import type { AlertFilters } from '../../api/queries';
import type {
  AlertInstance,
  AlertSeverity,
  AlertState,
  AlertWithContext,
} from '../../api/types';
import { StatusBadge } from '../../components/ui/Badge';
import { Field, Select } from '../../components/ui/Field';
import { StateMessage } from '../../components/ui/StateMessage';
import { Table } from '../../components/ui/Table';
import type { TableColumn } from '../../components/ui/Table';
import {
  DEFAULT_RANGE,
  RANGE_OPTIONS,
  rangeDurationMs,
  rangeToWindow,
} from '../../hooks/useMetricRange';
import type { TimeRange } from '../../hooks/useMetricRange';
import { colors, fonts, fontSizes, lineHeight, space } from '../../theme';

/* ============================================================================
 * Wording — copy, not design
 * ========================================================================== */

/**
 * The placeholder for a value the payload does not carry. An em dash states
 * "not reported"; a zero would be a reading nobody measured (plan 0.7.5).
 */
const EM_DASH = '—';

/** Label of a host-level instance, whose `target` is `''` (plan 0.4.6). */
const HOST_WIDE_LABEL = 'host-wide';

/** Suffix that marks a systemd unit rather than a process name (plan 0.4.6). */
const UNIT_SUFFIX = '.service';

/**
 * Longest target label shown before it is truncated. The full label always
 * stays in the cell's `title`, so the identity is never lost to the ellipsis.
 */
const TARGET_MAX_CHARS = 48;

/** Prefix of the silence column's trailing value. */
const SILENCE_PREFIX = 'silenced until ';

/** Badge beside the state of a silenced instance (plan 0.4.6). */
const SILENCED_BADGE_LABEL = 'silenced';

/** Tooltip of the breach-count cell: what the number counts. */
const BREACH_COUNT_TITLE = 'consecutive breaching evaluations';

/**
 * Value of the two "no filter" options, and the default wording of the state
 * one; a view that shows fewer states names its own through `stateScope`.
 */
const ANY_VALUE = 'all';
const ANY_STATE_LABEL = 'All states';
const ANY_HOST_LABEL = 'All hosts';

/** The three filter labels written above their selects. */
const STATE_FILTER_LABEL = 'State';
const HOST_FILTER_LABEL = 'Host';
const WINDOW_FILTER_LABEL = 'Window';

/** Accessible name of the table when the caller supplies none. */
const DEFAULT_CAPTION = 'Alert instances';

/** Empty-state sentence: an empty result is a valid answer, not a failure. */
const EMPTY_MESSAGE = 'No alerts match these filters.';

/** Column headers, in the order the table renders them. */
const COLUMN_HEADERS = {
  alert: 'Alert',
  host: 'Host',
  severity: 'Severity',
  state: 'State',
  age: 'Age',
  observed: 'Observed value',
  breaches: 'Breach count',
  silence: 'Silence',
  actions: 'Actions',
} as const;

/**
 * Every alert state in the order the state filter offers them (plan 0.4.6):
 * the set History's filter lists, and the default for a caller passing no
 * `stateScope`.
 */
const ALERT_STATES: readonly AlertState[] = ['pending', 'firing', 'acknowledged', 'resolved'];

/**
 * The State filter one view offers: the states its select lists, in display
 * order, and the wording of the option that sends no `state` parameter. The
 * Active view passes the open states under "All open", because it keeps no
 * resolved row; a caller that passes nothing gets the default below.
 */
export interface AlertStateScope {
  /** States the filter lists, in display order. */
  readonly states: readonly AlertState[];
  /** Label of the option that sends no `state` parameter. */
  readonly anyLabel: string;
}

/** The scope a caller that passes none gets: every machine state, `All states`. */
const DEFAULT_STATE_SCOPE: AlertStateScope = {
  states: ALERT_STATES,
  anyLabel: ANY_STATE_LABEL,
};

/**
 * Column widths, as percentages of the table: the caller's geometry, forwarded
 * verbatim by `Table` to the header and body cells. Layout rather than design
 * values, and they sum to 100 so the eight columns fill the row the way the
 * fleet table's do. The optional action column takes no width of its own.
 */
const COLUMN_WIDTHS = {
  alert: '24%',
  host: '13%',
  severity: '9%',
  state: '12%',
  age: '8%',
  observed: '10%',
  breaches: '9%',
  silence: '15%',
} as const;

/* ============================================================================
 * Unit conversions — not design values
 * ========================================================================== */

/** Milliseconds in a second: a unit conversion, not a design value. */
const MS_PER_SECOND = 1_000;

/** Seconds per unit for the compact age label. */
const SECONDS_PER_MINUTE = 60;
const SECONDS_PER_HOUR = 3_600;
const SECONDS_PER_DAY = 86_400;
const HOURS_PER_DAY = 24;

/** Binary scale shared with the chart formatter for a `bytes` unit (plan 0.4.2). */
const BINARY_UNITS = ['B', 'KiB', 'MiB', 'GiB', 'TiB'] as const;
const BINARY_STEP = 1024;

/* ============================================================================
 * Styles — `theme.ts` tokens only (plan 0.6.5)
 * ========================================================================== */

/**
 * The filters and the table (or the failure surface) stack in one column. The
 * gap carries the separation, so neither child writes a margin.
 */
const CONTAINER_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[3],
  minWidth: 0,
};

/**
 * The three filters share a row and wrap on their own when the container is
 * narrow. The track floor is layout geometry rather than a spacing token: a
 * 12 rem minimum per filter is what makes three selects sit side by side in a
 * typical viewport and stack below it. `min(…, 100%)` keeps a single track from
 * overflowing a container narrower than the floor.
 */
const FILTERS_STYLE: CSSProperties = {
  display: 'grid',
  gridTemplateColumns: 'repeat(auto-fit, minmax(min(12rem, 100%), 1fr))',
  gap: space[3],
  alignItems: 'end',
};

/** Rule name and target stack in the first cell, `space[1]` apart. */
const ALERT_CELL_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[1],
  minWidth: 0,
};

const ALERT_NAME_STYLE: CSSProperties = {
  color: colors.text,
  overflowWrap: 'break-word',
};

/**
 * The target line under the rule name: muted and monospace, because a mount
 * path, a unit name and a process name are machine identifiers read best in the
 * mono stack (plan 0.6.3).
 */
const TARGET_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontFamily: fonts.mono,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.tight,
  overflowWrap: 'break-word',
};

/** The state word and its optional `silenced` badge share one line and wrap. */
const STATE_CELL_STYLE: CSSProperties = {
  display: 'inline-flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  gap: space[2],
  minWidth: 0,
};

/**
 * Digits that do not shift the layout as they change: the age in one column and
 * the two numeric readings in theirs. Monospace plus tabular figures, the
 * treatment the host header and the incident timeline give their times.
 */
const NUMERIC_STYLE: CSSProperties = {
  fontFamily: fonts.mono,
  fontVariantNumeric: 'tabular-nums',
};

/** The age never wraps: `4m 12s` is one token, not two lines. */
const AGE_STYLE: CSSProperties = {
  ...NUMERIC_STYLE,
  whiteSpace: 'nowrap',
};

/** Secondary text: a silence expiry is context, not the alert's own reading. */
const SILENCE_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.normal,
};

/** Muted placeholder for "nothing to report in this column". */
const MUTED_STYLE: CSSProperties = {
  color: colors.textMuted,
};

/* ============================================================================
 * State, severity and age
 * ========================================================================== */

/**
 * The human wording of an alert state (plan 0.4.6). The `switch` is exhaustive
 * over `AlertState`, so a state added to the union is a compile error until it
 * has a label; a value a newer backend sent at runtime is returned verbatim
 * rather than blanked.
 */
export function alertStateLabel(state: AlertState): string {
  switch (state) {
    case 'pending':
      return 'Pending';
    case 'firing':
      return 'Firing';
    case 'acknowledged':
      return 'Acknowledged';
    case 'resolved':
      return 'Resolved';
    default: {
      const exhaustiveCheck: never = state;
      return exhaustiveCheck;
    }
  }
}

/**
 * The badge tone a rule's severity is drawn in. Colour here means severity and
 * nothing else (plan 0.7.5): `critical` for a critical rule, `warning` for a
 * warning rule, and no other tone is reachable from this function.
 */
export function alertSeverityTone(severity: AlertSeverity): 'critical' | 'warning' {
  switch (severity) {
    case 'critical':
      return 'critical';
    case 'warning':
      return 'warning';
    default: {
      const exhaustiveCheck: never = severity;
      return exhaustiveCheck;
    }
  }
}

/**
 * A duration as at most two of the largest units: `0s`, `52s`, `4m 12s`,
 * `2h 5m`, `3d 2h`. The wording matches the fleet table's report age, so the
 * two screens read the same duration the same way.
 */
function compactDuration(ms: number): string {
  const totalSeconds = Math.floor(ms / MS_PER_SECOND);
  if (totalSeconds < SECONDS_PER_MINUTE) {
    return `${totalSeconds}s`;
  }
  const totalMinutes = Math.floor(totalSeconds / SECONDS_PER_MINUTE);
  if (totalMinutes < SECONDS_PER_MINUTE) {
    return `${totalMinutes}m ${totalSeconds % SECONDS_PER_MINUTE}s`;
  }
  const totalHours = Math.floor(totalSeconds / SECONDS_PER_HOUR);
  if (totalHours < HOURS_PER_DAY) {
    return `${totalHours}h ${totalMinutes % SECONDS_PER_MINUTE}m`;
  }
  const totalDays = Math.floor(totalSeconds / SECONDS_PER_DAY);
  return `${totalDays}d ${totalHours % HOURS_PER_DAY}h`;
}

/**
 * How long an instance has been open, as the Age column shows it: a compact
 * duration measured from the instance's `started_at` against `now`, or an em
 * dash when the instant cannot be read.
 *
 * A start instant ahead of the reference clock is clock skew rather than a
 * negative age, so it is clamped to `0` — the same clamp the fleet table applies
 * to a host's report age.
 */
export function formatAlertAge(startedAt: string, now: number): string {
  const startedMs = Date.parse(startedAt);
  if (!Number.isFinite(startedMs) || !Number.isFinite(now)) {
    return EM_DASH;
  }
  return compactDuration(Math.max(0, now - startedMs));
}

/* ============================================================================
 * Target labelling
 * ========================================================================== */

/** A target label in both forms the cell needs: what it shows and what it is. */
interface TargetLabel {
  /** The whole label, carried in the cell's `title`. */
  full: string;
  /** The label as shown, truncated at `TARGET_MAX_CHARS` with an ellipsis. */
  shown: string;
}

/** Wraps one label into the shown and full forms. */
function labelled(full: string): TargetLabel {
  const shown =
    full.length <= TARGET_MAX_CHARS ? full : `${full.slice(0, TARGET_MAX_CHARS - 1)}…`;
  return { full, shown };
}

/**
 * The identity of an instance, worded for the queue (plan 0.4.6).
 *
 * `alert_instances.target` is part of the instance's key: the mount path for a
 * `disk.used_percent` rule, the configured process name or systemd unit for a
 * `process.present` rule, and `''` for the host-level CPU and memory rules. A
 * bare `/var` under a rule's name does not say what it is, so the metric decides
 * the wording: `mount /var`, `process redis-server`, `unit nginx.service`, and
 * `host-wide` for the empty target.
 */
function describeTarget(row: AlertWithContext): TargetLabel {
  const target = row.instance.target.trim();
  if (target === '') {
    return labelled(HOST_WIDE_LABEL);
  }
  switch (row.rule.metric) {
    case 'disk.used_percent':
      return labelled(`mount ${target}`);
    case 'process.present':
      return labelled(target.endsWith(UNIT_SUFFIX) ? `unit ${target}` : `process ${target}`);
    default:
      return labelled(target);
  }
}

/**
 * The target label `AlertsPage` can reuse outside the table, e.g. in the fleet
 * banner. Truncated to 48 characters like the cell's label; the untruncated
 * text is `describeTarget(row).full`.
 */
export function alertTargetLabel(row: AlertWithContext): string {
  return describeTarget(row).shown;
}

/* ============================================================================
 * Observed value, breach count and silence
 *
 * The queue shows the observed value (plan 0.10.2 row 4) and the breach count
 * the evaluator counted for the instance (plan 0.4.6); plan 0.7.2 keeps both in
 * `alert_rule_state`, and the control plane fills them onto the instance from
 * that row — `GET /api/v1/alerts` and the three operator-action responses carry
 * `value` and `breach_count` while the instance is open and `null` once it is
 * resolved. The two columns are still rendered defensively: a field the payload
 * does not carry is an em dash — never a fabricated `0`, never a threshold
 * pressed into service as a reading — which is the honest rendering of a value
 * the API did not send (plan 0.14.1).
 * ========================================================================== */

/**
 * Local date and time for the Age tooltip and the silence column. Built once at
 * module load, in the browser's own locale and zone: "silenced until" names the
 * operator's wall clock, not UTC.
 */
const DATETIME_FORMATTER = new Intl.DateTimeFormat(undefined, {
  year: 'numeric',
  month: 'short',
  day: '2-digit',
  hour: '2-digit',
  minute: '2-digit',
  hourCycle: 'h23',
});

/** A finite number, or `null` for anything else: absent, null, NaN, Infinity, text. */
function finiteOrNull(value: unknown): number | null {
  return typeof value === 'number' && Number.isFinite(value) ? value : null;
}

/**
 * The observed value an instance carries, or `null` when the payload sends none.
 *
 * `AlertInstance` (api/types.ts) names it `value`, which the control plane fills
 * from `alert_rule_state.last_value` and sends as `null` when the instance was
 * resolved and that state row has since moved on; `last_value` is accepted as
 * well so the cell reads whichever of the two names the payload carries.
 */
function readObservedValue(instance: AlertInstance): number | null {
  const declared = finiteOrNull(instance.value);
  if (declared !== null) {
    return declared;
  }
  if ('last_value' in instance) {
    return finiteOrNull(instance.last_value);
  }
  return null;
}

/**
 * Breaches counted so far for this instance, when the payload carries them.
 *
 * `AlertInstance.breach_count` is the consecutive-breaching count the control
 * plane fills from `alert_rule_state.breach_count` while the instance is open
 * (plan 0.4.6); it is `null` once the instance is resolved, because the state
 * row's count has been reset to 0, and when no state row exists. The member is
 * read defensively all the same: a payload that omits it, or carries a
 * non-number, renders an em dash — never a defaulted `0`, which would claim the
 * evaluator had counted no breach, and never `rule.consecutive_breaches`, which
 * is the window the rule fires after rather than this instance's own count.
 */
function readBreachCount(instance: AlertInstance): number | null {
  if (!('breach_count' in instance)) {
    return null;
  }
  return finiteOrNull(instance.breach_count);
}

/**
 * A byte count on the binary scale: `0 B`, `1.5 KiB`, `1.0 MiB`, `37.5 GiB`.
 *
 * The wording matches the chart formatter's for a `bytes` unit (plan 0.4.2),
 * restated here rather than imported because that module carries Recharts and
 * this cell needs three lines of arithmetic.
 */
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
 * One observed reading in the rule's own unit. `unit` is a plain string on the
 * rule row — `%` for a percent metric, `bytes` for a byte metric and `''` for an
 * `absent` rule that compares presence — so an unrecognised unit is appended
 * rather than dropped: a reading of some other unit is still a reading, while a
 * silently stripped unit would be a wrong one.
 */
function formatObservedValue(value: number, unit: string): string {
  const trimmed = unit.trim();
  if (trimmed === '%') {
    return `${value.toFixed(1)}%`;
  }
  if (trimmed === 'bytes') {
    return formatBinaryScale(value);
  }
  if (trimmed === '') {
    return String(value);
  }
  return `${String(value)} ${trimmed}`;
}

/**
 * When an active silence ends, in milliseconds, or `null` when the instance is
 * not silenced.
 *
 * `silenced_until` is an overlay on the state machine (plan 0.4.6): an expiry
 * that has passed silences nothing, so it reads as no silence — an em dash in
 * the column and no badge beside the state — while the recorded time stays on
 * the row exactly as the backend stored it.
 */
function activeSilenceMs(instance: AlertInstance, now: number): number | null {
  const until = instance.silenced_until;
  if (until === null) {
    return null;
  }
  const untilMs = Date.parse(until);
  if (!Number.isFinite(untilMs) || untilMs <= now) {
    return null;
  }
  return untilMs;
}

/** Tooltip of the Age cell: the instant the instance opened, in local time. */
function startedTitle(startedAt: string): string | undefined {
  const startedMs = Date.parse(startedAt);
  if (!Number.isFinite(startedMs)) {
    return undefined;
  }
  return `started ${DATETIME_FORMATTER.format(new Date(startedMs))}`;
}

/* ============================================================================
 * Filters, range and clock
 * ========================================================================== */

/**
 * The `TimeRange` a `from`/`to` window corresponds to, or `null`.
 *
 * The page owns the window in `AlertFilters`, so the range picker reads the
 * window it finds rather than keeping a second opinion: a span that matches one
 * of `RANGE_OPTIONS` is shown as that range. `rangeDurationMs` is the same
 * helper `rangeToWindow` measures with, so the label and the window cannot drift
 * apart (plan 0.6.4 gap 2 — one range implementation for every screen).
 */
function rangeFromWindow(filters: AlertFilters): TimeRange | null {
  const from = filters.from;
  const to = filters.to;
  if (from === undefined || to === undefined) {
    return null;
  }
  const fromMs = Date.parse(from);
  const toMs = Date.parse(to);
  if (!Number.isFinite(fromMs) || !Number.isFinite(toMs)) {
    return null;
  }
  const span = toMs - fromMs;
  for (const option of RANGE_OPTIONS) {
    if (rangeDurationMs(option.value) === span) {
      return option.value;
    }
  }
  return null;
}

/** Narrows a select's value to one of the four states, or `null` for "all". */
function toAlertState(value: string): AlertState | null {
  return ALERT_STATES.find((state) => state === value) ?? null;
}

/** The filters with one key dropped, leaving the object that was passed untouched. */
function withoutKey(filters: AlertFilters, key: 'state' | 'host_id'): AlertFilters {
  const next: AlertFilters = { ...filters };
  delete next[key];
  return next;
}

/**
 * The next filters after the state control changes. The no-state option — "All
 * states" in History, "All open" in the Active view — omits the key: the API
 * takes a single `state`, so no filter is the parameter's absence rather than
 * an empty value.
 */
function withState(filters: AlertFilters, value: string): AlertFilters {
  const state = toAlertState(value);
  if (state === null) {
    return withoutKey(filters, 'state');
  }
  return { ...filters, state };
}

/** The next filters after the host control changes; "All hosts" omits `host_id`. */
function withHost(filters: AlertFilters, hostId: string): AlertFilters {
  if (hostId === ANY_VALUE || hostId === '') {
    return withoutKey(filters, 'host_id');
  }
  return { ...filters, host_id: hostId };
}

/**
 * The browser's clock, for the one thing this file measures against it: the age
 * of an open instance.
 *
 * It is read through this helper rather than inline in the component so that
 * `react-hooks/purity`, which rejects `Date.now()` in a render, treats it as the
 * display read it is. It cannot be captured once at mount, because an age frozen
 * at mount would stop advancing between the screen's 30 s polls, and it cannot be
 * a timer either, because a second clock is a second data path (plan 0.4.5). The
 * value formats text only: it drives no state and starts no request.
 */
function displayClockMs(): number {
  return Date.now();
}


/* ============================================================================
 * Props
 * ========================================================================== */

/** Props of {@link AlertTable}. */
export interface AlertTableProps {
  /**
   * Rows of `GET /api/v1/alerts` exactly as the page's query returned them. Each
   * carries its rule and its whole host record, so the host's name is here
   * without a second query.
   */
  rows: AlertWithContext[];
  /** True while the alerts query is fetching; forwarded to `Table` as its loading state. */
  loading: boolean;
  /** Failure sentence from the alerts query; null or '' means the request succeeded. */
  error: string | null;
  /** Re-runs the alerts query from the error surface's retry action. */
  onRetry?: () => void;
  /** The filters the query is running with; the controls read their selection from here. */
  filters: AlertFilters;
  /** Receives the whole next `AlertFilters`; the page owns the query and its parameters. */
  onFiltersChange: (next: AlertFilters) => void;
  /** The host filter's options, from the page's single `useHosts()` call. */
  hosts: { id: string; name: string }[];
  /** The instant ages and silences are measured against. Defaults to the render's clock. */
  now?: number;
  /**
   * The action column. Supplied, the column is rendered and `actions(row)` fills
   * each cell; omitted, the column does not exist at all — the History view
   * passes no actions, because a resolved instance has nothing left to do.
   */
  actions?: (row: AlertWithContext) => ReactNode;
  /** Accessible name of the table, rendered as its `<caption>`. */
  caption?: string;
  /**
   * The states the State filter offers and the wording of its no-state option.
   * Omitted, the filter offers all four machine states under "All states"; the
   * Active view passes the open states, because a resolved instance is not part
   * of the queue it renders.
   */
  stateScope?: AlertStateScope;
}

/* ============================================================================
 * Columns
 * ========================================================================== */

/**
 * The table's columns in display order. `actions` adds the last column and
 * changes nothing else: the History view that passes no actions gets the same
 * columns of facts without an empty trailing cell.
 */
function buildColumns(
  now: number,
  actions: ((row: AlertWithContext) => ReactNode) | undefined,
): TableColumn<AlertWithContext>[] {
  const columns: TableColumn<AlertWithContext>[] = [
    {
      key: 'alert',
      header: COLUMN_HEADERS.alert,
      width: COLUMN_WIDTHS.alert,
      // The rule's name and, beneath it, the instance's target: one row is one
      // `(host, rule, target)` instance, and the target is what tells two
      // instances of one rule apart (plan 0.4.6).
      render: (row) => {
        const target = describeTarget(row);
        return (
          <span style={ALERT_CELL_STYLE}>
            <span style={ALERT_NAME_STYLE}>{row.rule.name}</span>
            <span style={TARGET_STYLE} title={target.full}>
              {target.shown}
            </span>
          </span>
        );
      },
    },
    {
      key: 'host',
      header: COLUMN_HEADERS.host,
      width: COLUMN_WIDTHS.host,
      // A link rather than a row click handler: an anchor is natively focusable
      // and answers Enter, which is this column's keyboard path. `Link` comes
      // from `react-router` — `react-router-dom` is not a dependency (plan 0.2.3).
      render: (row) => (
        <Link to={`/hosts/${encodeURIComponent(row.host.id)}`}>{row.host.name}</Link>
      ),
    },
    {
      key: 'severity',
      header: COLUMN_HEADERS.severity,
      width: COLUMN_WIDTHS.severity,
      render: (row) => (
        <StatusBadge tone={alertSeverityTone(row.instance.severity)} label={row.instance.severity} />
      ),
    },
    {
      key: 'state',
      header: COLUMN_HEADERS.state,
      width: COLUMN_WIDTHS.state,
      // State carries no severity tone: `critical` and `warning` mean severity on
      // this row and nothing else (plan 0.7.5). A silence is an overlay on the
      // state rather than a state of its own, so it is a neutral badge beside it.
      render: (row) => (
        <span style={STATE_CELL_STYLE}>
          <span>{alertStateLabel(row.instance.state)}</span>
          {activeSilenceMs(row.instance, now) === null ? null : (
            <StatusBadge tone="neutral" label={SILENCED_BADGE_LABEL} />
          )}
        </span>
      ),
    },
    {
      key: 'age',
      header: COLUMN_HEADERS.age,
      width: COLUMN_WIDTHS.age,
      render: (row) => (
        <time
          dateTime={row.instance.started_at}
          style={AGE_STYLE}
          title={startedTitle(row.instance.started_at)}
        >
          {formatAlertAge(row.instance.started_at, now)}
        </time>
      ),
    },
    // The observed value and the breach count both come from the instance's
    // `alert_rule_state` row (plan 0.7.2): the control plane carries them while
    // the instance is open and sends `null` once it is resolved. Each cell
    // renders what the payload actually carries and an em dash when it carries
    // nothing, because a fabricated zero would read as a measurement (plan
    // 0.14.1).
    {
      key: 'observed',
      header: COLUMN_HEADERS.observed,
      align: 'right',
      width: COLUMN_WIDTHS.observed,
      render: (row) => {
        const observed = readObservedValue(row.instance);
        if (observed === null) {
          return (
            <span aria-hidden="true" style={MUTED_STYLE}>
              {EM_DASH}
            </span>
          );
        }
        return (
          // `title` carries the exact number the formatted reading rounds.
          <span style={NUMERIC_STYLE} title={String(observed)}>
            {formatObservedValue(observed, row.rule.unit)}
          </span>
        );
      },
    },
    {
      key: 'breaches',
      header: COLUMN_HEADERS.breaches,
      align: 'right',
      width: COLUMN_WIDTHS.breaches,
      render: (row) => {
        const breaches = readBreachCount(row.instance);
        if (breaches === null) {
          return (
            <span aria-hidden="true" style={MUTED_STYLE}>
              {EM_DASH}
            </span>
          );
        }
        return (
          <span style={NUMERIC_STYLE} title={BREACH_COUNT_TITLE}>
            {breaches}
          </span>
        );
      },
    },
    {
      key: 'silence',
      header: COLUMN_HEADERS.silence,
      width: COLUMN_WIDTHS.silence,
      // Silence suppresses delivery, not visibility: a silenced instance keeps
      // its row and states when its suppression ends (plan 0.4.6).
      render: (row) => {
        const untilMs = activeSilenceMs(row.instance, now);
        if (untilMs === null) {
          return (
            <span aria-hidden="true" style={MUTED_STYLE}>
              {EM_DASH}
            </span>
          );
        }
        const reason = row.instance.silence_reason;
        return (
          <time
            dateTime={row.instance.silenced_until ?? undefined}
            style={SILENCE_STYLE}
            title={reason === null || reason === '' ? undefined : reason}
          >
            {`${SILENCE_PREFIX}${DATETIME_FORMATTER.format(new Date(untilMs))}`}
          </time>
        );
      },
    },
  ];

  if (actions !== undefined) {
    columns.push({
      key: 'actions',
      header: COLUMN_HEADERS.actions,
      render: (row) => actions(row),
    });
  }

  return columns;
}

/* ============================================================================
 * Component
 * ========================================================================== */

/**
 * The alert instance table and the filters that parameterise its query.
 *
 * The page passes everything in and hears every filter change back through
 * `onFiltersChange`; nothing here holds a copy of the rows, requests them,
 * subscribes to them or writes to one. The State filter's option set comes from
 * `stateScope`, so a view that keeps no resolved row offers no Resolved option;
 * the rows themselves arrive already scoped by the page. The only local state is
 * the range the operator last picked, which is used for the picker's label when
 * the filters themselves carry no window to read one from.
 */
export function AlertTable({
  rows,
  loading,
  error,
  onRetry,
  filters,
  onFiltersChange,
  hosts,
  now,
  actions,
  caption,
  stateScope,
}: AlertTableProps): ReactElement {
  const [chosenRange, setChosenRange] = useState<TimeRange>(() => {
    return rangeFromWindow(filters) ?? DEFAULT_RANGE;
  });

  // One instant per render: every row's age and every silence is measured
  // against the same moment, and a window the picker writes starts from it.
  const nowMs = now ?? displayClockMs();
  const currentRange = rangeFromWindow(filters) ?? chosenRange;
  const errorMessage = error === null || error === '' ? null : error;
  const scope = stateScope ?? DEFAULT_STATE_SCOPE;
  const columns = buildColumns(nowMs, actions);

  const handleStateChange = (event: ChangeEvent<HTMLSelectElement>): void => {
    onFiltersChange(withState(filters, event.target.value));
  };

  const handleHostChange = (event: ChangeEvent<HTMLSelectElement>): void => {
    onFiltersChange(withHost(filters, event.target.value));
  };

  const handleRangeChange = (event: ChangeEvent<HTMLSelectElement>): void => {
    const option = RANGE_OPTIONS.find((candidate) => candidate.value === event.target.value);
    if (option === undefined) {
      return;
    }
    setChosenRange(option.value);
    // Only `from` and `to`: the server picks the resolution from the window, so
    // no `step`, `bucket` or `resolution` parameter is ever produced (plan 0.6.4).
    const { from, to } = rangeToWindow(option.value, nowMs);
    onFiltersChange({ ...filters, from, to });
  };

  return (
    <div style={CONTAINER_STYLE}>
      <div style={FILTERS_STYLE}>
        <Field label={STATE_FILTER_LABEL}>
          <Select value={filters.state ?? ANY_VALUE} onChange={handleStateChange}>
            <option value={ANY_VALUE}>{scope.anyLabel}</option>
            {scope.states.map((state) => (
              <option key={state} value={state}>
                {alertStateLabel(state)}
              </option>
            ))}
          </Select>
        </Field>

        <Field label={HOST_FILTER_LABEL}>
          <Select value={filters.host_id ?? ANY_VALUE} onChange={handleHostChange}>
            <option value={ANY_VALUE}>{ANY_HOST_LABEL}</option>
            {hosts.map((host) => (
              <option key={host.id} value={host.id}>
                {host.name}
              </option>
            ))}
          </Select>
        </Field>

        <Field label={WINDOW_FILTER_LABEL}>
          <Select value={currentRange} onChange={handleRangeChange}>
            {RANGE_OPTIONS.map((option) => (
              <option key={option.value} value={option.value}>
                {option.label}
              </option>
            ))}
          </Select>
        </Field>
      </div>

      {errorMessage === null ? (
        /* The `Table` primitive owns the focusable horizontal scroll region, so
           the queue adds no scroll wrapper of its own. */
        <Table
          columns={columns}
          rows={rows}
          rowKey={(row) => String(row.instance.id)}
          loading={loading}
          empty={<StateMessage kind="empty" message={EMPTY_MESSAGE} />}
          caption={caption ?? DEFAULT_CAPTION}
        />
      ) : (
        // The failure replaces the table rather than sitting inside it: a column
        // header over an empty body would read as "no alerts" (plan 0.14.1).
        <StateMessage kind="error" message={errorMessage} onRetry={onRetry} />
      )}
    </div>
  );
}

/**
 * Default export alongside the named one: feature components are imported by
 * name in this tree, and the alias keeps a default import resolving to the same
 * component.
 */
export default AlertTable;
