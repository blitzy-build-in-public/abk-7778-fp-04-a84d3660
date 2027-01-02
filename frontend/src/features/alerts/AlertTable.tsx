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
 * Seven rules shape what is below.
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
 * - **The reading carries its threshold, the state its tone, the age its
 *   instant.** The observed value sits over the boundary the rule compares it
 *   to (`vs > 90 %`, `vs not reporting`), because a number without the rule's
 *   own boundary does not say how far past it the host is (plan 0.7.5 "tune
 *   thresholds and work the queue"). The state renders through `StatusBadge`
 *   with a tone per state: colour is reserved for status and the queue has to
 *   be scannable for it (plan 0.6.2, 0.7.5), while a silence stays a neutral
 *   badge beside it. A resolved instance's age is measured from `resolved_at`
 *   and its tooltip and `datetime` name that same instant, so the duration and
 *   the instant can never disagree.
 * - **The row chooses its columns from the room it has.** An operator on a
 *   narrow screen still has to reach the actions, and the `Table` primitive's
 *   horizontal scrollbar sits below the fold where nothing points to it. A
 *   `ResizeObserver` measures this component's own box: at and above
 *   `WIDE_LAYOUT_MIN_WIDTH` the queue renders its nine columns, and below it
 *   the row stacks into two columns — one cell carrying the instance's whole
 *   identity, state, reading and age, and the actions beside it where they
 *   stay on screen. The first paint and a host without `ResizeObserver` take
 *   the full layout, so no screen sees a guessed narrow view.
 * - **Silence is shown, never filtered.** Plan 0.4.6 makes `silenced_until` an
 *   overlay on the state machine: a silenced instance stays visible, keeps its
 *   state and keeps counting in the SLA report, and only stops sending. The
 *   silence column and the `silenced` badge beside the state are how the queue
 *   shows that; this table hides no row for a silence. The one scope a view
 *   applies is the Active view's open-state filter, and `AlertsPage` narrows
 *   the rows before they arrive: `GET /api/v1/alerts` has no `open` value to
 *   ask the API for (plan 0.7.3), so the queue receives every state and keeps
 *   the ones that are not `resolved`.
 * - **Ages tick on the shared display clock.** Ages are measured against the
 *   `now` the caller passes, or the shared 1 s clock (`hooks/useNow.ts`) when it
 *   passes none, so an age keeps counting between the 30 s alert polls (plan
 *   0.4.5) without a refetch. The tick is a display only: it starts no request
 *   and changes no data path.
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
 * `<select>`, and the severity and state tones it hands `StatusBadge`
 * (`alertSeverityTone`, `alertStateTone`) are the only tone maps here. Column
 * percentages and cap lengths are layout geometry, not design values.
 */
import { useCallback, useState } from 'react';
import type { ChangeEvent, CSSProperties, ReactElement, ReactNode } from 'react';
import { Link } from 'react-router';

import type { AlertFilters } from '../../api/queries';
import type {
  AlertContextRule,
  AlertInstance,
  AlertRuleMetric,
  AlertSeverity,
  AlertState,
  AlertWithContext,
} from '../../api/types';
import { StatusBadge } from '../../components/ui/Badge';
import type { StatusTone } from '../../components/ui/Badge';
import { Field, Select } from '../../components/ui/Field';
import { StateMessage } from '../../components/ui/StateMessage';
import { Table } from '../../components/ui/Table';
import type { TableColumn } from '../../components/ui/Table';
import { RANGE_OPTIONS, rangeDurationMs, rangeToLookback } from '../../hooks/useMetricRange';
import type { TimeRange } from '../../hooks/useMetricRange';
import { useNow } from '../../hooks/useNow';
import { colors, fonts, fontSizes, lineHeight, space, spacePx } from '../../theme';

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

/** Prefix of the line naming the threshold the observed value is compared to. */
const THRESHOLD_PREFIX = 'vs ';

/** How an `absent` comparison reads for the liveness metric: the host stopped reporting. */
const NOT_REPORTING_LABEL = 'not reporting';

/** How an `absent` comparison reads for a presence metric: what it watches is absent. */
const ABSENT_LABEL = 'absent';

/** The comparison operators a numeric threshold is worded with. */
const GREATER_THAN_OPERATOR = '>';
const LESS_THAN_OPERATOR = '<';

/** Prefixes of the Age tooltip, naming the instant the displayed age is measured from. */
const STARTED_INSTANT_PREFIX = 'started';
const RESOLVED_INSTANT_PREFIX = 'resolved';

/** Tooltip of the breach-count cell: what the number counts. */
const BREACH_COUNT_TITLE = 'consecutive breaching evaluations';

/**
 * Value of the three "no filter" options, and the default wording of the state
 * one; a view that shows fewer states names its own through `stateScope`.
 */
const ANY_VALUE = 'all';
const ANY_STATE_LABEL = 'All states';
const ANY_HOST_LABEL = 'All hosts';

/**
 * Label of the Window filter's no-window option. `GET /api/v1/alerts` applies
 * no window when neither `from` nor `to` is supplied (plan 0.7.3), so the
 * filters the page mounts with — and the filters this option puts back — list
 * every retained instance, and the control says so rather than naming a range
 * nobody chose.
 */
const ANY_WINDOW_LABEL = 'All time';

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
 * Column widths of the full layout, as percentages of the table: the caller's
 * geometry, forwarded verbatim by `Table` to the header and body cells. Layout
 * rather than design values, and they sum to 100 including the Actions column,
 * so a row fills the table and the action column cannot push past its edge.
 * The Actions width is only used when the caller supplies actions; without
 * them the table has eight columns and their tables share out the remainder.
 *
 * The Actions share is the one width the table's own content sets a floor
 * under: the browser's auto layout will not shrink a column below its
 * min-content width — for Actions, the widest row control (the `sm`
 * Acknowledge button) plus the cell's padding — and takes whatever a declared
 * percentage falls short of from the other columns instead. So Actions is
 * sized to hold that control with the disabled caption under it and still have
 * slack at the narrowest container that gets the full layout
 * (`WIDE_LAYOUT_MIN_WIDTH`), and what it takes is the surplus the other shares
 * hold above their own floors there — Alert, Host, Observed value and Silence
 * among them, Host only while its link stays short of its own cap.
 */
const COLUMN_WIDTHS = {
  alert: '17%',
  host: '10%',
  severity: '9%',
  state: '11%',
  age: '7%',
  observed: '10%',
  breaches: '8%',
  silence: '9%',
  actions: '19%',
} as const;

/**
 * Column widths of the compact layout: one cell carries the row's whole
 * identity and one carries the actions, so the buttons stay on screen however
 * narrow the container is. Geometry like the full widths above.
 */
const COMPACT_COLUMN_WIDTHS = {
  alert: '76%',
  actions: '24%',
} as const;

/** Width of the compact layout's single column when the caller supplies no actions. */
const SINGLE_COLUMN_WIDTH = '100%';

/**
 * Container width at and above which a table lays out its full column set.
 * Below it the full set cannot fit the box, and the only alternative the
 * `Table` primitive offers is a horizontal scroll region whose bar sits below
 * the fold — so the compact layout takes over instead (plan 0.7.5: actions
 * reachable at every width).
 */
export const WIDE_LAYOUT_MIN_WIDTH = 1000;

/**
 * Minimum width of the alert identity cell in the full layout: the rule's name
 * and its target never collapse to a column so narrow that the name wraps into
 * a stack of fragments. Two large spacing steps (`--fv-space-8` twice, 128 px),
 * taken from the token scale rather than written as a length.
 */
const ALERT_CELL_MIN_WIDTH_PX = spacePx[8] * 2;

/**
 * Cap on a host link in the full layout. A host name is arbitrary length, so
 * the link shows it on one line and truncates with an ellipsis; the full value
 * stays in the link's `title`. Two large spacing steps (128 px) from the token
 * scale.
 */
const HOST_LINK_MAX_WIDTH_PX = spacePx[8] * 2;

/**
 * The compact cell shares its container with the actions column even at 375 px,
 * so the host cap is one large step plus one medium step narrower there
 * (`--fv-space-8` + `--fv-space-7`, 112 px).
 */
const COMPACT_HOST_LINK_MAX_WIDTH_PX = spacePx[8] + spacePx[7];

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
 * gap carries the separation, so neither child writes a margin. This box is
 * also the width the layout is measured from, so its measure is the region the
 * table actually has.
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
  minWidth: ALERT_CELL_MIN_WIDTH_PX,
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

/**
 * The observed value stacked over the threshold it breached: the reading is
 * the number, the boundary beneath it is the context that makes the number
 * mean something (finding F14). Right-aligned, because the column is.
 */
const OBSERVED_CELL_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  alignItems: 'flex-end',
  gap: space[1],
  minWidth: 0,
};

/** The threshold line: muted and smaller than the reading it qualifies. */
const THRESHOLD_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.tight,
  overflowWrap: 'anywhere',
};

/**
 * The header text wraps inside the primitive's `nowrap` header cell: a label
 * like "Observed value" needs two lines to fit a narrow percentage, and a
 * header that cannot break is what widens the column it names. The text is
 * unchanged, so the header's accessible name is unchanged with it.
 */
const WRAPPING_HEADER_STYLE: CSSProperties = {
  whiteSpace: 'normal',
};

/**
 * A host link on one line: the name truncates with an ellipsis instead of
 * wrapping mid-word, and the full name stays in the link's `title`.
 */
const HOST_LINK_STYLE: CSSProperties = {
  display: 'block',
  maxWidth: HOST_LINK_MAX_WIDTH_PX,
  overflow: 'hidden',
  textOverflow: 'ellipsis',
  whiteSpace: 'nowrap',
};

/** The same link cap in the compact layout, one step narrower. */
const COMPACT_HOST_LINK_STYLE: CSSProperties = {
  ...HOST_LINK_STYLE,
  maxWidth: COMPACT_HOST_LINK_MAX_WIDTH_PX,
};

/** The compact cell: one row's identity, badges and facts stack in one column. */
const COMPACT_CELL_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[1],
  minWidth: 0,
};

/**
 * Compact text breaks anywhere: the cell shares a narrow table with the
 * actions column, so a long unbroken rule name or target must not set the
 * column's minimum width.
 */
const COMPACT_ALERT_NAME_STYLE: CSSProperties = {
  ...ALERT_NAME_STYLE,
  overflowWrap: 'anywhere',
};

/** Compact target line: muted and monospace as in the full layout, wrapping anywhere. */
const COMPACT_TARGET_STYLE: CSSProperties = {
  ...TARGET_STYLE,
  overflowWrap: 'anywhere',
};

/** The compact badge row and facts row wrap rather than widen their column. */
const BADGE_ROW_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  gap: space[2],
  minWidth: 0,
};

const FACTS_ROW_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  gap: space[2],
  minWidth: 0,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.tight,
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
 * The badge tone an alert instance's state is drawn in (plan 0.6.2, 0.7.5;
 * findings F13/F72). Status colour means status and a red badge always means
 * something is wrong: `firing` is critical, `acknowledged` is a warning because
 * the fault is still open but someone is on it, `pending` is neutral because
 * the breach window has not filled yet, and `resolved` is `up` because the
 * instance has recovered. The `switch` is exhaustive over `AlertState`, so a
 * state added to the union fails the build until its tone is decided.
 */
export function alertStateTone(state: AlertState): StatusTone {
  switch (state) {
    case 'pending':
      return 'neutral';
    case 'firing':
      return 'critical';
    case 'acknowledged':
      return 'warning';
    case 'resolved':
      return 'up';
    default: {
      const exhaustiveCheck: never = state;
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
 * How long since an instant, as the Age column shows it: a compact duration
 * measured from `instant` against `now`, or an em dash when the instant cannot
 * be read. An open instance passes its `started_at` and a resolved instance its
 * `resolved_at`, so the number on screen is always measured from the instant
 * the cell's `datetime` and tooltip name (finding F82).
 *
 * An instant ahead of the reference clock is clock skew rather than a negative
 * age, so it is clamped to `0` — the same clamp the fleet table applies to a
 * host's report age.
 */
export function formatAlertAge(instant: string, now: number): string {
  const instantMs = Date.parse(instant);
  if (!Number.isFinite(instantMs) || !Number.isFinite(now)) {
    return EM_DASH;
  }
  return compactDuration(Math.max(0, now - instantMs));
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
 * resolved and that state row has since moved on. `value` is the only member
 * the API declares for it, so a payload carrying the number under any other
 * name reads as `null` here and renders the em dash, leaving the drift visible.
 */
function readObservedValue(instance: AlertInstance): number | null {
  return finiteOrNull(instance.value);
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
 * A threshold in the rule's own unit, worded as the rules table words its
 * Condition and Effective values: `90 %` for a percentage metric, the binary
 * scale for `bytes`, and the number alone for an `absent` rule's empty unit.
 * An unrecognised unit is appended rather than dropped, and a value that is
 * not a finite number is `null` so the caller can word the absence itself.
 */
function formatThresholdQuantity(value: number | null, unit: string): string | null {
  const finite = finiteOrNull(value);
  if (finite === null) {
    return null;
  }
  const trimmed = unit.trim();
  if (trimmed === '%') {
    return `${String(finite)} %`;
  }
  if (trimmed === 'bytes') {
    return formatBinaryScale(finite);
  }
  if (trimmed === '') {
    return String(finite);
  }
  return `${String(finite)} ${trimmed}`;
}

/**
 * How an `absent` comparison reads for the metric that carries it: a
 * `host.alive` rule fires when the host stops reporting and a `process.present`
 * rule when what it watches is not there, so the two say different things and
 * the queue words each as itself.
 */
function absentThresholdText(metric: AlertRuleMetric): string {
  switch (metric) {
    case 'host.alive':
      return NOT_REPORTING_LABEL;
    case 'process.present':
    case 'cpu.usage_total':
    case 'mem.used_percent':
    case 'disk.used_percent':
      return ABSENT_LABEL;
    default: {
      const exhaustiveCheck: never = metric;
      return exhaustiveCheck;
    }
  }
}

/**
 * The comparison the observed value breached, in the rule's own terms:
 * `> 90 %` for a `gt` rule, `< 5 %` for a `lt` rule, `not reporting` for the
 * host-down rule and `absent` for a process rule. A numeric comparison whose
 * threshold is absent or not finite is an em dash rather than a fabricated
 * boundary (plan 0.14.1).
 *
 * The queue renders it under the observed value (finding F14): the reading
 * says what the host reported, and this says what it had to cross to open the
 * instance (plan 0.7.5 "tune thresholds and work the queue").
 */
export function alertThresholdText(rule: AlertContextRule): string {
  switch (rule.comparison) {
    case 'gt':
    case 'lt': {
      const quantity = formatThresholdQuantity(rule.threshold, rule.unit);
      if (quantity === null) {
        return EM_DASH;
      }
      const operator =
        rule.comparison === 'gt' ? GREATER_THAN_OPERATOR : LESS_THAN_OPERATOR;
      return `${operator} ${quantity}`;
    }
    case 'absent':
      return absentThresholdText(rule.metric);
    default: {
      const exhaustiveCheck: never = rule.comparison;
      return exhaustiveCheck;
    }
  }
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

/**
 * Tooltip of the Age cell: the instant the displayed duration is measured
 * from, in local time, prefixed with whether it is the start or the resolution
 * (finding F82). An instant that cannot be parsed yields no tooltip rather
 * than a date built from NaN.
 */
function instantTitle(label: string, instant: string): string | undefined {
  const ms = Date.parse(instant);
  if (!Number.isFinite(ms)) {
    return undefined;
  }
  return `${label} ${DATETIME_FORMATTER.format(new Date(ms))}`;
}

/** What the Age cell shows: the instant it measures, its tooltip and the duration. */
interface AgeMoment {
  /** Value of the `<time>` element's `datetime` attribute. */
  readonly dateTime: string;
  /** Tooltip naming the same instant, or undefined when it cannot be parsed. */
  readonly title: string | undefined;
  /** The compact duration measured from `dateTime` against `now`. */
  readonly text: string;
}

/**
 * The instant an instance's age is measured from (finding F82).
 *
 * An open instance's age is how long it has been open, measured from
 * `started_at`. A resolved instance's age is how long ago it resolved, measured
 * from `resolved_at` when the payload carries one — the duration is measured
 * from that instant and the `<time>` element's `datetime` and tooltip name it,
 * so the number on screen and the instant behind it cannot disagree. A
 * resolved instance with a null `resolved_at` falls back to its start.
 */
function ageMomentOf(instance: AlertInstance, now: number): AgeMoment {
  const resolvedAt = instance.state === 'resolved' ? instance.resolved_at : null;
  if (resolvedAt !== null) {
    return {
      dateTime: resolvedAt,
      title: instantTitle(RESOLVED_INSTANT_PREFIX, resolvedAt),
      text: formatAlertAge(resolvedAt, now),
    };
  }
  return {
    dateTime: instance.started_at,
    title: instantTitle(STARTED_INSTANT_PREFIX, instance.started_at),
    text: formatAlertAge(instance.started_at, now),
  };
}

/* ============================================================================
 * Filters, range and clock
 * ========================================================================== */

/**
 * The `TimeRange` the filters' window corresponds to, or `null` when the
 * filters carry no window this control names.
 *
 * The page owns the window in `AlertFilters`, so the range picker reads the
 * window it finds rather than keeping a second opinion: a relative look-back
 * this control wrote (`-1h` … `-30d`, plan 0.7.3) is matched against
 * `rangeToLookback`, an absolute `from`/`to` pair whose span equals one of
 * `RANGE_OPTIONS` is shown as that range, and no window at all is shown as the
 * no-window option, because `GET /api/v1/alerts` applies no window when neither
 * bound is supplied (plan 0.7.3). The window the control writes is translated
 * by `rangeToLookback` and an absolute one reads back through
 * `rangeDurationMs`, both taken from `RANGE_OPTIONS`, so a window the control
 * wrote always reads back as the range that wrote it and the label and the
 * request cannot drift apart (plan 0.6.4 gap 2 — one range implementation for
 * every screen).
 */
function rangeFromWindow(filters: AlertFilters): TimeRange | null {
  const from = filters.from;
  const to = filters.to;
  if (from === undefined) {
    return null;
  }
  if (to === undefined) {
    const lookback = from.trim();
    for (const option of RANGE_OPTIONS) {
      if (rangeToLookback(option.value) === lookback) {
        return option.value;
      }
    }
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
 * The filters with the window dropped, leaving the object that was passed
 * untouched. `All time` asks for no window at all, so both bounds go: with
 * neither supplied the API applies no window and lists every retained instance
 * (plan 0.7.3) — the filters the page mounts with.
 */
function withoutWindow(filters: AlertFilters): AlertFilters {
  const next: AlertFilters = { ...filters };
  delete next.from;
  delete next.to;
  return next;
}

/**
 * The filters asking for the range chosen: its relative look-back in `from`,
 * with no `to` bound at all. The server anchors the upper bound at the instant
 * each request arrives, so the 30 s poll and every push-driven refetch read the
 * freshest window of that length instead of a pair frozen when the operator
 * picked it, and an alert that fires after the choice still lands in the queue
 * (plan 0.4.5, N5). The look-back replaces any bound already carried, so an
 * absolute window picked before cannot linger in `to`.
 */
function withLookbackWindow(filters: AlertFilters, range: TimeRange): AlertFilters {
  const next: AlertFilters = { ...filters, from: rangeToLookback(range) };
  delete next.to;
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

/* ============================================================================
 * Layout measurement
 * ========================================================================== */

/**
 * A column header that may wrap onto two lines. The `Table` primitive's header
 * cell is `nowrap`, so the wrap is opted into on the span inside it: without
 * that a two-word header widens its column far past the percentage it was
 * given. The text is unchanged, so the header's accessible name is too.
 */
export function tableHeader(label: string, title?: string): ReactElement {
  return (
    <span style={WRAPPING_HEADER_STYLE} title={title}>
      {label}
    </span>
  );
}

/** The measure callback and the layout a table should render at that width. */
export interface WideLayout {
  /**
   * Ref callback for the box to measure. A callback rather than a ref object
   * because the box can mount after the component does — the rules table's
   * container only exists while the Rules view is open — and React calls it
   * with the node on attach and its cleanup on detach.
   */
  readonly measureRef: (node: HTMLDivElement | null) => (() => void) | void;
  /** True while the box is wide enough for the full column set. */
  readonly wide: boolean;
}

/**
 * Reports whether a table's container is wide enough for its full column set
 * (plan 0.7.5: the actions stay reachable at every width).
 *
 * The observer is the only source of a real size: nothing is measured before
 * one reports, so the first paint renders the full layout and a host without
 * `ResizeObserver` keeps it — a compact layout guessed from a missing
 * measurement would hide columns from a screen that could show them. The
 * observer is disconnected when the measured box detaches and when the
 * component unmounts, so nothing is left running.
 */
export function useWideLayout(): WideLayout {
  const [wide, setWide] = useState(true);

  const measureRef = useCallback((node: HTMLDivElement | null): (() => void) | void => {
    if (node === null || typeof ResizeObserver === 'undefined') {
      return undefined;
    }
    const observer = new ResizeObserver((entries) => {
      const entry = entries[0];
      if (entry === undefined) {
        return;
      }
      const nextWide = entry.contentRect.width >= WIDE_LAYOUT_MIN_WIDTH;
      setWide((previous) => (previous === nextWide ? previous : nextWide));
    });
    observer.observe(node);
    return () => {
      observer.disconnect();
    };
  }, []);

  return { measureRef, wide };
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
  /** The instant ages and silences are measured against. Defaults to the shared 1 s display clock. */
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
   * Sentence the Table shows when no row matches the filters in force. Omitted,
   * the queue says "No alerts match these filters."; a caller whose empty state
   * needs different wording passes its own.
   */
  emptyMessage?: string;
  /**
   * The states the State filter offers and the wording of its no-state option.
   * Omitted, the filter offers all four machine states under "All states"; the
   * Active view passes the open states, because a resolved instance is not part
   * of the queue it renders.
   */
  stateScope?: AlertStateScope;
}

/* ============================================================================
 * Cells shared by both layouts
 * ========================================================================== */

/** The em dash a column shows for a value the payload did not carry. */
function renderMissingValue(): ReactElement {
  return (
    <span aria-hidden="true" style={MUTED_STYLE}>
      {EM_DASH}
    </span>
  );
}

/**
 * A row's identity: the rule's name and, beneath it, the instance's target.
 * One row is one `(host, rule, target)` instance, and the target is what tells
 * two instances of one rule apart (plan 0.4.6).
 */
function renderAlertIdentity(row: AlertWithContext): ReactElement {
  const target = describeTarget(row);
  return (
    <span style={ALERT_CELL_STYLE}>
      <span style={ALERT_NAME_STYLE}>{row.rule.name}</span>
      <span style={TARGET_STYLE} title={target.full}>
        {target.shown}
      </span>
    </span>
  );
}

/**
 * The host link. A link rather than a row click handler: an anchor is natively
 * focusable and answers Enter, which is the column's keyboard path. `Link`
 * comes from `react-router` — `react-router-dom` is not a dependency (plan
 * 0.2.3). The name stays on one line and truncates with the full text in the
 * `title`, so a long host name neither wraps mid-word nor widens its column.
 */
function renderHostLink(row: AlertWithContext, compact: boolean): ReactElement {
  return (
    <Link
      to={`/hosts/${encodeURIComponent(row.host.id)}`}
      title={row.host.name}
      style={compact ? COMPACT_HOST_LINK_STYLE : HOST_LINK_STYLE}
    >
      {row.host.name}
    </Link>
  );
}

/** A rule's severity badge, the same in both layouts. */
function renderSeverityBadge(row: AlertWithContext): ReactElement {
  return (
    <StatusBadge tone={alertSeverityTone(row.instance.severity)} label={row.instance.severity} />
  );
}

/**
 * The instance's state as a badge (findings F13/F72). The tone comes from
 * `alertStateTone`, so firing is critical red, acknowledged warning and
 * pending neutral, and the queue can be scanned for state the way it is
 * scanned for severity (plan 0.6.2, 0.7.5).
 */
function renderStateBadge(row: AlertWithContext): ReactElement {
  return (
    <StatusBadge
      tone={alertStateTone(row.instance.state)}
      label={alertStateLabel(row.instance.state)}
    />
  );
}

/**
 * The state cell of the full layout: the state badge and, when the instance is
 * silenced, the `silenced` badge beside it — a silence is an overlay on the
 * state rather than a state of its own (plan 0.4.6), so it stays neutral.
 */
function renderStateCell(row: AlertWithContext, now: number): ReactElement {
  return (
    <span style={STATE_CELL_STYLE}>
      {renderStateBadge(row)}
      {activeSilenceMs(row.instance, now) === null ? null : (
        <StatusBadge tone="neutral" label={SILENCED_BADGE_LABEL} />
      )}
    </span>
  );
}

/** The age: a `<time>` naming the instant the shown duration is measured from. */
function renderAgeMoment(row: AlertWithContext, now: number): ReactElement {
  const moment = ageMomentOf(row.instance, now);
  return (
    <time dateTime={moment.dateTime} style={AGE_STYLE} title={moment.title}>
      {moment.text}
    </time>
  );
}

/**
 * The observed reading, or the em dash for one the payload did not carry. The
 * value and the breach count both come from the instance's `alert_rule_state`
 * row (plan 0.7.2): the control plane carries them while the instance is open
 * and sends `null` once it is resolved, and a fabricated zero would read as a
 * measurement (plan 0.14.1).
 */
function renderObservedReading(row: AlertWithContext): ReactElement {
  const observed = readObservedValue(row.instance);
  if (observed === null) {
    return renderMissingValue();
  }
  return (
    // `title` carries the exact number the formatted reading rounds.
    <span style={NUMERIC_STYLE} title={String(observed)}>
      {formatObservedValue(observed, row.rule.unit)}
    </span>
  );
}

/**
 * The threshold the observed reading is compared to, as its own muted line:
 * `vs > 90 %` under the reading it qualifies (finding F14). Rendered whether
 * or not the payload carried a reading, because the rule's boundary is known
 * either way.
 */
function renderThreshold(row: AlertWithContext): ReactElement {
  return (
    <span style={THRESHOLD_STYLE}>{`${THRESHOLD_PREFIX}${alertThresholdText(row.rule)}`}</span>
  );
}

/** The consecutive-breaching count the evaluator recorded, or the em dash. */
function renderBreachCount(row: AlertWithContext): ReactElement {
  const breaches = readBreachCount(row.instance);
  if (breaches === null) {
    return renderMissingValue();
  }
  return (
    <span style={NUMERIC_STYLE} title={BREACH_COUNT_TITLE}>
      {breaches}
    </span>
  );
}

/**
 * When an active silence ends, or `null` when the instance is not silenced.
 * Silence suppresses delivery, not visibility: a silenced instance keeps its
 * row and states when its suppression ends (plan 0.4.6).
 */
function renderSilenceMoment(row: AlertWithContext, now: number): ReactElement | null {
  const untilMs = activeSilenceMs(row.instance, now);
  if (untilMs === null) {
    return null;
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
}

/* ============================================================================
 * Columns
 * ========================================================================== */

/**
 * The full layout's columns in display order. `actions` adds the last column
 * and changes nothing else: the History view that passes no actions gets the
 * same columns of facts without an empty trailing cell.
 */
function buildWideColumns(
  now: number,
  actions: ((row: AlertWithContext) => ReactNode) | undefined,
): TableColumn<AlertWithContext>[] {
  const columns: TableColumn<AlertWithContext>[] = [
    {
      key: 'alert',
      header: tableHeader(COLUMN_HEADERS.alert),
      width: COLUMN_WIDTHS.alert,
      render: (row) => renderAlertIdentity(row),
    },
    {
      key: 'host',
      header: tableHeader(COLUMN_HEADERS.host),
      width: COLUMN_WIDTHS.host,
      render: (row) => renderHostLink(row, false),
    },
    {
      key: 'severity',
      header: tableHeader(COLUMN_HEADERS.severity),
      width: COLUMN_WIDTHS.severity,
      render: (row) => renderSeverityBadge(row),
    },
    {
      key: 'state',
      header: tableHeader(COLUMN_HEADERS.state),
      width: COLUMN_WIDTHS.state,
      render: (row) => renderStateCell(row, now),
    },
    {
      key: 'age',
      header: tableHeader(COLUMN_HEADERS.age),
      width: COLUMN_WIDTHS.age,
      render: (row) => renderAgeMoment(row, now),
    },
    {
      key: 'observed',
      header: tableHeader(COLUMN_HEADERS.observed),
      align: 'right',
      width: COLUMN_WIDTHS.observed,
      render: (row) => (
        <span style={OBSERVED_CELL_STYLE}>
          {renderObservedReading(row)}
          {renderThreshold(row)}
        </span>
      ),
    },
    {
      key: 'breaches',
      header: tableHeader(COLUMN_HEADERS.breaches),
      align: 'right',
      width: COLUMN_WIDTHS.breaches,
      render: (row) => renderBreachCount(row),
    },
    {
      key: 'silence',
      header: tableHeader(COLUMN_HEADERS.silence),
      width: COLUMN_WIDTHS.silence,
      render: (row) => renderSilenceMoment(row, now) ?? renderMissingValue(),
    },
  ];

  if (actions !== undefined) {
    columns.push({
      key: 'actions',
      header: tableHeader(COLUMN_HEADERS.actions),
      width: COLUMN_WIDTHS.actions,
      render: (row) => actions(row),
    });
  }

  return columns;
}

/**
 * The compact layout's columns: the nine columns of the full layout cannot fit
 * a narrow container, and the `Table` primitive's horizontal scrollbar sits
 * below the fold where nothing points to it, so one cell carries the row's
 * whole identity — rule, target, host, badges, reading, age and silence — and
 * the actions sit beside it where they stay on screen. The History view that
 * passes no actions gets the single cell alone.
 */
function buildCompactColumns(
  now: number,
  actions: ((row: AlertWithContext) => ReactNode) | undefined,
): TableColumn<AlertWithContext>[] {
  const alertColumn: TableColumn<AlertWithContext> = {
    key: 'alert',
    header: tableHeader(COLUMN_HEADERS.alert),
    width: actions === undefined ? SINGLE_COLUMN_WIDTH : COMPACT_COLUMN_WIDTHS.alert,
    render: (row) => {
      const target = describeTarget(row);
      return (
        <span style={COMPACT_CELL_STYLE}>
          <span style={COMPACT_ALERT_NAME_STYLE}>{row.rule.name}</span>
          <span style={COMPACT_TARGET_STYLE} title={target.full}>
            {target.shown}
          </span>
          {renderHostLink(row, true)}
          <span style={BADGE_ROW_STYLE}>
            {renderSeverityBadge(row)}
            {renderStateBadge(row)}
            {activeSilenceMs(row.instance, now) === null ? null : (
              <StatusBadge tone="neutral" label={SILENCED_BADGE_LABEL} />
            )}
          </span>
          <span style={FACTS_ROW_STYLE}>
            {renderObservedReading(row)}
            {renderThreshold(row)}
            {renderAgeMoment(row, now)}
            {renderSilenceMoment(row, now)}
          </span>
        </span>
      );
    },
  };

  if (actions === undefined) {
    return [alertColumn];
  }

  return [
    alertColumn,
    {
      key: 'actions',
      header: tableHeader(COLUMN_HEADERS.actions),
      width: COMPACT_COLUMN_WIDTHS.actions,
      render: (row) => actions(row),
    },
  ];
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
 * the rows themselves arrive already scoped by the page. Every control reads
 * its selection from `filters` — including the Window filter, whose options are
 * `All time` (no `from`/`to` at all, what the page mounts with) and the five
 * ranges, each written as the range's relative look-back in `from` with no `to`
 * bound so the server anchors the upper bound at request time — so a control
 * can never name a window the query is not running under.
 * The width the table's own box was last measured at, which decides between the
 * full and the compact layouts, is the only local state.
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
  emptyMessage = EMPTY_MESSAGE,
  stateScope,
}: AlertTableProps): ReactElement {
  const { measureRef, wide } = useWideLayout();

  // One instant per render: every row's age and every silence is measured
  // against the same moment. The shared 1 s clock redraws the ages between the
  // screen's 30 s polls.
  const liveNow = useNow();
  const nowMs = now ?? liveNow;
  const currentWindow = rangeFromWindow(filters) ?? ANY_VALUE;
  const errorMessage = error === null || error === '' ? null : error;
  const scope = stateScope ?? DEFAULT_STATE_SCOPE;
  const columns = wide ? buildWideColumns(nowMs, actions) : buildCompactColumns(nowMs, actions);

  const handleStateChange = (event: ChangeEvent<HTMLSelectElement>): void => {
    onFiltersChange(withState(filters, event.target.value));
  };

  const handleHostChange = (event: ChangeEvent<HTMLSelectElement>): void => {
    onFiltersChange(withHost(filters, event.target.value));
  };

  const handleRangeChange = (event: ChangeEvent<HTMLSelectElement>): void => {
    if (event.target.value === ANY_VALUE) {
      onFiltersChange(withoutWindow(filters));
      return;
    }
    const option = RANGE_OPTIONS.find((candidate) => candidate.value === event.target.value);
    if (option === undefined) {
      return;
    }
    // A relative look-back rather than the pair taken at this click: the server
    // anchors the upper bound at request time, so the poll and every push
    // refetch read the freshest window of that length (plan 0.4.5). Only `from`
    // is ever sent: the server picks the resolution from the window, so no
    // `step`, `bucket` or `resolution` parameter is produced (plan 0.6.4).
    onFiltersChange(withLookbackWindow(filters, option.value));
  };

  return (
    <div ref={measureRef} style={CONTAINER_STYLE}>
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
          <Select value={currentWindow} onChange={handleRangeChange}>
            <option value={ANY_VALUE}>{ANY_WINDOW_LABEL}</option>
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
          empty={<StateMessage kind="empty" message={emptyMessage} />}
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
