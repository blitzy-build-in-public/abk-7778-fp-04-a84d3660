/**
 * HostTable — the fleet overview's table of hosts (plan 0.6.2, 0.7.1, 0.7.5).
 *
 * One row per host the screen's fleet read returned: the host's name and labels,
 * the status the backend reports, its CPU trend over the requested window, the
 * age of its last report, its open alert count and its clock skew. The Trend
 * column renders `Sparkline` (plan 0.6.2, "Sparkline in a host row") and exists
 * only when the screen supplies the per-host series through the `trends` prop: a
 * table mounted without it keeps the five columns that need no series. Three
 * rules shape everything below.
 *
 * - A host that stopped reporting is named, not inferred from a colour: the
 *   status word is always the backend's `status`, and a host past 1.5 report
 *   intervals gains a visible `not reporting` badge beside the age of its last
 *   report (plan 0.4.6, 0.7.5). A `down` host keeps its age too — the pairing of
 *   state and age is what an operator needs.
 * - The component is presentational. Hosts arrive as props from the query the
 *   screen owns (plan 0.4.5, 0.14.1); nothing here fetches, subscribes or polls.
 *   The one timer is the shared `useNow` display clock (`hooks/useNow.ts`), a
 *   one-second tick that redraws the age labels between reports.
 * - Every colour, length, font and radius comes from `theme.ts` (plan 0.6.5).
 *   The table itself is the `Table` primitive and every state is a badge or a
 *   state message, so no raw `<table>` or control exists in this file.
 */
import type { CSSProperties, ReactElement, ReactNode } from 'react';
import { useNavigate } from 'react-router';

import type { HostLabels, HostStatus, HostSummary, SeriesPoint } from '../../api/types';
import { Sparkline } from '../../components/charts/DeferredCharts';
import type { SparklineTone } from '../../components/charts/Sparkline';
import { StatusBadge, hostStatusLabel, hostStatusTone } from '../../components/ui/Badge';
import { Table } from '../../components/ui/Table';
import type { TableColumn } from '../../components/ui/Table';
import { useNow } from '../../hooks/useNow';
import { colors, fonts, fontSizes, lineHeight, space } from '../../theme';

/* ============================================================================
 * Public constants
 * ========================================================================== */

/**
 * Report interval a host is assumed to keep when its own has not been read yet
 * (plan 0.7.2: `hosts.report_interval_seconds` defaults to 30).
 */
export const DEFAULT_REPORT_INTERVAL_SECONDS = 30;

/**
 * How many report intervals of silence a host may accumulate before the table
 * marks it `not reporting`. Plan 0.4.6 uses the same 1.5 intervals for the
 * liveness sweep that moves a host to `degraded`, so the mark and the backend
 * agree on where silence begins.
 */
export const NOT_REPORTING_INTERVAL_FACTOR = 1.5;

/**
 * Clock offset above which the table warns (plan 0.4.2: an offset beyond 60
 * seconds drives the `clock_skew` warning, derived at read time from
 * `clock_offset_ms` alone).
 */
export const CLOCK_SKEW_WARNING_MS = 60_000;

/* ============================================================================
 * Internal constants — values that are not design tokens
 * ========================================================================== */

/** Milliseconds in a second: a unit conversion, not a design value. */
const MS_PER_SECOND = 1_000;

/** Unit conversions for the age label: seconds in a minute, an hour and a day. */
const SECONDS_PER_MINUTE = 60;
const SECONDS_PER_HOUR = 3_600;
const SECONDS_PER_DAY = 86_400;
const HOURS_PER_DAY = 24;

/** Accessible name of the table, rendered as its `<caption>`. */
const CAPTION = 'Fleet hosts';

/**
 * Empty-state sentence: it names the action that fixes an empty fleet rather
 * than stating the obvious (plan 0.7.5).
 */
const EMPTY_MESSAGE = 'No hosts enrolled yet — create a host in Settings and install its agent.';

/** Tooltip of the open-alert count. */
const OPEN_ALERTS_TITLE = 'open alert instances';

/** Tooltip of the clock-skew badge: the one field the warning is derived from. */
const CLOCK_SKEW_TITLE = 'derived from clock_offset_ms';

/** Visible label of the stale-host marker: silent past 1.5 report intervals, or never reported. */
const NOT_REPORTING_LABEL = 'not reporting';

/** Age label of a host that has never reported. */
const NEVER_REPORTED_LABEL = 'never reported';

/** Placeholder in the clock column for a host whose offset is within tolerance. */
const NO_CLOCK_SKEW = '—';

/** Header of the trend column; rendered only when the screen supplies `trends`. */
const TREND_HEADER = 'Trend';

/** Placeholder in the trend column for a host the `trends` map holds no entry for. */
const NO_TREND_PLACEHOLDER = '—';

/** Tooltip of the trend placeholder, saying why the cell holds no sparkline. */
const NO_TREND_TITLE = 'No CPU trend series available for this host';

/** Most labels shown on a row before the rest are counted. */
const MAX_VISIBLE_LABELS = 2;

/**
 * Column widths, as percentages of the table: the caller's own geometry,
 * forwarded verbatim by `Table` to the header and body cells. Widths are layout
 * rather than design values, and they sum to the full table width.
 */
const COLUMN_WIDTHS = {
  name: '32%',
  status: '16%',
  lastReport: '24%',
  openAlerts: '14%',
  clock: '14%',
} as const;

/**
 * The same geometry with the Trend column inserted after Status: the five
 * columns above give up the room it takes, and these also sum to the full table
 * width.
 */
const TREND_COLUMN_WIDTHS = {
  name: '24%',
  status: '12%',
  trend: '20%',
  lastReport: '19%',
  openAlerts: '12%',
  clock: '13%',
} as const;

/* ============================================================================
 * Styles — theme.ts tokens only (plan 0.6.5)
 * ========================================================================== */

/**
 * The host name and its muted label summary share one row of the cell,
 * `space[2]` apart: a single line is what keeps every host row the same height
 * whether or not the host carries labels. Neither span may wrap, so the row can
 * never become two.
 */
const NAME_CELL_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'row',
  alignItems: 'baseline',
  gap: space[2],
  minWidth: 0,
};

/**
 * The host name stays on one line: `Table`'s body cells wrap on
 * `overflow-wrap: break-word`, which in the six-column geometry (name 24 %) at
 * 768 px splits a hyphenated name such as `qa-empty-host` over three lines. With
 * `nowrap` the column's min-content width is the whole name, so typical names
 * fit compactly and a name too long for the screen widens the table into
 * `Table`'s own horizontal scroll region instead of collapsing the column. The
 * inline label summary beside it makes the same trade: a name or a label
 * summary wider than the column widens the table into that same scroll region
 * instead of wrapping and growing the row.
 */
const NAME_STYLE: CSSProperties = {
  color: colors.text,
  whiteSpace: 'nowrap',
};

/**
 * The label summary sits on the name's line, on the smallest muted type step so
 * the name leads. It cannot wrap: a summary wrapped onto a second line would
 * make a labelled row taller than its unlabelled neighbours.
 */
const LABELS_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.normal,
  whiteSpace: 'nowrap',
};

/**
 * The age and its stale marker share one row, and on a narrow column what
 * wraps is the marker alone: the `not reporting` badge moves to a second line
 * while the age itself stays whole (see `AGE_STYLE`).
 */
const AGE_CELL_STYLE: CSSProperties = {
  display: 'inline-flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  gap: space[2],
  minWidth: 0,
};

/**
 * Monospace age: digits that do not shift the layout as the seconds tick, and
 * one line. At 768 px the six-column geometry gives the Last report cell about
 * 84 px of content box, so `never reported` breaks at its space into a second
 * 21 px line box and a row whose age is the tallest cell grows to 58 px where
 * its neighbours are 40 px. With `nowrap` the column's min-content width is
 * the whole label, the same trade `NAME_STYLE` makes for the host name: the
 * table widens into `Table`'s own horizontal scroll region rather than
 * collapsing the age, and only the stale marker beside it may wrap.
 */
const AGE_STYLE: CSSProperties = {
  fontFamily: fonts.mono,
  whiteSpace: 'nowrap',
};

/** Muted placeholder in the clock column. */
const MUTED_STYLE: CSSProperties = {
  color: colors.textMuted,
};

/**
 * Alert counts are right-aligned, so the column of digits reads as a column.
 * A non-zero count paints `colors.criticalText`, never `colors.critical`:
 *
 * A11Y: the status fill measures 2.76:1 on `bg` and 2.26:1 on `surface`, below
 * the WCAG AA 4.5:1 minimum for normal-size text `theme.ts` records for this
 * pair, and the banded rows put this cell on both fills (`Table`'s `rowStyle`
 * alternates `surface` and `bg`). `criticalText` measures 6.45:1 on `bg` and
 * 5.29:1 on `surface` — the text tone of the status, the same substitution
 * `theme.ts` documents and `LogViewer`, `StateMessage` and `Field` follow. The
 * status fill stays reserved for status marks (AAP 0.7.5). A zero count stays
 * muted.
 */
const ALERT_COUNT_BASE_STYLE: CSSProperties = {
  fontFamily: fonts.mono,
};

/* ============================================================================
 * Report age, staleness and clock skew
 * ========================================================================== */

/**
 * The interval one host reports at, in milliseconds.
 *
 * A configured interval that is not a finite positive number — an unset,
 * zeroed, negative or corrupted value — falls back to
 * `DEFAULT_REPORT_INTERVAL_SECONDS`, so the staleness arithmetic below can
 * never produce `NaN` and quietly mark every host as reporting.
 */
export function reportIntervalMs(host: HostSummary): number {
  const configured = host.report_interval_seconds;
  const seconds =
    Number.isFinite(configured) && configured > 0 ? configured : DEFAULT_REPORT_INTERVAL_SECONDS;
  return seconds * MS_PER_SECOND;
}

/**
 * How long ago the host last reported, in milliseconds, or `null` when it never
 * has.
 *
 * `last_report_at` is the backend's receipt time (`HostSummary`), an ISO-8601
 * string; a null, empty or unparseable value means the host has never had a
 * report accepted and has no age to state. A negative age means the host's
 * clock is ahead of the browser's, which is skew rather than silence, so it is
 * clamped to `0` and the host is not treated as stale.
 */
export function reportAgeMs(host: HostSummary, now: number): number | null {
  const lastReportAt = host.last_report_at;
  if (typeof lastReportAt !== 'string' || lastReportAt === '') {
    return null;
  }
  const reportedAt = Date.parse(lastReportAt);
  if (!Number.isFinite(reportedAt)) {
    return null;
  }
  const age = now - reportedAt;
  if (!Number.isFinite(age)) {
    return null;
  }
  return age < 0 ? 0 : age;
}

/**
 * True when the host has been silent for longer than
 * `NOT_REPORTING_INTERVAL_FACTOR` report intervals — or has never reported.
 *
 * `pending`, `auth_failed` and `disabled` are excluded: they are states the
 * backend has already named, not silent hosts. A host that has not finished
 * enrolling, an agent whose token no longer authenticates and an
 * administratively disabled host each have a status of their own, and a second
 * "not reporting" mark beside it would claim a silence that is not what
 * happened.
 */
export function isNotReporting(host: HostSummary, now: number): boolean {
  if (host.status === 'pending' || host.status === 'auth_failed' || host.status === 'disabled') {
    return false;
  }
  const age = reportAgeMs(host, now);
  if (age === null) {
    return true;
  }
  return age > NOT_REPORTING_INTERVAL_FACTOR * reportIntervalMs(host);
}

/**
 * A compact duration: the two largest units that apply, so `12s`, `4m 12s`,
 * `2h 5m` or `3d 2h`. No date library is installed and no locale may change
 * what a row reads, so the arithmetic and the wording are inline.
 */
function formatDuration(ms: number): string {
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
 * The age of the host's last report as the table shows it: `never reported`
 * for a host that has none, otherwise a compact duration ending in ` ago`.
 */
export function reportAgeLabel(host: HostSummary, now: number): string {
  const age = reportAgeMs(host, now);
  if (age === null) {
    return NEVER_REPORTED_LABEL;
  }
  return `${formatDuration(age)} ago`;
}

/**
 * True when the host's reported clock offset is beyond
 * `CLOCK_SKEW_WARNING_MS` in either direction (plan 0.4.2). A host that has
 * reported no offset has no skew.
 */
export function hasClockSkew(host: HostSummary): boolean {
  return Math.abs(host.clock_offset_ms ?? 0) > CLOCK_SKEW_WARNING_MS;
}

/**
 * The skew as the badge words it: signed whole seconds of the same
 * `clock_offset_ms` the warning is derived from, e.g. `clock skew +72s`.
 */
export function clockSkewLabel(host: HostSummary): string {
  const wholeSeconds = Math.round((host.clock_offset_ms ?? 0) / MS_PER_SECOND);
  const sign = wholeSeconds < 0 ? '-' : '+';
  return `clock skew ${sign}${Math.abs(wholeSeconds)}s`;
}

/**
 * Tooltip of the stale marker: the rule the predicate applies, in the host's
 * own terms — its configured interval rather than the default.
 */
function notReportingTitle(host: HostSummary): string {
  const intervalSeconds = reportIntervalMs(host) / MS_PER_SECOND;
  return `no report for more than ${NOT_REPORTING_INTERVAL_FACTOR} × ${intervalSeconds} s`;
}

/* ============================================================================
 * Client clock
 * ========================================================================== */

/**
 * The shared one-second display clock, re-exported so a screen that already
 * imports the fleet table keeps taking its clock from here — the fleet page
 * reads `useNow` from this module and so runs the same 1 s tick as the host
 * header and the alert queue (`hooks/useNow.ts`, plan 0.7.5).
 */
export { useNow };

/* ============================================================================
 * Cell contents
 * ========================================================================== */

/**
 * The label summary beside a host's name: up to `MAX_VISIBLE_LABELS` labels as
 * `key=value`, then `+N more` when the host carries more.
 *
 * Keys are sorted so the two labels a row shows do not change from one refetch
 * to the next. A host with no labels — the field is a record the wire may send
 * empty or omit — has no label summary at all.
 */
function labelSummary(labels: HostLabels | null | undefined): string | null {
  if (labels === null || labels === undefined) {
    return null;
  }
  const entries = Object.entries(labels).sort(([left], [right]) => {
    if (left === right) {
      return 0;
    }
    return left < right ? -1 : 1;
  });
  if (entries.length === 0) {
    return null;
  }
  const shown = entries
    .slice(0, MAX_VISIBLE_LABELS)
    .map(([key, value]) => `${key}=${value}`)
    .join(' ');
  const hidden = entries.length - MAX_VISIBLE_LABELS;
  return hidden > 0 ? `${shown} +${hidden} more` : shown;
}

/* ============================================================================
 * Trend column
 * ========================================================================== */

/**
 * The sparkline tone of a row, mapped through `hostStatusTone` — the one
 * status → tone mapping, whose own switch is exhaustive over `HostStatus`, so a
 * status added later fails to compile there. `SparklineTone` has no `'down'`,
 * which folds onto `'critical'`: the same colour under the chart's name for it
 * (plan 0.6.2, 0.7.5).
 */
function trendTone(status: HostStatus): SparklineTone {
  const tone = hostStatusTone(status);
  switch (tone) {
    case 'up':
    case 'warning':
    case 'critical':
    case 'neutral':
      return tone;
    case 'down':
      return 'critical';
  }
}

/**
 * The Trend column (plan 0.6.2, "Sparkline in a host row"): the host's CPU trend
 * over the window the screen requested, in the row's status tone, or a muted
 * placeholder when `trends` holds no entry for that host — a host the caller's
 * map does not cover. Never a `no data` chart in that case: it would claim the
 * host reported nothing, which this column cannot know. `Sparkline` renders
 * `no data` itself once a supplied series holds fewer than two usable samples
 * (plan 0.7.5), which is how a host that reported nothing in the window is
 * shown.
 */
function trendColumn(trends: ReadonlyMap<string, SeriesPoint[]>): TableColumn<HostSummary> {
  return {
    key: 'trend',
    header: TREND_HEADER,
    width: TREND_COLUMN_WIDTHS.trend,
    render: (host) => {
      const series = trends.get(host.id);
      if (series === undefined) {
        return (
          // The same "nothing to show here" placeholder the clock column uses,
          // so a row without a series reads as nothing to show rather than as an
          // empty chart.
          <span aria-hidden="true" style={MUTED_STYLE} title={NO_TREND_TITLE}>
            {NO_TREND_PLACEHOLDER}
          </span>
        );
      }
      return (
        <Sparkline
          data={series}
          tone={trendTone(host.status)}
          // The fleet overview requests the 1 h window (plan 0.6.4 range rule),
          // which the server serves from the raw bucket, so these points are the
          // host's own reports.
          label={`CPU last hour for ${host.name}`}
        />
      );
    },
  };
}

/* ============================================================================
 * Props
 * ========================================================================== */

/** Props of {@link HostTable}. */
export interface HostTableProps {
  /** Hosts in view, as the screen's fleet read returned them. */
  hosts: HostSummary[];
  /** True while the fleet query is fetching; forwarded to `Table` as its loading state. */
  loading?: boolean;
  /** Empty-state content; omitted, the table names the action that enrols a host. */
  empty?: ReactNode;
  /**
   * Per-host CPU series of the requested window, keyed by host id, as the fleet
   * overview's aggregate summary read delivered them. Omitted, the Trend column
   * is not rendered at all (plan 0.6.2).
   */
  trends?: ReadonlyMap<string, SeriesPoint[]>;
}

/* ============================================================================
 * Component
 * ========================================================================== */

/**
 * The fleet host table. `useNow` is called once per render of the table and the
 * resulting clock is passed into the column renderers, so a fleet of 200 hosts
 * runs one interval rather than 200.
 */
export function HostTable({ hosts, loading, empty, trends }: HostTableProps): ReactElement {
  const navigate = useNavigate();
  const now = useNow();
  // The six-column geometry when the screen supplied the trend series, the
  // original five otherwise: each sum to the full table width.
  const widths = trends === undefined ? COLUMN_WIDTHS : TREND_COLUMN_WIDTHS;

  const columns: TableColumn<HostSummary>[] = [
    {
      key: 'name',
      header: 'Name',
      width: widths.name,
      render: (host) => {
        const labels = labelSummary(host.labels);
        return (
          <span style={NAME_CELL_STYLE}>
            <span style={NAME_STYLE}>{host.name}</span>
            {labels === null ? null : <span style={LABELS_STYLE}>{labels}</span>}
          </span>
        );
      },
    },
    {
      key: 'status',
      header: 'Status',
      width: widths.status,
      render: (host) => (
        // The status word is always the backend's own `status`, spelled for the
        // screen by `hostStatusLabel`; the age column beside it says how fresh
        // it is and never re-derives the state.
        <StatusBadge tone={hostStatusTone(host.status)} label={hostStatusLabel(host.status)} />
      ),
    },
    // The Trend column sits between Status and Last report, and only when the
    // screen supplied the series: without `trends` the table keeps its five
    // columns rather than showing an empty one.
    ...(trends === undefined ? [] : [trendColumn(trends)]),
    {
      key: 'last-report',
      header: 'Last report',
      width: widths.lastReport,
      render: (host) => (
        <span style={AGE_CELL_STYLE}>
          <time dateTime={host.last_report_at ?? undefined} style={AGE_STYLE}>
            {reportAgeLabel(host, now)}
          </time>
          {isNotReporting(host, now) ? (
            <StatusBadge
              tone="warning"
              label={NOT_REPORTING_LABEL}
              title={notReportingTitle(host)}
            />
          ) : null}
        </span>
      ),
    },
    {
      key: 'open-alerts',
      header: 'Open alerts',
      align: 'right',
      width: widths.openAlerts,
      render: (host) => (
        <span
          title={OPEN_ALERTS_TITLE}
          style={{
            ...ALERT_COUNT_BASE_STYLE,
            color: host.open_alerts > 0 ? colors.criticalText : colors.textMuted,
          }}
        >
          {host.open_alerts}
        </span>
      ),
    },
    {
      key: 'clock',
      header: 'Clock',
      width: widths.clock,
      render: (host) =>
        hasClockSkew(host) ? (
          <StatusBadge tone="warning" label={clockSkewLabel(host)} title={CLOCK_SKEW_TITLE} />
        ) : (
          // A decorative placeholder for "nothing to report here": the column
          // would otherwise be a run of blank cells that read as missing data.
          <span aria-hidden="true" style={MUTED_STYLE}>
            {NO_CLOCK_SKEW}
          </span>
        ),
    },
  ];

  return (
    <Table
      columns={columns}
      rows={hosts}
      rowKey={(host) => host.id}
      empty={empty ?? EMPTY_MESSAGE}
      loading={loading}
      onRowClick={(host) => {
        // `NavigateFunction` returns a promise under the data router and nothing
        // under the declarative one; a row click has no result to await, so the
        // value is deliberately discarded rather than left floating.
        void navigate(`/hosts/${host.id}`);
      }}
      caption={CAPTION}
    />
  );
}

/**
 * Default export alongside the named one: the folder's modules are named
 * exports, and a default import resolves to the same component.
 */
export default HostTable;
