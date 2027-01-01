/**
 * Per-host SLA report table — the contractual availability panel of the
 * Uptime & SLA screen (AAP 0.7.3, 0.7.5, 0.4.4, 0.4.6, 0.11.1).
 *
 * The panel renders `GET /api/v1/reports/sla`: one row per host in scope and
 * the fleet's time-weighted roll-up as the first row of the same table, so an
 * operator reads the aggregate in the same units as the hosts beneath it. The
 * roll-up's Available, Total and Downtime figures are sums of the per-host rows
 * — host-time, so a one-hour window over three hosts totals up to three hours
 * — while its availability percentage and target verdict are time-weighted
 * from those sums. The row's three duration cells therefore carry a muted `sum`
 * qualifier before the value, the CSV projection states the same words, and the
 * footnote spells the rule out.
 *
 * The rule this component exists to keep true: contractual availability is the
 * interval-derived `availability_percent` — computed from `host_status_events`
 * in PostgreSQL — and `reconciled_sample_count` is an InfluxDB sample count
 * carried only so an operator can see whether the sample history agrees with
 * the interval history. The two never mix here:
 *
 * - The availability column is headed "Availability (intervals)" and carries
 *   `availability_percent` and nothing else. The figure is printed with
 *   `formatAvailabilityPercent`, which widens past two decimals only as far as
 *   the Target column's raw comparison needs, so a row can never show
 *   `99.90%` beside "below target" for a 99.9 % target (`99.897%` instead).
 *   That same raw comparison tints the figure: a finite percentage below
 *   `report.target` is drawn in `colors.criticalText`, the readable critical
 *   tone the summary's availability figure uses, while a row that meets the
 *   target keeps `colors.text` and a non-finite figure (the em dash) is never
 *   painted as a shortfall. The tint reinforces the Target badge's words and
 *   is never the only cue.
 * - The reconciliation column is headed "Reconciliation (samples)"; its cells
 *   read `2,880 samples` with the unit muted, its column caption names InfluxDB
 *   and calls it a cross-check only, and the footnote under the table repeats
 *   the reading. A `null` count renders `—` with `not available`, never `0`: a
 *   null means the store did not answer, which is not the same as zero
 *   samples.
 * - Nothing is computed from that count, the rows are never sorted by it, and
 *   no total of it is emitted — the fleet row shows a dash with its own label
 *   rather than a sum.
 *
 * The component is presentational. `UptimePage` owns the queries, the window
 * and the host scope, and passes the report, the loading flag, the failure
 * sentence and the retry handler down. Nothing here polls, subscribes or talks
 * to a socket: the SLA report is per-query by design (AAP 0.4.5).
 *
 * The table is also the screen's export projection. `slaReportCsv` serialises
 * the report as RFC 4180 CSV from the very rows and figures the cells render —
 * the fleet roll-up first, then each host worst availability first — so the
 * file and the screen cannot state different rows, figures or units, and
 * `slaCsvFilename` names the download from the report's window. `UptimePage`
 * owns the control that downloads it, and nothing is exported from the server:
 * the rows are already here.
 *
 * Two presentations, chosen by the measured width of the panel body rather
 * than by a viewport media query — what has to hold the report is the panel,
 * and the sidebar and gutters give the same viewport different panel widths.
 * From `WIDE_LAYOUT_MIN_PX` up the report is the ten-column table; below it the
 * same rows, in the same order, become stacked cards carrying every column of
 * the table as a labelled figure. Nothing is dropped at a narrow width: a
 * 375-wide screen reads the same ten figures a 1,280-wide viewport shows as
 * columns (AAP 0.7.5). The measurement is a `ResizeObserver` on the panel body,
 * with the width unknown — so wide — until one arrives, because the table is
 * the better reading whenever the panel can hold it.
 *
 * Four states, in order of precedence: a failed request, a first load with no
 * report yet, a report whose `per_host` is empty (through the `Table`
 * primitive's own empty surface on a wide panel and the same `StateMessage` on
 * a narrow one, so neither presentation shows an empty body), and the report
 * itself. A refetch over a report already on screen keeps the rows visible
 * rather than blanking them.
 *
 * Every colour, spacing, font size, font weight and line height comes from
 * `theme.ts` (AAP 0.6.5), and this file writes no raw table, button, input or
 * select element — those live in the UI primitives under `components/ui/`.
 */
import type { CSSProperties, ReactElement } from 'react';
import { useLayoutEffect, useMemo, useRef, useState } from 'react';

import type { SlaFleetReport, SlaHostReport, SlaReportResponse } from '../../api/types';
import { StatusBadge } from '../../components/ui/Badge';
import { Card } from '../../components/ui/Card';
import { StateMessage } from '../../components/ui/StateMessage';
import { Table } from '../../components/ui/Table';
import type { TableAlign, TableColumn } from '../../components/ui/Table';
import {
  colors,
  fonts,
  fontSizes,
  fontWeights,
  lineHeight,
  radii,
  space,
  spacePx,
} from '../../theme';
import {
  formatAvailabilityPercent,
  formatCount,
  formatDurationSeconds,
  formatTargetPercent,
} from './UptimeSummary';

/* ============================================================================
 * Props
 * ========================================================================== */

/**
 * Props of {@link SlaReportTable}. Every figure arrives already fetched: the
 * table renders what it is handed and asks for nothing.
 */
export interface SlaReportTableProps {
  /**
   * The SLA report as `GET /api/v1/reports/sla` returned it. `undefined` until
   * the first response arrives, which is the loading state while `loading` is
   * set and the empty surface once it is not.
   */
  report: SlaReportResponse | undefined;
  /** True while a request is in flight, including a refetch of the visible report. */
  loading?: boolean;
  /** Failure sentence of the last request; an empty string counts as no failure. */
  error?: string | null;
  /** Re-runs the page's query from the error surface's retry action. */
  onRetry?: () => void;
}

/* ============================================================================
 * Wording — labels and sentences, never design values
 * ========================================================================== */

const TITLE = 'SLA report';

/**
 * The host column's heading: the one column that names its row rather than
 * stating a figure. The same word heads it in the table, in the CSV file and
 * in the stacked row cards of the narrow layout.
 */
const HOST_COLUMN_LABEL = 'Host';

/**
 * Accessible name of the table, rendered as its `<caption>` inside the table
 * itself. It names both sources so the reconciliation column cannot be read as
 * the availability figure.
 */
const TABLE_CAPTION =
  'SLA report by host — availability from availability intervals, InfluxDB sample counts as a cross-check only';

/** The `empty` prop of the table and the surface shown before any report arrives. */
const EMPTY_MESSAGE = 'No hosts in scope for this window';

const LOADING_MESSAGE = 'Loading SLA report…';

/** Shown in the header while a new window loads over a report already on screen. */
const UPDATING_LABEL = 'Updating…';

/**
 * The fleet roll-up's row label. "time-weighted" states that the percentage is
 * computed from the summed seconds, not as a mean of the per-host percentages
 * (`SlaFleetReport` in `backend/app/schemas/reports.py`), so a hundred healthy
 * hosts do not outvote one that was down. The row's Available, Total and
 * Downtime durations are sums of the per-host durations, not a window length,
 * which each of those cells states with the muted `sum` qualifier below and the
 * footnote explains.
 */
const FLEET_LABEL = 'Fleet — time-weighted';

/**
 * The muted qualifier directly before the fleet row's duration figures. The
 * backend's `SlaFleetReport` sums `available_seconds`, `total_seconds` and
 * `downtime_seconds` across the hosts in scope (`backend/app/services/sla.py`),
 * so a one-hour window over three hosts carries up to three hours of host-time.
 * The trailing space belongs to the text so the table cell, the narrow card and
 * the CSV field state the same words: `sum 1h 59m`.
 */
const FLEET_SUM_QUALIFIER = 'sum ';

/** Rendered in place of a figure the report does not carry. */
const EM_DASH = '—';

/** Stands in for a mean the window could not measure — never `0s`, which would claim instant response. */
const NOT_MEASURED = 'not measured';

/** Accessible name of a null reconciliation count: the store did not answer. */
const NOT_AVAILABLE_LABEL = 'not available';

/**
 * Accessible name of the fleet row's reconciliation cell: the count is a
 * per-host cross-check and is deliberately not totalled (AAP 0.4.4).
 */
const NOT_TOTALLED_LABEL = 'not totalled — a per-host cross-check only';

/**
 * The fleet row's reconciliation text in the CSV projection. The cell on screen
 * draws a muted `—` explained by `NOT_TOTALLED_LABEL`; a CSV cell carries no
 * accessible name, so the file states the verdict itself, and still emits no
 * total: the count is per host by construction and is never summed (AAP 0.4.4).
 */
const CSV_NOT_TOTALLED = 'not totalled';

/** Target verdict labels, passed to `StatusBadge` which draws them in its status tone. */
const MEETS_TARGET_LABEL = 'meets target';
const BELOW_TARGET_LABEL = 'below target';

/**
 * Row key of the fleet aggregate. A host id is a ULID (Crockford base32, no
 * colon), so this key can never collide with a real host's.
 */
const FLEET_ROW_KEY = 'fleet:time-weighted';

/**
 * The muted line beneath the table: how to read the figures an operator is
 * most likely to confuse, and the two gaps the panel states rather than hides.
 */
const FOOTNOTE =
  'Availability is derived from host availability intervals (host_status_events) for the selected window. ' +
  'The Fleet row’s Available, Total and Downtime figures are sums of the per-host figures across the ' +
  'hosts in scope — host-time, so a one-hour window over three hosts totals up to three hours — while ' +
  'its availability percentage and target verdict are time-weighted from those sums. ' +
  'The Reconciliation column shows the InfluxDB sample count at one-hour resolution for each host as a ' +
  'cross-check only: it is never used to compute availability and it is not totalled for the fleet. ' +
  'The target is a report parameter, not a stored per-host commitment. ' +
  'MTTA and MTTR read “not measured” when no incident in the window was acknowledged or resolved.';

const SECONDS_PER_MINUTE = 60;

/* ============================================================================
 * Rows — one shape for the host rows and the fleet roll-up
 * ========================================================================== */

/** One host's row; `host` is the server's `SlaHostReport` verbatim. */
interface SlaHostRow {
  readonly kind: 'host';
  readonly host: SlaHostReport;
}

/** The fleet roll-up, drawn as the first row of the same table. */
interface SlaFleetRow {
  readonly kind: 'fleet';
  readonly fleet: SlaFleetReport;
}

/** A row of the table: either one host or the fleet aggregate. */
type SlaRow = SlaHostRow | SlaFleetRow;

/**
 * The fields a host row and the fleet roll-up share under identical names and
 * types (`SlaHostReport` / `SlaFleetReport`), so the columns that only read
 * those figures are defined once for both.
 */
type SlaFigures = Pick<
  SlaHostReport,
  | 'available_seconds'
  | 'total_seconds'
  | 'downtime_seconds'
  | 'availability_percent'
  | 'incident_count'
  | 'mtta_seconds'
  | 'mttr_seconds'
>;

/** The figures of a row, whichever kind it is. */
function figuresOf(row: SlaRow): SlaFigures {
  return row.kind === 'fleet' ? row.fleet : row.host;
}

/* ============================================================================
 * Styles — every value is a `theme.ts` token (AAP 0.6.5)
 * ========================================================================== */

/** A cell holding a value over a muted detail line, e.g. downtime and its minutes. */
const STACK_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[1],
  minWidth: 0,
};

/**
 * Minimum content width of the host column: 1.75 of the largest spacing step,
 * 112 px, which is a 136 px column once the cell's 24 px of inline padding is
 * added.
 *
 * The cell needs it: in the auto table layout a column may shrink to its
 * longest unbreakable word, which for this cell is `weighted` inside the fleet
 * label — 66 px of content, 90 px of column. That width wrapped "Fleet —
 * time-weighted" and the scope line under it over three lines each, and the
 * primitive's `overflow-wrap: break-word` split host names ("sim-host-" / "b")
 * and "not measured" mid-word. 112 px holds "time-weighted" and "sim-host-b"
 * whole, so the fleet label takes two lines at most and a host name none.
 */
const HOST_CELL_MIN_WIDTH = `calc(${space[8]} * 1.75)`;

/**
 * The host column's proposed width, 2.5 of the largest spacing step: 160 px.
 * `TableColumn.width` is a proposal in auto table layout, so the browser grows
 * the column past it while the panel has width to give away and never shrinks
 * it below `HOST_CELL_MIN_WIDTH`.
 */
const HOST_COLUMN_WIDTH = `calc(${space[8]} * 2.5)`;

/**
 * The host cell's content: the fleet label over its scope line, or the host's
 * name, always at least `HOST_CELL_MIN_WIDTH` wide. A flex column so the cell
 * text is a block box the minimum width applies to.
 */
const HOST_CELL_STYLE: CSSProperties = {
  ...STACK_STYLE,
  minWidth: HOST_CELL_MIN_WIDTH,
};

/**
 * Tabular figures: keeps a column of durations and percentages from shifting
 * width between rows and between refetches.
 */
const NUMERIC_STYLE: CSSProperties = {
  fontVariantNumeric: 'tabular-nums',
};

/** The muted qualifier beside a figure: `samples`, `≈ 2 min`, `not measured`, `—`. */
const MUTED_DETAIL_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.normal,
};

/**
 * The fleet row's name: muted, in the body stack, and weighted so the first row
 * reads as the aggregate rather than as another host's name while staying
 * distinguishable at a glance. The weight is `theme.fontWeights.semibold`, the
 * design layer's token for an emphasised label (plan 0.6.5).
 */
const FLEET_LABEL_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontWeight: fontWeights.semibold,
  lineHeight: lineHeight.normal,
};

/**
 * Lets a column header wrap between its name and its unit qualifier.
 *
 * The `Table` primitive sets `white-space: nowrap` on header cells, which is
 * right for short headers but would make ten of them wider than the panel at a
 * 1,280-wide viewport: the Target verdict and the Reconciliation cross-check
 * the panel exists to show would sit out of view. Wrapping each header between
 * its name and its unit keeps every label readable and lets a column's minimum
 * width come from its longest word rather than from its whole heading, which is
 * what lets all ten columns fit the panel's 1,049 px body at 1,280 with no
 * horizontal scrolling.
 */
const HEADER_WRAP_STYLE: CSSProperties = {
  whiteSpace: 'normal',
};

/** Muted text in the card's header actions slot: the target, or `Updating…`. */
const HEADER_NOTE_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.tight,
};

/** The reading-guide line in the card's footer, which supplies the colour and size. */
const FOOTNOTE_STYLE: CSSProperties = {
  margin: 0,
  flex: '1 1 auto',
  minWidth: 0,
  overflowWrap: 'break-word',
};

/* ----------------------------------------------------------------------------
 * Narrow layout — the same rows, every column as a labelled figure
 * ------------------------------------------------------------------------- */

/**
 * The narrowest panel body that holds the ten-column table with nothing
 * clipped: 1,024 px, sixteen of the design layer's largest spacing step
 * (`spacePx[8]`, 64 px).
 *
 * A table column cannot shrink below its longest unbreakable word, and the ten
 * columns' minimums sum to 1,018 px, so a panel of 1,024 px still shows all ten
 * columns and their figures while anything narrower would scroll the last
 * column out of view behind a scrollbar the primitive does not draw. The panel
 * body measures 1,049 px at the 1,280-wide viewport the screen is designed for,
 * above this line, and 537 px at 768 and 279 px at 375, both below it, where
 * the same rows become cards.
 */
const WIDE_LAYOUT_MIN_PX = spacePx[8] * 16;

/** The narrow layout's rows as a list: one card per row, the fleet roll-up first. */
const NARROW_LIST_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[3],
  margin: 0,
  padding: 0,
  listStyle: 'none',
};

/**
 * One row's card. It takes the `colors.bg` well the table's header band and
 * alternating rows paint, so each row reads as one block against the card's
 * `colors.surface`, separated by spacing and a radius rather than a rule.
 */
const NARROW_CARD_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[3],
  padding: space[3],
  backgroundColor: colors.bg,
  borderRadius: radii.sm,
  minWidth: 0,
};

/**
 * A row's figures, wrapped into as many columns as the card holds: two of the
 * largest spacing step (128 px) is the narrowest a figure may be, and `min()`
 * keeps the single track inside a card narrower than that, so no figure is
 * pushed out of the card and the card never scrolls sideways.
 */
const NARROW_GRID_STYLE: CSSProperties = {
  display: 'grid',
  gridTemplateColumns: `repeat(auto-fit, minmax(min(calc(${space[8]} * 2), 100%), 1fr))`,
  gap: space[3],
  margin: 0,
  minWidth: 0,
};

/**
 * The row's identity, first in its grid and spanning every column of it: the
 * host column is the card's heading rather than a figure beside the others.
 */
const NARROW_HOST_FIGURE_STYLE: CSSProperties = {
  gridColumn: '1 / -1',
  display: 'flex',
  flexDirection: 'column',
  gap: space[1],
  minWidth: 0,
};

/** One figure of a row: its column label over its value. */
const NARROW_FIGURE_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[1],
  minWidth: 0,
};

/**
 * A figure's label: the wording, muted colour, size and weight the table's
 * header cells carry, so a figure reads the same in either presentation. It
 * wraps like a header does and, unlike a header, has no `nowrap` to override:
 * the primitive's own header style owns that.
 */
const NARROW_LABEL_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  fontWeight: fontWeights.semibold,
  lineHeight: lineHeight.tight,
  textTransform: 'uppercase',
};

/** A figure's value: the table's body text, with no default `<dd>` margin. */
const NARROW_VALUE_STYLE: CSSProperties = {
  margin: 0,
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  overflowWrap: 'break-word',
  minWidth: 0,
};

/** The host column's value: the row's heading over the fleet's scope line. */
const NARROW_HOST_VALUE_STYLE: CSSProperties = {
  margin: 0,
  display: 'flex',
  flexDirection: 'column',
  gap: space[1],
  minWidth: 0,
};

/** A host row's heading: the host's name, weighted so the card is named first. */
const NARROW_HOST_HEADING_STYLE: CSSProperties = {
  margin: 0,
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  fontWeight: fontWeights.semibold,
  lineHeight: lineHeight.tight,
  overflowWrap: 'break-word',
  minWidth: 0,
};

/** The fleet row's heading: the same heading, muted as its table cell is. */
const NARROW_FLEET_HEADING_STYLE: CSSProperties = {
  ...NARROW_HOST_HEADING_STYLE,
  color: colors.textMuted,
};

/* ============================================================================
 * Cell renderers
 * ========================================================================== */

/**
 * The muted `—` a report leaves where it has no figure — a null reconciliation
 * count today. Both `title` and `aria-label` name it so the dash is explained
 * on hover and announced instead of read as punctuation.
 */
function renderGap(label: string): ReactElement {
  return (
    <span title={label} aria-label={label} style={MUTED_DETAIL_STYLE}>
      {EM_DASH}
    </span>
  );
}

/** A numeric cell, set in tabular figures. */
function renderFigure(text: string): ReactElement {
  return <span style={NUMERIC_STYLE}>{text}</span>;
}

/**
 * The availability cell: the interval-derived percentage in tabular figures,
 * tinted with the readable critical tone when the row's raw percentage is
 * finite and below the report's target — the same comparison the Target badge
 * makes — and left in the body tone otherwise. The tint states the shortfall
 * in the same colour the summary's availability figure uses, so the two panels
 * agree, while the Target badge's words still carry the verdict and a figure
 * the report could not compute (the em dash) is never painted red.
 */
function renderAvailabilityCell(row: SlaRow, target: number): ReactElement {
  const percent = figuresOf(row).availability_percent;
  const belowTarget = Number.isFinite(percent) && percent < target;
  return (
    <span style={{ ...NUMERIC_STYLE, color: belowTarget ? colors.criticalText : colors.text }}>
      {formatAvailabilityPercent(percent, target)}
    </span>
  );
}

/**
 * A duration figure of a row. The fleet roll-up's Available, Total and Downtime
 * figures are sums of the per-host rows, so its figure carries the muted `sum`
 * qualifier directly before the value; a host row states its duration alone.
 * Either form is one inline string to a reader — `sum 1h 59m`, `59m 51s`.
 */
function renderDurationFigure(row: SlaRow, seconds: number): ReactElement {
  const text = formatDurationSeconds(seconds);
  if (row.kind !== 'fleet') {
    return renderFigure(text);
  }
  return (
    <span style={NUMERIC_STYLE}>
      <span style={MUTED_DETAIL_STYLE}>{FLEET_SUM_QUALIFIER}</span>
      {text}
    </span>
  );
}

/**
 * "3 hosts, 1 below target" — how many hosts the fleet figure covers and how
 * many of them fell short of the target. The unit is pluralised from the count
 * so a one-host fleet reads "1 host".
 */
function fleetScopeDetail(fleet: SlaFleetReport): string {
  const hostWord = fleet.host_count === 1 ? 'host' : 'hosts';
  return `${formatCount(fleet.host_count)} ${hostWord}, ${formatCount(fleet.hosts_below_target)} below target`;
}

/**
 * The rounded minutes beside a downtime of a minute or more, matching the
 * detail line `UptimeSummary` puts under its own downtime figure. Sub-minute
 * and non-finite durations get `null`, so the duration itself carries the only
 * figure.
 */
function downtimeMinutesDetail(seconds: number): string | null {
  if (!Number.isFinite(seconds) || seconds < SECONDS_PER_MINUTE) {
    return null;
  }
  return `≈ ${String(Math.round(seconds / SECONDS_PER_MINUTE))} min`;
}

/**
 * The host column: the host's display name, or the fleet roll-up's label and
 * scope line. The fleet row is a muted aggregate, never a host-name styled row
 * and never a link. Both forms keep `HOST_CELL_MIN_WIDTH` so the column can
 * never be squeezed to the width of a single word.
 */
function renderHostCell(row: SlaRow): ReactElement {
  if (row.kind === 'fleet') {
    return (
      <div style={HOST_CELL_STYLE}>
        <span style={FLEET_LABEL_STYLE}>{FLEET_LABEL}</span>
        <span style={MUTED_DETAIL_STYLE}>{fleetScopeDetail(row.fleet)}</span>
      </div>
    );
  }
  return <span style={HOST_CELL_STYLE}>{row.host.host_name}</span>;
}

/** Downtime: the duration, plus its rounded minutes once it reaches a minute. */
function renderDowntimeCell(row: SlaRow): ReactElement {
  const seconds = figuresOf(row).downtime_seconds;
  const minutes = downtimeMinutesDetail(seconds);
  return (
    <div style={{ ...STACK_STYLE, ...NUMERIC_STYLE }}>
      {renderDurationFigure(row, seconds)}
      {minutes === null ? null : <span style={MUTED_DETAIL_STYLE}>{minutes}</span>}
    </div>
  );
}

/**
 * MTTA and MTTR share one rule, for the table cell and the CSV projection
 * alike: a measured duration, or the words "not measured" when the report
 * carries `null`. Zero seconds is deliberately never substituted — it would
 * claim an instant acknowledgement nobody performed.
 */
function meanTimeText(seconds: number | null | undefined): string {
  if (seconds === null || seconds === undefined) {
    return NOT_MEASURED;
  }
  return formatDurationSeconds(seconds);
}

/** The MTTA/MTTR cell: the measured duration in tabular figures, or the muted words. */
function renderMeanTimeCell(seconds: number | null | undefined): ReactElement {
  if (seconds === null || seconds === undefined) {
    return <span style={MUTED_DETAIL_STYLE}>{meanTimeText(seconds)}</span>;
  }
  return renderFigure(meanTimeText(seconds));
}

/**
 * Whether a row meets the report's target. This is the one comparison the
 * target column and the CSV projection both make, so neither can judge a host
 * differently: a non-finite percentage never meets a target. The availability
 * figure beside the verdict is printed with `formatAvailabilityPercent`, which
 * takes this same raw comparison as its reference, so the figure and the badge
 * cannot disagree.
 */
function isMeetingTarget(row: SlaRow, target: number): boolean {
  const percent = figuresOf(row).availability_percent;
  return Number.isFinite(percent) && percent >= target;
}

/**
 * The row's comparison with the report's target, as a status badge — colour
 * always means status, so the badge is the only thing carrying the verdict and
 * its label states it in words (AAP 0.7.5). The comparison is made against
 * `report.target` here rather than read from `meets_target`, so a host row and
 * the fleet's `hosts_below_target` are judged by the identical rule.
 */
function renderTargetCell(row: SlaRow, target: number): ReactElement {
  const meetsTarget = isMeetingTarget(row, target);
  return (
    <StatusBadge
      tone={meetsTarget ? 'up' : 'warning'}
      label={meetsTarget ? MEETS_TARGET_LABEL : BELOW_TARGET_LABEL}
    />
  );
}

/**
 * The reconciliation column: the InfluxDB sample count as a cross-check only.
 *
 * A null count renders `—` labelled `not available` and never `0`; a count of
 * one reads `1 sample`; the fleet row carries no count at all and says so
 * instead of emitting a total, because the figure is per host by construction
 * and is never a component of availability.
 */
function renderReconciliationCell(row: SlaRow): ReactElement {
  if (row.kind === 'fleet') {
    return renderGap(NOT_TOTALLED_LABEL);
  }
  const count = row.host.reconciled_sample_count;
  if (count === null || count === undefined || !Number.isFinite(count)) {
    return renderGap(NOT_AVAILABLE_LABEL);
  }
  const unit = count === 1 ? 'sample' : 'samples';
  return (
    <span style={NUMERIC_STYLE}>
      {formatCount(count)} <span style={MUTED_DETAIL_STYLE}>{unit}</span>
    </span>
  );
}

/* ============================================================================
 * Columns and rows
 * ========================================================================== */

/**
 * The text of a column's heading: its name, followed by its unit in
 * parentheses when it has one. `buildColumns`, the CSV projection's header row
 * and the narrow layout's figure labels all take their wording from here, so
 * the table, the file and the stacked cards cannot name a column differently.
 */
function columnLabel(name: string, unit?: string): string {
  return unit === undefined ? name : `${name} (${unit})`;
}

/**
 * A column header: the column's name followed by its unit, allowed to wrap onto
 * a second line so the table stays inside the panel (see HEADER_WRAP_STYLE).
 */
function header(name: string, unit?: string): ReactElement {
  return <span style={HEADER_WRAP_STYLE}>{columnLabel(name, unit)}</span>;
}

/**
 * One figure column of the report: the nine columns that follow the host
 * column. The same spec drives the table's header and cells, the CSV header
 * row and the narrow layout's labelled figures, so the three cannot state
 * different columns, in a different order, under different labels.
 */
interface FigureColumn {
  /** Stable column identity: React's key for the cell and the figure. */
  readonly key: string;
  /** The column's name, before its unit qualifier. */
  readonly name: string;
  /**
   * Qualifier naming what the figure is measured from, printed in parentheses
   * after the name — `Availability (intervals)` and `Reconciliation (samples)`
   * are kept so neither figure can be read as the other. The duration columns
   * carry none: the values state their own unit (`1h 59m`, `9s`, `2m`), and
   * restating it in the header cost the five of them about 90 px of minimum
   * width the panel does not have at a 1,280-wide viewport.
   */
  readonly unit?: string;
  /** Numeric figures are right-aligned; the target verdict reads from the left. */
  readonly align?: TableAlign;
  /** The cell content for one row, judged against the report's target. */
  readonly render: (row: SlaRow, target: number) => ReactElement;
}

/**
 * The nine figure columns after the host column, in the order the panel reads
 * them: the interval-derived figures, the target verdict, then the
 * reconciliation cross-check last so it can never sit where the availability
 * figure belongs.
 */
const FIGURE_COLUMNS: readonly FigureColumn[] = [
  {
    key: 'available',
    name: 'Available',
    align: 'right',
    render: (row) => renderDurationFigure(row, figuresOf(row).available_seconds),
  },
  {
    key: 'total',
    name: 'Total',
    align: 'right',
    // Shown as the server computed it: the backend clips the total to the
    // host's registered_at, so a new host legitimately has a short total, and
    // sums the fleet's total across the hosts in scope (`sum`-qualified).
    render: (row) => renderDurationFigure(row, figuresOf(row).total_seconds),
  },
  {
    key: 'downtime',
    name: 'Downtime',
    align: 'right',
    render: renderDowntimeCell,
  },
  {
    key: 'availability',
    name: 'Availability',
    unit: 'intervals',
    align: 'right',
    // Printed at a precision that agrees with the raw comparison the Target
    // column judges, so 99.897 against 99.9 reads `99.897%` beside "below
    // target" rather than a rounded `99.90%` that appears to meet it, and
    // tinted with the critical text tone while that comparison falls short.
    render: renderAvailabilityCell,
  },
  {
    key: 'incidents',
    name: 'Incidents',
    align: 'right',
    render: (row) => renderFigure(formatCount(figuresOf(row).incident_count)),
  },
  {
    key: 'mtta',
    name: 'MTTA',
    align: 'right',
    render: (row) => renderMeanTimeCell(figuresOf(row).mtta_seconds),
  },
  {
    key: 'mttr',
    name: 'MTTR',
    align: 'right',
    render: (row) => renderMeanTimeCell(figuresOf(row).mttr_seconds),
  },
  {
    key: 'target',
    name: 'Target',
    render: (row, target) => renderTargetCell(row, target),
  },
  {
    key: 'reconciliation',
    name: 'Reconciliation',
    unit: 'samples',
    align: 'right',
    render: renderReconciliationCell,
  },
];

/**
 * The ten columns of the table, in the order the panel reads: the host column,
 * then `FIGURE_COLUMNS`. Numeric columns are right-aligned through the
 * primitive's `align` prop.
 */
function buildColumns(target: number): TableColumn<SlaRow>[] {
  return [
    {
      key: 'host',
      header: header(HOST_COLUMN_LABEL),
      width: HOST_COLUMN_WIDTH,
      render: renderHostCell,
    },
    ...FIGURE_COLUMNS.map((column) => ({
      key: column.key,
      header: header(column.name, column.unit),
      align: column.align,
      render: (row: SlaRow) => column.render(row, target),
    })),
  ];
}

/** Locale-independent ordering of two strings, so the sort never varies with the host. */
function compareText(a: string, b: string): number {
  if (a === b) {
    return 0;
  }
  return a < b ? -1 : 1;
}

/**
 * Worst availability first, from a copy of the server's rows. A non-finite
 * percentage sorts last, and ties fall back to the host name and then the host
 * id so rows sharing an availability keep one fixed order between renders
 * (AAP 0.14.2). The reconciliation count plays no part in the ordering.
 */
function compareHostReports(a: SlaHostReport, b: SlaHostReport): number {
  const aFinite = Number.isFinite(a.availability_percent);
  const bFinite = Number.isFinite(b.availability_percent);
  if (aFinite && bFinite && a.availability_percent !== b.availability_percent) {
    return a.availability_percent - b.availability_percent;
  }
  if (aFinite !== bFinite) {
    return aFinite ? -1 : 1;
  }
  const byName = compareText(a.host_name, b.host_name);
  return byName !== 0 ? byName : compareText(a.host_id, b.host_id);
}

/**
 * The table's rows: the fleet roll-up first, then each host worst availability
 * first. A report with no hosts in scope yields no rows at all — the empty
 * state belongs to the `Table` primitive, and an empty scope has no aggregate
 * worth a row of its own.
 */
function buildRows(perHost: readonly SlaHostReport[], fleet: SlaFleetReport): SlaRow[] {
  if (perHost.length === 0) {
    return [];
  }
  const sortedHosts = [...perHost].sort(compareHostReports);
  return [
    { kind: 'fleet', fleet },
    ...sortedHosts.map((host): SlaHostRow => ({ kind: 'host', host })),
  ];
}

/** React's key for a row: the host id, or the fleet's non-colliding sentinel. */
function rowKeyOf(row: SlaRow): string {
  return row.kind === 'fleet' ? FLEET_ROW_KEY : row.host.host_id;
}

/* ============================================================================
 * Narrow layout — one card per row, every column of the table as a figure
 * ========================================================================== */

/**
 * One row of the narrow layout: a card whose heading is the row's name — the
 * host's name, or the fleet label over its scope line — and whose figures are
 * every column of the table, each labelled with that column's own label. The
 * host column is the card's heading rather than a figure beside the others, so
 * a narrow reader still meets the row's name first, and the figure it heads
 * carries the `Host` label the table's first column header does.
 */
function renderNarrowRow(row: SlaRow, target: number): ReactElement {
  return (
    <li key={rowKeyOf(row)} style={NARROW_CARD_STYLE}>
      <dl style={NARROW_GRID_STYLE}>
        <div style={NARROW_HOST_FIGURE_STYLE}>
          <dt style={NARROW_LABEL_STYLE}>{columnLabel(HOST_COLUMN_LABEL)}</dt>
          <dd style={NARROW_HOST_VALUE_STYLE}>
            <h3
              style={
                row.kind === 'fleet' ? NARROW_FLEET_HEADING_STYLE : NARROW_HOST_HEADING_STYLE
              }
            >
              {row.kind === 'fleet' ? FLEET_LABEL : row.host.host_name}
            </h3>
            {row.kind === 'fleet' ? (
              <span style={MUTED_DETAIL_STYLE}>{fleetScopeDetail(row.fleet)}</span>
            ) : null}
          </dd>
        </div>
        {FIGURE_COLUMNS.map((column) => (
          <div key={column.key} style={NARROW_FIGURE_STYLE}>
            <dt style={NARROW_LABEL_STYLE}>{columnLabel(column.name, column.unit)}</dt>
            <dd style={NARROW_VALUE_STYLE}>{column.render(row, target)}</dd>
          </div>
        ))}
      </dl>
    </li>
  );
}

/**
 * The narrow layout's body: the rows as an ordered list of cards, named with
 * the caption the table carries so a reader knows which report they are in and
 * what its two figures are measured from. With no row to show it draws the same
 * two `StateMessage` surfaces the `Table` primitive draws in its state cell —
 * loading while a report is still on its way, the empty sentence otherwise.
 */
function renderNarrowBody(
  rows: readonly SlaRow[],
  target: number,
  loading: boolean,
): ReactElement {
  if (rows.length === 0) {
    return loading ? (
      <StateMessage kind="loading" />
    ) : (
      <StateMessage kind="empty" message={EMPTY_MESSAGE} />
    );
  }
  return (
    <ol aria-label={TABLE_CAPTION} style={NARROW_LIST_STYLE}>
      {rows.map((row) => renderNarrowRow(row, target))}
    </ol>
  );
}

/* ============================================================================
 * CSV projection — the table on screen as the file UptimePage downloads
 * ========================================================================== */

/**
 * One CSV field per RFC 4180: double-quoted only when it carries a comma, a
 * double quote or a line break, with every inner quote doubled. A field that
 * needs none of that is written bare, so a host name and a duration read in a
 * text editor exactly as they read on screen.
 */
function csvField(value: string): string {
  if (!/[\r\n",]/.test(value)) {
    return value;
  }
  return `"${value.replace(/"/g, '""')}"`;
}

/** One CSV record: its escaped fields joined by commas and terminated with CRLF (RFC 4180). */
function csvRecord(fields: readonly string[]): string {
  return `${fields.map(csvField).join(',')}\r\n`;
}

/**
 * The CSV projection's header row: the ten columns `buildColumns` declares, in
 * the same order and under the same labels, built from the same
 * `HOST_COLUMN_LABEL`, `FIGURE_COLUMNS` and `columnLabel` the screen uses, so
 * the file cannot head a column differently from the table.
 */
const CSV_HEADER_FIELDS: readonly string[] = [
  columnLabel(HOST_COLUMN_LABEL),
  ...FIGURE_COLUMNS.map((column) => columnLabel(column.name, column.unit)),
];

/**
 * The reconciliation column's CSV text: the count for a host, and the words the
 * screen's own gap labels carry when the store did not answer or the row is the
 * fleet roll-up, which is never totalled. The cells draw a muted `—` explained
 * through `title` and `aria-label`; a CSV cell holds no such affordance, so the
 * file states the words.
 */
function reconciliationText(row: SlaRow): string {
  if (row.kind === 'fleet') {
    return CSV_NOT_TOTALLED;
  }
  const count = row.host.reconciled_sample_count;
  if (count === null || count === undefined || !Number.isFinite(count)) {
    return NOT_AVAILABLE_LABEL;
  }
  return formatCount(count);
}

/**
 * A row's duration field in the CSV projection: the same words the screen
 * renders. The fleet roll-up's durations are sums of the per-host rows, so its
 * fields carry the `sum` qualifier its cells do; a host row states the duration
 * alone.
 */
function durationText(row: SlaRow, seconds: number): string {
  const text = formatDurationSeconds(seconds);
  return row.kind === 'fleet' ? `${FLEET_SUM_QUALIFIER}${text}` : text;
}

/**
 * One CSV record's fields: the figures the table renders for that row, in the
 * table's column order. The fleet row names itself with `FLEET_LABEL`, exactly
 * as its host cell does, and qualifies its summed durations with `sum` as its
 * cells do.
 */
function csvRowFields(row: SlaRow, target: number): string[] {
  const figures = figuresOf(row);
  return [
    row.kind === 'fleet' ? FLEET_LABEL : row.host.host_name,
    durationText(row, figures.available_seconds),
    durationText(row, figures.total_seconds),
    durationText(row, figures.downtime_seconds),
    formatAvailabilityPercent(figures.availability_percent, target),
    formatCount(figures.incident_count),
    meanTimeText(figures.mtta_seconds),
    meanTimeText(figures.mttr_seconds),
    isMeetingTarget(row, target) ? MEETS_TARGET_LABEL : BELOW_TARGET_LABEL,
    reconciliationText(row),
  ];
}

/**
 * The SLA report as the CSV file `UptimePage`'s export action downloads: the
 * table already on screen, serialised in the browser.
 *
 * Every record comes from the same `buildRows` and `figuresOf` the cells use —
 * the fleet roll-up first, then each host worst availability first — so the
 * file and the screen cannot disagree. A report with no host in scope yields
 * the header row alone, and `UptimePage` disables the export for that case. No
 * request is made and no endpoint is involved: the rows are already here.
 */
export function slaReportCsv(report: SlaReportResponse): string {
  const records = [csvRecord(CSV_HEADER_FIELDS)];
  for (const row of buildRows(report.per_host, report.fleet)) {
    records.push(csvRecord(csvRowFields(row, report.target)));
  }
  return records.join('');
}

/** A window bound reduced to the characters a filename carries plainly. */
function compactWindowBound(bound: string): string {
  return bound.replace(/[^0-9A-Za-z]/g, '');
}

/**
 * The download's filename, taken from the window the report covers:
 * `fleetview-sla-20260504T091530000Z-20260504T101530000Z.csv`. Every
 * non-alphanumeric character of each ISO bound is dropped, so the name stays
 * valid on every filesystem, keeps the window in one glance, and sorts
 * chronologically.
 */
export function slaCsvFilename(report: SlaReportResponse): string {
  const from = compactWindowBound(report.window.from);
  const to = compactWindowBound(report.window.to);
  return `fleetview-sla-${from}-${to}.csv`;
}

/* ============================================================================
 * The table
 * ========================================================================== */

/**
 * The per-host SLA report: the fleet roll-up over the hosts in scope, the
 * target verdict per row and the reconciliation count beside the interval-derived
 * availability it must never replace.
 */
export function SlaReportTable(props: SlaReportTableProps): ReactElement {
  const { report, loading = false, error = null, onRetry } = props;
  const errorMessage = error === null || error === '' ? null : error;

  const view = useMemo((): { columns: TableColumn<SlaRow>[]; rows: SlaRow[] } => {
    if (report === undefined) {
      return { columns: [], rows: [] };
    }
    return {
      columns: buildColumns(report.target),
      rows: buildRows(report.per_host, report.fleet),
    };
  }, [report]);

  const hasRows = view.rows.length > 0;
  const showsReport = errorMessage === null && report !== undefined;

  /*
   * The panel body's measured width decides which presentation the report
   * takes: the table from `WIDE_LAYOUT_MIN_PX` up, the stacked cards below it.
   * It is measured rather than queried with a media query because the panel,
   * not the viewport, is what has to hold the ten columns. A width of 0 — jsdom
   * lays nothing out — or no `ResizeObserver` at all leaves the table in place:
   * the wide layout states the whole report, so a width that is not known never
   * narrows it.
   */
  const bodyRef = useRef<HTMLDivElement | null>(null);
  const [bodyWidth, setBodyWidth] = useState<number | null>(null);

  useLayoutEffect(() => {
    const bodyElement = bodyRef.current;
    if (!showsReport || bodyElement === null || typeof ResizeObserver === 'undefined') {
      return undefined;
    }
    const measure = (width: number): void => {
      if (width > 0) {
        // Only a width the layout depends on is worth a re-render.
        setBodyWidth((previous) => (previous === width ? previous : width));
      }
    };
    // Measured before the browser paints: the observer's own first notification
    // arrives after a frame, and no frame should paint a table into a panel too
    // narrow to show its last column.
    measure(bodyElement.getBoundingClientRect().width);
    const observer = new ResizeObserver((entries) => {
      const entry = entries[0];
      if (entry !== undefined) {
        measure(entry.contentRect.width);
      }
    });
    observer.observe(bodyElement);
    return () => {
      observer.disconnect();
    };
  }, [showsReport]);

  const narrow = bodyWidth !== null && bodyWidth > 0 && bodyWidth < WIDE_LAYOUT_MIN_PX;

  let body: ReactElement;
  if (errorMessage !== null) {
    body = <StateMessage kind="error" message={errorMessage} onRetry={onRetry} />;
  } else if (report === undefined) {
    body = loading ? (
      <StateMessage kind="loading" message={LOADING_MESSAGE} />
    ) : (
      <StateMessage kind="empty" message={EMPTY_MESSAGE} />
    );
  } else {
    body = (
      // Not a scroll container: the `Table` primitive owns the focusable
      // horizontal scroll region (`components/ui/Table.tsx`), and an ancestor
      // with `overflow-x: auto` would be a second scroller that clips that
      // region's own focus ring — so this wrapper sets no style at all. It
      // carries `aria-busy` and the ref the panel body's width is measured
      // through, and nothing else, because the primitive takes no busy prop and
      // its loading row is deliberately suppressed while rows exist
      // (`loading={loading && !hasRows}`).
      <div aria-busy={loading ? true : undefined} ref={bodyRef}>
        {narrow ? (
          renderNarrowBody(view.rows, report.target, loading)
        ) : (
          <Table<SlaRow>
            columns={view.columns}
            rows={view.rows}
            rowKey={rowKeyOf}
            // The report on screen carries its own in-flight affordance — the
            // `aria-busy` above and the header's `Updating…` note — so the
            // primitive's loading row is suppressed while rows exist and
            // `loading` is passed only when there is nothing to show yet.
            loading={loading && !hasRows}
            empty={EMPTY_MESSAGE}
            caption={TABLE_CAPTION}
          />
        )}
      </div>
    );
  }

  const actions =
    report === undefined ? undefined : (
      <>
        {loading && hasRows ? <span style={HEADER_NOTE_STYLE}>{UPDATING_LABEL}</span> : null}
        <span style={HEADER_NOTE_STYLE}>Target {formatTargetPercent(report.target)}</span>
      </>
    );

  return (
    <Card
      title={TITLE}
      actions={actions}
      footer={report === undefined ? undefined : <p style={FOOTNOTE_STYLE}>{FOOTNOTE}</p>}
    >
      {body}
    </Card>
  );
}

/**
 * Default export alongside the named one: feature components are imported by
 * name in this tree, and the alias keeps a default import resolving to the same
 * component.
 */
export default SlaReportTable;

