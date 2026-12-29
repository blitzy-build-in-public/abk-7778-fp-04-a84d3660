/**
 * Per-host SLA report table — the contractual availability panel of the
 * Uptime & SLA screen (AAP 0.7.3, 0.7.5, 0.4.4, 0.4.6, 0.11.1).
 *
 * The panel renders `GET /api/v1/reports/sla`: one row per host in scope and
 * the fleet's time-weighted roll-up as the first row of the same table, so an
 * operator reads the aggregate in the same units as the hosts beneath it.
 *
 * The rule this component exists to keep true: contractual availability is the
 * interval-derived `availability_percent` — computed from `host_status_events`
 * in PostgreSQL — and `reconciled_sample_count` is an InfluxDB sample count
 * carried only so an operator can see whether the sample history agrees with
 * the interval history. The two never mix here:
 *
 * - The availability column is headed "Availability (intervals)" and carries
 *   `availability_percent` and nothing else.
 * - The reconciliation column is headed "Reconciliation"; its cells read
 *   `2,880 samples` with the unit muted, its column caption names InfluxDB and
 *   calls it a cross-check only, and the footnote under the table repeats the
 *   reading. A `null` count renders `—` with `not available`, never `0`: a null
 *   means the store did not answer, which is not the same as zero samples.
 * - Nothing is computed from that count, the rows are never sorted by it, and
 *   no total of it is emitted — the fleet row shows a dash with its own label
 *   rather than a sum.
 *
 * The component is presentational. `UptimePage` owns the queries, the window
 * and the host scope, and passes the report, the loading flag, the failure
 * sentence and the retry handler down. Nothing here polls, subscribes or talks
 * to a socket: the SLA report is per-query by design (AAP 0.4.5).
 *
 * Four states, in order of precedence: a failed request, a first load with no
 * report yet, a report whose `per_host` is empty (through the `Table`
 * primitive's own empty surface, so the table never shows an empty body), and
 * the table itself. A refetch over a report already on screen keeps the rows
 * visible rather than blanking them.
 *
 * Every colour, spacing, font size and line height comes from `theme.ts`
 * (AAP 0.6.5); this file writes no design literal of its own and no raw
 * table, button, input or select element — those live in the UI
 * primitives under `components/ui/`.
 */
import type { CSSProperties, ReactElement } from 'react';
import { useMemo } from 'react';

import type { SlaFleetReport, SlaHostReport, SlaReportResponse } from '../../api/types';
import { StatusBadge } from '../../components/ui/Badge';
import { Card } from '../../components/ui/Card';
import { StateMessage } from '../../components/ui/StateMessage';
import { Table } from '../../components/ui/Table';
import type { TableColumn } from '../../components/ui/Table';
import { colors, fonts, fontSizes, lineHeight, space } from '../../theme';
import { formatCount, formatDurationSeconds, formatPercent } from './UptimeSummary';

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
 * (`SlaFleetReport` in `backend/app/schemas/reports.py`).
 */
const FLEET_LABEL = 'Fleet — time-weighted';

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

/** Target verdict labels, passed to `StatusBadge` which draws them in its status tone. */
const MEETS_TARGET_LABEL = 'meets target';
const BELOW_TARGET_LABEL = 'below target';

/**
 * Row key of the fleet aggregate. A host id is a ULID (Crockford base32, no
 * colon), so this key can never collide with a real host's.
 */
const FLEET_ROW_KEY = 'fleet:time-weighted';

/**
 * The muted line beneath the table: how to read the two figures an operator is
 * most likely to confuse, and the two gaps the panel states rather than hides.
 */
const FOOTNOTE =
  'Availability is derived from host availability intervals (host_status_events) for the selected window. ' +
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

/**
 * The table's scroll region: ten columns cannot always fit the card's width, so
 * the table scrolls inside the panel instead of widening the page. `auto` is a
 * keyword, not a design value.
 */
const REGION_STYLE: CSSProperties = {
  minWidth: 0,
  overflowX: 'auto',
};

/** A cell holding a value over a muted detail line, e.g. downtime and its minutes. */
const STACK_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[1],
  minWidth: 0,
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
 * distinguishable at a glance.
 */
const FLEET_LABEL_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontWeight: 600,
  lineHeight: lineHeight.normal,
};

/**
 * Lets a column header wrap between its name and its unit qualifier.
 *
 * The `Table` primitive sets `white-space: nowrap` on header cells, which is
 * right for short headers but makes ten of them wider than the card at a
 * 1,280-wide viewport, which pushed the Target verdict and the Reconciliation
 * column the panel exists to show out of view. Wrapping the header text keeps
 * every unit stated while cutting the table's minimum width by roughly a
 * quarter, which brings all ten columns inside that viewport with no
 * horizontal scrolling (measured in Chrome: the table fills the panel's 1,184
 * content width exactly, header row 46 tall over two lines).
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
 * and never a link.
 */
function renderHostCell(row: SlaRow): ReactElement {
  if (row.kind === 'fleet') {
    return (
      <div style={STACK_STYLE}>
        <span style={FLEET_LABEL_STYLE}>{FLEET_LABEL}</span>
        <span style={MUTED_DETAIL_STYLE}>{fleetScopeDetail(row.fleet)}</span>
      </div>
    );
  }
  return <span>{row.host.host_name}</span>;
}

/** Downtime: the duration, plus its rounded minutes once it reaches a minute. */
function renderDowntimeCell(row: SlaRow): ReactElement {
  const seconds = figuresOf(row).downtime_seconds;
  const minutes = downtimeMinutesDetail(seconds);
  return (
    <div style={{ ...STACK_STYLE, ...NUMERIC_STYLE }}>
      <span>{formatDurationSeconds(seconds)}</span>
      {minutes === null ? null : <span style={MUTED_DETAIL_STYLE}>{minutes}</span>}
    </div>
  );
}

/**
 * MTTA and MTTR share one rule: a measured duration, or the words "not
 * measured" when the report carries `null`. Zero seconds is deliberately never
 * substituted — it would claim an instant acknowledgement nobody performed.
 */
function renderMeanTimeCell(seconds: number | null | undefined): ReactElement {
  if (seconds === null || seconds === undefined) {
    return <span style={MUTED_DETAIL_STYLE}>{NOT_MEASURED}</span>;
  }
  return renderFigure(formatDurationSeconds(seconds));
}

/**
 * The row's comparison with the report's target, as a status badge — colour
 * always means status, so the badge is the only thing carrying the verdict and
 * its label states it in words (AAP 0.7.5). The comparison is made against
 * `report.target` here rather than read from `meets_target`, so a host row and
 * the fleet's `hosts_below_target` are judged by the identical rule.
 */
function renderTargetCell(row: SlaRow, target: number): ReactElement {
  const percent = figuresOf(row).availability_percent;
  const meetsTarget = Number.isFinite(percent) && percent >= target;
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
 * A column header: the column's name followed by its unit, allowed to wrap onto
 * a second line so the table stays inside the panel (see HEADER_WRAP_STYLE).
 */
function header(name: string, unit?: string): ReactElement {
  return <span style={HEADER_WRAP_STYLE}>{unit === undefined ? name : `${name} (${unit})`}</span>;
}

/**
 * The ten columns, in the order the panel reads: identity, the interval-derived
 * figures, the target verdict, then the reconciliation cross-check last so it
 * can never sit where the availability figure belongs. Numeric columns are
 * right-aligned through the primitive's `align` prop and their headers state
 * the unit.
 */
function buildColumns(target: number): TableColumn<SlaRow>[] {
  return [
    { key: 'host', header: header('Host'), render: renderHostCell },
    {
      key: 'available',
      header: header('Available', 'duration'),
      align: 'right',
      render: (row) => renderFigure(formatDurationSeconds(figuresOf(row).available_seconds)),
    },
    {
      key: 'total',
      header: header('Total', 'duration'),
      align: 'right',
      // Shown as the server computed it: the backend clips the total to the
      // host's registered_at, so a new host legitimately has a short total.
      render: (row) => renderFigure(formatDurationSeconds(figuresOf(row).total_seconds)),
    },
    {
      key: 'downtime',
      header: header('Downtime', 'duration'),
      align: 'right',
      render: renderDowntimeCell,
    },
    {
      key: 'availability',
      header: header('Availability', 'intervals'),
      align: 'right',
      render: (row) => renderFigure(formatPercent(figuresOf(row).availability_percent)),
    },
    {
      key: 'incidents',
      header: header('Incidents'),
      align: 'right',
      render: (row) => renderFigure(formatCount(figuresOf(row).incident_count)),
    },
    {
      key: 'mtta',
      header: header('MTTA', 'duration'),
      align: 'right',
      render: (row) => renderMeanTimeCell(figuresOf(row).mtta_seconds),
    },
    {
      key: 'mttr',
      header: header('MTTR', 'duration'),
      align: 'right',
      render: (row) => renderMeanTimeCell(figuresOf(row).mttr_seconds),
    },
    {
      key: 'target',
      header: header('Target'),
      render: (row) => renderTargetCell(row, target),
    },
    {
      key: 'reconciliation',
      header: header('Reconciliation', 'samples'),
      align: 'right',
      render: renderReconciliationCell,
    },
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
      <div style={REGION_STYLE} aria-busy={loading ? true : undefined}>
        <Table<SlaRow>
          columns={view.columns}
          rows={view.rows}
          rowKey={rowKeyOf}
          // The primitive swaps its whole body for a loading cell while
          // `loading` is set, so it is only passed when there is nothing to
          // show: a refetch over a report on screen keeps the rows visible and
          // the in-flight state rides on the region's `aria-busy` and the
          // header's `Updating…` note.
          loading={loading && !hasRows}
          empty={EMPTY_MESSAGE}
          caption={TABLE_CAPTION}
        />
      </div>
    );
  }

  const actions =
    report === undefined ? undefined : (
      <>
        {loading && hasRows ? <span style={HEADER_NOTE_STYLE}>{UPDATING_LABEL}</span> : null}
        <span style={HEADER_NOTE_STYLE}>Target {formatPercent(report.target)}</span>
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

