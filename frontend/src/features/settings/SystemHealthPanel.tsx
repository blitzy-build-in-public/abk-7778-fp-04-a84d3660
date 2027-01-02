/**
 * Component health — the `/settings` screen's component-health panel
 * (AAP §0.7.3 `GET /api/v1/system/health`, §0.7.4 "failures are logged with the
 * job name and surfaced in `GET /system/health`", §0.14.2 "every background
 * job's failure is visible in `GET /system/health`", §0.7.5's Settings row).
 *
 * The panel mounts `useSystemHealth()` (frontend/src/api/queries.ts), the read
 * hook for `GET /api/v1/system/health`, and shows what that report states: the
 * reachability of each backend dependency and, beneath it, the last outcome of
 * every background job the backend runs. The route admits `viewer+` and the
 * screen that mounts this panel is admin-only, so a reader here may always see
 * the report; the panel takes no props and adds no gate of its own.
 *
 * The rules that shape this file:
 *
 * - **The report never polls.** The hook is documented as the on-demand health
 *   read rather than a monitoring loop, so this panel offers one explicit
 *   Refresh button and nothing more — an administrator asks again when they
 *   want a fresh answer.
 * - **A failing component is named, not merely coloured.** Each row pairs a
 *   `StatusBadge` whose label is the word (`ok`, `unavailable`, `failing`) with
 *   the API's own `detail` sentence when it carries one, so red always means
 *   something is wrong and the reason sits beside it (plan 0.7.5).
 * - **A job that never ran says so.** `last_run_at` is `null` until the loop
 *   first ticks, and `last_error` is `null` on a clean run; both read a stated
 *   line of copy rather than an empty cell.
 * - **The handler is never an error page.** `GET /system/health` answers `200`
 *   with the failing component marked even when PostgreSQL or InfluxDB is
 *   unreachable; the only error this panel renders is a failed request.
 *
 * Every value below comes from `theme.ts`; this file writes no colour, length,
 * radius, shadow or font literal of its own (plan 0.6.5), and its only controls
 * are the `Card`, `Table`, `StatusBadge`, `Button` and `StateMessage`
 * primitives.
 */
import type { CSSProperties, ReactElement } from 'react';

import { useSystemHealth } from '../../api/queries';
import type { HealthComponent, HealthReport, WorkerStatus } from '../../api/types';
import { StatusBadge } from '../../components/ui/Badge';
import type { StatusTone } from '../../components/ui/Badge';
import { Button } from '../../components/ui/Button';
import { Card } from '../../components/ui/Card';
import { StateMessage } from '../../components/ui/StateMessage';
import { Table } from '../../components/ui/Table';
import type { TableColumn } from '../../components/ui/Table';
import { colors, fonts, fontSizes, lineHeight, space } from '../../theme';
import { StackedRecord } from './StackedRecord';
import { MEASURED_REGION_STYLE, useTableDensity } from './useTableDensity';
import type { TableDensity } from './useTableDensity';

/* ============================================================================
 * Wording — copy, not design: every visual value is a `theme.ts` token below
 * ========================================================================== */

/** Panel heading; `Card` renders it as the section's `<h2>`. */
const PANEL_TITLE = 'Component health';

/** Label of the one action this panel offers, and its hint while it runs. */
const REFRESH_LABEL = 'Refresh';

/** Accessible name of the worker-jobs table, rendered as its `<caption>`. */
const JOBS_CAPTION = 'Background worker jobs';

/** Empty-state sentence for a report that carries no job entries. */
const NO_JOBS_MESSAGE = 'No background jobs have reported yet.';

/** Column headers of the worker-jobs table. */
const COLUMN_JOB = 'Job';
const COLUMN_LAST_RUN = 'Last run';
const COLUMN_LAST_ERROR = 'Last error';

/**
 * Header of the worker-jobs table's single column at the narrow tier, where
 * each cell stacks the job's fields as a record.
 */
const COLUMN_ENTRY_JOB = 'Background job';

/** Badge wording: a healthy component, and the two ways an unhealthy one fails. */
const OK_LABEL = 'ok';
const UNAVAILABLE_LABEL = 'unavailable';
const FAILING_LABEL = 'failing';

/** Badge tones: healthy is `up`; an unhealthy component is critical, never neutral. */
const OK_TONE: StatusTone = 'up';
const FAILING_TONE: StatusTone = 'critical';

/**
 * Stated placeholder for a value the report does not carry: a job that has not
 * run yet, and a job whose last run raised nothing. An em dash is punctuation,
 * not a design value.
 */
export const MISSING_VALUE = '—';

/** `last_run_at` of a loop that has not ticked yet. */
const NEVER_RUN = 'never';

/**
 * The labels of the five components, in the order the report lists them. Each
 * matches a member of `HealthReport` (frontend/src/api/types.ts) one for one.
 */
interface ComponentEntry {
  /** Member name of `HealthReport`, used as the React key. */
  readonly key: keyof Omit<HealthReport, 'workers'> | 'workers';
  /** Human-readable name of the component. */
  readonly label: string;
  /** The component's own flag and detail. */
  readonly health: HealthComponent;
  /** Badge wording when the component is not healthy. */
  readonly failingLabel: string;
}

/**
 * The five components of the report as rows. `workers` carries its jobs list in
 * addition to its flag, and its failure wording is `failing` because it reports
 * job outcomes rather than reachability.
 */
function componentEntries(report: HealthReport): ComponentEntry[] {
  return [
    { key: 'database', label: 'PostgreSQL', health: report.database, failingLabel: UNAVAILABLE_LABEL },
    { key: 'influx', label: 'InfluxDB', health: report.influx, failingLabel: UNAVAILABLE_LABEL },
    {
      key: 'agent_channels',
      label: 'Agent channels',
      health: report.agent_channels,
      failingLabel: UNAVAILABLE_LABEL,
    },
    { key: 'workers', label: 'Background workers', health: report.workers, failingLabel: FAILING_LABEL },
    {
      key: 'static_bundle',
      label: 'Dashboard bundle',
      health: report.static_bundle,
      failingLabel: UNAVAILABLE_LABEL,
    },
  ];
}

/* ============================================================================
 * Styles — `theme.ts` tokens only (plan 0.6.5)
 * ========================================================================== */

/** Column of the rows, the jobs table and the note; `Card`'s body has no gap. */
const BODY_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[4],
  minWidth: 0,
};

/**
 * The five component rows as a description list: one `<div>` per row grouping
 * its term and detail, so a row wraps instead of overflowing the card.
 *
 * A row is a wrapping flex line rather than a fixed two-column grid on purpose.
 * A `max-content minmax(0, 1fr)` grid inside a narrow card hands the detail
 * column zero width — the badge then overhangs the card's edge and any detail
 * sentence breaks one character per line — whereas a wrapping line keeps the
 * badge on the term's line while there is room for both and drops it onto its
 * own line when there is not.
 */
const LIST_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[3],
  margin: 0,
  minWidth: 0,
};

/** One component's row: the term and its detail, kept together as a `dl` group. */
const ROW_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  columnGap: space[5],
  rowGap: space[2],
  minWidth: 0,
};

/** Component name cell. The browser's default `dd`/`dl` indents are reset here. */
const TERM_STYLE: CSSProperties = {
  margin: 0,
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
};

/**
 * Detail cell: the badge alongside the report's own detail sentence. Its flex
 * basis and minimum are the badge's own width, so the row wraps this cell onto
 * a line of its own rather than squeezing it below the badge.
 */
const DETAIL_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  gap: space[2],
  flexGrow: 1,
  flexShrink: 1,
  flexBasis: 'min-content',
  minWidth: 'min-content',
  margin: 0,
};

/** Secondary prose: the detail sentence, the jobs heading and the boundary note. */
const MUTED_TEXT_STYLE: CSSProperties = {
  margin: 0,
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  overflowWrap: 'break-word',
  minWidth: 0,
};

/** Sub-heading above the jobs table; `Card` owns the section's `<h2>`, so this is an `<h3>`. */
const JOBS_HEADING_STYLE: CSSProperties = {
  margin: 0,
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.tight,
};

/** A plain cell: ordinary body text. */
const CELL_STYLE: CSSProperties = {
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  overflowWrap: 'break-word',
};

/**
 * A last-run timestamp that stays on one line: split over two lines it reads
 * as two values, and its own width bounds the column.
 */
const NOWRAP_CELL_STYLE: CSSProperties = {
  ...CELL_STYLE,
  whiteSpace: 'nowrap',
};

/** A cell whose value is absent: the muted placeholder or `never`. */
const MISSING_VALUE_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
};

/** A recorded job failure: the readable critical tone, never a colour alone. */
const ERROR_TEXT_STYLE: CSSProperties = {
  color: colors.criticalText,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  overflowWrap: 'break-word',
};

/** The job's own name, in the monospace stack so it reads as one token. */
const JOB_NAME_STYLE: CSSProperties = {
  color: colors.text,
  fontFamily: fonts.mono,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
};

/* ============================================================================
 * Formatting and helpers
 * ========================================================================== */

/** One module-level formatter, as the users, host-token and audit panels use. */
const TIMESTAMP_FORMATTER = new Intl.DateTimeFormat(undefined, {
  year: 'numeric',
  month: 'short',
  day: 'numeric',
  hour: '2-digit',
  minute: '2-digit',
  hourCycle: 'h23',
});

/**
 * A timestamp as the operator's locale writes it, or the raw string when it
 * names no instant: a malformed timestamp still shows something an operator can
 * read rather than "Invalid Date".
 */
function formatTimestamp(value: string): string {
  const milliseconds = Date.parse(value);
  if (Number.isNaN(milliseconds)) {
    return value;
  }
  return TIMESTAMP_FORMATTER.format(milliseconds);
}

/**
 * The sentence the error state shows: the failed request's own message when it
 * carries one (a `503` while the database is unreachable behind an unreadable
 * session, a `401` from an expired session), or `undefined` so `StateMessage`
 * falls back to its own wording.
 */
function failureMessage(error: Error | null): string | undefined {
  if (error === null) {
    return undefined;
  }
  const message = error.message.trim();
  return message === '' ? undefined : message;
}

/* ============================================================================
 * Rows
 * ========================================================================== */

/** One component's row in the description list: its name, badge and detail. */
function ComponentRow({ entry }: { entry: ComponentEntry }): ReactElement {
  const healthy = entry.health.ok;
  const detail = entry.health.detail;
  return (
    <div style={ROW_STYLE}>
      <dt style={TERM_STYLE}>{entry.label}</dt>
      <dd style={DETAIL_STYLE}>
        <StatusBadge
          tone={healthy ? OK_TONE : FAILING_TONE}
          label={healthy ? OK_LABEL : entry.failingLabel}
        />
        {detail === null || detail.trim() === '' ? null : (
          <span style={MUTED_TEXT_STYLE}>{detail}</span>
        )}
      </dd>
    </div>
  );
}

/* ============================================================================
 * State
 * ========================================================================== */

/**
 * The result of `useSystemHealth()`, named once so the state helper below can
 * take it without this file importing TanStack Query's result types.
 */
type HealthQuery = ReturnType<typeof useSystemHealth>;

/** Props of {@link HealthBody}: the health query as the hook returned it. */
interface HealthBodyProps {
  /** The live query result for `GET /api/v1/system/health`. */
  query: HealthQuery;
}

/** The last-run cell: the locale timestamp on one line, or the stated `never`. */
function lastRunCell(job: WorkerStatus): ReactElement {
  if (job.last_run_at === null) {
    return <span style={MISSING_VALUE_STYLE}>{NEVER_RUN}</span>;
  }
  return (
    <time dateTime={job.last_run_at} style={NOWRAP_CELL_STYLE}>
      {formatTimestamp(job.last_run_at)}
    </time>
  );
}

/** The last-error cell: the readable critical tone, or the placeholder on a clean run. */
function lastErrorCell(job: WorkerStatus): ReactElement {
  if (job.last_error === null || job.last_error.trim() === '') {
    return <span style={MISSING_VALUE_STYLE}>{MISSING_VALUE}</span>;
  }
  return <span style={ERROR_TEXT_STYLE}>{job.last_error}</span>;
}

/**
 * The columns the worker-jobs table shows: job, last run and last error at the
 * wide and medium tiers, whose minimum is 406 px — well inside the 496 px
 * medium floor a 768 px viewport clears; one column whose cell is a record of
 * the three fields at the narrow tier, so the table, its caption and its
 * empty-state cell span exactly the visible region.
 */
function jobColumns(density: TableDensity): TableColumn<WorkerStatus>[] {
  if (density === 'narrow') {
    return [
      {
        key: 'record',
        header: COLUMN_ENTRY_JOB,
        render: (job) => (
          <StackedRecord
            fields={[
              { label: COLUMN_JOB, value: <code style={JOB_NAME_STYLE}>{job.job}</code> },
              { label: COLUMN_LAST_RUN, value: lastRunCell(job) },
              { label: COLUMN_LAST_ERROR, value: lastErrorCell(job) },
            ]}
          />
        ),
      },
    ];
  }
  return [
    {
      key: 'job',
      header: COLUMN_JOB,
      render: (job) => <code style={JOB_NAME_STYLE}>{job.job}</code>,
    },
    {
      key: 'last-run',
      header: COLUMN_LAST_RUN,
      render: (job) => lastRunCell(job),
    },
    {
      key: 'last-error',
      header: COLUMN_LAST_ERROR,
      render: (job) => lastErrorCell(job),
    },
  ];
}

/**
 * What the body shows for the query's current state:
 *
 * - error: `StateMessage kind="error"` carrying the failed request's message and
 *   a retry action — the request failed, so there is no report to render;
 * - loading: `StateMessage kind="loading"` until the first report arrives;
 * - success: the five component rows and the worker-jobs table inside the
 *   measured region, whose tier picks the table's columns.
 *
 * The measured region is mounted in every state so the density observer follows
 * the same element for the panel's whole life: the loading and error states
 * occupy it alone, and the component rows and jobs heading take their place
 * above it once a report arrives.
 *
 * `isError` is read first on purpose: a background refetch that fails after an
 * earlier success leaves the previous report in `data` while setting `isError`,
 * and the operator has to see the failure instead of a stale green report.
 */
function HealthBody({ query }: HealthBodyProps): ReactElement {
  const { ref, density } = useTableDensity<HTMLDivElement>();
  // The report to render, or `undefined` while the panel shows a state message.
  const report = query.isError || query.isLoading ? undefined : query.data;

  let region: ReactElement;
  if (query.isError) {
    region = (
      <StateMessage
        kind="error"
        message={failureMessage(query.error)}
        onRetry={() => {
          void query.refetch();
        }}
      />
    );
  } else if (report === undefined) {
    region = <StateMessage kind="loading" message="Checking component health\u2026" />;
  } else {
    region = (
      <Table<WorkerStatus>
        columns={jobColumns(density)}
        rows={report.workers.jobs}
        rowKey={(job) => job.job}
        loading={query.isLoading}
        empty={NO_JOBS_MESSAGE}
        caption={JOBS_CAPTION}
      />
    );
  }

  return (
    <>
      {report === undefined ? null : (
        <dl style={LIST_STYLE}>
          {componentEntries(report).map((entry) => (
            <ComponentRow key={entry.key} entry={entry} />
          ))}
        </dl>
      )}
      {report === undefined ? null : <h3 style={JOBS_HEADING_STYLE}>Background jobs</h3>}
      <div ref={ref} style={MEASURED_REGION_STYLE}>
        {region}
      </div>
    </>
  );
}

/* ============================================================================
 * Panel
 * ========================================================================== */

/**
 * The component-health panel of the `/settings` screen. Takes no props: it reads
 * `GET /api/v1/system/health` through `useSystemHealth()` and renders one `Card`
 * titled "Component health" with a Refresh action in its header.
 *
 * Refresh is the only trigger of a second read — the hook never polls — and it
 * is disabled with `Button`'s own busy state while a read is in flight, so a
 * double click cannot stack requests.
 */
export function SystemHealthPanel(): ReactElement {
  const health = useSystemHealth();

  return (
    <Card
      title={PANEL_TITLE}
      actions={
        <Button
          variant="secondary"
          size="sm"
          loading={health.isFetching}
          onClick={() => {
            void health.refetch();
          }}
        >
          {REFRESH_LABEL}
        </Button>
      }
    >
      <div style={BODY_STYLE}>
        <p style={MUTED_TEXT_STYLE}>
          The backend probes each dependency on request and reports every background job&apos;s last
          outcome. This report is read on demand and never polled; use Refresh to ask again.
        </p>
        <HealthBody query={health} />
      </div>
    </Card>
  );
}

/**
 * Default export alongside the named one, matching the settings folder's
 * convention, so either import style resolves to the same panel.
 */
export default SystemHealthPanel;
