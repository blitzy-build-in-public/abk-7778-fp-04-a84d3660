/**
 * Host-action audit trail — the admin-only `/settings` screen's audit panel
 * (AAP §0.7.3 `GET /api/v1/host-actions`, §0.6.2 which names the audit trail as
 * a `Table` consumer, §0.7.5's Settings row "Administer the fleet safely",
 * §0.7.1/§0.11.1 `features/settings/*`).
 *
 * The panel mounts `useAudit()` (frontend/src/api/queries.ts), the read hook for
 * `GET /api/v1/host-actions`. The route is admin-only and `SettingsPage` wraps
 * every panel it renders in `<RoleGate required="admin">`, so the panel takes no
 * props and adds no gate of its own; a refusal is still rendered as the server's
 * own message rather than as an empty table.
 *
 * The rules that shape this file:
 *
 * - **Server state lives in TanStack Query alone** (plan 0.14.1). The rows are
 *   read through `useAudit()` and never copied into component state; nothing
 *   here polls, because an audit row is read when an administrator opens the
 *   screen (the hook is documented as never polled).
 * - **A row shows what the API holds and no more.** `args_summary` is the
 *   bounded rendering the audit service wrote and `args_digest` is a digest;
 *   no raw argument, command line, keystroke or request payload exists in the
 *   response (plan 0.4.3), so nothing here can display one.
 * - **An empty-looking cell always says why.** A row with no recorded host name
 *   or actor email falls back to its id, and a `duration_ms` that is `null` —
 *   the row of an action still running, a terminal session opened but not yet
 *   closed (plan 0.7.2) — reads the stated placeholder rather than a blank.
 * - **Result colour is a badge, never the only carrier of the state**
 *   (plan 0.7.5): the badge's label is the word itself.
 * - **The table fits its card at every width.** The panel measures the region
 *   its card gives the table (`useTableDensity.ts`) and picks its columns from
 *   the density tier: all seven at the wide tier with long cells bounded and
 *   truncated, four priority columns at the medium tier with the dropped values
 *   folded beneath the ones that remain, and one column of stacked records at
 *   the narrow tier. No field leaves the screen and no column hides behind a
 *   horizontal scroll.
 *
 * Every value below comes from `theme.ts`; this file writes no colour, length,
 * radius, shadow or font literal of its own (plan 0.6.5), and its only controls
 * are the `Card`, `Table`, `StatusBadge` and `StateMessage` primitives.
 */
import type { CSSProperties, ReactElement } from 'react';

import { useAudit } from '../../api/queries';
import type { ActionResult, HostAction } from '../../api/types';
import { StatusBadge } from '../../components/ui/Badge';
import type { StatusTone } from '../../components/ui/Badge';
import { Card } from '../../components/ui/Card';
import { StateMessage } from '../../components/ui/StateMessage';
import { Table } from '../../components/ui/Table';
import type { TableColumn } from '../../components/ui/Table';
import { colors, fonts, fontSizes, lineHeight, space } from '../../theme';
import { StackedLines, StackedRecord, TruncatedText } from './StackedRecord';
import { MEASURED_REGION_STYLE, useTableDensity } from './useTableDensity';
import type { TableDensity } from './useTableDensity';

/* ============================================================================
 * Wording — copy, not design: every visual value is a `theme.ts` token below
 * ========================================================================== */

/** Panel heading; `Card` renders it as the section's `<h2>`. */
const PANEL_TITLE = 'Audit trail';

/** Accessible name of the table, rendered as its `<caption>`. */
const TABLE_CAPTION = 'Host-action audit trail';

/** Empty-state sentence: no action has been recorded yet, which is not an error. */
const EMPTY_MESSAGE = 'No host actions have been recorded yet.';

/** Column headers, in the order the trail is easiest to scan. */
const COLUMN_STARTED = 'Started';
const COLUMN_HOST = 'Host';
const COLUMN_ACTOR = 'Actor';
const COLUMN_ACTION = 'Action';
const COLUMN_ARGUMENTS = 'Arguments';
const COLUMN_RESULT = 'Result';
const COLUMN_DURATION = 'Duration';

/**
 * Medium-tier headers. Below the wide breakpoint the host and the actor share
 * one column and the entry itself is the table's single column, so each names
 * what it holds rather than borrowing the wide column's name.
 */
const COLUMN_SUBJECT = 'Subject';
const COLUMN_ENTRY = 'Audit entry';

/**
 * The boundary of what an audit row may carry, in one sentence (plan 0.4.3): the
 * trail records who acted on which host, the verb, a bounded summary and a
 * digest — never a command line, keystroke or request payload.
 */
const BOUNDARY_NOTE =
  'Every privileged host action is recorded with the acting user, the host, the verb, a bounded ' +
  'argument summary and a digest of the arguments, the outcome and the duration. No command line, ' +
  'keystroke or request payload is stored or shown here.';

/**
 * Stated placeholder for a value the row does not carry: no host name, no actor
 * email, or a duration that is still running. An em dash is punctuation, not a
 * design value.
 */
export const MISSING_VALUE = '—';

/** Badge wording for each audit outcome (types.ts `ActionResult`). */
const RESULT_LABELS: Readonly<Record<ActionResult, string>> = {
  ok: 'ok',
  error: 'error',
  denied: 'denied',
};

/**
 * Badge tone per outcome. `ok` reads as a healthy state (`up`), a failed action
 * is critical and a refusal is the warning tone: none of them is neutral, and
 * the label beside the colour is the word itself.
 */
const RESULT_TONES: Readonly<Record<ActionResult, StatusTone>> = {
  ok: 'up',
  error: 'critical',
  denied: 'warning',
};

/* ============================================================================
 * Styles — `theme.ts` tokens only (plan 0.6.5)
 * ========================================================================== */

/** Column of the note and the table; `Card`'s body has no gap of its own. */
const BODY_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[4],
  minWidth: 0,
};

/** Secondary prose: the boundary note under the title. */
const MUTED_TEXT_STYLE: CSSProperties = {
  margin: 0,
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  overflowWrap: 'break-word',
  minWidth: 0,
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
 * A value that must stay on one line at the wide tier: a timestamp and a
 * recorded duration read wrong split over two lines. Its own width bounds the
 * column, so the wide caps below leave room for it.
 */
const NOWRAP_CELL_STYLE: CSSProperties = {
  ...CELL_STYLE,
  whiteSpace: 'nowrap',
};

/**
 * A folded-in secondary value at the narrow tiers: the actor under the host,
 * the argument summary under the verb. Muted x-small text, because the primary
 * value above it is what the row is scanned for.
 */
const SECONDARY_TEXT_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.normal,
  minWidth: 0,
};

/**
 * The verb as a truncated mono run: the same monospace stack
 * {@link VERB_STYLE} gives the wide cell, so a dotted verb reads as one token.
 */
const MONO_TRUNCATED_STYLE: CSSProperties = {
  fontFamily: fonts.mono,
};

/** The duration beside the result badge at the medium tier: muted x-small, one line. */
const SMALL_NOWRAP_STYLE: CSSProperties = {
  ...SECONDARY_TEXT_STYLE,
  whiteSpace: 'nowrap',
};

/**
 * Upper bounds for the wide tier's capped cells, each composed from the
 * spacing scale (plan 0.6.5): a fixed share of the row rather than a pixel
 * literal. Together with the wide columns' widths they keep the seven-column
 * trail inside the 1049 px region a 1280 px viewport gives it — Started 151,
 * Host at most 152, Actor at most 184, Action at most 176, Arguments at most
 * 176, Result 72 and Duration 102 sum to 1013 px.
 *
 * The actor cap is the one worth stating: an operator's address
 * (`admin@fleetview.local`, ~146 px at the body size) is the value the column
 * exists for, so the cap leaves it room to show whole and truncates only an
 * address longer than 160 px, with the full text in the tooltip.
 */
const HOST_CAP = `calc(${space[8]} * 2)`;
const ACTOR_CAP = `calc(${space[8]} * 2 + ${space[6]})`;
const ACTION_CAP = `calc(${space[8]} * 2 + ${space[5]})`;
const ARGUMENTS_CAP = `calc(${space[8]} * 2 + ${space[5]})`;

/**
 * Upper bounds for the medium tier, where four columns share a 537 px region:
 * the host keeps the wide cap, and the actor, the verb and the arguments
 * summary are bounded so the four columns' minimums stay inside 491 px.
 */
const MEDIUM_HOST_CAP = `calc(${space[8]} + ${space[6]})`;
const MEDIUM_ACTOR_CAP = `calc(${space[8]} * 2)`;
const MEDIUM_ACTION_CAP = `calc(${space[8]} * 2 + ${space[5]})`;
const MEDIUM_ARGUMENTS_CAP = `calc(${space[8]} * 2)`;

/** A cell whose value is absent: the muted placeholder, so a gap reads as stated. */
const MISSING_VALUE_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
};

/** The verb in its own code-like run, so a dotted name reads as one token. */
const VERB_STYLE: CSSProperties = {
  color: colors.text,
  fontFamily: fonts.mono,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
};

/** The result cell: the badge and, when the row carries one, the error beneath it. */
const RESULT_CELL_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  alignItems: 'flex-start',
  gap: space[1],
  minWidth: 0,
};

/** The recorded error of a failed or refused action, beneath its badge. */
const ERROR_TEXT_STYLE: CSSProperties = {
  color: colors.criticalText,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.normal,
  // The error is arbitrary server text: it may be one unbroken token, so it
  // breaks anywhere and leaves the column's min-content width to the badge.
  overflowWrap: 'anywhere',
  minWidth: 0,
};

/* ============================================================================
 * Formatting
 * ========================================================================== */

/**
 * One module-level formatter: constructing an `Intl.DateTimeFormat` is the
 * expensive part of formatting a timestamp, and the table formats one per row.
 * The options match the users and host-token panels (plan 0.7.5).
 */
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

/** A milliseconds duration as written, and the placeholder while it is still running. */
function durationLabel(durationMs: number | null): string {
  if (durationMs === null) {
    return MISSING_VALUE;
  }
  return `${String(durationMs)} ms`;
}

/** The host a row acted on: its joined name when the backend has one, else the id. */
function hostLabel(row: HostAction): string {
  const name = row.host_name;
  if (name === null || name.trim() === '') {
    return row.host_id;
  }
  return name;
}

/** The actor: the joined email when present, else the numeric id, else a placeholder. */
function actorLabel(row: HostAction): string {
  const email = row.user_email;
  if (email !== null && email.trim() !== '') {
    return email;
  }
  if (row.user_id !== null) {
    return `user #${String(row.user_id)}`;
  }
  return MISSING_VALUE;
}

/**
 * The sentence the error state shows: the failed request's own message when it
 * carries one, so the operator reads what happened (a `403` from a changed role,
 * a `401` from an expired session) rather than a generic line; `undefined` when
 * the error has no text, so `StateMessage` falls back to its own wording.
 */
function failureMessage(error: Error | null): string | undefined {
  if (error === null) {
    return undefined;
  }
  const message = error.message.trim();
  return message === '' ? undefined : message;
}

/* ============================================================================
 * Cells
 * ========================================================================== */

/** The outcome badge alone: the word carries the state, the fill carries the severity. */
function ResultBadge({ row }: { row: HostAction }): ReactElement {
  return <StatusBadge tone={RESULT_TONES[row.result]} label={RESULT_LABELS[row.result]} />;
}

/** The recorded error of a failed or refused action, or nothing when the row carries none. */
function ResultError({ row }: { row: HostAction }): ReactElement | null {
  if (row.error === null || row.error.trim() === '') {
    return null;
  }
  return <span style={ERROR_TEXT_STYLE}>{row.error}</span>;
}

/** The result cell: the outcome badge and the recorded error, when there is one. */
function ResultCell({ row }: { row: HostAction }): ReactElement {
  return (
    <div style={RESULT_CELL_STYLE}>
      <ResultBadge row={row} />
      <ResultError row={row} />
    </div>
  );
}

/* ============================================================================
 * Table
 * ========================================================================== */

/**
 * The result of `useAudit()`, named once so the state helper below can take it
 * without this file importing TanStack Query's result types.
 */
type AuditQuery = ReturnType<typeof useAudit>;

/** Props of {@link AuditBody}: the audit query as the hook returned it. */
interface AuditBodyProps {
  /** The live query result for `GET /api/v1/host-actions`. */
  query: AuditQuery;
}

/**
 * The arguments tooltip: the full summary and the digest. The wide and medium
 * tiers truncate the summary with an ellipsis, so the tooltip is what keeps the
 * whole text and the digest reachable from the cell.
 */
function argumentsTitle(row: HostAction): string {
  return `${row.args_summary} \u2014 digest ${row.args_digest}`;
}

/** The started cell: the locale timestamp, on one line at the wide tier. */
function startedCell(row: HostAction, nowrap: boolean): ReactElement {
  return (
    <time dateTime={row.started_at} style={nowrap ? NOWRAP_CELL_STYLE : CELL_STYLE}>
      {formatTimestamp(row.started_at)}
    </time>
  );
}

/**
 * The columns the trail shows at a density tier:
 *
 * - `wide` (region ≥ 1024 px): all seven columns. Started and Duration stay on
 *   one line while Host, Actor, Action and Arguments are bounded and truncated
 *   with a tooltip, so the table fits the 1049 px region a 1280 px viewport
 *   gives it instead of pushing RESULT and DURATION out of the card.
 * - `medium` (≥ 536 px): four columns — Started; Subject (host, then actor
 *   beneath); Action (verb, then arguments summary beneath, digest in the
 *   tooltip); Result (badge, recorded error, duration).
 * - `narrow` (< 536 px): one column whose cell is a record of every field in
 *   the wide order, so the table, its caption and its empty-state cell span
 *   exactly the visible region.
 */
function auditColumns(density: TableDensity): TableColumn<HostAction>[] {
  if (density === 'wide') {
    return [
      {
        key: 'started',
        width: '14%',
        header: COLUMN_STARTED,
        render: (row) => startedCell(row, true),
      },
      {
        key: 'host',
        width: '13%',
        header: COLUMN_HOST,
        render: (row) => <TruncatedText text={hostLabel(row)} maxInlineSize={HOST_CAP} />,
      },
      {
        key: 'actor',
        width: '17%',
        header: COLUMN_ACTOR,
        render: (row) => <TruncatedText text={actorLabel(row)} maxInlineSize={ACTOR_CAP} />,
      },
      {
        key: 'action',
        width: '17%',
        header: COLUMN_ACTION,
        render: (row) => (
          <TruncatedText
            text={row.action}
            maxInlineSize={ACTION_CAP}
            style={MONO_TRUNCATED_STYLE}
          />
        ),
      },
      {
        key: 'arguments',
        width: '17%',
        header: COLUMN_ARGUMENTS,
        render: (row) => (
          <TruncatedText
            text={row.args_summary}
            maxInlineSize={ARGUMENTS_CAP}
            title={argumentsTitle(row)}
          />
        ),
      },
      {
        key: 'result',
        width: '9%',
        header: COLUMN_RESULT,
        render: (row) => <ResultCell row={row} />,
      },
      {
        key: 'duration',
        width: '9%',
        align: 'right',
        header: COLUMN_DURATION,
        render: (row) => (
          <span style={row.duration_ms === null ? MISSING_VALUE_STYLE : NOWRAP_CELL_STYLE}>
            {durationLabel(row.duration_ms)}
          </span>
        ),
      },
    ];
  }
  if (density === 'medium') {
    return [
      {
        key: 'started',
        width: '15%',
        header: COLUMN_STARTED,
        render: (row) => startedCell(row, false),
      },
      {
        key: 'subject',
        width: '28%',
        header: COLUMN_SUBJECT,
        render: (row) => (
          <StackedLines>
            <TruncatedText text={hostLabel(row)} maxInlineSize={MEDIUM_HOST_CAP} />
            <TruncatedText
              text={actorLabel(row)}
              maxInlineSize={MEDIUM_ACTOR_CAP}
              style={SECONDARY_TEXT_STYLE}
            />
          </StackedLines>
        ),
      },
      {
        key: 'action',
        width: '32%',
        header: COLUMN_ACTION,
        render: (row) => (
          <StackedLines>
            <TruncatedText
              text={row.action}
              maxInlineSize={MEDIUM_ACTION_CAP}
              style={MONO_TRUNCATED_STYLE}
            />
            <TruncatedText
              text={row.args_summary}
              maxInlineSize={MEDIUM_ARGUMENTS_CAP}
              title={argumentsTitle(row)}
              style={SECONDARY_TEXT_STYLE}
            />
          </StackedLines>
        ),
      },
      {
        key: 'result',
        width: '25%',
        header: COLUMN_RESULT,
        render: (row) => (
          <StackedLines>
            <ResultBadge row={row} />
            <ResultError row={row} />
            <span style={row.duration_ms === null ? SECONDARY_TEXT_STYLE : SMALL_NOWRAP_STYLE}>
              {durationLabel(row.duration_ms)}
            </span>
          </StackedLines>
        ),
      },
    ];
  }
  return [
    {
      key: 'entry',
      header: COLUMN_ENTRY,
      render: (row) => (
        <StackedRecord
          fields={[
            { label: COLUMN_STARTED, value: startedCell(row, false) },
            { label: COLUMN_HOST, value: hostLabel(row) },
            { label: COLUMN_ACTOR, value: actorLabel(row) },
            { label: COLUMN_ACTION, value: <code style={VERB_STYLE}>{row.action}</code> },
            { label: COLUMN_ARGUMENTS, value: row.args_summary },
            { label: COLUMN_RESULT, value: <ResultCell row={row} /> },
            { label: COLUMN_DURATION, value: durationLabel(row.duration_ms) },
          ]}
        />
      ),
    },
  ];
}

/**
 * What the panel shows for the query's current state:
 *
 * - error: `StateMessage kind="error"` carrying the failed request's message and
 *   a retry action, never an empty table — a failed request is an error, not an
 *   empty trail;
 * - loading and success: the audit table inside the measured region, whose tier
 *   picks the columns. `loading` is the query's first-load flag and the table
 *   renders its own `StateMessage kind="loading"` cell while it holds;
 * - an empty trail: the table's `empty` sentence becomes a `StateMessage
 *   kind="empty"` body cell rather than a bare empty table.
 *
 * `isError` is read first on purpose: a background refetch that fails after an
 * earlier success leaves the previous rows in `data` while setting `isError`,
 * and the operator has to see the failure instead of stale rows.
 */
function AuditBody({ query }: AuditBodyProps): ReactElement {
  const { ref, density } = useTableDensity<HTMLDivElement>();

  if (query.isError) {
    return (
      <div ref={ref} style={MEASURED_REGION_STYLE}>
        <StateMessage
          kind="error"
          message={failureMessage(query.error)}
          onRetry={() => {
            void query.refetch();
          }}
        />
      </div>
    );
  }

  const rows: HostAction[] = query.data ?? [];

  return (
    <div ref={ref} style={MEASURED_REGION_STYLE}>
      <Table<HostAction>
        columns={auditColumns(density)}
        rows={rows}
        rowKey={(row) => String(row.id)}
        loading={query.isLoading}
        empty={EMPTY_MESSAGE}
        caption={TABLE_CAPTION}
      />
    </div>
  );
}

/* ============================================================================
 * Panel
 * ========================================================================== */

/**
 * The audit-trail panel of the admin-only `/settings` screen. Takes no props: it
 * reads `GET /api/v1/host-actions` through `useAudit()` and renders one `Card`
 * titled "Audit trail" holding the boundary note and the table.
 *
 * Nothing here polls and no filter is sent: the API returns the trail newest
 * first under its own row bound, and the panel shows exactly that list.
 */
export function AuditPanel(): ReactElement {
  const audit = useAudit();

  return (
    <Card title={PANEL_TITLE}>
      <div style={BODY_STYLE}>
        <p style={MUTED_TEXT_STYLE}>{BOUNDARY_NOTE}</p>
        <AuditBody query={audit} />
      </div>
    </Card>
  );
}

/**
 * Default export alongside the named one, matching the settings folder's
 * convention, so either import style resolves to the same panel.
 */
export default AuditPanel;
