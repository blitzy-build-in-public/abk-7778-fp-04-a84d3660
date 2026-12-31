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
import { colors, fonts, fontSizes, lineHeight, space } from '../../theme';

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
  overflowWrap: 'break-word',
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

/** The result cell: the outcome badge and the recorded error, when there is one. */
function ResultCell({ row }: { row: HostAction }): ReactElement {
  return (
    <div style={RESULT_CELL_STYLE}>
      <StatusBadge tone={RESULT_TONES[row.result]} label={RESULT_LABELS[row.result]} />
      {row.error === null || row.error.trim() === '' ? null : (
        <span style={ERROR_TEXT_STYLE}>{row.error}</span>
      )}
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
 * What the panel shows for the query's current state:
 *
 * - error: `StateMessage kind="error"` carrying the failed request's message and
 *   a retry action, never an empty table — a failed request is an error, not an
 *   empty trail;
 * - loading and success: the audit table. `loading` is the query's first-load
 *   flag and the table renders its own `StateMessage kind="loading"` cell while
 *   it holds;
 * - an empty trail: the table's `empty` sentence becomes a `StateMessage
 *   kind="empty"` body cell rather than a bare empty table.
 *
 * `isError` is read first on purpose: a background refetch that fails after an
 * earlier success leaves the previous rows in `data` while setting `isError`,
 * and the operator has to see the failure instead of stale rows.
 */
function AuditBody({ query }: AuditBodyProps): ReactElement {
  if (query.isError) {
    return (
      <StateMessage
        kind="error"
        message={failureMessage(query.error)}
        onRetry={() => {
          void query.refetch();
        }}
      />
    );
  }

  const rows: HostAction[] = query.data ?? [];

  return (
    <Table<HostAction>
      columns={[
        {
          key: 'started',
          header: COLUMN_STARTED,
          render: (row) => (
            <time dateTime={row.started_at} style={CELL_STYLE}>
              {formatTimestamp(row.started_at)}
            </time>
          ),
        },
        {
          key: 'host',
          header: COLUMN_HOST,
          render: (row) => <span style={CELL_STYLE}>{hostLabel(row)}</span>,
        },
        {
          key: 'actor',
          header: COLUMN_ACTOR,
          render: (row) => <span style={CELL_STYLE}>{actorLabel(row)}</span>,
        },
        {
          key: 'action',
          header: COLUMN_ACTION,
          render: (row) => <code style={VERB_STYLE}>{row.action}</code>,
        },
        {
          key: 'arguments',
          header: COLUMN_ARGUMENTS,
          render: (row) => (
            <span style={CELL_STYLE} title={`digest ${row.args_digest}`}>
              {row.args_summary}
            </span>
          ),
        },
        {
          key: 'result',
          header: COLUMN_RESULT,
          render: (row) => <ResultCell row={row} />,
        },
        {
          key: 'duration',
          header: COLUMN_DURATION,
          align: 'right',
          render: (row) => (
            <span style={row.duration_ms === null ? MISSING_VALUE_STYLE : CELL_STYLE}>
              {durationLabel(row.duration_ms)}
            </span>
          ),
        },
      ]}
      rows={rows}
      rowKey={(row) => String(row.id)}
      loading={query.isLoading}
      empty={EMPTY_MESSAGE}
      caption={TABLE_CAPTION}
    />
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
