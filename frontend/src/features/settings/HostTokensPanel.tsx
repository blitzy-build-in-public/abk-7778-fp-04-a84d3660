/**
 * Host agent tokens — the admin-only `/settings` screen's token panel
 * (plan 0.7.5 "host tokens (last four, created, revoked) … actions: rotate
 * token, disable host", plan 0.7.1 `features/settings/*`, plan 0.11.1).
 *
 * The panel lists every registered host with its agent token's metadata,
 * rotates its token through `POST /api/v1/hosts/{id}/token` (`useRotateHostToken`,
 * admin only, plan 0.7.3), offers the screen's host lifecycle action —
 * disable or re-enable the host through `PATCH /api/v1/hosts/{id}` with
 * `{disabled}` (`useUpdateHost`, admin only, plan 0.7.3) — and removes a host
 * through `DELETE /api/v1/hosts/{id}` (`useDeleteHost`, admin only, plan 0.7.3),
 * the deletion half of host enrolment (plan 0.9.1). All three actions are
 * always confirmed first: the new token invalidates the host's current
 * credential at its next request (plan 0.4.2), a disabled host's agent is
 * refused at authentication until it is re-enabled, and a deletion cascades
 * the host's configuration and revokes its token for good, so an unconfirmed
 * click could silently strand or destroy a host.
 *
 * Three rules hold over the whole file:
 *
 * - **The agent token is the only secret-bearing value that reaches this
 *   folder** (plan 0.4.7). The rotated token is published to the reveal the
 *   Settings page owns and is held in component state long enough to be read
 *   once — never written to browser storage or a cookie, never placed in a URL
 *   or a query key, never stored in the TanStack Query cache, never logged,
 *   never copied to the clipboard and never included in a `Toast` message or an
 *   error string (plan 0.14.1). Nothing here offers clipboard access.
 * - **The token columns show the host's own metadata.** Plan 0.7.5 asks this
 *   panel for each token's last four, created and revoked values, and plan 0.7.2
 *   stores them on `host_tokens`. `HostSummary` publishes the stored
 *   `last_four` and the row's `created_at`/`revoked_at` as additive members of
 *   `GET /api/v1/hosts` (plan 0.7.3; docs/api.md "Member provenance"),
 *   so the three columns render those values and an em dash where the host has
 *   no token row. The argon2id digest is a member of no response, so nothing
 *   here can show it.
 * - **The table fits its card at every width.** The panel measures the region
 *   its card gives the table (`useTableDensity.ts`) and picks its columns from
 *   the density tier: six columns at the wide tier with the agent version
 *   folded under the host name, one-line names, timestamps and controls; four
 *   priority columns at the medium tier; and one column of stacked records at
 *   the narrow tier with the row's controls inside the record.
 * - **Every action is admin-gated by the screen, and composed from the
 *   primitives.** `SettingsPage` wraps the whole page — this panel included — in
 *   `RoleGate required="admin"`, and both routes enforce the same role
 *   server-side, so the panel adds no gate of its own. Plan 0.7.5's Settings
 *   actions are create user, rotate token and disable host: the user action
 *   belongs to the screen's users panel, and this panel owns the credential and
 *   its enablement only. Its only props are the reveal the page owns, so a
 *   rotation replaces any token the screen was already showing and a removed
 *   host's token leaves the screen with it.
 *
 * Every value below comes from `theme.ts`; this file writes no colour, length,
 * radius, shadow or font literal of its own (plan 0.6.5), and the only
 * controls are the `Button`, `Table`, `ConfirmDialog`, `Toast` and
 * `StateMessage` primitives, with the reveal drawn by `AgentTokenReveal`.
 * Server state lives in TanStack Query alone (plan 0.14.1); the local state is
 * the confirmation currently open and the toast.
 */
import { useState } from 'react';
import type { CSSProperties, ReactElement } from 'react';

import { ApiRequestError } from '../../api/client';
import { useDeleteHost, useHosts, useRotateHostToken, useUpdateHost } from '../../api/queries';
import type { HostSummary } from '../../api/types';
import { StatusBadge, hostStatusLabel, hostStatusTone } from '../../components/ui/Badge';
import { Button } from '../../components/ui/Button';
import { Card } from '../../components/ui/Card';
import { ConfirmDialog } from '../../components/ui/Modal';
import { StateMessage } from '../../components/ui/StateMessage';
import { Table } from '../../components/ui/Table';
import type { TableColumn } from '../../components/ui/Table';
import { Toast } from '../../components/ui/Toast';
import { colors, fonts, fontSizes, lineHeight, space } from '../../theme';
import { AgentTokenReveal, liveReveal } from './AgentTokenReveal';
import type { RevealedAgentToken } from './AgentTokenReveal';
import { StackedLines, StackedRecord, TruncatedText } from './StackedRecord';
import { MEASURED_REGION_STYLE, useTableDensity } from './useTableDensity';
import type { TableDensity } from './useTableDensity';

/* ============================================================================
 * Wording
 *
 * Copy, not design: every visual value is a `theme.ts` token below.
 * ========================================================================== */

/** Panel heading; `Card` renders it as the section's `<h2>`. */
const PANEL_TITLE = 'Host agent tokens';

/** Accessible name of the host table, rendered as its `<caption>`. */
const TABLE_CAPTION = 'Registered hosts and their agent tokens';

/** Empty-fleet sentence; `Table` renders it inside a `StateMessage kind="empty"`. */
const EMPTY_FLEET_MESSAGE = 'No hosts registered yet.';

/**
 * What a token-metadata cell shows when the host has no `host_tokens` row
 * (`HostSummary` carries the trio as `null` then, plan 0.7.2, docs/api.md).
 * Exported so a test can assert the placeholder is rendered rather than a
 * silently blank cell. An em dash is punctuation, not a design value.
 */
export const MISSING_TOKEN_VALUE = '—';

/**
 * The revocation column's value for a live token: `host_tokens.revoked_at` is
 * `null` until a revocation sets it, and creation and rotation both leave it
 * `null` (plan 0.4.2), so an empty-looking cell would read as a missing value.
 */
export const NOT_REVOKED = 'not revoked';

/** Column headers of the wide host table (plan 0.7.5). */
const COLUMN_HOST = 'Host';
const COLUMN_STATUS = 'Status';
const COLUMN_AGENT_VERSION = 'Agent version';
const COLUMN_ACTIONS = 'Actions';

/**
 * Column headers of the three token-metadata columns, in the plan 0.7.5 wording
 * "host tokens (last four, created, revoked)": the host column is already
 * headed `Host`, so the values need no second qualifier, and the shorter
 * headers are what leave the widest tier room to show a host name whole (see
 * `HOST_NAME_CAP` below).
 */
const LAST_FOUR_HEADER = 'Last four';
const CREATED_HEADER = 'Created';
const REVOKED_HEADER = 'Revoked';

/** Medium-tier headers: the three token columns fold into one named column. */
const COLUMN_TOKEN = 'Token';

/**
 * Header of the host table's single column at the narrow tier, where each cell
 * stacks one host's fields as a record.
 */
const ENTRY_HOST_AND_TOKEN = 'Host and token';

/** Line labels of the medium tier's folded token cell: three values, named in place. */
const LINE_LAST_FOUR = 'last four';
const LINE_CREATED = 'created';
const LINE_REVOKED = 'revoked';

/**
 * Honesty sentence above the table: a host with an unknown token is fixed by
 * rotating, never by looking the current one up, because the backend stores
 * only an argon2id hash (plan 0.4.2, plan 0.4.7).
 */
const INACCESSIBLE_NOTE =
  'Agent tokens cannot be retrieved after they are issued: the backend stores only an argon2id hash of each token, never the token itself. If a host has lost its token, rotate it here and install the new value on the host — there is no way to look the current one up.';

/** Host path and mode the rotated token replaces (plan 0.4.2). */
const TOKEN_PATH = '/etc/fleetview/agent.token';
const TOKEN_MODE = '0600';

/** Row action label and its accessible name, which names the host as well. */
const ROTATE_LABEL = 'Rotate token';
const ROTATE_ACCESSIBLE_PREFIX = 'Rotate the agent token for';

/** Confirmation copy; the dialog title names the host. */
const CONFIRM_TITLE_PREFIX = 'Rotate the agent token for';
const CONFIRM_LABEL = 'Rotate token';

/** The host lifecycle action's labels, one per direction (plan 0.7.5). */
const DISABLE_LABEL = 'Disable host';
const DISABLE_ACCESSIBLE_PREFIX = 'Disable the host';
const ENABLE_LABEL = 'Enable host';
const ENABLE_ACCESSIBLE_PREFIX = 'Enable the host';

/** Confirmation copy of the lifecycle action; the dialog title names the host. */
const DISABLE_TITLE_PREFIX = 'Disable the host';
const ENABLE_TITLE_PREFIX = 'Enable the host';
const DISABLE_CONFIRM_LABEL = 'Disable host';
const ENABLE_CONFIRM_LABEL = 'Enable host';

/** The deletion action's labels, one for the control and its accessible name (plan 0.9.1). */
const REMOVE_LABEL = 'Remove host';
const REMOVE_ACCESSIBLE_PREFIX = 'Remove the host';

/** Confirmation copy of the deletion action; the dialog title names the host. */
const REMOVE_TITLE_PREFIX = 'Remove the host';
const REMOVE_CONFIRM_LABEL = 'Remove host';

/** Why a row's controls are unavailable while a request is in flight. */
const ROTATE_PENDING_REASON = "Rotating this host's token…";
const LIFECYCLE_PENDING_REASON = "Changing this host's status…";
const REMOVE_PENDING_REASON = 'Removing this host…';
const OTHER_HOST_BUSY_REASON = "Another host's settings are being changed.";

/** Success toast wording; it names the host and never the token. */
const ROTATED_PREFIX = 'Token rotated for';
const DISABLED_PREFIX = 'Host disabled:';
const ENABLED_PREFIX = 'Host enabled:';
const REMOVED_PREFIX = 'Host removed:';

/** Fallback sentences when the server's error carries no message. */
const UNEXPECTED_ROTATE_ERROR = 'The agent token could not be rotated. Try again.';
const UNEXPECTED_LIFECYCLE_ERROR = 'The host could not be updated. Try again.';
const UNEXPECTED_REMOVE_ERROR = 'The host could not be removed. Try again.';

/* ============================================================================
 * Styles — `theme.ts` tokens only (plan 0.6.5)
 * ========================================================================== */

/** Column of state (or rows) and the explanation beneath it. */
const BODY_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[4],
  minWidth: 0,
};

/** Secondary prose: the honesty note above the table. */
const MUTED_TEXT_STYLE: CSSProperties = {
  margin: 0,
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  overflowWrap: 'break-word',
  minWidth: 0,
};

/**
 * A token-metadata cell whose value is absent: the muted placeholder, so an
 * empty cell reads as a stated gap rather than as a rendering fault.
 */
const MISSING_VALUE_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
};

/** The token's last four characters: four characters read as a code fragment, on one line. */
const TOKEN_FRAGMENT_STYLE: CSSProperties = {
  color: colors.text,
  fontFamily: fonts.mono,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  whiteSpace: 'nowrap',
};

/** A formatted timestamp cell: ordinary body text that stays on one line. */
const TIMESTAMP_STYLE: CSSProperties = {
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  whiteSpace: 'nowrap',
};

/**
 * A folded-in secondary value — the agent version under the host name, the
 * token lines beneath their labels — in muted x-small text.
 */
const SECONDARY_TEXT_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.normal,
  minWidth: 0,
};

/**
 * The row's action buttons at the medium and narrow tiers. They wrap instead of
 * widening the table, so a narrow region keeps every control reachable on its
 * own line.
 */
const ROW_ACTIONS_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  gap: space[2],
  minWidth: 0,
};

/**
 * The row's action buttons at the wide tier: Rotate token, Disable host and
 * Remove host stay on one line, so the three controls do not wrap into a ragged
 * second row at 1280. `whiteSpace: 'nowrap'` keeps each label on one line and
 * makes the three buttons' full widths the column's minimum, so a squeezed
 * column cannot break a caption instead of widening.
 */
const ROW_ACTIONS_NOWRAP_STYLE: CSSProperties = {
  ...ROW_ACTIONS_STYLE,
  flexWrap: 'nowrap',
  whiteSpace: 'nowrap',
};

/**
 * Upper bounds for the wide tier's bounded cells, composed from the spacing
 * scale (plan 0.6.5): the host name and the agent version beneath it share one
 * 160 px cap — at most a 184 px column once the cell's 12 px inline padding on
 * each side is counted — the bound `AuditPanel` gives its widest capped value,
 * the actor column's address.
 *
 * 160 px is what a host name is worth on screen. Plan 0.7.2 allows 1–64
 * characters of `[a-z0-9-]`, and a valid name can be wide: an 18-character
 * `smoke-pending-host` measures 136.19 px at the 14 px body size, which the
 * earlier 128 px cap cut at `smoke-pending-h…` and left the rest in the
 * tooltip. 160 px shows that name whole with room for a wider rendering of the
 * same characters, and truncates only a name longer than 160 px, with its full
 * value in the tooltip.
 *
 * The cap and the three token headers are one decision rather than two. On the
 * rendered table the six wide columns' minimums sum to 925 px (Host 152,
 * Status 93.75, Last four 93.2, Created 138.58, Revoked 82.81, Actions 364.7),
 * inside the 1032 px region a 1280 px viewport gives the table and the 1024 px
 * wide-tier floor `useTableDensity.ts` sets. The Host column grows only to the
 * widest name's own measure — smoke-pending-host takes it to 160.19 px — so
 * neither width scrolls sideways, and a 160 px cap raises the worst case to a
 * 184 px Host column and a 957 px minimum, still 67 px inside that floor. The
 * shorter `Last four` header plan 0.7.5's own wording asks for is part of that
 * room: the `Token last four` header the column once carried was 116 px of text
 * alone.
 */
const HOST_NAME_CAP = `calc(${space[8]} * 2 + ${space[6]})`;
const AGENT_VERSION_CAP = HOST_NAME_CAP;

/**
 * Upper bounds for the medium tier, where four columns share a 520 px region:
 * the host name and version are capped at 88 px and each labelled token line at
 * 160 px, which holds the four columns' minimum at 443 px — inside the 496 px
 * medium floor and the region a 768 px viewport gives the card.
 */
const MEDIUM_HOST_NAME_CAP = `calc(${space[8]} + ${space[5]})`;
const MEDIUM_AGENT_VERSION_CAP = MEDIUM_HOST_NAME_CAP;
const MEDIUM_TOKEN_CAP = `calc(${space[8]} * 2 + ${space[6]})`;

/** Paths and modes inside prose and the confirmation body. */
const INLINE_CODE_STYLE: CSSProperties = {
  fontFamily: fonts.mono,
};

/* ============================================================================
 * Types and helpers
 * ========================================================================== */

/** The outcome a `Toast` reports; it never carries any part of a token. */
interface ActionFeedback {
  /** Toast tone: `success` for a completed action, `error` for a failed one. */
  tone: 'success' | 'error';
  /** The sentence rendered by the toast. */
  message: string;
}

/**
 * The action a confirmation dialog is open for. `rotate` replaces the host's
 * credential; `disable` and `enable` move its status through
 * `PATCH /hosts/{id}` (`{disabled}`), which the same dialog confirms for the
 * same reason: both change what the host's agent may do at its next request;
 * and `remove` deletes the host record through `DELETE /hosts/{id}`, which
 * cannot be taken back (plan 0.9.1).
 */
type PendingActionKind = 'rotate' | 'disable' | 'enable' | 'remove';

/** The host and the action the open confirmation dialog belongs to. */
interface OpenConfirmation {
  /** Which confirmed action the dialog asks about. */
  kind: PendingActionKind;
  /** The host the action targets; named in the dialog and its consequence. */
  host: HostSummary;
}

/**
 * The write currently in flight, whichever mutation issued it: the kind names
 * the action so the reason each row's controls are disabled names the right one,
 * and the host id keeps the row being changed distinguishable from its siblings.
 */
interface BusyMutation {
  /** Which write is in flight: a rotation, a lifecycle change or a removal. */
  kind: 'rotate' | 'update' | 'delete';
  /** Id of the host the write targets. */
  hostId: string;
}

/**
 * The sentence the fleet list's error state shows: the failed request's own
 * message when it carries one, so the operator reads what happened rather than
 * a generic line; `undefined` when the error has no text, so `StateMessage`
 * falls back to its own wording.
 */
function queryFailureMessage(error: ApiRequestError | null): string | undefined {
  if (error === null) {
    return undefined;
  }
  const message = error.message.trim();
  return message === '' ? undefined : message;
}

/**
 * The sentence the failure toast shows for a refused or unreachable write.
 *
 * The server's own message is kept when it carries one (plan 0.7.5: an
 * unreachable host or an expired session reads as what happened), and a `429`
 * gains the wait the server asked for through `retryAfterSeconds`, which
 * `client.ts` reads from `Retry-After` and sets only for a throttled response.
 * No part of a token can reach this string: the error envelope carries a code,
 * a message and details only (plan 0.7.3), and this panel never puts a token
 * into a request body or a URL.
 */
function mutationFailureMessage(error: unknown, fallback: string): string {
  if (!(error instanceof ApiRequestError)) {
    return fallback;
  }
  const message = error.message.trim();
  const base = message === '' ? fallback : message;
  const wait = error.retryAfterSeconds;
  if (wait === null || wait <= 0) {
    return base;
  }
  const unit = wait === 1 ? 'second' : 'seconds';
  return `${base} Try again in ${wait} ${unit}.`;
}

/** The locale timestamp format the users panel also uses (plan 0.7.5). */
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
 * A host's agent version, or an em dash when the host has reported none yet
 * (`agent_version` is nullable until the first report lands).
 */
function agentVersionLabel(host: HostSummary): string {
  const version = host.agent_version;
  if (version === null || version.trim() === '') {
    return MISSING_TOKEN_VALUE;
  }
  return version;
}

/**
 * A token's last four characters, or the placeholder when the host has no
 * `host_tokens` row (`HostSummary` carries the trio as `null` then).
 */
function tokenLastFourLabel(host: HostSummary): string {
  const lastFour = host.token_last_four;
  if (lastFour === null || lastFour.trim() === '') {
    return MISSING_TOKEN_VALUE;
  }
  return lastFour;
}

/** The instant a host's current token was created, formatted, or the placeholder. */
function tokenCreatedLabel(host: HostSummary): string {
  const createdAt = host.token_created_at;
  if (createdAt === null || createdAt.trim() === '') {
    return MISSING_TOKEN_VALUE;
  }
  return formatTimestamp(createdAt);
}

/**
 * Whether the host carries token metadata at all: a host with no
 * `host_tokens` row reads `null` for all three members (docs/api.md), so the
 * trio is present together or absent together.
 */
function hasTokenMetadata(host: HostSummary): boolean {
  return (
    host.token_last_four !== null ||
    host.token_created_at !== null ||
    host.token_revoked_at !== null
  );
}

/**
 * The instant a host's token was revoked, formatted; a live token reads
 * `not revoked` rather than a blank cell (`host_tokens.revoked_at` is `null`
 * until a revocation sets it, plan 0.4.2). A host with no token row at all has
 * nothing to call live, so it reads the placeholder instead.
 */
function tokenRevokedLabel(host: HostSummary): string {
  const revokedAt = host.token_revoked_at;
  if (revokedAt !== null && revokedAt.trim() !== '') {
    return formatTimestamp(revokedAt);
  }
  if (!hasTokenMetadata(host)) {
    return MISSING_TOKEN_VALUE;
  }
  return NOT_REVOKED;
}

/** Whether the host stands disabled and its row therefore offers `Enable host`. */
function isDisabled(host: HostSummary): boolean {
  return host.status === 'disabled';
}

/* ============================================================================
 * Cells and actions
 * ========================================================================== */

/** Props of {@link TokenMetadataCell}: one token-metadata value and its style. */
interface TokenMetadataCellProps {
  /** The rendered text: the value or the placeholder. */
  text: string;
  /** The token style this value is drawn in. */
  style: CSSProperties;
  /** The ISO instant behind a timestamp cell, or `null` for a text cell. */
  dateTime: string | null;
}

/**
 * A token-metadata cell's content: the formatted value in its style, or the
 * muted placeholder when the host has no value to show. `dateTime` carries the
 * machine-readable instant beside the operator's formatted one when the cell
 * holds a timestamp (plan 0.7.5: the value the operator sees is the value the
 * API holds).
 */
function TokenMetadataCell({ text, style, dateTime }: TokenMetadataCellProps): ReactElement {
  if (dateTime === null) {
    return <span style={style}>{text}</span>;
  }
  return (
    <time dateTime={dateTime} style={style}>
      {text}
    </time>
  );
}

/** Why a row's controls are unavailable, or `undefined` when they are live. */
function busyReason(busy: BusyMutation | null, host: HostSummary): string | undefined {
  if (busy === null) {
    return undefined;
  }
  if (busy.hostId !== host.id) {
    return OTHER_HOST_BUSY_REASON;
  }
  if (busy.kind === 'rotate') {
    return ROTATE_PENDING_REASON;
  }
  return busy.kind === 'delete' ? REMOVE_PENDING_REASON : LIFECYCLE_PENDING_REASON;
}

/** Props of {@link RowActions}: one row's rotate and lifecycle controls. */
interface RowActionsProps {
  /** The host this row belongs to. */
  host: HostSummary;
  /** The write in flight, or `null` when none is. */
  busy: BusyMutation | null;
  /** Opens the confirmation dialog for a rotation; the request is never sent from here. */
  onRotate: (host: HostSummary) => void;
  /** Opens the confirmation dialog for disabling or enabling the host. */
  onToggleLifecycle: (host: HostSummary) => void;
  /** Opens the confirmation dialog for removing the host (plan 0.9.1). */
  onRemove: (host: HostSummary) => void;
  /** True at the wide tier: the three controls share one line instead of wrapping. */
  nowrap: boolean;
}

/**
 * One row's controls. Each button only opens the confirmation — rotation
 * replaces the credential the host is using, disabling stops the host's agent
 * from being accepted and removal deletes the host record and its configuration
 * for good — so `ConfirmDialog` is the single path to any of the three requests
 * (plan 0.6.2), and every control is disabled with the reason spelled out
 * through `Button`'s `disabledReason` while any write is in flight.
 *
 * The lifecycle control follows the host's status: a host that stands
 * `disabled` offers `Enable host`, every other host offers `Disable host`. The
 * status badge beside it is the server's answer after the write invalidates the
 * fleet list, never an optimistic local guess (plan 0.14.1).
 */
function RowActions({
  host,
  busy,
  onRotate,
  onToggleLifecycle,
  onRemove,
  nowrap,
}: RowActionsProps): ReactElement {
  const disabledReason = busyReason(busy, host);
  const hostDisabled = isDisabled(host);
  return (
    <div style={nowrap ? ROW_ACTIONS_NOWRAP_STYLE : ROW_ACTIONS_STYLE}>
      <Button
        variant="secondary"
        size="sm"
        disabledReason={disabledReason}
        aria-label={`${ROTATE_ACCESSIBLE_PREFIX} ${host.name}`}
        onClick={() => {
          onRotate(host);
        }}
      >
        {ROTATE_LABEL}
      </Button>
      <Button
        variant={hostDisabled ? 'secondary' : 'danger'}
        size="sm"
        disabledReason={disabledReason}
        aria-label={
          hostDisabled
            ? `${ENABLE_ACCESSIBLE_PREFIX} ${host.name}`
            : `${DISABLE_ACCESSIBLE_PREFIX} ${host.name}`
        }
        onClick={() => {
          onToggleLifecycle(host);
        }}
      >
        {hostDisabled ? ENABLE_LABEL : DISABLE_LABEL}
      </Button>
      <Button
        variant="danger"
        size="sm"
        disabledReason={disabledReason}
        aria-label={`${REMOVE_ACCESSIBLE_PREFIX} ${host.name}`}
        onClick={() => {
          onRemove(host);
        }}
      >
        {REMOVE_LABEL}
      </Button>
    </div>
  );
}

/* ============================================================================
 * Table
 * ========================================================================== */

/**
 * The host's state badge: the label carries the state, the fill carries the tone.
 * The word comes from `hostStatusLabel` so the operator reads the status the way
 * every other screen spells it and the raw enum token — `auth_failed`, which is
 * no phrase anyone writes — never reaches the cell or its accessible name
 * (plan 0.6.2, 0.7.2).
 */
function HostStatusBadge({ host }: { host: HostSummary }): ReactElement {
  return <StatusBadge tone={hostStatusTone(host.status)} label={hostStatusLabel(host.status)} />;
}

/**
 * The host cell at the wide and medium tiers: the name, then the agent version
 * beneath it. Folding the version under the name is what lets the wide table's
 * six columns and the medium table's four fit their regions; the version stays
 * on screen rather than leaving with its column.
 */
function HostCell({
  host,
  maxInlineSize,
  versionMaxInlineSize,
}: {
  host: HostSummary;
  maxInlineSize: string;
  versionMaxInlineSize: string;
}): ReactElement {
  return (
    <StackedLines>
      <TruncatedText text={host.name} maxInlineSize={maxInlineSize} />
      <TruncatedText
        text={agentVersionLabel(host)}
        maxInlineSize={versionMaxInlineSize}
        style={SECONDARY_TEXT_STYLE}
      />
    </StackedLines>
  );
}

/**
 * The token cell at the medium tier: last four, created and revoked as three
 * labelled small lines, each bounded so the column keeps its share of the row.
 */
function TokenLines({ host }: { host: HostSummary }): ReactElement {
  return (
    <StackedLines>
      <TruncatedText
        text={`${LINE_LAST_FOUR} ${tokenLastFourLabel(host)}`}
        maxInlineSize={MEDIUM_TOKEN_CAP}
        style={SECONDARY_TEXT_STYLE}
      />
      <TruncatedText
        text={`${LINE_CREATED} ${tokenCreatedLabel(host)}`}
        maxInlineSize={MEDIUM_TOKEN_CAP}
        style={SECONDARY_TEXT_STYLE}
      />
      <TruncatedText
        text={`${LINE_REVOKED} ${tokenRevokedLabel(host)}`}
        maxInlineSize={MEDIUM_TOKEN_CAP}
        style={SECONDARY_TEXT_STYLE}
      />
    </StackedLines>
  );
}

/** The token metadata cells, shared by the wide columns and the narrow record. */
function TokenLastFourCell({ host }: { host: HostSummary }): ReactElement {
  return (
    <TokenMetadataCell
      text={tokenLastFourLabel(host)}
      style={hasTokenMetadata(host) ? TOKEN_FRAGMENT_STYLE : MISSING_VALUE_STYLE}
      dateTime={null}
    />
  );
}

function TokenCreatedCell({ host }: { host: HostSummary }): ReactElement {
  return (
    <TokenMetadataCell
      text={tokenCreatedLabel(host)}
      style={host.token_created_at === null ? MISSING_VALUE_STYLE : TIMESTAMP_STYLE}
      dateTime={host.token_created_at}
    />
  );
}

function TokenRevokedCell({ host }: { host: HostSummary }): ReactElement {
  return (
    <TokenMetadataCell
      text={tokenRevokedLabel(host)}
      style={host.token_revoked_at === null ? MISSING_VALUE_STYLE : TIMESTAMP_STYLE}
      dateTime={host.token_revoked_at}
    />
  );
}

/**
 * The columns the host table shows at a density tier:
 *
 * - `wide` (region ≥ 1024 px): six columns — Host (name, then agent version
 *   beneath), Status badge, Last four, Created, Revoked and Actions. Host names
 *   and timestamps stay on one line and the three row controls share one line,
 *   so nothing wraps mid-word or onto a second row at 1280.
 * - `medium` (≥ 496 px): four columns — Host (name, then version), Status
 *   badge, Token (last four, created and revoked as labelled small lines) and
 *   Actions, which may wrap at this width.
 * - `narrow` (< 496 px): one column whose cell is a record of every field with
 *   the row's controls inside it, so the table, its caption and its empty-state
 *   cell span exactly the visible region.
 */
function hostColumns(
  density: TableDensity,
  busy: BusyMutation | null,
  onRotate: (host: HostSummary) => void,
  onToggleLifecycle: (host: HostSummary) => void,
  onRemove: (host: HostSummary) => void,
): TableColumn<HostSummary>[] {
  const actions = (host: HostSummary, nowrap: boolean): ReactElement => (
    <RowActions
      host={host}
      busy={busy}
      nowrap={nowrap}
      onRotate={onRotate}
      onToggleLifecycle={onToggleLifecycle}
      onRemove={onRemove}
    />
  );

  if (density === 'wide') {
    return [
      {
        key: 'host',
        width: '11%',
        header: COLUMN_HOST,
        render: (host) => (
          <HostCell
            host={host}
            maxInlineSize={HOST_NAME_CAP}
            versionMaxInlineSize={AGENT_VERSION_CAP}
          />
        ),
      },
      {
        key: 'status',
        width: '8%',
        header: COLUMN_STATUS,
        render: (host) => <HostStatusBadge host={host} />,
      },
      {
        key: 'token-last-four',
        width: '13%',
        header: LAST_FOUR_HEADER,
        render: (host) => <TokenLastFourCell host={host} />,
      },
      {
        key: 'token-created',
        width: '14%',
        header: CREATED_HEADER,
        render: (host) => <TokenCreatedCell host={host} />,
      },
      {
        key: 'token-revoked',
        width: '14%',
        header: REVOKED_HEADER,
        render: (host) => <TokenRevokedCell host={host} />,
      },
      {
        // Plan 0.7.5 gives the Settings screen three actions: create user,
        // rotate token and disable host. The credential, its enablement and
        // the removal plan 0.9.1 lists under host enrolment are the
        // host-scoped ones and live here; create user belongs to the screen's
        // users panel and host creation to the enrolment panel.
        key: 'actions',
        width: '40%',
        header: COLUMN_ACTIONS,
        render: (host) => actions(host, true),
      },
    ];
  }
  if (density === 'medium') {
    return [
      {
        key: 'host',
        width: '22%',
        header: COLUMN_HOST,
        render: (host) => (
          <HostCell
            host={host}
            maxInlineSize={MEDIUM_HOST_NAME_CAP}
            versionMaxInlineSize={MEDIUM_AGENT_VERSION_CAP}
          />
        ),
      },
      {
        key: 'status',
        width: '13%',
        header: COLUMN_STATUS,
        render: (host) => <HostStatusBadge host={host} />,
      },
      {
        key: 'token',
        width: '30%',
        header: COLUMN_TOKEN,
        render: (host) => <TokenLines host={host} />,
      },
      {
        key: 'actions',
        width: '35%',
        header: COLUMN_ACTIONS,
        render: (host) => actions(host, false),
      },
    ];
  }
  return [
    {
      key: 'record',
      header: ENTRY_HOST_AND_TOKEN,
      render: (host) => (
        <StackedRecord
          fields={[
            { label: COLUMN_HOST, value: host.name },
            { label: COLUMN_STATUS, value: <HostStatusBadge host={host} /> },
            { label: COLUMN_AGENT_VERSION, value: agentVersionLabel(host) },
            { label: LAST_FOUR_HEADER, value: <TokenLastFourCell host={host} /> },
            { label: CREATED_HEADER, value: <TokenCreatedCell host={host} /> },
            { label: REVOKED_HEADER, value: <TokenRevokedCell host={host} /> },
            { label: COLUMN_ACTIONS, value: actions(host, false) },
          ]}
        />
      ),
    },
  ];
}

/**
 * The result of `useHosts()`, named once so the table helper below can take it
 * without this file importing TanStack Query's result types.
 */
type HostsQuery = ReturnType<typeof useHosts>;

/** Props of {@link HostTokensTable}: the fleet query and the row-action paths. */
interface HostTokensTableProps {
  /** The live query result for `GET /api/v1/hosts`. */
  query: HostsQuery;
  /** The write in flight, or `null` when none is. */
  busy: BusyMutation | null;
  /** Opens the confirmation dialog for a rotation. */
  onRotate: (host: HostSummary) => void;
  /** Opens the confirmation dialog for disabling or enabling a host. */
  onToggleLifecycle: (host: HostSummary) => void;
  /** Opens the confirmation dialog for removing a host. */
  onRemove: (host: HostSummary) => void;
}

/**
 * What the panel shows for the fleet query's current state:
 *
 * - error: `StateMessage kind="error"` carrying the failed request's message
 *   and a retry action, so a failed request never looks like an empty fleet;
 * - loading and success: the host table inside the measured region, whose tier
 *   picks the columns. `loading` is the query's first-load flag and the table
 *   renders its own `StateMessage kind="loading"` cell while it holds, so the
 *   header and the state cell never appear blank;
 * - an empty fleet: the table's `empty` sentence becomes a `StateMessage
 *   kind="empty"` in the body cell rather than a bare empty table.
 *
 * `isError` is read first on purpose: a background refetch that fails after an
 * earlier success leaves the previous rows in `data` while setting `isError`,
 * and the operator has to see the failure instead of stale hosts.
 */
function HostTokensTable({
  query,
  busy,
  onRotate,
  onToggleLifecycle,
  onRemove,
}: HostTokensTableProps): ReactElement {
  const { ref, density } = useTableDensity<HTMLDivElement>();

  if (query.isError) {
    return (
      <div ref={ref} style={MEASURED_REGION_STYLE}>
        <StateMessage
          kind="error"
          message={queryFailureMessage(query.error)}
          onRetry={() => {
            void query.refetch();
          }}
        />
      </div>
    );
  }

  const rows: HostSummary[] = query.data ?? [];

  return (
    <div ref={ref} style={MEASURED_REGION_STYLE}>
      <Table<HostSummary>
        columns={hostColumns(density, busy, onRotate, onToggleLifecycle, onRemove)}
        rows={rows}
        rowKey={(host) => host.id}
        loading={query.isLoading}
        empty={EMPTY_FLEET_MESSAGE}
        caption={TABLE_CAPTION}
      />
    </div>
  );
}

/* ============================================================================
 * Confirmation body
 * ========================================================================== */

/** Props of {@link RotateConfirmBody}: the host whose credential is being replaced. */
interface RotateConfirmBodyProps {
  /** Display name of the host the rotation targets. */
  hostName: string;
}

/**
 * What the confirmation dialog states before the request is sent: the current
 * token stops working at the host's next request, the replacement is shown
 * only once, and where it has to be installed (plan 0.4.2). The dialog's title
 * already names the host, so this body names the consequence.
 */
function RotateConfirmBody({ hostName }: RotateConfirmBodyProps): ReactElement {
  return (
    <>
      Rotating replaces the agent token for {hostName}. Its current token stops working at the
      host&apos;s next request, and the new one is shown only once: install it on the host at{' '}
      <code style={INLINE_CODE_STYLE}>{TOKEN_PATH}</code> (mode{' '}
      <code style={INLINE_CODE_STYLE}>{TOKEN_MODE}</code>) immediately after rotating.
    </>
  );
}

/**
 * What the confirmation dialog states before a host is disabled: the host's
 * agent is refused at authentication while the status stands (the same refusal a
 * revoked credential gets, plan 0.4.2), nothing is deleted, and the token row is
 * left intact so re-enabling resumes the same credential (plan 0.7.3).
 */
function DisableConfirmBody({ hostName }: RotateConfirmBodyProps): ReactElement {
  return (
    <>
      Disabling {hostName} refuses its agent at authentication from its next request on: reports
      and channel handshakes stop being accepted while the host stands disabled. Its history,
      configuration and token row are kept, so enabling the host again later resumes the same
      token without a rotation.
    </>
  );
}

/**
 * What the confirmation dialog states before a host is re-enabled: the existing
 * token is accepted again, and the host returns to the status its last
 * availability interval records — or `pending` when it never reported — until its
 * next accepted report (plan 0.7.3).
 */
function EnableConfirmBody({ hostName }: RotateConfirmBodyProps): ReactElement {
  return (
    <>
      Enabling {hostName} accepts its agent&apos;s existing token again; no new credential is
      needed. The host returns to the status its last availability interval records, or
      &lsquo;pending&rsquo; when it never reported, and its next accepted report makes it
      &lsquo;up&rsquo;.
    </>
  );
}

/**
 * What the confirmation dialog states before a host is removed: the record and
 * its configuration are deleted, the token is revoked and the delete cannot be
 * taken back; the metric series stay in InfluxDB until their retention expires
 * and become unreachable from the API (plan 0.7.2, 0.7.3).
 */
function RemoveConfirmBody({ hostName }: RotateConfirmBodyProps): ReactElement {
  return (
    <>
      Removing {hostName} deletes the host record and its host-scoped configuration — log sources,
      service checks, deployment targets, labels and alert state — revokes its agent token and
      closes its control channel, so the agent&apos;s next request is refused. This cannot be
      undone: re-enrolling the host creates a new record with a new token. Its metric series stay
      in InfluxDB until their retention expires and are no longer reachable from the API.
    </>
  );
}

/** The dialog title for a confirmed action; every title names the host. */
function confirmationTitle(kind: PendingActionKind, hostName: string): string {
  switch (kind) {
    case 'rotate':
      return `${CONFIRM_TITLE_PREFIX} ${hostName}?`;
    case 'disable':
      return `${DISABLE_TITLE_PREFIX} ${hostName}?`;
    case 'enable':
      return `${ENABLE_TITLE_PREFIX} ${hostName}?`;
    case 'remove':
      return `${REMOVE_TITLE_PREFIX} ${hostName}?`;
    default: {
      const exhaustiveCheck: never = kind;
      return exhaustiveCheck;
    }
  }
}

/** The dialog's confirm-button label for a confirmed action. */
function confirmationLabel(kind: PendingActionKind): string {
  switch (kind) {
    case 'rotate':
      return CONFIRM_LABEL;
    case 'disable':
      return DISABLE_CONFIRM_LABEL;
    case 'enable':
      return ENABLE_CONFIRM_LABEL;
    case 'remove':
      return REMOVE_CONFIRM_LABEL;
    default: {
      const exhaustiveCheck: never = kind;
      return exhaustiveCheck;
    }
  }
}

/**
 * The consequence body of a confirmed action. Rotation and disabling take
 * something away and read in the danger variant; enabling restores the host's
 * agent and reads in the primary one.
 */
function ConfirmationBody({
  kind,
  hostName,
}: {
  kind: PendingActionKind;
  hostName: string;
}): ReactElement {
  switch (kind) {
    case 'rotate':
      return <RotateConfirmBody hostName={hostName} />;
    case 'disable':
      return <DisableConfirmBody hostName={hostName} />;
    case 'enable':
      return <EnableConfirmBody hostName={hostName} />;
    case 'remove':
      return <RemoveConfirmBody hostName={hostName} />;
    default: {
      const exhaustiveCheck: never = kind;
      return exhaustiveCheck;
    }
  }
}

/* ============================================================================
 * Panel
 * ========================================================================== */

/** Props of {@link HostTokensPanel}: the one reveal the Settings page owns. */
export interface HostTokensPanelProps {
  /**
   * The reveal on screen when this panel produced it — the rotated token that
   * has not been superseded, dismissed or retired — and `null` otherwise.
   */
  reveal: RevealedAgentToken | null;
  /**
   * Publishes the token a successful rotation returned. It replaces whatever
   * reveal the page was holding, so a token the rotation superseded — including
   * one the enrolment panel was showing for the same host — leaves the screen at
   * once.
   */
  onReveal: (reveal: RevealedAgentToken) => void;
  /** Ends the reveal: the page drops the token from its state. */
  onDismissReveal: () => void;
  /**
   * Ends the reveal when its host is the one just removed: the host and its
   * token no longer exist, so neither panel may keep presenting it.
   */
  onHostRemoved: (hostId: string) => void;
}

/**
 * The host agent tokens panel of the admin-only `/settings` screen (plan
 * 0.7.5). It reads `GET /api/v1/hosts` through `useHosts()`, rotates a host's
 * token through `useRotateHostToken()` and disables or re-enables a host
 * through `useUpdateHost()`.
 *
 * Confirm is the only path to any of the three calls: a row button opens a
 * `ConfirmDialog` naming the host and its consequence, and the mutation is
 * issued from that dialog's confirm handler alone. On a successful rotation the
 * new token is published to the reveal `SettingsPage` owns and shown once above
 * the table through `AgentTokenReveal`, inside this panel's own `Card`; because
 * that is the page's single reveal slot, a second rotation replaces the value
 * rather than accumulating reveals, and any token the rotation superseded is
 * gone. A removal ends the reveal for that host out of the delete's own success
 * path, whatever the fleet read answers afterwards. On a successful lifecycle
 * change a toast names the host and the new state, and the fleet list the
 * mutation invalidated re-reads the host's status — the panel holds no copy of
 * it. On failure the server's message becomes an error toast, with the
 * `Retry-After` wait appended when the response was a `429`.
 */
export function HostTokensPanel({
  reveal,
  onReveal,
  onDismissReveal,
  onHostRemoved,
}: HostTokensPanelProps): ReactElement {
  const hostsQuery = useHosts();
  const rotateToken = useRotateHostToken();
  const updateHost = useUpdateHost();
  const deleteHost = useDeleteHost();

  // The action the open confirmation dialog asks about, or null while the table
  // is the only surface. Holds no credential.
  const [confirmation, setConfirmation] = useState<OpenConfirmation | null>(null);
  // The toast's outcome; the message never contains any part of a token.
  const [feedback, setFeedback] = useState<ActionFeedback | null>(null);

  // One write at a time: whichever mutation is in flight names the action and
  // the host, so every row's controls can say why they are disabled.
  let busy: BusyMutation | null = null;
  if (rotateToken.isPending && rotateToken.variables !== undefined) {
    busy = { kind: 'rotate', hostId: rotateToken.variables.hostId };
  } else if (updateHost.isPending && updateHost.variables !== undefined) {
    busy = { kind: 'update', hostId: updateHost.variables.hostId };
  } else if (deleteHost.isPending && deleteHost.variables !== undefined) {
    busy = { kind: 'delete', hostId: deleteHost.variables.hostId };
  }

  const openRotateConfirm = (host: HostSummary): void => {
    setConfirmation({ kind: 'rotate', host });
  };

  const openLifecycleConfirm = (host: HostSummary): void => {
    setConfirmation({ kind: isDisabled(host) ? 'enable' : 'disable', host });
  };

  const openRemoveConfirm = (host: HostSummary): void => {
    setConfirmation({ kind: 'remove', host });
  };

  const cancelConfirm = (): void => {
    setConfirmation(null);
  };

  const confirmRotate = (host: HostSummary): void => {
    rotateToken.mutate(
      { hostId: host.id },
      {
        onSuccess: (result) => {
          // The token goes straight to the page's single reveal slot, replacing
          // any token the screen was showing: not persisted, not cached, not
          // logged.
          onReveal({
            hostId: host.id,
            hostName: host.name,
            token: result.agent_token,
            source: 'rotation',
          });
          setFeedback({ tone: 'success', message: `${ROTATED_PREFIX} ${host.name}` });
        },
        onError: (error) => {
          // The dialog closes on failure too, so the error toast is the
          // visible outcome and the operator can retry from the row.
          setFeedback({
            tone: 'error',
            message: mutationFailureMessage(error, UNEXPECTED_ROTATE_ERROR),
          });
        },
        onSettled: () => {
          setConfirmation(null);
        },
      },
    );
  };

  const confirmLifecycle = (host: HostSummary, disabled: boolean): void => {
    updateHost.mutate(
      { hostId: host.id, patch: { disabled } },
      {
        onSuccess: () => {
          // The resulting status is the server's: `useUpdateHost` invalidates
          // the fleet list, whose refetch paints the badge. No local copy.
          setFeedback({
            tone: 'success',
            message: disabled
              ? `${DISABLED_PREFIX} ${host.name}`
              : `${ENABLED_PREFIX} ${host.name}`,
          });
        },
        onError: (error) => {
          setFeedback({
            tone: 'error',
            message: mutationFailureMessage(error, UNEXPECTED_LIFECYCLE_ERROR),
          });
        },
        onSettled: () => {
          setConfirmation(null);
        },
      },
    );
  };

  const confirmRemove = (host: HostSummary): void => {
    deleteHost.mutate(
      { hostId: host.id },
      {
        onSuccess: () => {
          // The host and its token no longer exist, so the reveal presenting
          // that credential ends with the delete, whatever the fleet read
          // answers afterwards. The fleet list the mutation invalidated drops
          // the row; the host's cached detail subtree was removed rather than
          // refetched.
          onHostRemoved(host.id);
          setFeedback({ tone: 'success', message: `${REMOVED_PREFIX} ${host.name}` });
        },
        onError: (error) => {
          setFeedback({
            tone: 'error',
            message: mutationFailureMessage(error, UNEXPECTED_REMOVE_ERROR),
          });
        },
        onSettled: () => {
          setConfirmation(null);
        },
      },
    );
  };

  const confirmOpenAction = (): void => {
    if (confirmation === null) {
      return;
    }
    if (confirmation.kind === 'rotate') {
      confirmRotate(confirmation.host);
    } else if (confirmation.kind === 'remove') {
      confirmRemove(confirmation.host);
    } else {
      confirmLifecycle(confirmation.host, confirmation.kind === 'disable');
    }
  };

  // Derived while rendering, never synced in an effect: a settled fleet list
  // that no longer holds the revealed host retires it here as well as on the
  // page, through the one shared rule, so a caller rendering this panel alone
  // cannot show a deleted host's token (plan 0.4.2).
  const shownReveal = liveReveal(reveal, hostsQuery);

  return (
    <>
      <Card title={PANEL_TITLE}>
        <div style={BODY_STYLE}>
          <p style={MUTED_TEXT_STYLE}>{INACCESSIBLE_NOTE}</p>
          {shownReveal === null ? null : (
            <AgentTokenReveal reveal={shownReveal} onDismiss={onDismissReveal} />
          )}
          <HostTokensTable
            query={hostsQuery}
            busy={busy}
            onRotate={openRotateConfirm}
            onToggleLifecycle={openLifecycleConfirm}
            onRemove={openRemoveConfirm}
          />
        </div>
      </Card>
      {confirmation === null ? null : (
        <ConfirmDialog
          open
          title={confirmationTitle(confirmation.kind, confirmation.host.name)}
          body={<ConfirmationBody kind={confirmation.kind} hostName={confirmation.host.name} />}
          confirmLabel={confirmationLabel(confirmation.kind)}
          variant={confirmation.kind === 'enable' ? 'primary' : 'danger'}
          pending={
            confirmation.kind === 'rotate'
              ? rotateToken.isPending
              : confirmation.kind === 'remove'
                ? deleteHost.isPending
                : updateHost.isPending
          }
          onConfirm={confirmOpenAction}
          onCancel={cancelConfirm}
        />
      )}
      {feedback === null ? null : (
        <Toast
          tone={feedback.tone}
          message={feedback.message}
          onDismiss={() => {
            setFeedback(null);
          }}
        />
      )}
    </>
  );
}

/**
 * Default export alongside the named one, matching the settings folder's
 * convention, so either import style resolves to the same panel.
 */
export default HostTokensPanel;
