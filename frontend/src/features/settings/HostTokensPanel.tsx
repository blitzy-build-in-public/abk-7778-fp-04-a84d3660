/**
 * Host agent tokens — the admin-only `/settings` screen's token panel
 * (plan 0.7.5 "host tokens (last four, created, revoked) … actions: rotate
 * token", plan 0.7.1 `features/settings/*`, plan 0.11.1).
 *
 * The panel lists every registered host and rotates its agent token through
 * `POST /api/v1/hosts/{id}/token` (`useRotateHostToken`, admin only, plan
 * 0.7.3). Rotation is the one action here, and it is always confirmed: the new
 * token invalidates the host's current credential at its next request
 * (plan 0.4.2), so an unconfirmed click could silently strand a host.
 *
 * Three rules hold over the whole file:
 *
 * - **The agent token is the only secret-bearing value that reaches this
 *   folder** (plan 0.4.7). The rotated token is held in component state long
 *   enough to be read once, then discarded with the panel. It is never written
 *   to browser storage or a cookie, never placed in a URL or a query key,
 *   never stored in the TanStack Query cache, never logged, never copied to
 *   the clipboard and never included in a `Toast` message or an error string
 *   (plan 0.14.1). Nothing here offers clipboard access.
 * - **Token metadata has no API.** Plan 0.7.5 asks this panel for each token's
 *   last four, created and revoked values, and plan 0.7.2 stores them on
 *   `host_tokens`, but plan 0.7.3's `GET /api/v1/hosts` carries no token
 *   metadata and there is no token-listing endpoint. The three columns stay
 *   and say `not exposed by the API` with a tooltip naming the gap, rather
 *   than fabricating a value or extending another folder's declaration.
 * - **Only rotation is offered.** Host creation, enable/disable and deletion
 *   appear in plan 0.7.5's Settings row but belong to other panels of that
 *   screen; this panel owns agent credentials only and has no lifecycle
 *   control for a host.
 *
 * Every value below comes from `theme.ts`; this file writes no colour, length,
 * radius, shadow or font literal of its own (plan 0.6.5), and the only
 * controls are the `Button`, `Table`, `ConfirmDialog`, `Toast` and
 * `StateMessage` primitives. Server state lives in TanStack Query alone
 * (plan 0.14.1); the local state is the transient one-time reveal and the
 * confirmation currently open.
 */
import { useState } from 'react';
import type { CSSProperties, ReactElement } from 'react';

import { ApiRequestError } from '../../api/client';
import { useHosts, useRotateHostToken } from '../../api/queries';
import type { HostSummary } from '../../api/types';
import { StatusBadge, hostStatusTone } from '../../components/ui/Badge';
import { Button } from '../../components/ui/Button';
import { Card } from '../../components/ui/Card';
import { ConfirmDialog } from '../../components/ui/Modal';
import { StateMessage } from '../../components/ui/StateMessage';
import { Table } from '../../components/ui/Table';
import { Toast } from '../../components/ui/Toast';
import { borderWidth, colors, fonts, fontSizes, lineHeight, radii, space } from '../../theme';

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
 * The text every token-metadata column falls back to when the declared
 * `HostSummary` carries no such field (plan 0.7.3 exposes none). Exported so a
 * test can assert the gap is rendered rather than silently blank.
 */
export const NOT_EXPOSED = 'not exposed by the API';

/**
 * Tooltips per token column, citing plan 0.7.5 (which lists the value) against
 * plan 0.7.3 (which exposes no endpoint carrying it).
 */
const LAST_FOUR_TITLE =
  "Plan 0.7.5 lists the token's last four here, but plan 0.7.3's GET /api/v1/hosts carries no token metadata and there is no token-listing endpoint.";
const CREATED_TITLE =
  "Plan 0.7.5 lists when the token was created here, but plan 0.7.3's GET /api/v1/hosts carries no token metadata and there is no token-listing endpoint.";
const REVOKED_TITLE =
  "Plan 0.7.5 lists when the token was revoked here, but plan 0.7.3's GET /api/v1/hosts carries no token metadata and there is no token-listing endpoint.";

/**
 * Honesty sentence above the table: a host with an unknown token is fixed by
 * rotating, never by looking the current one up, because the backend stores
 * only an argon2id hash (plan 0.4.2, plan 0.4.7).
 */
const INACCESSIBLE_NOTE =
  'Agent tokens cannot be retrieved after they are issued: the backend stores only an argon2id hash of each token, never the token itself. If a host has lost its token, rotate it here and install the new value on the host — there is no way to look the current one up.';

/** Heading of the one-time reveal panel; the host name completes it. */
const REVEAL_HEADING_PREFIX = 'New agent token for';

/** Accessible name of the reveal panel. */
const REVEAL_REGION_LABEL = 'New agent token';

/**
 * The reveal's warning, verbatim from the panel's contract: the token is
 * shown once and the backend keeps only its hash.
 */
const REVEAL_WARNING =
  'Copy this token now and install it on the host. It is shown once and cannot be retrieved again — the backend stores only an argon2id hash.';

/** Host path and mode the rotated token replaces (plan 0.4.2). */
const TOKEN_PATH = '/etc/fleetview/agent.token';
const TOKEN_MODE = '0600';

/** Row action label and its accessible name, which names the host as well. */
const ROTATE_LABEL = 'Rotate token';
const ROTATE_ACCESSIBLE_PREFIX = 'Rotate the agent token for';

/** Confirmation copy; the dialog title names the host. */
const CONFIRM_TITLE_PREFIX = 'Rotate the agent token for';
const CONFIRM_LABEL = 'Rotate token';

/** Why a row's rotate control is unavailable while a rotation is in flight. */
const ROTATE_PENDING_REASON = "Rotating this host's token…";
const OTHER_ROTATION_REASON = "Another host's token is being rotated.";

/** Success toast wording; it names the host and never the token. */
const ROTATED_PREFIX = 'Token rotated for';

/** Fallback sentence when the server's error carries no message. */
const UNEXPECTED_ROTATE_ERROR = 'The agent token could not be rotated. Try again.';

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

/** Secondary prose: the honesty note and the reveal's install hint. */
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
 * The one-time reveal panel: a control-filled well with a warning-coloured
 * edge so the operator cannot miss it. It sits above the table inside the
 * panel's own `Card`.
 */
const REVEAL_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[3],
  paddingBlock: space[4],
  paddingInline: space[4],
  backgroundColor: colors.control,
  border: `${borderWidth} solid ${colors.warning}`,
  borderRadius: radii.md,
  minWidth: 0,
};

/** Heading of the reveal panel; `Card` owns the section's `<h2>`, so this is an `<h3>`. */
const REVEAL_HEADING_STYLE: CSSProperties = {
  margin: 0,
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.md,
  lineHeight: lineHeight.tight,
  overflowWrap: 'break-word',
};

/** The token itself, set in the monospace stack and readable in full. */
const REVEAL_TOKEN_STYLE: CSSProperties = {
  display: 'block',
  margin: 0,
  paddingBlock: space[3],
  paddingInline: space[3],
  backgroundColor: colors.bg,
  border: `${borderWidth} solid ${colors.border}`,
  borderRadius: radii.sm,
  color: colors.text,
  fontFamily: fonts.mono,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  // A 32-byte token can be one long unbroken run: break anywhere so it stays
  // inside the panel instead of widening it.
  wordBreak: 'break-all',
  overflowWrap: 'anywhere',
  minWidth: 0,
};

/** The unmissable warning sentence: the readable warning tone on the well. */
const REVEAL_WARNING_STYLE: CSSProperties = {
  margin: 0,
  color: colors.warningText,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  fontWeight: 600,
  lineHeight: lineHeight.normal,
  overflowWrap: 'break-word',
  minWidth: 0,
};

/** Action row of the reveal panel (the Dismiss button). */
const REVEAL_ACTIONS_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  gap: space[2],
  minWidth: 0,
};

/** The fallback cell's muted text, so an absent API value reads as a gap. */
const NOT_EXPOSED_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
};

/** Paths and modes inside prose and the confirmation body. */
const INLINE_CODE_STYLE: CSSProperties = {
  fontFamily: fonts.mono,
};

/* ============================================================================
 * Types and helpers
 * ========================================================================== */

/**
 * The one-time token a rotation returned, held in component memory only. It is
 * never persisted, cached, logged, copied or put in a URL (plan 0.4.7).
 */
interface RevealedToken {
  /** Display name of the host the token belongs to. */
  hostName: string;
  /** The token itself, replaced in place when another rotation succeeds. */
  token: string;
}

/** The outcome a `Toast` reports; it never carries any part of a token. */
interface RotationFeedback {
  /** Toast tone: `success` for a completed rotation, `error` for a failed one. */
  tone: 'success' | 'error';
  /** The sentence rendered by the toast. */
  message: string;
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
 * The sentence the failure toast shows for a refused or unreachable rotation.
 *
 * The server's own message is kept when it carries one (plan 0.7.5: an
 * unreachable host or an expired session reads as what happened), and a `429`
 * gains the wait the server asked for through `retryAfterSeconds`, which
 * `client.ts` reads from `Retry-After` and sets only for a throttled response.
 * No part of a token can reach this string: the error envelope carries a code,
 * a message and details only (plan 0.7.3), and this panel never puts a token
 * into a request body or a URL.
 */
function rotateFailureMessage(error: unknown): string {
  if (!(error instanceof ApiRequestError)) {
    return UNEXPECTED_ROTATE_ERROR;
  }
  const message = error.message.trim();
  const base = message === '' ? UNEXPECTED_ROTATE_ERROR : message;
  const wait = error.retryAfterSeconds;
  if (wait === null || wait <= 0) {
    return base;
  }
  const unit = wait === 1 ? 'second' : 'seconds';
  return `${base} Try again in ${wait} ${unit}.`;
}

/**
 * A host's agent version, or an em dash when the host has reported none yet
 * (`agent_version` is nullable until the first report lands).
 */
function agentVersionLabel(host: HostSummary): string {
  const version = host.agent_version;
  if (version === null || version.trim() === '') {
    return '—';
  }
  return version;
}

/* ============================================================================
 * Cells and actions
 * ========================================================================== */

/** Props of {@link NotExposedCell}: the gap this cell reports and its tooltip. */
interface NotExposedCellProps {
  /** Tooltip citing plan 0.7.3 against plan 0.7.5 for this column. */
  title: string;
}

/**
 * The text of a token-metadata column no API answers. The declared
 * `HostSummary` has no field for it (plan 0.7.3), so the cell states the gap
 * rather than fabricating a value, and the tooltip carries the reason.
 */
function NotExposedCell({ title }: NotExposedCellProps): ReactElement {
  return (
    <span title={title} style={NOT_EXPOSED_STYLE}>
      {NOT_EXPOSED}
    </span>
  );
}

/** Props of {@link RotateAction}: one row's rotate control. */
interface RotateActionProps {
  /** The host this row belongs to. */
  host: HostSummary;
  /** Id of the host whose rotation is in flight, or `null` when none is. */
  pendingHostId: string | null;
  /** Opens the confirmation dialog for a host; the request is never sent from here. */
  onRotate: (host: HostSummary) => void;
}

/**
 * One row's rotate control. The button only opens the confirmation: rotation
 * replaces the credential the host is using, so `ConfirmDialog` is the single
 * path to the request (plan 0.6.2). While a rotation is in flight the control
 * is disabled with the reason spelled out through `Button`'s `disabledReason`.
 */
function RotateAction({ host, pendingHostId, onRotate }: RotateActionProps): ReactElement {
  const rowPending = pendingHostId === host.id;
  const otherPending = pendingHostId !== null && !rowPending;
  let disabledReason: string | undefined;
  if (rowPending) {
    disabledReason = ROTATE_PENDING_REASON;
  } else if (otherPending) {
    disabledReason = OTHER_ROTATION_REASON;
  }
  return (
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
  );
}

/* ============================================================================
 * Table
 * ========================================================================== */

/**
 * The result of `useHosts()`, named once so the table helper below can take it
 * without this file importing TanStack Query's result types.
 */
type HostsQuery = ReturnType<typeof useHosts>;

/** Props of {@link HostTokensTable}: the fleet query and the rotate path. */
interface HostTokensTableProps {
  /** The live query result for `GET /api/v1/hosts`. */
  query: HostsQuery;
  /** Id of the host whose rotation is in flight, or `null` when none is. */
  pendingHostId: string | null;
  /** Opens the confirmation dialog for a host. */
  onRotate: (host: HostSummary) => void;
}

/**
 * What the panel shows for the fleet query's current state:
 *
 * - error: `StateMessage kind="error"` carrying the failed request's message
 *   and a retry action, so a failed request never looks like an empty fleet;
 * - loading and success: the host table. `loading` is the query's first-load
 *   flag and the table renders its own `StateMessage kind="loading"` cell while
 *   it holds, so the header and the state cell never appear blank;
 * - an empty fleet: the table's `empty` sentence becomes a `StateMessage
 *   kind="empty"` in the body cell rather than a bare empty table.
 *
 * `isError` is read first on purpose: a background refetch that fails after an
 * earlier success leaves the previous rows in `data` while setting `isError`,
 * and the operator has to see the failure instead of stale hosts.
 */
function HostTokensTable({ query, pendingHostId, onRotate }: HostTokensTableProps): ReactElement {
  if (query.isError) {
    return (
      <StateMessage
        kind="error"
        message={queryFailureMessage(query.error)}
        onRetry={() => {
          void query.refetch();
        }}
      />
    );
  }

  const rows: HostSummary[] = query.data ?? [];

  return (
    <Table<HostSummary>
      columns={[
        {
          key: 'host',
          header: 'Host',
          render: (host) => host.name,
        },
        {
          key: 'status',
          header: 'Status',
          render: (host) => <StatusBadge tone={hostStatusTone(host.status)} label={host.status} />,
        },
        {
          key: 'agent-version',
          header: 'Agent version',
          render: (host) => agentVersionLabel(host),
        },
        {
          key: 'token-last-four',
          header: 'Token last four',
          render: () => <NotExposedCell title={LAST_FOUR_TITLE} />,
        },
        {
          key: 'token-created',
          header: 'Token created',
          render: () => <NotExposedCell title={CREATED_TITLE} />,
        },
        {
          key: 'token-revoked',
          header: 'Token revoked',
          render: () => <NotExposedCell title={REVOKED_TITLE} />,
        },
        {
          // Rotation is the only host-mutating action in this panel. Host
          // creation, enable/disable (`PATCH /hosts/{id}`) and deletion appear
          // in plan 0.7.5's Settings row but belong to other panels of the
          // screen; this panel owns agent credentials only.
          key: 'actions',
          header: 'Actions',
          render: (host) => (
            <RotateAction host={host} pendingHostId={pendingHostId} onRotate={onRotate} />
          ),
        },
      ]}
      rows={rows}
      rowKey={(host) => host.id}
      loading={query.isLoading}
      empty={EMPTY_FLEET_MESSAGE}
      caption={TABLE_CAPTION}
    />
  );
}

/* ============================================================================
 * One-time reveal
 * ========================================================================== */

/** Props of {@link TokenReveal}: the rotated token and the dismiss path. */
interface TokenRevealProps {
  /** The host name and token the rotation returned. */
  reveal: RevealedToken;
  /** Clears the reveal from component state. */
  onDismiss: () => void;
}

/**
 * The one-time reveal: the host name, the token in the monospace stack and the
 * warning that it cannot be retrieved again. There is no copy button and no
 * clipboard call — the operator selects and installs the value with whatever
 * tool they already use (plan 0.4.7).
 *
 * The reveal lives in component state only. Unmounting the panel discards it,
 * which is the intended behaviour and needs no cleanup side effect.
 */
function TokenReveal({ reveal, onDismiss }: TokenRevealProps): ReactElement {
  return (
    <section style={REVEAL_STYLE} aria-label={REVEAL_REGION_LABEL}>
      <h3 style={REVEAL_HEADING_STYLE}>
        {REVEAL_HEADING_PREFIX} {reveal.hostName}
      </h3>
      <code style={REVEAL_TOKEN_STYLE}>{reveal.token}</code>
      <p style={REVEAL_WARNING_STYLE}>{REVEAL_WARNING}</p>
      <p style={MUTED_TEXT_STYLE}>
        Install it on the host at <code style={INLINE_CODE_STYLE}>{TOKEN_PATH}</code> (mode{' '}
        <code style={INLINE_CODE_STYLE}>{TOKEN_MODE}</code>) before the next request it makes.
      </p>
      <div style={REVEAL_ACTIONS_STYLE}>
        <Button variant="secondary" size="sm" onClick={onDismiss}>
          Dismiss
        </Button>
      </div>
    </section>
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

/* ============================================================================
 * Panel
 * ========================================================================== */

/**
 * The host agent tokens panel of the admin-only `/settings` screen (plan
 * 0.7.5). Takes no props: it reads `GET /api/v1/hosts` through `useHosts()`
 * and rotates a host's token through `useRotateHostToken()`.
 *
 * Confirm is the only path to the rotate call: the row button opens a
 * `ConfirmDialog` (`variant="danger"`), and the mutation is issued from its
 * confirm handler alone. On success the new token is kept in component state
 * and shown once above the table; a second rotation replaces that value rather
 * than accumulating reveals. On failure the server's message becomes an error
 * toast, with the `Retry-After` wait appended when the response was a `429`.
 */
export function HostTokensPanel(): ReactElement {
  const hostsQuery = useHosts();
  const rotateToken = useRotateHostToken();

  // The host whose confirmation dialog is open, or null while the table is the
  // only surface. Holds no credential.
  const [confirmHost, setConfirmHost] = useState<HostSummary | null>(null);
  // The rotation's one-time result: in memory only, discarded on dismiss or
  // unmount, replaced by the next successful rotation.
  const [revealed, setRevealed] = useState<RevealedToken | null>(null);
  // The toast's outcome; the message never contains any part of a token.
  const [feedback, setFeedback] = useState<RotationFeedback | null>(null);

  const pendingHostId = rotateToken.isPending
    ? (rotateToken.variables?.hostId ?? null)
    : null;

  const openConfirm = (host: HostSummary): void => {
    setConfirmHost(host);
  };

  const cancelConfirm = (): void => {
    setConfirmHost(null);
  };

  const confirmRotate = (): void => {
    const host = confirmHost;
    if (host === null) {
      return;
    }
    rotateToken.mutate(
      { hostId: host.id },
      {
        onSuccess: (result) => {
          // The token stays in this component's memory until it is dismissed
          // or the panel unmounts: not persisted, not cached, not logged.
          setRevealed({ hostName: host.name, token: result.agent_token });
          setFeedback({ tone: 'success', message: `${ROTATED_PREFIX} ${host.name}` });
          setConfirmHost(null);
        },
        onError: (error) => {
          // The dialog closes on failure too, so the error toast is the
          // visible outcome and the operator can retry from the row.
          setFeedback({ tone: 'error', message: rotateFailureMessage(error) });
          setConfirmHost(null);
        },
      },
    );
  };

  return (
    <>
      <Card title={PANEL_TITLE}>
        <div style={BODY_STYLE}>
          <p style={MUTED_TEXT_STYLE}>{INACCESSIBLE_NOTE}</p>
          {revealed === null ? null : (
            <TokenReveal
              reveal={revealed}
              onDismiss={() => {
                setRevealed(null);
              }}
            />
          )}
          <HostTokensTable
            query={hostsQuery}
            pendingHostId={pendingHostId}
            onRotate={openConfirm}
          />
        </div>
      </Card>
      {confirmHost === null ? null : (
        <ConfirmDialog
          open
          title={`${CONFIRM_TITLE_PREFIX} ${confirmHost.name}?`}
          body={<RotateConfirmBody hostName={confirmHost.name} />}
          confirmLabel={CONFIRM_LABEL}
          variant="danger"
          pending={rotateToken.isPending}
          onConfirm={confirmRotate}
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
