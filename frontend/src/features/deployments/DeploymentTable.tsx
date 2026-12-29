/**
 * DeploymentTable — the deployments history grid with a confirmed rollback
 * (AAP 0.6.2, 0.7.1, 0.7.2, 0.7.3, 0.7.5).
 *
 * DeploymentsPage (all hosts) and Host detail → Deployments (one host) render
 * this table from the rows their own `useDeployments` query returned. The
 * component is presentational and fetches nothing (AAP 0.4.5, 0.14.1): server
 * state stays in TanStack Query, and the rollback mutation invalidates the
 * affected keys itself, so a rollback appears as its own new row.
 *
 * What the rows say, and why:
 *
 * - A rollback is recorded as a new `kind='rollback'` row and never rewrites
 *   the deployment it reverses (AAP 0.7.2). Every row is a valid rollback
 *   target on the same terms — not running, and a `from_sha` recorded —
 *   including a rollback row, whose own reversed shas make it eligible in turn.
 * - `running` wears the neutral tone, never `warning`: warning means degraded,
 *   and an in-progress deploy is not a fault (AAP 0.7.5).
 * - A failed deployment shows the failing step the agent streamed — the last
 *   non-empty line of `output_excerpt` — under its status badge, and keeps its
 *   previous commit as the rollback target (AAP 0.7.5).
 * - Duration reads the recorded timestamps and no wall clock ticks it: the row
 *   is a record, not a timer, so the screen stays deterministic (AAP 0.14.2).
 *
 * The rollback control:
 *
 * - The action sits inside `RoleGate required="operator"` so a viewer reads why
 *   the action is unavailable instead of meeting a dead button (AAP 0.7.5). The
 *   row's `Button` carries a specific `disabledReason` when the deployment is
 *   running or recorded no previous revision.
 * - Confirming goes through `ConfirmDialog` (`variant="danger"`), whose body
 *   names the consequence in words and states that the action creates a new
 *   deployment record (AAP 0.6.2).
 * - Each confirmation mints one idempotency key, reused by every retry of that
 *   confirmation, so a retried rollback cannot restart the service twice (AAP
 *   0.1.1, 0.4.3). Only the deployment id and that key are sent: no path, unit
 *   name, command or free-form argument.
 * - A failed confirm keeps the dialog open with the mapped `ApiRequestError`
 *   message and turns the confirm control into "Retry".
 *
 * Every colour, length and type value comes from `theme.ts`; the monospace
 * treatment is the `.fv-mono` class of `styles/tokens.css`. Every grid and
 * control here is a primitive of `components/ui/`, and no literal palette or
 * spacing value exists in this file (AAP 0.6.5).
 */
import { useState } from 'react';
import type { CSSProperties, ReactElement, ReactNode } from 'react';

import type { ApiRequestError } from '../../api/client';
import { useRollbackDeployment } from '../../api/queries';
import type { Deployment, DeploymentStatus, RollbackResponse } from '../../api/types';
import { StatusBadge } from '../../components/ui/Badge';
import type { StatusTone } from '../../components/ui/Badge';
import { Button } from '../../components/ui/Button';
import { ConfirmDialog } from '../../components/ui/Modal';
import { Table } from '../../components/ui/Table';
import type { TableColumn } from '../../components/ui/Table';
import { Toast } from '../../components/ui/Toast';
import { colors, fontSizes, lineHeight, space } from '../../theme';
import { RoleGate } from '../auth/RoleGate';

/* ============================================================================
 * Module constants
 * ========================================================================== */

/** Empty-state sentence used when the caller supplies none. */
const DEFAULT_EMPTY_MESSAGE = 'No deployments in this window.';

/** Accessible name of the table, rendered as its `<caption>`. */
const CAPTION = 'Deployment history';

/** Characters of each commit sha shown in a row; the full value stays in `title`. */
const SHORT_SHA_LENGTH = 7;

/** Longest failing-step line shown under a failed status badge. */
const FAILING_STEP_MAX_LENGTH = 120;

/** Placeholder for a cell with nothing recorded. */
const PLACEHOLDER = '—';

/** Time unit conversions for the duration label; not design values. */
const MS_PER_SECOND = 1_000;
const SECONDS_PER_MINUTE = 60;
const MINUTES_PER_HOUR = 60;

/** Rollback control labels. */
const ROLLBACK_LABEL = 'Roll back';
const RETRY_LABEL = 'Retry';
const CANCEL_LABEL = 'Cancel';

/** Specific reasons a row's rollback control is unavailable (AAP 0.7.5). */
const RUNNING_REASON = 'This deployment is still running.';
const NO_PREVIOUS_REVISION_REASON = 'No previous revision is recorded for this deployment.';

/** Rollback failure sentences, chosen by the backend's stable error code (AAP 0.7.3). */
const AGENT_OFFLINE_MESSAGE =
  "The host's agent channel is not connected, so the rollback was not started.";
const NOT_FOUND_MESSAGE = 'This deployment no longer exists.';
const RATE_LIMITED_FALLBACK = 'Too many host actions — try again shortly.';
const DEFAULT_ERROR_MESSAGE = 'The rollback could not be started.';

/**
 * Consequence sentence for the unreachable dialog state in which no previous
 * revision was recorded: the control cannot open for such a row, so this is a
 * defensive sentence rather than a path an operator reaches.
 */
const NO_REVISION_CONSEQUENCE =
  'It restarts the configured service. This creates a new deployment record and does not rewrite the deployment being reversed.';

/** Kind labels: plain words, with no status colour borrowed for read-only data (AAP 0.7.5). */
const KIND_LABELS: Record<Deployment['kind'], string> = {
  deploy: 'Deploy',
  rollback: 'Rollback',
};

/** `started_at` formatter: the operator's locale, short date and medium time (AAP 0.7.5). */
const STARTED_FORMATTER = new Intl.DateTimeFormat(undefined, {
  dateStyle: 'short',
  timeStyle: 'medium',
});

/**
 * Column widths, as percentages of the table: layout geometry rather than
 * design values, forwarded verbatim by `Table` to the header and body cells.
 * The actions column carries no width so it sizes to its control.
 */
const COLUMN_WIDTHS = {
  host: '12%',
  revision: '20%',
  kind: '9%',
  status: '24%',
  duration: '9%',
  started: '14%',
} as const;

/* ============================================================================
 * Styles — theme.ts tokens only (AAP 0.6.5)
 * ========================================================================== */

/** Muted placeholder for a cell with nothing recorded. */
const MUTED_STYLE: CSSProperties = {
  color: colors.textMuted,
};

/** The revision pair stays on one line so the arrow never wraps away from its shas. */
const REVISION_STYLE: CSSProperties = {
  whiteSpace: 'nowrap',
};

/** Status badge and, for a failed row, its failing step stack in one cell. */
const STATUS_CELL_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  alignItems: 'flex-start',
  gap: space[1],
  minWidth: 0,
};

/** The failing step: small and muted beneath the badge, wrapping rather than overflowing. */
const FAILING_STEP_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.normal,
  overflowWrap: 'break-word',
  minWidth: 0,
};

/**
 * The failure message inside the confirmation dialog: the critical TEXT tone,
 * which measures 5.29:1 on `colors.surface` — the dialog's fill — where the
 * status fill would fall below the AA minimum (AAP 0.6.5).
 */
const DIALOG_ERROR_STYLE: CSSProperties = {
  color: colors.criticalText,
};

/* ============================================================================
 * Formatting helpers
 * ========================================================================== */

/** First seven characters of a commit sha; a shorter string is returned whole. */
function abbreviate(sha: string): string {
  return sha.slice(0, SHORT_SHA_LENGTH);
}

/** Epoch milliseconds of an ISO-8601 timestamp, or `null` when it cannot be parsed. */
function parseTimestamp(value: string | null): number | null {
  if (value === null || value === '') {
    return null;
  }
  const parsed = Date.parse(value);
  return Number.isFinite(parsed) ? parsed : null;
}

/**
 * How long a deployment took: `42s` under a minute, `3m 12s` under an hour and
 * `1h 04m` above it (AAP 0.7.5).
 */
function formatElapsed(elapsedMs: number): string {
  const totalSeconds = Math.floor(elapsedMs / MS_PER_SECOND);
  if (totalSeconds < SECONDS_PER_MINUTE) {
    return `${totalSeconds}s`;
  }
  const totalMinutes = Math.floor(totalSeconds / SECONDS_PER_MINUTE);
  if (totalMinutes < MINUTES_PER_HOUR) {
    return `${totalMinutes}m ${totalSeconds % SECONDS_PER_MINUTE}s`;
  }
  const hours = Math.floor(totalMinutes / MINUTES_PER_HOUR);
  const minutes = totalMinutes % MINUTES_PER_HOUR;
  return `${hours}h ${String(minutes).padStart(2, '0')}m`;
}

/**
 * The recorded duration of a deployment, or `null` while `finished_at` is
 * absent or either timestamp cannot be parsed. A negative span — a clock
 * corrected mid-run — is clamped to zero rather than shown as negative.
 */
function durationLabel(deployment: Deployment): string | null {
  const startedAt = parseTimestamp(deployment.started_at);
  const finishedAt = parseTimestamp(deployment.finished_at);
  if (startedAt === null || finishedAt === null) {
    return null;
  }
  return formatElapsed(Math.max(0, finishedAt - startedAt));
}

/** `started_at` in the operator's locale, or `null` when it cannot be parsed. */
function startedLabel(value: string): string | null {
  const parsed = parseTimestamp(value);
  if (parsed === null) {
    return null;
  }
  return STARTED_FORMATTER.format(new Date(parsed));
}

/**
 * The failing step of a failed deployment: the last non-empty trimmed line of
 * `output_excerpt`, which is what the agent streamed when the run stopped (AAP
 * 0.7.5). `null` when the excerpt holds no text, so the cell renders nothing
 * rather than an empty element.
 */
function failingStep(excerpt: string | null): string | null {
  if (excerpt === null) {
    return null;
  }
  const lines = excerpt
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter((line) => line !== '');
  const last = lines[lines.length - 1];
  return last ?? null;
}

/** `text` cut to `maxLength` characters plus an ellipsis; the full value stays in `title`. */
function truncate(text: string, maxLength: number): string {
  return text.length <= maxLength ? text : `${text.slice(0, maxLength)}…`;
}

/**
 * The badge tone of a deployment status (AAP 0.7.5): a succeeded deploy is
 * `up`, a failed one is `critical`, and a running one is `neutral` — never
 * `warning`, which means degraded rather than in-progress. The `switch` is
 * exhaustive over the union, so a new status is a compile error until it has a
 * tone.
 */
function deploymentStatusTone(status: DeploymentStatus): StatusTone {
  switch (status) {
    case 'succeeded':
      return 'up';
    case 'failed':
      return 'critical';
    case 'running':
      return 'neutral';
    default: {
      const exhaustiveCheck: never = status;
      return exhaustiveCheck;
    }
  }
}

/**
 * Why a row's rollback control is unavailable, or `null` when it is available.
 *
 * The rule is one sentence: a deployment can be rolled back when it is not
 * still running and recorded the revision it replaced (AAP 0.4.3, 0.7.2). A
 * failed deploy qualifies — rolling back to `from_sha` is the recovery path —
 * and so does a rollback row, whose own reversed shas make it a valid target in
 * turn.
 */
function rollbackBlockedReason(deployment: Deployment): string | null {
  if (deployment.status === 'running') {
    return RUNNING_REASON;
  }
  if (deployment.from_sha === null) {
    return NO_PREVIOUS_REVISION_REASON;
  }
  return null;
}

/* ============================================================================
 * Failure mapping
 * ========================================================================== */

/** A throttled rollback, naming the wait the server asked for when it sent one. */
function rateLimitedMessage(retryAfterSeconds: number | null): string {
  if (retryAfterSeconds !== null && retryAfterSeconds > 0) {
    return `Too many host actions — try again in ${retryAfterSeconds} s`;
  }
  return RATE_LIMITED_FALLBACK;
}

/** The server's own message, or the plain fallback when it carried none. */
function serverMessage(error: ApiRequestError): string {
  const message = error.message.trim();
  return message === '' ? DEFAULT_ERROR_MESSAGE : message;
}

/**
 * The sentence the dialog shows for a rollback the control plane refused or
 * never received, mapped by `ApiRequestError.code` — the stable machine code,
 * never the prose (AAP 0.7.3). An unlisted code keeps the server's own message
 * rather than being reworded here.
 */
function rollbackErrorMessage(error: ApiRequestError): string {
  switch (error.code) {
    case 'agent_offline':
      return AGENT_OFFLINE_MESSAGE;
    case 'validation_error':
      return serverMessage(error);
    case 'rate_limited':
      return rateLimitedMessage(error.retryAfterSeconds);
    case 'not_found':
      return NOT_FOUND_MESSAGE;
    default:
      return serverMessage(error);
  }
}

/**
 * One v4 UUID idempotency key for a confirmed rollback (AAP 0.1.1).
 *
 * `crypto.randomUUID()` is secure-context only while the composed stack is
 * served over plain HTTP on a trusted network (AAP 0.9.2), so the same v4
 * layout is assembled from `getRandomValues` when `randomUUID` is unavailable.
 */
function newRequestId(): string {
  const source = globalThis.crypto;
  if (typeof source.randomUUID === 'function') {
    return source.randomUUID();
  }
  const bytes = new Uint8Array(16);
  source.getRandomValues(bytes);
  // Version 4 (random) and the RFC 4122 variant bits.
  bytes[6] = ((bytes[6] ?? 0) & 0x0f) | 0x40;
  bytes[8] = ((bytes[8] ?? 0) & 0x3f) | 0x80;
  const hex = Array.from(bytes, (byte) => byte.toString(16).padStart(2, '0')).join('');
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

/* ============================================================================
 * Cell components
 * ========================================================================== */

/** One abbreviated commit sha with its full value in `title` (AAP 0.7.2). */
function ShaLabel({ sha }: { readonly sha: string }): ReactElement {
  return (
    <span className="fv-mono" title={sha}>
      {abbreviate(sha)}
    </span>
  );
}

/** `from_sha → to_sha`, or a placeholder when either side was never recorded. */
function RevisionCell({ deployment }: { readonly deployment: Deployment }): ReactElement {
  const { from_sha: fromSha, to_sha: toSha } = deployment;
  if (fromSha === null || toSha === null) {
    return (
      <span aria-hidden="true" style={MUTED_STYLE}>
        {PLACEHOLDER}
      </span>
    );
  }
  return (
    <span className="fv-mono" style={REVISION_STYLE}>
      <span title={fromSha}>{abbreviate(fromSha)}</span>
      {' → '}
      <span title={toSha}>{abbreviate(toSha)}</span>
    </span>
  );
}

/** Status badge and, for a failed deployment, the failing step beneath it (AAP 0.7.5). */
function StatusCell({ deployment }: { readonly deployment: Deployment }): ReactElement {
  const step = deployment.status === 'failed' ? failingStep(deployment.output_excerpt) : null;
  return (
    <span style={STATUS_CELL_STYLE}>
      <StatusBadge tone={deploymentStatusTone(deployment.status)} label={deployment.status} />
      {step === null ? null : (
        <span style={FAILING_STEP_STYLE} title={step}>
          {truncate(step, FAILING_STEP_MAX_LENGTH)}
        </span>
      )}
    </span>
  );
}

/** Recorded duration, or a placeholder while the deployment is still running. */
function DurationCell({ deployment }: { readonly deployment: Deployment }): ReactElement {
  const duration = durationLabel(deployment);
  if (duration === null) {
    return (
      <span aria-hidden="true" style={MUTED_STYLE}>
        {PLACEHOLDER}
      </span>
    );
  }
  return <span>{duration}</span>;
}

/** `started_at` in the operator's locale, or a placeholder when it cannot be parsed. */
function StartedCell({ deployment }: { readonly deployment: Deployment }): ReactElement {
  const label = startedLabel(deployment.started_at);
  if (label === null) {
    return (
      <span aria-hidden="true" style={MUTED_STYLE}>
        {PLACEHOLDER}
      </span>
    );
  }
  return <time dateTime={deployment.started_at}>{label}</time>;
}

/* ============================================================================
 * Rollback confirmation content
 * ========================================================================== */

/**
 * Dialog title naming the host whose deployment is being reversed: the map's
 * name for a multi-host table, the fixed host's name for a host detail table,
 * and the host id only when neither is known.
 */
function rollbackTitle(
  deployment: Deployment,
  hostNames?: Record<string, string>,
  hostName?: string,
): string {
  const name = hostNames?.[deployment.host_id] ?? hostName ?? deployment.host_id;
  return `Roll back ${name}?`;
}

/**
 * The confirmation body: the exact consequence in words, naming both commits
 * behind their abbreviated labels (full values in `title`), and — after a
 * failed confirm — the mapped failure message in an alert region (AAP 0.6.2).
 * Rendered inside `ConfirmDialog`'s `<p>`, so it holds inline content only.
 */
function rollbackBody(deployment: Deployment, errorMessage: string | null): ReactNode {
  const { from_sha: fromSha, to_sha: toSha } = deployment;
  let consequence: ReactNode;
  if (fromSha === null) {
    consequence = NO_REVISION_CONSEQUENCE;
  } else if (toSha === null) {
    consequence = (
      <>
        {'It checks out the previous commit '}
        <ShaLabel sha={fromSha} />
        {' and restarts the configured service. This creates a new deployment '}
        {'record and does not rewrite the deployment being reversed.'}
      </>
    );
  } else {
    consequence = (
      <>
        {'It leaves '}
        <ShaLabel sha={toSha} />
        {' behind, checks out the previous commit '}
        <ShaLabel sha={fromSha} />
        {' and restarts the configured service. This creates a new deployment '}
        {'record and does not rewrite the deployment being reversed.'}
      </>
    );
  }
  return (
    <>
      {consequence}
      {errorMessage === null ? null : (
        <>
          <br />
          <span role="alert" style={DIALOG_ERROR_STYLE}>
            {errorMessage}
          </span>
        </>
      )}
    </>
  );
}

/* ============================================================================
 * Props
 * ========================================================================== */

/** Props of {@link DeploymentTable}. */
export interface DeploymentTableProps {
  /** Rows from the caller's `useDeployments` query — this component fetches nothing. */
  deployments: Deployment[];
  /** While true the table body shows its loading state. */
  loading?: boolean;
  /** Empty-state sentence; defaults to 'No deployments in this window.'. */
  emptyMessage?: string;
  /**
   * host_id → display name for a table covering several hosts. When supplied,
   * a Host column is rendered and the rollback confirmation names each row's
   * host through it.
   */
  hostNames?: Record<string, string>;
  /**
   * Display name of the single host whose history this table lists (host
   * detail), used in the rollback confirmation so it names the host rather
   * than its id. It renders no Host column: the caller has already fixed which
   * host the table covers. A row whose host `hostNames` names uses that name.
   */
  hostName?: string;
  /** Called with the new rollback row's id after a confirmed rollback succeeds. */
  onRolledBack?: (result: RollbackResponse) => void;
}

/** The confirmation in flight: which deployment, and the idempotency key for it. */
interface PendingRollback {
  readonly deployment: Deployment;
  /** Minted once per confirmation and reused by every retry of it (AAP 0.1.1). */
  readonly requestId: string;
}

/* ============================================================================
 * Component
 * ========================================================================== */

/**
 * Deployment history table with a confirmed, idempotent rollback per row.
 *
 * Presentational: rows arrive as a prop, nothing is fetched and no server state
 * is copied into component state (AAP 0.14.1). The mutation invalidates the
 * affected query keys itself, so the caller's `useDeployments` query refetches
 * and a rollback appears as its own new row.
 */
export function DeploymentTable({
  deployments,
  loading,
  emptyMessage,
  hostNames,
  hostName,
  onRolledBack,
}: DeploymentTableProps): ReactElement {
  const rollback = useRollbackDeployment();
  const [pending, setPending] = useState<PendingRollback | null>(null);
  const [rollbackError, setRollbackError] = useState<string | null>(null);
  const [toastMessage, setToastMessage] = useState<string | null>(null);

  const openRollback = (deployment: Deployment): void => {
    setRollbackError(null);
    setPending({ deployment, requestId: newRequestId() });
  };

  const cancelRollback = (): void => {
    // ConfirmDialog disables both actions while pending, so this guard only
    // keeps a racing call harmless.
    if (rollback.isPending) {
      return;
    }
    setPending(null);
    setRollbackError(null);
  };

  const confirmRollback = (): void => {
    if (pending === null || rollback.isPending) {
      return;
    }
    const { deployment, requestId } = pending;
    setRollbackError(null);
    rollback.mutate(
      { deploymentId: deployment.id, requestId },
      {
        onSuccess: (result) => {
          setPending(null);
          setRollbackError(null);
          setToastMessage(`Rollback started — new deployment #${result.deployment_id}`);
          onRolledBack?.(result);
        },
        onError: (error) => {
          // The dialog stays open so the operator can retry with the same
          // idempotency key; nothing is discarded.
          setRollbackError(rollbackErrorMessage(error));
        },
      },
    );
  };

  const columns: TableColumn<Deployment>[] = [];

  if (hostNames !== undefined) {
    columns.push({
      key: 'host',
      header: 'Host',
      width: COLUMN_WIDTHS.host,
      render: (deployment) => hostNames[deployment.host_id] ?? deployment.host_id,
    });
  }

  columns.push(
    {
      key: 'revision',
      header: 'Revision',
      width: COLUMN_WIDTHS.revision,
      render: (deployment) => <RevisionCell deployment={deployment} />,
    },
    {
      key: 'kind',
      header: 'Kind',
      width: COLUMN_WIDTHS.kind,
      render: (deployment) => KIND_LABELS[deployment.kind],
    },
    {
      key: 'status',
      header: 'Status',
      width: COLUMN_WIDTHS.status,
      render: (deployment) => <StatusCell deployment={deployment} />,
    },
    {
      key: 'duration',
      header: 'Duration',
      width: COLUMN_WIDTHS.duration,
      render: (deployment) => <DurationCell deployment={deployment} />,
    },
    {
      key: 'started',
      header: 'Started',
      width: COLUMN_WIDTHS.started,
      render: (deployment) => <StartedCell deployment={deployment} />,
    },
    {
      key: 'actions',
      header: 'Actions',
      render: (deployment) => {
        const blockedReason = rollbackBlockedReason(deployment);
        return (
          <RoleGate required="operator">
            <Button
              variant="secondary"
              size="sm"
              disabledReason={blockedReason ?? undefined}
              onClick={() => {
                openRollback(deployment);
              }}
            >
              {ROLLBACK_LABEL}
            </Button>
          </RoleGate>
        );
      },
    },
  );

  return (
    <>
      <Table
        columns={columns}
        rows={deployments}
        rowKey={(deployment) => String(deployment.id)}
        empty={emptyMessage ?? DEFAULT_EMPTY_MESSAGE}
        loading={loading}
        caption={CAPTION}
      />
      {pending === null ? null : (
        <ConfirmDialog
          open
          title={rollbackTitle(pending.deployment, hostNames, hostName)}
          body={rollbackBody(pending.deployment, rollbackError)}
          confirmLabel={rollbackError === null ? ROLLBACK_LABEL : RETRY_LABEL}
          cancelLabel={CANCEL_LABEL}
          variant="danger"
          pending={rollback.isPending}
          onConfirm={confirmRollback}
          onCancel={cancelRollback}
        />
      )}
      {toastMessage === null ? null : (
        <Toast
          tone="success"
          message={toastMessage}
          onDismiss={() => {
            setToastMessage(null);
          }}
        />
      )}
    </>
  );
}

/**
 * Default export alongside the named one, as the dashboard's other modules
 * carry: a consumer may import either form.
 */
export default DeploymentTable;
