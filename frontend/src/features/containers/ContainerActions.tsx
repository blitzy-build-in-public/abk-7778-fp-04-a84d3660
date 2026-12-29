/**
 * ContainerActions — the allowlisted lifecycle controls for one container
 * (plan 0.4.3, 0.6.2, 0.6.5, 0.7.3, 0.7.5).
 *
 * The privileged surface this file exposes is a closed set: `start`, `stop`,
 * `restart` and — when the parent passes `onOpenLogs` — opening a container's
 * log drawer. The three verbs are three of the seven daemon calls the agent
 * compiles into its Docker client (plan 0.4.3). Nothing here creates, execs
 * into, attaches to, removes, copies, archives, updates, pauses or kills a
 * container, and no free-text or "advanced" verb may be added: this button set
 * is the whole reach the browser has into a host's daemon.
 *
 * Four rules shape the code:
 *
 * - **Destructive actions are confirmed (plan 0.6.2).** `stop` and `restart`
 *   open `ConfirmDialog` from `components/ui/Modal.tsx` with `variant="danger"`,
 *   naming the container and the signals its processes receive; `start` fires
 *   directly because it takes nothing away.
 * - **The daemon is the source of truth (plan 0.14.1).** Nothing is written
 *   into the query cache optimistically: `useContainerAction` invalidates the
 *   host's container list in its own `onSuccess`, and the toast reports the verb
 *   and the `audit_id` of the `host_actions` row the control plane recorded
 *   (plan 0.4.3). No mutation result is kept in state.
 * - **A viewer reads the reason, not a dead control (plan 0.7.5).** The controls
 *   sit inside `RoleGate`, so a viewer is told the operator role is required
 *   instead of facing buttons that cannot work.
 * - **Every failure is visible (plan 0.14.1).** A refused or failed action
 *   raises a toast with the reason the operator can act on: the wait a `429`
 *   asked for, the host's rejection where the control plane's validation or the
 *   agent's allowlist refused, and a neutral sentence where nothing more
 *   specific was reported. No error object is rendered and nothing is logged.
 *
 * Styling obeys the design-layer contract (plan 0.6.5): every length comes from
 * `theme.ts`, `Button` is the only button in the tree and `ConfirmDialog` is
 * the only dialog, so keyboard activation, the focus ring, the dialog's focus
 * trap and its focus restore are those primitives' own and are neither
 * duplicated nor restated here.
 */
import { useState } from 'react';
import type { CSSProperties, ReactElement } from 'react';

import { ApiRequestError } from '../../api/client';
import { useContainerAction } from '../../api/queries';
import type { Container, ContainerAction, ContainerActionResponse } from '../../api/types';
import { Button } from '../../components/ui/Button';
import { ConfirmDialog } from '../../components/ui/Modal';
import { Toast } from '../../components/ui/Toast';
import { space } from '../../theme';
import { RoleGate } from '../auth/RoleGate';

/* ============================================================================
 * Constants
 * ========================================================================== */

/**
 * The two allowlisted verbs that interrupt a container's processes, and so are
 * confirmed through `ConfirmDialog` before a frame leaves the browser.
 */
type ConfirmableAction = 'stop' | 'restart';

/**
 * The success sentence's verb for each allowlisted action. The record is total
 * over `ContainerAction`, so a verb added to the union is a compile error here
 * until it is given its past tense.
 */
const PAST_TENSE: Record<ContainerAction, string> = {
  start: 'Started',
  stop: 'Stopped',
  restart: 'Restarted',
};

/** Why `start` is unavailable while the container runs. */
const ALREADY_RUNNING_REASON = 'Container is already running';

/** Why `stop` is unavailable while the container is not running. */
const NOT_RUNNING_REASON = 'Container is not running';

/**
 * The sentence for a `403`: the role check is the server's as well as
 * `RoleGate`'s, so a session whose role changed is told what is missing.
 */
const OPERATOR_ROLE_REQUIRED = 'The operator role is required to act on a container.';

/**
 * The base of the neutral sentence for a failure that reported no usable
 * reason. Like `HOST_REJECTED` it carries no closing period: `sentence` adds
 * the period alone or the `: detail.` form.
 */
const HOST_DID_NOT_ACCEPT = 'The host did not accept the action';

/**
 * The base of the sentence for a refusal: a validation failure, a container
 * that is not on the host, or the agent's allowlist turning the request down.
 */
const HOST_REJECTED = 'The host rejected the request';

/** Shown for a throttled action whose `429` carried no wait. */
const RATE_LIMITED_SHORT = 'Rate limited — try again shortly.';

/**
 * The agent's own stable refusal codes, which the control plane relays as the
 * message of an `agent_error` (agent/internal/channel/docker.go): the host's
 * image allowlist refusing a reference (`invalid_reference`), a container the
 * host has not listed (`unknown_container`), the daemon answering with an error
 * (`daemon_error`) and the two protocol refusals. Each is the host rejecting
 * the request rather than a fault on the way to it.
 */
const AGENT_REFUSAL_CODES: ReadonlySet<string> = new Set([
  'invalid_reference',
  'unknown_container',
  'daemon_error',
  'unsupported',
  'invalid_payload',
]);

/**
 * The agent's codes for a fault rather than a refusal: the daemon was
 * unreachable, the request timed out, the host was busy, the caller cancelled or
 * the agent hit an internal error. They are identifiers rather than sentences,
 * so they are not shown to the operator verbatim.
 */
const AGENT_FAULT_CODES: ReadonlySet<string> = new Set([
  'runtime_unavailable',
  'timeout',
  'busy',
  'cancelled',
  'internal',
]);

/* ============================================================================
 * Failure sentences
 * ========================================================================== */

/**
 * Joins a base sentence to the reason the server reported, or ends the base on
 * its own when there is none. The base carries no closing period, so this
 * function owns the punctuation of both shapes.
 */
function sentence(base: string, detail: string): string {
  if (detail === '') {
    return `${base}.`;
  }
  return `${base}: ${detail.replace(/\.+$/, '')}.`;
}

/** The sentence for a `429`, naming the wait the server asked for (plan 0.7.3). */
function rateLimitMessage(retryAfterSeconds: number | null): string {
  if (retryAfterSeconds !== null && retryAfterSeconds > 0) {
    return `Rate limited — retry in ${retryAfterSeconds}s.`;
  }
  return RATE_LIMITED_SHORT;
}

/**
 * The reason text worth putting in front of an operator, or `''` when the
 * message says nothing useful. Three messages explain only themselves: the
 * client's `http_<status>` fallback for an envelope the server never sent, a
 * `network_error` (nothing left the browser), and an agent's stable error code.
 */
function renderableDetail(error: ApiRequestError): string {
  const message = error.message.trim();
  if (message === '' || error.code.startsWith('http_') || error.code === 'network_error') {
    return '';
  }
  if (AGENT_REFUSAL_CODES.has(message) || AGENT_FAULT_CODES.has(message)) {
    return '';
  }
  return message;
}

/**
 * Whether the control plane or the host refused the request rather than failing
 * to carry it out: a validation failure, a container that is not on the host, or
 * the agent's allowlist turning the request down.
 */
function isRejection(error: ApiRequestError): boolean {
  if (error.code === 'validation_error' || error.status === 400 || error.status === 422) {
    return true;
  }
  if (error.code === 'not_found' || error.status === 404) {
    return true;
  }
  return error.code === 'agent_error' && AGENT_REFUSAL_CODES.has(error.message.trim());
}

/** The toast sentence for an action that failed. */
function failureMessage(error: unknown): string {
  if (!(error instanceof ApiRequestError)) {
    // Not the API client's own error, so nothing is known about the host: the
    // neutral sentence claims nothing about it (plan 0.14.1, no silent failure).
    return `${HOST_DID_NOT_ACCEPT}.`;
  }
  if (error.status === 429 || error.code === 'rate_limited') {
    return rateLimitMessage(error.retryAfterSeconds);
  }
  if (error.status === 403 || error.code === 'forbidden') {
    return OPERATOR_ROLE_REQUIRED;
  }
  if (isRejection(error)) {
    return sentence(HOST_REJECTED, renderableDetail(error));
  }
  return sentence(HOST_DID_NOT_ACCEPT, renderableDetail(error));
}

/* ============================================================================
 * Styles — theme.ts tokens only (plan 0.6.5)
 * ========================================================================== */

const styles = {
  /**
   * One inline-flex row: the controls wrap together inside a narrow table cell
   * instead of overflowing it. `gap` is a spacing token rather than a margin on
   * any button, so the wrapper `Button` renders around a disabled control keeps
   * its own layout. `flex-start` keeps every button top-aligned when a disabled
   * one carries its reason underneath.
   */
  controls: {
    display: 'inline-flex',
    flexWrap: 'wrap',
    alignItems: 'flex-start',
    gap: space[2],
  },
} as const satisfies Record<string, CSSProperties>;

/* ============================================================================
 * Component
 * ========================================================================== */

/** Props of {@link ContainerActions}. */
export interface ContainerActionsProps {
  /** The host the container runs on; the request and its audit row are scoped to it. */
  hostId: string;
  /** The container these controls act on, as the host last reported it. */
  container: Container;
  /**
   * Opens the container's log drawer in the parent (`ContainerLogDrawer`, over
   * `WS /api/v1/hosts/{id}/containers/{cid}/logs`). The Logs button renders only
   * when this is given: this file opens no socket of its own.
   */
  onOpenLogs?: (container: Container) => void;
  /**
   * Receives the full action response — the container as the daemon now
   * reports it, plus the `host_actions` row id the control plane recorded.
   */
  onResult?: (result: ContainerActionResponse) => void;
  /** Control size; `sm` by default because a list renders one group per row. */
  size?: 'sm' | 'md';
}

/** The outcome an action leaves on screen: the toast's tone and its sentence. */
export interface ContainerActionResultNote {
  tone: 'success' | 'error';
  message: string;
}

/**
 * Start, stop or restart one container, with a confirmation for the two
 * destructive verbs, and report the outcome as a toast.
 */
export function ContainerActions({
  hostId,
  container,
  onOpenLogs,
  onResult,
  size = 'sm',
}: ContainerActionsProps): ReactElement {
  const mutation = useContainerAction();
  const [note, setNote] = useState<ContainerActionResultNote | null>(null);
  const [confirming, setConfirming] = useState<ConfirmableAction | null>(null);

  // `Container.state` is the daemon's own opaque string (api/types.ts): only
  // `running` carries a meaning this file acts on, and every other value —
  // including one a later daemon introduces — is treated as not running rather
  // than switched over exhaustively.
  const running = container.state === 'running';

  const run = async (verb: ContainerAction): Promise<void> => {
    // A note left from an earlier attempt would otherwise sit under this one
    // while the request is in flight.
    setNote(null);
    let result: ContainerActionResponse | null = null;
    try {
      result = await mutation.mutateAsync({ hostId, containerId: container.id, action: verb });
      setNote({
        tone: 'success',
        message: `${PAST_TENSE[verb]} ${container.name} — action ${result.audit_id}`,
      });
    } catch (error: unknown) {
      setNote({ tone: 'error', message: failureMessage(error) });
    } finally {
      // A dialog that confirmed this action has done its part whether the
      // action worked or not.
      setConfirming(null);
    }
    if (result !== null) {
      onResult?.(result);
    }
  };

  return (
    <RoleGate required="operator">
      <span style={styles.controls}>
        <Button
          variant="primary"
          size={size}
          aria-label={`Start ${container.name}`}
          disabled={running || mutation.isPending}
          disabledReason={running ? ALREADY_RUNNING_REASON : undefined}
          onClick={() => {
            void run('start');
          }}
        >
          Start
        </Button>
        <Button
          variant="danger"
          size={size}
          disabled={!running || mutation.isPending}
          disabledReason={running ? undefined : NOT_RUNNING_REASON}
          onClick={() => setConfirming('stop')}
        >
          Stop
        </Button>
        <Button
          variant="danger"
          size={size}
          disabled={mutation.isPending}
          onClick={() => setConfirming('restart')}
        >
          Restart
        </Button>
        {onOpenLogs === undefined ? null : (
          <Button
            variant="secondary"
            size={size}
            aria-label={`View logs for ${container.name}`}
            onClick={() => onOpenLogs(container)}
          >
            Logs
          </Button>
        )}
      </span>

      <ConfirmDialog
        open={confirming === 'stop'}
        title="Stop container"
        body={`Stop ${container.name}? Its processes are sent SIGTERM, then SIGKILL if they do not exit.`}
        confirmLabel="Stop"
        variant="danger"
        pending={mutation.isPending}
        onConfirm={() => {
          void run('stop');
        }}
        onCancel={() => setConfirming(null)}
      />

      <ConfirmDialog
        open={confirming === 'restart'}
        title="Restart container"
        body={`Restart ${container.name}? Its processes are sent SIGTERM, then SIGKILL, and the container is started again.`}
        confirmLabel="Restart"
        variant="danger"
        pending={mutation.isPending}
        onConfirm={() => {
          void run('restart');
        }}
        onCancel={() => setConfirming(null)}
      />

      {note === null ? null : (
        <Toast tone={note.tone} message={note.message} onDismiss={() => setNote(null)} />
      )}
    </RoleGate>
  );
}

/**
 * Default export alongside the named one: the feature components carry both,
 * and the composing list resolves either import form.
 */
export default ContainerActions;
