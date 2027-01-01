/**
 * DeployForm — start a deployment of one configured target on one host, behind a
 * confirmation step and under a mandatory idempotency key (plan 0.7.5, 0.7.3,
 * 0.4.3, 0.1.1, 0.6.2).
 *
 * Four contracts shape this file.
 *
 * *The request names a configured object and a validated revision, never a
 * command.* Plan 0.4.3 keeps the checkout path, the git remote, the branch, the
 * unit or compose service and the compose file as administrator configuration on
 * the `deployment_targets` row; a deploy request carries a target id, a validated
 * revision and nothing else. The wire body is built by `useStartDeployment`, whose
 * variables are exactly `{hostId, targetId, ref?, requestId}`, so no path, service
 * name or free text can reach a host through this form.
 *
 * *One request id per submit, reused on every retry.* A deploy restarts a service,
 * so plan 0.1.1 makes a retried request idempotent instead of a second restart:
 * the backend records `request_id` in `job_runs.run_key` and answers a repeat with
 * the deployment the first call created. The key is minted once, when a valid
 * submit opens the confirmation, held in a ref, reused by the dialog's Retry and
 * the mutation's own retries, and cleared on success, on cancel and whenever the
 * host, the target or the revision changes — a new intent always gets a new id.
 *
 * *The server stays the authority on the revision.* The client rule is the fast
 * path: a 40-hex commit sha, or a branch name in the shape `git check-ref-format`
 * admits, so a value git could never accept is explained before it is sent. A
 * refusal the server still makes arrives as `validation_error`, and its `details`
 * are mapped back onto the Revision field rather than flattened into a banner.
 *
 * *Every state is visible.* A viewer reads why the form is inert (`RoleGate`), a
 * host with no configured target says so instead of offering free text, and the
 * target query's loading, failure and empty states each render a `StateMessage`
 * (plan 0.7.5, 0.14.1).
 *
 * Styling obeys the design-layer contract (plan 0.6.5): every colour, length and
 * font comes from `theme.ts`, the only form controls are the `Field`/`Select`/
 * `TextInput`, `Button` and `ConfirmDialog` primitives, and the global
 * `*:focus-visible` ring in `styles/tokens.css` is left as the focus indicator.
 */
import { useEffect, useRef, useState } from 'react';
import type { ChangeEvent, CSSProperties, FormEvent, ReactElement } from 'react';

import { ApiRequestError } from '../../api/client';
import { useDeploymentTargets, useHosts, useStartDeployment } from '../../api/queries';
import type { DeploymentAccepted, DeploymentTarget, HostSummary } from '../../api/types';
import { Button } from '../../components/ui/Button';
import { Field, Select, TextInput } from '../../components/ui/Field';
import { ConfirmDialog } from '../../components/ui/Modal';
import { StateMessage } from '../../components/ui/StateMessage';
import { Toast } from '../../components/ui/Toast';
import type { ToastTone } from '../../components/ui/Toast';
import { colors, fonts, fontSizes, lineHeight, space } from '../../theme';
import { RoleGate } from '../auth/RoleGate';
import { EMPTY_FLEET_HOST_SCOPE, HostScopeSelector } from '../fleet/HostScopeSelector';
import type { FleetHostScope } from '../fleet/HostScopeSelector';

/* ============================================================================
 * Module constants
 * ========================================================================== */

/**
 * A resolved git object id: 40 lower-case hex characters and nothing else — the
 * spelling the backend's `deployments.from_sha`/`to_sha` checks require (plan 0.7.2).
 */
const SHA_PATTERN = /^[0-9a-f]{40}$/;

/**
 * A branch name in the shape the plan's revision rule admits: letters, digits and
 * `.`, `_`, `/`, `-`, at most 200 characters, and never starting with a character
 * that git would read as an option or a path root (plan 0.4.3).
 */
const BRANCH_PATTERN = /^[A-Za-z0-9][A-Za-z0-9._/-]{0,199}$/;

/** How much of a commit sha the confirmation and the log show; the full value rides in `title`. */
const SHORT_SHA_LENGTH = 7;

/** The sentence for a revision that is neither a commit sha nor a branch name. */
const REF_RULE_ERROR =
  'Use a 40-character commit SHA or a branch name (letters, digits, and `.`, `_`, `/`, `-`).';

/** The hint under the Revision field. */
const REF_HINT = 'Branch name or 40-character commit SHA. Leave empty to deploy the branch head.';

const HOST_REQUIRED_ERROR = 'Choose a host.';
const TARGET_REQUIRED_ERROR = 'Choose a deployment target.';

/** Why the target field is inert until a host is picked. */
const HOST_FIRST_HINT = 'Choose a host to list its deployment targets.';

/**
 * The empty state of a host that has no configured target. A deployment target is
 * host configuration an administrator creates (plan 0.4.2, 0.4.3), so the form
 * says where one comes from rather than inviting a path to be typed here.
 */
const NO_TARGETS_MESSAGE =
  "No deployment target is configured for this host. An administrator adds one in the host's configuration.";

const TARGETS_ERROR_MESSAGE = 'Deployment targets could not be loaded.';

const AGENT_OFFLINE_MESSAGE =
  "The host's agent channel is not connected, so the deploy was not started.";

const NOT_FOUND_MESSAGE = 'This host or target no longer exists.';

/** The fallback for a failure that carried no sentence of its own. */
const UNEXPECTED_START_ERROR = 'The deploy could not be started. The server reported no reason.';

/** One stable empty list while the target query holds no data. */
const NO_TARGETS: readonly DeploymentTarget[] = [];

/**
 * One stable empty fleet while the host list holds no data, so the label lookup
 * below never iterates a fresh array each render.
 */
const NO_HOSTS: readonly HostSummary[] = [];

/* ============================================================================
 * Revision validation
 * ========================================================================== */

/**
 * The verdict on a revision input: the trimmed value to send (`null` for the
 * branch head) or the sentence explaining why it was refused. A discriminated
 * union so a caller that has checked `error` also knows `ref` is usable.
 */
type RefValidation =
  | { readonly ref: string | null; readonly error: null }
  | { readonly ref: null; readonly error: string };

/**
 * Return the revision to send and the reason `raw` is not one, or `null` for a
 * refusal.
 *
 * Two shapes are accepted: exactly 40 lower-case hex characters, which are a
 * commit sha; or a branch name matching the plan's branch rule that git would
 * also accept as a ref — `git check-ref-format` forbids `..` anywhere, a trailing
 * `/`, a trailing `.lock` and the bare `.`, so those are refused here and the
 * operator learns now instead of from a failed deploy (plan 0.4.3). An empty or
 * blank input means the target's branch head.
 */
function validateRef(raw: string): RefValidation {
  const trimmed = raw.trim();
  if (trimmed === '') {
    return { ref: null, error: null };
  }
  if (SHA_PATTERN.test(trimmed)) {
    return { ref: trimmed, error: null };
  }
  if (
    !BRANCH_PATTERN.test(trimmed) ||
    trimmed === '.' ||
    trimmed.includes('..') ||
    trimmed.endsWith('/') ||
    trimmed.endsWith('.lock')
  ) {
    return { ref: null, error: REF_RULE_ERROR };
  }
  return { ref: trimmed, error: null };
}

/** How a validated revision reads in the confirmation: `branch head`, a short sha, or the branch. */
interface RevisionView {
  readonly label: string;
  /** The full revision when `label` abbreviates it, for the `title` attribute. */
  readonly full: string | null;
}

function revisionView(ref: string | null): RevisionView {
  if (ref === null) {
    return { label: 'branch head', full: null };
  }
  if (SHA_PATTERN.test(ref)) {
    return { label: ref.slice(0, SHORT_SHA_LENGTH), full: ref };
  }
  return { label: ref, full: null };
}

/** How one configured target reads in the select and the confirmation: `web (compose) · origin/main`. */
function targetOptionLabel(target: DeploymentTarget): string {
  return `${target.service_name} (${target.service_kind}) · ${target.remote}/${target.branch}`;
}

/* ============================================================================
 * Idempotency key
 * ========================================================================== */

/**
 * A fresh v4 UUID for the `request_id` idempotency key.
 *
 * `crypto.randomUUID()` where the runtime provides it; otherwise 16 random bytes
 * from `crypto.getRandomValues()` with the version and variant nibbles set by
 * hand, which yields the same shape. A runtime without `crypto` at all still gets
 * a v4-shaped id rather than an exception: the key names one submit so a retry
 * collapses onto it, it is not a secret, and a form that threw here could never be
 * operated. The backend accepts a UUID v4 or a 26-character ULID and nothing else.
 */
function newRequestId(): string {
  const cryptoApi: Crypto | undefined = globalThis.crypto;
  if (cryptoApi !== undefined) {
    if (typeof cryptoApi.randomUUID === 'function') {
      return cryptoApi.randomUUID();
    }
    if (typeof cryptoApi.getRandomValues === 'function') {
      const bytes = new Uint8Array(16);
      cryptoApi.getRandomValues(bytes);
      return uuidFromBytes(bytes);
    }
  }
  const fallback = new Uint8Array(16);
  for (let index = 0; index < fallback.length; index += 1) {
    fallback[index] = Math.floor(Math.random() * 256);
  }
  return uuidFromBytes(fallback);
}

/** The canonical 8-4-4-4-12 spelling of 16 bytes, with the v4 version and RFC 4122 variant set. */
function uuidFromBytes(bytes: Uint8Array): string {
  const hex: string[] = [];
  bytes.forEach((byte, index) => {
    let value = byte;
    if (index === 6) {
      // Version 4.
      value = (byte & 0x0f) | 0x40;
    } else if (index === 8) {
      // RFC 4122 variant.
      value = (byte & 0x3f) | 0x80;
    }
    hex.push(value.toString(16).padStart(2, '0'));
  });
  const joined = hex.join('');
  return [
    joined.slice(0, 8),
    joined.slice(8, 12),
    joined.slice(12, 16),
    joined.slice(16, 20),
    joined.slice(20),
  ].join('-');
}

/* ============================================================================
 * Failure mapping
 * ========================================================================== */

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/**
 * `Array.isArray` as a guard that yields `readonly unknown[]` rather than `any`,
 * so reading a foreign `loc` array needs no unsafe access.
 */
function isUnknownArray(value: unknown): value is readonly unknown[] {
  return Array.isArray(value);
}

/**
 * The first readable message inside a field's detail value. The backend may send
 * a bare string, a list of strings, or an object carrying the text under
 * `message`, `msg`, `error` or `detail`. The server's wording is returned
 * untouched — never rewritten, never replaced.
 */
function detailMessage(value: unknown): string | null {
  if (typeof value === 'string') {
    return value.trim() === '' ? null : value;
  }
  if (isUnknownArray(value)) {
    for (const entry of value) {
      const message = detailMessage(entry);
      if (message !== null) {
        return message;
      }
    }
    return null;
  }
  if (isRecord(value)) {
    for (const key of ['message', 'msg', 'error', 'detail'] as const) {
      const message = detailMessage(value[key]);
      if (message !== null) {
        return message;
      }
    }
  }
  return null;
}

/**
 * The server's own sentence about the `ref` field, read out of a rejected
 * submit's `details`, or `null` when they name no field of this form.
 *
 * The envelope types `details` as an open object (plan 0.7.3), so the three
 * shapes it can take are read without guessing: a field-to-message map
 * (`{ref: "…"}`), that map under `fields` (`{fields: {ref: "…"}}`), and a
 * `field`/`loc` spelling naming `ref` beside the message.
 */
function refDetailMessage(details: Record<string, unknown> | null): string | null {
  if (details === null) {
    return null;
  }
  const nested = details['fields'];
  const maps: readonly Record<string, unknown>[] = isRecord(nested) ? [details, nested] : [details];
  for (const map of maps) {
    const message = detailMessage(map['ref']);
    if (message !== null) {
      return message;
    }
  }
  if (details['field'] === 'ref') {
    return detailMessage(details['message']);
  }
  const loc = details['loc'];
  if (isUnknownArray(loc)) {
    for (const part of loc) {
      if (part === 'ref') {
        return detailMessage(details['message']);
      }
    }
  }
  return null;
}

/**
 * The first field-scoped message in `details.fields`, used when the envelope's
 * own sentence is blank or is the generic `the request failed validation` that a
 * body rejection carries beside its per-field detail.
 */
function anyFieldDetail(details: Record<string, unknown> | null): string | null {
  if (details === null) {
    return null;
  }
  const fields = details['fields'];
  if (!isRecord(fields)) {
    return null;
  }
  for (const value of Object.values(fields)) {
    const message = detailMessage(value);
    if (message !== null) {
      return message;
    }
  }
  return null;
}

/** The sentence for a throttled deploy, naming the wait the server asked for. */
function rateLimitMessage(retryAfterSeconds: number | null): string {
  if (retryAfterSeconds !== null && retryAfterSeconds > 0) {
    return `Too many host actions — try again in ${String(retryAfterSeconds)} s`;
  }
  return 'Too many host actions — try again shortly.';
}

/** The envelope's message, or the plain fallback when it carried none. */
function serverMessageOf(error: ApiRequestError): string {
  const message = error.message.trim();
  return message === '' ? UNEXPECTED_START_ERROR : message;
}

/**
 * The sentence the dialog shows for a failed start, mapped by
 * `ApiRequestError.code` and never by prose (plan 0.7.3, 0.7.5).
 *
 * `agent_offline` is the one state every host surface distinguishes: the host's
 * agent holds no control channel, so nothing ran. `rate_limited` names the wait
 * the server asked for. `not_found` means the host or the target is gone.
 * `validation_error` keeps the server's wording — preferring the field-scoped
 * detail when the envelope only says the request failed validation — and anything
 * else keeps the envelope's message rather than rewording what the server said.
 */
function startErrorMessage(error: ApiRequestError, refDetail: string | null): string {
  switch (error.code) {
    case 'agent_offline':
      return AGENT_OFFLINE_MESSAGE;
    case 'rate_limited':
      return rateLimitMessage(error.retryAfterSeconds);
    case 'not_found':
      return NOT_FOUND_MESSAGE;
    case 'validation_error':
      return refDetail ?? anyFieldDetail(error.details) ?? serverMessageOf(error);
    default:
      return serverMessageOf(error);
  }
}

/* ============================================================================
 * Target query states
 * ========================================================================== */

/**
 * What the deployment-target field can be showing. `idle` is the state before a
 * host is chosen: the query is not run at all rather than run with an empty id.
 */
type TargetsStatus = 'idle' | 'loading' | 'error' | 'empty' | 'ready';

function targetsStatusOf(
  hostSelected: boolean,
  loading: boolean,
  failed: boolean,
  count: number,
): TargetsStatus {
  if (!hostSelected) {
    return 'idle';
  }
  if (loading) {
    return 'loading';
  }
  if (failed) {
    return 'error';
  }
  if (count === 0) {
    return 'empty';
  }
  return 'ready';
}

/** The placeholder option of the target select, worded for the state it stands in for. */
function targetPlaceholder(status: TargetsStatus): string {
  switch (status) {
    case 'idle':
      return 'Select a host first';
    case 'loading':
      return 'Loading…';
    case 'error':
      return 'Deployment targets unavailable';
    case 'empty':
      return 'No deployment targets';
    case 'ready':
      return 'Select a deployment target';
  }
}

interface TargetsNoticeProps {
  /** Which state the target query is in. */
  readonly status: TargetsStatus;
  /** The failure sentence, complete, for the error state. */
  readonly errorMessage: string;
  /** Re-runs the target query. */
  readonly onRetry: () => void;
}

/**
 * The state of the target query, rendered beneath its field: a loading marker, a
 * failure with a retry, or the explanation that the host has no configured target.
 * A ready field, and the idle one whose hint is already under the select, render
 * nothing (plan 0.7.5, 0.14.1).
 */
function TargetsNotice({ status, errorMessage, onRetry }: TargetsNoticeProps): ReactElement | null {
  switch (status) {
    case 'loading':
      return <StateMessage kind="loading" message="Loading deployment targets…" />;
    case 'error':
      return <StateMessage kind="error" message={errorMessage} onRetry={onRetry} />;
    case 'empty':
      return <StateMessage kind="empty" message={NO_TARGETS_MESSAGE} />;
    default:
      return null;
  }
}

/* ============================================================================
 * Styles — token references only (plan 0.6.5)
 * ========================================================================== */

const styles = {
  form: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[4],
    minWidth: 0,
  },
  /**
   * The fixed-host slot: a label over a value, laid out like `Field` so the
   * read-only host and the two editable fields share one rhythm. It is text, not
   * a control, because a fixed host is not something the operator can change.
   */
  fixedHost: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[1],
    minWidth: 0,
  },
  /** Mirrors `Field`'s label typography, which is not exported. */
  fieldLabel: {
    color: colors.text,
    fontFamily: fonts.body,
    fontSize: fontSizes.xs,
    lineHeight: lineHeight.tight,
  },
  hostValue: {
    color: colors.text,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
    overflowWrap: 'break-word',
  },
  actions: {
    display: 'flex',
    flexWrap: 'wrap',
    // `flex-start` so a RoleGate reason or a Button's `disabledReason` stacks
    // beneath the control instead of stretching it to the hint's height.
    alignItems: 'flex-start',
    gap: space[2],
  },
  /**
   * `criticalText` is the critical tone for text on the dark surfaces: the status
   * `critical` fill measures 2.76:1 on `bg`, below the 4.5:1 AA minimum for text
   * this size, while this tone measures 6.45:1 on `bg` and 5.29:1 on `surface` —
   * the same pairing `Field`'s validation message uses.
   */
  dialogError: {
    color: colors.criticalText,
  },
} as const satisfies Record<string, CSSProperties>;

/* ============================================================================
 * DeployForm
 * ========================================================================== */

/**
 * What the parent needs to follow the deployment it just started: `DeploymentProgress`
 * is mounted with the accepted id, and these are the inputs the operator confirmed.
 */
export interface DeployStartContext {
  hostId: string;
  targetId: string;
  /** The validated revision sent to the server, or null for "branch head". */
  ref: string | null;
}

/** Props of {@link DeployForm}. */
export interface DeployFormProps {
  /** When supplied the host is fixed (host detail tab) and no host selector is rendered. */
  hostId?: string;
  /**
   * Display name for a fixed host, used in the confirmation copy. A host chosen
   * through the selector has no such prop: its name is read from the fleet list
   * the selector offers, so the confirmation never names a host by its id.
   */
  hostName?: string;
  /** Preselect a target (host detail tab). Must still be one of the host's targets. */
  targetId?: string;
  /** Called with the accepted deployment so the parent can mount `DeploymentProgress`. */
  onStarted?: (accepted: DeploymentAccepted, context: DeployStartContext) => void;
}

/** Per-field validation messages, from a submit or from a `422`'s `details`. */
interface DeployFormErrors {
  readonly host?: string;
  readonly target?: string;
  readonly ref?: string;
}

/** The transient note a successful start raises. */
interface DeployToast {
  readonly tone: ToastTone;
  readonly message: string;
}

/**
 * The deploy form: host, configured target and an optional revision, everything
 * sent behind the confirmation dialog under one idempotency key.
 */
export function DeployForm({
  hostId,
  hostName,
  targetId,
  onStarted,
}: DeployFormProps): ReactElement {
  const startDeployment = useStartDeployment();

  // The shared scope selector's state, used only when no host is fixed. It is
  // held here because the selector is controlled when given `value`, and this form
  // is the single source of the host it deploys to (plan 0.7.1, 0.14.1).
  const [scope, setScope] = useState<FleetHostScope>(EMPTY_FLEET_HOST_SCOPE);
  // `null` means the operator has not chosen a target yet, so a `targetId` prop
  // may still preselect one; `''` is a deliberate return to the placeholder.
  const [selectedTargetId, setSelectedTargetId] = useState<string | null>(null);
  const [refInput, setRefInput] = useState('');
  const [errors, setErrors] = useState<DeployFormErrors>({});
  const [dialogOpen, setDialogOpen] = useState(false);
  const [dialogError, setDialogError] = useState<string | null>(null);
  const [note, setNote] = useState<DeployToast | null>(null);

  // The pending idempotency key: one per submit, reused by every retry of it, so
  // a retried deploy can never restart the service twice (plan 0.1.1). Read and
  // written from event handlers only — never during render.
  const idempotencyRef = useRef<string | null>(null);

  // The parent's current callback, so a deploy that resolves after a re-render
  // still reports to the callback in force. Held in a ref rather than a
  // dependency of any handler, which would be recreated on every parent render.
  const onStartedRef = useRef(onStarted);
  useEffect(() => {
    onStartedRef.current = onStarted;
  }, [onStarted]);

  const fixedHostId = hostId !== undefined && hostId !== '' ? hostId : null;
  const activeHostId = fixedHostId ?? scope.hostId;

  // The name the confirmation calls the host by. A fixed host is named by the
  // caller, whose host record is already loaded; a host picked through the
  // shared scope selector is named from the same fleet list the selector draws
  // its options from, so the dialog reads the operator's choice rather than its
  // ULID (plan 0.4.2, 0.6.2). That read is enabled in the selector mode only:
  // there the selector already subscribes to this exact key, and the fixed-host
  // mode carries its name in `hostName`.
  const fleetQuery = useHosts(undefined, { enabled: fixedHostId === null });
  const fleetHosts: readonly HostSummary[] = fleetQuery.data ?? NO_HOSTS;
  const selectedHostName =
    activeHostId === null
      ? undefined
      : fleetHosts.find((host) => host.id === activeHostId)?.name;
  const hostLabel = hostName ?? selectedHostName ?? activeHostId ?? '';

  // Passing the empty id is what keeps the query from firing before a host is
  // chosen: `useDeploymentTargets` disables itself on an empty id, and its key is
  // the host id, so changing the host resets the query.
  const targetsQuery = useDeploymentTargets(activeHostId ?? '');
  const targets: readonly DeploymentTarget[] = targetsQuery.data ?? NO_TARGETS;

  const hostSelected = activeHostId !== null;
  const status = targetsStatusOf(
    hostSelected,
    targetsQuery.isLoading,
    targetsQuery.isError,
    targets.length,
  );

  // A `targetId` prop preselects only while it names one of the host's returned
  // targets, and only until the operator picks something: the selection is derived
  // during render, so no effect has to set state when the targets arrive.
  const presetTarget =
    targetId === undefined || targetId === ''
      ? undefined
      : targets.find((target) => String(target.id) === targetId);
  const candidateTargetId =
    selectedTargetId ?? (presetTarget === undefined ? '' : String(presetTarget.id));
  const activeTarget = targets.find((target) => String(target.id) === candidateTargetId);
  const activeTargetId = activeTarget === undefined ? '' : String(activeTarget.id);

  const pendingValidation = validateRef(refInput);
  const pendingRevision = revisionView(
    pendingValidation.error === null ? pendingValidation.ref : null,
  );

  const targetsFailure = targetsQuery.error;
  const targetsErrorMessage =
    targetsFailure === null || targetsFailure.message.trim() === ''
      ? TARGETS_ERROR_MESSAGE
      : `${TARGETS_ERROR_MESSAGE} ${targetsFailure.message.trim()}`;

  const retryTargets = (): void => {
    void targetsQuery.refetch();
  };

  /** A host change clears the target, the messages and the pending key (plan 0.1.1). */
  const handleScopeChange = (next: FleetHostScope): void => {
    if (next.hostId !== scope.hostId) {
      setSelectedTargetId(null);
      setErrors({});
      idempotencyRef.current = null;
    }
    setScope(next);
  };

  const handleTargetChange = (event: ChangeEvent<HTMLSelectElement>): void => {
    setSelectedTargetId(event.target.value);
    setErrors({});
    idempotencyRef.current = null;
  };

  const handleRefChange = (event: ChangeEvent<HTMLInputElement>): void => {
    setRefInput(event.target.value);
    // A message that described the previous value is stale the moment it changes.
    setErrors((current) => (current.ref === undefined ? current : { ...current, ref: undefined }));
    idempotencyRef.current = null;
  };

  /**
   * Validate before anything is sent: a failed validation opens no dialog and
   * sends no request. A valid submit mints the one idempotency key this intent
   * carries and opens the confirmation.
   */
  const handleSubmit = (event: FormEvent<HTMLFormElement>): void => {
    event.preventDefault();
    const validation = validateRef(refInput);
    const nextErrors: { host?: string; target?: string; ref?: string } = {};
    if (activeHostId === null) {
      nextErrors.host = HOST_REQUIRED_ERROR;
    }
    if (activeTarget === undefined) {
      nextErrors.target = TARGET_REQUIRED_ERROR;
    }
    if (validation.error !== null) {
      nextErrors.ref = validation.error;
    }
    if (
      nextErrors.host !== undefined ||
      nextErrors.target !== undefined ||
      nextErrors.ref !== undefined
    ) {
      setErrors(nextErrors);
      return;
    }
    idempotencyRef.current = newRequestId();
    setErrors({});
    setDialogError(null);
    setDialogOpen(true);
  };

  /**
   * Send the confirmed deploy. The confirmation's first press and its Retry run
   * this same path with the same key in `idempotencyRef`, so a retried request
   * resolves to the deployment the first call created instead of restarting the
   * service again (plan 0.1.1).
   */
  const deploy = async (): Promise<void> => {
    const requestId = idempotencyRef.current;
    if (requestId === null || activeHostId === null || activeTarget === undefined) {
      return;
    }
    const validation = validateRef(refInput);
    if (validation.error !== null) {
      // Unreachable through the dialog — the inputs sit behind it — but a value
      // that is no longer acceptable must not be sent, so the dialog closes and
      // the field explains itself.
      setErrors((current) => ({ ...current, ref: validation.error }));
      setDialogError(null);
      setDialogOpen(false);
      return;
    }
    try {
      const accepted = await startDeployment.mutateAsync({
        hostId: activeHostId,
        targetId: activeTarget.id,
        ref: validation.ref ?? undefined,
        requestId,
      });
      idempotencyRef.current = null;
      setDialogOpen(false);
      setDialogError(null);
      setErrors({});
      setNote({
        tone: 'success',
        message: `Deploy started — deployment ${String(accepted.deployment_id)}`,
      });
      onStartedRef.current?.(accepted, {
        hostId: activeHostId,
        targetId: String(activeTarget.id),
        ref: validation.ref,
      });
    } catch (error: unknown) {
      if (!(error instanceof ApiRequestError)) {
        setDialogError(UNEXPECTED_START_ERROR);
        return;
      }
      const refDetail = refDetailMessage(error.details);
      if (refDetail !== null) {
        // The server's own words for the Revision field, so the message lands on
        // the field rather than in a banner (plan 0.7.3).
        setErrors((current) => ({ ...current, ref: refDetail }));
      }
      // The dialog stays open with the reason and a Retry that reuses the key.
      setDialogError(startErrorMessage(error, refDetail));
    }
  };

  const cancelConfirmation = (): void => {
    idempotencyRef.current = null;
    setDialogError(null);
    setDialogOpen(false);
  };

  // Phrasing content only: `ConfirmDialog` renders its body inside a `<p>`.
  const confirmBody =
    activeTarget === undefined ? null : (
      <>
        <span>{`Deploy ${targetOptionLabel(activeTarget)} on ${hostLabel}. `}</span>
        <span>The checkout on the host is reset to </span>
        <span title={pendingRevision.full ?? undefined}>{pendingRevision.label}</span>
        <span>, then the configured service is restarted.</span>
        {dialogError === null ? null : (
          <>
            <br />
            <span role="alert" style={styles.dialogError}>
              {dialogError}
            </span>
          </>
        )}
      </>
    );

  return (
    <>
      <form style={styles.form} noValidate onSubmit={handleSubmit}>
        {fixedHostId === null ? (
          // The shared selector renders the host picker. It is wrapped in this
          // form's own `Field` so a failed submit marks the control
          // `aria-invalid` and points it at the message, which the selector's
          // own furniture has no seam for; `compact` keeps the selector from
          // rendering a second, competing label for the same control.
          <Field label="Deploy host" error={errors.host} required>
            <HostScopeSelector
              value={scope}
              onChange={handleScopeChange}
              showLabel={false}
              showSearch={false}
              compact
              hostLabel="Deploy host"
              ariaLabel="Deploy host"
            />
          </Field>
        ) : (
          <div style={styles.fixedHost}>
            <span style={styles.fieldLabel}>Host</span>
            <span style={styles.hostValue}>{hostLabel}</span>
          </div>
        )}

        <Field
          label="Deployment target"
          hint={hostSelected ? undefined : HOST_FIRST_HINT}
          error={errors.target}
          required
        >
          <Select value={activeTargetId} onChange={handleTargetChange} disabled={status !== 'ready'}>
            <option value="">{targetPlaceholder(status)}</option>
            {targets.map((target) => (
              <option key={target.id} value={String(target.id)}>
                {targetOptionLabel(target)}
              </option>
            ))}
          </Select>
        </Field>

        <TargetsNotice status={status} errorMessage={targetsErrorMessage} onRetry={retryTargets} />

        <Field label="Revision" hint={REF_HINT} error={errors.ref}>
          <TextInput
            value={refInput}
            onChange={handleRefChange}
            autoComplete="off"
            autoCapitalize="none"
            autoCorrect="off"
            spellCheck={false}
            placeholder="main"
          />
        </Field>

        <div style={styles.actions}>
          <RoleGate required="operator">
            <Button type="submit" variant="primary" loading={startDeployment.isPending}>
              Deploy
            </Button>
          </RoleGate>
        </div>
      </form>

      <ConfirmDialog
        open={dialogOpen && activeTarget !== undefined}
        title={`Deploy to ${hostLabel}?`}
        body={confirmBody}
        confirmLabel={dialogError === null ? 'Deploy' : 'Retry'}
        cancelLabel="Cancel"
        variant="danger"
        pending={startDeployment.isPending}
        onConfirm={() => {
          void deploy();
        }}
        onCancel={cancelConfirmation}
      />

      {note === null ? null : (
        <Toast
          tone={note.tone}
          message={note.message}
          onDismiss={() => {
            setNote(null);
          }}
        />
      )}
    </>
  );
}

/**
 * Default export alongside the named one, as the folder's primitives carry: an
 * import of either form resolves to the same component.
 */
export default DeployForm;

