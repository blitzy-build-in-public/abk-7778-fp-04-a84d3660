/**
 * ImagePullForm — pull one Docker image onto a host, with the daemon's progress
 * streamed into the panel (AAP 0.4.3, 0.7.3, 0.7.5, 0.10.2 feature 3).
 *
 * Three contracts shape this file:
 *
 * - **The reference rule, applied before the request.** Plan 0.4.3 fixes the
 *   image-reference grammar the agent's allowlist and
 *   `backend/app/security/allowlist.py` both enforce. `validateReference`
 *   applies that same grammar here, so a reference that could never be pulled
 *   is explained inline and never leaves the browser. The server stays
 *   authoritative all the same: a `422` is mapped back onto the field, because
 *   the form's rule is a fast path and not a replacement (plan 0.7.3).
 * - **Progress over a streamed HTTP body, not a socket.** The pull is
 *   `POST /api/v1/hosts/{id}/images/pull`, which answers newline-delimited JSON
 *   frames (plan 0.7.3). `usePullImage` reads that body through
 *   `api/client.ts`'s `streamNdjson`, so there is no WebSocket ticket here and
 *   no raw `fetch` either.
 * - **A verdict, never a spinner that silently ends.** Success is reported only
 *   once the stream carried the terminal `done` frame `ImagePullFrame`
 *   guarantees, and then renders the pulled reference and the digest the daemon
 *   resolved; a daemon failure renders the daemon's own message in
 *   `StateMessage`, whose `role="alert"` announces it (plan 0.7.5). A stream
 *   that ends with neither terminal frame was cut short by a proxy or a dying
 *   server, so it is reported as a failure rather than as a pull nobody
 *   confirmed (plan 0.14.1). A pull whose terminal frame carried no digest says
 *   `digest not reported` rather than inventing one.
 *
 * Registry allowlists, the host's `image_allowlist` and "the container id was
 * just listed on that host" are host-side configuration (plan 0.4.2, 0.4.3), so
 * this screen knows nothing about them and pretends to nothing: the agent is
 * the gate, and its refusal arrives as the daemon's message.
 *
 * The inert state is the parent's to explain, never this file's to invent: a
 * disconnected agent and an unreachable Docker daemon are different causes
 * (plan 0.14.1), and only the caller that read the failure knows which one it
 * was. `disabledReason` carries that cause's sentence and is what makes the
 * form inert, the same contract `Button` sets out, so the form cannot be inert
 * while stating a cause that contradicts the surface around it.
 *
 * Styling obeys the design-layer contract (plan 0.6.5): every colour, length,
 * radius and font comes from `theme.ts`, the only control elements are the
 * `Field`/`TextInput` and `Button` primitives, and the global
 * `*:focus-visible` ring in `styles/tokens.css` is left as the focus indicator.
 */
import { useEffect, useRef, useState } from 'react';
import type { CSSProperties, ChangeEvent, KeyboardEvent, ReactElement } from 'react';

import { ApiRequestError } from '../../api/client';
import { usePullImage } from '../../api/queries';
import type { ImagePullFrame } from '../../api/types';
import { Button } from '../../components/ui/Button';
import { Card } from '../../components/ui/Card';
import { Field, TextInput } from '../../components/ui/Field';
import { StateMessage } from '../../components/ui/StateMessage';
import { Toast } from '../../components/ui/Toast';
import type { ToastTone } from '../../components/ui/Toast';
import { borderWidth, colors, fonts, fontSizes, lineHeight, radii, space } from '../../theme';

/* ============================================================================
 * Module constants
 * ========================================================================== */

/**
 * The image-reference grammar fixed verbatim by plan 0.4.3. It is the same rule
 * `agent/internal/docker/allowlist.go` and
 * `backend/app/security/allowlist.py::IMAGE_REFERENCE_RE` enforce, so a value
 * this pattern rejects can never be pulled and one it admits is still judged by
 * the two host-side gates (registry allowlist, image allowlist).
 */
export const IMAGE_REFERENCE_PATTERN =
  /^[a-z0-9][a-z0-9._/-]*(:[A-Za-z0-9._-]+)?(@sha256:[a-f0-9]{64})?$/;

/**
 * The most progress lines the tail keeps. A pull of a large image emits one
 * frame per layer and per byte-count update, so an unbounded list would grow
 * the DOM for as long as the daemon is chatty; the newest lines are the ones
 * worth reading.
 */
export const MAX_PROGRESS_LINES = 200;

/** The human spelling of the rule, shown as the field's hint. */
export const REFERENCE_HINT = 'registry/repository:tag or …@sha256:<64 hex>';

/**
 * The longest reference the allowlist accepts — `MAX_IMAGE_REFERENCE_LENGTH` in
 * `backend/app/security/allowlist.py`, stated here so the client fast path
 * refuses what the server would refuse.
 */
const MAX_REFERENCE_LENGTH = 255;

/** A resolved content digest as the daemon prints it: `sha256:` and 64 hex. */
const DIGEST_PATTERN = /sha256:[a-f0-9]{64}/;

/**
 * The two rejection messages. Neither repeats the rejected value: a reference
 * can itself carry a secret-shaped string, and the rule that names the expected
 * shape is what an operator can act on (plan 0.4.3).
 */
const EMPTY_REFERENCE_ERROR = 'Enter an image reference.';
const REFERENCE_RULE_ERROR = `Use ${REFERENCE_HINT}.`;

/** The one sentence for a failure that carried no message of its own. */
const UNEXPECTED_ERROR = 'The pull failed and the server reported no reason.';

/**
 * The sentence for a stream that ended without a terminal frame.
 *
 * `ImagePullFrame` guarantees exactly one `done` or `error` per stream, so a
 * body that simply stops was cut short — by a proxy, or by a server that died
 * mid-pull — and the daemon never said what became of the image. Reporting the
 * pull as complete would be a false record of what the host holds (plan 0.14.1).
 */
const INCOMPLETE_STREAM_ERROR = 'The pull stream ended before the daemon reported a result.';

/* ============================================================================
 * Reference validation
 * ========================================================================== */

/**
 * The path portion of a reference: everything before a digest's `@` and before
 * a tag's `:`. The pattern admits `:` only as the tag separator and admits no
 * `/` after it, so the cut is positional — the same cut the agent's
 * `referencePath` and the API's `validate_image_reference` make.
 */
function referencePath(reference: string): string {
  const [beforeDigest = reference] = reference.split('@', 1);
  const tagSeparator = beforeDigest.indexOf(':');
  return tagSeparator === -1 ? beforeDigest : beforeDigest.slice(0, tagSeparator);
}

/**
 * Return the reason `value` is not a pullable image reference, or `null` when
 * it is one.
 *
 * Plan 0.4.3's pattern is the whole rule; the two checks after it are the ones
 * `backend/app/security/allowlist.py` and the agent's allowlist also make, so
 * this fast path never admits a value the host would refuse on every attempt:
 * the path may carry no `.`, `..` or empty segment, and a reference may not
 * stop at its registry host (`docker.io`, `docker.io:1.23`), because a
 * registry host with no repository names no image.
 */
export function validateReference(value: string): string | null {
  if (value === '') {
    return EMPTY_REFERENCE_ERROR;
  }
  if (value.length > MAX_REFERENCE_LENGTH || !IMAGE_REFERENCE_PATTERN.test(value)) {
    return REFERENCE_RULE_ERROR;
  }
  const path = referencePath(value);
  if (path.split('/').some((segment) => segment === '' || segment === '.' || segment === '..')) {
    return REFERENCE_RULE_ERROR;
  }
  const [head = '', ...rest] = path.split('/');
  // Docker reads a first path segment carrying a `.` or equal to `localhost` as
  // a registry host; with no `/` after it there is no repository to pull.
  if (rest.length === 0 && (head.includes('.') || head === 'localhost')) {
    return REFERENCE_RULE_ERROR;
  }
  return null;
}

/* ============================================================================
 * Frame classification
 * ========================================================================== */

/**
 * What one wire frame means to the form, independent of how the server spelled
 * it. `progress` lines feed the bounded tail, `done` is the terminal success
 * frame carrying whatever digest the daemon resolved, and `failed` carries the
 * daemon's own message.
 */
type PullEvent =
  | { readonly kind: 'progress'; readonly line: string }
  | { readonly kind: 'done'; readonly digest: string | null }
  | { readonly kind: 'failed'; readonly message: string };

/**
 * The terminal frame a pull stream has carried, `none` until one arrives.
 *
 * The verdict reads this rather than the body ending: a body ending proves only
 * that the connection closed, and only the daemon's own `done` frame says the
 * image is on the host.
 */
type TerminalFrame = 'none' | 'done' | 'error';

/** Narrow an untyped value — a parsed JSON object, or anything else — to a record. */
function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null;
}

/** The non-empty string at `key` of a record, or `null` when there is none. */
function stringField(record: Record<string, unknown>, key: string): string | null {
  const value = record[key];
  return typeof value === 'string' && value !== '' ? value : null;
}

/** One progress line from a daemon phase and its optional byte-count progress. */
function progressEvent(status: string, progress: string | null): PullEvent | null {
  const statusText = status.trim();
  const progressText = progress === null ? '' : progress.trim();
  const line = statusText === '' ? progressText : `${statusText} ${progressText}`.trim();
  return line === '' ? null : { kind: 'progress', line };
}

/**
 * The content digest a frame reports, or `null` when it reports none.
 *
 * The digest arrives either as a `digest` field on the terminal frame or inside
 * its message text (`… pulled sha256:…`), so both are read. Nothing is derived
 * from the reference the operator typed: an invented digest would be a false
 * record of what is on the host.
 */
function digestOf(value: unknown): string | null {
  if (!isRecord(value)) {
    return null;
  }
  const explicit = stringField(value, 'digest');
  if (explicit !== null) {
    return explicit;
  }
  for (const key of ['message', 'status'] as const) {
    const text = stringField(value, key);
    const [found] = text === null ? [] : (DIGEST_PATTERN.exec(text) ?? []);
    if (found !== undefined) {
      return found;
    }
  }
  return null;
}

/**
 * Classify a frame the declared union does not cover.
 *
 * `ImagePullFrame` in `api/types.ts` is the control plane's own frame model
 * (`backend/app/schemas/containers.py::ImagePullFrame`), so this branch runs
 * only for a frame whose `type` the model does not declare: the stream's JSON
 * reaches this screen through `streamNdjson`'s untyped read, and a frame is
 * read by its fields here as well as by its discriminant so a digest the daemon
 * resolved or a failure it reported is never dropped. A frame that carries
 * nothing useful is ignored rather than turned into a failure.
 */
function classifyUnlistedFrame(value: unknown): PullEvent | null {
  if (!isRecord(value)) {
    return null;
  }
  const type = stringField(value, 'type');
  if (type === 'done') {
    return { kind: 'done', digest: digestOf(value) };
  }
  const failure =
    stringField(value, 'error') ?? (type === 'error' ? stringField(value, 'message') : null);
  if (failure !== null) {
    return { kind: 'failed', message: failure };
  }
  const status = stringField(value, 'status') ?? stringField(value, 'message') ?? '';
  return progressEvent(status, stringField(value, 'progress'));
}

/**
 * Classify one frame of the pull stream, narrowing the declared frame type
 * exhaustively by its discriminant.
 *
 * `progress` frames feed the tail; the single `done` frame ends a completed
 * pull with `digest`, or `null` when the daemon reported none (plan 0.10.2
 * row 3); the single `error` frame ends a failed pull with the daemon's own
 * message, which the control plane redacts before it is sent (plan 0.3.3). A
 * failure that carries no message at all still names a reason rather than
 * reporting the pull as silently failed.
 */
function classifyFrame(frame: ImagePullFrame): PullEvent | null {
  switch (frame.type) {
    case 'progress':
      return progressEvent(frame.status ?? '', frame.progress ?? null);
    case 'done':
      return { kind: 'done', digest: frame.digest ?? null };
    case 'error': {
      const message = frame.error ?? '';
      return message.trim() === ''
        ? { kind: 'failed', message: UNEXPECTED_ERROR }
        : { kind: 'failed', message };
    }
    default:
      return classifyUnlistedFrame(frame);
  }
}

/** The newest `MAX_PROGRESS_LINES` lines of `tail` plus `line`. */
function appendLine(tail: readonly string[], line: string): string[] {
  const next = [...tail, line];
  return next.length > MAX_PROGRESS_LINES ? next.slice(next.length - MAX_PROGRESS_LINES) : next;
}

/* ============================================================================
 * Failure mapping
 * ========================================================================== */

/** What a `403` means for this action: the role gate, in the operator's words. */
const OPERATOR_ROLE_REQUIRED = 'The operator role is required to pull an image.';

/**
 * The field a `validation_error`'s `details` point at, or `null` when they name
 * none.
 *
 * The envelope's `details` are an open object (plan 0.7.3). A service that
 * knows the field names it directly; FastAPI's own validation failure carries
 * the validator's location (`{'loc': ['body', 'reference']}`) instead. Both
 * spellings are read, and the last segment that is a string is the field.
 */
function namedField(details: Record<string, unknown> | null): string | null {
  if (details === null) {
    return null;
  }
  const direct = details['field'];
  if (typeof direct === 'string' && direct !== '') {
    return direct;
  }
  const loc = details['loc'];
  if (!isUnknownArray(loc)) {
    return null;
  }
  let field: string | null = null;
  for (const part of loc) {
    if (typeof part === 'string' && part !== '') {
      field = part;
    }
  }
  return field;
}

/**
 * `Array.isArray` as a guard that yields `unknown` items rather than `any`, so
 * reading a foreign `loc` array needs no unsafe access.
 */
function isUnknownArray(value: unknown): value is readonly unknown[] {
  return Array.isArray(value);
}

/** The sentence for a throttled pull, naming the wait the server asked for. */
function rateLimitMessage(retryAfterSeconds: number | null): string {
  if (retryAfterSeconds !== null && retryAfterSeconds > 0) {
    return `Too many pulls. Try again in ${retryAfterSeconds} seconds.`;
  }
  return 'Too many pulls. Try again shortly.';
}

/**
 * The sentence shown for a pull the control plane refused or never reached.
 *
 * The codes are `backend/app/schemas/common.py::ErrorCode`. `agent_offline` (no
 * control channel to the host) and `agent_error` (the agent refused or failed
 * the call) are the two states every host surface distinguishes, and both mean
 * the host's runtime is unavailable; `runtime_unavailable` is the daemon itself
 * being unreachable. A `403` names the role that is required, a `429` carries
 * the wait the server asked for, and anything else keeps the server's own
 * message rather than rewording what the daemon said (plan 0.7.5).
 */
function pullErrorMessage(error: ApiRequestError): string {
  switch (error.code) {
    case 'agent_offline':
      return "The host's runtime is unavailable: its agent is not connected.";
    case 'agent_error':
      return "The host's runtime is unavailable: the agent could not pull the image.";
    case 'runtime_unavailable':
      return "The host's runtime is unavailable: its Docker daemon could not be reached.";
    case 'forbidden':
      return OPERATOR_ROLE_REQUIRED;
    case 'rate_limited':
      return rateLimitMessage(error.retryAfterSeconds);
    case 'network_error':
      return 'The control plane could not be reached. Check the connection and try again.';
    default:
      break;
  }
  // A response without the error envelope carries the client's `http_<status>`
  // code, so the status is read as well for the two it can explain.
  if (error.status === 403) {
    return OPERATOR_ROLE_REQUIRED;
  }
  if (error.status === 429) {
    return rateLimitMessage(error.retryAfterSeconds);
  }
  return error.message.trim() === '' ? UNEXPECTED_ERROR : error.message;
}

/* ============================================================================
 * Form state
 * ========================================================================== */

/** The terminal outcome of a pull that succeeded: what was pulled, and its digest. */
interface PullResult {
  /** The reference the operator submitted, which passed both validation gates. */
  readonly reference: string;
  /** The digest the daemon reported, or `null` when its terminal frame carried none. */
  readonly digest: string | null;
}

/** The transient note a successful pull raises. */
interface PullNote {
  readonly tone: ToastTone;
  readonly message: string;
}

/**
 * Everything the form holds, including the host it belongs to. Keeping `hostId`
 * in the state is what makes a host switch a fresh form: a state recorded for
 * another host is rendered as the initial state and is replaced by the next
 * update, so no effect has to set state when the prop changes.
 */
interface PullFormState {
  readonly hostId: string;
  readonly reference: string;
  readonly fieldError: string | null;
  readonly pullError: string | null;
  readonly progress: readonly string[];
  readonly result: PullResult | null;
  readonly note: PullNote | null;
}

/** The form before anything has been typed or pulled. */
function initialFormState(hostId: string): PullFormState {
  return {
    hostId,
    reference: '',
    fieldError: null,
    pullError: null,
    progress: [],
    result: null,
    note: null,
  };
}

/** The success line: the reference and the digest, or an honest note that none came. */
function resultLine(result: PullResult): string {
  return result.digest === null
    ? `Image pulled: ${result.reference} — digest not reported`
    : `Image pulled: ${result.reference} (${result.digest})`;
}

/** True for the rejection an aborted request raises, which is no failure to show. */
function isAbortError(error: unknown): boolean {
  return error instanceof Error && error.name === 'AbortError';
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
  controls: {
    display: 'flex',
    flexWrap: 'wrap',
    // `flex-start` so a Button's `disabledReason` stacks under the control
    // instead of stretching it to the height of the hint.
    alignItems: 'flex-start',
    gap: space[2],
  },
  progressRegion: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[1],
    // Bounded so a chatty pull scrolls inside the panel: three of the largest
    // spacing steps, which keeps the card on screen while the tail is long.
    maxBlockSize: `calc(${space[8]} * 3)`,
    overflowBlock: 'auto',
    paddingBlock: space[2],
    paddingInline: space[3],
    backgroundColor: colors.control,
    color: colors.text,
    border: `${borderWidth} solid ${colors.border}`,
    borderRadius: radii.sm,
    fontFamily: fonts.mono,
    fontSize: fontSizes.xs,
    lineHeight: lineHeight.normal,
    overflowWrap: 'break-word',
  },
  progressLine: {
    // The daemon's own spacing is part of its progress output; lines still wrap
    // rather than forcing the panel wider.
    whiteSpace: 'pre-wrap',
  },
  result: {
    margin: 0,
    color: colors.text,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
    overflowWrap: 'break-word',
  },
} satisfies Record<string, CSSProperties>;

/* ============================================================================
 * ImagePullForm
 * ========================================================================== */

/** Props of {@link ImagePullForm}. */
export interface ImagePullFormProps {
  /** Host the image is pulled on. Changing it discards the form's state. */
  hostId: string;
  /**
   * Called once a pull succeeded, with the pulled reference and the digest the
   * daemon reported (`null` when it reported none). The parent may refetch or
   * preselect what was pulled.
   */
  onPulled?: (reference: string, digest: string | null) => void;
  /**
   * Why the host cannot take a pull: the form renders inert and names that
   * cause as the control's hint and title, as `Button`'s own `disabledReason`
   * contract does. The caller supplies it because only the caller read the
   * failure — an agent with no channel and a Docker daemon that cannot be
   * reached are two different causes, and each is its own sentence (plan
   * 0.14.1). Absent (or empty) leaves the form ready.
   */
  disabledReason?: string;
}

/**
 * Pull-image form: one validated reference, the daemon's progress while it
 * pulls, and a verdict on the result.
 */
export function ImagePullForm({
  hostId,
  onPulled,
  disabledReason,
}: ImagePullFormProps): ReactElement {
  const pullImage = usePullImage();
  const [stored, setStored] = useState<PullFormState>(() => initialFormState(hostId));

  // `Button`'s rule, applied to the whole form: a non-empty reason is what makes
  // it inert. One value decides both, so the form cannot be inert with no cause
  // on screen and cannot name one while it still accepts a pull.
  const inert = disabledReason !== undefined && disabledReason !== '';

  // The pull in flight: its controller, and the host it was started for. This is
  // also the double-submit guard, because a second submit while one is running
  // would start a second pull of the same image.
  const activeRef = useRef<{ controller: AbortController; hostId: string } | null>(null);

  // `onPulled` lives in a ref so the parent's current callback is the one called
  // when the stream ends, however many times the parent re-rendered meanwhile.
  const onPulledRef = useRef(onPulled);
  useEffect(() => {
    onPulledRef.current = onPulled;
  }, [onPulled]);

  useEffect(() => {
    return () => {
      // The host changed or the screen is going away: the pull this cleanup
      // owns was started for the host that is no longer shown, so its NDJSON
      // read is aborted instead of streaming on into a screen that moved on.
      const active = activeRef.current;
      if (active !== null && active.hostId === hostId) {
        active.controller.abort();
        activeRef.current = null;
      }
    };
  }, [hostId]);

  // A state recorded for another host is not this host's form: the initial state
  // is rendered instead, and the next update writes it.
  const form = stored.hostId === hostId ? stored : initialFormState(hostId);

  /** Apply `updater` to this host's state, discarding any state left by another host. */
  const update = (updater: (current: PullFormState) => PullFormState): void => {
    setStored((previous) =>
      updater(previous.hostId === hostId ? previous : initialFormState(hostId)),
    );
  };

  const pulling = pullImage.isPending;

  const submit = (): void => {
    if (inert || activeRef.current !== null) {
      return;
    }
    const reference = form.reference;
    const invalid = validateReference(reference);
    if (invalid !== null) {
      // A reference that fails the rule never leaves the browser (plan 0.4.3).
      update((current) => ({ ...current, fieldError: invalid }));
      return;
    }

    const controller = new AbortController();
    activeRef.current = { controller, hostId };

    // One attempt's capture: `onFrame` is called by the stream reader as each
    // frame arrives and the verdict is assembled when it ends, so the two halves
    // meet in an object neither half can read out of date.
    const capture: { digest: string | null; terminal: TerminalFrame } = {
      digest: null,
      terminal: 'none',
    };

    // A new attempt starts from a clean form: a previous verdict must never sit
    // under a fresh submit (plan 0.7.5).
    update((current) => ({
      ...current,
      hostId,
      fieldError: null,
      pullError: null,
      progress: [],
      result: null,
      note: null,
    }));

    const onFrame = (frame: ImagePullFrame): void => {
      if (controller.signal.aborted) {
        return;
      }
      const event = classifyFrame(frame);
      if (event === null) {
        return;
      }
      switch (event.kind) {
        case 'progress':
          update((current) => ({ ...current, progress: appendLine(current.progress, event.line) }));
          return;
        case 'done':
          capture.terminal = 'done';
          capture.digest = event.digest;
          update((current) => ({
            ...current,
            result: { reference, digest: event.digest },
          }));
          return;
        case 'failed':
          capture.terminal = 'error';
          update((current) => ({ ...current, pullError: event.message }));
          return;
      }
    };

    void pullImage
      .mutateAsync({ hostId, reference, onFrame, signal: controller.signal })
      .then(() => {
        if (controller.signal.aborted) {
          return;
        }
        if (capture.terminal === 'error') {
          // The daemon's message is already on screen; the tail has served its
          // purpose and goes, leaving the failure as the only verdict.
          update((current) => ({ ...current, progress: [] }));
          return;
        }
        if (capture.terminal !== 'done') {
          // The stream ended without the terminal frame `ImagePullFrame`
          // guarantees, so nothing confirmed the pull: the operator is told it
          // failed rather than shown a success the host cannot back (plan
          // 0.14.1). No toast is raised and `onPulled` is not called, because
          // the parent would then refetch and preselect an image that may not
          // be there.
          update((current) => ({
            ...current,
            progress: [],
            result: null,
            pullError: INCOMPLETE_STREAM_ERROR,
          }));
          return;
        }
        const digest = capture.digest;
        update((current) => ({
          ...current,
          progress: [],
          result: { reference, digest },
          note: { tone: 'success', message: `Image pulled: ${reference}` },
        }));
        onPulledRef.current?.(reference, digest);
      })
      .catch((error: unknown) => {
        if (controller.signal.aborted || isAbortError(error)) {
          return;
        }
        if (
          error instanceof ApiRequestError &&
          (error.status === 422 || error.code === 'validation_error')
        ) {
          // The server is the authority on the rule (plan 0.7.3). Its message
          // lands on the field the details name, and on the field anyway when
          // they name none, so a refusal is never lost in a bare toast.
          const field = namedField(error.details);
          const message = error.message.trim() === '' ? UNEXPECTED_ERROR : error.message;
          const onField = field === null || field === 'reference';
          update((current) => ({
            ...current,
            progress: [],
            fieldError: onField ? message : current.fieldError,
            pullError: onField ? current.pullError : message,
          }));
          return;
        }
        const message =
          error instanceof ApiRequestError ? pullErrorMessage(error) : UNEXPECTED_ERROR;
        update((current) => ({ ...current, progress: [], pullError: message }));
      })
      .finally(() => {
        if (activeRef.current?.controller === controller) {
          activeRef.current = null;
        }
      });
  };

  const handleChange = (event: ChangeEvent<HTMLInputElement>): void => {
    const next = event.target.value;
    update((current) => ({
      ...current,
      reference: next,
      // A message that was true of the old value is stale the moment the value
      // becomes valid, so it clears as the operator fixes the field.
      fieldError:
        current.fieldError !== null && validateReference(next) === null ? null : current.fieldError,
    }));
  };

  const handleBlur = (): void => {
    if (inert) {
      return;
    }
    // An untouched empty field is not wrong yet: the empty message belongs to a
    // submit attempt, not to tabbing through the form.
    if (form.reference === '' && form.fieldError === null) {
      return;
    }
    update((current) => ({ ...current, fieldError: validateReference(current.reference) }));
  };

  const handleKeyDown = (event: KeyboardEvent<HTMLInputElement>): void => {
    if (event.key !== 'Enter') {
      return;
    }
    // Enter submits the one-field form; a submit already in flight ignores it
    // through `activeRef`, so a held key cannot start a second pull.
    event.preventDefault();
    submit();
  };

  return (
    <>
      <Card title="Pull image">
        <div style={styles.form}>
          <Field
            label="Image reference"
            hint={REFERENCE_HINT}
            error={form.fieldError ?? undefined}
            required
          >
            <TextInput
              value={form.reference}
              onChange={handleChange}
              onBlur={handleBlur}
              onKeyDown={handleKeyDown}
              disabled={inert}
              autoComplete="off"
              autoCapitalize="none"
              autoCorrect="off"
              spellCheck={false}
              placeholder="nginx:1.27"
            />
          </Field>
          <div style={styles.controls}>
            <Button
              variant="primary"
              loading={pulling}
              disabled={inert || form.reference === ''}
              disabledReason={inert ? disabledReason : undefined}
              onClick={submit}
            >
              Pull image
            </Button>
          </div>
          {form.progress.length === 0 ? null : (
            <div
              role="log"
              aria-live="polite"
              aria-label="Pull progress"
              style={styles.progressRegion}
            >
              {form.progress.map((line, index) => (
                <div key={index} style={styles.progressLine}>
                  {line}
                </div>
              ))}
            </div>
          )}
          {form.pullError === null ? null : (
            <StateMessage kind="error" message={form.pullError} />
          )}
          {form.result === null ? null : <p style={styles.result}>{resultLine(form.result)}</p>}
        </div>
      </Card>
      {form.note === null ? null : (
        <Toast
          tone={form.note.tone}
          message={form.note.message}
          onDismiss={() => {
            update((current) => ({ ...current, note: null }));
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
export default ImagePullForm;

