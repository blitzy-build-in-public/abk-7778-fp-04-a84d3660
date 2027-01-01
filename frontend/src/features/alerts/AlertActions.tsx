/**
 * AlertActions — acknowledge, resolve and silence controls for one alert
 * instance (plan 0.7.1, 0.7.5, 0.4.6, 0.9.2).
 *
 * `AlertsPage` renders this into `AlertTable`'s action column, and any screen
 * that shows an instance may mount it: it owns no server state and reads
 * everything it needs from the `alert` prop. Each action is a TanStack Query
 * mutation from `api/queries.ts` — the hook invalidates the `['alerts']` root
 * itself, so nothing here writes to the cache (plan 0.14.1).
 *
 * Four decisions this file makes, each the plan's:
 *
 * - **Role gate first.** The control group sits inside
 *   `<RoleGate required="operator">`, so a viewer reads why the actions are
 *   unavailable instead of facing dead buttons (plan 0.7.3, 0.7.5). No role is
 *   read from a prop or a token here.
 * - **Silence is an overlay, not a state** (plan 0.4.6). It suppresses
 *   notification delivery until a timestamp; the instance stays visible, keeps
 *   its state and still counts in SLA arithmetic. The dialog states that in
 *   words, because plan 0.9.2 offers no maintenance windows an operator could
 *   mistake it for.
 * - **The client validates for feedback; the server decides.** A reason is
 *   required and the chosen instant must be in the future. A refused value
 *   sends no request at all and shows its field error; the API repeats the
 *   check at write time and its refusal lands on the dialog's error line
 *   (plan 0.7.2).
 * - **A failure is never swallowed.** Every failure reaches the operator twice
 *   when a dialog is open: the toast (or the parent's `onResult`) and an inline
 *   `role="alert"` message in the dialog, which stays open on failure and
 *   closes only after a successful save.
 *
 * The action messages name the host and the rule (`web-1 CPU above 90%
 * acknowledged`) from `AlertWithContext.host` and `.rule`; no extra query is
 * made. Styling obeys the design-layer contract (plan 0.6.5): every value
 * comes from `theme.ts`, and the only controls are the `Button`,
 * `Field`/`TextInput`, `Modal` and `Toast` primitives.
 */
import { useId, useState } from 'react';
import type { ChangeEvent, CSSProperties, ReactElement } from 'react';

import { ApiRequestError } from '../../api/client';
import { useAckAlert, useResolveAlert, useSilenceAlert } from '../../api/queries';
import type { AlertSilenceRequest, AlertWithContext } from '../../api/types';
import { Button } from '../../components/ui/Button';
import { Field, TextInput } from '../../components/ui/Field';
import { Modal } from '../../components/ui/Modal';
import { Toast } from '../../components/ui/Toast';
import { RoleGate } from '../auth/RoleGate';
import { colors, fonts, fontSizes, lineHeight, space } from '../../theme';

/* ============================================================================
 * Messages — every operator-facing sentence in one place
 * ========================================================================== */

/** A blank or whitespace-only reason is refused with this field error (plan 0.7.2). */
const REASON_REQUIRED = 'A reason is required';

/** An empty, unparsable or non-future instant is refused with this field error (plan 0.7.2). */
const UNTIL_MUST_BE_FUTURE = 'Choose a time in the future';

/**
 * The consequence statement the dialog must carry, verbatim (plan 0.4.6,
 * 0.9.2): silencing suppresses delivery only — the instance stays visible and
 * the host still counts as down in SLA reports.
 */
const SILENCE_NOTICE =
  'Silencing suppresses email and Slack delivery until the chosen time. The alert stays visible here, and the host still counts as down in SLA reports.';

/** A `403` is the role, not a transient fault; say so (plan 0.7.3). */
const FORBIDDEN_MESSAGE = 'Your role is not allowed to perform this action.';

/** The one sentence for a failure that carried no readable message. */
const UNKNOWN_FAILURE = 'The action failed and the server reported no reason.';

/** Bound on the reason, matching `AlertSilenceRequest.reason` (plan 0.7.2). */
const REASON_MAX_LENGTH = 500;

/**
 * The shape the silence toast prints its instant in: the same module-level
 * formatter the alert row's "silenced until" column uses (`AlertTable.tsx`),
 * declared here because each feature file owns its own `Intl.DateTimeFormat`.
 * It reads the browser's own locale and zone, so the toast names the operator's
 * wall clock — the row's own wording — instead of the raw UTC instant the
 * request body carries.
 */
const SILENCED_UNTIL_FORMATTER = new Intl.DateTimeFormat(undefined, {
  year: 'numeric',
  month: 'short',
  day: '2-digit',
  hour: '2-digit',
  minute: '2-digit',
  hourCycle: 'h23',
});

/* ============================================================================
 * Types
 * ========================================================================== */

/** Props of {@link AlertActions}. */
export interface AlertActionsProps {
  /** The alert instance with its rule and host, as `GET /api/v1/alerts` returns it. */
  alert: AlertWithContext;
  /**
   * Receives the outcome sentence and its tone when the parent renders its own
   * feedback. When absent this component renders a local `Toast` instead
   * (plan 0.6.2: `Toast` has no provider).
   */
  onResult?: (message: string, tone: 'success' | 'error') => void;
}

/** The outcome of validating the silence form, ready to render and send. */
export interface SilenceValidation {
  /** Message for the reason field, or `null` when it is acceptable. */
  readonly reasonError: string | null;
  /** Message for the silence-until field, or `null` when it is acceptable. */
  readonly untilError: string | null;
  /** The parsed instant when both fields are acceptable, else `null`. */
  readonly until: Date | null;
}

/** Local feedback used only when no `onResult` prop is supplied. */
interface ToastState {
  readonly message: string;
  readonly tone: 'success' | 'error';
}

/* ============================================================================
 * Pure helpers
 * ========================================================================== */

/**
 * Validate the silence form against the API's own rule (plan 0.7.2): a
 * non-blank reason and a valid instant in the future. `now` is injectable so a
 * test can pin the clock. The server re-checks both at write time and remains
 * authoritative.
 */
export function validateSilence(
  reason: string,
  untilValue: string,
  now: number = Date.now(),
): SilenceValidation {
  const reasonError = reason.trim() === '' ? REASON_REQUIRED : null;
  const parsed = new Date(untilValue);
  const untilError =
    untilValue.trim() === '' || Number.isNaN(parsed.getTime()) || parsed.getTime() <= now
      ? UNTIL_MUST_BE_FUTURE
      : null;
  return { reasonError, untilError, until: untilError === null ? parsed : null };
}

/**
 * The sentence an operator reads for a failed action. A `429` carries the
 * server's `Retry-After` wait in seconds; a `403` names the role; anything else
 * keeps the server's own message (plan 0.7.3).
 */
function describeFailure(error: unknown): string {
  if (error instanceof ApiRequestError) {
    if (error.status === 403) {
      return FORBIDDEN_MESSAGE;
    }
    if (error.status === 429 && error.retryAfterSeconds !== null) {
      return `${error.message} Try again in ${error.retryAfterSeconds}s.`;
    }
    return error.message !== '' ? error.message : UNKNOWN_FAILURE;
  }
  if (error instanceof Error && error.message !== '') {
    return error.message;
  }
  return UNKNOWN_FAILURE;
}

/* ============================================================================
 * Styles — theme.ts tokens only (plan 0.6.5)
 * ========================================================================== */

const GROUP_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'flex-start',
  gap: space[2],
  minWidth: 0,
};

const DIALOG_BODY_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[4],
  minWidth: 0,
};

const NOTICE_STYLE: CSSProperties = {
  margin: 0,
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
};

const DIALOG_ERROR_STYLE: CSSProperties = {
  margin: 0,
  color: colors.criticalText,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  overflowWrap: 'break-word',
};

/* ============================================================================
 * AlertActions
 * ========================================================================== */

/**
 * The acknowledge / resolve / silence controls for one alert instance. The
 * mutation hooks run unconditionally at the top level so a viewer's render
 * obeys the rules of hooks; only the rendered controls sit behind the gate.
 */
export function AlertActions({ alert, onResult }: AlertActionsProps): ReactElement {
  const { instance, rule, host } = alert;
  const ack = useAckAlert();
  const resolve = useResolveAlert();
  const silence = useSilenceAlert();

  const [toast, setToast] = useState<ToastState | null>(null);
  const [silenceOpen, setSilenceOpen] = useState(false);
  const [reason, setReason] = useState('');
  const [untilValue, setUntilValue] = useState('');
  const [reasonError, setReasonError] = useState<string | undefined>(undefined);
  const [untilError, setUntilError] = useState<string | undefined>(undefined);
  const [dialogError, setDialogError] = useState<string | null>(null);
  const noticeId = useId();

  const alertLabel = `${host.name} ${rule.name}`;

  const report = (message: string, tone: 'success' | 'error'): void => {
    if (onResult !== undefined) {
      onResult(message, tone);
      return;
    }
    setToast({ message, tone });
  };

  const acknowledge = (): void => {
    if (ack.isPending || resolve.isPending) {
      return;
    }
    ack.mutate(
      { alertId: instance.id },
      {
        onSuccess: () => report(`${alertLabel} acknowledged`, 'success'),
        onError: (error) => report(describeFailure(error), 'error'),
      },
    );
  };

  const resolveInstance = (): void => {
    if (ack.isPending || resolve.isPending) {
      return;
    }
    resolve.mutate(
      { alertId: instance.id },
      {
        onSuccess: () => report(`${alertLabel} resolved`, 'success'),
        onError: (error) => report(describeFailure(error), 'error'),
      },
    );
  };

  const openSilence = (): void => {
    setReason('');
    setUntilValue('');
    setReasonError(undefined);
    setUntilError(undefined);
    setDialogError(null);
    setSilenceOpen(true);
  };

  const closeSilence = (): void => {
    // An in-flight silence is not abandoned by Escape, scrim or Cancel: the
    // outcome is the operator's to see, the same rule ConfirmDialog applies.
    if (silence.isPending) {
      return;
    }
    setSilenceOpen(false);
    setDialogError(null);
  };

  const submitSilence = (): void => {
    if (silence.isPending) {
      return;
    }
    const validation = validateSilence(reason, untilValue);
    const until = validation.until;
    setReasonError(validation.reasonError ?? undefined);
    setUntilError(validation.untilError ?? undefined);
    if (validation.reasonError !== null || validation.untilError !== null || until === null) {
      return;
    }
    // An ISO-8601 instant with a Z, never the local string the control holds.
    const body: AlertSilenceRequest = { until: until.toISOString(), reason: reason.trim() };
    // The same instant the request sends, in the shape the alert row prints it.
    const silencedUntil = SILENCED_UNTIL_FORMATTER.format(until);
    setDialogError(null);
    silence.mutate(
      { alertId: instance.id, until: body.until, reason: body.reason },
      {
        onSuccess: () => {
          setSilenceOpen(false);
          report(`${alertLabel} silenced until ${silencedUntil}`, 'success');
        },
        onError: (error) => {
          const message = describeFailure(error);
          setDialogError(message);
          report(message, 'error');
        },
      },
    );
  };

  // The state machine is pending -> firing -> acknowledged -> resolved (plan
  // 0.4.6): an action that has already happened is disabled with its reason.
  const ackBlockedReason =
    instance.state === 'acknowledged'
      ? 'already acknowledged'
      : instance.state === 'resolved'
        ? 'already resolved'
        : undefined;
  const resolveBlockedReason = instance.state === 'resolved' ? 'already resolved' : undefined;

  return (
    <>
      <RoleGate required="operator">
        <div style={GROUP_STYLE}>
          <Button
            variant="secondary"
            size="sm"
            loading={ack.isPending}
            disabledReason={ackBlockedReason}
            onClick={acknowledge}
          >
            Acknowledge
          </Button>
          <Button
            variant="secondary"
            size="sm"
            loading={resolve.isPending}
            disabledReason={resolveBlockedReason}
            onClick={resolveInstance}
          >
            Resolve
          </Button>
          <Button variant="secondary" size="sm" onClick={openSilence}>
            Silence
          </Button>
          <Modal
            open={silenceOpen}
            title="Silence alert"
            onClose={closeSilence}
            describedBy={noticeId}
            footer={
              <>
                <Button variant="secondary" onClick={closeSilence} disabled={silence.isPending}>
                  Cancel
                </Button>
                <Button variant="primary" onClick={submitSilence} loading={silence.isPending}>
                  Silence alert
                </Button>
              </>
            }
          >
            <div style={DIALOG_BODY_STYLE}>
              <p id={noticeId} style={NOTICE_STYLE}>
                {SILENCE_NOTICE}
              </p>
              <Field label="Reason" required error={reasonError}>
                <TextInput
                  value={reason}
                  maxLength={REASON_MAX_LENGTH}
                  onChange={(event: ChangeEvent<HTMLInputElement>) => setReason(event.target.value)}
                />
              </Field>
              <Field label="Silence until" required error={untilError}>
                <TextInput
                  type="datetime-local"
                  value={untilValue}
                  onChange={(event: ChangeEvent<HTMLInputElement>) =>
                    setUntilValue(event.target.value)
                  }
                />
              </Field>
              {dialogError === null ? null : (
                <p role="alert" style={DIALOG_ERROR_STYLE}>
                  {dialogError}
                </p>
              )}
            </div>
          </Modal>
        </div>
      </RoleGate>
      {toast === null ? null : (
        <Toast tone={toast.tone} message={toast.message} onDismiss={() => setToast(null)} />
      )}
    </>
  );
}

/**
 * Default export alongside the named one, as the dashboard's feature modules
 * carry: both import styles resolve to the same component.
 */
export default AlertActions;
