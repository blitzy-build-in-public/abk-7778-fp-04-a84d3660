/**
 * Host enrolment — the admin-only `/settings` screen's host-creation form
 * (AAP §0.4.2 "Hosts are created in the dashboard (or by the seed job) before
 * any agent runs: the record gets a ULID `host_id`, a display name, labels and
 * a status of `pending`. Creating the host returns a 32-byte random agent token
 * exactly once", §0.9.1 "Host enrolment: host records, one-time agent tokens,
 * rotation, revocation, deletion", §0.7.3 `POST /api/v1/hosts`).
 *
 * The panel mounts `useCreateHost()` (frontend/src/api/queries.ts), which no
 * screen mounted before it existed, so the dashboard offered no way to enrol a
 * host: only the seed job could. The created host's one-time token is published
 * to the reveal the Settings page owns and is shown once through
 * `AgentTokenReveal` — the same component, and the same single reveal slot, the
 * host-token panel uses for a rotated token. Publishing replaces whatever the
 * screen was showing, so a rotation and an enrolment can never put two tokens on
 * screen at once.
 *
 * The rules that shape this file:
 *
 * - **The token is the only secret-bearing value in this folder** (plan §0.4.7).
 *   The panel hands it straight to the reveal and keeps no copy: the Settings
 *   page holds it in component memory long enough to be read once. It is never
 *   written to browser storage or a cookie, never placed in a URL or a query
 *   key, never stored in the TanStack Query cache (`useCreateHost` sets
 *   `gcTime: 0` for the same reason), never logged, never copied to the
 *   clipboard and never included in a `Toast` message or an error string.
 * - **The name and label rules are the backend's own** (plan §0.7.2): a name of
 *   1-64 characters from `[a-z0-9-]`, at most 32 labels whose keys match
 *   `[a-z0-9._-]{1,64}` and whose values are at most 256 characters. They are
 *   checked here before a request leaves the browser and again by the server,
 *   which stays authoritative.
 * - **Server state lives in TanStack Query alone** (plan §0.14.1). The form
 *   holds only the draft, the errors and the toast; success invalidates the
 *   fleet list so the host-token table below shows the new host without this
 *   panel holding a copy of it.
 * - **Every value comes from `theme.ts`** (plan §0.6.5); the only controls are
 *   the `Field`/`TextInput`/`TextArea`, `Button` and `Card` primitives, and the
 *   reveal is `AgentTokenReveal`.
 */
import { useId, useState } from 'react';
import type { CSSProperties, ChangeEvent, FormEvent, ReactElement } from 'react';

import { ApiRequestError } from '../../api/client';
import { useCreateHost, useHosts } from '../../api/queries';
import type { HostCreateRequest, HostLabels } from '../../api/types';
import { Button } from '../../components/ui/Button';
import { Card } from '../../components/ui/Card';
import { Field, TextArea, TextInput } from '../../components/ui/Field';
import { Toast } from '../../components/ui/Toast';
import { colors, fonts, fontSizes, lineHeight, space } from '../../theme';
import { AgentTokenReveal, liveReveal } from './AgentTokenReveal';
import type { RevealedAgentToken } from './AgentTokenReveal';

/* ============================================================================
 * Wording — copy, not design: every visual value is a `theme.ts` token below
 * ========================================================================== */

/** Panel heading; `Card` renders it as the section's `<h2>`. */
const PANEL_TITLE = 'Host enrolment';

/** Lead sentence: what enrolling does and what the operator receives once. */
const PANEL_LEAD =
  'Enrol a monitored server before its agent runs: the host record starts pending and this form ' +
  'returns the one-time agent token its agent authenticates with. The token cannot be retrieved ' +
  'again — rotation is the only way to obtain another.';

/** Field labels and hints. */
const NAME_LABEL = 'Host name';
const NAME_HINT = '1 to 64 lowercase letters, digits or hyphens, for example web-1.';
const LABELS_LABEL = 'Labels';
const LABELS_HINT =
  'Optional. One key=value pair per line, for example env=prod. Up to 32 labels; keys use ' +
  'lowercase letters, digits, dots, underscores or hyphens, and values may be up to 256 characters.';

/** The submit control's label. */
const SUBMIT_LABEL = 'Enrol host';

/** Client validation messages, in the backend's own terms (plan §0.7.2). */
const NAME_REQUIRED_MESSAGE = 'Enter a host name.';
const NAME_SHAPE_MESSAGE = 'Use 1 to 64 lowercase letters, digits or hyphens.';
const LABEL_SHAPE_MESSAGE = 'Write each label as key=value, one per line.';
const LABEL_KEY_MESSAGE =
  'Label keys use lowercase letters, digits, dots, underscores or hyphens, up to 64 characters.';
const LABEL_VALUE_MESSAGE = 'Label values may be at most 256 characters.';
const LABEL_COUNT_MESSAGE = 'A host may carry at most 32 labels.';

/** Fallback sentence when a refused request carried nothing the operator can act on. */
const CREATE_HOST_ERROR = 'The host could not be enrolled. Try again.';

/** Success toast: names the host and never the token. */
const ENROLLED_PREFIX = 'Host enrolled:';

/** The backend's own bounds, restated so a fast path matches the server. */
const HOST_NAME_RE = /^[a-z0-9-]{1,64}$/;
const LABEL_KEY_RE = /^[a-z0-9._-]{1,64}$/;
const MAX_LABELS = 32;
const MAX_LABEL_VALUE_LENGTH = 256;

/* ============================================================================
 * Styles — `theme.ts` tokens only (plan 0.6.5)
 * ========================================================================== */

/** Column of the lead, the reveal and the form. */
const BODY_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[4],
  minWidth: 0,
};

/** Secondary prose: the lead sentence. */
const MUTED_TEXT_STYLE: CSSProperties = {
  margin: 0,
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  overflowWrap: 'break-word',
  minWidth: 0,
};

/** Column of fields inside the form. */
const FORM_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[4],
  minWidth: 0,
};

/** Form-level failure sentence: a live region painted in the critical text tone. */
const FORM_ERROR_STYLE: CSSProperties = {
  margin: 0,
  color: colors.criticalText,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  overflowWrap: 'break-word',
};

/** The form's action row. */
const ACTIONS_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  gap: space[2],
  minWidth: 0,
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

/** True for a plain object: the only shape a details payload can be walked by key in. */
function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/** A non-blank string, or `undefined` so an empty detail never renders a message. */
function nonEmptyString(value: unknown): string | undefined {
  return typeof value === 'string' && value.trim() !== '' ? value : undefined;
}

/** The message inside one detail entry: a string, an array's first or an object's `msg`. */
function messageFromEntry(value: unknown): string | undefined {
  const direct = nonEmptyString(value);
  if (direct !== undefined) {
    return direct;
  }
  if (Array.isArray(value)) {
    const items: readonly unknown[] = value;
    for (const item of items) {
      const message = messageFromEntry(item);
      if (message !== undefined) {
        return message;
      }
    }
    return undefined;
  }
  if (isRecord(value)) {
    return nonEmptyString(value.msg) ?? nonEmptyString(value.message);
  }
  return undefined;
}

/**
 * The field a `422` names, as the backend's validation handler publishes it:
 * `details = {"fields": {"<field>": "<message>"}}` (plan §0.7.3). A `labels`
 * error may arrive nested under `labels` or per entry; the first usable message
 * is kept so the operator sees the server's own words on the field.
 */
function serverFieldErrors(error: unknown): Record<string, string> {
  if (!(error instanceof ApiRequestError)) {
    return {};
  }
  const details: unknown = error.details;
  if (!isRecord(details)) {
    return {};
  }
  const fields = details.fields;
  if (!isRecord(fields)) {
    return {};
  }
  const messages: Record<string, string> = {};
  for (const [key, value] of Object.entries(fields)) {
    const message = messageFromEntry(value);
    if (message !== undefined) {
      messages[key] = message;
    }
  }
  return messages;
}

/**
 * Split a refused write's `details.fields` into the messages a rendered control
 * can show (this form renders `name` and `labels`) and the one sentence the
 * form shows. A `422` naming any other key — the backend's form-level checks
 * report under `body` — would otherwise be stored where nothing renders it and
 * the refusal would pass silently, so it becomes the form-level message.
 */
function splitServerFields(fields: Record<string, string>): {
  errors: Record<string, string>;
  unmapped: string | undefined;
} {
  const errors: Record<string, string> = {};
  let unmapped: string | undefined;
  for (const [key, message] of Object.entries(fields)) {
    if (key === 'name' || key === 'labels') {
      errors[key] = message;
    } else if (unmapped === undefined) {
      unmapped = message;
    }
  }
  return { errors, unmapped };
}

/**
 * The sentence a failure toast shows for a refused or unreachable write: the
 * server's own message when it carries one, with the `Retry-After` wait
 * appended when the response was a `429`. No part of a token can reach this
 * string: the error envelope carries a code, a message and details only.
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

/** The result of parsing the label lines: the labels, or the message to show. */
type LabelParse = { ok: true; labels: HostLabels } | { ok: false; message: string };

/**
 * Parses the label textarea: one `key=value` per line, blank lines skipped.
 * Every rule the backend applies to `labels` is applied here too (plan §0.7.2):
 * at most 32 entries, keys of `[a-z0-9._-]{1,64}` and values of at most 256
 * characters. A line with no `=`, an empty key or a repeated key is refused
 * with a message naming what to change.
 */
function parseLabels(text: string): LabelParse {
  const labels: HostLabels = {};
  let count = 0;
  for (const rawLine of text.split('\n')) {
    const line = rawLine.trim();
    if (line === '') {
      continue;
    }
    const separator = line.indexOf('=');
    if (separator <= 0) {
      return { ok: false, message: LABEL_SHAPE_MESSAGE };
    }
    const key = line.slice(0, separator).trim();
    const value = line.slice(separator + 1).trim();
    if (!LABEL_KEY_RE.test(key)) {
      return { ok: false, message: LABEL_KEY_MESSAGE };
    }
    if (value.length > MAX_LABEL_VALUE_LENGTH) {
      return { ok: false, message: LABEL_VALUE_MESSAGE };
    }
    if (!(key in labels)) {
      count += 1;
      if (count > MAX_LABELS) {
        return { ok: false, message: LABEL_COUNT_MESSAGE };
      }
    }
    labels[key] = value;
  }
  return { ok: true, labels };
}

/* ============================================================================
 * Panel
 * ========================================================================== */

/** Props of {@link HostEnrolmentPanel}: the one reveal the Settings page owns. */
export interface HostEnrolmentPanelProps {
  /**
   * The reveal on screen when this panel produced it — the enrolment token that
   * has not been superseded, dismissed or retired — and `null` otherwise.
   */
  reveal: RevealedAgentToken | null;
  /**
   * Publishes the token a successful enrolment returned. It replaces whatever
   * reveal the page was holding, so the previous token leaves the screen at once.
   */
  onReveal: (reveal: RevealedAgentToken) => void;
  /** Ends the reveal: the page drops the token from its state. */
  onDismissReveal: () => void;
}

/**
 * The host-enrolment panel of the admin-only `/settings` screen. It submits
 * `POST /api/v1/hosts` through `useCreateHost()` and renders one `Card` titled
 * "Host enrolment" holding the lead sentence, the form and — once a host has
 * been enrolled and while that enrolment's token is the one being revealed —
 * the one-time token reveal.
 *
 * The reveal itself belongs to `SettingsPage`, which holds the single value both
 * this panel and the host-token panel show, so an enrolment and a rotation can
 * never put two tokens on screen at once; the page also retires a reveal whose
 * host has left the fleet. This panel only publishes the token it obtained and
 * renders it through `AgentTokenReveal`, inside its own `Card`.
 *
 * A successful enrolment clears the draft so the next host starts empty and
 * toasts the host's name (never the token). A refusal names the field the server
 * named, or the server's message when it named none.
 */
export function HostEnrolmentPanel({
  reveal,
  onReveal,
  onDismissReveal,
}: HostEnrolmentPanelProps): ReactElement {
  const createHost = useCreateHost();
  // The fleet list, read only so this panel can retire a reveal whose host has
  // left it: the same query key the page and the other panels read, so on the
  // Settings screen it costs no request of its own, and a caller that renders
  // this panel alone still gets the retirement rule instead of a stale token.
  const hostsQuery = useHosts();
  const formId = useId();
  const [name, setName] = useState('');
  const [labelsText, setLabelsText] = useState('');
  const [errors, setErrors] = useState<Record<string, string>>({});
  const [formError, setFormError] = useState<string | null>(null);
  const [feedback, setFeedback] = useState<ActionFeedback | null>(null);
  const pending = createHost.isPending;

  const submit = async (): Promise<void> => {
    const found: Record<string, string> = {};
    const trimmedName = name.trim();
    if (trimmedName === '') {
      found.name = NAME_REQUIRED_MESSAGE;
    } else if (!HOST_NAME_RE.test(trimmedName)) {
      found.name = NAME_SHAPE_MESSAGE;
    }
    const parsed = parseLabels(labelsText);
    if (!parsed.ok) {
      found.labels = parsed.message;
    }
    if (Object.keys(found).length > 0) {
      setErrors(found);
      setFormError(null);
      return;
    }
    if (!parsed.ok) {
      // Unreachable: a failed parse was recorded above; kept so the body is typed.
      return;
    }
    const body: HostCreateRequest = { name: trimmedName, labels: parsed.labels };
    setErrors({});
    setFormError(null);
    try {
      const created = await createHost.mutateAsync(body);
      // The token goes straight to the page's single reveal slot and stays in
      // component memory only until dismissed, retired or replaced: not
      // persisted, not cached, not logged.
      onReveal({
        hostId: created.host.id,
        hostName: created.host.name,
        token: created.agent_token,
        source: 'enrolment',
      });
      setName('');
      setLabelsText('');
      setFeedback({ tone: 'success', message: `${ENROLLED_PREFIX} ${created.host.name}` });
    } catch (error) {
      const { errors: found, unmapped } = splitServerFields(serverFieldErrors(error));
      setErrors(found);
      setFormError(
        unmapped ??
          (Object.keys(found).length === 0 ? mutationFailureMessage(error, CREATE_HOST_ERROR) : null),
      );
    }
  };

  const handleSubmit = (event: FormEvent<HTMLFormElement>): void => {
    event.preventDefault();
    void submit();
  };

  // Derived while rendering, never synced in an effect: a settled fleet list
  // that no longer holds the revealed host retires it here as well as on the
  // page, through the one shared rule (plan 0.4.2: the token belongs to a host
  // record and cannot outlive it).
  const shownReveal = liveReveal(reveal, hostsQuery);

  return (
    <>
      <Card title={PANEL_TITLE}>
        <div style={BODY_STYLE}>
          <p style={MUTED_TEXT_STYLE}>{PANEL_LEAD}</p>
          {shownReveal === null ? null : (
            <AgentTokenReveal reveal={shownReveal} onDismiss={onDismissReveal} />
          )}
          <form id={formId} onSubmit={handleSubmit} noValidate style={FORM_STYLE}>
            {formError === null ? null : (
              <p role="alert" style={FORM_ERROR_STYLE}>
                {formError}
              </p>
            )}
            <Field label={NAME_LABEL} hint={NAME_HINT} error={errors.name} required>
              <TextInput
                name="name"
                autoComplete="off"
                value={name}
                onChange={(event: ChangeEvent<HTMLInputElement>) => {
                  setName(event.target.value);
                }}
                disabled={pending}
              />
            </Field>
            <Field label={LABELS_LABEL} hint={LABELS_HINT} error={errors.labels}>
              <TextArea
                name="labels"
                rows={3}
                value={labelsText}
                onChange={(event: ChangeEvent<HTMLTextAreaElement>) => {
                  setLabelsText(event.target.value);
                }}
                disabled={pending}
              />
            </Field>
            <div style={ACTIONS_STYLE}>
              <Button variant="primary" type="submit" form={formId} loading={pending}>
                {SUBMIT_LABEL}
              </Button>
            </div>
          </form>
        </div>
      </Card>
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
export default HostEnrolmentPanel;
