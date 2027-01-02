/**
 * Alert rule editor — the dialog that creates and edits an alert rule
 * (plan 0.7.1, 0.7.3, 0.7.5).
 *
 * `AlertsPage` mounts `<RuleEditor open rule={…} onClose={…} />` inside its
 * `<RoleGate required="admin">`: writing a rule is an admin route (plan 0.7.3),
 * so this file renders no second role check and no role banner.
 *
 * Four decisions this form makes, each one the plan's rather than this file's:
 *
 * - **The unit is derived, never chosen.** `AlertMetric` fixes a metric's
 *   comparison semantics (plan 0.7.2): a percent metric compares percentages
 *   and a byte metric compares bytes. A user-chosen unit would let a threshold
 *   of 90 be compared against bytes, so the metric alone decides both the unit
 *   sent in the payload and the bound the threshold is validated against.
 * - **Threshold and target follow the comparison.** An `absent` rule compares
 *   presence, so it has no threshold: the control hides and the payload carries
 *   `0` rather than an omitted key. Its target is required instead, because a
 *   rule that watches no process and no unit watches nothing. A `gt`/`lt` rule
 *   has no threshold-free form, and the API accepts a target on any rule
 *   (plan 0.7.2, 0.7.3), so its target is not overwritten: the field shows
 *   whenever the rule or the draft carries a target — a stored target is
 *   visible to keep, edit or clear, and the payload sends it back as the
 *   operator left it. A new threshold rule starts with no target, so the field
 *   stays hidden and the payload carries `''`, as it always did.
 * - **Channels are one `Select`.** Plan 0.6.2 ships no `Checkbox` primitive and
 *   plan 0.6.5 confines a raw `<input>` to `Field`, while `email` and `slack`
 *   give exactly four valid channel sets. One select over those four sets is
 *   the whole control, and an empty set stays legal: a rule that notifies
 *   nobody is a plan fixture (`channels: []`, plan 0.10.2).
 * - **Validation runs twice and neither run is skipped.** The client pass gives
 *   immediate feedback, blocks the request when it fails and moves focus to the
 *   first invalid control. The server's `422` — and a `409` that names a field —
 *   still lands on the control that owns the field, because the server's
 *   validation is the authority (plan 0.7.2). A `409` names the field by the
 *   value that collided (`{"name": "…"}`, plan 0.7.3) rather than by a sentence,
 *   so it flags the field and shows the envelope's `message` there instead of
 *   repeating the operator's own input. Any detail this form cannot attribute is
 *   shown at the top of the dialog rather than dropped, and no failure closes
 *   the dialog or discards what the operator typed.
 *
 * What this form deliberately cannot say: no SMTP host, port, credential or
 * Slack webhook URL (environment-only, plan 0.4.7) and no grouping, escalation,
 * on-call, inhibition, maintenance-window or per-user preference (out of scope,
 * plan 0.9.2). `channel_config` carries recipients and nothing else.
 *
 * Every visual value comes from `theme.ts`, every control is one of the `Field`
 * primitives (plan 0.6.5), and the fields sit in a responsive grid — two
 * columns at the dialog's desktop width, one when the dialog narrows — so the
 * whole create form and its footer fit inside the viewport instead of pushing
 * Cancel and Save rule below the fold. The footer's Save button is a native
 * `type="submit"` associated with the form through its `form` attribute,
 * because `Modal` renders the footer outside the children it wraps.
 */
import { useId, useState } from 'react';
import type { ChangeEvent, CSSProperties, FormEvent, ReactElement } from 'react';

import { ApiRequestError } from '../../api/client';
import { useCreateAlertRule, useUpdateAlertRule } from '../../api/queries';
import type {
  AlertChannel,
  AlertComparison,
  AlertMetric,
  AlertRule,
  AlertRuleCreateRequest,
  AlertRuleUpdateRequest,
  AlertSeverity,
  ChannelConfig,
} from '../../api/types';
import { Button } from '../../components/ui/Button';
import { Field, Select, TextArea, TextInput } from '../../components/ui/Field';
import { Modal } from '../../components/ui/Modal';
import { StateMessage } from '../../components/ui/StateMessage';
import { colors, fonts, fontSizes, lineHeight, space } from '../../theme';

/* ============================================================================
 * Metrics — the unit, the bound and the default comparison per metric
 * ========================================================================== */

/** The bound a numeric threshold is held to, decided by the metric's unit. */
type ThresholdBound = 'percent' | 'non-negative';

interface MetricDefinition {
  readonly label: string;
  /** The unit the rule is saved with: `%` for a percent metric, `bytes` for a byte metric. */
  readonly unit: string;
  readonly bound: ThresholdBound;
  /** The comparison the metric defaults to when it is selected. */
  readonly defaultComparison: AlertComparison;
}

/**
 * One entry per member of `AlertMetric`. `satisfies Record<AlertMetric, …>` is
 * what makes a new metric a compile error here rather than a silent gap: a
 * metric with no definition would have no unit and no bound to validate `90`
 * against. `process.present` stores the empty unit because an `absent` rule
 * compares presence, not a quantity (backend `unit == ""` for it); a byte-family
 * metric added to the union later takes `unit: 'bytes'` and `bound:
 * 'non-negative'` here.
 */
const METRIC_DEFINITIONS = {
  'cpu.usage_total': {
    label: 'CPU total (%)',
    unit: '%',
    bound: 'percent',
    defaultComparison: 'gt',
  },
  'mem.used_percent': {
    label: 'Memory used (%)',
    unit: '%',
    bound: 'percent',
    defaultComparison: 'gt',
  },
  'disk.used_percent': {
    label: 'Disk used (%)',
    unit: '%',
    bound: 'percent',
    defaultComparison: 'gt',
  },
  'process.present': {
    label: 'Process present',
    unit: '',
    bound: 'non-negative',
    defaultComparison: 'absent',
  },
} as const satisfies Record<AlertMetric, MetricDefinition>;

/** The order the metric options render in; the four checks of plan 0.4.6. */
const METRIC_ORDER: readonly AlertMetric[] = [
  'cpu.usage_total',
  'mem.used_percent',
  'disk.used_percent',
  'process.present',
];

const DEFAULT_METRIC: AlertMetric = 'cpu.usage_total';

/* ============================================================================
 * Option tables
 * ========================================================================== */

interface SelectOption<T extends string> {
  readonly value: T;
  readonly label: string;
}

const COMPARISON_OPTIONS: readonly SelectOption<AlertComparison>[] = [
  { value: 'gt', label: 'Greater than' },
  { value: 'lt', label: 'Less than' },
  { value: 'absent', label: 'Absent (not running)' },
];

const SEVERITY_OPTIONS: readonly SelectOption<AlertSeverity>[] = [
  { value: 'warning', label: 'Warning' },
  { value: 'critical', label: 'Critical' },
];

/** The two states of `alert_rules.enabled` (plan 0.7.2); `enabled` on create. */
type EnabledChoice = 'enabled' | 'disabled';

const ENABLED_OPTIONS: readonly SelectOption<EnabledChoice>[] = [
  { value: 'enabled', label: 'Enabled' },
  { value: 'disabled', label: 'Disabled' },
];

/** The four subsets of `{email, slack}`, named as one select's values. */
type ChannelSelection = 'none' | 'email' | 'slack' | 'email + slack';

interface ChannelOption {
  readonly value: ChannelSelection;
  readonly label: string;
  readonly channels: readonly AlertChannel[];
}

const CHANNEL_OPTIONS: readonly ChannelOption[] = [
  { value: 'none', label: 'None', channels: [] },
  { value: 'email', label: 'Email', channels: ['email'] },
  { value: 'slack', label: 'Slack', channels: ['slack'] },
  { value: 'email + slack', label: 'Email + Slack', channels: ['email', 'slack'] },
];

/* ============================================================================
 * Bounds and messages — the numbers are plan 0.7.2's, not this file's
 * ========================================================================== */

const MIN_PERCENT = 0;
const MAX_PERCENT = 100;
const MIN_BREACHES = 1;
const MAX_BREACHES = 10;
const MIN_REPEAT_SECONDS = 60;
const MAX_REPEAT_SECONDS = 86_400;

/** Defaults for a new rule: two breaches (≈60 s at 30 s), critical, hourly repeat (plan 0.4.6). */
const DEFAULT_BREACHES = '2';
const DEFAULT_SEVERITY: AlertSeverity = 'critical';
const DEFAULT_REPEAT_SECONDS = '3600';

/**
 * Column widths of `alert_rules.name` and `alert_rules.target`, so the browser
 * refuses a value the database could not store. The server stays authoritative.
 */
const NAME_MAX_LENGTH = 128;
const TARGET_MAX_LENGTH = 255;

/**
 * A shape check, not RFC 5322, and deliberately no stricter than the server:
 * plan 0.5.4 pins no email-validation library for the frontend, and the
 * authority is `app.schemas.common.validate_email_address`, the validator
 * behind `AlertRecipient` (plan 0.7.2). It waives email-validator's
 * reserved-domain and period rules, so `ops@mail`, `root@localhost` and the
 * local stack's relay sender `alerts@fleetview.local` (`.env.example`'s
 * `FLEETVIEW_SMTP_FROM`) are recipients the API accepts. The pattern therefore
 * requires exactly one `@`, a non-empty local part and dot-separated non-empty
 * domain labels with the period optional, and names no hostname charset,
 * because the server accepts internationalised domains that an ASCII label
 * would refuse — a pattern stricter than this one refuses a recipient list the
 * API takes. What it accepts is still the server's to confirm: a value the API
 * refuses with a `422` lands on the recipients field like any other server
 * detail.
 */
const EMAIL_PATTERN = /^[^\s@]+@[^\s@.]+(?:\.[^\s@.]+)*$/u;

const MESSAGE_NAME_REQUIRED = 'Enter a rule name.';
const MESSAGE_THRESHOLD_REQUIRED = 'Enter a threshold.';
const MESSAGE_THRESHOLD_NUMBER = 'Enter a threshold as a number.';
const MESSAGE_THRESHOLD_PERCENT = 'Between 0 and 100';
const MESSAGE_THRESHOLD_NON_NEGATIVE = 'Must be 0 or greater';
const MESSAGE_BREACHES_RANGE = 'Between 1 and 10';
const MESSAGE_REPEAT_RANGE = 'Between 60 and 86400';
const MESSAGE_RECIPIENTS_REQUIRED = 'Enter at least one recipient.';
const MESSAGE_RECIPIENTS_INVALID = 'Every recipient must be a valid email address.';
const MESSAGE_TARGET_REQUIRED = 'Enter a target: a process name or systemd unit.';
const MESSAGE_SAVE_FAILED = 'The rule could not be saved.';
const MESSAGE_SAVE_UNKNOWN = 'The rule could not be saved. Try again.';

/* ============================================================================
 * Draft and field keys
 * ========================================================================== */

/**
 * The form's keys, spelled as the API's field names so a server detail keyed by
 * its own field name needs no translation table beyond the aliases below.
 */
type FieldKey =
  | 'name'
  | 'metric'
  | 'comparison'
  | 'threshold'
  | 'consecutive_breaches'
  | 'severity'
  | 'channels'
  | 'recipients'
  | 'repeat_interval_seconds'
  | 'target'
  | 'enabled';

type FieldErrors = Partial<Record<FieldKey, string>>;

/** The order the controls render in, and the order an invalid control is focused in. */
const FIELD_ORDER: readonly FieldKey[] = [
  'name',
  'metric',
  'comparison',
  'threshold',
  'consecutive_breaches',
  'severity',
  'channels',
  'recipients',
  'repeat_interval_seconds',
  'target',
  'enabled',
];

/** Field names for the form-level notice an unattributable detail is shown in. */
const FIELD_LABELS: Record<FieldKey, string> = {
  name: 'Name',
  metric: 'Metric',
  comparison: 'Comparison',
  threshold: 'Threshold',
  consecutive_breaches: 'Consecutive breaches',
  severity: 'Severity',
  channels: 'Channels',
  recipients: 'Recipients',
  repeat_interval_seconds: 'Repeat interval',
  target: 'Target',
  enabled: 'Enabled',
};

/**
 * Server detail key → form field. Every field the backend can reject has an
 * entry; `unit` maps onto Metric because the metric is what decides it, and both
 * `channel_config` and `channel_config.recipients` map onto Recipients because
 * recipients are the only thing `channel_config` carries.
 */
const FIELD_ALIASES: Record<string, FieldKey> = {
  name: 'name',
  metric: 'metric',
  comparison: 'comparison',
  threshold: 'threshold',
  unit: 'metric',
  consecutive_breaches: 'consecutive_breaches',
  consecutiveBreaches: 'consecutive_breaches',
  severity: 'severity',
  channels: 'channels',
  channel_config: 'recipients',
  recipients: 'recipients',
  repeat_interval_seconds: 'repeat_interval_seconds',
  repeatIntervalSeconds: 'repeat_interval_seconds',
  target: 'target',
  enabled: 'enabled',
};

/** Everything the operator has typed; server state never enters this shape. */
interface Draft {
  readonly name: string;
  readonly metric: AlertMetric;
  readonly comparison: AlertComparison;
  readonly threshold: string;
  readonly consecutiveBreaches: string;
  readonly severity: AlertSeverity;
  readonly channels: ChannelSelection;
  readonly recipients: string;
  readonly repeatInterval: string;
  readonly target: string;
  readonly enabled: EnabledChoice;
}

/* ============================================================================
 * Pure helpers — draft, parsing, validation
 * ========================================================================== */

/** The draft a dialog opens with: the rule's values when editing, plan defaults when creating. */
function initialDraft(rule: AlertRule | null): Draft {
  if (rule === null) {
    return {
      name: '',
      metric: DEFAULT_METRIC,
      comparison: METRIC_DEFINITIONS[DEFAULT_METRIC].defaultComparison,
      threshold: '',
      consecutiveBreaches: DEFAULT_BREACHES,
      severity: DEFAULT_SEVERITY,
      channels: 'none',
      recipients: '',
      repeatInterval: DEFAULT_REPEAT_SECONDS,
      target: '',
      enabled: 'enabled',
    };
  }
  return {
    name: rule.name,
    metric: rule.metric,
    comparison: rule.comparison,
    threshold: rule.threshold === null ? '' : String(rule.threshold),
    consecutiveBreaches: String(rule.consecutive_breaches),
    severity: rule.severity,
    channels: selectionFromChannels(rule.channels),
    // The dialog is an admin's, so the API answers the addresses; a caller below
    // admin receives only the recipient count, which no field of this form takes.
    recipients:
      rule.channel_config !== null && 'recipients' in rule.channel_config
        ? rule.channel_config.recipients.join(', ')
        : '',
    repeatInterval: String(rule.repeat_interval_seconds),
    target: rule.target,
    enabled: rule.enabled ? 'enabled' : 'disabled',
  };
}

/** The option whose value matches, or `null` when a value is not one this form offers. */
function parseOption<T extends string>(
  options: readonly SelectOption<T>[],
  value: string,
): T | null {
  for (const option of options) {
    if (option.value === value) {
      return option.value;
    }
  }
  return null;
}

function parseMetric(value: string): AlertMetric | null {
  for (const metric of METRIC_ORDER) {
    if (metric === value) {
      return metric;
    }
  }
  return null;
}

/** A whole number from the typed text, or `null` when it is empty or not an integer. */
function parseInteger(raw: string): number | null {
  const trimmed = raw.trim();
  if (trimmed === '') {
    return null;
  }
  const value = Number(trimmed);
  return Number.isInteger(value) ? value : null;
}

/**
 * Recipients from comma-, space- or newline-separated text: trimmed, empties
 * dropped and repeats collapsed, so `a@x.io, a@x.io b@x.io` becomes two rows.
 */
function parseRecipients(raw: string): string[] {
  const seen = new Set<string>();
  const recipients: string[] = [];
  for (const piece of raw.split(/[,\s]+/u)) {
    const recipient = piece.trim();
    if (recipient === '' || seen.has(recipient)) {
      continue;
    }
    seen.add(recipient);
    recipients.push(recipient);
  }
  return recipients;
}

function channelsFromSelection(selection: ChannelSelection): AlertChannel[] {
  for (const option of CHANNEL_OPTIONS) {
    if (option.value === selection) {
      return [...option.channels];
    }
  }
  return [];
}

function selectionFromChannels(channels: readonly AlertChannel[]): ChannelSelection {
  const email = channels.includes('email');
  const slack = channels.includes('slack');
  if (email && slack) {
    return 'email + slack';
  }
  if (email) {
    return 'email';
  }
  return slack ? 'slack' : 'none';
}

function selectionHasEmail(selection: ChannelSelection): boolean {
  return selection === 'email' || selection === 'email + slack';
}

/**
 * Whether the Target control is on screen for this draft. An `absent` rule
 * compares presence, so its target is required and always shown. The API
 * accepts a target on any rule (plan 0.7.3), so a threshold rule shows the
 * control only when the rule or the draft carries one: editing such a rule
 * shows the stored value to keep, edit or clear, and switching an `absent` rule
 * that has a target to `gt` keeps the value on screen rather than hiding it
 * while the payload still carried it. A new threshold rule has no target, so
 * the field stays hidden.
 */
function showsTarget(draft: Draft): boolean {
  return draft.comparison === 'absent' || draft.target.trim() !== '';
}

/** Whether a control is on screen for this draft, which is also where its error can render. */
function isFieldVisible(field: FieldKey, draft: Draft): boolean {
  if (field === 'threshold') {
    return draft.comparison !== 'absent';
  }
  if (field === 'recipients') {
    return selectionHasEmail(draft.channels);
  }
  if (field === 'target') {
    return showsTarget(draft);
  }
  return true;
}

/** What a submit produced: the field errors to render, and the payload only when there are none. */
interface Submission {
  readonly errors: FieldErrors;
  readonly payload: AlertRuleCreateRequest | null;
}

/**
 * Run every rule of plan 0.7.2 over the draft. The payload is built from
 * declared `AlertRuleCreateRequest` fields only, and only when nothing failed —
 * a caller that receives `payload: null` issues no request.
 */
function buildSubmission(draft: Draft): Submission {
  const errors: FieldErrors = {};
  const definition = METRIC_DEFINITIONS[draft.metric];
  const comparison = draft.comparison;

  const name = draft.name.trim();
  if (name === '') {
    errors.name = MESSAGE_NAME_REQUIRED;
  }

  // `absent` compares presence, so there is no threshold to read or validate.
  let threshold = 0;
  if (comparison !== 'absent') {
    const raw = draft.threshold.trim();
    const value = raw === '' ? Number.NaN : Number(raw);
    if (!Number.isFinite(value)) {
      errors.threshold = raw === '' ? MESSAGE_THRESHOLD_REQUIRED : MESSAGE_THRESHOLD_NUMBER;
    } else if (
      definition.bound === 'percent' &&
      (value < MIN_PERCENT || value > MAX_PERCENT)
    ) {
      errors.threshold = MESSAGE_THRESHOLD_PERCENT;
    } else if (definition.bound === 'non-negative' && value < 0) {
      errors.threshold = MESSAGE_THRESHOLD_NON_NEGATIVE;
    } else {
      threshold = value;
    }
  }

  const breaches = parseInteger(draft.consecutiveBreaches);
  if (breaches === null || breaches < MIN_BREACHES || breaches > MAX_BREACHES) {
    errors.consecutive_breaches = MESSAGE_BREACHES_RANGE;
  }

  const repeatInterval = parseInteger(draft.repeatInterval);
  if (repeatInterval === null || repeatInterval < MIN_REPEAT_SECONDS || repeatInterval > MAX_REPEAT_SECONDS) {
    errors.repeat_interval_seconds = MESSAGE_REPEAT_RANGE;
  }

  const target = draft.target.trim();
  if (comparison === 'absent' && target === '') {
    errors.target = MESSAGE_TARGET_REQUIRED;
  }

  const channels = channelsFromSelection(draft.channels);
  const recipients = parseRecipients(draft.recipients);
  if (channels.includes('email')) {
    if (recipients.length === 0) {
      errors.recipients = MESSAGE_RECIPIENTS_REQUIRED;
    } else if (recipients.some((recipient) => !EMAIL_PATTERN.test(recipient))) {
      errors.recipients = MESSAGE_RECIPIENTS_INVALID;
    }
  }

  if (Object.keys(errors).length > 0 || breaches === null || repeatInterval === null) {
    return { errors, payload: null };
  }

  // Recipients only: no SMTP host, credential or webhook URL can reach this
  // object, and the channels that were not chosen carry no configuration at all.
  const channelConfig: ChannelConfig | null = channels.includes('email') ? { recipients } : null;

  const payload: AlertRuleCreateRequest = {
    name,
    metric: draft.metric,
    comparison,
    threshold: comparison === 'absent' ? 0 : threshold,
    unit: definition.unit,
    // The API accepts a target on any rule (plan 0.7.3), so the trimmed draft
    // target is sent for every comparison: a stored target on a threshold rule
    // is preserved rather than overwritten with `''`.
    target,
    consecutive_breaches: breaches,
    severity: draft.severity,
    channels,
    channel_config: channelConfig,
    repeat_interval_seconds: repeatInterval,
    enabled: draft.enabled === 'enabled',
  };

  return { errors, payload };
}

/* ============================================================================
 * Server detail mapping
 * ========================================================================== */

/** Which refusal the envelope came from: a `422`'s validation or a conflict (`409`). */
type DetailMode = 'validation' | 'conflict';

/** What the server's `details` field said, split into field-scoped and free-standing messages. */
interface MappedDetails {
  readonly fieldErrors: FieldErrors;
  /**
   * Fields a conflict named by their value rather than by a sentence: a `409`
   * puts the conflicting field's value where a `422` puts its message, so the
   * caller flags the field and puts the envelope's own message on it.
   */
  readonly conflictFields: readonly FieldKey[];
  readonly messages: string[];
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/** The first message a detail value carries, whatever shape it arrived in. */
function firstMessage(value: unknown): string | null {
  if (typeof value === 'string') {
    return value.trim() === '' ? null : value;
  }
  if (Array.isArray(value)) {
    for (const item of value) {
      const message = firstMessage(item);
      if (message !== null) {
        return message;
      }
    }
    return null;
  }
  if (isRecord(value)) {
    const fromMsg = firstMessage(value['msg']);
    if (fromMsg !== null) {
      return fromMsg;
    }
    return firstMessage(value['message']);
  }
  return null;
}

/** Resolves a detail key — `threshold`, `channel_config.recipients`, `body.name` — to a field. */
function aliasFor(key: string): FieldKey | null {
  const normalised = key
    .replace(/[[\]]/gu, '.')
    .replace(/\.+/gu, '.')
    .replace(/^\.|\.$/gu, '');
  const direct = FIELD_ALIASES[normalised];
  if (direct !== undefined) {
    return direct;
  }
  const segments = normalised.split('.');
  const last = segments[segments.length - 1];
  if (last === undefined) {
    return null;
  }
  return FIELD_ALIASES[last] ?? null;
}

/** Keys of a FastAPI validation entry that describe the failure rather than name a field. */
const ENTRY_METADATA_KEYS: ReadonlySet<string> = new Set([
  'loc',
  'msg',
  'message',
  'type',
  'field',
  'url',
]);

/**
 * Map the error envelope's `details` onto form fields, defensively: the
 * envelope types `details` loosely and FastAPI and this API spell it
 * differently. Four shapes are recognised —
 *
 * - a record keyed by field name (`{"threshold": "…"}` or `{"threshold": ["…"]}`),
 *   nested records included (`{"channel_config": {"recipients": ["…"]}}`);
 * - FastAPI's list of `{loc: [...], msg: "…"}`, where the field is the last
 *   string entry of `loc`;
 * - a plain string, shown at the top of the dialog;
 * - anything else, including `null`, which yields no field messages so the
 *   caller falls back to `error.message`.
 *
 * A `422` carries messages, so every scalar is a sentence for the field its key
 * names. A `409` carries the conflicting field's *value* instead — the name
 * another rule already holds (`{"name": "CPU high"}`, plan 0.7.3) — so only a
 * sentence the server wrote (`fields`, `errors`, a FastAPI `loc`/`msg` entry)
 * may become field message text. Every other scalar names its field in
 * `conflictFields` and its value is never shown: repeating the operator's own
 * input under the field explains nothing, while the envelope's `message` says
 * why the save was refused.
 *
 * No detail is dropped: one that names no field this form knows lands in
 * `messages`, which the caller renders as a form-level error.
 */
function mapValidationDetails(details: unknown, mode: DetailMode = 'validation'): MappedDetails {
  const fieldErrors: FieldErrors = {};
  const conflictFields: FieldKey[] = [];
  const messages: string[] = [];
  const conflict = mode === 'conflict';

  const record = (field: FieldKey | null, message: string): void => {
    if (field === null) {
      messages.push(message);
      return;
    }
    if (fieldErrors[field] === undefined) {
      fieldErrors[field] = message;
      return;
    }
    messages.push(message);
  };

  const flag = (field: FieldKey | null): void => {
    if (field !== null && !conflictFields.includes(field)) {
      conflictFields.push(field);
    }
  };

  /** A record carrying its own `msg`/`message` is a sentence, not an echoed value. */
  const carriesOwnMessage = (value: Record<string, unknown>): boolean =>
    firstMessage(value['msg']) !== null || firstMessage(value['message']) !== null;

  // `messageBearing` is false only inside a conflict's field-keyed values: there
  // a scalar names the field to flag, and only a nested entry with its own
  // message is text. Validation mode passes true everywhere, so a `422` keeps
  // its own mapping unchanged.
  const assign = (key: string, value: unknown, messageBearing: boolean): void => {
    if (!messageBearing) {
      if (isRecord(value)) {
        if (carriesOwnMessage(value)) {
          const ownMessage = firstMessage(value);
          if (ownMessage !== null) {
            record(aliasFor(key), ownMessage);
          }
          return;
        }
        for (const [childKey, childValue] of Object.entries(value)) {
          assign(`${key}.${childKey}`, childValue, false);
        }
        return;
      }
      if (Array.isArray(value)) {
        for (const item of value) {
          assign(key, item, false);
        }
        return;
      }
      flag(aliasFor(key));
      return;
    }
    const message = firstMessage(value);
    if (message !== null) {
      record(aliasFor(key), message);
      return;
    }
    if (isRecord(value)) {
      for (const [childKey, childValue] of Object.entries(value)) {
        assign(`${key}.${childKey}`, childValue, true);
      }
      return;
    }
    if (Array.isArray(value)) {
      for (const item of value) {
        if (isRecord(item)) {
          for (const [childKey, childValue] of Object.entries(item)) {
            if (!ENTRY_METADATA_KEYS.has(childKey)) {
              assign(`${key}.${childKey}`, childValue, true);
            }
          }
        } else {
          assign(key, item, true);
        }
      }
    }
  };

  const visitEntry = (entry: unknown, messageBearing: boolean): void => {
    if (typeof entry === 'string') {
      if (entry.trim() !== '') {
        messages.push(entry);
      }
      return;
    }
    if (!isRecord(entry)) {
      return;
    }

    let key: string | null = null;
    const field = entry['field'];
    const loc = entry['loc'];
    if (typeof field === 'string') {
      key = field;
      // `Array.isArray` narrows the unknown to `any[]`, so the element type is
      // restored before an indexed read.
    } else if (Array.isArray(loc)) {
      const parts: readonly unknown[] = loc;
      for (let index = parts.length - 1; index >= 0; index -= 1) {
        const part = parts[index];
        if (typeof part === 'string') {
          key = part;
          break;
        }
      }
    } else if (typeof loc === 'string') {
      key = loc;
    }

    // An entry's `msg` is the server's sentence in either mode: even a conflict
    // may carry one, and it is never the operator's echoed value.
    const message = firstMessage(entry['msg']) ?? firstMessage(entry['message']);
    if (message !== null) {
      record(key === null ? null : aliasFor(key), message);
    }

    // A field-keyed entry with no `msg` still carries its child keys.
    for (const [entryKey, entryValue] of Object.entries(entry)) {
      if (ENTRY_METADATA_KEYS.has(entryKey)) {
        continue;
      }
      assign(key === null ? entryKey : `${key}.${entryKey}`, entryValue, messageBearing);
    }
  };

  const visit = (value: unknown, messageBearing: boolean): void => {
    if (value === null || value === undefined) {
      return;
    }
    if (typeof value === 'string') {
      if (value.trim() !== '') {
        messages.push(value);
      }
      return;
    }
    if (Array.isArray(value)) {
      for (const entry of value) {
        visitEntry(entry, messageBearing);
      }
      return;
    }
    if (!isRecord(value)) {
      return;
    }

    const wrappers = ['fields', 'errors', 'detail', 'details'];
    for (const wrapper of wrappers) {
      const wrapped = value[wrapper];
      if (wrapped !== undefined && wrapped !== null) {
        // `fields` and `errors` hold the server's sentences in either mode, so
        // even a conflict's details inside them are messages rather than values.
        const nestedBearing = messageBearing || wrapper === 'fields' || wrapper === 'errors';
        visit(wrapped, nestedBearing);
      }
    }
    for (const [key, entry] of Object.entries(value)) {
      if (!wrappers.includes(key)) {
        assign(key, entry, messageBearing);
      }
    }
  };

  visit(details, !conflict);
  return { fieldErrors, conflictFields, messages };
}

/**
 * The form-level sentence for a failure that is not field-scoped. A `429`
 * names the wait the server asked for, which is what makes the message
 * actionable instead of merely red.
 */
function describeFailure(error: ApiRequestError): string {
  const base = error.message.trim() === '' ? MESSAGE_SAVE_FAILED : error.message;
  if (error.status === 429) {
    const seconds = error.retryAfterSeconds;
    if (seconds === null) {
      return `${base} Try again shortly.`;
    }
    return `${base} Try again in ${seconds} ${seconds === 1 ? 'second' : 'seconds'}.`;
  }
  return base;
}

/** Joins sentences, dropping empties and repeats so a detail is shown once. */
function joinMessages(parts: readonly string[]): string {
  const unique: string[] = [];
  for (const part of parts) {
    const trimmed = part.trim();
    if (trimmed === '' || unique.includes(trimmed)) {
      continue;
    }
    unique.push(trimmed);
  }
  return unique.join(' ');
}


/* ============================================================================
 * Styles — theme.ts tokens only (plan 0.6.5)
 * ========================================================================== */

/**
 * The narrowest a field column may be before the form drops to one column:
 * three `space[8]` steps (192 px), the same token arithmetic `Modal` uses for
 * its width, so the dialog is two columns at its desktop width (528 px of
 * content, 1280×900 viewport) and one column when the dialog narrows to a
 * phone width (279 px at 375 px).
 */
const FORM_COLUMN_MIN = `calc(${space[8]} * 3)`;

/**
 * The field grid. A single stack of every field is taller than the dialog's
 * maximum height at 1280×900, which clipped the Enabled select and pushed
 * Cancel and Save rule below the fold; two columns with the tighter `space[3]`
 * gap keep the whole form — the create shape and the longest edit shape, which
 * adds recipients and a target — and its footer inside the viewport, and
 * `auto-fit` collapses the grid to one column when the dialog narrows. The
 * `min(…, 100%)` floor is what keeps that single column inside a surface
 * narrower than the minimum itself, so the form never scrolls sideways. Every
 * gap is a `theme.ts` spacing token (plan 0.6.3, 0.6.5).
 */
const formStyle: CSSProperties = {
  display: 'grid',
  gridTemplateColumns: `repeat(auto-fit, minmax(min(${FORM_COLUMN_MIN}, 100%), 1fr))`,
  gap: space[3],
  minWidth: 0,
};

/**
 * A row that spans every column: the rule's name is one wide value, and a
 * form-level failure speaks for the whole form. The wrapper is what carries the
 * span, because `Field` and `StateMessage` take no style. Only these two span:
 * every other control takes one column, so no row is left half empty and the
 * richest edit form — one that shows both recipients and a target — still fits
 * inside the dialog's maximum height.
 */
const fullRowStyle: CSSProperties = {
  gridColumn: '1 / -1',
  minWidth: 0,
};

/**
 * The unit is a read-only fact about the metric, so it is a description row
 * rather than a control. It takes one column beside the Threshold field it
 * describes and sits on that control's baseline (`alignSelf: 'end'`), so it
 * reads as the threshold's unit rather than as a caption between rows.
 */
const unitRowStyle: CSSProperties = {
  display: 'flex',
  alignItems: 'baseline',
  alignSelf: 'end',
  gap: space[2],
  margin: 0,
};

const unitLabelStyle: CSSProperties = {
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.tight,
};

const unitValueStyle: CSSProperties = {
  margin: 0,
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
};

/* ============================================================================
 * RuleEditor
 * ========================================================================== */

export interface RuleEditorProps {
  /** Whether the dialog is in the document. While false nothing renders. */
  open: boolean;
  /** The rule to edit; `null` or omitted opens the dialog in create mode. */
  rule?: AlertRule | null;
  /** Dismissal: Cancel, Escape and a completed save all call it. */
  onClose: () => void;
  /** Called with the rule the server saved, before `onClose`. */
  onSaved?: (rule: AlertRule) => void;
}

/**
 * The rule editor dialog: create when `rule` is absent, edit when it is given.
 * Mounted inside the page's admin role gate (plan 0.7.3), so it renders no role
 * check of its own.
 */
export function RuleEditor({ open, rule, onClose, onSaved }: RuleEditorProps): ReactElement | null {
  if (!open) {
    return null;
  }
  // Keying the dialog on the edited rule is what gives the form a fresh draft
  // per opening and per rule without a state-syncing effect: the dialog
  // unmounts when the page closes it, and the key remounts it when the page
  // switches from one rule to another without closing.
  return (
    <RuleEditorDialog
      key={rule?.id ?? 'new'}
      rule={rule ?? null}
      onClose={onClose}
      onSaved={onSaved}
    />
  );
}

interface RuleEditorDialogProps {
  readonly rule: AlertRule | null;
  readonly onClose: () => void;
  readonly onSaved?: ((rule: AlertRule) => void) | undefined;
}

function RuleEditorDialog({ rule, onClose, onSaved }: RuleEditorDialogProps): ReactElement {
  const formId = useId();
  const idPrefix = useId();

  const createRule = useCreateAlertRule();
  const updateRule = useUpdateAlertRule();
  const pending = createRule.isPending || updateRule.isPending;

  const [draft, setDraft] = useState<Draft>(() => initialDraft(rule));
  const [errors, setErrors] = useState<FieldErrors>({});
  const [formError, setFormError] = useState<string | null>(null);

  const definition = METRIC_DEFINITIONS[draft.metric];

  // Explicit per-field ids let the dialog move focus to the first invalid
  // control without a ref per field, and stay unique per dialog instance in
  // case two ever render in one document.
  const controlId = (field: FieldKey): string => `${idPrefix}-${field}`;

  /** Drops the errors of the fields this change has answered, leaving the rest. */
  const clearErrors = (fields: readonly FieldKey[]): void => {
    setErrors((current) => {
      if (!fields.some((field) => current[field] !== undefined)) {
        return current;
      }
      const next: FieldErrors = {};
      for (const field of FIELD_ORDER) {
        const message = current[field];
        if (message !== undefined && !fields.includes(field)) {
          next[field] = message;
        }
      }
      return next;
    });
  };

  // A change edits the draft only. A form-level message describes the last
  // attempt, so it stays until the next one; a field message the operator has
  // just answered disappears as they type.
  const changeDraft = (patch: Partial<Draft>, clears: readonly FieldKey[]): void => {
    setDraft((current) => ({ ...current, ...patch }));
    clearErrors(clears);
  };

  const focusFirstError = (nextErrors: FieldErrors): void => {
    for (const field of FIELD_ORDER) {
      if (nextErrors[field] === undefined) {
        continue;
      }
      const element = document.getElementById(controlId(field));
      if (element !== null) {
        element.focus();
        return;
      }
    }
  };

  /**
   * Turns a rejected save into what the operator sees. The server's validation
   * is the authority (plan 0.7.2), so a `422` — and a `409` whose details name a
   * field — lands on the control that owns that field; anything unattributable
   * is shown at the top of the dialog. A `409` names the field by the value that
   * collided rather than by a sentence, so it flags that field and shows the
   * envelope's own `message` on it — the operator's input is never repeated as
   * the reason it was refused. The dialog stays open with the draft intact
   * whatever the failure was.
   */
  const applyFailure = (error: unknown): void => {
    if (!(error instanceof ApiRequestError)) {
      setErrors({});
      setFormError(MESSAGE_SAVE_UNKNOWN);
      return;
    }

    if (error.status === 422 || error.status === 409) {
      const conflict = error.status === 409;
      const mapped = mapValidationDetails(error.details, conflict ? 'conflict' : 'validation');
      const fieldErrors: FieldErrors = { ...mapped.fieldErrors };
      if (conflict) {
        // The envelope's sentence is the reason; it goes on each field the
        // conflict named, and at the form level when no field was named.
        const conflictMessage = error.message.trim() === '' ? MESSAGE_SAVE_FAILED : error.message;
        for (const field of mapped.conflictFields) {
          if (fieldErrors[field] === undefined) {
            fieldErrors[field] = conflictMessage;
          }
        }
      }
      const shown: FieldErrors = {};
      const leftover: string[] = [...mapped.messages];
      for (const field of FIELD_ORDER) {
        const message = fieldErrors[field];
        if (message === undefined) {
          continue;
        }
        if (isFieldVisible(field, draft)) {
          shown[field] = message;
        } else {
          // The control is hidden for this draft, so the message would render
          // nowhere; carrying it to the form level keeps it on screen rather
          // than dropping the server's words.
          leftover.push(`${FIELD_LABELS[field]}: ${message}`);
        }
      }
      if (Object.keys(shown).length > 0) {
        setErrors(shown);
        setFormError(leftover.length === 0 ? null : joinMessages(leftover));
        focusFirstError(shown);
        return;
      }
      const sentence = joinMessages([error.message, ...leftover]);
      setErrors({});
      setFormError(sentence === '' ? MESSAGE_SAVE_FAILED : sentence);
      return;
    }

    setErrors({});
    setFormError(describeFailure(error));
  };

  const save = async (payload: AlertRuleCreateRequest): Promise<void> => {
    try {
      // Every field of the create shape is optional on the update shape, so the
      // validated payload is the patch: one builder, one validation pass, and no
      // second place a field could be left out of.
      const patch: AlertRuleUpdateRequest = payload;
      const saved =
        rule === null
          ? await createRule.mutateAsync(payload)
          : await updateRule.mutateAsync({ ruleId: rule.id, patch });
      // The mutation invalidates the rules and alerts queries itself; the cache
      // is never patched by hand (plan 0.14.1).
      onSaved?.(saved.rule);
      onClose();
    } catch (error) {
      applyFailure(error);
    }
  };

  const handleSubmit = (event: FormEvent<HTMLFormElement>): void => {
    event.preventDefault();
    if (pending) {
      return;
    }
    const { errors: nextErrors, payload } = buildSubmission(draft);
    if (payload === null) {
      // The client pass failed: the fields carry their messages, focus is on
      // the first invalid control and no request is issued.
      setErrors(nextErrors);
      setFormError(null);
      focusFirstError(nextErrors);
      return;
    }
    setErrors({});
    setFormError(null);
    void save(payload);
  };

  const handleMetricChange = (event: ChangeEvent<HTMLSelectElement>): void => {
    const metric = parseMetric(event.target.value);
    if (metric === null) {
      return;
    }
    // The metric decides the unit, the threshold bound and the comparison that
    // makes sense for it: the presence flag compares `absent`, every other
    // metric compares against a threshold.
    changeDraft(
      { metric, comparison: METRIC_DEFINITIONS[metric].defaultComparison },
      ['metric', 'comparison', 'threshold', 'target'],
    );
  };

  const handleComparisonChange = (event: ChangeEvent<HTMLSelectElement>): void => {
    const comparison = parseOption(COMPARISON_OPTIONS, event.target.value);
    if (comparison !== null) {
      changeDraft({ comparison }, ['comparison', 'threshold', 'target']);
    }
  };

  const handleSeverityChange = (event: ChangeEvent<HTMLSelectElement>): void => {
    const severity = parseOption(SEVERITY_OPTIONS, event.target.value);
    if (severity !== null) {
      changeDraft({ severity }, ['severity']);
    }
  };

  const handleChannelsChange = (event: ChangeEvent<HTMLSelectElement>): void => {
    const channels = parseOption(CHANNEL_OPTIONS, event.target.value);
    if (channels !== null) {
      changeDraft({ channels }, ['channels', 'recipients']);
    }
  };

  const handleEnabledChange = (event: ChangeEvent<HTMLSelectElement>): void => {
    const enabled = parseOption(ENABLED_OPTIONS, event.target.value);
    if (enabled !== null) {
      changeDraft({ enabled }, ['enabled']);
    }
  };

  const showThreshold = draft.comparison !== 'absent';
  const showRecipients = selectionHasEmail(draft.channels);
  const showTarget = showsTarget(draft);
  const unitDisplay = definition.unit === '' ? 'not applicable' : definition.unit;

  const footer = (
    <>
      <Button variant="secondary" onClick={onClose}>
        Cancel
      </Button>
      <Button variant="primary" type="submit" form={formId} loading={pending}>
        Save rule
      </Button>
    </>
  );

  return (
    <Modal
      open
      title={rule === null ? 'Create alert rule' : 'Edit alert rule'}
      onClose={onClose}
      footer={footer}
    >
      {/*
        `noValidate` keeps this form's own validation the one that runs: the
        controls still carry the native `required` attribute the `Field`
        primitive sets, but the browser neither blocks the submit with a native
        tooltip nor replaces the message this form renders beside the control.
        Enter in a text field still submits, because it is a real form.
      */}
      <form id={formId} onSubmit={handleSubmit} noValidate style={formStyle}>
        {formError === null ? null : (
          <div style={fullRowStyle}>
            <StateMessage kind="error" message={formError} />
          </div>
        )}

        <div style={fullRowStyle}>
          <Field label="Name" htmlFor={controlId('name')} error={errors.name} required>
            <TextInput
              id={controlId('name')}
              name="name"
              value={draft.name}
              onChange={(event) => changeDraft({ name: event.target.value }, ['name'])}
              autoComplete="off"
              maxLength={NAME_MAX_LENGTH}
            />
          </Field>
        </div>

        <Field label="Metric" htmlFor={controlId('metric')} error={errors.metric} required>
          <Select
            id={controlId('metric')}
            name="metric"
            value={draft.metric}
            onChange={handleMetricChange}
          >
            {METRIC_ORDER.map((metric) => (
              <option key={metric} value={metric}>
                {METRIC_DEFINITIONS[metric].label}
              </option>
            ))}
          </Select>
        </Field>

        <Field
          label="Comparison"
          htmlFor={controlId('comparison')}
          error={errors.comparison}
          required
        >
          <Select
            id={controlId('comparison')}
            name="comparison"
            value={draft.comparison}
            onChange={handleComparisonChange}
          >
            {COMPARISON_OPTIONS.map((option) => (
              <option key={option.value} value={option.value}>
                {option.label}
              </option>
            ))}
          </Select>
        </Field>

        {showThreshold ? (
          <Field
            label="Threshold"
            htmlFor={controlId('threshold')}
            error={errors.threshold}
            required
          >
            <TextInput
              id={controlId('threshold')}
              name="threshold"
              type="number"
              inputMode="decimal"
              step="any"
              min={definition.bound === 'percent' ? MIN_PERCENT : 0}
              max={definition.bound === 'percent' ? MAX_PERCENT : undefined}
              value={draft.threshold}
              onChange={(event) => changeDraft({ threshold: event.target.value }, ['threshold'])}
              autoComplete="off"
            />
          </Field>
        ) : null}

        {/*
          The unit is read-only text, not a control: it follows the metric, and
          a free choice would let a percent threshold be compared against bytes.
        */}
        <dl style={unitRowStyle}>
          <dt style={unitLabelStyle}>Unit</dt>
          <dd style={unitValueStyle}>{unitDisplay}</dd>
        </dl>

        <Field
          label="Consecutive breaches"
          htmlFor={controlId('consecutive_breaches')}
          hint="Consecutive breaching reports before the rule fires."
          error={errors.consecutive_breaches}
          required
        >
          <TextInput
            id={controlId('consecutive_breaches')}
            name="consecutive_breaches"
            type="number"
            inputMode="numeric"
            step={1}
            min={MIN_BREACHES}
            max={MAX_BREACHES}
            value={draft.consecutiveBreaches}
            onChange={(event) =>
              changeDraft({ consecutiveBreaches: event.target.value }, ['consecutive_breaches'])
            }
            autoComplete="off"
          />
        </Field>

        <Field label="Severity" htmlFor={controlId('severity')} error={errors.severity} required>
          <Select
            id={controlId('severity')}
            name="severity"
            value={draft.severity}
            onChange={handleSeverityChange}
          >
            {SEVERITY_OPTIONS.map((option) => (
              <option key={option.value} value={option.value}>
                {option.label}
              </option>
            ))}
          </Select>
        </Field>

        <Field
          label="Channels"
          htmlFor={controlId('channels')}
          hint="Where a firing alert is delivered. A rule with no channel notifies nobody."
          error={errors.channels}
          required
        >
          <Select
            id={controlId('channels')}
            name="channels"
            value={draft.channels}
            onChange={handleChannelsChange}
          >
            {CHANNEL_OPTIONS.map((option) => (
              <option key={option.value} value={option.value}>
                {option.label}
              </option>
            ))}
          </Select>
        </Field>

        {showRecipients ? (
          <Field
            label="Recipients"
            htmlFor={controlId('recipients')}
            hint="Separate addresses with commas, spaces or new lines."
            error={errors.recipients}
            required
          >
            <TextArea
              id={controlId('recipients')}
              name="recipients"
              rows={3}
              value={draft.recipients}
              onChange={(event) => changeDraft({ recipients: event.target.value }, ['recipients'])}
              autoComplete="off"
            />
          </Field>
        ) : null}

        <Field
          label="Repeat interval"
          htmlFor={controlId('repeat_interval_seconds')}
          hint="How long before a still-firing alert notifies again."
          error={errors.repeat_interval_seconds}
          required
        >
          <TextInput
            id={controlId('repeat_interval_seconds')}
            name="repeat_interval_seconds"
            type="number"
            inputMode="numeric"
            step={1}
            min={MIN_REPEAT_SECONDS}
            max={MAX_REPEAT_SECONDS}
            value={draft.repeatInterval}
            onChange={(event) =>
              changeDraft({ repeatInterval: event.target.value }, ['repeat_interval_seconds'])
            }
            autoComplete="off"
          />
        </Field>

        {showTarget ? (
          <Field
            label="Target"
            htmlFor={controlId('target')}
            hint={
              draft.comparison === 'absent'
                ? 'Process name or systemd unit, e.g. nginx or nginx.service'
                : 'A threshold rule normally carries no target; clear this to remove the stored one.'
            }
            error={errors.target}
            required={draft.comparison === 'absent'}
          >
            <TextInput
              id={controlId('target')}
              name="target"
              value={draft.target}
              onChange={(event) => changeDraft({ target: event.target.value }, ['target'])}
              autoComplete="off"
              maxLength={TARGET_MAX_LENGTH}
            />
          </Field>
        ) : null}

        <Field label="Enabled" htmlFor={controlId('enabled')} error={errors.enabled} required>
          <Select
            id={controlId('enabled')}
            name="enabled"
            value={draft.enabled}
            onChange={handleEnabledChange}
          >
            {ENABLED_OPTIONS.map((option) => (
              <option key={option.value} value={option.value}>
                {option.label}
              </option>
            ))}
          </Select>
        </Field>
      </form>
    </Modal>
  );
}

