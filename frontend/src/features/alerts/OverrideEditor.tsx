/**
 * OverrideEditor — the per-host override dialog for one alert rule
 * (plan 0.7.5 "override per host", plan 0.7.3
 * `PUT /alert-rules/{id}/overrides/{host_id}`, plan 0.7.2 nullable override
 * columns, plan 0.4.6 override semantics).
 *
 * An override row replaces `threshold`, `consecutive_breaches`, `target` or
 * `enabled` for one host; with no row the global rule applies. Every column is
 * nullable, so an **empty control means inherit** — never zero. A threshold of
 * `0` on a `gt` rule fires always, which is why an empty input submits `null`
 * and a typed `0` submits `0`: the two are different instructions to the
 * evaluator.
 *
 * The `target` field is editable for every rule, not only an `absent` one: the
 * API accepts a target on any rule and the evaluator applies an override's
 * target whatever the metric (plan 0.7.2, 0.7.3), so a target already stored on
 * a threshold rule or its override is shown in the field and in the effective
 * preview, and saved back unchanged rather than erased. Empty still means
 * inherit (`null`).
 *
 * The dialog owns its `Modal` and repeats no role check: `AlertsPage` mounts it
 * inside the admin gate plan 0.7.3 sets for override writes. It never calls
 * `useHosts()` — the screen passes the fleet list from its single query (plan
 * 0.14.1).
 *
 * Saving goes through `useUpsertAlertRuleOverride()` from `api/queries.ts`,
 * whose real variables shape is `{ ruleId, hostId, override }` rather than the
 * `{ ruleId, hostId, body }` the file plan assumed; the hook is the
 * `PUT /alert-rules/{id}/overrides/{host_id}` upsert on `(rule_id, host_id)`.
 * There is no DELETE for an override in plan 0.7.3, so "back to inherit" is a
 * `PUT` with every field `null` and the dialog says so.
 *
 * Nothing here writes to `alert_rule_state` or opens an instance (plan 0.4.6):
 * an override only changes the values the evaluator compares for that host.
 * Every colour, length and font comes from `theme.ts` (plan 0.6.5), and the
 * form controls are the `Field` / `TextInput` / `Select` primitives.
 */
import { useId, useState } from 'react';
import type {
  ChangeEvent,
  CSSProperties,
  FormEvent,
  ReactElement,
  ReactNode,
} from 'react';

import type { ApiRequestError } from '../../api/client';
import { useUpsertAlertRuleOverride } from '../../api/queries';
import type {
  AlertMetric,
  AlertRule,
  AlertRuleOverride,
  AlertRuleOverridePutRequest,
  AlertRuleWithOverrides,
} from '../../api/types';
import { Button } from '../../components/ui/Button';
import { Field, Select, TextInput } from '../../components/ui/Field';
import { Modal } from '../../components/ui/Modal';
import { StateMessage } from '../../components/ui/StateMessage';
import {
  borderWidth,
  colors,
  fonts,
  fontSizes,
  lineHeight,
  radii,
  space,
  spacePx,
} from '../../theme';

/* ============================================================================
 * Types
 * ========================================================================== */

/** Props of {@link OverrideEditor}. */
export interface OverrideEditorProps {
  /** Whether the dialog is open. While false the component renders nothing. */
  open: boolean;
  /** The rule and its existing per-host overrides; `null` until the screen holds one. */
  ruleWithOverrides: AlertRuleWithOverrides | null;
  /** Fleet list supplied by the screen from its single `useHosts()` query. */
  hosts: { id: string; name: string }[];
  /** Host preselected when the dialog opens. */
  initialHostId?: string | null;
  /** Dismissal: Cancel, Escape, a scrim click and a successful save all call it. */
  onClose: () => void;
  /** Receives a ready-to-show sentence once the override is saved. */
  onSaved?: (message: string) => void;
}

/** One host option as the props carry it. */
type HostOption = OverrideEditorProps['hosts'][number];

/** The override columns the form edits, named as the API names them. */
type OverrideField = 'host_id' | 'threshold' | 'consecutive_breaches' | 'target' | 'enabled';

/** Per-field validation messages, client-side or mapped from the server. */
type FieldErrors = Partial<Record<OverrideField, string>>;

/** The tri-state a nullable `enabled` column needs. */
type EnabledChoice = 'inherit' | 'enabled' | 'disabled';

/** Raw input text per overridable field; the empty string means inherit. */
interface DraftState {
  readonly threshold: string;
  readonly consecutiveBreaches: string;
  readonly target: string;
  readonly enabled: EnabledChoice;
}

/** Bounds an override `threshold` is held to, plus the unit shown beside it. */
interface ThresholdBounds {
  readonly min: number;
  readonly max: number | null;
  readonly unit: string;
}

/** Outcome of parsing one numeric input: the value, or why it was refused. */
interface ParsedNumber {
  readonly value: number | null;
  readonly error: string | null;
}

/** The PUT body plus any field errors that keep it from being sent. */
interface OverrideRequestBuild {
  readonly body: AlertRuleOverridePutRequest | null;
  readonly fieldErrors: FieldErrors;
}

/** Field and form messages resolved from one failed request. */
interface ServerErrorMapping {
  readonly fieldErrors: FieldErrors;
  readonly formError: string | null;
}

/* ============================================================================
 * Constants
 * ========================================================================== */

/** Every field empty: the state that restores the global rule for a host. */
const EMPTY_DRAFT: DraftState = {
  threshold: '',
  consecutiveBreaches: '',
  target: '',
  enabled: 'inherit',
};

/** Metrics whose threshold is a percentage, held to 0–100 (plan 0.7.2). */
const PERCENT_METRICS: readonly AlertMetric[] = [
  'cpu.usage_total',
  'mem.used_percent',
  'disk.used_percent',
];

/** Consecutive-breach bounds the rule editor and the server both hold (plan 0.7.2). */
const BREACH_MIN = 1;
const BREACH_MAX = 10;

/** Sentence shown when a rejected request carries no readable message at all. */
const FALLBACK_ERROR_MESSAGE = 'The override could not be saved.';

/** Depth guard for walking nested `details` payloads. */
const MAX_DETAIL_DEPTH = 4;

/** One sentence stating what an override is and how it is removed. */
const INTRO_TEXT =
  "An override replaces this rule's values for one host and changes only what the evaluator " +
  'compares for it — an override never opens an alert by itself. Clearing every field and ' +
  'saving restores the global rule for this host; there is no separate remove.';

/* ============================================================================
 * Draft conversion — override row to inputs, inputs back to a payload
 * ========================================================================== */

function numberToInput(value: number | null | undefined): string {
  return value === null || value === undefined ? '' : String(value);
}

function textToInput(value: string | null | undefined): string {
  return value === null || value === undefined ? '' : value;
}

function enabledToChoice(value: boolean | null | undefined): EnabledChoice {
  if (value === true) {
    return 'enabled';
  }
  if (value === false) {
    return 'disabled';
  }
  return 'inherit';
}

function enabledToValue(choice: EnabledChoice): boolean | null {
  if (choice === 'enabled') {
    return true;
  }
  if (choice === 'disabled') {
    return false;
  }
  return null;
}

function toEnabledChoice(value: string): EnabledChoice {
  if (value === 'enabled' || value === 'disabled') {
    return value;
  }
  return 'inherit';
}

/** Prefills the form from a host's override row, or from "all inherit" when it has none. */
function draftFromOverride(override: AlertRuleOverride | undefined): DraftState {
  if (override === undefined) {
    return { ...EMPTY_DRAFT };
  }
  return {
    threshold: numberToInput(override.threshold),
    consecutiveBreaches: numberToInput(override.consecutive_breaches),
    target: textToInput(override.target),
    enabled: enabledToChoice(override.enabled),
  };
}

function findOverride(
  overrides: readonly AlertRuleOverride[],
  hostId: string,
): AlertRuleOverride | undefined {
  return overrides.find((override) => override.host_id === hostId);
}

function pickInitialHost(
  hosts: readonly HostOption[],
  initialHostId: string | null,
): HostOption | undefined {
  if (initialHostId !== null) {
    const requested = hosts.find((host) => host.id === initialHostId);
    if (requested !== undefined) {
      return requested;
    }
  }
  return hosts[0];
}

/* ============================================================================
 * Formatting — the global value shown beside each field, and the preview
 * ========================================================================== */

function formatThreshold(threshold: number | null, unit: string): string {
  if (threshold === null) {
    return 'none';
  }
  const trimmedUnit = unit.trim();
  return trimmedUnit === '' ? String(threshold) : `${threshold} ${trimmedUnit}`;
}

function formatBreaches(count: number): string {
  return `${count} ${count === 1 ? 'breach' : 'breaches'}`;
}

function formatTarget(target: string): string {
  const trimmed = target.trim();
  return trimmed === '' ? 'none' : trimmed;
}

function formatEnabled(enabled: boolean): string {
  return enabled ? 'enabled' : 'disabled';
}

/** Percent metrics run 0–100; byte metrics are zero or greater (plan 0.7.2). */
function thresholdBounds(rule: AlertRule): ThresholdBounds {
  const unit = rule.unit.trim();
  if (unit === '%' || PERCENT_METRICS.includes(rule.metric)) {
    return { min: 0, max: 100, unit: '%' };
  }
  return { min: 0, max: null, unit };
}

function thresholdHint(bounds: ThresholdBounds): string {
  if (bounds.max === null) {
    return 'Empty inherits the rule; a value must be 0 or greater.';
  }
  return `Empty inherits the rule; accepted range ${bounds.min}–${bounds.max}.`;
}

function rangeMessage(bounds: ThresholdBounds): string {
  return bounds.max === null
    ? 'Threshold must be 0 or greater.'
    : `Threshold must be between ${bounds.min} and ${bounds.max}.`;
}

/* ============================================================================
 * Local validation — runs before any request is issued
 * ========================================================================== */

/**
 * Parses the threshold input. An empty string is inherit (`null`); `"0"` is a
 * real threshold of zero and stays distinguishable from it.
 */
function parseThreshold(raw: string, rule: AlertRule): ParsedNumber {
  const text = raw.trim();
  if (text === '') {
    return { value: null, error: null };
  }
  const value = Number(text);
  if (!Number.isFinite(value)) {
    return { value: null, error: 'Threshold must be a number, or empty to inherit the rule.' };
  }
  const bounds = thresholdBounds(rule);
  if (value < bounds.min || (bounds.max !== null && value > bounds.max)) {
    return { value: null, error: rangeMessage(bounds) };
  }
  return { value, error: null };
}

/** Parses the consecutive-breach input: empty is inherit, otherwise a whole number 1–10. */
function parseBreaches(raw: string): ParsedNumber {
  const text = raw.trim();
  if (text === '') {
    return { value: null, error: null };
  }
  const value = Number(text);
  if (!Number.isFinite(value) || !Number.isInteger(value)) {
    return {
      value: null,
      error: 'Consecutive breaches must be a whole number, or empty to inherit.',
    };
  }
  if (value < BREACH_MIN || value > BREACH_MAX) {
    return {
      value: null,
      error: `Consecutive breaches must be between ${BREACH_MIN} and ${BREACH_MAX}.`,
    };
  }
  return { value, error: null };
}

/**
 * Builds the PUT body from the draft, refusing locally when a value is out of
 * bounds so an invalid override never reaches the network. The body carries
 * exactly the four override columns; `null` means inherit.
 */
function buildOverrideRequest(rule: AlertRule, draft: DraftState): OverrideRequestBuild {
  const fieldErrors: FieldErrors = {};
  const threshold = parseThreshold(draft.threshold, rule);
  if (threshold.error !== null) {
    fieldErrors.threshold = threshold.error;
  }
  const breaches = parseBreaches(draft.consecutiveBreaches);
  if (breaches.error !== null) {
    fieldErrors.consecutive_breaches = breaches.error;
  }
  if (Object.keys(fieldErrors).length > 0) {
    return { body: null, fieldErrors };
  }
  const body: AlertRuleOverridePutRequest = {
    threshold: threshold.value,
    consecutive_breaches: breaches.value,
    // The API accepts a target on any rule (plan 0.7.2, 0.7.3), so the target
    // the operator sees is always sent back: a stored target on a threshold
    // rule is preserved rather than erased, and a whitespace-only entry is
    // inherit (`null`) rather than a name.
    target: trimToNonEmpty(draft.target),
    enabled: enabledToValue(draft.enabled),
  };
  return { body, fieldErrors };
}

/**
 * The one-line effective preview: the draft resolved over the global rule
 * (`override.field ?? rule.field`), so "empty means inherit" is unambiguous
 * before the operator saves.
 *
 * An `absent` rule compares presence, so its target leads and no threshold is
 * shown. A threshold rule leads with its threshold and names the target
 * whenever one is in effect: the API accepts and applies a target whatever the
 * metric (plan 0.7.2, 0.7.3), so a rule or override target already stored is
 * in force for this host and is shown. With no target in effect the line is
 * threshold, breaches and enabled only, as before.
 */
function buildEffectiveSummary(rule: AlertRule, draft: DraftState): string {
  const bounds = thresholdBounds(rule);
  const threshold = parseThreshold(draft.threshold, rule);
  const breaches = parseBreaches(draft.consecutiveBreaches);

  const effectiveThreshold = threshold.value === null ? rule.threshold : threshold.value;
  const effectiveBreaches = breaches.value === null ? rule.consecutive_breaches : breaches.value;
  const effectiveTarget = trimToNonEmpty(draft.target) ?? rule.target;
  const effectiveEnabled =
    draft.enabled === 'inherit' ? rule.enabled : draft.enabled === 'enabled';

  const parts: string[] = [];
  if (rule.comparison === 'absent') {
    parts.push(`target ${formatTarget(effectiveTarget)}`);
  } else {
    parts.push(`threshold ${formatThreshold(effectiveThreshold, bounds.unit)}`);
    if (trimToNonEmpty(effectiveTarget) !== null) {
      parts.push(`target ${formatTarget(effectiveTarget)}`);
    }
  }
  parts.push(
    `${effectiveBreaches} consecutive ${effectiveBreaches === 1 ? 'breach' : 'breaches'}`,
  );
  parts.push(effectiveEnabled ? 'enabled' : 'disabled');
  return parts.join(', ');
}

/* ============================================================================
 * Server error mapping — the server stays the authority, its message never dropped
 * ========================================================================== */

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/** `Array.isArray` widens its argument to `any[]`; this keeps later reads `unknown`. */
function asUnknownArray(value: unknown): unknown[] | null {
  return Array.isArray(value) ? (value as unknown[]) : null;
}

function trimToNonEmpty(text: string): string | null {
  const trimmed = text.trim();
  return trimmed === '' ? null : trimmed;
}

/** Maps a server field key onto the form field it belongs to. */
function overrideFieldOf(key: string): OverrideField | null {
  switch (key) {
    case 'host_id':
    case 'hostId':
      return 'host_id';
    case 'threshold':
      return 'threshold';
    case 'consecutive_breaches':
    case 'consecutiveBreaches':
      return 'consecutive_breaches';
    case 'target':
      return 'target';
    case 'enabled':
      return 'enabled';
    default:
      return null;
  }
}

function messagesOf(value: unknown): string[] {
  const list = asUnknownArray(value);
  if (list !== null) {
    const messages: string[] = [];
    for (const item of list) {
      for (const message of messagesOf(item)) {
        messages.push(message);
      }
    }
    return messages;
  }
  if (typeof value === 'string') {
    const message = trimToNonEmpty(value);
    return message === null ? [] : [message];
  }
  return [];
}

/** One message resolved from a FastAPI validation entry. */
interface IssueMessage {
  readonly field: OverrideField | null;
  readonly message: string;
}

/** FastAPI's validation shape: `[{ loc: ['body', 'threshold'], msg }, ...]`. */
function issuesOf(value: unknown): IssueMessage[] {
  const list = asUnknownArray(value);
  if (list === null) {
    return [];
  }
  const issues: IssueMessage[] = [];
  for (const item of list) {
    if (!isRecord(item)) {
      continue;
    }
    const rawMessage = item['msg'];
    const message = typeof rawMessage === 'string' ? trimToNonEmpty(rawMessage) : null;
    if (message === null) {
      continue;
    }
    const loc = asUnknownArray(item['loc']) ?? [];
    let field: OverrideField | null = null;
    for (let index = loc.length - 1; index >= 0; index -= 1) {
      const segment = loc[index];
      if (typeof segment !== 'string') {
        continue;
      }
      const resolved = overrideFieldOf(segment);
      if (resolved !== null) {
        field = resolved;
        break;
      }
    }
    issues.push({ field, message });
  }
  return issues;
}

/**
 * Maps one rejected request onto field errors and a form-level message.
 *
 * Handles the shapes `ApiRequestError.details` can carry: a
 * `Record<string, string | string[]>`, FastAPI's `{ loc, msg }[]`, either of
 * those nested under `fields`, `errors` or `detail`, and a bare string. `null`
 * details, or a payload that names no field, leaves the error's own message at
 * form level — the server's text is never dropped.
 */
function mapServerErrors(error: ApiRequestError): ServerErrorMapping {
  const fieldErrors: FieldErrors = {};
  const formMessages: string[] = [];

  const record = (field: OverrideField | null, rawMessage: string): void => {
    const message = trimToNonEmpty(rawMessage);
    if (message === null) {
      return;
    }
    if (field === null) {
      formMessages.push(message);
      return;
    }
    const existing = fieldErrors[field];
    fieldErrors[field] = existing === undefined ? message : `${existing} ${message}`;
  };

  const recordIssues = (issues: readonly IssueMessage[], fallbackField: OverrideField | null): void => {
    for (const issue of issues) {
      record(issue.field ?? fallbackField, issue.message);
    }
  };

  const recordValue = (key: string | null, value: unknown, depth: number): void => {
    const issues = issuesOf(value);
    if (issues.length > 0) {
      recordIssues(issues, key === null ? null : overrideFieldOf(key));
      return;
    }
    if (isRecord(value) && depth < MAX_DETAIL_DEPTH) {
      for (const [childKey, childValue] of Object.entries(value)) {
        recordValue(childKey, childValue, depth + 1);
      }
      return;
    }
    const field = key === null ? null : overrideFieldOf(key);
    for (const message of messagesOf(value)) {
      record(field, message);
    }
  };

  const details: unknown = error.details;
  if (typeof details === 'string') {
    record(null, details);
  } else if (details !== null) {
    recordValue(null, details, 0);
  }

  if (Object.keys(fieldErrors).length === 0 && formMessages.length === 0) {
    formMessages.push(trimToNonEmpty(error.message) ?? FALLBACK_ERROR_MESSAGE);
  }

  return {
    fieldErrors,
    formError: formMessages.length === 0 ? null : formMessages.join(' '),
  };
}

/* ============================================================================
 * Styles — theme.ts tokens only (plan 0.6.5)
 * ========================================================================== */

const styles = {
  form: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[4],
    minWidth: 0,
  },
  intro: {
    margin: 0,
    color: colors.textMuted,
    fontFamily: fonts.body,
    fontSize: fontSizes.xs,
    lineHeight: lineHeight.normal,
    overflowWrap: 'break-word',
  },
  fieldRow: {
    display: 'grid',
    gridTemplateColumns: 'minmax(0, 1fr) auto',
    alignItems: 'start',
    columnGap: space[4],
    minWidth: 0,
  },
  fieldCell: {
    minWidth: 0,
  },
  /**
   * The global rule's value, rendered beside its field. `space[6]` drops the
   * field column's own label header — the label line plus its `space[1]` gap —
   * so this text sits on the control's line rather than the label's.
   */
  globalValue: {
    margin: 0,
    paddingBlockStart: space[6],
    maxInlineSize: spacePx[8] * 3,
    textAlign: 'end',
    color: colors.textMuted,
    fontFamily: fonts.body,
    fontSize: fontSizes.xs,
    lineHeight: lineHeight.tight,
    overflowWrap: 'break-word',
  },
  effective: {
    margin: 0,
    paddingBlock: space[3],
    paddingInline: space[3],
    backgroundColor: colors.control,
    border: `${borderWidth} solid ${colors.border}`,
    borderRadius: radii.sm,
    color: colors.text,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
    overflowWrap: 'break-word',
  },
} as const satisfies Record<string, CSSProperties>;

/* ============================================================================
 * Field row — one field with the global rule's value beside it
 * ========================================================================== */

/**
 * Lays one `Field` out with the global rule's value rendered beside it as
 * static text. Seeing the global value next to the control is what makes the
 * effect of an override — and of an empty (inheriting) field — legible before
 * saving (plan 0.7.5 "effective thresholds per host").
 */
function OverrideFieldRow({
  globalText,
  children,
}: {
  globalText: string;
  children: ReactNode;
}): ReactElement {
  return (
    <div style={styles.fieldRow}>
      <div style={styles.fieldCell}>{children}</div>
      <p style={styles.globalValue}>{globalText}</p>
    </div>
  );
}

/* ============================================================================
 * OverrideEditorDialog — the open dialog, one instance per rule and host seed
 * ========================================================================== */

interface OverrideEditorDialogProps {
  ruleWithOverrides: AlertRuleWithOverrides;
  hosts: readonly HostOption[];
  initialHostId: string | null;
  onClose: () => void;
  onSaved?: (message: string) => void;
}

function OverrideEditorDialog({
  ruleWithOverrides,
  hosts,
  initialHostId,
  onClose,
  onSaved,
}: OverrideEditorDialogProps): ReactElement {
  const { rule, overrides } = ruleWithOverrides;
  const formId = useId();
  const upsert = useUpsertAlertRuleOverride();
  const saving = upsert.isPending;

  const [hostId, setHostId] = useState<string>(() => pickInitialHost(hosts, initialHostId)?.id ?? '');
  const [draft, setDraft] = useState<DraftState>(() => {
    const initial = pickInitialHost(hosts, initialHostId);
    return draftFromOverride(findOverride(overrides, initial?.id ?? ''));
  });
  const [fieldErrors, setFieldErrors] = useState<FieldErrors>({});
  const [formError, setFormError] = useState<string | null>(null);

  const selectedHost = hosts.find((host) => host.id === hostId);
  const selectedOverride =
    selectedHost === undefined ? undefined : findOverride(overrides, selectedHost.id);
  const bounds = thresholdBounds(rule);

  /**
   * The host selector locks while the dialog edits an override that already
   * exists for the host it was opened on: `PUT .../overrides/{host_id}` is
   * keyed on `(rule_id, host_id)`, so letting the host change mid-edit would
   * save the draft against a different host. An add-mode dialog keeps the
   * selector live, and switching hosts re-prefills from that host's row or
   * clears to inherit.
   */
  const lockHost = initialHostId !== null && findOverride(overrides, initialHostId) !== undefined;
  const hostSelectDisabled = saving || lockHost;

  const editingExisting = selectedOverride !== undefined;
  /**
   * The title names the rule as well as the host, so an operator opening the
   * dialog from the rules table reads which rule the override tunes and for
   * which host (plan 0.7.5 "override per host"). With no host to pick — an
   * empty fleet list — only the rule is left to name.
   */
  const dialogTitle =
    selectedHost === undefined
      ? `Add override — ${rule.name}`
      : `${editingExisting ? 'Edit' : 'Add'} override — ${rule.name} on ${selectedHost.name}`;

  const clearFieldError = (field: OverrideField): void => {
    setFieldErrors((previous) => {
      if (previous[field] === undefined) {
        return previous;
      }
      const next: FieldErrors = { ...previous };
      delete next[field];
      return next;
    });
  };

  const handleClose = (): void => {
    // An in-flight save is not abandoned halfway: Escape, the scrim and Cancel
    // all reach here.
    if (saving) {
      return;
    }
    onClose();
  };

  const handleHostChange = (event: ChangeEvent<HTMLSelectElement>): void => {
    const nextHostId = event.target.value;
    setHostId(nextHostId);
    setDraft(draftFromOverride(findOverride(overrides, nextHostId)));
    setFieldErrors({});
    setFormError(null);
  };

  const handleThresholdChange = (event: ChangeEvent<HTMLInputElement>): void => {
    const value = event.target.value;
    setDraft((previous) => ({ ...previous, threshold: value }));
    clearFieldError('threshold');
    setFormError(null);
  };

  const handleBreachesChange = (event: ChangeEvent<HTMLInputElement>): void => {
    const value = event.target.value;
    setDraft((previous) => ({ ...previous, consecutiveBreaches: value }));
    clearFieldError('consecutive_breaches');
    setFormError(null);
  };

  const handleTargetChange = (event: ChangeEvent<HTMLInputElement>): void => {
    const value = event.target.value;
    setDraft((previous) => ({ ...previous, target: value }));
    clearFieldError('target');
    setFormError(null);
  };

  const handleEnabledChange = (event: ChangeEvent<HTMLSelectElement>): void => {
    const enabled = toEnabledChoice(event.target.value);
    setDraft((previous) => ({ ...previous, enabled }));
    clearFieldError('enabled');
    setFormError(null);
  };

  const handleSubmit = (event: FormEvent<HTMLFormElement>): void => {
    event.preventDefault();
    if (saving) {
      return;
    }
    if (selectedHost === undefined) {
      setFieldErrors({ host_id: 'Choose a host for this override.' });
      setFormError(null);
      return;
    }
    const result = buildOverrideRequest(rule, draft);
    if (result.body === null) {
      setFieldErrors(result.fieldErrors);
      setFormError(null);
      return;
    }
    const hostName = selectedHost.name;
    setFieldErrors({});
    setFormError(null);
    upsert.mutate(
      { ruleId: rule.id, hostId: selectedHost.id, override: result.body },
      {
        onSuccess: () => {
          onSaved?.(`Override for ${hostName} saved`);
          onClose();
        },
        onError: (error: ApiRequestError) => {
          const mapped = mapServerErrors(error);
          setFieldErrors(mapped.fieldErrors);
          setFormError(mapped.formError);
        },
      },
    );
  };

  return (
    <Modal
      open
      title={dialogTitle}
      onClose={handleClose}
      footer={
        <>
          <Button variant="secondary" onClick={handleClose} disabled={saving}>
            Cancel
          </Button>
          <Button
            variant="primary"
            type="submit"
            form={formId}
            loading={saving}
            disabled={hosts.length === 0}
          >
            Save override
          </Button>
        </>
      }
    >
      <form id={formId} onSubmit={handleSubmit} noValidate style={styles.form}>
        <p style={styles.intro}>{INTRO_TEXT}</p>
        {formError === null ? null : <StateMessage kind="error" message={formError} />}
        {hosts.length === 0 ? (
          <StateMessage
            kind="empty"
            message="No hosts are registered yet, so there is nothing to override."
          />
        ) : (
          <>
            <Field
              label="Host"
              required
              error={fieldErrors.host_id}
              hint={lockHost ? 'Editing the override saved for this host.' : undefined}
            >
              <Select
                value={selectedHost?.id ?? ''}
                onChange={handleHostChange}
                disabled={hostSelectDisabled}
                required
              >
                {selectedHost === undefined ? <option value="">Choose a host</option> : null}
                {hosts.map((host) => (
                  <option key={host.id} value={host.id}>
                    {host.name}
                  </option>
                ))}
              </Select>
            </Field>
            <OverrideFieldRow globalText={`global: ${formatThreshold(rule.threshold, bounds.unit)}`}>
              <Field label="Threshold" error={fieldErrors.threshold} hint={thresholdHint(bounds)}>
                <TextInput
                  type="number"
                  inputMode="decimal"
                  step="any"
                  min={bounds.min}
                  max={bounds.max ?? undefined}
                  value={draft.threshold}
                  placeholder={`inherit (${formatThreshold(rule.threshold, bounds.unit)})`}
                  onChange={handleThresholdChange}
                />
              </Field>
            </OverrideFieldRow>
            <OverrideFieldRow globalText={`global: ${formatBreaches(rule.consecutive_breaches)}`}>
              <Field
                label="Consecutive breaches"
                error={fieldErrors.consecutive_breaches}
                hint={`Empty inherits the rule; a whole number from ${BREACH_MIN} to ${BREACH_MAX}.`}
              >
                <TextInput
                  type="number"
                  inputMode="numeric"
                  step={1}
                  min={BREACH_MIN}
                  max={BREACH_MAX}
                  value={draft.consecutiveBreaches}
                  placeholder={`inherit (${rule.consecutive_breaches})`}
                  onChange={handleBreachesChange}
                />
              </Field>
            </OverrideFieldRow>
            <OverrideFieldRow globalText={`global: ${formatTarget(rule.target)}`}>
              <Field
                label="Target"
                error={fieldErrors.target}
                hint={
                  rule.comparison === 'absent'
                    ? "Empty inherits the rule's target."
                    : "Empty inherits the rule's target; a threshold rule normally carries none."
                }
              >
                <TextInput
                  value={draft.target}
                  placeholder={`inherit (${formatTarget(rule.target)})`}
                  onChange={handleTargetChange}
                />
              </Field>
            </OverrideFieldRow>
            <OverrideFieldRow globalText={`global: ${formatEnabled(rule.enabled)}`}>
              <Field
                label="Enabled"
                error={fieldErrors.enabled}
                hint="Disabled exempts this host from the rule; overrides carry no schedule or maintenance window."
              >
                <Select value={draft.enabled} onChange={handleEnabledChange}>
                  <option value="inherit">Inherit</option>
                  <option value="enabled">Enabled</option>
                  <option value="disabled">Disabled</option>
                </Select>
              </Field>
            </OverrideFieldRow>
            {selectedHost === undefined ? null : (
              <p style={styles.effective}>
                {`Effective for ${selectedHost.name}: ${buildEffectiveSummary(rule, draft)}`}
              </p>
            )}
          </>
        )}
      </form>
    </Modal>
  );
}

/* ============================================================================
 * OverrideEditor
 * ========================================================================== */

/**
 * The per-host override dialog. While closed — or while the screen holds no
 * rule yet — it renders nothing at all; an open dialog mounts a fresh session
 * keyed on the rule and the host seed, so switching rules or reopening always
 * starts from the stored override rather than a previous draft.
 */
export function OverrideEditor({
  open,
  ruleWithOverrides,
  hosts,
  initialHostId,
  onClose,
  onSaved,
}: OverrideEditorProps): ReactElement {
  if (!open || ruleWithOverrides === null) {
    return <></>;
  }
  return (
    <OverrideEditorDialog
      key={`${ruleWithOverrides.rule.id}:${initialHostId ?? ''}`}
      ruleWithOverrides={ruleWithOverrides}
      hosts={hosts}
      initialHostId={initialHostId ?? null}
      onClose={onClose}
      onSaved={onSaved}
    />
  );
}

