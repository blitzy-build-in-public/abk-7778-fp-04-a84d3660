/**
 * UsersPanel — the user-administration panel of the admin-only `/settings`
 * screen (plan 0.7.3's `GET`/`POST /api/v1/users` and `PATCH /users/{id}`,
 * plan 0.7.5's Settings row "Users and roles … Create user", plan 0.7.1's
 * `features/settings/*` module, plan 0.11.1).
 *
 * Every route this panel calls is admin-only (plan 0.7.3). The screen that
 * mounts the panel gates `/settings` with `RoleGate`, so no control is offered
 * to a role that cannot use it; and if the list request is nonetheless refused
 * — a role changed under a live session, say — the failure is rendered as a
 * `StateMessage kind="error"` carrying the server's own message, never as an
 * empty panel.
 *
 * The rules that shape this file:
 *
 * - **Server state lives in TanStack Query alone** (plan 0.14.1). The list is
 *   read through `useUsers()` and never copied into component state; the two
 *   mutations invalidate the users query themselves, and nothing here writes an
 *   optimistic row into the cache.
 * - **The last active admin cannot be locked out** — the server enforces it
 *   with a `409` (every route that could restore an admin is admin-only), and
 *   this dialog mirrors the rule from the loaded list so the operator reads the
 *   reason before the request rather than after it. The guard is advisory: the
 *   count it reads comes from the list only, so while the list has not loaded
 *   no guard is computed and the server decides.
 * - **An administrator who withdraws their own admin access is told before the
 *   save, and the session re-reads who it belongs to after it.** The backend
 *   authorises the users routes on the account row, so a self-demotion or
 *   self-deactivation takes the screen away from the session that saved it: the
 *   dialog names that consequence while the draft would do it, and the panel
 *   re-reads `GET /auth/me` so `RoleGate` and the shell re-evaluate instead of
 *   the panel issuing further refused requests (plan 0.7.3, 0.14.1).
 * - **A password exists only inside a dialog's local state.** It is never a
 *   prop, never in a query key, never in a toast, never rendered back, and it
 *   is discarded when the dialog closes (the dialog unmounts) and when the
 *   mutation settles, success or failure (plan 0.4.7).
 * - **There is no delete.** Plan 0.7.3 publishes no `DELETE /users`, so
 *   deactivating an account is the supported removal path and the panel says so
 *   once beneath the table (plan 0.9.2).
 * - **One toast per settled action**, rendered here: the dashboard has no
 *   global toast provider (plan 0.9.2), so a success borrows this panel's single
 *   `Toast`.
 * - **The table fits its card at every width** (plan 0.9.2). The table region
 *   is measured with `useTableDensity`, and the columns follow the resulting
 *   tier: wide shows all six columns, medium folds the account's active state
 *   under its role and the two timestamps into one "Activity" cell, and narrow
 *   renders one "User" column of stacked label/value records — so no column is
 *   clipped and every field stays reachable without a horizontal scroll.
 * - **Every value comes from `theme.ts`** (plan 0.6.5). The only controls are
 *   the `Field`/`TextInput`/`Select`, `Button`, `Table`, `Modal`, `Toast`,
 *   `StateMessage`, `StatusBadge` and `Card` primitives; no colour, spacing,
 *   radius, shadow or font literal appears below.
 */
import { useId, useRef, useState } from 'react';
import type { CSSProperties, ChangeEvent, FormEvent, ReactElement } from 'react';

import { ApiRequestError } from '../../api/client';
import { useCreateUser, useUpdateUser, useUsers } from '../../api/queries';
import type { AuthUser, Role, User, UserCreateRequest, UserUpdateRequest } from '../../api/types';
import { StatusBadge } from '../../components/ui/Badge';
import { Button } from '../../components/ui/Button';
import { Card } from '../../components/ui/Card';
import { Field, Select, TextInput } from '../../components/ui/Field';
import { Modal } from '../../components/ui/Modal';
import { StateMessage } from '../../components/ui/StateMessage';
import { Table } from '../../components/ui/Table';
import type { TableColumn } from '../../components/ui/Table';
import { Toast } from '../../components/ui/Toast';
import type { ToastTone } from '../../components/ui/Toast';
import { refreshSessionUser, useAuth } from '../../hooks/useAuth';
import { colors, fonts, fontSizes, lineHeight, space } from '../../theme';
import { StackedLines, StackedRecord, TruncatedText } from './StackedRecord';
import { MEASURED_REGION_STYLE, useTableDensity } from './useTableDensity';
import type { TableDensity } from './useTableDensity';

/* ============================================================================
 * Rules and vocabulary
 * ========================================================================== */

/**
 * The password floor the backend applies to every account: plan 0.4.7's
 * 12-character bootstrap rule, enforced by `UserCreate.password` and
 * `UserUpdate.password` (`backend/app/schemas/users.py`). The client checks it
 * before a request so an operator reads the rule inline; the server stays the
 * authority.
 */
const MIN_PASSWORD_LENGTH = 12;

/** The ceiling the backend puts on a password, stated so a fast path matches the server. */
const MAX_PASSWORD_LENGTH = 256;

/** The three dashboard roles (plan 0.7.3), in the order the role control offers them. */
const ROLES: readonly Role[] = ['admin', 'operator', 'viewer'];

/**
 * The only role a sole active admin may keep: demoting them would leave a
 * fleet nobody can administer, because every route that could restore an admin
 * — this panel included — is admin-only.
 */
const SOLE_ADMIN_ROLES: readonly Role[] = ['admin'];

/** Least privilege by default: a new account can read the fleet until an admin widens it. */
const DEFAULT_CREATE_ROLE: Role = 'viewer';

/** The two values the status control carries; `is_active` is a boolean on the wire. */
type StatusValue = 'active' | 'inactive';
const STATUS_ACTIVE: StatusValue = 'active';
const STATUS_INACTIVE: StatusValue = 'inactive';
const STATUS_VALUES: readonly StatusValue[] = [STATUS_ACTIVE, STATUS_INACTIVE];
const SOLE_ADMIN_STATUSES: readonly StatusValue[] = [STATUS_ACTIVE];
const STATUS_LABELS: Readonly<Record<StatusValue, string>> = {
  active: 'Active',
  inactive: 'Inactive',
};

/** The literal an account with no recorded login shows (`last_login_at` null, plan 0.7.2). */
const NEVER_SIGNED_IN = 'never';

/* ============================================================================
 * Wording — copy, not design: every visual value is a `theme.ts` token below
 * ========================================================================== */

const PANEL_TITLE = 'Users';
const TABLE_CAPTION = 'Dashboard users';
const NEW_USER_LABEL = 'New user';
const EDIT_ACTION_LABEL = 'Edit';
const CREATE_DIALOG_TITLE = 'New user';
const EDIT_DIALOG_TITLE = 'Edit user';
const CREATE_CONFIRM_LABEL = 'Create user';
const SAVE_CONFIRM_LABEL = 'Save';
const CANCEL_LABEL = 'Cancel';
const EMPTY_MESSAGE = 'No users yet.';

/**
 * Why this panel has no delete control: plan 0.7.3 publishes no `DELETE /users`
 * and deactivation is the removal path (plan 0.9.2). Rendered as the card's
 * footer so an operator reads the boundary from the screen itself.
 */
const NO_DELETE_NOTE =
  'Accounts are never deleted: set a user to Inactive to remove their access, ' +
  'and the account and its history are kept.';

const EMAIL_LABEL = 'Email';
const ROLE_LABEL = 'Role';
const STATUS_LABEL = 'Status';
const PASSWORD_LABEL = 'Password';
const NEW_PASSWORD_LABEL = 'New password';

const COLUMN_EMAIL = 'Email';
const COLUMN_ROLE = 'Role';
const COLUMN_STATUS = 'Status';
const COLUMN_CREATED = 'Created';
const COLUMN_LAST_LOGIN = 'Last login';
const COLUMN_ACTIVITY = 'Activity';
const COLUMN_ACTIONS = 'Actions';

/** The single-column narrow table's header: one account per row. */
const ENTRY_USER = 'User';

/**
 * Width caps for the values that would otherwise set a column's minimum width.
 * Every one is derived from a spacing token (plan 0.6.5): the widest seeded
 * address is ~197 px, so the wide cap lets a real address show whole and the
 * medium cap truncates it with the full address in `title`.
 */
const EMAIL_CAP = `calc(${space[8]} * 4)`;
const MEDIUM_EMAIL_CAP = `calc(${space[8]} + ${space[6]})`;
const MEDIUM_ACTIVITY_CAP = `calc(${space[8]} + ${space[7]})`;

const EMAIL_HINT = 'The address the account signs in with.';
const ROLE_HINT =
  'Admins manage hosts, users and thresholds; operators act on hosts; viewers read.';
const CREATE_PASSWORD_HINT = `At least ${MIN_PASSWORD_LENGTH} characters.`;
const EDIT_PASSWORD_HINT =
  'Leave blank to keep the current password. ' +
  `Otherwise at least ${MIN_PASSWORD_LENGTH} characters.`;

/** The visible reason the sole-active-admin guard gives, on the fields and on Save. */
const LAST_ADMIN_REASON = 'This is the last active admin. Promote or activate another admin first.';

/**
 * Save-time notices for an administrator editing their own account. The change
 * is permitted while another active admin exists, and it withdraws this
 * session's own admin access the moment it is saved — the users routes
 * authorise on the account row — so the notice names the consequence and how
 * the account is recovered before the request leaves the browser.
 */
const SELF_DEMOTION_WARNING =
  'You are changing your own account: saving removes your admin role, so this screen and the users list are no longer available to this session. Another admin must restore your role before you can administer the fleet again.';
const SELF_DEACTIVATION_WARNING =
  'You are deactivating your own account: saving ends this session and the account cannot sign in again until another admin reactivates it.';

/** The visible reason Save is unavailable while an edit dialog has nothing to send. */
const NO_CHANGES_REASON = 'Change the role, status or password to save.';

const EMAIL_REQUIRED_MESSAGE = 'Enter an email address.';
const EMAIL_SHAPE_MESSAGE =
  'Enter an email address with one @ and text either side, for example admin@example.com.';
const EMAIL_SPACE_MESSAGE = 'An email address cannot contain spaces.';
const ROLE_INVALID_MESSAGE = 'Choose one of admin, operator or viewer.';

/** Shown when a rejected request carried nothing the operator can act on. */
const SAVE_UNKNOWN_MESSAGE = 'The request failed and the server reported no reason.';
const SAVE_FAILED_MESSAGE = 'The server rejected the request and named no field.';

/* ============================================================================
 * Types
 * ========================================================================== */

/**
 * The fields a user dialog can show an error under. `is_active` is the wire
 * name of the status control, so a `422` naming it lands on the status field.
 */
type DialogField = 'email' | 'role' | 'password' | 'is_active';

interface DialogFieldErrors {
  email?: string;
  role?: string;
  password?: string;
  is_active?: string;
}

const DIALOG_FIELDS: readonly DialogField[] = ['email', 'role', 'password', 'is_active'];
const CREATE_FIELDS: readonly DialogField[] = ['email', 'role', 'password'];
const EDIT_FIELDS: readonly DialogField[] = ['role', 'is_active', 'password'];

/** What a failed request becomes on screen: field messages plus a form-level sentence. */
interface FailureReport {
  readonly fieldErrors: DialogFieldErrors;
  readonly formError: string | null;
}

/** The panel's single toast; its tone is the primitive's, its message carries no credential. */
interface ToastState {
  readonly tone: ToastTone;
  readonly message: string;
}

/** Which dialog is open: none, the create dialog, or the edit dialog bound to one account. */
type DialogState =
  | { readonly mode: 'create' }
  | { readonly mode: 'edit'; readonly user: User };

/* ============================================================================
 * Styles — `theme.ts` tokens only (plan 0.6.5)
 * ========================================================================== */

/** Column of fields inside a dialog. `Modal`'s body has no gap of its own. */
const FORM_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[4],
  minWidth: 0,
};

/** Form-level failure sentence: a live region, painted in the critical text tone. */
const FORM_ERROR_STYLE: CSSProperties = {
  margin: 0,
  color: colors.criticalText,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  overflowWrap: 'break-word',
};

/**
 * Save-time notice for a change to the operator's own account: a live region
 * painted in the warning text tone, the readable warning colour on the dark
 * surfaces (plan 0.6.5). A length comes from a token or is `0`, never a literal.
 */
const SELF_CHANGE_WARNING_STYLE: CSSProperties = {
  margin: 0,
  color: colors.warningText,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  overflowWrap: 'break-word',
};

/** Secondary prose: the account line of the edit dialog. */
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
 * A timestamp that must not split across two lines: a date broken mid-month
 * reads wrong. The table cell already carries the body font and colour.
 */
const NOWRAP_CELL_STYLE: CSSProperties = { whiteSpace: 'nowrap' };

/** A folded-in secondary value: the account's activity instants in its "Activity" cell. */
const SECONDARY_TEXT_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.normal,
  minWidth: 0,
};

/* ============================================================================
 * Formatting and validation
 * ========================================================================== */

/**
 * One module-level formatter: constructing an `Intl.DateTimeFormat` is the
 * expensive part of formatting a timestamp, and the table formats two per row.
 */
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
 * The client fast path for the email field: non-empty, one `@` with text
 * either side and no whitespace. The backend validates the address properly
 * (`validate_email_address`); this rule exists so an obviously malformed value
 * is explained inline before a request leaves the browser, and the server's
 * rejection stays authoritative.
 */
function validateEmail(value: string): string | undefined {
  const trimmed = value.trim();
  if (trimmed === '') {
    return EMAIL_REQUIRED_MESSAGE;
  }
  const at = trimmed.indexOf('@');
  if (at <= 0 || at !== trimmed.lastIndexOf('@') || at === trimmed.length - 1) {
    return EMAIL_SHAPE_MESSAGE;
  }
  if (/\s/.test(trimmed)) {
    return EMAIL_SPACE_MESSAGE;
  }
  return undefined;
}

/**
 * The password rule, in the backend's own bounds (12..256). The message names
 * the rule and never the value the operator typed.
 */
function validatePassword(value: string): string | undefined {
  if (value.length < MIN_PASSWORD_LENGTH) {
    return `Use at least ${MIN_PASSWORD_LENGTH} characters.`;
  }
  if (value.length > MAX_PASSWORD_LENGTH) {
    return `Use at most ${MAX_PASSWORD_LENGTH} characters.`;
  }
  return undefined;
}

/** Reads a role out of a control's string value; `null` for anything off the vocabulary. */
function parseRole(value: string): Role | null {
  return ROLES.find((candidate) => candidate === value) ?? null;
}

/** Copies an error map without one field's message, leaving the rest intact. */
function withoutField(errors: DialogFieldErrors, field: DialogField): DialogFieldErrors {
  if (errors[field] === undefined) {
    return errors;
  }
  const next: DialogFieldErrors = { ...errors };
  delete next[field];
  return next;
}

/**
 * The patch a save sends: only the fields the operator actually changed. The
 * patch type has no place for `created_at`, `last_login_at` or a hash, so an
 * unchanged field — or any other column — cannot ride along (plan 0.7.3).
 */
function buildUpdatePatch(
  user: User,
  role: Role,
  isActive: boolean,
  password: string,
): UserUpdateRequest {
  const patch: UserUpdateRequest = {};
  if (role !== user.role) {
    patch.role = role;
  }
  if (isActive !== user.is_active) {
    patch.is_active = isActive;
  }
  if (password !== '') {
    patch.password = password;
  }
  return patch;
}

/**
 * Moves focus to the first control carrying an error, reading the control by
 * the id the dialog assigned it. Called only from event handlers, so no ref is
 * needed beside each control.
 */
function focusFirstInvalid(
  controlId: (field: DialogField) => string,
  errors: DialogFieldErrors,
  order: readonly DialogField[],
): void {
  for (const field of order) {
    if (errors[field] === undefined) {
      continue;
    }
    const control = document.getElementById(controlId(field));
    if (control !== null) {
      control.focus();
      return;
    }
  }
}

/* ============================================================================
 * Server-failure mapping
 *
 * `api/client.ts` unwraps the uniform error envelope into `ApiRequestError`:
 * `status`, `code`, `details`, `retryAfterSeconds` and the envelope's message.
 * The backend's validation handler answers a `422` with
 * `details = {"fields": {"<field>": "<message>"}}` (plan 0.7.3), and the
 * helpers below turn that into per-field messages for the fields this dialog
 * renders, carrying anything unattributable to the form-level sentence rather
 * than dropping the server's words.
 * ========================================================================== */

/** True for a plain object: the only shape a details payload can be walked by key in. */
function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/** A non-blank string, or `undefined` so an empty detail never renders an empty message. */
function nonEmptyString(value: unknown): string | undefined {
  return typeof value === 'string' && value.trim() !== '' ? value : undefined;
}

/**
 * The message inside one detail entry: a string verbatim, the first usable
 * message of an array (pydantic's shape lists one message per failure) or the
 * `msg`/`message` member of an object.
 */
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
    return nonEmptyString(value['msg']) ?? nonEmptyString(value['message']);
  }
  return undefined;
}

/**
 * The field a pydantic-style `loc` names: its last string element after any
 * `body`/`query` prefix. `null` when it names no field this dialog knows.
 */
function fieldFromLocation(loc: unknown): DialogField | null {
  let name: string | undefined;
  if (typeof loc === 'string') {
    name = loc;
  } else if (Array.isArray(loc)) {
    const parts: readonly unknown[] = loc;
    for (let index = parts.length - 1; index >= 0; index -= 1) {
      const part = parts[index];
      if (typeof part === 'string') {
        name = part;
        break;
      }
    }
  }
  if (name === undefined) {
    return null;
  }
  return DIALOG_FIELDS.find((field) => field === name) ?? null;
}

/**
 * The per-field messages a `422`'s details carry. Both shapes are read: the
 * backend's `{"fields": {...}}` map (keys also read at the top level, in case a
 * detail arrives flat) and pydantic's own `{"errors": [{loc, msg}, ...]}` list.
 */
function mapServerFieldErrors(details: Record<string, unknown> | null): DialogFieldErrors {
  if (details === null) {
    return {};
  }
  const mapped: DialogFieldErrors = {};
  const record = (field: DialogField, message: string | undefined): void => {
    if (message !== undefined && mapped[field] === undefined) {
      mapped[field] = message;
    }
  };

  const nested = details['fields'];
  const maps: readonly Record<string, unknown>[] = isRecord(nested) ? [details, nested] : [details];
  for (const map of maps) {
    for (const field of DIALOG_FIELDS) {
      record(field, messageFromEntry(map[field]));
    }
  }

  const errors = details['errors'];
  if (Array.isArray(errors)) {
    const entries: readonly unknown[] = errors;
    for (const entry of entries) {
      if (!isRecord(entry)) {
        continue;
      }
      const message = messageFromEntry(entry['msg'] ?? entry['message']);
      const field = fieldFromLocation(entry['loc']);
      if (message !== undefined && field !== null) {
        record(field, message);
      }
    }
  }

  return mapped;
}

/**
 * The sentence to show for a failure: the envelope's message, or its stable
 * code when the message is blank, so a failure is never rendered as nothing.
 * No refusal this endpoint returns repeats a password or a hash.
 */
function serverMessage(error: ApiRequestError): string {
  const message = error.message.trim();
  return message === '' ? error.code : message;
}

/**
 * Appends the wait a throttled response asked for (`ApiRequestError`'s
 * `retryAfterSeconds`, from the `Retry-After` header) when one was present, so
 * an operator knows to wait rather than to retry immediately.
 */
function withRetryWait(message: string, retryAfterSeconds: number | null): string {
  if (retryAfterSeconds === null) {
    return message;
  }
  const wait =
    retryAfterSeconds > 0
      ? `Try again in ${retryAfterSeconds} second${retryAfterSeconds === 1 ? '' : 's'}.`
      : 'Try again now.';
  const sentence = message.replace(/[.!?]+$/, '');
  return `${sentence}. ${wait}`;
}

/** Joins the non-blank parts of a message into one sentence with single spaces. */
function joinSentences(parts: readonly string[]): string {
  return parts
    .map((part) => part.trim())
    .filter((part) => part !== '')
    .join(' ');
}

/**
 * Turns a rejected request into what the dialog shows. A `422` lands on the
 * fields it names — and only on fields this mode renders, with the rest carried
 * to the form-level sentence; anything else keeps its server message at form
 * level with any requested wait appended. The dialog stays open with the draft
 * intact whatever the failure was.
 */
function describeFailure(error: unknown, visible: readonly DialogField[]): FailureReport {
  if (!(error instanceof ApiRequestError)) {
    return { fieldErrors: {}, formError: SAVE_UNKNOWN_MESSAGE };
  }

  if (error.status === 422) {
    const mapped = mapServerFieldErrors(error.details);
    const fieldErrors: DialogFieldErrors = {};
    const unattributed: string[] = [];
    for (const field of DIALOG_FIELDS) {
      const message = mapped[field];
      if (message === undefined) {
        continue;
      }
      if (visible.includes(field)) {
        fieldErrors[field] = message;
      } else {
        unattributed.push(message);
      }
    }
    if (Object.keys(fieldErrors).length > 0) {
      return {
        fieldErrors,
        formError: unattributed.length === 0 ? null : joinSentences(unattributed),
      };
    }
    const sentence = joinSentences([serverMessage(error), ...unattributed]);
    return {
      fieldErrors: {},
      formError: sentence === '' ? SAVE_FAILED_MESSAGE : sentence,
    };
  }

  return {
    fieldErrors: {},
    formError: withRetryWait(serverMessage(error), error.retryAfterSeconds),
  };
}

/**
 * The sentence the list's error state shows: the failed request's own message
 * when it carries one (a `403` for a role below admin, a `503` from an
 * unavailable store, the client's network message when the backend is stopped),
 * `undefined` otherwise so `StateMessage` falls back to its own wording.
 */
function failureMessage(error: Error | null): string | undefined {
  if (error === null) {
    return undefined;
  }
  const message = error.message.trim();
  return message === '' ? undefined : message;
}


/* ============================================================================
 * Create dialog
 * ========================================================================== */

interface CreateUserDialogProps {
  /** Called with the account the server created, once the request settled successfully. */
  onSaved: (saved: User) => void;
  /** Called when the operator cancels or dismisses the dialog. */
  onCancel: () => void;
}

/**
 * The "New user" dialog: email, role and password for one new account
 * (`POST /api/v1/users`). Mounted only while open, so dismissing it discards
 * the password it holds along with the rest of its state.
 */
function CreateUserDialog({ onSaved, onCancel }: CreateUserDialogProps): ReactElement {
  const idPrefix = useId();
  const formId = `${idPrefix}-form`;
  const createUser = useCreateUser();
  // Closes the window between the submit event and the re-render that flips
  // `isPending`, so a double activation cannot issue two creations.
  const inFlightRef = useRef(false);

  const [email, setEmail] = useState('');
  const [role, setRole] = useState<Role>(DEFAULT_CREATE_ROLE);
  const [password, setPassword] = useState('');
  const [errors, setErrors] = useState<DialogFieldErrors>({});
  const [formError, setFormError] = useState<string | null>(null);

  const pending = createUser.isPending;

  const controlId = (field: DialogField): string => `${idPrefix}-${field}`;

  /** Drops the password from local state as soon as the mutation settles, success or failure. */
  const clearPassword = (): void => {
    setPassword('');
  };

  /** A pending request keeps the dialog open, so a dismissal cannot orphan its result. */
  const handleClose = (): void => {
    if (!pending) {
      onCancel();
    }
  };

  const submit = async (): Promise<void> => {
    if (inFlightRef.current || pending) {
      return;
    }
    const nextErrors: DialogFieldErrors = {};
    const emailError = validateEmail(email);
    if (emailError !== undefined) {
      nextErrors.email = emailError;
    }
    if (!ROLES.includes(role)) {
      nextErrors.role = ROLE_INVALID_MESSAGE;
    }
    const passwordError = validatePassword(password);
    if (passwordError !== undefined) {
      nextErrors.password = passwordError;
    }
    if (Object.keys(nextErrors).length > 0) {
      setErrors(nextErrors);
      setFormError(null);
      focusFirstInvalid(controlId, nextErrors, CREATE_FIELDS);
      return;
    }

    setErrors({});
    setFormError(null);
    inFlightRef.current = true;
    const payload: UserCreateRequest = { email: email.trim(), role, password };
    try {
      const saved = await createUser.mutateAsync(payload, { onSettled: clearPassword });
      onSaved(saved.user);
    } catch (error) {
      const report = describeFailure(error, CREATE_FIELDS);
      setErrors(report.fieldErrors);
      setFormError(report.formError);
      focusFirstInvalid(controlId, report.fieldErrors, CREATE_FIELDS);
    } finally {
      inFlightRef.current = false;
    }
  };

  const handleSubmit = (event: FormEvent<HTMLFormElement>): void => {
    event.preventDefault();
    void submit();
  };

  const handleEmailChange = (event: ChangeEvent<HTMLInputElement>): void => {
    setEmail(event.target.value);
    setErrors((current) => withoutField(current, 'email'));
  };

  const handleRoleChange = (event: ChangeEvent<HTMLSelectElement>): void => {
    const next = parseRole(event.target.value);
    if (next === null) {
      return;
    }
    setRole(next);
    setErrors((current) => withoutField(current, 'role'));
  };

  const handlePasswordChange = (event: ChangeEvent<HTMLInputElement>): void => {
    setPassword(event.target.value);
    setErrors((current) => withoutField(current, 'password'));
  };

  return (
    <Modal
      open
      title={CREATE_DIALOG_TITLE}
      onClose={handleClose}
      footer={
        <>
          <Button variant="secondary" onClick={handleClose}>
            {CANCEL_LABEL}
          </Button>
          <Button variant="primary" type="submit" form={formId} loading={pending}>
            {CREATE_CONFIRM_LABEL}
          </Button>
        </>
      }
    >
      <form id={formId} onSubmit={handleSubmit} noValidate style={FORM_STYLE}>
        {formError === null ? null : (
          <p role="alert" style={FORM_ERROR_STYLE}>
            {formError}
          </p>
        )}
        <Field
          label={EMAIL_LABEL}
          htmlFor={controlId('email')}
          hint={EMAIL_HINT}
          error={errors.email}
          required
        >
          <TextInput
            id={controlId('email')}
            name="email"
            type="email"
            autoComplete="email"
            value={email}
            onChange={handleEmailChange}
            disabled={pending}
          />
        </Field>
        <Field
          label={ROLE_LABEL}
          htmlFor={controlId('role')}
          hint={ROLE_HINT}
          error={errors.role}
          required
        >
          <Select
            id={controlId('role')}
            name="role"
            value={role}
            onChange={handleRoleChange}
            disabled={pending}
          >
            {ROLES.map((choice) => (
              <option key={choice} value={choice}>
                {choice}
              </option>
            ))}
          </Select>
        </Field>
        <Field
          label={PASSWORD_LABEL}
          htmlFor={controlId('password')}
          hint={CREATE_PASSWORD_HINT}
          error={errors.password}
          required
        >
          <TextInput
            id={controlId('password')}
            name="password"
            type="password"
            autoComplete="new-password"
            value={password}
            onChange={handlePasswordChange}
            disabled={pending}
          />
        </Field>
      </form>
    </Modal>
  );
}


/* ============================================================================
 * Edit dialog
 * ========================================================================== */

/**
 * Whether a saved account is the signed-in one and the save changed its role or
 * took its active flag away, so the session store has to re-read the identity
 * it belongs to. The users routes authorise on the account row, so a store
 * still claiming `admin` would keep admitting this screen while every request
 * it makes is refused with `403`; `refreshSessionUser()` re-reads
 * `GET /auth/me` and hands the decision to `RoleGate` and the shell.
 */
function mustRefreshSession(saved: User, sessionUser: AuthUser | null): boolean {
  return (
    sessionUser !== null &&
    saved.id === sessionUser.id &&
    (saved.role !== sessionUser.role || !saved.is_active)
  );
}

interface EditUserDialogProps {
  /** The account the dialog edits. */
  user: User;
  /**
   * How many active administrators the loaded users list holds, or `null`
   * while the list has not loaded. The last-active-admin guard is computed from
   * this alone: with no count there is no guard to apply, so the dialog lets
   * the server decide rather than blocking on a number it does not have.
   */
  activeAdminCount: number | null;
  /**
   * `id` of the account the signed-in session belongs to, or `null` while that
   * identity is not known. Compared with the edited row so the dialog can warn
   * the operator before a save withdraws their own admin access.
   */
  signedInUserId: number | null;
  /** Called with the account the server updated, once the request settled successfully. */
  onSaved: (saved: User) => void;
  /** Called when the operator cancels or dismisses the dialog. */
  onCancel: () => void;
}

/**
 * The "Edit user" dialog: role, active flag and an optional password reset for
 * one account (`PATCH /api/v1/users/{id}`). Save sends only the fields the
 * operator changed; the email is shown for context and is not editable, because
 * plan 0.7.3's update shape has no email field.
 *
 * When the account is the only active admin, the role control offers only
 * `admin` and the status control offers only Active, each with the reason as
 * its hint, and a draft that would still remove the last admin keeps Save
 * unavailable with the same reason. The server's `409` remains authoritative.
 *
 * When the account is the signed-in operator's own, a draft that drops the role
 * below admin or clears Active shows a save-time notice naming the consequence
 * and its recovery. Save stays available for it, because the backend permits a
 * self-change while another active admin exists; the panel re-reads the session
 * after the save so the screens re-evaluate against the account the server now
 * authorises.
 */
function EditUserDialog({
  user,
  activeAdminCount,
  signedInUserId,
  onSaved,
  onCancel,
}: EditUserDialogProps): ReactElement {
  const idPrefix = useId();
  const formId = `${idPrefix}-form`;
  const updateUser = useUpdateUser();
  // Closes the window between the submit event and the re-render that flips
  // `isPending`, so a double activation cannot issue two patches.
  const inFlightRef = useRef(false);

  const [role, setRole] = useState<Role>(user.role);
  const [isActive, setIsActive] = useState<boolean>(user.is_active);
  const [password, setPassword] = useState('');
  const [errors, setErrors] = useState<DialogFieldErrors>({});
  const [formError, setFormError] = useState<string | null>(null);

  const pending = updateUser.isPending;

  // A count of one among the loaded users, with this account an active admin,
  // means this account is the one that must stay active and an admin.
  const soleActiveAdmin = activeAdminCount === 1 && user.role === 'admin' && user.is_active;
  const roleChoices: readonly Role[] = soleActiveAdmin ? SOLE_ADMIN_ROLES : ROLES;
  const statusChoices: readonly StatusValue[] = soleActiveAdmin
    ? SOLE_ADMIN_STATUSES
    : STATUS_VALUES;
  const wouldLeaveZeroAdmins = soleActiveAdmin && (role !== 'admin' || !isActive);
  const changed = role !== user.role || isActive !== user.is_active || password !== '';

  // Editing the signed-in operator's own account: a draft that drops the role
  // below admin or clears Active withdraws this session's admin access when it
  // is saved. The sole-active-admin guard takes precedence — it keeps Save
  // unavailable with its own reason — so the notice is shown only where the
  // save is permitted.
  const editingOwnAccount = signedInUserId !== null && signedInUserId === user.id;
  const withdrawingOwnAccess = editingOwnAccount && (role !== 'admin' || !isActive);
  let selfChangeWarning: string | null = null;
  if (withdrawingOwnAccess && !wouldLeaveZeroAdmins) {
    // Deactivation is the wider consequence — the account cannot sign in at all
    // — so it is the sentence shown when the draft does both.
    selfChangeWarning = !isActive ? SELF_DEACTIVATION_WARNING : SELF_DEMOTION_WARNING;
  }

  let saveDisabledReason: string | undefined;
  if (wouldLeaveZeroAdmins) {
    saveDisabledReason = LAST_ADMIN_REASON;
  } else if (!changed) {
    saveDisabledReason = NO_CHANGES_REASON;
  }

  const controlId = (field: DialogField): string => `${idPrefix}-${field}`;

  /** Drops the password from local state as soon as the mutation settles, success or failure. */
  const clearPassword = (): void => {
    setPassword('');
  };

  /** A pending request keeps the dialog open, so a dismissal cannot orphan its result. */
  const handleClose = (): void => {
    if (!pending) {
      onCancel();
    }
  };

  const submit = async (): Promise<void> => {
    if (inFlightRef.current || pending || saveDisabledReason !== undefined) {
      return;
    }
    const nextErrors: DialogFieldErrors = {};
    if (password !== '') {
      const passwordError = validatePassword(password);
      if (passwordError !== undefined) {
        nextErrors.password = passwordError;
      }
    }
    if (Object.keys(nextErrors).length > 0) {
      setErrors(nextErrors);
      setFormError(null);
      focusFirstInvalid(controlId, nextErrors, EDIT_FIELDS);
      return;
    }

    const patch = buildUpdatePatch(user, role, isActive, password);
    if (Object.keys(patch).length === 0) {
      // Reachable only if Save were activated with nothing to send; the button
      // already carries the visible reason, so no request leaves the browser.
      return;
    }

    setErrors({});
    setFormError(null);
    inFlightRef.current = true;
    try {
      const saved = await updateUser.mutateAsync(
        { userId: user.id, patch },
        { onSettled: clearPassword },
      );
      onSaved(saved.user);
    } catch (error) {
      const report = describeFailure(error, EDIT_FIELDS);
      setErrors(report.fieldErrors);
      setFormError(report.formError);
      focusFirstInvalid(controlId, report.fieldErrors, EDIT_FIELDS);
    } finally {
      inFlightRef.current = false;
    }
  };

  const handleSubmit = (event: FormEvent<HTMLFormElement>): void => {
    event.preventDefault();
    void submit();
  };

  const handleRoleChange = (event: ChangeEvent<HTMLSelectElement>): void => {
    const next = parseRole(event.target.value);
    if (next === null) {
      return;
    }
    setRole(next);
    setErrors((current) => withoutField(current, 'role'));
  };

  const handleStatusChange = (event: ChangeEvent<HTMLSelectElement>): void => {
    setIsActive(event.target.value === STATUS_ACTIVE);
    setErrors((current) => withoutField(current, 'is_active'));
  };

  const handlePasswordChange = (event: ChangeEvent<HTMLInputElement>): void => {
    setPassword(event.target.value);
    setErrors((current) => withoutField(current, 'password'));
  };

  return (
    <Modal
      open
      title={EDIT_DIALOG_TITLE}
      onClose={handleClose}
      footer={
        <>
          <Button variant="secondary" onClick={handleClose}>
            {CANCEL_LABEL}
          </Button>
          <Button
            variant="primary"
            type="submit"
            form={formId}
            loading={pending}
            disabledReason={saveDisabledReason}
          >
            {SAVE_CONFIRM_LABEL}
          </Button>
        </>
      }
    >
      <form id={formId} onSubmit={handleSubmit} noValidate style={FORM_STYLE}>
        {formError === null ? null : (
          <p role="alert" style={FORM_ERROR_STYLE}>
            {formError}
          </p>
        )}
        <p style={MUTED_TEXT_STYLE}>{`Account: ${user.email}`}</p>
        {selfChangeWarning === null ? null : (
          <p role="status" style={SELF_CHANGE_WARNING_STYLE}>
            {selfChangeWarning}
          </p>
        )}
        <Field
          label={ROLE_LABEL}
          htmlFor={controlId('role')}
          hint={soleActiveAdmin ? LAST_ADMIN_REASON : ROLE_HINT}
          error={errors.role}
          required
        >
          <Select
            id={controlId('role')}
            name="role"
            value={soleActiveAdmin ? 'admin' : role}
            onChange={handleRoleChange}
            disabled={pending}
          >
            {roleChoices.map((choice) => (
              <option key={choice} value={choice}>
                {choice}
              </option>
            ))}
          </Select>
        </Field>
        <Field
          label={STATUS_LABEL}
          htmlFor={controlId('is_active')}
          hint={soleActiveAdmin ? LAST_ADMIN_REASON : undefined}
          error={errors.is_active}
          required
        >
          <Select
            id={controlId('is_active')}
            name="is_active"
            value={soleActiveAdmin || isActive ? STATUS_ACTIVE : STATUS_INACTIVE}
            onChange={handleStatusChange}
            disabled={pending}
          >
            {statusChoices.map((choice) => (
              <option key={choice} value={choice}>
                {STATUS_LABELS[choice]}
              </option>
            ))}
          </Select>
        </Field>
        <Field
          label={NEW_PASSWORD_LABEL}
          htmlFor={controlId('password')}
          hint={EDIT_PASSWORD_HINT}
          error={errors.password}
        >
          <TextInput
            id={controlId('password')}
            name="password"
            type="password"
            autoComplete="new-password"
            value={password}
            onChange={handlePasswordChange}
            disabled={pending}
          />
        </Field>
      </form>
    </Modal>
  );
}


/* ============================================================================
 * Table cells
 * ========================================================================== */

/**
 * The account's role as a badge, matching the signed-in role the shell paints
 * in the header (`AppShell` renders `StatusBadge tone="neutral"`): the same
 * value reads the same way everywhere on the dashboard.
 */
function RoleBadge({ user }: { user: User }): ReactElement {
  return <StatusBadge tone="neutral" label={user.role} />;
}

/** The account's active state as a badge: `up` while active, neutral once inactive. */
function UserStatusBadge({ user }: { user: User }): ReactElement {
  return (
    <StatusBadge
      tone={user.is_active ? 'up' : 'neutral'}
      label={user.is_active ? STATUS_ACTIVE : STATUS_INACTIVE}
    />
  );
}

/** The account's creation instant, formatted in the dashboard's one timestamp style. */
function createdLabel(user: User): string {
  return formatTimestamp(user.created_at);
}

/** The account's last sign-in, or "never" for an account that has not signed in yet. */
function lastLoginLabel(user: User): string {
  return user.last_login_at === null ? NEVER_SIGNED_IN : formatTimestamp(user.last_login_at);
}

/** The Edit control for one account, its accessible name naming the account it edits. */
function EditUserButton({
  user,
  onEdit,
}: {
  user: User;
  onEdit: (user: User) => void;
}): ReactElement {
  return (
    <Button
      variant="secondary"
      size="sm"
      onClick={() => {
        onEdit(user);
      }}
      aria-label={`${EDIT_ACTION_LABEL} ${user.email}`}
    >
      {EDIT_ACTION_LABEL}
    </Button>
  );
}

/**
 * The panel's columns for the measured width of its table region.
 *
 * - **wide** — all six columns. The address is capped and truncating (the full
 *   address stays in `title`), the role and status are badges, and the two
 *   timestamps stay on one line so a date never breaks mid-month.
 * - **medium** — four columns: the account's active state folds beneath its
 *   role badge and the two timestamps into one "Activity" cell, one small muted
 *   line each, so neither value is lost at a narrower width and the four
 *   headers leave the region the slack the tier threshold is set below.
 * - **narrow** — one "User" column whose cell is a stacked label/value record
 *   carrying every field the wide table shows, Edit included.
 */
function usersColumns(density: TableDensity, onEdit: (user: User) => void): TableColumn<User>[] {
  if (density === 'narrow') {
    return [
      {
        key: 'record',
        header: ENTRY_USER,
        render: (user) => (
          <StackedRecord
            fields={[
              { label: COLUMN_EMAIL, value: user.email },
              { label: COLUMN_ROLE, value: <RoleBadge user={user} /> },
              { label: COLUMN_STATUS, value: <UserStatusBadge user={user} /> },
              { label: COLUMN_CREATED, value: createdLabel(user) },
              { label: COLUMN_LAST_LOGIN, value: lastLoginLabel(user) },
              {
                label: COLUMN_ACTIONS,
                value: <EditUserButton user={user} onEdit={onEdit} />,
              },
            ]}
          />
        ),
      },
    ];
  }

  if (density === 'medium') {
    return [
      {
        key: 'email',
        width: '26%',
        header: COLUMN_EMAIL,
        render: (user) => <TruncatedText text={user.email} maxInlineSize={MEDIUM_EMAIL_CAP} />,
      },
      {
        key: 'role',
        width: '22%',
        header: COLUMN_ROLE,
        render: (user) => (
          <StackedLines>
            <RoleBadge user={user} />
            <UserStatusBadge user={user} />
          </StackedLines>
        ),
      },
      {
        key: 'activity',
        width: '30%',
        header: COLUMN_ACTIVITY,
        render: (user) => (
          <StackedLines>
            <TruncatedText
              text={createdLabel(user)}
              maxInlineSize={MEDIUM_ACTIVITY_CAP}
              style={SECONDARY_TEXT_STYLE}
            />
            <TruncatedText
              text={lastLoginLabel(user)}
              maxInlineSize={MEDIUM_ACTIVITY_CAP}
              style={SECONDARY_TEXT_STYLE}
            />
          </StackedLines>
        ),
      },
      {
        key: 'actions',
        width: '22%',
        header: COLUMN_ACTIONS,
        align: 'right',
        render: (user) => <EditUserButton user={user} onEdit={onEdit} />,
      },
    ];
  }

  return [
    {
      key: 'email',
      width: '32%',
      header: COLUMN_EMAIL,
      render: (user) => <TruncatedText text={user.email} maxInlineSize={EMAIL_CAP} />,
    },
    {
      key: 'role',
      width: '12%',
      header: COLUMN_ROLE,
      render: (user) => <RoleBadge user={user} />,
    },
    {
      key: 'status',
      width: '10%',
      header: COLUMN_STATUS,
      render: (user) => <UserStatusBadge user={user} />,
    },
    {
      key: 'created_at',
      width: '15%',
      header: COLUMN_CREATED,
      render: (user) => <span style={NOWRAP_CELL_STYLE}>{createdLabel(user)}</span>,
    },
    {
      key: 'last_login_at',
      width: '16%',
      header: COLUMN_LAST_LOGIN,
      render: (user) => <span style={NOWRAP_CELL_STYLE}>{lastLoginLabel(user)}</span>,
    },
    {
      key: 'actions',
      width: '15%',
      header: COLUMN_ACTIONS,
      align: 'right',
      render: (user) => <EditUserButton user={user} onEdit={onEdit} />,
    },
  ];
}

/* ============================================================================
 * Panel
 * ========================================================================== */

/**
 * The user-administration panel of the admin-only `/settings` screen
 * (plan 0.7.5). Takes no props: it reads `GET /api/v1/users` through
 * `useUsers()` and owns the two dialogs and the single toast. It reads the
 * session identity through `useAuth()` — identity only, because the admin gate
 * for the screen is `RoleGate`'s job — to recognise the operator's own row in
 * the edit dialog and to re-read the session after a change to it.
 *
 * The list is never blank and never silently empty: while loading the table
 * shows its loading state, an empty list says "No users yet.", and a failed
 * request replaces the table with an error message carrying the server's words
 * and a retry action.
 */
export function UsersPanel(): ReactElement {
  const usersQuery = useUsers();
  const { user: sessionUser } = useAuth();
  const [dialog, setDialog] = useState<DialogState | null>(null);
  const [toast, setToast] = useState<ToastState | null>(null);

  // Derived from the loaded list every render; `null` while it has not loaded,
  // so the last-active-admin guard is never computed from a count it lacks.
  const activeAdminCount =
    usersQuery.data === undefined
      ? null
      : usersQuery.data.filter((candidate) => candidate.role === 'admin' && candidate.is_active)
          .length;

  const openCreate = (): void => {
    setDialog({ mode: 'create' });
  };

  const openEdit = (user: User): void => {
    setDialog({ mode: 'edit', user });
  };

  const closeDialog = (): void => {
    setDialog(null);
  };

  const handleCreated = (saved: User): void => {
    setDialog(null);
    setToast({ tone: 'success', message: `User ${saved.email} created` });
  };

  const handleUpdated = (saved: User): void => {
    setDialog(null);
    setToast({ tone: 'success', message: `User ${saved.email} updated` });
    if (mustRefreshSession(saved, sessionUser)) {
      // The session store still holds the access this save just withdrew.
      // Re-reading `GET /auth/me` makes `RoleGate`, the shell and this panel
      // re-evaluate against the account the server now authorises, instead of
      // leaving a screen whose every request the users routes refuse.
      void refreshSessionUser();
    }
  };

  const { ref, density } = useTableDensity<HTMLDivElement>();
  const columns = usersColumns(density, openEdit);

  return (
    <>
      <Card
        title={PANEL_TITLE}
        actions={
          <Button variant="primary" onClick={openCreate}>
            {NEW_USER_LABEL}
          </Button>
        }
        footer={NO_DELETE_NOTE}
      >
        <div ref={ref} style={MEASURED_REGION_STYLE}>
          {usersQuery.isError ? (
            <StateMessage
              kind="error"
              message={failureMessage(usersQuery.error)}
              onRetry={() => {
                void usersQuery.refetch();
              }}
            />
          ) : (
            <Table<User>
              columns={columns}
              rows={usersQuery.data ?? []}
              // `User.id` is a numeric row id on the wire; the table's row key is a string.
              rowKey={(user) => String(user.id)}
              loading={usersQuery.isLoading}
              empty={<StateMessage kind="empty" message={EMPTY_MESSAGE} />}
              caption={TABLE_CAPTION}
            />
          )}
        </div>
      </Card>

      {dialog === null ? null : dialog.mode === 'create' ? (
        <CreateUserDialog key="create-user" onSaved={handleCreated} onCancel={closeDialog} />
      ) : (
        <EditUserDialog
          key={`edit-user-${dialog.user.id}`}
          user={dialog.user}
          activeAdminCount={activeAdminCount}
          signedInUserId={sessionUser?.id ?? null}
          onSaved={handleUpdated}
          onCancel={closeDialog}
        />
      )}

      {toast === null ? null : (
        <Toast
          tone={toast.tone}
          message={toast.message}
          onDismiss={() => {
            setToast(null);
          }}
        />
      )}
    </>
  );
}

/**
 * Default export alongside the named one, matching the dashboard's component
 * convention, so either import style resolves to the same panel.
 */
export default UsersPanel;

