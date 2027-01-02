/**
 * Host configuration — the admin-only `/settings` screen's per-host
 * configuration panel (AAP §0.4.3 "Log sources, deployment targets and service
 * checks are edited in the dashboard, stored in PostgreSQL, and pushed to the
 * agent as a `config.sync` frame", §0.7.3's log-source, service-check and
 * deployment-target endpoints, §0.7.5's Settings row "Administer the fleet
 * safely", §0.7.1/§0.11.1 `features/settings/*`).
 *
 * The panel mounts the hooks `api/queries.ts` already publishes for host
 * configuration — `useLogSources`, `useCreateLogSource`, `useUpdateLogSource`,
 * `useServiceChecks`, `useCreateServiceCheck`, `useUpdateServiceCheck`,
 * `useDeleteServiceCheck`, `useDeploymentTargets`, `useCreateDeploymentTarget`
 * — against one host chosen at the top of the panel. Before this panel existed
 * those hooks were mounted by no screen, so the dashboard offered no way to add,
 * edit or remove any of the three configuration objects.
 *
 * The rules that shape this file:
 *
 * - **The agent re-validates everything** (plan §0.4.3). A log path is confined
 *   to its `allowed_root` here and again on the host, and the panel says so, so
 *   an operator reads the boundary from the screen itself.
 * - **A write is confirmed only where it removes something.** Deleting a
 *   service check goes through `ConfirmDialog`; enabling or disabling a log
 *   source, adding an object and repathing a source are reversible writes that
 *   apply straight from the row or the dialog, each with its own outcome toast.
 * - **Server state lives in TanStack Query alone** (plan §0.14.1). Each list is
 *   read through its hook and never copied into component state; every mutation
 *   invalidates the keys it affects, so the table paints the server's answer.
 * - **A panel is never blank** (plan §0.7.5). A list that is loading, empty or
 *   refused says so through `Table`'s own state cell or a `StateMessage`
 *   carrying the server's words and a Retry.
 * - **Validation is described once per rule and shown twice**: inline on the
 *   field before a request leaves the browser, and on the field the server names
 *   when its `422` refuses the request. The server stays the authority.
 * - **Every value comes from `theme.ts`** (plan §0.6.5); the only controls are
 *   the `Field`/`TextInput`/`Select`, `Button`, `Table`, `Modal`,
 *   `ConfirmDialog`, `Toast`, `StatusBadge`, `StateMessage` and `Card`
 *   primitives. No colour, spacing, radius, shadow or font literal appears
 *   below.
 */
import { useQueryClient } from '@tanstack/react-query';
import { useEffect, useId, useState } from 'react';
import type { ChangeEvent, CSSProperties, FormEvent, ReactElement } from 'react';

import { ApiRequestError } from '../../api/client';
import {
  queryKeys,
  useCreateDeploymentTarget,
  useCreateLogSource,
  useCreateServiceCheck,
  useDeleteServiceCheck,
  useDeploymentTargets,
  useHosts,
  useLogSources,
  useServiceChecks,
  useUpdateLogSource,
  useUpdateServiceCheck,
} from '../../api/queries';
import type {
  DeploymentTarget,
  DeploymentTargetCreateRequest,
  HostSummary,
  LogSource,
  LogSourceCreateRequest,
  LogSourceUpdateRequest,
  ServiceCheck,
  ServiceCheckCreateRequest,
  ServiceCheckKind,
  ServiceCheckUpdateRequest,
  ServiceKind,
} from '../../api/types';
import { StatusBadge } from '../../components/ui/Badge';
import { Button } from '../../components/ui/Button';
import { Card } from '../../components/ui/Card';
import { Field, Select, TextInput } from '../../components/ui/Field';
import { ConfirmDialog, Modal } from '../../components/ui/Modal';
import { StateMessage } from '../../components/ui/StateMessage';
import { Table } from '../../components/ui/Table';
import type { TableColumn } from '../../components/ui/Table';
import { Toast } from '../../components/ui/Toast';
import { colors, fonts, fontSizes, lineHeight, space } from '../../theme';
import { StackedLines, StackedRecord, TruncatedText } from './StackedRecord';
import { MEASURED_REGION_STYLE, useTableDensity } from './useTableDensity';

/* ============================================================================
 * Wording — copy, not design: every visual value is a `theme.ts` token below
 * ========================================================================== */

/** Panel heading; `Card` renders it as the section's `<h2>`. */
const PANEL_TITLE = 'Host configuration';

/**
 * Lead sentence stating where these objects live and who enforces them, in the
 * plan's own terms (§0.4.3): stored in PostgreSQL, pushed to the agent as a
 * `config.sync` frame and re-validated on the host.
 */
const PANEL_LEAD =
  'Log sources, service checks and deployment targets are stored in PostgreSQL and pushed to ' +
  'the host\u2019s agent as a config.sync frame. The agent re-validates every value against its ' +
  'own configuration before it opens a path, runs a probe or deploys.';

/** Label of the host picker. */
const HOST_LABEL = 'Host';
const HOST_HINT = 'Configuration is stored per host. Choose the host to configure.';

/** Empty-fleet sentence: there is nothing to configure until a host exists. */
const NO_HOSTS_MESSAGE =
  'No hosts are registered yet. Add a host in the host enrolment panel, then configure its log ' +
  'sources, service checks and deployment targets here.';

/** Section headings, rendered as `<h3>` beneath the panel's `<h2>`. */
const LOG_SOURCES_HEADING = 'Log sources';
const SERVICE_CHECKS_HEADING = 'Service checks';
const DEPLOYMENT_TARGETS_HEADING = 'Deployment targets';

/** Section notes: the boundary each list carries. */
const LOG_SOURCES_NOTE =
  'The agent follows only the paths listed here. Every path must be absolute and lie inside its ' +
  'allowed root, which the agent checks again on the host before it opens the file.';
const SERVICE_CHECKS_NOTE =
  'Administrator-defined checks run alongside the automatically discovered services. A tcp check ' +
  'needs a port, an http check takes an optional path and port, and a process check names a process.';
const DEPLOYMENT_TARGETS_NOTE =
  'A deployment target fixes the checkout, remote, branch and the service a deploy restarts. The ' +
  'control plane stores the target and pushes it to the agent; a deploy then names only the target.';

/** Empty-state sentences, one per list. */
const NO_LOG_SOURCES_MESSAGE = 'No log sources are configured for this host yet.';
const NO_SERVICE_CHECKS_MESSAGE = 'No administrator-defined checks are configured for this host yet.';
const NO_DEPLOYMENT_TARGETS_MESSAGE = 'No deployment targets are configured for this host yet.';

/** Table captions (the accessible name of each table). */
const LOG_SOURCES_CAPTION = 'Configured log sources for the chosen host';
const SERVICE_CHECKS_CAPTION = 'Administrator-defined service checks for the chosen host';
const DEPLOYMENT_TARGETS_CAPTION = 'Deployment targets of the chosen host';

/** Column headers. */
const COLUMN_NAME = 'Name';
const COLUMN_PATH = 'Path';
const COLUMN_ALLOWED_ROOT = 'Allowed root';
const COLUMN_ENABLED = 'Enabled';
const COLUMN_ACTIONS = 'Actions';
const COLUMN_KIND = 'Kind';
const COLUMN_TARGET = 'Target';
const COLUMN_PORT = 'Port';
const COLUMN_CHECK_PATH = 'Path';
const COLUMN_INTERVAL = 'Interval';
const COLUMN_REPO_PATH = 'Repository path';
const COLUMN_REMOTE = 'Remote';
const COLUMN_BRANCH = 'Branch';
const COLUMN_SERVICE_KIND = 'Service kind';
const COLUMN_SERVICE_NAME = 'Service';
const COLUMN_COMPOSE_FILE = 'Compose file';

/**
 * Headers of the single column each list shows at the narrow tier: the cell
 * stacks every field of one row as a record, so the header names the row type
 * instead of one field.
 */
const ENTRY_LOG_SOURCE = 'Log source';
const ENTRY_SERVICE_CHECK = 'Service check';
const ENTRY_DEPLOYMENT_TARGET = 'Deployment target';

/** Badge wording for a log source's enabled flag. */
const ENABLED_LABEL = 'enabled';
const DISABLED_LABEL = 'disabled';

/** Stated placeholder for a value a row does not carry; an em dash is punctuation. */
export const MISSING_VALUE = '—';

/** Buttons. */
const ADD_LOG_SOURCE_LABEL = 'Add log source';
const EDIT_PATH_LABEL = 'Edit path';
const ENABLE_LABEL = 'Enable';
const DISABLE_LABEL = 'Disable';
const ADD_CHECK_LABEL = 'Add check';
const EDIT_LABEL = 'Edit';
const REMOVE_CHECK_LABEL = 'Remove';
const ADD_TARGET_LABEL = 'Add deployment target';
const CANCEL_LABEL = 'Cancel';
const SAVE_LABEL = 'Save';
const CREATE_LABEL = 'Create';

/** Dialog titles. */
const ADD_LOG_SOURCE_TITLE = 'Add log source';
const EDIT_LOG_SOURCE_TITLE = 'Edit log source path';
const ADD_CHECK_TITLE = 'Add service check';
const EDIT_CHECK_TITLE = 'Edit service check';
const ADD_TARGET_TITLE = 'Add deployment target';

/** Field labels and hints. */
const LABEL_NAME = 'Name';
const LABEL_PATH = 'Path';
const LABEL_ALLOWED_ROOT = 'Allowed root';
const LABEL_KIND = 'Kind';
const LABEL_TARGET = 'Target';
const LABEL_PORT = 'Port';
const LABEL_CHECK_PATH = 'Path';
const LABEL_INTERVAL = 'Interval (seconds)';
const LABEL_REPO_PATH = 'Repository path';
const LABEL_REMOTE = 'Remote';
const LABEL_BRANCH = 'Branch';
const LABEL_SERVICE_KIND = 'Service kind';
const LABEL_SERVICE_NAME = 'Service name';
const LABEL_COMPOSE_FILE = 'Compose file';

const HINT_LOG_NAME = 'A short name for the source, unique within the host.';
const HINT_LOG_PATH = 'Absolute path the agent follows, inside the allowed root.';
const HINT_ALLOWED_ROOT = 'Absolute directory the source is confined to.';
const HINT_KIND =
  'tcp connects to a port; http sends a GET; process checks that a process is running.';
const HINT_TARGET = 'Hostname, IP address or process name — no spaces or control characters.';
const HINT_PORT = 'Required for a tcp check; optional for http. 1 to 65535.';
const HINT_CHECK_PATH = 'Optional for an http check. Must start with /.';
const HINT_INTERVAL = 'Whole seconds between probes, 10 to 3600.';
const HINT_REPO_PATH = 'Absolute path of the checkout on the host.';
const HINT_REMOTE = 'Git remote name the host already has configured.';
const HINT_BRANCH = 'Branch the target tracks.';
const HINT_SERVICE_NAME = 'The systemd unit or compose service a deploy restarts.';
const HINT_COMPOSE_FILE = 'Required for a compose target: absolute path of the compose file.';

/** Client validation messages; the server's own refusal stays authoritative. */
const NAME_REQUIRED_MESSAGE = 'Enter a name for the log source.';
const NAME_LENGTH_MESSAGE = 'Use at most 64 characters.';
const PATH_REQUIRED_MESSAGE = 'Enter the path the agent should follow.';
const PATH_ABSOLUTE_MESSAGE = 'The path must be an absolute path starting with /.';
const PATH_TRAVERSAL_MESSAGE = 'The path must not contain a ".." segment.';
const PATH_OUTSIDE_ROOT_MESSAGE = 'The path must lie inside the allowed root.';
const ROOT_REQUIRED_MESSAGE = 'Enter the allowed root for this source.';
const ROOT_ABSOLUTE_MESSAGE = 'The allowed root must be an absolute path starting with /.';
const TARGET_REQUIRED_MESSAGE = 'Enter the host, address or process name to check.';
const TARGET_LENGTH_MESSAGE = 'Use at most 255 characters.';
const TARGET_CHARS_MESSAGE = 'The target must not contain spaces or control characters.';
const PORT_REQUIRED_MESSAGE = 'A tcp check needs a port between 1 and 65535.';
const PORT_RANGE_MESSAGE = 'Use a whole port number between 1 and 65535.';
const CHECK_PATH_MESSAGE = 'The path must start with / and contain no spaces.';
const INTERVAL_MESSAGE = 'Use a whole number of seconds between 10 and 3600.';
const SERVICE_NAME_REQUIRED_MESSAGE = 'Enter the service this target restarts.';
const COMPOSE_FILE_REQUIRED_MESSAGE = 'A compose target needs the absolute path of its compose file.';

/** Fallback sentences when a refused request carried nothing the operator can act on. */
const CREATE_LOG_SOURCE_ERROR = 'The log source could not be added. Try again.';
const UPDATE_LOG_SOURCE_ERROR = 'The log source could not be updated. Try again.';
const TOGGLE_LOG_SOURCE_ERROR = 'The log source could not be changed. Try again.';
const CREATE_CHECK_ERROR = 'The service check could not be added. Try again.';
const UPDATE_CHECK_ERROR = 'The service check could not be saved. Try again.';
const DELETE_CHECK_ERROR = 'The service check could not be removed. Try again.';
const CREATE_TARGET_ERROR = 'The deployment target could not be added. Try again.';

/** Success toasts. */
const LOG_SOURCE_ADDED_PREFIX = 'Log source added:';
const LOG_SOURCE_UPDATED_PREFIX = 'Log source updated:';
const LOG_SOURCE_ENABLED_PREFIX = 'Log source enabled:';
const LOG_SOURCE_DISABLED_PREFIX = 'Log source disabled:';
const CHECK_ADDED_PREFIX = 'Service check added:';
const CHECK_UPDATED_PREFIX = 'Service check updated:';
const CHECK_REMOVED_PREFIX = 'Service check removed:';
const TARGET_ADDED_PREFIX = 'Deployment target added:';

/** The three check kinds, in the order the control offers them. */
const CHECK_KINDS: readonly ServiceCheckKind[] = ['tcp', 'http', 'process'];

/** The two service kinds, in the order the control offers them. */
const SERVICE_KINDS: readonly ServiceKind[] = ['systemd', 'compose'];

/** The backend's own bounds, restated so a fast path matches the server. */
const MAX_NAME_LENGTH = 64;
const MAX_TARGET_LENGTH = 255;
const MIN_PORT = 1;
const MAX_PORT = 65535;
const MIN_INTERVAL_SECONDS = 10;
const MAX_INTERVAL_SECONDS = 3600;
const DEFAULT_INTERVAL_SECONDS = 60;
const DEFAULT_REMOTE = 'origin';
const DEFAULT_BRANCH = 'main';
const DEFAULT_SERVICE_KIND: ServiceKind = 'systemd';

/* ============================================================================
 * Styles — `theme.ts` tokens only (plan 0.6.5)
 * ========================================================================== */

/** Column of the lead, the picker and the three sections. */
const BODY_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[5],
  minWidth: 0,
};

/** Secondary prose: the lead sentence, section notes and dialog context. */
const MUTED_TEXT_STYLE: CSSProperties = {
  margin: 0,
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  overflowWrap: 'break-word',
  minWidth: 0,
};

/** One configuration section: heading row, note and table, `space[3]` apart. */
const SECTION_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[3],
  minWidth: 0,
};

/** The section's heading row: the `<h3>` on the left, its add action on the right. */
const SECTION_HEADER_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  justifyContent: 'space-between',
  gap: space[2],
  minWidth: 0,
};

/** Section heading; `Card` owns the panel's `<h2>`, so sections use `<h3>`. */
const SECTION_TITLE_STYLE: CSSProperties = {
  margin: 0,
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.tight,
};

/** The host picker keeps a bounded width and never stretches across the card. */
const PICKER_STYLE: CSSProperties = {
  maxInlineSize: `calc(${space[8]} * 7)`,
  minWidth: 0,
};

/** Row actions: they wrap instead of widening the table. */
const ROW_ACTIONS_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  gap: space[2],
  minWidth: 0,
};

/** Column of fields inside a dialog. `Modal`'s body has no gap of its own. */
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

/** A plain cell: ordinary body text. */
const CELL_STYLE: CSSProperties = {
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  overflowWrap: 'break-word',
};

/** A cell whose value is absent: the muted placeholder, so a gap reads as stated. */
const MISSING_VALUE_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
};

/** Paths inside a cell: the monospace stack, so a path reads as one token. */
const PATH_STYLE: CSSProperties = {
  color: colors.text,
  fontFamily: fonts.mono,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  overflowWrap: 'anywhere',
};

/**
 * A path bounded to one line at the narrow tiers: the same monospace stack, so
 * it still reads as one token, truncated with the whole path in the tooltip.
 */
const TRUNCATED_PATH_STYLE: CSSProperties = {
  fontFamily: fonts.mono,
};

/** A folded-in secondary value: the remote under the repository path, muted x-small. */
const SECONDARY_TEXT_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.normal,
  minWidth: 0,
};

/**
 * Upper bounds for the medium deployment-target columns, composed from the
 * spacing scale (plan 0.6.5). Each content cap sits at or below the width its
 * column's header needs, so the header row stays the column's floor: Repository
 * path 112 (its header 140), Branch 48 (78), Service 48 (75) and Compose file 88
 * (116). With the service kind folded under the service the four columns come
 * to 409 px — inside the 496 px medium floor and the 520 px region a 768 px
 * viewport gives the card, whatever the repository, branch or service is named.
 */
const MEDIUM_REPO_CAP = `calc(${space[8]} + ${space[7]})`;
const MEDIUM_REMOTE_CAP = `calc(${space[8]} + ${space[7]})`;
const MEDIUM_BRANCH_CAP = space[7];
const MEDIUM_SERVICE_CAP = space[7];
const MEDIUM_COMPOSE_CAP = `calc(${space[8]} + ${space[5]})`;

/* ============================================================================
 * Failure mapping and validation helpers
 * ========================================================================== */

/** True for a plain object: the only shape a details payload can be walked by key in. */
function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/** A non-blank string, or `undefined` so an empty detail never renders a message. */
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
    return nonEmptyString(value.msg) ?? nonEmptyString(value.message);
  }
  return undefined;
}

/**
 * The field a `422` names, as the backend's validation handler publishes it:
 * `details = {"fields": {"<field>": "<message>"}}` (plan §0.7.3).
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
 * The field keys each dialog renders, so a `422` naming any other key is shown
 * as the form-level sentence instead of on a control that does not exist.
 */
const LOG_SOURCE_ADD_FIELDS: readonly string[] = ['name', 'allowed_root', 'path'];
const LOG_SOURCE_EDIT_FIELDS: readonly string[] = ['path'];
const SERVICE_CHECK_FIELDS: readonly string[] = [
  'kind',
  'target',
  'port',
  'path',
  'interval_seconds',
];
const DEPLOYMENT_TARGET_FIELDS: readonly string[] = [
  'repo_path',
  'remote',
  'branch',
  'service_kind',
  'service_name',
  'compose_file',
];

/**
 * Split a refused write's `details.fields` into the messages a rendered control
 * can show and the one sentence the form shows.
 *
 * A `422` can name a key no control in the dialog carries — the backend's own
 * form-level checks report under `body`. Storing such a message on a field
 * nothing renders would let a refusal pass silently, so it becomes the form-level
 * message instead.
 */
function splitServerFields(
  fields: Record<string, string>,
  rendered: readonly string[],
): { errors: Record<string, string>; unmapped: string | undefined } {
  const errors: Record<string, string> = {};
  let unmapped: string | undefined;
  for (const [key, message] of Object.entries(fields)) {
    if (rendered.includes(key)) {
      errors[key] = message;
    } else if (unmapped === undefined) {
      unmapped = message;
    }
  }
  return { errors, unmapped };
}

/**
 * The sentence the error state shows for a failed read: the failed request's
 * own message when it carries one, or `undefined` so `StateMessage` falls back
 * to its own wording.
 */
function failureMessage(error: Error | null): string | undefined {
  if (error === null) {
    return undefined;
  }
  const message = error.message.trim();
  return message === '' ? undefined : message;
}

/**
 * The sentence a failure toast shows for a refused or unreachable write: the
 * server's own message when it carries one, with the `Retry-After` wait
 * appended when the response was a `429`.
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

/**
 * A whole number from a control's text, or `null` when the text is not one.
 * `-3`, `1.5` and `abc` are all `null`, so a bound check never passes an
 * unparseable value.
 */
function parseWholeNumber(text: string): number | null {
  const trimmed = text.trim();
  if (!/^-?\d+$/.test(trimmed)) {
    return null;
  }
  const value = Number.parseInt(trimmed, 10);
  return Number.isSafeInteger(value) ? value : null;
}

/**
 * Whether an absolute `path` lies inside `root` on a path boundary: the root
 * itself, or anything beneath it with a separator. `/var/log-evil` is outside
 * `/var/log`, the same rule the backend's allowlist applies (plan §0.7.2).
 */
function isInsideRoot(path: string, root: string): boolean {
  if (root === '/') {
    return path.startsWith('/');
  }
  const normalisedRoot = root.endsWith('/') ? root.slice(0, -1) : root;
  return path === normalisedRoot || path.startsWith(`${normalisedRoot}/`);
}

/** Whether a path carries a `..` segment or a NUL byte. */
function hasTraversalSegment(value: string): boolean {
  return value.includes('\0') || value.split('/').includes('..');
}

/**
 * Whether a value carries whitespace or a control character — the rule the
 * backend applies to a check's target and path (`_FORBIDDEN_TARGET_RE`). Written
 * as a character test rather than a control-character regex so the rule reads
 * the same to a linter and to a reader.
 */
function hasForbiddenTextChars(value: string): boolean {
  for (const character of value) {
    const code = character.codePointAt(0) ?? 0;
    if (code <= 0x1f || code === 0x7f || /\s/.test(character)) {
      return true;
    }
  }
  return false;
}

/** What a dialog does when its write settles: success hands the saved row back. */
interface DialogOutcome {
  /** Called with the sentence the panel's toast should show. */
  onSaved: (message: string) => void;
  /** Called when the operator dismisses the dialog without saving. */
  onCancel: () => void;
}

/* ============================================================================
 * Log sources
 * ========================================================================== */

/**
 * The add-log-source dialog: `POST /hosts/{id}/log-sources` with `{name, path,
 * allowed_root}` (plan §0.7.3). The three fields are checked against the
 * backend's own rules — a name of 1-64 characters, an absolute root and an
 * absolute path inside it — before the request leaves the browser.
 */
function LogSourceDialog({
  hostId,
  onSaved,
  onCancel,
}: DialogOutcome & { hostId: string }): ReactElement {
  const createSource = useCreateLogSource();
  const formId = useId();
  const [name, setName] = useState('');
  const [path, setPath] = useState('');
  const [allowedRoot, setAllowedRoot] = useState('');
  const [errors, setErrors] = useState<Record<string, string>>({});
  const [formError, setFormError] = useState<string | null>(null);
  const pending = createSource.isPending;

  const validate = (): Record<string, string> => {
    const found: Record<string, string> = {};
    const trimmedName = name.trim();
    if (trimmedName === '') {
      found.name = NAME_REQUIRED_MESSAGE;
    } else if (trimmedName.length > MAX_NAME_LENGTH) {
      found.name = NAME_LENGTH_MESSAGE;
    }
    const trimmedRoot = allowedRoot.trim();
    const rootValid = trimmedRoot !== '' && trimmedRoot.startsWith('/');
    if (trimmedRoot === '') {
      found.allowed_root = ROOT_REQUIRED_MESSAGE;
    } else if (!rootValid) {
      found.allowed_root = ROOT_ABSOLUTE_MESSAGE;
    }
    const trimmedPath = path.trim();
    if (trimmedPath === '') {
      found.path = PATH_REQUIRED_MESSAGE;
    } else if (!trimmedPath.startsWith('/')) {
      found.path = PATH_ABSOLUTE_MESSAGE;
    } else if (hasTraversalSegment(trimmedPath)) {
      found.path = PATH_TRAVERSAL_MESSAGE;
    } else if (rootValid && !isInsideRoot(trimmedPath, trimmedRoot)) {
      found.path = PATH_OUTSIDE_ROOT_MESSAGE;
    }
    return found;
  };

  const submit = async (): Promise<void> => {
    const found = validate();
    if (Object.keys(found).length > 0) {
      setErrors(found);
      setFormError(null);
      return;
    }
    const body: LogSourceCreateRequest = {
      name: name.trim(),
      path: path.trim(),
      allowed_root: allowedRoot.trim(),
    };
    setErrors({});
    setFormError(null);
    try {
      const saved = await createSource.mutateAsync({ hostId, body });
      onSaved(`${LOG_SOURCE_ADDED_PREFIX} ${saved.source.name}`);
    } catch (error) {
      const { errors: found, unmapped } = splitServerFields(
        serverFieldErrors(error),
        LOG_SOURCE_ADD_FIELDS,
      );
      setErrors(found);
      setFormError(
        unmapped ??
          (Object.keys(found).length > 0
            ? null
            : mutationFailureMessage(error, CREATE_LOG_SOURCE_ERROR)),
      );
    }
  };

  const handleSubmit = (event: FormEvent<HTMLFormElement>): void => {
    event.preventDefault();
    void submit();
  };

  return (
    <Modal
      open
      title={ADD_LOG_SOURCE_TITLE}
      onClose={onCancel}
      footer={
        <>
          <Button variant="secondary" onClick={onCancel}>
            {CANCEL_LABEL}
          </Button>
          <Button variant="primary" type="submit" form={formId} loading={pending}>
            {CREATE_LABEL}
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
        <Field label={LABEL_NAME} hint={HINT_LOG_NAME} error={errors.name} required>
          <TextInput
            name="name"
            value={name}
            onChange={(event: ChangeEvent<HTMLInputElement>) => {
              setName(event.target.value);
            }}
            disabled={pending}
          />
        </Field>
        <Field
          label={LABEL_ALLOWED_ROOT}
          hint={HINT_ALLOWED_ROOT}
          error={errors.allowed_root}
          required
        >
          <TextInput
            name="allowed_root"
            value={allowedRoot}
            onChange={(event: ChangeEvent<HTMLInputElement>) => {
              setAllowedRoot(event.target.value);
            }}
            disabled={pending}
          />
        </Field>
        <Field label={LABEL_PATH} hint={HINT_LOG_PATH} error={errors.path} required>
          <TextInput
            name="path"
            value={path}
            onChange={(event: ChangeEvent<HTMLInputElement>) => {
              setPath(event.target.value);
            }}
            disabled={pending}
          />
        </Field>
      </form>
    </Modal>
  );
}

/**
 * The edit-log-source dialog: `PATCH /hosts/{id}/log-sources/{sid}` with
 * `{path}` (plan §0.7.3). `name` and `allowed_root` are not editable — the
 * update body is closed to them — so the dialog shows the source's root and
 * sends only a changed path.
 */
function LogSourceEditDialog({
  hostId,
  source,
  onSaved,
  onCancel,
}: DialogOutcome & { hostId: string; source: LogSource }): ReactElement {
  const updateSource = useUpdateLogSource();
  const formId = useId();
  const [path, setPath] = useState(source.path);
  const [errors, setErrors] = useState<Record<string, string>>({});
  const [formError, setFormError] = useState<string | null>(null);
  const pending = updateSource.isPending;
  const unchanged = path.trim() === source.path;

  const submit = async (): Promise<void> => {
    const trimmedPath = path.trim();
    const found: Record<string, string> = {};
    if (trimmedPath === '') {
      found.path = PATH_REQUIRED_MESSAGE;
    } else if (!trimmedPath.startsWith('/')) {
      found.path = PATH_ABSOLUTE_MESSAGE;
    } else if (hasTraversalSegment(trimmedPath)) {
      found.path = PATH_TRAVERSAL_MESSAGE;
    } else if (!isInsideRoot(trimmedPath, source.allowed_root)) {
      found.path = PATH_OUTSIDE_ROOT_MESSAGE;
    }
    if (Object.keys(found).length > 0) {
      setErrors(found);
      setFormError(null);
      return;
    }
    if (unchanged) {
      return;
    }
    const patch: LogSourceUpdateRequest = { path: trimmedPath };
    setErrors({});
    setFormError(null);
    try {
      const saved = await updateSource.mutateAsync({
        hostId,
        sourceId: source.id,
        patch,
      });
      onSaved(`${LOG_SOURCE_UPDATED_PREFIX} ${saved.source.name}`);
    } catch (error) {
      const { errors: found, unmapped } = splitServerFields(
        serverFieldErrors(error),
        LOG_SOURCE_EDIT_FIELDS,
      );
      setErrors(found);
      setFormError(
        unmapped ??
          (Object.keys(found).length > 0
            ? null
            : mutationFailureMessage(error, UPDATE_LOG_SOURCE_ERROR)),
      );
    }
  };

  const handleSubmit = (event: FormEvent<HTMLFormElement>): void => {
    event.preventDefault();
    void submit();
  };

  return (
    <Modal
      open
      title={EDIT_LOG_SOURCE_TITLE}
      onClose={onCancel}
      footer={
        <>
          <Button variant="secondary" onClick={onCancel}>
            {CANCEL_LABEL}
          </Button>
          <Button
            variant="primary"
            type="submit"
            form={formId}
            loading={pending}
            disabledReason={unchanged ? 'The path has not changed.' : undefined}
          >
            {SAVE_LABEL}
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
        <p style={MUTED_TEXT_STYLE}>
          {`Source: ${source.name}. Confined to ${source.allowed_root}.`}
        </p>
        <Field label={LABEL_PATH} hint={HINT_LOG_PATH} error={errors.path} required>
          <TextInput
            name="path"
            value={path}
            onChange={(event: ChangeEvent<HTMLInputElement>) => {
              setPath(event.target.value);
            }}
            disabled={pending}
          />
        </Field>
      </form>
    </Modal>
  );
}

/** Props of {@link LogSourcesSection}: the host whose sources are edited. */
interface SectionProps {
  /** Id of the host the section is scoped to. */
  hostId: string;
}

/**
 * The log-sources section: the list (`GET /hosts/{id}/log-sources`), the add
 * dialog (`POST`), the enable/disable toggle and the repath dialog (`PATCH`).
 *
 * The API publishes no delete for a log source (plan §0.7.3), so disabling is
 * the supported removal path and the panel says so by offering only enable and
 * disable — a disabled source stays configured and receives no lines.
 */
function LogSourcesSection({ hostId }: SectionProps): ReactElement {
  const sourcesQuery = useLogSources(hostId);
  const updateSource = useUpdateLogSource();
  const [adding, setAdding] = useState(false);
  const [editing, setEditing] = useState<LogSource | null>(null);
  const [toast, setToast] = useState<{ tone: 'success' | 'error'; message: string } | null>(null);

  // The source whose toggle is in flight, so only its row's controls are held.
  const busySourceId =
    updateSource.isPending && updateSource.variables !== undefined
      ? updateSource.variables.sourceId
      : null;

  const toggleEnabled = (source: LogSource): void => {
    const nextEnabled = !source.enabled;
    updateSource.mutate(
      { hostId, sourceId: source.id, patch: { enabled: nextEnabled } },
      {
        onSuccess: () => {
          setToast({
            tone: 'success',
            message: nextEnabled
              ? `${LOG_SOURCE_ENABLED_PREFIX} ${source.name}`
              : `${LOG_SOURCE_DISABLED_PREFIX} ${source.name}`,
          });
        },
        onError: (error) => {
          setToast({
            tone: 'error',
            message: mutationFailureMessage(error, TOGGLE_LOG_SOURCE_ERROR),
          });
        },
      },
    );
  };

  const { ref, density } = useTableDensity<HTMLDivElement>();

  /** A source's state badge: the label carries the state, the fill carries the tone. */
  const enabledBadge = (source: LogSource): ReactElement => (
    <StatusBadge
      tone={source.enabled ? 'up' : 'neutral'}
      label={source.enabled ? ENABLED_LABEL : DISABLED_LABEL}
    />
  );

  /** A source's row controls: the enable/disable toggle and the path editor, which wrap. */
  const rowActions = (source: LogSource): ReactElement => {
    const busy = busySourceId === source.id;
    return (
      <div style={ROW_ACTIONS_STYLE}>
        <Button
          variant="secondary"
          size="sm"
          disabledReason={busy ? "Changing this source's state…" : undefined}
          aria-label={`${source.enabled ? DISABLE_LABEL : ENABLE_LABEL} the log source ${source.name}`}
          onClick={() => {
            toggleEnabled(source);
          }}
        >
          {source.enabled ? DISABLE_LABEL : ENABLE_LABEL}
        </Button>
        <Button
          variant="secondary"
          size="sm"
          disabledReason={busy ? "Changing this source's state…" : undefined}
          aria-label={`${EDIT_PATH_LABEL} of the log source ${source.name}`}
          onClick={() => {
            setEditing(source);
          }}
        >
          {EDIT_PATH_LABEL}
        </Button>
      </div>
    );
  };

  /**
   * The columns the list shows: all five at the wide and medium tiers, where the
   * paths wrap inside their column and the table fits the region; one record per
   * row at the narrow tier.
   */
  const columns: TableColumn<LogSource>[] =
    density === 'narrow'
      ? [
          {
            key: 'record',
            header: ENTRY_LOG_SOURCE,
            render: (source) => (
              <StackedRecord
                fields={[
                  { label: COLUMN_NAME, value: <span style={CELL_STYLE}>{source.name}</span> },
                  { label: COLUMN_PATH, value: <code style={PATH_STYLE}>{source.path}</code> },
                  {
                    label: COLUMN_ALLOWED_ROOT,
                    value: <code style={PATH_STYLE}>{source.allowed_root}</code>,
                  },
                  { label: COLUMN_ENABLED, value: enabledBadge(source) },
                  { label: COLUMN_ACTIONS, value: rowActions(source) },
                ]}
              />
            ),
          },
        ]
      : [
          {
            key: 'name',
            header: COLUMN_NAME,
            render: (source: LogSource) => <span style={CELL_STYLE}>{source.name}</span>,
          },
          {
            key: 'path',
            header: COLUMN_PATH,
            render: (source: LogSource) => <code style={PATH_STYLE}>{source.path}</code>,
          },
          {
            key: 'allowed_root',
            header: COLUMN_ALLOWED_ROOT,
            render: (source: LogSource) => <code style={PATH_STYLE}>{source.allowed_root}</code>,
          },
          {
            key: 'enabled',
            header: COLUMN_ENABLED,
            render: (source: LogSource) => enabledBadge(source),
          },
          {
            key: 'actions',
            header: COLUMN_ACTIONS,
            render: (source: LogSource) => rowActions(source),
          },
        ];

  return (
    <section style={SECTION_STYLE} aria-label={LOG_SOURCES_HEADING}>
      <div style={SECTION_HEADER_STYLE}>
        <h3 style={SECTION_TITLE_STYLE}>{LOG_SOURCES_HEADING}</h3>
        <Button
          variant="primary"
          size="sm"
          onClick={() => {
            setAdding(true);
          }}
        >
          {ADD_LOG_SOURCE_LABEL}
        </Button>
      </div>
      <p style={MUTED_TEXT_STYLE}>{LOG_SOURCES_NOTE}</p>
      <div ref={ref} style={MEASURED_REGION_STYLE}>
        {sourcesQuery.isError ? (
          <StateMessage
            kind="error"
            message={failureMessage(sourcesQuery.error)}
            onRetry={() => {
              void sourcesQuery.refetch();
            }}
          />
        ) : (
          <Table<LogSource>
            columns={columns}
            rows={sourcesQuery.data ?? []}
            rowKey={(source) => String(source.id)}
            loading={sourcesQuery.isLoading}
            empty={NO_LOG_SOURCES_MESSAGE}
            caption={LOG_SOURCES_CAPTION}
          />
        )}
      </div>
      {adding ? (
        <LogSourceDialog
          hostId={hostId}
          onCancel={() => {
            setAdding(false);
          }}
          onSaved={(message) => {
            setAdding(false);
            setToast({ tone: 'success', message });
          }}
        />
      ) : null}
      {editing === null ? null : (
        <LogSourceEditDialog
          key={`edit-log-source-${String(editing.id)}`}
          hostId={hostId}
          source={editing}
          onCancel={() => {
            setEditing(null);
          }}
          onSaved={(message) => {
            setEditing(null);
            setToast({ tone: 'success', message });
          }}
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
    </section>
  );
}

/* ============================================================================
 * Service checks
 * ========================================================================== */

/** The dialog's working copy of one check's fields, all as control text. */
interface CheckDraft {
  kind: ServiceCheckKind;
  target: string;
  port: string;
  path: string;
  interval: string;
}

/** The starting draft of a new check: a tcp probe every 60 seconds. */
function emptyCheckDraft(): CheckDraft {
  return {
    kind: 'tcp',
    target: '',
    port: '',
    path: '',
    interval: String(DEFAULT_INTERVAL_SECONDS),
  };
}

/** The draft of an existing check, so an edit starts from the stored values. */
function draftForCheck(check: ServiceCheck): CheckDraft {
  return {
    kind: check.kind,
    target: check.target,
    port: check.port === null ? '' : String(check.port),
    path: check.path ?? '',
    interval: String(check.interval_seconds),
  };
}

/**
 * The client-side rules of one check, in the backend's own terms (plan §0.7.2,
 * `ServiceCheckCreate`): a target of 1-255 characters with no whitespace or
 * control character, a port required for `tcp` and optional for `http`, a path
 * only for `http`, and an interval of 10-3600 whole seconds.
 */
function validateCheckDraft(draft: CheckDraft): Record<string, string> {
  const found: Record<string, string> = {};
  const target = draft.target.trim();
  if (target === '') {
    found.target = TARGET_REQUIRED_MESSAGE;
  } else if (target.length > MAX_TARGET_LENGTH) {
    found.target = TARGET_LENGTH_MESSAGE;
  } else if (hasForbiddenTextChars(target)) {
    found.target = TARGET_CHARS_MESSAGE;
  }

  const interval = parseWholeNumber(draft.interval);
  if (interval === null || interval < MIN_INTERVAL_SECONDS || interval > MAX_INTERVAL_SECONDS) {
    found.interval_seconds = INTERVAL_MESSAGE;
  }

  const portText = draft.port.trim();
  if (draft.kind === 'tcp') {
    const port = parseWholeNumber(portText);
    if (portText === '') {
      found.port = PORT_REQUIRED_MESSAGE;
    } else if (port === null || port < MIN_PORT || port > MAX_PORT) {
      found.port = PORT_RANGE_MESSAGE;
    }
  } else if (draft.kind === 'http' && portText !== '') {
    const port = parseWholeNumber(portText);
    if (port === null || port < MIN_PORT || port > MAX_PORT) {
      found.port = PORT_RANGE_MESSAGE;
    }
  }

  const checkPath = draft.path.trim();
  if (draft.kind === 'http' && checkPath !== '') {
    if (!checkPath.startsWith('/') || hasForbiddenTextChars(checkPath)) {
      found.path = CHECK_PATH_MESSAGE;
    }
  }
  return found;
}

/** The `POST` body of a validated draft: only the members the kind uses. */
function createCheckBody(draft: CheckDraft): ServiceCheckCreateRequest {
  const body: ServiceCheckCreateRequest = {
    kind: draft.kind,
    target: draft.target.trim(),
    interval_seconds: parseWholeNumber(draft.interval) ?? DEFAULT_INTERVAL_SECONDS,
  };
  const port = parseWholeNumber(draft.port);
  if (draft.kind === 'tcp' || (draft.kind === 'http' && port !== null)) {
    body.port = port;
  }
  if (draft.kind === 'http' && draft.path.trim() !== '') {
    body.path = draft.path.trim();
  }
  return body;
}

/**
 * The `PATCH` body of an edited check: only the members that changed, with an
 * explicit `null` where a nullable member is being cleared — the backend tells
 * an omitted member from a null one (`ServiceCheckUpdate`, plan §0.7.3).
 */
function updateCheckPatch(check: ServiceCheck, draft: CheckDraft): ServiceCheckUpdateRequest {
  const patch: ServiceCheckUpdateRequest = {};
  if (draft.kind !== check.kind) {
    patch.kind = draft.kind;
  }
  const target = draft.target.trim();
  if (target !== check.target) {
    patch.target = target;
  }
  const interval = parseWholeNumber(draft.interval);
  if (interval !== null && interval !== check.interval_seconds) {
    patch.interval_seconds = interval;
  }
  const port = parseWholeNumber(draft.port);
  const nextPort = draft.kind === 'process' ? null : port;
  if (nextPort !== check.port) {
    patch.port = nextPort;
  }
  const nextPath = draft.kind === 'http' && draft.path.trim() !== '' ? draft.path.trim() : null;
  if (nextPath !== check.path) {
    patch.path = nextPath;
  }
  return patch;
}

/** Props of the create/edit service-check dialog. */
interface ServiceCheckDialogProps extends DialogOutcome {
  /** Id of the host the check belongs to. */
  hostId: string;
  /** The check being edited, or `null` when the dialog adds a new one. */
  check: ServiceCheck | null;
}

/**
 * The add/edit service-check dialog. A new check posts `POST
 * /hosts/{id}/service-checks`; an existing one patches `PATCH
 * /hosts/{id}/service-checks/{cid}` with only what changed.
 */
function ServiceCheckDialog({
  hostId,
  check,
  onSaved,
  onCancel,
}: ServiceCheckDialogProps): ReactElement {
  const createCheck = useCreateServiceCheck();
  const updateCheck = useUpdateServiceCheck();
  const formId = useId();
  const [draft, setDraft] = useState<CheckDraft>(() =>
    check === null ? emptyCheckDraft() : draftForCheck(check),
  );
  const [errors, setErrors] = useState<Record<string, string>>({});
  const [formError, setFormError] = useState<string | null>(null);
  const pending = createCheck.isPending || updateCheck.isPending;
  const editing = check !== null;
  const unchanged =
    editing && Object.keys(updateCheckPatch(check, draft)).length === 0;

  const patchDraft = (patch: Partial<CheckDraft>): void => {
    setDraft((current) => ({ ...current, ...patch }));
  };

  const submit = async (): Promise<void> => {
    const found = validateCheckDraft(draft);
    if (Object.keys(found).length > 0) {
      setErrors(found);
      setFormError(null);
      return;
    }
    setErrors({});
    setFormError(null);
    try {
      if (check === null) {
        const saved = await createCheck.mutateAsync({
          hostId,
          body: createCheckBody(draft),
        });
        onSaved(`${CHECK_ADDED_PREFIX} ${saved.check.target}`);
        return;
      }
      const patch = updateCheckPatch(check, draft);
      if (Object.keys(patch).length === 0) {
        return;
      }
      const saved = await updateCheck.mutateAsync({ hostId, checkId: check.id, patch });
      onSaved(`${CHECK_UPDATED_PREFIX} ${saved.check.target}`);
    } catch (error) {
      const { errors: found, unmapped } = splitServerFields(
        serverFieldErrors(error),
        SERVICE_CHECK_FIELDS,
      );
      setErrors(found);
      setFormError(
        unmapped ??
          (Object.keys(found).length > 0
            ? null
            : mutationFailureMessage(
                error,
                check === null ? CREATE_CHECK_ERROR : UPDATE_CHECK_ERROR,
              )),
      );
    }
  };

  const handleSubmit = (event: FormEvent<HTMLFormElement>): void => {
    event.preventDefault();
    void submit();
  };

  return (
    <Modal
      open
      title={editing ? EDIT_CHECK_TITLE : ADD_CHECK_TITLE}
      onClose={onCancel}
      footer={
        <>
          <Button variant="secondary" onClick={onCancel}>
            {CANCEL_LABEL}
          </Button>
          <Button
            variant="primary"
            type="submit"
            form={formId}
            loading={pending}
            disabledReason={
              unchanged && editing ? 'Change a field to save the check.' : undefined
            }
          >
            {editing ? SAVE_LABEL : CREATE_LABEL}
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
        <Field label={LABEL_KIND} hint={HINT_KIND} error={errors.kind} required>
          <Select
            name="kind"
            value={draft.kind}
            onChange={(event: ChangeEvent<HTMLSelectElement>) => {
              const next = CHECK_KINDS.find((candidate) => candidate === event.target.value);
              if (next !== undefined) {
                patchDraft({ kind: next });
              }
            }}
            disabled={pending}
          >
            {CHECK_KINDS.map((kind) => (
              <option key={kind} value={kind}>
                {kind}
              </option>
            ))}
          </Select>
        </Field>
        <Field label={LABEL_TARGET} hint={HINT_TARGET} error={errors.target} required>
          <TextInput
            name="target"
            value={draft.target}
            onChange={(event: ChangeEvent<HTMLInputElement>) => {
              patchDraft({ target: event.target.value });
            }}
            disabled={pending}
          />
        </Field>
        <Field
          label={LABEL_PORT}
          hint={draft.kind === 'process' ? undefined : HINT_PORT}
          error={errors.port}
          required={draft.kind === 'tcp'}
        >
          <TextInput
            name="port"
            inputMode="numeric"
            value={draft.kind === 'process' ? '' : draft.port}
            onChange={(event: ChangeEvent<HTMLInputElement>) => {
              patchDraft({ port: event.target.value });
            }}
            disabled={pending || draft.kind === 'process'}
          />
        </Field>
        <Field
          label={LABEL_CHECK_PATH}
          hint={draft.kind === 'http' ? HINT_CHECK_PATH : undefined}
          error={errors.path}
        >
          <TextInput
            name="path"
            value={draft.kind === 'http' ? draft.path : ''}
            onChange={(event: ChangeEvent<HTMLInputElement>) => {
              patchDraft({ path: event.target.value });
            }}
            disabled={pending || draft.kind !== 'http'}
          />
        </Field>
        <Field label={LABEL_INTERVAL} hint={HINT_INTERVAL} error={errors.interval_seconds} required>
          <TextInput
            name="interval_seconds"
            inputMode="numeric"
            value={draft.interval}
            onChange={(event: ChangeEvent<HTMLInputElement>) => {
              patchDraft({ interval: event.target.value });
            }}
            disabled={pending}
          />
        </Field>
      </form>
    </Modal>
  );
}

/**
 * The service-checks section: the list (`GET /hosts/{id}/service-checks`), the
 * add and edit dialog (`POST`/`PATCH`) and the confirmed removal (`DELETE
 * /hosts/{id}/service-checks/{cid}`).
 *
 * The removal goes through `ConfirmDialog` because a deleted check's history
 * goes with it, and the row's `Remove` button only opens that dialog — the
 * request is issued from the confirm handler alone.
 */
function ServiceChecksSection({ hostId }: SectionProps): ReactElement {
  const checksQuery = useServiceChecks(hostId);
  const deleteCheck = useDeleteServiceCheck();
  const [dialog, setDialog] = useState<{ check: ServiceCheck | null } | null>(null);
  const [removing, setRemoving] = useState<ServiceCheck | null>(null);
  const [toast, setToast] = useState<{ tone: 'success' | 'error'; message: string } | null>(null);

  const confirmRemove = (check: ServiceCheck): void => {
    deleteCheck.mutate(
      { hostId, checkId: check.id },
      {
        onSuccess: () => {
          setToast({ tone: 'success', message: `${CHECK_REMOVED_PREFIX} ${check.target}` });
        },
        onError: (error) => {
          setToast({
            tone: 'error',
            message: mutationFailureMessage(error, DELETE_CHECK_ERROR),
          });
        },
        onSettled: () => {
          setRemoving(null);
        },
      },
    );
  };

  const { ref, density } = useTableDensity<HTMLDivElement>();

  /** A check's row controls: the editor and the confirmed removal, which wrap. */
  const rowActions = (check: ServiceCheck): ReactElement => (
    <div style={ROW_ACTIONS_STYLE}>
      <Button
        variant="secondary"
        size="sm"
        aria-label={`${EDIT_LABEL} the service check for ${check.target}`}
        onClick={() => {
          setDialog({ check });
        }}
      >
        {EDIT_LABEL}
      </Button>
      <Button
        variant="danger"
        size="sm"
        aria-label={`${REMOVE_CHECK_LABEL} the service check for ${check.target}`}
        onClick={() => {
          setRemoving(check);
        }}
      >
        {REMOVE_CHECK_LABEL}
      </Button>
    </div>
  );

  /**
   * The columns the list shows: all six at the wide and medium tiers, where the
   * path wraps inside its column and the table fits the region (the medium
   * minimum is 442 px of the 496 px floor); one record per row at the narrow
   * tier.
   */
  const columns: TableColumn<ServiceCheck>[] =
    density === 'narrow'
      ? [
          {
            key: 'record',
            header: ENTRY_SERVICE_CHECK,
            render: (check) => (
              <StackedRecord
                fields={[
                  { label: COLUMN_KIND, value: <span style={CELL_STYLE}>{check.kind}</span> },
                  {
                    label: COLUMN_TARGET,
                    value: <span style={CELL_STYLE}>{check.target}</span>,
                  },
                  {
                    label: COLUMN_PORT,
                    value:
                      check.port === null ? (
                        <span style={MISSING_VALUE_STYLE}>{MISSING_VALUE}</span>
                      ) : (
                        <span style={CELL_STYLE}>{String(check.port)}</span>
                      ),
                  },
                  {
                    label: COLUMN_CHECK_PATH,
                    value:
                      check.path === null ? (
                        <span style={MISSING_VALUE_STYLE}>{MISSING_VALUE}</span>
                      ) : (
                        <code style={PATH_STYLE}>{check.path}</code>
                      ),
                  },
                  {
                    label: COLUMN_INTERVAL,
                    value: (
                      <span style={CELL_STYLE}>{`${String(check.interval_seconds)} s`}</span>
                    ),
                  },
                  { label: COLUMN_ACTIONS, value: rowActions(check) },
                ]}
              />
            ),
          },
        ]
      : [
          {
            key: 'kind',
            header: COLUMN_KIND,
            render: (check: ServiceCheck) => <span style={CELL_STYLE}>{check.kind}</span>,
          },
          {
            key: 'target',
            header: COLUMN_TARGET,
            render: (check: ServiceCheck) => <span style={CELL_STYLE}>{check.target}</span>,
          },
          {
            key: 'port',
            header: COLUMN_PORT,
            render: (check: ServiceCheck) =>
              check.port === null ? (
                <span style={MISSING_VALUE_STYLE}>{MISSING_VALUE}</span>
              ) : (
                <span style={CELL_STYLE}>{String(check.port)}</span>
              ),
          },
          {
            key: 'path',
            header: COLUMN_CHECK_PATH,
            render: (check: ServiceCheck) =>
              check.path === null ? (
                <span style={MISSING_VALUE_STYLE}>{MISSING_VALUE}</span>
              ) : (
                <code style={PATH_STYLE}>{check.path}</code>
              ),
          },
          {
            key: 'interval',
            header: COLUMN_INTERVAL,
            render: (check: ServiceCheck) => (
              <span style={CELL_STYLE}>{`${String(check.interval_seconds)} s`}</span>
            ),
          },
          {
            key: 'actions',
            header: COLUMN_ACTIONS,
            render: (check: ServiceCheck) => rowActions(check),
          },
        ];

  return (
    <section style={SECTION_STYLE} aria-label={SERVICE_CHECKS_HEADING}>
      <div style={SECTION_HEADER_STYLE}>
        <h3 style={SECTION_TITLE_STYLE}>{SERVICE_CHECKS_HEADING}</h3>
        <Button
          variant="primary"
          size="sm"
          onClick={() => {
            setDialog({ check: null });
          }}
        >
          {ADD_CHECK_LABEL}
        </Button>
      </div>
      <p style={MUTED_TEXT_STYLE}>{SERVICE_CHECKS_NOTE}</p>
      <div ref={ref} style={MEASURED_REGION_STYLE}>
        {checksQuery.isError ? (
          <StateMessage
            kind="error"
            message={failureMessage(checksQuery.error)}
            onRetry={() => {
              void checksQuery.refetch();
            }}
          />
        ) : (
          <Table<ServiceCheck>
            columns={columns}
            rows={checksQuery.data ?? []}
            rowKey={(check) => String(check.id)}
            loading={checksQuery.isLoading}
            empty={NO_SERVICE_CHECKS_MESSAGE}
            caption={SERVICE_CHECKS_CAPTION}
          />
        )}
      </div>
      {dialog === null ? null : (
        <ServiceCheckDialog
          key={dialog.check === null ? 'add-check' : `edit-check-${String(dialog.check.id)}`}
          hostId={hostId}
          check={dialog.check}
          onCancel={() => {
            setDialog(null);
          }}
          onSaved={(message) => {
            setDialog(null);
            setToast({ tone: 'success', message });
          }}
        />
      )}
      {removing === null ? null : (
        <ConfirmDialog
          open
          title={`Remove the service check for ${removing.target}?`}
          body={
            <>
              Removing this {removing.kind} check stops the agent probing {removing.target} and
              deletes the check from the host&apos;s configuration. The discovered service itself
              and its health history are not touched.
            </>
          }
          confirmLabel={REMOVE_CHECK_LABEL}
          pending={deleteCheck.isPending}
          onConfirm={() => {
            confirmRemove(removing);
          }}
          onCancel={() => {
            setRemoving(null);
          }}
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
    </section>
  );
}

/* ============================================================================
 * Deployment targets
 * ========================================================================== */

/**
 * The add-deployment-target dialog: `POST /hosts/{id}/deployment-targets` with
 * the target's fields (plan §0.7.3). A `compose` target requires its compose
 * file and a `systemd` target refuses one, matching the backend's own
 * cross-field rule (`DeploymentTargetCreate`, plan §0.7.2).
 */
function DeploymentTargetDialog({
  hostId,
  onSaved,
  onCancel,
}: DialogOutcome & { hostId: string }): ReactElement {
  const createTarget = useCreateDeploymentTarget();
  const formId = useId();
  const [repoPath, setRepoPath] = useState('');
  const [remote, setRemote] = useState(DEFAULT_REMOTE);
  const [branch, setBranch] = useState(DEFAULT_BRANCH);
  const [serviceKind, setServiceKind] = useState<ServiceKind>(DEFAULT_SERVICE_KIND);
  const [serviceName, setServiceName] = useState('');
  const [composeFile, setComposeFile] = useState('');
  const [errors, setErrors] = useState<Record<string, string>>({});
  const [formError, setFormError] = useState<string | null>(null);
  const pending = createTarget.isPending;

  const validate = (): Record<string, string> => {
    const found: Record<string, string> = {};
    const path = repoPath.trim();
    if (path === '') {
      found.repo_path = 'Enter the absolute path of the checkout on the host.';
    } else if (!path.startsWith('/')) {
      found.repo_path = 'The repository path must be an absolute path starting with /.';
    } else if (hasTraversalSegment(path)) {
      found.repo_path = 'The repository path must not contain a ".." segment.';
    }
    if (remote.trim() === '') {
      found.remote = 'Enter the git remote name.';
    }
    if (branch.trim() === '') {
      found.branch = 'Enter the branch the target tracks.';
    }
    const service = serviceName.trim();
    if (service === '') {
      found.service_name = SERVICE_NAME_REQUIRED_MESSAGE;
    }
    if (serviceKind === 'compose') {
      const compose = composeFile.trim();
      if (compose === '') {
        found.compose_file = COMPOSE_FILE_REQUIRED_MESSAGE;
      } else if (!compose.startsWith('/')) {
        found.compose_file = 'The compose file must be an absolute path starting with /.';
      } else if (hasTraversalSegment(compose)) {
        found.compose_file = 'The compose file must not contain a ".." segment.';
      }
    }
    return found;
  };

  const submit = async (): Promise<void> => {
    const found = validate();
    if (Object.keys(found).length > 0) {
      setErrors(found);
      setFormError(null);
      return;
    }
    const body: DeploymentTargetCreateRequest = {
      repo_path: repoPath.trim(),
      remote: remote.trim(),
      branch: branch.trim(),
      service_kind: serviceKind,
      service_name: serviceName.trim(),
      compose_file: serviceKind === 'compose' ? composeFile.trim() : null,
    };
    setErrors({});
    setFormError(null);
    try {
      const saved = await createTarget.mutateAsync({ hostId, body });
      onSaved(`${TARGET_ADDED_PREFIX} ${saved.target.repo_path}`);
    } catch (error) {
      const { errors: found, unmapped } = splitServerFields(
        serverFieldErrors(error),
        DEPLOYMENT_TARGET_FIELDS,
      );
      setErrors(found);
      setFormError(
        unmapped ??
          (Object.keys(found).length > 0
            ? null
            : mutationFailureMessage(error, CREATE_TARGET_ERROR)),
      );
    }
  };

  const handleSubmit = (event: FormEvent<HTMLFormElement>): void => {
    event.preventDefault();
    void submit();
  };

  return (
    <Modal
      open
      title={ADD_TARGET_TITLE}
      onClose={onCancel}
      footer={
        <>
          <Button variant="secondary" onClick={onCancel}>
            {CANCEL_LABEL}
          </Button>
          <Button variant="primary" type="submit" form={formId} loading={pending}>
            {CREATE_LABEL}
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
        <Field label={LABEL_REPO_PATH} hint={HINT_REPO_PATH} error={errors.repo_path} required>
          <TextInput
            name="repo_path"
            value={repoPath}
            onChange={(event: ChangeEvent<HTMLInputElement>) => {
              setRepoPath(event.target.value);
            }}
            disabled={pending}
          />
        </Field>
        <Field label={LABEL_REMOTE} hint={HINT_REMOTE} error={errors.remote} required>
          <TextInput
            name="remote"
            value={remote}
            onChange={(event: ChangeEvent<HTMLInputElement>) => {
              setRemote(event.target.value);
            }}
            disabled={pending}
          />
        </Field>
        <Field label={LABEL_BRANCH} hint={HINT_BRANCH} error={errors.branch} required>
          <TextInput
            name="branch"
            value={branch}
            onChange={(event: ChangeEvent<HTMLInputElement>) => {
              setBranch(event.target.value);
            }}
            disabled={pending}
          />
        </Field>
        <Field label={LABEL_SERVICE_KIND} error={errors.service_kind} required>
          <Select
            name="service_kind"
            value={serviceKind}
            onChange={(event: ChangeEvent<HTMLSelectElement>) => {
              const next = SERVICE_KINDS.find((candidate) => candidate === event.target.value);
              if (next !== undefined) {
                setServiceKind(next);
              }
            }}
            disabled={pending}
          >
            {SERVICE_KINDS.map((kind) => (
              <option key={kind} value={kind}>
                {kind}
              </option>
            ))}
          </Select>
        </Field>
        <Field label={LABEL_SERVICE_NAME} hint={HINT_SERVICE_NAME} error={errors.service_name} required>
          <TextInput
            name="service_name"
            value={serviceName}
            onChange={(event: ChangeEvent<HTMLInputElement>) => {
              setServiceName(event.target.value);
            }}
            disabled={pending}
          />
        </Field>
        <Field label={LABEL_COMPOSE_FILE} hint={HINT_COMPOSE_FILE} error={errors.compose_file}>
          <TextInput
            name="compose_file"
            value={serviceKind === 'compose' ? composeFile : ''}
            onChange={(event: ChangeEvent<HTMLInputElement>) => {
              setComposeFile(event.target.value);
            }}
            disabled={pending || serviceKind !== 'compose'}
          />
        </Field>
      </form>
    </Modal>
  );
}

/**
 * The deployment-targets section: the list (`GET
 * /hosts/{id}/deployment-targets`) and the add dialog (`POST`). The API
 * publishes no delete or edit for a target (plan §0.7.3), so adding is the one
 * action offered — a stored target is addressable by every later deploy.
 */
function DeploymentTargetsSection({ hostId }: SectionProps): ReactElement {
  const targetsQuery = useDeploymentTargets(hostId);
  const [adding, setAdding] = useState(false);
  const [toast, setToast] = useState<{ tone: 'success' | 'error'; message: string } | null>(null);

  const { ref, density } = useTableDensity<HTMLDivElement>();

  /** The compose file cell: the mono path, or the stated placeholder when the target sets none. */
  const composeFileCell = (target: DeploymentTarget): ReactElement =>
    target.compose_file === null ? (
      <span style={MISSING_VALUE_STYLE}>{MISSING_VALUE}</span>
    ) : (
      <code style={PATH_STYLE}>{target.compose_file}</code>
    );

  /**
   * The columns the list shows, by density tier:
   *
   * - `wide` (region ≥ 1024 px): all six columns as they were, the paths
   *   wrapping inside their columns; the table's minimum is the 597 px header
   *   row, well inside the 1032 px region a 1280 px viewport gives it.
   * - `medium` (≥ 496 px): four columns — the repository path bounded with the
   *   remote folded beneath it, Branch, the service with its kind beneath it and
   *   the bounded compose file. Folding the kind under the service keeps a
   *   fifth header out of the table's minimum, which leaves the table inside the
   *   496 px floor and the 520 px region a 768 px viewport gives the card.
   * - `narrow` (< 496 px): one column whose record carries every field.
   */
  const columns: TableColumn<DeploymentTarget>[] =
    density === 'wide'
      ? [
          {
            key: 'repo_path',
            header: COLUMN_REPO_PATH,
            render: (target: DeploymentTarget) => <code style={PATH_STYLE}>{target.repo_path}</code>,
          },
          {
            key: 'remote',
            header: COLUMN_REMOTE,
            render: (target: DeploymentTarget) => <span style={CELL_STYLE}>{target.remote}</span>,
          },
          {
            key: 'branch',
            header: COLUMN_BRANCH,
            render: (target: DeploymentTarget) => <span style={CELL_STYLE}>{target.branch}</span>,
          },
          {
            key: 'service_kind',
            header: COLUMN_SERVICE_KIND,
            render: (target: DeploymentTarget) => (
              <span style={CELL_STYLE}>{target.service_kind}</span>
            ),
          },
          {
            key: 'service_name',
            header: COLUMN_SERVICE_NAME,
            render: (target: DeploymentTarget) => (
              <span style={CELL_STYLE}>{target.service_name}</span>
            ),
          },
          {
            key: 'compose_file',
            header: COLUMN_COMPOSE_FILE,
            render: (target: DeploymentTarget) => composeFileCell(target),
          },
        ]
      : density === 'medium'
        ? [
            {
              key: 'repo_path',
              width: '30%',
              header: COLUMN_REPO_PATH,
              render: (target) => (
                <StackedLines>
                  <TruncatedText
                    text={target.repo_path}
                    maxInlineSize={MEDIUM_REPO_CAP}
                    style={TRUNCATED_PATH_STYLE}
                  />
                  <TruncatedText
                    text={target.remote}
                    maxInlineSize={MEDIUM_REMOTE_CAP}
                    style={SECONDARY_TEXT_STYLE}
                  />
                </StackedLines>
              ),
            },
            {
              key: 'branch',
              width: '18%',
              header: COLUMN_BRANCH,
              render: (target) => (
                <TruncatedText text={target.branch} maxInlineSize={MEDIUM_BRANCH_CAP} />
              ),
            },
            {
              key: 'service_name',
              width: '22%',
              header: COLUMN_SERVICE_NAME,
              render: (target) => (
                <StackedLines>
                  <TruncatedText text={target.service_name} maxInlineSize={MEDIUM_SERVICE_CAP} />
                  <span style={SECONDARY_TEXT_STYLE}>{target.service_kind}</span>
                </StackedLines>
              ),
            },
            {
              key: 'compose_file',
              width: '30%',
              header: COLUMN_COMPOSE_FILE,
              render: (target) =>
                target.compose_file === null ? (
                  <span style={MISSING_VALUE_STYLE}>{MISSING_VALUE}</span>
                ) : (
                  <TruncatedText
                    text={target.compose_file}
                    maxInlineSize={MEDIUM_COMPOSE_CAP}
                    style={TRUNCATED_PATH_STYLE}
                  />
                ),
            },
          ]
        : [
            {
              key: 'record',
              header: ENTRY_DEPLOYMENT_TARGET,
              render: (target) => (
                <StackedRecord
                  fields={[
                    {
                      label: COLUMN_REPO_PATH,
                      value: <code style={PATH_STYLE}>{target.repo_path}</code>,
                    },
                    { label: COLUMN_REMOTE, value: <span style={CELL_STYLE}>{target.remote}</span> },
                    { label: COLUMN_BRANCH, value: <span style={CELL_STYLE}>{target.branch}</span> },
                    {
                      label: COLUMN_SERVICE_KIND,
                      value: <span style={CELL_STYLE}>{target.service_kind}</span>,
                    },
                    {
                      label: COLUMN_SERVICE_NAME,
                      value: <span style={CELL_STYLE}>{target.service_name}</span>,
                    },
                    { label: COLUMN_COMPOSE_FILE, value: composeFileCell(target) },
                  ]}
                />
              ),
            },
          ];

  return (
    <section style={SECTION_STYLE} aria-label={DEPLOYMENT_TARGETS_HEADING}>
      <div style={SECTION_HEADER_STYLE}>
        <h3 style={SECTION_TITLE_STYLE}>{DEPLOYMENT_TARGETS_HEADING}</h3>
        <Button
          variant="primary"
          size="sm"
          onClick={() => {
            setAdding(true);
          }}
        >
          {ADD_TARGET_LABEL}
        </Button>
      </div>
      <p style={MUTED_TEXT_STYLE}>{DEPLOYMENT_TARGETS_NOTE}</p>
      <div ref={ref} style={MEASURED_REGION_STYLE}>
        {targetsQuery.isError ? (
          <StateMessage
            kind="error"
            message={failureMessage(targetsQuery.error)}
            onRetry={() => {
              void targetsQuery.refetch();
            }}
          />
        ) : (
          <Table<DeploymentTarget>
            columns={columns}
            rows={targetsQuery.data ?? []}
            rowKey={(target) => String(target.id)}
            loading={targetsQuery.isLoading}
            empty={NO_DEPLOYMENT_TARGETS_MESSAGE}
            caption={DEPLOYMENT_TARGETS_CAPTION}
          />
        )}
      </div>
      {adding ? (
        <DeploymentTargetDialog
          hostId={hostId}
          onCancel={() => {
            setAdding(false);
          }}
          onSaved={(message) => {
            setAdding(false);
            setToast({ tone: 'success', message });
          }}
        />
      ) : null}
      {toast === null ? null : (
        <Toast
          tone={toast.tone}
          message={toast.message}
          onDismiss={() => {
            setToast(null);
          }}
        />
      )}
    </section>
  );
}

/* ============================================================================
 * Panel
 * ========================================================================== */

/**
 * The host whose configuration read `queryKey` names, or `null` for any other
 * cache entry. Matches the three keys the panel's own lists are cached under —
 * `queryKeys.hostLogSources`, `hostServiceChecks` and `hostDeploymentTargets`
 * for one host — so a read of another host's detail, containers or metrics is
 * not mistaken for configuration this panel was showing.
 */
function configuredHostOf(queryKey: unknown): string | null {
  if (!Array.isArray(queryKey)) {
    return null;
  }
  const hostId: unknown = queryKey[1];
  if (queryKey[0] !== 'host' || typeof hostId !== 'string') {
    return null;
  }
  const configurationKeys: readonly (readonly unknown[])[] = [
    queryKeys.hostLogSources(hostId),
    queryKeys.hostServiceChecks(hostId),
    queryKeys.hostDeploymentTargets(hostId),
  ];
  const matches = configurationKeys.some(
    (key) => key.length === queryKey.length && key.every((part, index) => part === queryKey[index]),
  );
  return matches ? hostId : null;
}

/**
 * The host-configuration panel of the admin-only `/settings` screen. Takes no
 * props: it reads the fleet list through `useHosts()` for the picker and then
 * hands the chosen host id to the three sections, each of which mounts its own
 * reads and writes.
 *
 * The picker starts on the fleet's first host and follows the operator's choice
 * from then on. While the fleet is loading, empty or refused the panel says so
 * instead of rendering a picker with nothing to choose or a blank section.
 */
export function HostConfigPanel(): ReactElement {
  const hostsQuery = useHosts();
  const queryClient = useQueryClient();
  const [selectedHostId, setSelectedHostId] = useState<string | null>(null);
  // Hosts this panel has watched leave the cache, so the panel stops offering
  // and reading them the moment their deletion lands.
  const [removedHostIds, setRemovedHostIds] = useState<ReadonlySet<string>>(
    () => new Set<string>(),
  );
  // Derived during render: a removed host is gone before the fleet list says
  // so, so it is filtered out of the picker and the fallback alike.
  const hosts: readonly HostSummary[] = (hostsQuery.data ?? []).filter(
    (host) => !removedHostIds.has(host.id),
  );

  // Derived during render: an unselected panel configures the fleet's first
  // host, and a host that vanished from the list falls back to whatever is first
  // rather than holding the sections on an id the API no longer knows.
  const chosen =
    hosts.find((host) => host.id === selectedHostId) ?? (hosts.length > 0 ? hosts[0] : undefined);
  const hostId = chosen?.id ?? null;

  // `useDeleteHost` removes the deleted host's cached subtree the moment the
  // DELETE succeeds and then invalidates the fleet list, whose answer lags
  // behind. The panel's own three reads are destroyed with that subtree, and a
  // mounted list would re-create and re-read them for a host that no longer
  // exists — a `404` on the deployment targets and two aborted requests — for as
  // long as the fleet list takes to answer. The removal is therefore the
  // earliest authoritative sign that the configured host is gone, ahead of the
  // fleet list, so the panel drops it here instead of waiting for that refetch.
  //
  // Only the configured host's reads are watched, and they are observed for as
  // long as the host is configured: garbage collection removes only unobserved
  // queries, so nothing but the delete hook takes them out of the cache and a
  // host that still exists can never be mistaken for a deleted one. Ids are
  // minted per host and never reused, so a remembered id cannot shadow a host
  // that is enrolled later.
  useEffect(() => {
    if (hostId === null) {
      return undefined;
    }
    return queryClient.getQueryCache().subscribe((event) => {
      if (event.type !== 'removed' || configuredHostOf(event.query.queryKey) !== hostId) {
        return;
      }
      setRemovedHostIds((current) =>
        current.has(hostId) ? current : new Set(current).add(hostId),
      );
    });
  }, [hostId, queryClient]);

  return (
    <Card title={PANEL_TITLE}>
      <div style={BODY_STYLE}>
        <p style={MUTED_TEXT_STYLE}>{PANEL_LEAD}</p>
        {hostsQuery.isError ? (
          <StateMessage
            kind="error"
            message={failureMessage(hostsQuery.error)}
            onRetry={() => {
              void hostsQuery.refetch();
            }}
          />
        ) : hostsQuery.isLoading ? (
          <StateMessage kind="loading" message="Loading the fleet list…" />
        ) : hosts.length === 0 ? (
          <StateMessage kind="empty" message={NO_HOSTS_MESSAGE} />
        ) : (
          <>
            <div style={PICKER_STYLE}>
              <Field label={HOST_LABEL} hint={HOST_HINT}>
                <Select
                  name="host"
                  value={hostId ?? ''}
                  onChange={(event: ChangeEvent<HTMLSelectElement>) => {
                    setSelectedHostId(event.target.value === '' ? null : event.target.value);
                  }}
                >
                  {hosts.map((host) => (
                    <option key={host.id} value={host.id}>
                      {host.name}
                    </option>
                  ))}
                </Select>
              </Field>
            </div>
            {hostId === null ? null : (
              <>
                <LogSourcesSection hostId={hostId} />
                <ServiceChecksSection hostId={hostId} />
                <DeploymentTargetsSection hostId={hostId} />
              </>
            )}
          </>
        )}
      </div>
    </Card>
  );
}

/**
 * Default export alongside the named one, matching the settings folder's
 * convention, so either import style resolves to the same panel.
 */
export default HostConfigPanel;
