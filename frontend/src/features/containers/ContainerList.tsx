/**
 * ContainerList — one host's live container inventory (plan 0.6.2, 0.7.1,
 * 0.7.3, 0.7.5, 0.10.2 feature 3).
 *
 * `Host detail → Containers` answers "what is running here, and how do I fix it
 * fast". The table reads `GET /api/v1/hosts/{id}/containers?all=true` through
 * `useContainers`, so a stopped container stays on screen with its state
 * visible rather than being hidden: the state an operator is usually looking
 * for is the one that exited (plan 0.1.2, 0.7.3). The 15-second cadence and the
 * immediate refetch a finished action triggers belong to the query layer and
 * the stream hook (plan 0.4.5); this file adds no interval of its own and keeps
 * no copy of the rows — server state stays in TanStack Query and is read from
 * the cache on render (plan 0.14.1).
 *
 * The table folds to the box it is drawn in. Its wrapper is measured with a
 * `ResizeObserver`, and a box narrower than
 * `CONTAINER_LIST_COMPACT_BREAKPOINT_PX` gets one `Container` column whose
 * cell stacks the container's whole identity: the name block beside the state
 * badge, then the labelled image, ports, uptime and labels, then the row's
 * controls. The seven columns cannot serve that box: at a 375 px viewport the
 * card body measures 279 px while the seven columns need about 960 px, so the
 * ACTIONS column pinned to the scroller's trailing edge (`pin: 'end'`, opaque
 * and sticky) covers the STATE column at rest and the operator cannot read the
 * state the tab exists to show (plan 0.7.5). Above the breakpoint the seven
 * columns keep their own layout, pin included — a 768 px viewport leaves a
 * 520 px body — and an unmeasured box stays wide, so the first paint and a
 * host without `ResizeObserver` render the seven-column table unchanged, the
 * rule `LogSearch`'s results table follows.
 *
 * Four states are distinct, and the two failures the control plane separates
 * are two different sentences under one heading, `runtime unavailable`
 * (plan 0.7.5):
 *
 * - `agent_offline` — the host has no live control channel, so the container
 *   runtime on it cannot be asked anything.
 * - `agent_error` (and `runtime_unavailable`) — the agent answered, and the
 *   Docker daemon on that host could not be reached.
 *
 * Neither may degrade into an empty table: a host whose daemon is unreachable
 * must never look merely quiet. Both offer a retry, and a failure during a
 * refetch keeps the rows already on screen with the error above them instead
 * of blanking the panel (plan 0.7.5, 0.14.1). A read that has settled in such
 * a failure is not polled: the sentence and its Retry are the error state the
 * surface designs (plan 0.7.5), while the 15 s cadence governs the live read
 * (plan 0.4.5) and resumes with the first success. The operator is not the
 * only way out of that state either — the host row the host-detail route
 * already polls carries `last_report_at`, so the first report after the
 * failure re-arms the read on its own, exactly as the operator's Retry/Refresh
 * or a refetch a push invalidation starts does. A failed read that holds no
 * rows keeps its sentence through any such request as well: query-core clears
 * `error` and reports `status: 'pending'` when it fetches a query that has no
 * `data` (`fetchState`), so the last failure is retained here for the length of
 * the request rather than letting the panel fall back to a loading table.
 *
 * What the component owns besides the table:
 *
 * - The row action cell, which is `ContainerActions`; this file starts no
 *   lifecycle mutation itself (plan 0.6.2).
 * - The container log drawer, opened by a row's Logs action and keyed by the
 *   selected container, over `WS /api/v1/hosts/{id}/containers/{cid}/logs`.
 * - The pull-image form for this host, mounted only for operator and above
 *   because `POST /api/v1/hosts/{id}/images/pull` requires that role (plan
 *   0.7.3): `RoleGate required="operator"` wraps the mount, so a viewer reads
 *   the gate's "Requires the operator role" reason instead of a control that
 *   could only answer 403, the same way every sibling operator mutation is
 *   gated (plan 0.3.2, 0.7.5). For an operator the form is inert while the
 *   runtime is unavailable so a pull is never offered against a host that
 *   cannot answer. Its note is the same cause the panel states, from the same
 *   error code, so the card cannot name a cause that contradicts the sentence
 *   above it.
 *
 * Colour is reserved for status (plan 0.7.5): a state badge wears the tone of
 * the container's state, and an unknown daemon state is neutral while still
 * showing the raw text the daemon reported. Every colour, length, radius and
 * font value comes from `theme.ts` (plan 0.6.5); `Table`, `Card`, `StatusBadge`,
 * `StateMessage` and `Button` are the only primitives drawn here, and this file
 * writes no colour, spacing, radius or font literal of its own outside the
 * constants below that carry plan-mandated sentences and unit conversions.
 */
import { useCallback, useEffect, useMemo, useState } from 'react';
import type { CSSProperties, ReactElement } from 'react';
import { useQuery } from '@tanstack/react-query';

import { ApiRequestError } from '../../api/client';
import { hostDetailQueryOptions, useContainers } from '../../api/queries';
import type { Container, ContainerPort, HostDetailResponse } from '../../api/types';
import { StatusBadge } from '../../components/ui/Badge';
import type { StatusTone } from '../../components/ui/Badge';
import { Button } from '../../components/ui/Button';
import { Card } from '../../components/ui/Card';
import { StateMessage } from '../../components/ui/StateMessage';
import { Table } from '../../components/ui/Table';
import type { TableColumn } from '../../components/ui/Table';
import {
  colors,
  fonts,
  fontSizes,
  fontWeights,
  lineHeight,
  radii,
  space,
  spacePx,
  tracking,
} from '../../theme';
import { RoleGate } from '../auth/RoleGate';
import { ContainerActions } from './ContainerActions';
import { ContainerLogDrawer } from './ContainerLogDrawer';
import { ImagePullForm } from './ImagePullForm';

/* ============================================================================
 * Public props
 * ========================================================================== */

/** Props of {@link ContainerList}. */
export interface ContainerListProps {
  /** The host whose containers are listed; the request and its audit rows are scoped to it. */
  hostId: string;
  /**
   * Called when a row's Logs action opens the log drawer, beside the drawer
   * this component mounts itself, so a surrounding screen can mirror which
   * container is open without owning the socket.
   */
  onOpenLogs?: (container: Container) => void;
  /**
   * Id of the container whose log drawer the surrounding screen considers open;
   * that row is marked. When it is omitted or `null`, the row this component
   * opened the drawer for is marked instead.
   */
  selectedContainerId?: string | null;
}

/* ============================================================================
 * Wording and fixed values — copy and plan constants, no design values
 * ========================================================================== */

/** Panel heading; `Card` renders it as the section's `<h2>`. */
const CARD_TITLE = 'Containers';

/** Accessible name of the table, rendered as its `<caption>`. */
const TABLE_CAPTION = 'Containers on this host';

/** The one extra control this file adds; it calls `refetch` and never polls. */
const REFRESH_LABEL = 'Refresh';

/** In-flight indicator shown beside Refresh while a poll or a manual refetch runs. */
const REFRESHING_LABEL = 'refreshing';

/** Empty-state sentence of the table (plan 0.7.5), shown through `Table`'s `empty` prop. */
const EMPTY_MESSAGE = 'No containers on this host.';

/** Shown when the component is rendered with no host id at all. */
const NO_HOST_MESSAGE = 'No host selected.';

/**
 * The two failure sentences plan 0.7.5 fixes for the container surface: each
 * names the surface that failed, so an operator can tell a missing agent
 * channel from an unreachable daemon without reading a status code.
 */
const AGENT_OFFLINE_MESSAGE =
  "Runtime unavailable — this host's agent is not connected, so container state cannot be read.";
const DAEMON_UNREACHABLE_MESSAGE =
  'Runtime unavailable — the Docker daemon on this host could not be reached.';

/**
 * The short form of those two causes for the pull card, where the note is a
 * hint beside the control rather than a sentence about the table: the same
 * distinction, so the card and the panel never name different causes for one
 * failure (plan 0.7.5, 0.14.1).
 */
const AGENT_OFFLINE_PULL_REASON = "The host's agent is not connected";
const DAEMON_UNREACHABLE_PULL_REASON = "The host's Docker daemon could not be reached";

/** Fallback when the backend sent no message of its own. */
const FALLBACK_ERROR_MESSAGE = 'Containers could not be read from this host.';

/** Placeholder for an absent value: never a blank cell, never the word "null". */
const PLACEHOLDER = '—';

/** Digest note when the daemon reported the image without one (plan 0.4.2 payload). */
const DIGEST_UNREPORTED = 'digest not reported';

/** Label the state badge carries when the daemon reported no state text at all. */
const UNKNOWN_STATE_LABEL = 'unknown';

/** Marks the row whose log drawer is open, so selection is not colour alone. */
const SELECTED_NOTE = 'selected';

/** Column headers of the wide table, in display order. */
const COLUMN_HEADERS = {
  name: 'Name',
  state: 'State',
  image: 'Image',
  ports: 'Ports',
  uptime: 'Uptime',
  labels: 'Labels',
  actions: 'Actions',
} as const;

/**
 * Header of the compact layout's single column: one cell carries the row's
 * whole identity — name, state and the labelled facts — so it is named for
 * what it holds rather than for any one field of the wide table.
 */
const COMPACT_COLUMN_HEADER = 'Container';

/**
 * Column widths, as percentages of the table: layout geometry rather than
 * design values, forwarded verbatim by `Table` to the header and body cells.
 *
 * The six data columns claim 62 % between them and hand the remainder to the
 * actions column, which carries no percentage of its own. `Table` lays the grid
 * out `auto`, so a percentage is a floor and a column whose content is wider
 * keeps its content width: among the six, only `ports` and `uptime` actually
 * follow their percentage at desktop width. Measured on a 1280 px viewport in
 * the 1032 px card: the actions column takes about 286 px — enough for the four
 * controls on one row (249.45 px) with room to spare — and the table sits
 * inside the card with no horizontal scroll. At 768 the six data columns are
 * already at their content width, so the pinned actions column collapses to
 * its own floor (about 96 px, the widest single control) and the data columns
 * keep 82 % of the scroll region visible beside it (plan 0.7.5). A box
 * narrower than `CONTAINER_LIST_COMPACT_BREAKPOINT_PX` — the 279 px a 375 px
 * viewport leaves inside the card — no longer draws these seven columns at
 * all: 279 px leaves too little beside the 96 px pin for the state to be read,
 * so the compact single column takes over there.
 */
const COLUMN_WIDTHS = {
  name: '14%',
  state: '8%',
  image: '13%',
  ports: '9%',
  uptime: '9%',
  labels: '9%',
} as const;

/** Characters of the container id shown beneath its name; the full id stays in `title`. */
const SHORT_ID_LENGTH = 12;

/** Hex characters of a `sha256:` digest shown in the Image cell; the full value stays in `title`. */
const DIGEST_HEX_LENGTH = 12;

/** Digest algorithm prefix the daemon places after `@` in `image`. */
const DIGEST_PREFIX = 'sha256:';

/** Label pairs shown before the overflow count. */
const MAX_LABELS = 3;

/** Lines of backlog the log drawer requests on connect (plan 0.7.3 `?tail=`). */
const TAIL_LINES = 200;

/** The `ip` placeholder Docker reports for a mapping published on every address. */
const DEFAULT_PUBLISH_ADDRESS = '0.0.0.0';

/**
 * Error codes that mean the container runtime on this host cannot be read: no
 * control channel (`agent_offline`), the agent refusing or failing the daemon
 * call (`agent_error`) or the daemon itself being unusable
 * (`runtime_unavailable`) — the three availability codes
 * `app/schemas/common.py::ErrorCode` defines for host-side surfaces.
 */
const AGENT_OFFLINE_CODE = 'agent_offline';
const RUNTIME_UNAVAILABLE_CODES: ReadonlySet<string> = new Set([
  AGENT_OFFLINE_CODE,
  'agent_error',
  'runtime_unavailable',
]);

/** One shared empty array, so a loading render does not hand `Table` a new identity. */
const EMPTY_ROWS: Container[] = [];

/**
 * The drawer's `container` prop while no container is selected: the drawer
 * renders nothing for an empty id and opens no socket, so one always-mounted
 * element serves every selection without holding a stale container.
 */
const NO_SELECTION: Pick<Container, 'id' | 'name'> = { id: '', name: '' };

/* ============================================================================
 * Pure helpers — exported so another screen or a test can call them directly
 * ========================================================================== */

/**
 * The badge tone a container state is drawn in (plan 0.7.5).
 *
 * `running` is `up`; `restarting` and `paused` are a warning because the
 * container exists but is not serving as configured; `dead` and `removing` are
 * critical because something is wrong; `created` and `exited` are neutral: a
 * stopped container is a state, not a fault, and a red badge always means
 * something is wrong. Any other value — the backend types `state` as a free
 * string so a new daemon state cannot break the read — is neutral too, and
 * never throws.
 */
export function containerStateTone(state: string): StatusTone {
  switch (state.trim().toLowerCase()) {
    case 'running':
      return 'up';
    case 'restarting':
    case 'paused':
      return 'warning';
    case 'dead':
    case 'removing':
      return 'critical';
    case 'created':
    case 'exited':
    default:
      return 'neutral';
  }
}

/** Matches the daemon's running form: `Up 4 minutes`, `Up About a minute`. */
const UP_STATUS = /^up\s+(.+)$/i;

/** Matches `Exited (0) 2 hours ago`, capturing the elapsed text. */
const EXITED_STATUS = /^exited(?:\s*\(\d+\))?\s*(.*)$/i;

/** Matches `Restarting (1) 5 seconds ago`, capturing the elapsed text. */
const RESTARTING_STATUS = /^restarting(?:\s*\(\d+\))?\s*(.*)$/i;

/**
 * The duration a daemon status string carries, derived at read time and never
 * stored (plan 0.7.5).
 *
 * A running container reports `Up 4 minutes`, whose duration is `4 minutes`; a
 * stopped one reports `Exited (0) 2 hours ago`, whose elapsed text is
 * `2 hours ago`; a restarting one reports `Restarting (1) 5 seconds ago`,
 * whose elapsed text is `5 seconds ago`. A status that carries no duration
 * (`Paused`, `Created`, `Exited (0)`, `Dead`) is returned as the daemon wrote
 * it rather than reduced to a blank, and an empty status is the placeholder.
 * A health suffix such as `(healthy)` stays attached to the duration it
 * qualifies, because it is information the operator would otherwise lose.
 *
 * Pure: no clock is read, so the result is identical on every render.
 */
export function formatUptime(status: string): string {
  const trimmed = status.trim();
  if (trimmed === '') {
    return PLACEHOLDER;
  }

  const up = UP_STATUS.exec(trimmed);
  if (up !== null) {
    const duration = up[1]?.trim() ?? '';
    return duration === '' ? trimmed : duration;
  }

  const exited = EXITED_STATUS.exec(trimmed);
  if (exited !== null) {
    const elapsed = exited[1]?.trim() ?? '';
    return elapsed === '' ? trimmed : elapsed;
  }

  const restarting = RESTARTING_STATUS.exec(trimmed);
  if (restarting !== null) {
    const elapsed = restarting[1]?.trim() ?? '';
    return elapsed === '' ? trimmed : elapsed;
  }

  return trimmed;
}

/** The raw state text in the badge, so the operator sees what the daemon said. */
function stateLabel(state: string): string {
  const trimmed = state.trim();
  return trimmed === '' ? UNKNOWN_STATE_LABEL : trimmed;
}

/** First twelve characters of a container id; a shorter id is returned whole. */
function shortContainerId(id: string): string {
  return id.slice(0, SHORT_ID_LENGTH);
}

/** The two halves of an image reference the daemon reported. */
interface ImageParts {
  /** The reference before any digest: the `repository:tag` an operator recognises. */
  reference: string;
  /** The `sha256:` digest that followed `@`, or `null` when the daemon reported none. */
  digest: string | null;
}

/**
 * Splits `repo:tag@sha256:…` — the shape `Container.image` carries (plan
 * 0.7.2, `frontend/src/api/types.ts`) — into the reference and the digest. An
 * image with no digest comes back with `digest: null`, which the Image column
 * renders as `digest not reported` rather than leaving a dangling `@`.
 */
function splitImage(image: string): ImageParts {
  const trimmed = image.trim();
  const at = trimmed.indexOf(`@${DIGEST_PREFIX}`);
  if (at === -1) {
    return { reference: trimmed, digest: null };
  }
  return {
    reference: trimmed.slice(0, at),
    digest: trimmed.slice(at + 1),
  };
}

/** A digest as the Image column shows it: `sha256:` plus the first twelve hex characters. */
function truncatedDigest(digest: string): string {
  const hex = digest.startsWith(DIGEST_PREFIX) ? digest.slice(DIGEST_PREFIX.length) : digest;
  return `${DIGEST_PREFIX}${hex.slice(0, DIGEST_HEX_LENGTH)}`;
}

/**
 * One port mapping as the Ports column shows it: `0.0.0.0:8080→80/tcp` when
 * the daemon published the container port, and `80/tcp` when it did not. An
 * IPv6 publish address is bracketed so the host and the port stay separable.
 */
function formatPort(port: ContainerPort): string {
  const containerSide = `${String(port.private_port)}/${port.type}`;
  if (port.public_port === null) {
    return containerSide;
  }
  const address = port.ip === null || port.ip.trim() === '' ? DEFAULT_PUBLISH_ADDRESS : port.ip.trim();
  const host = address.includes(':') ? `[${address}]` : address;
  return `${host}:${String(port.public_port)}→${containerSide}`;
}

/** One cell's label summary: the visible pairs and the full list for the tooltip. */
interface LabelSummary {
  /** Up to {@link MAX_LABELS} `key=value` pairs, joined with `, `, plus a `+N more` count. */
  visible: string;
  /** Every pair, so the cell's `title` still carries what the count elides. */
  all: string;
}

/**
 * Labels as one cell: the pairs in a stable, key-sorted order — so rows do not
 * reshuffle between polls — with at most {@link MAX_LABELS} shown before a
 * `+N more` count. The values are exactly what the API returned, including the
 * simulated fleet's `fleetview.host=<name>` filter label (plan 0.10.1).
 */
function summariseLabels(labels: Record<string, string>): LabelSummary {
  const entries = Object.entries(labels).sort(([left], [right]) =>
    left < right ? -1 : left > right ? 1 : 0,
  );
  const pairs = entries.map(([key, value]) => `${key}=${value}`);
  const shown = pairs.slice(0, MAX_LABELS);
  const hidden = pairs.length - shown.length;
  return {
    visible: hidden > 0 ? `${shown.join(', ')} +${String(hidden)} more` : shown.join(', '),
    all: pairs.join(', '),
  };
}

/**
 * The sentence a failed read shows (plan 0.7.5). The two runtime failures have
 * their own sentences so an operator can tell a disconnected agent from an
 * unreachable daemon; anything else reports the backend's own message, or the
 * fallback when it carried none.
 */
function errorSentence(error: unknown): string {
  if (!(error instanceof ApiRequestError)) {
    return FALLBACK_ERROR_MESSAGE;
  }
  if (error.code === AGENT_OFFLINE_CODE) {
    return AGENT_OFFLINE_MESSAGE;
  }
  if (RUNTIME_UNAVAILABLE_CODES.has(error.code)) {
    return DAEMON_UNREACHABLE_MESSAGE;
  }
  const message = error.message.trim();
  return message === '' ? FALLBACK_ERROR_MESSAGE : message;
}

/**
 * Why the pull form is inert, or `undefined` while the host's container runtime
 * can be asked. It reads the same availability codes, with the same split, that
 * {@link errorSentence} makes for the panel, because the card and the panel
 * report one failure: `agent_offline` is a host with no control channel, and
 * `agent_error`/`runtime_unavailable` is a Docker daemon that could not be
 * reached (plan 0.7.5, 0.14.1).
 */
function pullUnavailableReason(error: unknown): string | undefined {
  if (!(error instanceof ApiRequestError)) {
    return undefined;
  }
  if (error.code === AGENT_OFFLINE_CODE) {
    return AGENT_OFFLINE_PULL_REASON;
  }
  return RUNTIME_UNAVAILABLE_CODES.has(error.code) ? DAEMON_UNREACHABLE_PULL_REASON : undefined;
}

/** React's key for a row: the container id, so a refetch reuses each row's DOM node. */
function rowKey(row: Container): string {
  return row.id;
}

/* ============================================================================
 * Styles — `theme.ts` tokens only (plan 0.6.5)
 * ========================================================================== */

const ROOT_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[4],
  minWidth: 0,
};

/** A card body holding an error notice above the rows still on screen. */
const BODY_STACK_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[3],
  minWidth: 0,
};

/** Two stacked lines in one cell: the value, then what qualifies it. */
const STACK_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[1],
  minWidth: 0,
};

/**
 * The Name cell's block. Both the resting and the marked state carry the same
 * padding and radius, so selecting a row never shifts the cell's contents.
 */
const NAME_CELL_STYLE: CSSProperties = {
  ...STACK_STYLE,
  alignItems: 'flex-start',
  paddingBlock: space[1],
  paddingInline: space[2],
  borderRadius: radii.sm,
};

/**
 * The row whose log drawer is open: the control fill of `theme.ts` marks the
 * cell, and the name is painted with the link tone, which measures 5.75:1 on
 * `colors.surface` and stays clear of the AA minimum. Selection is also stated
 * in words (`SELECTED_NOTE`), so colour is never its only indicator.
 */
const NAME_CELL_SELECTED_STYLE: CSSProperties = {
  ...NAME_CELL_STYLE,
  backgroundColor: colors.control,
};

const NAME_STYLE: CSSProperties = {
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.tight,
  overflowWrap: 'break-word',
  minWidth: 0,
};

const NAME_SELECTED_STYLE: CSSProperties = {
  ...NAME_STYLE,
  color: colors.link,
};

const SELECTED_NOTE_STYLE: CSSProperties = {
  color: colors.link,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.tight,
};

/** Identifiers, digests and timestamps: the monospace stack, muted and small. */
const IDENTIFIER_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontFamily: fonts.mono,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.tight,
  overflowWrap: 'break-word',
};

/** Primary cell text: the navigation label, the image reference, the labels. */
const TEXT_STYLE: CSSProperties = {
  color: colors.text,
  fontFamily: fonts.body,
  overflowWrap: 'break-word',
  minWidth: 0,
};

/** The monospace treatment for values an operator compares character by character. */
const MONO_STYLE: CSSProperties = {
  ...TEXT_STYLE,
  fontFamily: fonts.mono,
};

/** Secondary prose: placeholders, `digest not reported`. */
const MUTED_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontFamily: fonts.body,
  overflowWrap: 'break-word',
};

/** The action cell's controls sit against the trailing edge of the column. */
const ACTIONS_CELL_STYLE: CSSProperties = {
  display: 'flex',
  justifyContent: 'flex-end',
  minWidth: 0,
};

/**
 * Width, in px, below which the inventory table folds into one stacked column.
 * Seven steps of the spacing scale (448 px) is layout geometry derived from the
 * token scale, and it is the same fold the log results table takes
 * (`LOG_RESULTS_COMPACT_BREAKPOINT_PX`). It keeps a 768 px viewport — a 520 px
 * card body — on the seven-column table with its pinned ACTIONS column, and
 * folds the 279 px body a 375 px viewport leaves inside the card, where the pin
 * covers the STATE column at rest.
 */
export const CONTAINER_LIST_COMPACT_BREAKPOINT_PX = spacePx[8] * 7;

/**
 * The box the table is drawn in, measured with a `ResizeObserver` so a narrow
 * card can fold the seven columns into one stacked column. It carries
 * `minWidth: 0` and no overflow at all: `Table` owns the only horizontal
 * scroll region, and a wrapper that set one of its own would nest a second
 * scroller around it and clip the region's focus ring away.
 */
const TABLE_WRAPPER_STYLE: CSSProperties = {
  minWidth: 0,
};

/*
 * The compact cell has the card body to itself, and that body is as narrow as
 * 279 px at a 375 px viewport: an unbroken container name, image reference,
 * port mapping or label must not set the single column's minimum width and
 * push the cell past the card. Each compact text style is its wide twin with
 * `overflowWrap: 'anywhere'` — the only difference between the two layouts'
 * text, so the words stay the same and only the breaking does not.
 */
const COMPACT_NAME_STYLE: CSSProperties = { ...NAME_STYLE, overflowWrap: 'anywhere' };
const COMPACT_NAME_SELECTED_STYLE: CSSProperties = {
  ...NAME_SELECTED_STYLE,
  overflowWrap: 'anywhere',
};
const COMPACT_TEXT_STYLE: CSSProperties = { ...TEXT_STYLE, overflowWrap: 'anywhere' };
const COMPACT_MONO_STYLE: CSSProperties = { ...MONO_STYLE, overflowWrap: 'anywhere' };
const COMPACT_MUTED_STYLE: CSSProperties = { ...MUTED_STYLE, overflowWrap: 'anywhere' };
const COMPACT_IDENTIFIER_STYLE: CSSProperties = { ...IDENTIFIER_STYLE, overflowWrap: 'anywhere' };

/**
 * The text styles one layout paints a cell's contents with. Both layouts call
 * the same renderers ({@link renderName} and the field renderers below) and so
 * show the same words, values, placeholders and tooltips; only the wrapping
 * differs between the wide table and the compact cell.
 */
interface CellTextStyles {
  /** The name block, resting and marked (`selected`). */
  readonly nameBlock: CSSProperties;
  readonly nameBlockSelected: CSSProperties;
  /** The container's name, resting and marked. */
  readonly name: CSSProperties;
  readonly nameSelected: CSSProperties;
  /** Primary body text: the image reference and the labels. */
  readonly text: CSSProperties;
  /** Monospace values an operator compares character by character. */
  readonly mono: CSSProperties;
  /** Secondary prose: placeholders and `digest not reported`. */
  readonly muted: CSSProperties;
  /** Short ids and digests, muted and small. */
  readonly identifier: CSSProperties;
}

/** The seven-column table's text styles. */
const WIDE_CELL_STYLES: CellTextStyles = {
  nameBlock: NAME_CELL_STYLE,
  nameBlockSelected: NAME_CELL_SELECTED_STYLE,
  name: NAME_STYLE,
  nameSelected: NAME_SELECTED_STYLE,
  text: TEXT_STYLE,
  mono: MONO_STYLE,
  muted: MUTED_STYLE,
  identifier: IDENTIFIER_STYLE,
};

/** The compact single column's: the same styles, breaking anywhere. */
const COMPACT_CELL_STYLES: CellTextStyles = {
  nameBlock: NAME_CELL_STYLE,
  nameBlockSelected: NAME_CELL_SELECTED_STYLE,
  name: COMPACT_NAME_STYLE,
  nameSelected: COMPACT_NAME_SELECTED_STYLE,
  text: COMPACT_TEXT_STYLE,
  mono: COMPACT_MONO_STYLE,
  muted: COMPACT_MUTED_STYLE,
  identifier: COMPACT_IDENTIFIER_STYLE,
};

/**
 * One container in the compact layout: the head row, then the labelled facts,
 * then the row's controls. `minWidth: 0` lets the stack shrink to the card's
 * content width rather than to its widest unbreakable child.
 */
const COMPACT_ENTRY_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[2],
  minWidth: 0,
};

/**
 * The compact entry's head row: the wide table's name block beside the state
 * badge. It wraps rather than widening the cell, so a long container name puts
 * the badge on the line below instead of pushing it out of the card.
 */
const COMPACT_HEAD_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  gap: space[2],
  minWidth: 0,
};

/**
 * One labelled fact of a compact entry: the wide table's column-header words
 * beside the cell content that column draws. The label keeps its own width and
 * the value takes the rest of the line, so the fact never wraps between the
 * two at 279 px.
 */
const COMPACT_FACT_STYLE: CSSProperties = {
  display: 'flex',
  alignItems: 'baseline',
  gap: space[2],
  minWidth: 0,
};

/**
 * A compact fact's label: the treatment the table primitive gives the column
 * header it stands in for — muted, small, semibold, uppercase and tracked,
 * from the same tokens `Table.tsx`'s header cell uses, since that style is the
 * primitive's own. It never shrinks or wraps: the value beside it is what
 * wraps.
 */
const COMPACT_FACT_LABEL_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  fontWeight: fontWeights.semibold,
  lineHeight: lineHeight.tight,
  letterSpacing: tracking.wide,
  textTransform: 'uppercase',
  whiteSpace: 'nowrap',
  flexShrink: 0,
};

/**
 * A compact fact's value: the rest of the row. `flexGrow` hands it the width
 * the label leaves and `minWidth: 0` lets it shrink below its content, so the
 * value wraps inside the card.
 */
const COMPACT_FACT_VALUE_STYLE: CSSProperties = {
  flexGrow: 1,
  minWidth: 0,
};

/**
 * The compact entry's controls: the wide table's `ContainerActions` group at
 * the start of the stacked cell instead of against the trailing edge of the
 * pinned column that holds it there.
 */
const COMPACT_ACTIONS_STYLE: CSSProperties = {
  display: 'flex',
  justifyContent: 'flex-start',
  minWidth: 0,
};

/* ============================================================================
 * Cell content — one renderer per field, shared by both layouts
 * ========================================================================== */

/**
 * The name block: the container's name, the short id beneath it and the
 * `selected` note while its log drawer is open, titled with the full id. The
 * wide Name column and the compact entry's head row both draw this one
 * element, so the words, the tooltip and the selection mark cannot drift
 * between the layouts.
 */
function renderName(container: Container, marked: boolean, styles: CellTextStyles): ReactElement {
  const called = container.name.trim();
  return (
    <div style={marked ? styles.nameBlockSelected : styles.nameBlock} title={container.id}>
      <span style={marked ? styles.nameSelected : styles.name}>
        {called === '' ? shortContainerId(container.id) : container.name}
      </span>
      <span style={styles.identifier}>{shortContainerId(container.id)}</span>
      {marked ? <span style={SELECTED_NOTE_STYLE}>{SELECTED_NOTE}</span> : null}
    </div>
  );
}

/** The state badge: the raw daemon state text in the tone plan 0.7.5 gives it. */
function renderState(container: Container): ReactElement {
  return (
    <StatusBadge tone={containerStateTone(container.state)} label={stateLabel(container.state)} />
  );
}

/**
 * The image: the reference over the digest the daemon reported, or
 * `digest not reported` when it reported none, with the full image in the
 * reference's `title` and the full digest in the digest's.
 */
function renderImage(container: Container, styles: CellTextStyles): ReactElement {
  const image = splitImage(container.image);
  return (
    <div style={STACK_STYLE}>
      <span
        style={image.reference === '' ? styles.muted : styles.mono}
        title={container.image === '' ? undefined : container.image}
      >
        {image.reference === '' ? PLACEHOLDER : image.reference}
      </span>
      {image.digest === null ? (
        <span style={styles.muted}>{DIGEST_UNREPORTED}</span>
      ) : (
        <span style={styles.identifier} title={image.digest}>
          {truncatedDigest(image.digest)}
        </span>
      )}
    </div>
  );
}

/** Every published port mapping, comma-separated, or the placeholder when there is none. */
function renderPorts(container: Container, styles: CellTextStyles): ReactElement {
  const mappings = container.ports.map(formatPort);
  if (mappings.length === 0) {
    return <span style={styles.muted}>{PLACEHOLDER}</span>;
  }
  return <span style={styles.mono}>{mappings.join(', ')}</span>;
}

/** The duration the daemon's status string carries, titled with the raw status. */
function renderUptime(container: Container, styles: CellTextStyles): ReactElement {
  const uptime = formatUptime(container.status);
  return (
    <span
      style={uptime === PLACEHOLDER ? styles.muted : styles.text}
      title={container.status === '' ? undefined : container.status}
    >
      {uptime}
    </span>
  );
}

/** The label pairs the daemon reported, titled with the whole list. */
function renderLabels(container: Container, styles: CellTextStyles): ReactElement {
  const labels = summariseLabels(container.labels);
  if (labels.visible === '') {
    return <span style={styles.muted}>{PLACEHOLDER}</span>;
  }
  return (
    <span style={styles.text} title={labels.all}>
      {labels.visible}
    </span>
  );
}

/**
 * The row's controls: the one `ContainerActions` group, wrapped in the cell
 * geometry of the layout drawing it — against the trailing edge of the pinned
 * column in the wide table, at the start of the stacked cell in the compact
 * one. The component, its props, its role gate and its accessible names are
 * the same in both layouts.
 */
function renderActions(
  container: Container,
  hostId: string,
  onOpenLogs: ((container: Container) => void) | undefined,
  cellStyle: CSSProperties,
): ReactElement {
  return (
    <div style={cellStyle}>
      <ContainerActions hostId={hostId} container={container} onOpenLogs={onOpenLogs} size="sm" />
    </div>
  );
}

/**
 * One labelled fact of the compact entry: the wide table's column-header words
 * as the label and the very cell content the wide column draws as the value,
 * so the folded layout's copy and values are the table's own.
 */
function renderFact(label: string, value: ReactElement): ReactElement {
  return (
    <div style={COMPACT_FACT_STYLE}>
      <span style={COMPACT_FACT_LABEL_STYLE}>{label}</span>
      <div style={COMPACT_FACT_VALUE_STYLE}>{value}</div>
    </div>
  );
}

/* ============================================================================
 * Component
 * ========================================================================== */

/** One open drawer, keyed by the container it shows. */
interface SelectedContainer {
  id: string;
  name: string;
}

/**
 * The last failed inventory read, remembered for the host it belongs to
 * together with the host row's `last_report_at` observed when it was recorded.
 *
 * The query cache cannot hand the failure back during a retry: query-core's
 * `fetchState` (5.108.9) replaces the state with `{ error: null, status:
 * 'pending' }` whenever it fetches a query that holds no `data` — the
 * operator's Retry, a refetch a push invalidation starts, or the re-arm a new
 * host report triggers — so the error an operator is reading disappears for
 * the length of the request. This component remembers the error instead and
 * shows it only while the cache still holds no rows for the same host (plan
 * 0.7.5, 0.14.1). The report it was seen at is what lets a later report be
 * told apart from the same one, so one report re-arms the read once.
 */
interface RetainedFailure {
  readonly hostId: string;
  readonly error: ApiRequestError;
  /** The host row's `last_report_at` when the failure was recorded; `null` before any report. */
  readonly lastReportAt: string | null;
}

/**
 * The `last_report_at` of the host's row, read from the `['host', id]` cache
 * entry the host-detail route already polls every 15 s. This observer is
 * disabled and carries no interval of its own (TanStack Query's
 * `shouldFetchOnMount` / `#shouldScheduleTimer` both stop on `enabled: false`),
 * so the route keeps the one cadence and this component issues no request of
 * its own; it only re-renders when that entry is written.
 */
function useHostLastReportAt(hostId: string): string | null {
  const host = useQuery<HostDetailResponse, ApiRequestError>({
    ...hostDetailQueryOptions(hostId),
    enabled: false,
    refetchInterval: false,
  });
  return host.data?.host.last_report_at ?? null;
}

/**
 * One host's container inventory: the table, the pull-image form for that host
 * and the log drawer a row opens. Every piece of server state comes from the
 * `useContainers` cache on render; the only local state is which container's
 * log drawer this component opened, the last read failure — held only while
 * the cache has no rows so a retry cannot blank the error state — and the width
 * of the box the table is drawn in, which decides between the seven-column
 * table and the compact single column. The host row's `last_report_at` the read
 * re-arms on is observed from the `['host', id]` entry the host-detail route
 * polls — nothing is fetched or polled for it here.
 */
export function ContainerList({
  hostId,
  onOpenLogs,
  selectedContainerId = null,
}: ContainerListProps): ReactElement {
  // Always `all: true`: a stopped container is the state an operator is usually
  // hunting for, so the inventory never hides it (plan 0.7.3). The 15 s poll —
  // the live read's cadence (plan 0.4.5), suspended while the read has settled
  // in the failure its error state designs (plan 0.7.5) — and the
  // `action.result` invalidation live in the hook and the stream hook.
  const { data, error, isLoading, isFetching, refetch } = useContainers(hostId, { all: true });
  const [selected, setSelected] = useState<SelectedContainer | null>(null);
  const [lastFailure, setLastFailure] = useState<RetainedFailure | null>(null);
  const [tableWidth, setTableWidth] = useState<number | null>(null);
  const hostLastReportAt = useHostLastReportAt(hostId);

  /*
   * The width of the box the table is drawn in, measured so a narrow card can
   * fold the seven columns into one stacked column instead of leaving the STATE
   * column behind the pinned ACTIONS cell. A callback ref rather than an effect
   * because the measured box mounts with the card body and is absent while the
   * component renders its no-host state, so it can attach more than once: React
   * calls the callback with the node on attach and its cleanup on detach, and
   * the observer follows the box either way. It is disconnected when the box
   * detaches, and nothing else is left running.
   */
  const measureTable = useCallback((node: HTMLDivElement | null): (() => void) | void => {
    if (node === null || typeof ResizeObserver === 'undefined') {
      return undefined;
    }
    const observer = new ResizeObserver((entries) => {
      const entry = entries[0];
      if (entry === undefined) {
        return;
      }
      const { width } = entry.contentRect;
      setTableWidth((previous) => (previous === width ? previous : width));
    });
    observer.observe(node);
    return () => {
      observer.disconnect();
    };
  }, []);

  // query-core's `fetchState` clears `error` and sets `status: 'pending'` on
  // every fetch of a query that holds no `data`
  // (`...data === void 0 && { error: null, status: 'pending' }`), so the
  // operator's Retry of a failed, rowless read — a refetch a push invalidation
  // starts, or the re-arm a new host report triggers — would drop the failure
  // for the length of the request and flash the loading table. Remember the
  // error for the host it came from, and the report the host row carried at
  // that moment, then keep showing the error while the cache still holds no
  // rows; a successful read sets `data` on the same render the failure clears,
  // so a stale sentence can never sit above fresh rows (plan 0.7.5, 0.14.1).
  if (error !== null) {
    if (lastFailure === null || lastFailure.hostId !== hostId || lastFailure.error !== error) {
      setLastFailure({ hostId, error, lastReportAt: hostLastReportAt });
    }
  } else if (!isFetching && lastFailure !== null) {
    setLastFailure(null);
  }

  // The paused read heals itself once the agent is heard from again. While the
  // agent is silent no report lands, so the host row's `last_report_at` does
  // not move and nothing is issued; the first report after the failure is the
  // recovery signal this page already receives, because the host-detail route
  // polls `['host', id]` every 15 s. That re-arms the containers read after an
  // agent disconnect, after a transient 5xx on a list that still holds rows,
  // or during a control-channel or daemon fault while reports kept flowing —
  // that last case re-arming at one attempt per report, a slower cadence than
  // the 15 s poll of the live read (plan 0.4.5). The operator's Retry/Refresh
  // and a push invalidation of `['host', id]` keep working as before.
  useEffect(() => {
    if (lastFailure === null || lastFailure.hostId !== hostId) return;
    if (isFetching) return;
    if (hostLastReportAt === null || hostLastReportAt === lastFailure.lastReportAt) return;
    void refetch();
  }, [hostId, hostLastReportAt, isFetching, lastFailure, refetch]);

  const rows = data ?? EMPTY_ROWS;
  const retained = lastFailure !== null && lastFailure.hostId === hostId ? lastFailure.error : null;
  const shownError = error ?? (data === undefined ? retained : null);
  const errorText = shownError === null ? null : errorSentence(shownError);
  const pullReason = pullUnavailableReason(shownError);
  const refreshing = isFetching && !isLoading;
  const markedContainerId = selectedContainerId ?? selected?.id ?? null;

  const handleRefresh = useCallback((): void => {
    void refetch();
  }, [refetch]);

  const handlePulled = useCallback((): void => {
    void refetch();
  }, [refetch]);

  const handleOpenLogs = useCallback(
    (container: Container): void => {
      setSelected({ id: container.id, name: container.name });
      onOpenLogs?.(container);
    },
    [onOpenLogs],
  );

  const handleCloseLogs = useCallback((): void => {
    setSelected(null);
  }, []);

  // Below the breakpoint the seven columns cannot keep the STATE column readable
  // beside the pinned ACTIONS column, so the table folds into one stacked
  // column; an unmeasured or zero width stays wide, so the first paint — and a
  // host without `ResizeObserver` — renders the seven-column table unchanged.
  const compactTable =
    tableWidth !== null && tableWidth > 0 && tableWidth < CONTAINER_LIST_COMPACT_BREAKPOINT_PX;

  const columns = useMemo<TableColumn<Container>[]>(() => {
    const wideColumns: TableColumn<Container>[] = [
      {
        key: 'name',
        header: COLUMN_HEADERS.name,
        width: COLUMN_WIDTHS.name,
        render: (container) =>
          renderName(container, container.id === markedContainerId, WIDE_CELL_STYLES),
      },
      {
        key: 'state',
        header: COLUMN_HEADERS.state,
        width: COLUMN_WIDTHS.state,
        render: renderState,
      },
      {
        key: 'image',
        header: COLUMN_HEADERS.image,
        width: COLUMN_WIDTHS.image,
        render: (container) => renderImage(container, WIDE_CELL_STYLES),
      },
      {
        key: 'ports',
        header: COLUMN_HEADERS.ports,
        width: COLUMN_WIDTHS.ports,
        render: (container) => renderPorts(container, WIDE_CELL_STYLES),
      },
      {
        key: 'uptime',
        header: COLUMN_HEADERS.uptime,
        width: COLUMN_WIDTHS.uptime,
        render: (container) => renderUptime(container, WIDE_CELL_STYLES),
      },
      {
        key: 'labels',
        header: COLUMN_HEADERS.labels,
        width: COLUMN_WIDTHS.labels,
        render: (container) => renderLabels(container, WIDE_CELL_STYLES),
      },
      // Rows are not clickable (no `onRowClick` on `Table`): plan 0.9.2 exposes
      // no container detail route, so the action cell is the only interactive
      // area and the tab order runs down its controls. The column is pinned to
      // the scroll region's trailing edge (`pin: 'end'`), so those controls stay
      // on screen at 768 where the data columns scroll behind them; a narrower
      // box takes the compact column below, which pins nothing.
      {
        key: 'actions',
        header: COLUMN_HEADERS.actions,
        align: 'right',
        pin: 'end',
        render: (container) =>
          renderActions(container, hostId, handleOpenLogs, ACTIONS_CELL_STYLE),
      },
    ];

    /*
     * The one-column table for a box narrower than the breakpoint: each row's
     * whole identity in one cell — the name block beside the state badge, the
     * labelled image, ports, uptime and labels, then the controls at the start
     * of the cell — so the state is on screen at rest with no column pinned
     * over it and no horizontal scroll. The caption and rowKey are the wide
     * table's, so the table keeps its accessible name and its row identity
     * across the switch (finding HOSTOPS-F02, plan 0.7.5).
     */
    const compactColumns: TableColumn<Container>[] = [
      {
        key: 'container',
        header: COMPACT_COLUMN_HEADER,
        render: (container) => (
          <div style={COMPACT_ENTRY_STYLE}>
            <div style={COMPACT_HEAD_STYLE}>
              {renderName(container, container.id === markedContainerId, COMPACT_CELL_STYLES)}
              {renderState(container)}
            </div>
            {renderFact(COLUMN_HEADERS.image, renderImage(container, COMPACT_CELL_STYLES))}
            {renderFact(COLUMN_HEADERS.ports, renderPorts(container, COMPACT_CELL_STYLES))}
            {renderFact(COLUMN_HEADERS.uptime, renderUptime(container, COMPACT_CELL_STYLES))}
            {renderFact(COLUMN_HEADERS.labels, renderLabels(container, COMPACT_CELL_STYLES))}
            {renderActions(container, hostId, handleOpenLogs, COMPACT_ACTIONS_STYLE)}
          </div>
        ),
      },
    ];

    return compactTable ? compactColumns : wideColumns;
  }, [compactTable, handleOpenLogs, hostId, markedContainerId]);

  if (hostId === '') {
    return (
      <div style={ROOT_STYLE}>
        <Card title={CARD_TITLE}>
          <StateMessage kind="empty" message={NO_HOST_MESSAGE} />
        </Card>
      </div>
    );
  }

  const table = (
    <Table
      columns={columns}
      rows={rows}
      rowKey={rowKey}
      loading={isLoading}
      empty={EMPTY_MESSAGE}
      caption={TABLE_CAPTION}
    />
  );

  // A failed read is its own state; a failed refetch keeps the rows already on
  // screen and states the failure above them rather than blanking the panel.
  let body: ReactElement;
  if (errorText !== null && rows.length === 0) {
    body = <StateMessage kind="error" message={errorText} onRetry={handleRefresh} />;
  } else if (errorText !== null) {
    body = (
      <div style={BODY_STACK_STYLE}>
        <StateMessage kind="error" message={errorText} onRetry={handleRefresh} />
        {table}
      </div>
    );
  } else {
    body = table;
  }

  const drawerContainer: Pick<Container, 'id' | 'name'> = selected ?? NO_SELECTION;

  return (
    <div style={ROOT_STYLE}>
      <Card
        title={CARD_TITLE}
        actions={
          <>
            {refreshing ? <StatusBadge tone="neutral" label={REFRESHING_LABEL} /> : null}
            <Button variant="ghost" size="sm" onClick={handleRefresh}>
              {REFRESH_LABEL}
            </Button>
          </>
        }
      >
        {/*
          The observer's element is the card body, rendered in every state so
          the measurement survives the error-without-rows state and the pull
          card below is not measured in its place; the table itself is the same
          primitive in both layouts, only its columns change.
        */}
        <div ref={measureTable} style={TABLE_WRAPPER_STYLE}>
          {body}
        </div>
      </Card>

      {/* The pull is an operator action (plan 0.7.3): a viewer reads why the
          control is unavailable instead of a form the server would refuse. */}
      <RoleGate required="operator" title="Pull image">
        <ImagePullForm hostId={hostId} disabledReason={pullReason} onPulled={handlePulled} />
      </RoleGate>

      <ContainerLogDrawer
        hostId={hostId}
        container={drawerContainer}
        open={selected !== null}
        onClose={handleCloseLogs}
        tailLines={TAIL_LINES}
      />
    </div>
  );
}

export default ContainerList;
