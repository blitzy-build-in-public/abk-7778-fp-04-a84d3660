/**
 * TopologyPage — the `/topology` screen of the dashboard (plan 0.7.5 Topology
 * row, plan 0.7.1 `features/topology/*`, plan 0.11.1).
 *
 * The route element `router.tsx` mounts for `/topology`. It reads one snapshot
 * through `useTopology` and composes the screen from the two siblings in this
 * folder: `TopologyGraph` draws the filtered nodes and links, and `NodeDetail`
 * describes the node the operator selected. Everything the operator can do
 * here is what plan 0.7.5's Topology row names — zoom, select a host, filter to
 * a port or a host, and switch the external leaves on or off: the graph takes
 * no edit, no export and no diagram authoring (plan 0.9.2).
 *
 * Five rules shape the file:
 *
 * - **One read, on the hook's cadence.** `useTopology` polls
 *   `GET /api/v1/topology` every 30 s (plan 0.4.5, plan 0.7.3). This screen
 *   starts no `setInterval`, no `refetchInterval` and no second poller, opens no
 *   WebSocket and subscribes to no stream, because freshness is the hook's
 *   contract and the snapshot is rebuilt server-side (plan 0.4.4 stores no
 *   topology row to read back).
 * - **The snapshot is never copied into state.** The switch, the two filters
 *   and the selected node id live in `useState`; `nodes`, `links` and
 *   `generated_at` are read from the query cache on every render, so a 30-second
 *   refresh reaches the graph, the node list, the summary line and the open
 *   detail panel at once (plan 0.14.1).
 * - **A failed refresh never empties the map.** Four states are told apart and
 *   none may masquerade as another: no snapshot yet with the read in flight
 *   (`loading`), a read that failed with nothing cached (`error` with retry), a
 *   snapshot on screen whose refresh failed or which the server marked `stale`
 *   (the last known map stays, with a visible notice and a retry), and a
 *   snapshot with no nodes at all (`empty`, which is an answer rather than a
 *   failure). The server serves the previous snapshot marked `stale` when its
 *   own rebuild failed (plan 0.7.4), and this page is what turns that into a
 *   truthful screen instead of a graph that presents itself as current
 *   (plan 0.7.5, plan 0.14.1). The failed read with nothing cached also keeps
 *   its error through the 30 s poll that follows it: query-core clears `error`
 *   and reports `status: 'pending'` while it fetches a query that holds no
 *   `data` (`fetchState`), so the last failure is retained here while the cache
 *   holds no snapshot, and a successful read clears it on the render it sets
 *   data (plan 0.4.5, 0.7.5, 0.14.1).
 * - **A host that stopped reporting stays on screen.** It keeps its shape, its
 *   row and its last known ports with a staleness marker (plan 0.10.2 row 8,
 *   requirement N3): the only thing that removes a node from the arrays is an
 *   explicit filter, never a quiet host.
 * - **The map has two keyboard paths.** `TopologyGraph` takes focus on its
 *   wrapper and operates the canvas from the keyboard — arrow keys, zoom, fit
 *   and Enter to open the focused node — and the node list below it selects the
 *   same nodes through the `Table` primitive, whose rows are Enter/Space targets
 *   and which spells out status, ports and markers in text (plan 0.6.5). The
 *   graph and the list are handed the same filtered arrays, so the two can
 *   never disagree about what is on the map.
 *
 * Composition follows the design-layer contract (plan 0.6.2, 0.6.5, 0.6.3):
 * every colour, spacing, size, radius, shadow and font comes from `theme.ts`;
 * the only `<button>`, `<table>`, `<select>` and `<input>` in the tree belong to
 * the `Button`, `Table` and `Field` primitives; and the include-external switch
 * is an `aria-pressed` `Button` because the design layer carries no checkbox
 * primitive and a raw `<input>` is forbidden (the same pattern
 * `components/charts/TimeRangePicker.tsx` uses).
 */
import { useId, useState } from 'react';
import type { CSSProperties, ReactElement } from 'react';

import type { ApiRequestError } from '../../api/client';
import { useTopology } from '../../api/queries';
import type {
  HostStatus,
  TopologyLink,
  TopologyNode,
  TopologyNodeKind,
  TopologySnapshot,
} from '../../api/types';
import { StatusBadge, hostStatusTone } from '../../components/ui/Badge';
import { Button } from '../../components/ui/Button';
import { Card } from '../../components/ui/Card';
import { Field, Select, TextInput } from '../../components/ui/Field';
import { StateMessage } from '../../components/ui/StateMessage';
import { Table } from '../../components/ui/Table';
import type { TableColumn } from '../../components/ui/Table';
import { colors, fonts, fontSizes, lineHeight, space, spacePx } from '../../theme';
import { NodeDetail } from './NodeDetail';
import { TopologyGraph } from './TopologyGraph';

/* ============================================================================
 * Wording, sentinels and fixed values — no design values live here (plan 0.6.5)
 * ========================================================================== */

/**
 * The page's single level-1 heading, in every state the screen has (plan 0.7.5
 * Topology row, plan 0.6.5 accessible semantics). It is rendered as the `Card`
 * heading of the panel that holds the toolbar, the graph and the node list, so
 * the panel's heading and the page's heading are one element rather than an h1
 * above a second "Topology" h2 — and the region takes its name from it, so the
 * landmark and the heading announce the same words. Every other heading on the
 * screen is a panel heading beneath it.
 */
const TITLE = 'Topology';

/**
 * One sentence naming what the screen shows, under the page heading in every
 * state the way the other screens open (plan 0.7.5 Topology row, finding F42):
 * the map is built from what the agents report, so a reader arriving cold knows
 * where the nodes, the connections and the open ports come from.
 */
const PAGE_LEDE =
  'Hosts, the connections between them and the open ports each exposes, discovered from what the agents report.';

/**
 * Select value meaning "no host filter". A host filter is a node id — a ULID
 * for a managed host — so this literal can never collide with one.
 */
const ALL_HOSTS = 'all';

/**
 * The external-endpoint switch starts on. The acceptance fixture expects the
 * external leaves to be present in the snapshot the API answers
 * (`fixtures/topology-expected.json`), and plan 0.7.5 lists them as one of the
 * things the topology screen shows.
 */
const DEFAULT_INCLUDE_EXTERNAL = true;

/**
 * The cadence the freshness line states, in seconds. The polling itself
 * belongs to `useTopology` (`api/queries.ts`, plan 0.4.5: 30 s); this constant
 * exists only so the sentence beside the graph says how fresh the snapshot is
 * meant to be without a bare number in the wording.
 */
const REFRESH_CADENCE_SECONDS = 30;

/** Port range a TCP port filter may name. */
const PORT_MIN = 1;
const PORT_MAX = 65535;
/** Digits only: a port filter is a number, never a range, a list or a service name. */
const PORT_DIGITS = /^\d+$/;

/** Protocol prefix of a node's listening ports, as plan 0.10.2 row 8 lists them. */
const TCP_PREFIX = 'tcp/';
const PORT_SEPARATOR = ', ';

/** Separator between the segments of the summary line. */
const SEGMENT_SEPARATOR = ' · ';
/** Separator between the parts of the empty-filter sentence and the marker column. */
const FILTER_SEPARATOR = ', ';
const MARKER_SEPARATOR = ', ';

/** The words the marker column uses for a stale or unhealthy host. */
const STALE_MARKER = 'stale';
const DOWN_MARKER = 'down';
const DEGRADED_MARKER = 'degraded';

const NODE_LIST_CAPTION = 'Nodes in this snapshot';

const HOST_FILTER_LABEL = 'Host';
/** States the host-filter rule the sentence in {@link filterSnapshot} implements. */
const HOST_FILTER_HINT = 'Keeps the host and its direct neighbours.';
const ALL_HOSTS_LABEL = 'All hosts';

const PORT_FILTER_LABEL = 'Port';
const PORT_FILTER_HINT = 'TCP port on a node, 1–65535.';
const PORT_FILTER_ERROR = 'Enter a port number between 1 and 65535.';
/**
 * Field message for digit text with a leading zero. `Number()` reads `000001`
 * as port 1, so accepting the text would silently filter to a port the operator
 * never typed and name it in the empty state; the message asks for the
 * canonical literal instead (plan 0.14.1: no silent failure).
 */
const PORT_FILTER_LEADING_ZERO_ERROR =
  'Enter the port without leading zeros, for example 8080.';

const BUTTON_EXTERNAL_ENDPOINTS = 'External endpoints';
const BUTTON_CLEAR_FILTERS = 'Clear filters';
/** Distinct name for the clear action inside the empty-filter state, so two controls never share one name. */
const BUTTON_CLEAR_FILTERS_EMPTY = 'Clear the filters';
const BUTTON_RETRY = 'Retry';
const BUTTON_CLOSE_DETAIL = 'Close detail';
const REASON_NOTHING_FILTERED = 'No filters are applied.';

const MESSAGE_LOADING = 'Loading the topology snapshot…';
const MESSAGE_ERROR_FALLBACK = 'The topology snapshot could not be loaded.';
const MESSAGE_REFRESH_FAILED =
  'Could not refresh the topology snapshot. Showing the last known map.';
const MESSAGE_EMPTY_SNAPSHOT = 'This snapshot holds no nodes yet.';
const MESSAGE_EMPTY_SNAPSHOT_DETAIL = 'Nodes appear once a host has reported its inventory.';
const MESSAGE_FILTERED_EMPTY = 'No nodes match the active filters:';
const MESSAGE_SELECTION_LOST = 'That node is no longer in the snapshot.';
const MESSAGE_NODE_LIST_EMPTY = 'No nodes in this snapshot.';

/** Column text for a value the snapshot does not carry. */
const NO_PORTS = 'no ports';
const NO_HOST_STATUS = 'no host status';
const NO_MARKER = '—';
const UNKNOWN_STATUS_LABEL = 'unknown';

/* ============================================================================
 * Styles — every value is a theme token (plan 0.6.3, 0.6.5)
 * ========================================================================== */

/**
 * Narrowest comfortable graph column, from the spacing scale: eight 64px steps
 * (512). Written as a multiple of the scale rather than a bare length, the way
 * `TopologyGraph` derives its canvas height (plan 0.6.5).
 */
const GRAPH_COLUMN_BASIS = `${String(spacePx[8] * 8)}px`;
/**
 * Narrowest comfortable detail column: six 64px steps (384). The two bases add
 * up to more than a narrow viewport, which is what makes the pair wrap into one
 * column without inventing a breakpoint the design layer does not define.
 */
const DETAIL_COLUMN_BASIS = `${String(spacePx[8] * 6)}px`;
/**
 * Share of the row's spare width each column takes. The graph absorbs most of
 * it while the two stand side by side (so the canvas stays the wider column),
 * and whichever column ends up alone on a wrapped row still grows to fill it
 * instead of leaving half the row empty.
 */
const GRAPH_COLUMN_GROW = 3;
const DETAIL_COLUMN_GROW = 1;

const styles = {
  root: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[5],
    minWidth: 0,
    color: colors.text,
    fontFamily: fonts.body,
  },
  /**
   * The page heading. The `Card` title style is a panel heading's (body size),
   * so the caller-supplied h1 carries the page title's own size from the token
   * scale — the `fontSizes.xl` + `lineHeight.tight` pair every other screen's
   * h1 uses (plan 0.6.3, plan 0.6.5) — and resets the browser's default heading
   * margin so the panel header row keeps its own spacing.
   */
  title: {
    margin: 0,
    color: colors.text,
    fontFamily: fonts.body,
    fontSize: fontSizes.xl,
    lineHeight: lineHeight.tight,
    minWidth: 0,
    overflowWrap: 'break-word',
  },
  /**
   * The page lede: the muted small prose every other screen opens with, under
   * the heading and above whatever state the panel body holds (plan 0.6.3,
   * 0.6.5). It resets the paragraph's default margin the way `title` does.
   */
  lede: {
    margin: 0,
    color: colors.textMuted,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
    overflowWrap: 'break-word',
  },
  actions: {
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'flex-start',
    justifyContent: 'flex-end',
    gap: space[2],
    minWidth: 0,
  },
  toolbar: {
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'flex-start',
    gap: space[3],
    minWidth: 0,
  },
  hostControl: {
    display: 'flex',
    flexDirection: 'column',
    flexGrow: 1,
    flexShrink: 1,
    flexBasis: 0,
    minWidth: 0,
  },
  portControl: {
    display: 'flex',
    flexDirection: 'column',
    flexGrow: 0,
    flexShrink: 1,
    flexBasis: `${String(spacePx[8] * 2)}px`,
    minWidth: 0,
  },
  toolbarStatus: {
    margin: 0,
    minWidth: 0,
    color: colors.textMuted,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
    overflowWrap: 'break-word',
  },
  staleNotice: {
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'center',
    gap: space[3],
    minWidth: 0,
  },
  staleNoticeText: {
    margin: 0,
    flexGrow: 1,
    flexShrink: 1,
    flexBasis: 0,
    minWidth: 0,
    color: colors.warningText,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
    overflowWrap: 'break-word',
  },
  stateDetail: {
    margin: 0,
    minWidth: 0,
    color: colors.textMuted,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
    overflowWrap: 'break-word',
  },
  workspace: {
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'flex-start',
    gap: space[4],
    minWidth: 0,
  },
  graphColumn: {
    flexGrow: GRAPH_COLUMN_GROW,
    flexShrink: 1,
    flexBasis: GRAPH_COLUMN_BASIS,
    minWidth: 0,
  },
  detailColumn: {
    flexGrow: DETAIL_COLUMN_GROW,
    flexShrink: 1,
    flexBasis: DETAIL_COLUMN_BASIS,
    minWidth: 0,
  },
  nodeList: {
    minWidth: 0,
  },
  mutedCell: {
    color: colors.textMuted,
  },
  footerLine: {
    margin: 0,
    minWidth: 0,
    color: colors.textMuted,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
    overflowWrap: 'break-word',
  },
} as const satisfies Record<string, CSSProperties>;

/* ============================================================================
 * Pure helpers — kinds, labels, ports, filtering
 * ========================================================================== */

/**
 * True for a managed host node. The switch is exhaustive over
 * `TopologyNodeKind` with a `never` default (plan 0.14.1), so a kind added
 * later fails the build here instead of being folded silently into the external
 * leaves; a kind a newer backend sends at runtime is treated as not-a-host, so
 * no host-only field is invented for it.
 */
function isHostNode(node: TopologyNode): boolean {
  switch (node.kind) {
    case 'host':
      return true;
    case 'external':
      return false;
    default: {
      const unknownKind: never = node.kind;
      void unknownKind;
      return false;
    }
  }
}

/** The word the Kind column shows for a node kind; exhaustive, so a new kind must name itself. */
function kindLabel(kind: TopologyNodeKind): string {
  switch (kind) {
    case 'host':
      return 'host';
    case 'external':
      return 'external';
    default: {
      const unknownKind: never = kind;
      return unknownKind;
    }
  }
}

/**
 * The readable word beside a host's status badge. It spells the value the API
 * sent and never recomputes it: the liveness decision belongs to the backend's
 * sweep (plan 0.4.6).
 */
function statusLabel(status: HostStatus): string {
  switch (status) {
    case 'up':
      return 'up';
    case 'degraded':
      return 'degraded';
    case 'down':
      return 'down';
    case 'pending':
      return 'pending';
    case 'auth_failed':
      return 'auth failed';
    case 'disabled':
      return 'disabled';
    default: {
      const unknownStatus: never = status;
      return unknownStatus;
    }
  }
}

/**
 * The node's visible name: the snapshot's label, falling back to the node id
 * when the label is blank, so a row or an option is never nameless.
 */
function nodeLabel(node: TopologyNode): string {
  const label = node.label.trim();
  return label === '' ? node.id : label;
}

/**
 * The ports a node lists, in the order the snapshot lists them, with duplicate
 * and non-positive entries dropped. `api/types.ts` declares
 * `TopologyNode['ports']` as a plain number list, so the port filter compares
 * numbers; the wire order is kept rather than re-sorted, so the row prints the
 * ports in the order the backend reported them and the filter matches exactly
 * the numbers the row shows.
 */
function uniquePorts(ports: readonly number[]): number[] {
  const unique = new Set<number>();
  for (const port of ports) {
    if (Number.isInteger(port) && port > 0) {
      unique.add(port);
    }
  }
  return [...unique];
}

/**
 * A node's ports as the table lists them: `tcp/8080, tcp/6379`. A node with no
 * listening port — an external leaf, or a host that exposes none — says so
 * rather than showing an empty cell, and a host that stopped reporting keeps
 * the last known ports this row prints (plan 0.10.2 row 8).
 */
function portsLabel(ports: readonly number[]): string {
  const listed = uniquePorts(ports);
  if (listed.length === 0) {
    return NO_PORTS;
  }
  return listed.map((port) => `${TCP_PREFIX}${String(port)}`).join(PORT_SEPARATOR);
}

/**
 * The marker column: `stale` for a node whose host stopped reporting, plus the
 * unhealthy state of a host the liveness sweep has marked, so the keyboard path
 * carries the same staleness signal the canvas draws (plan 0.10.2 row 8,
 * requirement N3). An external leaf has no host status, so its markers are its
 * own `stale` flag alone.
 */
function markerLabel(node: TopologyNode): string {
  const markers: string[] = [];
  if (node.stale) {
    markers.push(STALE_MARKER);
  }
  if (isHostNode(node)) {
    if (node.status === 'down') {
      markers.push(DOWN_MARKER);
    } else if (node.status === 'degraded') {
      markers.push(DEGRADED_MARKER);
    }
  }
  return markers.length === 0 ? NO_MARKER : markers.join(MARKER_SEPARATOR);
}

/** What the port filter field currently says: the port it applies, and its validation message. */
interface PortFilterState {
  /** The port the snapshot is filtered by, or `null` when no valid port is applied. */
  readonly port: number | null;
  /** Field validation message, or `null` while the text is empty or valid. */
  readonly error: string | null;
}

/**
 * Reads the port filter text. An empty field applies no filter; anything that
 * is not a canonical integer between 1 and 65535 is refused with a message and
 * applies no filter, so a typo leaves the map as it was instead of emptying it
 * (plan 0.7.5). Digits with a leading zero earn their own message rather than
 * the `Number()` coercion that would read `000001` as port 1 and filter to a
 * port the operator never typed (plan 0.14.1). A bare `0` has no leading zero,
 * so it reaches the range check and is refused as out of range.
 */
function readPortFilter(text: string): PortFilterState {
  const trimmed = text.trim();
  if (trimmed === '') {
    return { port: null, error: null };
  }
  if (!PORT_DIGITS.test(trimmed)) {
    return { port: null, error: PORT_FILTER_ERROR };
  }
  if (trimmed.length > 1 && trimmed.startsWith('0')) {
    return { port: null, error: PORT_FILTER_LEADING_ZERO_ERROR };
  }
  const parsed = Number(trimmed);
  if (!Number.isInteger(parsed) || parsed < PORT_MIN || parsed > PORT_MAX) {
    return { port: null, error: PORT_FILTER_ERROR };
  }
  return { port: parsed, error: null };
}

/** The graph arrays the page hands to `TopologyGraph` and lists in the node table. */
interface VisibleGraph {
  readonly nodes: TopologyNode[];
  readonly links: TopologyLink[];
}

/** Ids connected to `nodeId` by any link, in either direction. */
function neighboursOf(links: readonly TopologyLink[], nodeId: string): Set<string> {
  const neighbours = new Set<string>();
  for (const link of links) {
    if (link.source === nodeId) {
      neighbours.add(link.target);
    } else if (link.target === nodeId) {
      neighbours.add(link.source);
    }
  }
  return neighbours;
}

/**
 * Applies the three view filters of plan 0.7.5 to one snapshot.
 *
 * - `includeExternal` false drops every external node and, with it, every link
 *   that touches one, so no dangling edge reaches the graph.
 * - A host filter keeps that host and its direct neighbours, so the edges of
 *   the host the operator is reading stay on the map. The node list is built
 *   from the same result, which is why list and graph can never disagree.
 * - A port keeps only the nodes that expose it.
 *
 * A link survives only when both of its endpoints survive every filter, so the
 * graph never draws an edge to a node the filters hid. No rule here removes a
 * node because it is stale or down: a quiet host keeps its row, its shape and
 * its last known ports (plan 0.10.2 row 8).
 */
function filterSnapshot(
  snapshot: TopologySnapshot,
  includeExternal: boolean,
  hostId: string,
  port: number | null,
): VisibleGraph {
  const hostFiltered = hostId !== ALL_HOSTS;
  const neighbours = hostFiltered ? neighboursOf(snapshot.links, hostId) : new Set<string>();

  const nodes = snapshot.nodes.filter((node) => {
    if (!includeExternal && !isHostNode(node)) {
      return false;
    }
    if (hostFiltered && node.id !== hostId && !neighbours.has(node.id)) {
      return false;
    }
    if (port !== null && !uniquePorts(node.ports).includes(port)) {
      return false;
    }
    return true;
  });

  const visibleIds = new Set(nodes.map((node) => node.id));
  const links = snapshot.links.filter(
    (link) => visibleIds.has(link.source) && visibleIds.has(link.target),
  );
  return { nodes, links };
}

/** One option of the host filter: the node id the select submits and the name it shows. */
interface HostOption {
  readonly id: string;
  readonly label: string;
}

/**
 * The host nodes of the snapshot as select options, ordered by label so the
 * list does not reshuffle between two 30-second refreshes. Options come from
 * the whole snapshot, never from the filtered result, or choosing a host would
 * remove every other host from the dropdown.
 */
function buildHostOptions(nodes: readonly TopologyNode[]): HostOption[] {
  const options: HostOption[] = [];
  for (const node of nodes) {
    if (isHostNode(node)) {
      options.push({ id: node.id, label: nodeLabel(node) });
    }
  }
  return options.sort((left, right) => left.label.localeCompare(right.label));
}

/** Counts the topology screen derives at render for its summary line. */
interface GraphSummary {
  /** Managed hosts in the arrays counted. */
  readonly hosts: number;
  /** External endpoints in the arrays counted. */
  readonly external: number;
  /** Connections whose two endpoints are managed hosts. */
  readonly interHostLinks: number;
  /** Every connection in the arrays counted. */
  readonly links: number;
}

/**
 * Counts hosts, external endpoints and connections for the summary line. The
 * inter-host count is what `fixtures/topology-expected.json` states as the one
 * expected edge, so a reviewer can compare the two numbers on screen.
 */
function summarise(nodes: readonly TopologyNode[], links: readonly TopologyLink[]): GraphSummary {
  const hostIds = new Set<string>();
  for (const node of nodes) {
    if (isHostNode(node)) {
      hostIds.add(node.id);
    }
  }
  let interHostLinks = 0;
  for (const link of links) {
    if (hostIds.has(link.source) && hostIds.has(link.target)) {
      interHostLinks += 1;
    }
  }
  const hosts = hostIds.size;
  return { hosts, external: nodes.length - hosts, interHostLinks, links: links.length };
}

/** `host` / `hosts`, for the summary line. */
function plural(count: number, singular: string, pluralForm: string): string {
  return count === 1 ? singular : pluralForm;
}

/**
 * The footer summary of the arrays it is handed: `3 hosts · 2 external
 * endpoints · 1 inter-host connection · 4 connections in total` for the whole
 * snapshot, and `… 2 connections shown` once a filter narrows the arrays. The
 * counts always describe the filtered view the graph, the node list and the
 * status line render, and `filtered` switches only the closing wording: a
 * narrowed count worded as the snapshot's total would contradict the status
 * line directly above it (plan 0.7.5).
 */
function describeSummary(summary: GraphSummary, filtered: boolean): string {
  const connectionTail = filtered ? 'shown' : 'in total';
  return [
    `${String(summary.hosts)} ${plural(summary.hosts, 'host', 'hosts')}`,
    `${String(summary.external)} ${plural(summary.external, 'external endpoint', 'external endpoints')}`,
    `${String(summary.interHostLinks)} inter-host ${plural(summary.interHostLinks, 'connection', 'connections')}`,
    `${String(summary.links)} ${plural(summary.links, 'connection', 'connections')} ${connectionTail}`,
  ].join(SEGMENT_SEPARATOR);
}

/** How much of the snapshot the filters left on screen, for the status line under the toolbar. */
function describeShown(shown: GraphSummary, total: GraphSummary): string {
  const shownNodes = shown.hosts + shown.external;
  const totalNodes = total.hosts + total.external;
  return `Showing ${String(shownNodes)} of ${String(totalNodes)} nodes and ${String(shown.links)} of ${String(total.links)} connections.`;
}

/**
 * An ISO-8601 instant as the operator's local date and time. A timestamp that
 * cannot be parsed is shown as it arrived rather than as `Invalid Date`. The
 * clock is never read here — only the timestamp the server sent is formatted —
 * and the call sits in a module-level function because the React Compiler's
 * purity rule rejects work of this kind inline in a component body.
 */
function formatLocalTime(iso: string): string {
  const parsed = Date.parse(iso);
  if (Number.isNaN(parsed)) {
    return iso;
  }
  return new Date(parsed).toLocaleString();
}

/** When the snapshot was generated and how often it is meant to be refreshed. */
function freshnessSentence(generatedAt: string): string {
  return `Snapshot generated ${formatLocalTime(generatedAt)} · refreshed every ${String(REFRESH_CADENCE_SECONDS)} s`;
}

/** The detail under a failed refresh: when the retained snapshot was built. */
function generatedDetail(generatedAt: string): string {
  return `It was generated ${formatLocalTime(generatedAt)}; connections may have changed since.`;
}

/**
 * The notice the server's own `stale` flag earns (plan 0.7.4, plan 0.7.5): the
 * snapshot is old because the last rebuild failed or the worker stopped, so the
 * screen says so, says when it was built, and keeps the last known map.
 */
function staleSnapshotSentence(generatedAt: string): string {
  return `This snapshot is stale. It was generated ${formatLocalTime(generatedAt)} and connections may have changed since, so the last known map is shown.`;
}

/**
 * The empty state for filters that match nothing, naming the filters that are
 * active so an empty map is never mistaken for a fleet without connections.
 * `hostLabel` is the chosen host's name, or `null` when no host is filtered.
 */
function emptyFilterMessage(
  includeExternal: boolean,
  hostLabel: string | null,
  port: number | null,
): string {
  const applied: string[] = [];
  if (hostLabel !== null) {
    applied.push(`host ${hostLabel}`);
  }
  if (port !== null) {
    applied.push(`port ${String(port)}`);
  }
  if (!includeExternal) {
    applied.push('external endpoints hidden');
  }
  if (applied.length === 0) {
    return MESSAGE_FILTERED_EMPTY;
  }
  return `${MESSAGE_FILTERED_EMPTY} ${applied.join(FILTER_SEPARATOR)}.`;
}

/** The sentence a failed first read shows: the server's own message when it sent one. */
function describeError(error: ApiRequestError): string {
  const message = error.message.trim();
  return message === '' ? MESSAGE_ERROR_FALLBACK : message;
}

/** A node's stable row key: the snapshot's own id, which survives a refresh. */
function nodeKey(node: TopologyNode): string {
  return node.id;
}

/* ============================================================================
 * Node list cells
 * ========================================================================== */

/**
 * The Status cell. A managed host wears the tone `hostStatusTone` gives its
 * state — the one status → tone mapping of the dashboard, so the table and the
 * canvas cannot disagree about what colour a host is. An external leaf has no
 * host status, so it says so in plain text rather than borrowing a status
 * colour (plan 0.7.5: colour means status).
 */
function NodeStatusCell({ node }: { readonly node: TopologyNode }): ReactElement {
  if (!isHostNode(node)) {
    return <span style={styles.mutedCell}>{NO_HOST_STATUS}</span>;
  }
  if (node.status === null) {
    return <StatusBadge tone="neutral" label={UNKNOWN_STATUS_LABEL} />;
  }
  return <StatusBadge tone={hostStatusTone(node.status)} label={statusLabel(node.status)} />;
}

/**
 * The node list columns. They render the whole filtered graph in text — kind,
 * status, ports and staleness markers spelled out for a screen reader — beside
 * the graph's own keyboard path, and the rows are the same objects
 * `TopologyGraph` draws (plan 0.6.5).
 */
const NODE_COLUMNS: TableColumn<TopologyNode>[] = [
  { key: 'node', header: 'Node', render: (node) => nodeLabel(node) },
  { key: 'kind', header: 'Kind', render: (node) => kindLabel(node.kind) },
  { key: 'status', header: 'Status', render: (node) => <NodeStatusCell node={node} /> },
  { key: 'ports', header: 'Ports', render: (node) => portsLabel(node.ports) },
  { key: 'marker', header: 'Marker', render: (node) => markerLabel(node) },
];

/* ============================================================================
 * The page
 * ========================================================================== */

/**
 * The `/topology` screen: the toolbar, the force graph, the selected node's
 * detail panel and the node list, over one snapshot read on the hook's own
 * cadence. The component owns the view state — the external switch, the host
 * and port filters and the selected node id — plus the last read failure, held
 * only while the cache holds no snapshot so a poll cannot blank the error
 * state: every server value is read from the query cache on render.
 */
export function TopologyPage(): ReactElement {
  // Names the page region from the heading it renders, so the landmark is
  // announced by the same words a sighted reader sees instead of by a second
  // copy of the title (plan 0.6.5 accessible semantics).
  const titleId = useId();

  // One read, on the hook's 30-second cadence (plan 0.4.5). The full snapshot
  // (`include_external=true`) is requested whatever the switch says and the
  // switch is applied below by `kind`: the hook's cache key carries the flag, so
  // handing it the switch itself would keep two cached snapshots and refetch on
  // every press of a view-only control — blanking the graph, the node list and
  // the open detail panel for the length of that request — and would hide the
  // external endpoint count the summary line reports. The server-side filter
  // drops exactly the nodes and links the switch drops here, so the arrays this
  // page derives match the other variant.
  const topology = useTopology(true);

  const [includeExternal, setIncludeExternal] = useState<boolean>(DEFAULT_INCLUDE_EXTERNAL);
  const [hostFilter, setHostFilter] = useState<string>(ALL_HOSTS);
  const [portFilter, setPortFilter] = useState<string>('');
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [lastFailure, setLastFailure] = useState<ApiRequestError | null>(null);

  // query-core's `fetchState` clears `error` and sets `status: 'pending'` on
  // every fetch of a query that holds no `data`
  // (`...data === void 0 && { error: null, status: 'pending' }`), so the 30 s
  // poll of a failed read with nothing cached would drop the failure for the
  // length of the request and flash the loading message. Remember the error
  // and keep showing it while the cache still holds no snapshot; a successful
  // read sets `data` on the same render the failure clears, so a stale error
  // can never sit beside a snapshot (plan 0.4.5, 0.7.5, 0.14.1).
  if (topology.error !== null) {
    if (lastFailure !== topology.error) {
      setLastFailure(topology.error);
    }
  } else if (!topology.isFetching && lastFailure !== null) {
    setLastFailure(null);
  }

  const snapshot = topology.data;
  const error = topology.error;
  // The failure to render while the cache holds no snapshot: the query's own
  // error when it has one, otherwise the last one it reported, because
  // query-core clears `error` for the length of the poll that follows a failed
  // read with no data (plan 0.4.5, 0.7.5, 0.14.1).
  const retainedFailure = snapshot === undefined ? lastFailure : null;
  const shownError = error ?? retainedFailure;

  const retry = (): void => {
    void topology.refetch();
  };

  // The page's single level-1 heading, rendered in every state the screen has.
  // `Card` renders a caller-supplied heading element untouched at its own level
  // and then emits no `aria-labelledby` of its own (plan 0.6.2), so the panel
  // and the region below carry one heading and one name between them: the
  // region is named from this h1 through `titleId` (plan 0.6.5).
  const pageHeading = (
    <h1 id={titleId} style={styles.title}>
      {TITLE}
    </h1>
  );

  // No snapshot yet: either the first read is in flight or it failed, and
  // those are two different states (plan 0.7.5, plan 0.14.1). The failure is
  // read from `shownError` so the poll that follows a failed read keeps it on
  // screen instead of swapping to the loading message for the length of the
  // request; the snapshot-defined branch below keeps reading `error`, where
  // the cached snapshot keeps query-core from clearing it. The state message
  // sits under the page heading like it does under the panel's, so this state
  // reaches a screen reader through the same h1 as the map does.
  if (snapshot === undefined) {
    return (
      <section aria-labelledby={titleId} style={styles.root}>
        <Card title={pageHeading}>
          <p style={styles.lede}>{PAGE_LEDE}</p>
          {shownError === null ? (
            <StateMessage kind="loading" message={MESSAGE_LOADING} />
          ) : (
            <StateMessage kind="error" message={describeError(shownError)} onRetry={retry} />
          )}
        </Card>
      </section>
    );
  }

  const hostOptions = buildHostOptions(snapshot.nodes);
  // A host filter naming a host the snapshot no longer carries falls back to
  // "all hosts" for this render instead of matching no node at all, so a host
  // deleted while its row was selected cannot strand the screen on an empty map.
  // The select is bound to the effective value, so what it shows is what is
  // applied.
  const activeHostId = hostOptions.some((option) => option.id === hostFilter)
    ? hostFilter
    : ALL_HOSTS;
  const activeHostLabel = hostOptions.find((option) => option.id === activeHostId)?.label ?? null;
  const filteredHostLabel = activeHostId === ALL_HOSTS ? null : (activeHostLabel ?? activeHostId);

  const portState = readPortFilter(portFilter);
  const visible = filterSnapshot(snapshot, includeExternal, activeHostId, portState.port);
  const filtersActive = !includeExternal || activeHostId !== ALL_HOSTS || portState.port !== null;

  // The selected node is derived from this render's snapshot rather than kept
  // as an object in state, so a 30-second refresh can never leave the panel
  // describing a node the snapshot no longer holds.
  const selectedNode =
    selectedId === null ? undefined : snapshot.nodes.find((node) => node.id === selectedId);
  const selectionLost = selectedId !== null && selectedNode === undefined;

  const total = summarise(snapshot.nodes, snapshot.links);
  const shown = summarise(visible.nodes, visible.links);

  const toggleExternal = (): void => {
    setIncludeExternal((current) => !current);
  };

  const clearFilters = (): void => {
    setIncludeExternal(DEFAULT_INCLUDE_EXTERNAL);
    setHostFilter(ALL_HOSTS);
    setPortFilter('');
  };

  const selectNode = (node: TopologyNode): void => {
    setSelectedId(node.id);
  };

  const closeDetail = (): void => {
    setSelectedId(null);
  };

  // The external switch is an `aria-pressed` Button rather than a checkbox:
  // the design layer has no checkbox primitive and a raw `<input>` is forbidden
  // (plan 0.6.5), so the pressed state carries the switch — the pattern
  // `TimeRangePicker` uses for its selected range.
  const actions = (
    <div style={styles.actions}>
      <Button
        type="button"
        size="sm"
        variant={includeExternal ? 'primary' : 'ghost'}
        aria-pressed={includeExternal}
        onClick={toggleExternal}
      >
        {BUTTON_EXTERNAL_ENDPOINTS}
      </Button>
      <Button
        type="button"
        size="sm"
        variant="ghost"
        disabledReason={filtersActive ? undefined : REASON_NOTHING_FILTERED}
        onClick={clearFilters}
      >
        {BUTTON_CLEAR_FILTERS}
      </Button>
    </div>
  );

  const panel =
    selectedNode !== undefined ? (
      <div style={styles.detailColumn}>
        <NodeDetail node={selectedNode} onClose={closeDetail} />
      </div>
    ) : selectionLost ? (
      <div style={styles.detailColumn}>
        <StateMessage kind="empty" message={MESSAGE_SELECTION_LOST}>
          <Button type="button" variant="secondary" size="sm" onClick={closeDetail}>
            {BUTTON_CLOSE_DETAIL}
          </Button>
        </StateMessage>
      </div>
    ) : null;

  return (
    <section aria-labelledby={titleId} style={styles.root}>
      <Card
        title={pageHeading}
        actions={snapshot.nodes.length === 0 ? undefined : actions}
        footer={
          <>
            <p style={styles.footerLine}>{describeSummary(shown, filtersActive)}</p>
            <p style={styles.footerLine}>{freshnessSentence(snapshot.generated_at)}</p>
          </>
        }
      >
        <p style={styles.lede}>{PAGE_LEDE}</p>
        {error === null ? null : (
          <StateMessage kind="error" message={MESSAGE_REFRESH_FAILED} onRetry={retry}>
            <p style={styles.stateDetail}>{generatedDetail(snapshot.generated_at)}</p>
          </StateMessage>
        )}
        {error === null && snapshot.stale ? (
          <div role="status" style={styles.staleNotice}>
            <p style={styles.staleNoticeText}>{staleSnapshotSentence(snapshot.generated_at)}</p>
            <Button type="button" variant="secondary" size="sm" onClick={retry}>
              {BUTTON_RETRY}
            </Button>
          </div>
        ) : null}
        {snapshot.nodes.length === 0 ? (
          <StateMessage kind="empty" message={MESSAGE_EMPTY_SNAPSHOT}>
            <p style={styles.stateDetail}>{MESSAGE_EMPTY_SNAPSHOT_DETAIL}</p>
          </StateMessage>
        ) : (
          <>
            <div style={styles.toolbar}>
              <div style={styles.hostControl}>
                <Field label={HOST_FILTER_LABEL} hint={HOST_FILTER_HINT}>
                  <Select
                    value={activeHostId}
                    onChange={(event) => {
                      setHostFilter(event.target.value);
                    }}
                  >
                    <option value={ALL_HOSTS}>{ALL_HOSTS_LABEL}</option>
                    {hostOptions.map((option) => (
                      <option key={option.id} value={option.id}>
                        {option.label}
                      </option>
                    ))}
                  </Select>
                </Field>
              </div>
              <div style={styles.portControl}>
                <Field
                  label={PORT_FILTER_LABEL}
                  hint={PORT_FILTER_HINT}
                  error={portState.error ?? undefined}
                >
                  <TextInput
                    type="text"
                    inputMode="numeric"
                    autoComplete="off"
                    spellCheck={false}
                    value={portFilter}
                    onChange={(event) => {
                      setPortFilter(event.target.value);
                    }}
                  />
                </Field>
              </div>
            </div>
            {filtersActive ? (
              <p role="status" style={styles.toolbarStatus}>
                {describeShown(shown, total)}
              </p>
            ) : null}
            {visible.nodes.length === 0 ? (
              <StateMessage
                kind="empty"
                message={emptyFilterMessage(
                  includeExternal,
                  filteredHostLabel,
                  portState.port,
                )}
              >
                <Button type="button" variant="secondary" size="sm" onClick={clearFilters}>
                  {BUTTON_CLEAR_FILTERS_EMPTY}
                </Button>
              </StateMessage>
            ) : (
              <>
                <div style={styles.workspace}>
                  <div style={styles.graphColumn}>
                    <TopologyGraph
                      nodes={visible.nodes}
                      links={visible.links}
                      onSelect={selectNode}
                      selectedId={selectedId}
                    />
                  </div>
                  {panel}
                </div>
                <div style={styles.nodeList}>
                  <Table<TopologyNode>
                    columns={NODE_COLUMNS}
                    rows={visible.nodes}
                    rowKey={nodeKey}
                    onRowClick={selectNode}
                    loading={topology.isLoading}
                    empty={MESSAGE_NODE_LIST_EMPTY}
                    caption={NODE_LIST_CAPTION}
                  />
                </div>
              </>
            )}
          </>
        )}
      </Card>
    </section>
  );
}

/**
 * Default export alongside the named one, so `router.tsx` resolves the
 * `/topology` route element whichever import style it uses.
 */
export default TopologyPage;

