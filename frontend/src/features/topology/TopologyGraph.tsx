/**
 * TopologyGraph — the auto-discovered fleet graph (AAP 0.6.2, 0.7.5, 0.10.2 feature 8).
 *
 * A pure renderer. The page polls `GET /api/v1/topology` every 30 seconds and
 * hands the snapshot's already-filtered `nodes` and `links` in, so this file
 * fetches nothing, owns no timer, opens no socket and subscribes to no stream
 * (AAP 0.4.5). It draws what it is given and reports a selection through
 * `onSelect`.
 *
 * Four rules the canvas keeps true:
 *
 * - The snapshot objects are never handed to the force simulation.
 *   `react-force-graph-2d` writes `x`/`y`/`vx`/`vy` onto the nodes it lays out
 *   and replaces each link's `source`/`target` ids with node references, which
 *   would rewrite the query cache's own data (AAP 0.14.1). Fresh local copies
 *   are built in a `useMemo` keyed on the two prop arrays, and a link whose
 *   endpoint is missing from `nodes` is dropped so the engine never sees a
 *   dangling edge.
 * - A host that stopped reporting stays on the graph. It is drawn dimmed with
 *   the palette's stale or down opacity, inside a dashed ring, with a `stale`
 *   marker beside its name and its last known ports still drawn underneath
 *   (AAP 0.7.5, N3, 0.10.2 row 8). No node is hidden because its data went
 *   quiet.
 * - Labels are placed once per frame, never one node at a time, and painted
 *   after every shape. They keep a constant on-screen size, so where the
 *   layout parks two nodes closer than the sum of their label half-widths the
 *   name lines collide and one node's port line lands under a neighbour's
 *   name. `onRenderFramePost` plans every block in screen px — the selection
 *   first, then hosts, then external leaves — nudging a colliding block below
 *   the ones already placed and dropping its port line, or the whole label,
 *   when the displacement budget runs out, and then draws what it placed once
 *   every node shape is down, so a shape painted late in the frame cannot
 *   cover a label painted early. The node keeps its shape, its tooltip and its
 *   row in the page's node list either way.
 * - Colour, font and opacity come only from `theme.graphPalette` (AAP 0.6.3,
 *   0.6.5). The numbers canvas drawing needs — radii, ring gaps, label sizes,
 *   the simulation's tick budget — are the named constants below, beside the
 *   drawing code that uses them.
 *
 * Keyboard path: a canvas cannot take focus and a graph node is not a button,
 * so this component renders one `role="img"` wrapper whose label states the
 * counts, and the page's node list is what selects nodes through `onSelect`.
 * That division is deliberate (AAP 0.6.5): do not add a hidden focusable layer
 * over the canvas.
 */
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import type { CSSProperties, ReactElement } from 'react';
import ForceGraph2D from 'react-force-graph-2d';
import type { ForceGraphMethods, LinkObject, NodeObject } from 'react-force-graph-2d';

import type { HostStatus, TopologyLink, TopologyNode, TopologyNodeKind } from '../../api/types';
import { hostStatusTone } from '../../components/ui/Badge';
import type { StatusTone } from '../../components/ui/Badge';
import { StateMessage } from '../../components/ui/StateMessage';
import { graphPalette, spacePx } from '../../theme';

/** Props of {@link TopologyGraph}. */
export interface TopologyGraphProps {
  /** Snapshot nodes, already filtered by the page (host, port, `include_external`). */
  nodes: TopologyNode[];
  /** Snapshot links, already filtered by the page; a link with an absent endpoint is dropped. */
  links: TopologyLink[];
  /** Receives the original snapshot node the operator picked — never a simulation object. */
  onSelect: (node: TopologyNode) => void;
  /**
   * Id of the node the page has selected, so the highlight ring follows the
   * page's own choice. When omitted the graph highlights the last node it
   * reported through `onSelect`; `null` clears the highlight.
   */
  selectedId?: string | null;
  /** Height of the graph in px; fixed by default so the panel keeps its size between polls. */
  height?: number;
}

/** One node as the simulation lays it out: a private copy of a `TopologyNode`. */
type GraphNode = {
  id: string;
  kind: TopologyNodeKind;
  label: string;
  status: HostStatus | null;
  ports: number[];
  stale: boolean;
};

/**
 * One edge as the simulation rewrites it: `source` and `target` start as node
 * ids and the engine replaces them with node references, which is why the code
 * that reads them goes through {@link endpointId}.
 */
type GraphLink = {
  source: string;
  target: string;
  ports: number[];
  establishedCount: number;
};

/** A laid-out node: the copied fields plus the coordinates the engine writes. */
type SimNode = NodeObject<GraphNode>;
/** A laid-out edge: the copied fields plus the rewritten endpoints. */
type SimLink = LinkObject<GraphNode, GraphLink>;
/** The imperative handle `react-force-graph-2d` forwards; only its typed methods are called. */
type GraphHandle = ForceGraphMethods<SimNode, SimLink>;
/** A port entry, for a wire version that carries `{port}` objects beside plain numbers. */
type PortEntry = { port: number };

/* ============================================================================
 * Canvas constants
 *
 * `react-force-graph-2d` paints under a `translate` + `scale(zoom)` canvas
 * transform, so every length written in a paint callback is multiplied by the
 * zoom factor on screen. The node shapes, link widths and arrow heads are
 * graph units and scale with the map. The label block and the two rings beside
 * a node must keep their on-screen size instead, so their lengths are named
 * `_PX` here and divided by the frame's scale at paint time through
 * {@link pxToGraphUnits} — leaving them in graph units would push a label or a
 * ring tens of pixels away from its node at a high zoom. They are named next
 * to the drawing code because a bare number in a paint callback is unreadable;
 * none of them is a colour, and every colour comes from `graphPalette`.
 * ========================================================================== */

/**
 * Canvas height when the page passes none, in px: eight 64px steps plus one
 * 48px step (560). Derived from the spacing scale rather than written as a bare
 * length, so the wrapper's height stays tied to the token scale (AAP 0.6.5).
 */
const DEFAULT_HEIGHT_PX = spacePx[8] * 8 + spacePx[7];

/**
 * Width used until the ResizeObserver reports a real size, in px: ten 64px
 * steps (640), from the spacing scale (AAP 0.6.5). First paint and a hidden tab
 * both measure 0, and a 0 × 0 canvas would draw nothing at all.
 */
const FALLBACK_WIDTH_PX = spacePx[8] * 10;

/** Radius of a host node with no links, in graph units. */
const HOST_NODE_RADIUS = 6;
/** Half the side of an external leaf's square, so the two node kinds differ in shape. */
const EXTERNAL_NODE_HALF_SIZE = 5;
/** Extra radius per connection, capped so a hub reads at a glance without swallowing the map. */
const DEGREE_RADIUS_STEP = 1.2;
const MAX_DEGREE_STEPS = 4;
/** Slack around the drawn shape so a small node is still clickable. */
const POINTER_PADDING = spacePx[1];

/**
 * Dashed ring drawn around a stale or unhealthy node, outside its shape:
 * clearance, stroke width and dash pattern in screen px, converted to graph
 * units at paint time so the ring keeps its on-screen size at every zoom.
 */
const STALE_RING_GAP_PX = 3;
const STALE_RING_WIDTH_PX = 1;
const STALE_RING_DASH_PX = [3, 2];
/** Selection ring sits beyond the stale ring so both can be seen at once; its lengths are screen px too. */
const SELECTION_RING_GAP_PX = STALE_RING_GAP_PX + STALE_RING_WIDTH_PX + 1;
const SELECTION_RING_WIDTH_PX = 2;

/**
 * Label metrics: the gap below the shape in screen px (wide enough to clear
 * the selection ring), converted to graph units at paint time so the label
 * block stays the same distance below its node however far the view is zoomed
 * in; and the line spacing of the label and port lines.
 */
const LABEL_GAP_PX = spacePx[2];
const LABEL_LINE_HEIGHT = 1.2;
/** Longer names are cut with an ellipsis rather than running into a neighbour. */
const LABEL_MAX_CHARACTERS = 24;
/** Port line typography and length: `8080 · 6379`, with a `+N` tail past the cap. */
const PORT_LABEL_FONT_RATIO = 0.85;
const PORT_LABEL_MAX_ENTRIES = 4;
const PORT_SEPARATOR = ' · ';
/**
 * Zoom below which the port line is left to the node's tooltip: the labels keep
 * a constant on-screen size, so once the view is zoomed out far enough the
 * extra line would collide with neighbouring nodes. The placement planner
 * applies the rule, which is why it measures in screen px.
 */
const MIN_PORT_LABEL_ZOOM = 0.7;

/**
 * Height of a label's name line on screen, in px: the palette's label size at
 * the labels' line spacing. The placement planner lays the blocks out in screen
 * px because labels keep a constant on-screen size however far the view is
 * zoomed; the tokens are therefore the only numbers involved (AAP 0.6.5).
 */
const NAME_LINE_PX = graphPalette.labelFontSize * LABEL_LINE_HEIGHT;
/** Height of a node's port line on screen, in px: the ratio-scaled port font at the same line spacing. */
const PORT_LINE_PX = graphPalette.labelFontSize * PORT_LABEL_FONT_RATIO * LABEL_LINE_HEIGHT;
/**
 * Clearance the placement planner keeps between two label blocks, in screen
 * px: one spacing step, so a stack of labels still reads as separate blocks.
 */
const LABEL_CLEARANCE_PX = spacePx[1];
/**
 * Furthest the placement planner may move a label down from its natural anchor,
 * in screen px: two label blocks, each a name line, a port line and the
 * clearance that follows it. The budget exists because a label pushed further
 * from its own node would sit nearer another node than the one it names, which
 * misreads the graph; past it the label is left undrawn until zooming in
 * separates the nodes again.
 */
const LABEL_MAX_SHIFT_PX = (NAME_LINE_PX + PORT_LINE_PX + LABEL_CLEARANCE_PX) * 2;

/** Edge geometry: a thin line, thicker for a link that carries several connections. */
const LINK_WIDTH = 1;
const LINK_WIDTH_STEP = 0.5;
const MAX_LINK_WIDTH_STEPS = 4;
/** The arrow head that shows direction without a legend. */
const ARROW_LENGTH = 4;
const ARROW_REL_POS = 1;

/**
 * Simulation budget. The graph only changes on a 30-second poll, so the layout
 * settles within a bounded number of ticks and then stops drawing; an
 * unbounded run would keep a CPU busy on an idle screen (AAP 0.10.2 row 8).
 */
const SIMULATION_COOLDOWN_TICKS = 60;
/**
 * Initial framing: a short animated fit leaves the whole graph in view. The
 * padding is generous because `zoomToFit`'s bounding box covers the node shapes
 * only, while the label and port lines are drawn below each node at a constant
 * on-screen size — without room for them the label of a bottom-edge node is cut
 * off by the canvas boundary.
 */
const FIT_DURATION_MS = 250;
const FIT_PADDING_PX = spacePx[8];

const FULL_OPACITY = 1;
const FULL_CIRCLE = 2 * Math.PI;
const STALE_MARKER = 'stale';
const DOWN_MARKER = 'down';
const DEGRADED_MARKER = 'degraded';
const UNKNOWN_ENDPOINT_LABEL = 'unknown endpoint';
const EMPTY_MESSAGE = 'No topology in this snapshot.';
const ELLIPSIS = '…';

/* ============================================================================
 * Canvas geometry
 * ========================================================================== */

/**
 * A screen-px length as graph units for the frame's zoom factor.
 *
 * Every paint callback runs under the frame's `scale(zoom)` transform, so a
 * length drawn in graph units is multiplied by the zoom on screen: a ring gap
 * or a label gap that should measure the same number of screen px at every
 * zoom has to be divided by the frame's scale before it is written to the
 * context. A non-finite or non-positive scale falls back to 1 — the fallback
 * the label pass applies to its own `globalScale` — so a bad transform cannot
 * divide a length to `Infinity` or turn a dash pattern into `NaN`.
 */
function pxToGraphUnits(px: number, scale: number): number {
  const safeScale = Number.isFinite(scale) && scale > 0 ? scale : 1;
  return px / safeScale;
}

/*
 * The wrapper fills its parent horizontally and takes its height from the
 * `height` prop, so the ResizeObserver measures exactly the box the canvas is
 * sized to (AAP 0.6.2 layout rule: the page gives the panel its width).
 */
const WRAPPER_STYLE: CSSProperties = {
  position: 'relative',
  inlineSize: '100%',
  minInlineSize: 0,
};

/* ============================================================================
 * Palette mapping
 * ========================================================================== */

/**
 * Fill per badge tone. `hostStatusTone` is the dashboard's one status → tone
 * mapping (Badge.tsx), so the graph's colours and the status badges beside it
 * cannot drift apart; `graphPalette` names its keys by host state, which is why
 * the translation happens here once.
 */
const TONE_FILLS: Record<StatusTone, string> = {
  up: graphPalette.hostUp,
  warning: graphPalette.hostDegraded,
  critical: graphPalette.hostDown,
  down: graphPalette.hostDown,
  neutral: graphPalette.hostUnknown,
};

/** Fill for a host status; a status this bundle predates is drawn neutral, not in another state's colour. */
function fillForStatus(status: HostStatus | null): string {
  if (status === null) {
    return graphPalette.hostUnknown;
  }
  const tone = hostStatusTone(status);
  return TONE_FILLS[tone] ?? graphPalette.hostUnknown;
}

/**
 * The fill a node is drawn in. An external leaf is never given a host's status
 * colour: telling "a host I manage" from "an address a host talked to" is the
 * first thing the graph has to answer (AAP 0.7.5).
 */
function fillForNode(node: GraphNode): string {
  switch (node.kind) {
    case 'external':
      return graphPalette.external;
    case 'host':
      return fillForStatus(node.status);
    default: {
      // Exhaustiveness guard (AAP 0.14.1): the assignment fails the build as
      // soon as a `TopologyNodeKind` member is added without a case above, and
      // a kind that reaches here from a newer backend is drawn neutral.
      const unknownKind: never = node.kind;
      void unknownKind;
      return graphPalette.hostUnknown;
    }
  }
}

/**
 * Opacity a node is drawn at. A stale node, and a host the liveness sweep has
 * marked degraded or down, is dimmed with the palette's stale/down opacity
 * rather than hidden (AAP 0.7.5, 0.10.2 row 8); every other state is opaque.
 */
function opacityFor(node: GraphNode): number {
  if (node.stale) {
    return graphPalette.staleOpacity;
  }
  switch (node.status) {
    case 'down':
      return graphPalette.downOpacity;
    case 'degraded':
      return graphPalette.downOpacity;
    case null:
    case 'up':
    case 'pending':
    case 'disabled':
    case 'auth_failed':
      return FULL_OPACITY;
    default: {
      const unknownStatus: never = node.status;
      void unknownStatus;
      return FULL_OPACITY;
    }
  }
}

/**
 * Word drawn beside the node's name when the node is not fully healthy — the
 * marker that replaces a silent disappearance from the graph. `null` for a
 * healthy host and for an external leaf.
 */
function markerFor(node: GraphNode): string | null {
  if (node.stale) {
    return STALE_MARKER;
  }
  switch (node.status) {
    case 'down':
      return DOWN_MARKER;
    case 'degraded':
      return DEGRADED_MARKER;
    case null:
    case 'up':
    case 'pending':
    case 'disabled':
    case 'auth_failed':
      return null;
    default: {
      const unknownStatus: never = node.status;
      void unknownStatus;
      return null;
    }
  }
}

/**
 * Node radius in graph units: the base for the node's kind plus one capped step
 * per connection, so a busy host reads as a hub.
 */
function radiusFor(node: GraphNode, degree: number): number {
  const base = node.kind === 'external' ? EXTERNAL_NODE_HALF_SIZE : HOST_NODE_RADIUS;
  const steps = Math.min(Math.max(degree, 0), MAX_DEGREE_STEPS);
  return base + steps * DEGREE_RADIUS_STEP;
}

/**
 * The id of an edge endpoint. Before the engine lays the graph out a link's
 * `source`/`target` are node ids; afterwards they are node objects, so the
 * accessor callbacks read through this and never assume either shape.
 */
function endpointId(endpoint: unknown): string | null {
  if (typeof endpoint === 'string') {
    return endpoint;
  }
  if (typeof endpoint === 'object' && endpoint !== null && 'id' in endpoint) {
    const id: unknown = endpoint.id;
    return typeof id === 'string' ? id : null;
  }
  return null;
}

/* ============================================================================
 * Value helpers
 * ========================================================================== */

/**
 * Turns a port list into sorted, unique port numbers. The wire contract in
 * `api/types.ts` carries a plain number list; the normaliser also reads
 * `{port}` entries so a schema that grows a protocol or bind field does not
 * break the ports drawn on the node.
 */
function normalisePorts(entries: readonly (number | PortEntry)[]): number[] {
  const unique = new Set<number>();
  for (const entry of entries) {
    const port = typeof entry === 'number' ? entry : entry.port;
    if (Number.isInteger(port) && port > 0) {
      unique.add(port);
    }
  }
  return [...unique].sort((left, right) => left - right);
}

/** The port line drawn on the canvas: `8080 · 6379`, with a `+N` tail past the cap. */
function formatPorts(ports: readonly number[]): string {
  if (ports.length <= PORT_LABEL_MAX_ENTRIES) {
    return ports.join(PORT_SEPARATOR);
  }
  const shown = ports.slice(0, PORT_LABEL_MAX_ENTRIES).join(PORT_SEPARATOR);
  return `${shown} +${ports.length - PORT_LABEL_MAX_ENTRIES}`;
}

/** Every port of a tooltip, untruncated — the tooltip is where the full list stays readable however far the view is zoomed. */
function formatPortList(ports: readonly number[]): string {
  return ports.join(', ');
}

/** Cuts a name at the label budget with an ellipsis instead of letting it overflow. */
function truncateLabel(label: string): string {
  if (label.length <= LABEL_MAX_CHARACTERS) {
    return label;
  }
  return `${label.slice(0, LABEL_MAX_CHARACTERS - 1)}${ELLIPSIS}`;
}

/** Singular or plural, so the accessible label and tooltips read as sentences. */
function pluralize(count: number, singular: string, plural: string): string {
  return count === 1 ? singular : plural;
}

/**
 * Escapes text that is placed in an HTML tooltip string. `float-tooltip`
 * sanitises tooltip markup and injects it as HTML, so labels and addresses are
 * escaped here and the `<br/>` and `<strong>` this file adds stay the only
 * markup in the string.
 */
function escapeHtml(value: string): string {
  return value
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;');
}

/* ============================================================================
 * Label placement
 *
 * Labels keep a constant on-screen size, so the force layout can park two
 * nodes closer than the sum of their label half-widths and leave the name
 * lines overlapping. The planner below places every label block in screen px,
 * once per frame, in priority order; `paintLabels` draws exactly what it
 * placed, so what was measured is what is drawn and no two blocks collide.
 * ========================================================================== */

/**
 * The name line as the canvas draws it: the truncated name plus the status
 * marker word when the node carries one. Composed here once so the planner
 * measures the very string `paintLabels` draws — the two cannot drift apart.
 */
function labelNameText(node: GraphNode): string {
  const name = truncateLabel(node.label);
  const marker = markerFor(node);
  return marker === null ? name : `${name} (${marker})`;
}

/**
 * One node's label as the placement planner sees it: where the simulation has
 * put the node, in graph units, and the two lines its label block is made of.
 */
export interface LabelLayout {
  /** Node id — the key the returned placement map is read by. */
  readonly id: string;
  /** Node kind; a host outranks an external leaf when two labels compete for the same space. */
  readonly kind: TopologyNodeKind;
  /** Node centre across the canvas, in graph units. */
  readonly x: number;
  /** Node centre down the canvas, in graph units. */
  readonly y: number;
  /** Node radius in graph units; the label block starts below the shape. */
  readonly radius: number;
  /** The name line exactly as drawn: truncated, with any status marker word. */
  readonly name: string;
  /** The port line as drawn, or `null` when the node exposes no ports. */
  readonly ports: string | null;
}

/**
 * How one node's label block is drawn this frame: a downward displacement from
 * the block's natural anchor and whether its port line fits under the name. A
 * node absent from the returned map is drawn with no label at all this frame.
 */
export interface LabelPlacement {
  /** Downward displacement from the natural anchor, in screen px; never negative. */
  readonly shiftPx: number;
  /** Whether the port line is drawn under the name line. */
  readonly showPorts: boolean;
}

/**
 * One form a label block can take — the full block with its port line, or the
 * name alone — with the screen size of the box it needs.
 */
interface LabelForm {
  readonly showPorts: boolean;
  readonly width: number;
  readonly height: number;
}

/** A placed label block in screen px: the box the collision test compares. */
interface LabelRect {
  readonly left: number;
  readonly right: number;
  readonly top: number;
  readonly bottom: number;
}

/**
 * Rank of a label in the placement order: the selection first, then hosts, then
 * the external leaves the hosts talked to. With the id tie-break in
 * {@link planLabelPlacements} the order is the same on every frame, so two
 * frames of a 30-second poll — or two zoom levels — never swap which label
 * yields.
 */
function labelRank(label: LabelLayout, selectedId: string | null): number {
  if (label.id === selectedId) {
    return 0;
  }
  return label.kind === 'host' ? 1 : 2;
}

/**
 * The first position at or below the natural anchor that keeps a label block
 * clear of every block already placed, or `null` when clearing them would push
 * it further down than `LABEL_MAX_SHIFT_PX`. Each collision moves the block to
 * just below its blocker plus the clearance — a tight stack rather than a
 * coarse grid — which strictly increases `top`, so the loop terminates.
 */
function placeRect(
  left: number,
  right: number,
  naturalTop: number,
  heightPx: number,
  placed: readonly LabelRect[],
): LabelRect | null {
  let top = naturalTop;
  for (;;) {
    const bottom = top + heightPx;
    const blocker = placed.find(
      (block) =>
        left < block.right + LABEL_CLEARANCE_PX &&
        block.left < right + LABEL_CLEARANCE_PX &&
        top < block.bottom + LABEL_CLEARANCE_PX &&
        block.top < bottom + LABEL_CLEARANCE_PX,
    );
    if (blocker === undefined) {
      return { left, right, top, bottom };
    }
    top = blocker.bottom + LABEL_CLEARANCE_PX;
    if (top - naturalTop > LABEL_MAX_SHIFT_PX) {
      return null;
    }
  }
}

/**
 * Plans where each node's label block is drawn this frame, in screen px.
 *
 * `scale` is the zoom factor the frame was painted at and must be positive —
 * the component clamps a non-positive scale to 1 before calling, because a
 * zero scale would collapse every block onto the origin. `measure` returns the
 * width of `text` at `fontSizePx` in screen px, which the frame's canvas
 * context answers with `measureText` while the labels' on-screen size stays
 * the palette's size.
 *
 * A block's natural anchor is the bottom of its node's shape plus
 * `LABEL_GAP_PX`: the radius is graph units and scales with `scale`, the gap
 * is screen px and is added after the scaling, so the block sits the same
 * distance below its node at every zoom.
 *
 * A node's port line is offered only at or above `MIN_PORT_LABEL_ZOOM`, and a
 * port line that will not fit is dropped before the name: each label is tried
 * with its port line and without it, and the placement that moves it least
 * wins, a tie keeping the port line. A label no form can place inside
 * `LABEL_MAX_SHIFT_PX` gets no entry, which leaves it undrawn this frame.
 */
export function planLabelPlacements(
  labels: readonly LabelLayout[],
  measure: (text: string, fontSizePx: number) => number,
  scale: number,
  selectedId: string | null,
): Map<string, LabelPlacement> {
  const ordered = [...labels].sort((first, second) => {
    const byRank = labelRank(first, selectedId) - labelRank(second, selectedId);
    if (byRank !== 0) {
      return byRank;
    }
    if (first.id < second.id) {
      return -1;
    }
    return first.id > second.id ? 1 : 0;
  });

  const placements = new Map<string, LabelPlacement>();
  const placed: LabelRect[] = [];
  const portLineEligible = scale >= MIN_PORT_LABEL_ZOOM;

  for (const label of ordered) {
    const naturalTop = (label.y + label.radius) * scale + LABEL_GAP_PX;
    const nameWidth = measure(label.name, graphPalette.labelFontSize);
    const ports = portLineEligible ? label.ports : null;

    const forms: LabelForm[] = [];
    if (ports !== null) {
      const portWidth = measure(ports, graphPalette.labelFontSize * PORT_LABEL_FONT_RATIO);
      forms.push({
        showPorts: true,
        width: Math.max(nameWidth, portWidth),
        height: NAME_LINE_PX + PORT_LINE_PX,
      });
    }
    forms.push({ showPorts: false, width: nameWidth, height: NAME_LINE_PX });

    let chosen: { readonly placement: LabelPlacement; readonly rect: LabelRect } | null = null;
    for (const form of forms) {
      const centreX = label.x * scale;
      const rect = placeRect(
        centreX - form.width / 2,
        centreX + form.width / 2,
        naturalTop,
        form.height,
        placed,
      );
      if (rect === null) {
        continue;
      }
      const shiftPx = rect.top - naturalTop;
      // The port-line form is tried first and only a strictly smaller shift
      // replaces it, so a tie keeps the port line.
      if (chosen === null || shiftPx < chosen.placement.shiftPx) {
        chosen = { placement: { shiftPx, showPorts: form.showPorts }, rect };
      }
    }

    if (chosen === null) {
      // No form fits within the budget, so the label is left undrawn this
      // frame. The node keeps its shape, its tooltip and its row in the page's
      // node list, and zooming in separates the nodes while the labels keep
      // their on-screen size, so the name returns.
      continue;
    }
    placements.set(label.id, chosen.placement);
    placed.push(chosen.rect);
  }

  return placements;
}

/* ============================================================================
 * Component
 * ========================================================================== */

/**
 * The fleet topology graph — hosts, the external endpoints they connect to and
 * the established connections between them, drawn with `react-force-graph-2d`
 * (AAP 0.6.2).
 *
 * `nodes`, `links` and `onSelect` are the props plan 0.6.2 fixes; `selectedId`
 * and `height` are optional extras the page uses to drive the highlight ring
 * and the panel height.
 */
export function TopologyGraph({
  nodes,
  links,
  onSelect,
  selectedId,
  height = DEFAULT_HEIGHT_PX,
}: TopologyGraphProps): ReactElement {
  const containerRef = useRef<HTMLDivElement | null>(null);
  const graphRef = useRef<GraphHandle | undefined>(undefined);
  const fittedNodeKeyRef = useRef<string | null>(null);
  const [measured, setMeasured] = useState<{ width: number; height: number } | null>(null);
  const [lastSelectedId, setLastSelectedId] = useState<string | null>(null);

  const hasNodes = nodes.length > 0;
  const resolvedHeight = height > 0 ? height : DEFAULT_HEIGHT_PX;

  /*
   * Fresh copies of the snapshot's nodes and links. The force engine mutates
   * what it is given — layout coordinates onto nodes, node references into a
   * link's endpoints — so handing it the query cache's own objects would
   * rewrite server state in place (AAP 0.14.1). A link whose endpoint is not
   * among the nodes the page passed is dropped rather than left dangling for
   * the engine to strand. The nodes are typed as the engine's own laid-out
   * node because these copies are what it writes `x` and `y` onto, which the
   * label planner reads.
   */
  const graphNodes = useMemo<SimNode[]>(
    () =>
      nodes.map((node) => ({
        id: node.id,
        kind: node.kind,
        label: node.label,
        status: node.status,
        ports: normalisePorts(node.ports),
        stale: node.stale,
      })),
    [nodes],
  );

  const graphLinks = useMemo<GraphLink[]>(() => {
    const present = new Set(graphNodes.map((node) => node.id));
    return links
      .filter(
        (link) =>
          link.source !== link.target && present.has(link.source) && present.has(link.target),
      )
      .map((link) => ({
        source: link.source,
        target: link.target,
        ports: normalisePorts(link.ports),
        establishedCount: link.established_count,
      }));
  }, [links, graphNodes]);

  const graphData = useMemo(
    () => ({ nodes: graphNodes, links: graphLinks }),
    [graphNodes, graphLinks],
  );

  /** Snapshot nodes by id — the objects `onSelect` hands back, and the labels tooltips name. */
  const snapshotById = useMemo(() => {
    const byId = new Map<string, TopologyNode>();
    for (const node of nodes) {
      byId.set(node.id, node);
    }
    return byId;
  }, [nodes]);

  /** Connections per node id, so radius — and with it the hit area — follows hub-ness. */
  const degreeById = useMemo(() => {
    const degrees = new Map<string, number>();
    for (const link of graphLinks) {
      degrees.set(link.source, (degrees.get(link.source) ?? 0) + 1);
      degrees.set(link.target, (degrees.get(link.target) ?? 0) + 1);
    }
    return degrees;
  }, [graphLinks]);

  const effectiveSelectedId = selectedId !== undefined ? selectedId : lastSelectedId;

  /*
   * Measure the wrapper. A zero width — the first paint before layout, or a
   * hidden tab — falls back to a default rather than drawing a 0 × 0 canvas.
   * The observer is disconnected on unmount; nothing else is left running.
   */
  useEffect(() => {
    const container = containerRef.current;
    if (!hasNodes || container === null || typeof ResizeObserver === 'undefined') {
      return undefined;
    }
    const observer = new ResizeObserver((entries) => {
      const entry = entries[0];
      if (entry === undefined) {
        return;
      }
      const { width, height: reportedHeight } = entry.contentRect;
      setMeasured((previous) =>
        previous !== null && previous.width === width && previous.height === reportedHeight
          ? previous
          : { width, height: reportedHeight },
      );
    });
    observer.observe(container);
    return () => {
      observer.disconnect();
    };
  }, [hasNodes]);

  const canvasWidth = measured !== null && measured.width > 0 ? measured.width : FALLBACK_WIDTH_PX;
  const canvasHeight = measured !== null && measured.height > 0 ? measured.height : resolvedHeight;

  const endpointLabel = useCallback(
    (id: string | null): string => {
      if (id === null) {
        return UNKNOWN_ENDPOINT_LABEL;
      }
      return snapshotById.get(id)?.label ?? id;
    },
    [snapshotById],
  );

  /*
   * Tooltips are HTML strings. `float-tooltip` sanitises the markup and injects
   * it as HTML, which is why every label, address and id goes through
   * `escapeHtml` and the `<strong>` and `<br/>` added here are the only markup.
   */
  const nodeTooltip = useCallback((node: SimNode): string => {
    const facts: string[] = [node.kind === 'host' ? 'host' : 'external endpoint'];
    if (node.kind === 'host' && node.status !== null) {
      facts.push(node.status);
    }
    if (node.stale) {
      facts.push(STALE_MARKER);
    }
    const lines = [`<strong>${escapeHtml(node.label)}</strong>`, escapeHtml(facts.join(' · '))];
    if (node.ports.length > 0) {
      lines.push(`ports ${escapeHtml(formatPortList(node.ports))}`);
    }
    return lines.join('<br/>');
  }, []);

  const linkTooltip = useCallback(
    (link: SimLink): string => {
      const source = endpointLabel(endpointId(link.source));
      const target = endpointLabel(endpointId(link.target));
      const lines = [
        `${escapeHtml(source)} → ${escapeHtml(target)}`,
        `${link.establishedCount} established ${pluralize(link.establishedCount, 'connection', 'connections')}`,
      ];
      if (link.ports.length > 0) {
        lines.push(
          `port${pluralize(link.ports.length, '', 's')} ${escapeHtml(formatPortList(link.ports))}`,
        );
      }
      return lines.join('<br/>');
    },
    [endpointLabel],
  );

  const linkWidth = useCallback((link: SimLink): number => {
    const steps = Math.min(Math.max(link.establishedCount - 1, 0), MAX_LINK_WIDTH_STEPS);
    return LINK_WIDTH + steps * LINK_WIDTH_STEP;
  }, []);

  const linkColor = useCallback(
    (link: SimLink): string => {
      if (effectiveSelectedId === null) {
        return graphPalette.link;
      }
      const touchesSelection =
        endpointId(link.source) === effectiveSelectedId ||
        endpointId(link.target) === effectiveSelectedId;
      return touchesSelection ? graphPalette.linkHighlight : graphPalette.link;
    },
    [effectiveSelectedId],
  );

  /*
   * Node painting replaces the library's own drawing (`nodeCanvasObjectMode`
   * defaults to `replace`). It draws the node's shape only — its fill, dimmed
   * when its data is stale or its host unhealthy, the dashed ring that says so
   * and the selection ring — and leaves the label to `paintLabels`. The
   * library passes the frame's zoom factor as `globalScale`; the shape stays in
   * graph units, while the ring clearances, stroke widths and dash pattern are
   * screen px and go through `pxToGraphUnits`, so a ring hugs its node at every
   * zoom instead of standing tens of pixels off it.
   */
  const paintNode = useCallback(
    (node: SimNode, ctx: CanvasRenderingContext2D, globalScale: number): void => {
      const x = node.x ?? 0;
      const y = node.y ?? 0;
      const radius = radiusFor(node, degreeById.get(node.id) ?? 0);
      const fill = fillForNode(node);
      const opacity = opacityFor(node);

      ctx.save();
      ctx.globalAlpha = opacity;
      ctx.fillStyle = fill;
      if (node.kind === 'external') {
        ctx.fillRect(x - radius, y - radius, radius * 2, radius * 2);
      } else {
        ctx.beginPath();
        ctx.arc(x, y, radius, 0, FULL_CIRCLE);
        ctx.fill();
      }
      if (opacity < FULL_OPACITY) {
        ctx.beginPath();
        ctx.setLineDash(STALE_RING_DASH_PX.map((px) => pxToGraphUnits(px, globalScale)));
        ctx.lineWidth = pxToGraphUnits(STALE_RING_WIDTH_PX, globalScale);
        ctx.strokeStyle = fill;
        ctx.arc(x, y, radius + pxToGraphUnits(STALE_RING_GAP_PX, globalScale), 0, FULL_CIRCLE);
        ctx.stroke();
      }
      // `restore` also rolls back globalAlpha and the line dash, so a later node
      // never inherits either.
      ctx.restore();

      if (node.id === effectiveSelectedId) {
        ctx.save();
        ctx.beginPath();
        ctx.lineWidth = pxToGraphUnits(SELECTION_RING_WIDTH_PX, globalScale);
        ctx.strokeStyle = graphPalette.linkHighlight;
        ctx.arc(x, y, radius + pxToGraphUnits(SELECTION_RING_GAP_PX, globalScale), 0, FULL_CIRCLE);
        ctx.stroke();
        ctx.restore();
      }
    },
    [degreeById, effectiveSelectedId],
  );

  /*
   * The label pass, run by the library once every node has been painted
   * (`onRenderFramePost`), so a shape drawn late in the frame cannot cover a
   * label drawn earlier: the library paints nodes one at a time, and a label
   * that shared its node's paint was being erased by the next node's disc where
   * the layout crowded them.
   *
   * Placement and painting happen in this one pass, from the positions the
   * frame has just laid out — planning a frame ahead of them would put a label
   * where its node no longer is while the simulation and the fit animation move
   * it. Labels keep a constant on-screen size, which makes their widths the
   * palette's sizes in screen px whatever the zoom; the frame's own context
   * measures them through `measureText`, and the planner compares the blocks
   * from each node's `x * scale` / `y * scale` — the frame transform is a
   * uniform translate and scale, and the translate is common to every node, so
   * leaving it out changes no comparison. A node the planner left out carries
   * no label this frame, and the block it did place hangs off its node's own
   * centre: the graph-unit radius plus the screen-px `LABEL_GAP_PX` and planned
   * displacement divided by the frame's scale, which is the anchor the planner
   * laid the block out from, so the gap stays the same number of screen px at
   * every zoom.
   */
  const paintLabels = useCallback(
    (ctx: CanvasRenderingContext2D, globalScale: number): void => {
      const scale = globalScale > 0 ? globalScale : 1;
      const labelSize = graphPalette.labelFontSize / scale;
      const measure = (text: string, fontSizePx: number): number => {
        ctx.font = `${fontSizePx}px ${graphPalette.labelFont}`;
        return ctx.measureText(text).width;
      };
      const layouts = graphNodes.map<LabelLayout>((node) => ({
        id: node.id,
        kind: node.kind,
        x: node.x ?? 0,
        y: node.y ?? 0,
        radius: radiusFor(node, degreeById.get(node.id) ?? 0),
        name: labelNameText(node),
        ports: node.ports.length > 0 ? formatPorts(node.ports) : null,
      }));
      const placements = planLabelPlacements(layouts, measure, scale, effectiveSelectedId);

      for (const label of layouts) {
        const placement = placements.get(label.id);
        if (placement === undefined) {
          continue;
        }
        const { x, y, radius } = label;
        const labelY = y + radius + (LABEL_GAP_PX + placement.shiftPx) / scale;
        ctx.save();
        ctx.textAlign = 'center';
        ctx.textBaseline = 'top';
        ctx.fillStyle = graphPalette.label;
        ctx.font = `${labelSize}px ${graphPalette.labelFont}`;
        ctx.fillText(label.name, x, labelY);
        if (placement.showPorts && label.ports !== null) {
          ctx.font = `${labelSize * PORT_LABEL_FONT_RATIO}px ${graphPalette.labelFont}`;
          ctx.fillText(label.ports, x, labelY + labelSize * LABEL_LINE_HEIGHT);
        }
        ctx.restore();
      }
    },
    [graphNodes, degreeById, effectiveSelectedId],
  );

  /*
   * Pointer hit area, painted into the library's off-screen shadow canvas. It
   * repeats the shape the node is drawn in — a square for an external leaf, a
   * circle for a host — with a little padding, so a small or dimmed node is
   * still clickable.
   */
  const paintPointerArea = useCallback(
    (node: SimNode, color: string, ctx: CanvasRenderingContext2D): void => {
      const x = node.x ?? 0;
      const y = node.y ?? 0;
      const radius = radiusFor(node, degreeById.get(node.id) ?? 0) + POINTER_PADDING;
      ctx.fillStyle = color;
      if (node.kind === 'external') {
        ctx.fillRect(x - radius, y - radius, radius * 2, radius * 2);
      } else {
        ctx.beginPath();
        ctx.arc(x, y, radius, 0, FULL_CIRCLE);
        ctx.fill();
      }
    },
    [degreeById],
  );

  const handleNodeClick = useCallback(
    (node: SimNode): void => {
      // Resolve to the snapshot's own node: the clicked object is the engine's
      // mutable copy, and the page's `selectedId` must match the snapshot.
      const original = snapshotById.get(node.id);
      if (original === undefined) {
        return;
      }
      setLastSelectedId(original.id);
      onSelect(original);
    },
    [snapshotById, onSelect],
  );

  /*
   * Frame the graph once it has settled. The fit runs again only when the set
   * of node ids changes, so a 30-second poll that brings no new node leaves the
   * operator's own zoom and pan alone.
   */
  const nodeKey = useMemo(() => graphNodes.map((node) => node.id).sort().join('|'), [graphNodes]);

  const handleEngineStop = useCallback((): void => {
    if (fittedNodeKeyRef.current === nodeKey) {
      return;
    }
    fittedNodeKeyRef.current = nodeKey;
    graphRef.current?.zoomToFit?.(FIT_DURATION_MS, FIT_PADDING_PX);
  }, [nodeKey]);

  /*
   * Repaint when the selection moves. The library repaints only while its
   * simulation runs or when a zoom or pan sets its redraw flag; with the tick
   * budget spent, a selection change would otherwise wait for the next pointer
   * move. Re-applying the current zoom is a no-op on the camera that sets the
   * flag.
   */
  useEffect(() => {
    const graph = graphRef.current;
    if (graph === undefined || !hasNodes) {
      return;
    }
    graph.zoom(graph.zoom());
  }, [effectiveSelectedId, hasNodes]);

  if (!hasNodes) {
    // No snapshot nodes: say so instead of laying out an empty force graph
    // (AAP 0.7.5). The page owns the wording for a stale snapshot.
    return <StateMessage kind="empty" message={EMPTY_MESSAGE} />;
  }

  const hostCount = graphNodes.filter((node) => node.kind === 'host').length;
  const externalCount = graphNodes.length - hostCount;
  const ariaLabel =
    `Topology graph: ${hostCount} ${pluralize(hostCount, 'host', 'hosts')}, ` +
    `${externalCount} ${pluralize(externalCount, 'external endpoint', 'external endpoints')}, ` +
    `${graphLinks.length} ${pluralize(graphLinks.length, 'connection', 'connections')}`;

  return (
    <div
      ref={containerRef}
      role="img"
      aria-label={ariaLabel}
      style={{ ...WRAPPER_STYLE, blockSize: `${resolvedHeight}px` }}
    >
      <ForceGraph2D<GraphNode, GraphLink>
        ref={graphRef}
        graphData={graphData}
        nodeId="id"
        width={canvasWidth}
        height={canvasHeight}
        backgroundColor={graphPalette.background}
        nodeRelSize={HOST_NODE_RADIUS}
        onRenderFramePost={paintLabels}
        nodeCanvasObject={paintNode}
        nodePointerAreaPaint={paintPointerArea}
        nodeLabel={nodeTooltip}
        linkColor={linkColor}
        linkWidth={linkWidth}
        linkLabel={linkTooltip}
        linkDirectionalArrowLength={ARROW_LENGTH}
        linkDirectionalArrowColor={linkColor}
        linkDirectionalArrowRelPos={ARROW_REL_POS}
        linkDirectionalParticles={0}
        cooldownTicks={SIMULATION_COOLDOWN_TICKS}
        onNodeClick={handleNodeClick}
        onEngineStop={handleEngineStop}
      />
    </div>
  );
}

