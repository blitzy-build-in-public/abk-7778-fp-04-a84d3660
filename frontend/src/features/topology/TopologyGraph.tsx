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
 *   name. `onRenderFramePost` plans every block in screen px in two passes:
 *   every name first — the selection first, then hosts, then external leaves —
 *   stacked further below the labels already placed or nudged above its own
 *   node when no below position fits, and then the port lines, each added only
 *   where the taller block still fits beside every name already placed. A name
 *   no side can hold is left undrawn and keeps its node's tooltip and table
 *   row. A block never crosses a node's shape: a label over another node's
 *   circle would read as that node's name. Nor does a block cross the canvas
 *   frame: the canvas clips what is drawn past its edge, and half a name
 *   carries no information, so a block that would land outside the frame is
 *   rejected like one that would cross a shape. What the planner placed is
 *   then drawn once every node shape is down, so a shape painted late in the
 *   frame cannot cover a label painted early. The node keeps its shape,
 *   its tooltip and its row in the page's node list either way.
 * - Colour, font and opacity come only from `theme.graphPalette` (AAP 0.6.3,
 *   0.6.5). The numbers canvas drawing needs — radii, ring gaps, label sizes,
 *   the simulation's tick budget — are the named constants below, beside the
 *   drawing code that uses them.
 *
 * Accessibility: a canvas cannot take focus and a graph node is not a button,
 * so the canvas box sits inside one focusable `role="application"` element that
 * carries the accessible label and the keyboard help it is described by. The
 * inner box keeps its own `role="img"` label with the snapshot's counts for
 * readers that announce the drawing as an image, and the page's node list
 * selects the same nodes through `onSelect`. Below the canvas sit one row with
 * the legend that names each fill and shape and the Fit to view control, then a
 * caption that says what node size encodes and lists the keys (AAP 0.6.5,
 * 0.7.5); keeping the chrome to two rows leaves the node table under the card
 * on screen. On the focusable wrapper the arrow
 * keys move the cursor to the nearest node in that direction or pan the view
 * when nothing lies that way, `+`/`-` zoom, `Home`/`0` fit the view, and
 * `Enter`/Space open the cursor's node through `onSelect`; a cursor ring marks
 * that node while the wrapper holds focus.
 */
import { useCallback, useEffect, useId, useMemo, useRef, useState } from 'react';
import type { CSSProperties, FocusEvent, KeyboardEvent, ReactElement } from 'react';
import ForceGraph2D from 'react-force-graph-2d';
import type { ForceGraphMethods, LinkObject, NodeObject } from 'react-force-graph-2d';

import type { HostStatus, TopologyLink, TopologyNode, TopologyNodeKind } from '../../api/types';
import { hostStatusTone } from '../../components/ui/Badge';
import type { StatusTone } from '../../components/ui/Badge';
import { Button } from '../../components/ui/Button';
import { StateMessage } from '../../components/ui/StateMessage';
import {
  colors,
  fonts,
  fontSizes,
  graphPalette,
  lineHeight,
  radii,
  space,
  spacePx,
} from '../../theme';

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
  /**
   * Height of the graph box in px. When omitted or not positive the height is
   * derived from the viewport in whole spacing steps and capped by the measured
   * width, so the node table below the graph stays on screen.
   */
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
 * Canvas height when neither the page nor the viewport supplies one, in px:
 * eight 64px steps plus one 48px step (560). Derived from the spacing scale
 * rather than written as a bare length, so the wrapper's height stays tied to
 * the token scale (AAP 0.6.5).
 */
const DEFAULT_HEIGHT_PX = spacePx[8] * 8 + spacePx[7];

/**
 * Viewport-derived default height: three tenths of the viewport height,
 * quantised to whole spacing steps between three (192 px) and eight (512 px).
 * The graph sits above the node table on the same screen, so a fixed 560 px box
 * pushed every table row below the fold of a 1280x900 viewport; scaling with
 * the viewport keeps the table's rows reachable on that screen while the floor
 * keeps the map readable in a short window.
 */
const VIEWPORT_HEIGHT_SHARE = 3 / 10;
const HEIGHT_STEPS_MIN = 3;
const HEIGHT_STEPS_MAX = 8;

/**
 * Framing padding scales with the canvas's shorter side — the side the fit is
 * limited by — an eighth of it, never below one 12 px step and never above
 * {@link FIT_PADDING_PX}. A fixed 64 px padding left a 256 px-tall canvas only
 * 128 px for the nodes and a 279 px-wide one 151 px, so the hosts bunched and
 * their labels collided.
 */
const MIN_FIT_PADDING_PX = spacePx[3];
const FIT_PADDING_DIVISOR = 8;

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
 * The keyboard cursor ring, drawn only while the graph wrapper holds focus: it
 * sits outside the selection ring so a node can be both selected and the
 * cursor target at once, and its lengths are screen px like the other rings.
 */
const CURSOR_RING_GAP_PX = SELECTION_RING_GAP_PX + SELECTION_RING_WIDTH_PX + 1;
const CURSOR_RING_WIDTH_PX = 2;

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
 * Furthest the placement planner may move a label away from its natural anchor,
 * below or above, in screen px: two label blocks, each a name line, a port line
 * and the clearance that follows it. The budget exists because a label pushed
 * further from its own node would sit nearer another node than the one it
 * names, which misreads the graph; past it the label is left undrawn until
 * zooming in separates the nodes again.
 */
const LABEL_MAX_SHIFT_PX = (NAME_LINE_PX + PORT_LINE_PX + LABEL_CLEARANCE_PX) * 2;
/**
 * The least a placement pass moves a label block further from its natural
 * anchor, in screen px: an eighth of the clearance between two blocks. Clearing
 * a blocker by arithmetic can round the recomputed block back onto that same
 * blocker — `blocker.top - clearance - height` plus the height and the clearance
 * again can land an ulp inside `blocker.top` — so a pass that moved only by that
 * arithmetic could sit at one displacement for ever (see `placeBox`). A step
 * this size makes every pass progress and bounds the passes by the shift
 * budget. It is a numerical guard, not a distance anything is drawn at.
 */
const LABEL_MIN_SHIFT_STEP_PX = spacePx[1] / 8;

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

/**
 * The framing padding for a canvas `widthPx` by `heightPx`: an eighth of its
 * shorter side, clamped between one spacing step and {@link FIT_PADDING_PX}. The
 * padding is room the nodes and their labels need at the canvas edge, so a
 * short or narrow canvas takes a proportional share instead of the full step
 * that squeezed its nodes together; the shorter side is the one a fit is
 * limited by, so that is the one the padding scales with.
 */
function fitPaddingFor(widthPx: number, heightPx: number): number {
  const shorterSide = Math.min(widthPx, heightPx);
  if (!Number.isFinite(shorterSide) || shorterSide <= 0) {
    return FIT_PADDING_PX;
  }
  const proportional = Math.round(shorterSide / FIT_PADDING_DIVISOR);
  return Math.min(FIT_PADDING_PX, Math.max(MIN_FIT_PADDING_PX, proportional));
}

/**
 * The viewport height in px, or `NaN` when there is no window to measure.
 *
 * Read through a module-level function because the React Compiler's purity rule
 * rejects a direct global read in a component body; a non-finite reading is
 * what {@link defaultHeightForViewport} treats as "unavailable".
 */
function readViewportHeight(): number {
  return typeof window === 'undefined' ? Number.NaN : window.innerHeight;
}

/**
 * The default height of the graph box for a viewport `viewportHeightPx` tall:
 * whole spacing steps, three to eight of them, so the height stays on the
 * spacing scale and the node table below the graph stays on the first screen.
 * The share is rounded to the nearest step rather than down, because a floor
 * throws away most of a step on the common 768–812 px tall windows — 244 px is
 * nearly four steps of 64 and flooring it to three left a narrow canvas too
 * small for the labels around its nodes. A viewport height that cannot be read
 * falls back to {@link DEFAULT_HEIGHT_PX}.
 */
function defaultHeightForViewport(viewportHeightPx: number): number {
  if (!Number.isFinite(viewportHeightPx)) {
    return DEFAULT_HEIGHT_PX;
  }
  const steps = Math.round((viewportHeightPx * VIEWPORT_HEIGHT_SHARE) / spacePx[8]);
  const clamped = Math.min(HEIGHT_STEPS_MAX, Math.max(HEIGHT_STEPS_MIN, steps));
  return clamped * spacePx[8];
}

const FULL_OPACITY = 1;
const FULL_CIRCLE = 2 * Math.PI;
const STALE_MARKER = 'stale';
const DOWN_MARKER = 'down';
const DEGRADED_MARKER = 'degraded';
const UNKNOWN_ENDPOINT_LABEL = 'unknown endpoint';
const EMPTY_MESSAGE = 'No topology in this snapshot.';
const ELLIPSIS = '…';

/* ============================================================================
 * Legend, fit control and keyboard help
 *
 * The canvas draws node radii, colours and rings without words, so the legend
 * below it states what each fill and shape means and what the radii encode.
 * The colours are the palette the canvas paints with, so a legend swatch and a
 * node can never drift apart (AAP 0.6.5, 0.7.5).
 * ========================================================================== */

/** One legend entry: the words, the fill and the shape the canvas draws for that meaning. */
interface LegendEntry {
  readonly label: string;
  readonly fill: string;
  readonly shape: 'circle' | 'square';
}

/**
 * The legend entries, one per node fill the canvas paints. Host fills follow
 * `hostStatusTone`, so "down" also covers `auth_failed` and the neutral fill
 * covers `pending` and `disabled`; an external leaf is a square in the muted
 * palette colour, the shape that tells an address a host talked to from a host
 * the fleet manages.
 */
const LEGEND_ENTRIES: readonly LegendEntry[] = [
  { label: 'Host up', fill: graphPalette.hostUp, shape: 'circle' },
  { label: 'Host degraded', fill: graphPalette.hostDegraded, shape: 'circle' },
  { label: 'Host down', fill: graphPalette.hostDown, shape: 'circle' },
  { label: 'Host unknown or pending', fill: graphPalette.hostUnknown, shape: 'circle' },
  { label: 'External endpoint', fill: graphPalette.external, shape: 'square' },
];

const LEGEND_LABEL = 'Graph legend';
const LEGEND_NOTE =
  'Node size grows with the number of connections; stale or unhealthy nodes are dimmed inside a dashed ring.';
const BUTTON_FIT_VIEW = 'Fit to view';
const KEYBOARD_HELP =
  'Keyboard: arrow keys move between nodes and pan the view, + and - zoom, Home fits the view, Enter opens the focused node.';

/* ============================================================================
 * Keyboard navigation
 *
 * The graph is a canvas with no focusable children, so the wrapper takes focus
 * and one key press moves the cursor to the nearest node in that direction, or
 * pans the camera when nothing lies that way. Zoom and fit are clamped and
 * bounded so a key held down cannot scroll the page or run the zoom away.
 * ========================================================================== */

/** One arrow key as a unit step in graph space: canvas y grows downward. */
interface ArrowStep {
  readonly dx: number;
  readonly dy: number;
}

const ARROW_DIRECTIONS: Readonly<Record<string, ArrowStep>> = {
  ArrowLeft: { dx: -1, dy: 0 },
  ArrowRight: { dx: 1, dy: 0 },
  ArrowUp: { dx: 0, dy: -1 },
  ArrowDown: { dx: 0, dy: 1 },
};

/** A node the cursor could move to: its laid-out position and its score in the pressed direction. */
interface CursorCandidate {
  readonly id: string;
  readonly x: number;
  readonly y: number;
  readonly score: number;
}

/**
 * Pan distance for one arrow press with nothing to move the cursor to, in
 * screen px: one spacing step, so the shift is the same on screen whatever the
 * zoom. Divided by the zoom factor before it reaches the camera.
 */
const PAN_STEP_PX = spacePx[8];
/** Perpendicular distance costs twice its length in the nearest-node score, so a node straight ahead wins over a closer one off-axis. */
const OFF_AXIS_WEIGHT = 2;
/** One zoom key press multiplies the scale by this factor, in or out. */
const ZOOM_STEP = 1.25;
/** The scale range the zoom keys clamp to, so a held key cannot shrink the map to a dot or blow a node up to fill the canvas. */
const ZOOM_MIN = 0.05;
const ZOOM_MAX = 20;
/** Camera animation for a cursor move, a pan or a zoom step, in ms: short enough to feel direct, long enough to follow. */
const KEY_DURATION_MS = 200;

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
 * The canvas box fills its parent horizontally and takes its height from the
 * resolved height, so the ResizeObserver measures exactly the box the canvas is
 * sized to (AAP 0.6.2 layout rule: the page gives the panel its width). The
 * radius and the overflow clip give the canvas the same rounded corners as the
 * card around it, so a square-cornered canvas never shows inside a rounded
 * panel (AAP 0.6.5).
 */
const WRAPPER_STYLE: CSSProperties = {
  position: 'relative',
  inlineSize: '100%',
  minInlineSize: 0,
};

/**
 * The graph's own layout: the canvas box, then one row with the legend and the
 * fit control, then the caption that explains node size and the keys. Keeping
 * the three parts to two rows leaves the graph's own chrome short, so the node
 * table under the card stays on screen. Every value comes from `theme.ts` (AAP
 * 0.6.5); the radius on the stack rounds the focus ring the global
 * `*:focus-visible` style draws around the focusable wrapper.
 */
const styles = {
  stack: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[3],
    minWidth: 0,
    borderRadius: radii.md,
  },
  legendRow: {
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'center',
    gap: space[3],
    minWidth: 0,
    color: colors.textMuted,
    fontFamily: fonts.body,
    fontSize: fontSizes.xs,
    lineHeight: lineHeight.normal,
  },
  legendList: {
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'center',
    gap: space[3],
    margin: 0,
    padding: 0,
    listStyle: 'none',
    minWidth: 0,
    // A zero basis keeps the fit control on this row at every width: the
    // legend takes the room the button leaves and wraps its own items inside
    // it, rather than pushing the button onto a row of its own.
    flex: '1 1 0',
  },
  legendItem: {
    display: 'inline-flex',
    alignItems: 'center',
    gap: space[1],
    minWidth: 0,
  },
  fitControl: {
    display: 'flex',
    alignItems: 'center',
    flex: 'none',
    marginInlineStart: 'auto',
  },
  help: {
    margin: 0,
    minWidth: 0,
    color: colors.textMuted,
    fontFamily: fonts.body,
    fontSize: fontSizes.xs,
    lineHeight: lineHeight.normal,
    overflowWrap: 'break-word',
  },
} as const satisfies Record<string, CSSProperties>;

/**
 * The swatch of one legend entry: a dot for a host and a square for an
 * external leaf, sized from the spacing scale. The circle uses the largest
 * radius token, which the browser scales down to half the box, so the swatch
 * carries no radius literal of its own (AAP 0.6.5).
 */
function swatchStyle(entry: LegendEntry): CSSProperties {
  return {
    display: 'inline-block',
    inlineSize: space[2],
    blockSize: space[2],
    flex: 'none',
    backgroundColor: entry.fill,
    borderRadius: entry.shape === 'square' ? 0 : radii.lg,
  };
}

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
 * Which side of its node a label block is drawn on: below by default, and above
 * when no below form fits without covering a node shape or moving past the
 * displacement budget.
 */
export type LabelSide = 'below' | 'above';

/**
 * How one node's label block is drawn this frame: the side of its node it sits
 * on, how far it is displaced away from the node's natural anchor on that side,
 * and whether its port line fits under the name. A node absent from the
 * returned map is drawn with no label at all this frame.
 */
export interface LabelPlacement {
  /** Side of the node the block sits on. */
  readonly side: LabelSide;
  /** Displacement away from the natural anchor on that side, in screen px; never negative. */
  readonly shiftPx: number;
  /** Whether the port line is drawn under the name line. */
  readonly showPorts: boolean;
}

/**
 * The part of planner space the canvas actually shows, in screen px: the frame
 * translates everything a planner box is written in by a constant, so the
 * canvas's own `[0, width] × [0, height]` maps to `[-tx, width - tx] ×
 * [-ty, height - ty]` here. A block placed outside these bounds is clipped by
 * the canvas edge — half its name painted, the rest cut off — so the planner
 * rejects it. `null` leaves the frame unbounded, which is what a canvas with no
 * transform yet (a test stub) amounts to.
 */
export interface LabelBounds {
  readonly left: number;
  readonly right: number;
  readonly top: number;
  readonly bottom: number;
}

/**
 * A box in screen px: the extent of a placed label block or of a node's drawn
 * shape, the two things the collision test compares.
 */
interface ScreenBox {
  readonly left: number;
  readonly right: number;
  readonly top: number;
  readonly bottom: number;
}

/**
 * A node's drawn shape as one obstacle for the planner: a circle for a host,
 * whose shape is a disc, and the square an external leaf is drawn as. Naming
 * the circle as a circle keeps the planner's verdict exact for the disc it
 * actually paints, so a block that only clips the empty corner of a disc's
 * bounding square is placed rather than dropped.
 */
type ShapeObstacle =
  | {
      readonly kind: 'circle';
      readonly centreX: number;
      readonly centreY: number;
      readonly radius: number;
    }
  | { readonly kind: 'square'; readonly box: ScreenBox };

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

/** Does a box reach `other` once the label clearance around both is added? */
function boxesCollide(box: ScreenBox, other: ScreenBox): boolean {
  return (
    box.left < other.right + LABEL_CLEARANCE_PX &&
    other.left < box.right + LABEL_CLEARANCE_PX &&
    box.top < other.bottom + LABEL_CLEARANCE_PX &&
    other.top < box.bottom + LABEL_CLEARANCE_PX
  );
}

/**
 * A node's drawn shape in screen px, from its radius and its kind: the host is
 * painted as a filled circle and the external leaf as a filled square, so the
 * obstacle the planner keeps labels clear of is that same shape.
 */
function shapeObstacle(label: LabelLayout, scale: number): ShapeObstacle {
  const centreX = label.x * scale;
  const centreY = label.y * scale;
  const radius = label.radius * scale;
  if (label.kind === 'external') {
    return {
      kind: 'square',
      box: {
        left: centreX - radius,
        right: centreX + radius,
        top: centreY - radius,
        bottom: centreY + radius,
      },
    };
  }
  return { kind: 'circle', centreX, centreY, radius };
}

/**
 * Does `box` reach `shape` once the label clearance is added? A square is the
 * box test the placed blocks use; a circle is reached when the point of the box
 * nearest its centre lies within the radius plus the clearance, which is the
 * exact test for a disc.
 */
function boxReachesShape(box: ScreenBox, shape: ShapeObstacle): boolean {
  if (shape.kind === 'square') {
    return boxesCollide(box, shape.box);
  }
  const nearestX = Math.min(Math.max(shape.centreX, box.left), box.right);
  const nearestY = Math.min(Math.max(shape.centreY, box.top), box.bottom);
  const offsetX = nearestX - shape.centreX;
  const offsetY = nearestY - shape.centreY;
  const reach = shape.radius + LABEL_CLEARANCE_PX;
  return offsetX * offsetX + offsetY * offsetY < reach * reach;
}

/** Does `box` lie wholly inside the canvas frame `bounds`, when one is given? */
function boxWithinBounds(box: ScreenBox, bounds: LabelBounds | null): boolean {
  if (bounds === null) {
    return true;
  }
  return (
    box.left >= bounds.left &&
    box.right <= bounds.right &&
    box.top >= bounds.top &&
    box.bottom <= bounds.bottom
  );
}

/**
 * The canvas frame's visible extent in the planner's own coordinates, read
 * from where the frame draws one graph point.
 *
 * A planner box at `(px, py)` reaches the canvas at `(px + translateX, py +
 * translateY)`: the planner already multiplies graph units by the frame's scale
 * and leaves out only the frame's translate, which is the same for every node.
 * So the canvas's `[0, width] × [0, height]` in screen px is the planner box
 * `[-translateX, width - translateX] × [-translateY, height - translateY]`.
 * `graph2ScreenCoords` answers the probe point in CSS px — unlike the raw
 * canvas transform, which carries the device pixel ratio — and the scale comes
 * from the caller because a frame painted at a non-positive scale is clamped to
 * 1 before the planner sees it. A handle that cannot answer (a test stub) leaves
 * the frame unbounded.
 */
function frameBounds(
  graph: GraphHandle | undefined,
  probeX: number,
  probeY: number,
  scale: number,
  widthPx: number,
  heightPx: number,
): LabelBounds | null {
  if (graph === undefined || typeof graph.graph2ScreenCoords !== 'function') {
    return null;
  }
  const screen: { readonly x: number; readonly y: number } | null | undefined =
    graph.graph2ScreenCoords(probeX, probeY);
  if (
    screen === undefined ||
    screen === null ||
    !Number.isFinite(screen.x) ||
    !Number.isFinite(screen.y)
  ) {
    return null;
  }
  const translateX = screen.x - probeX * scale;
  const translateY = screen.y - probeY * scale;
  return {
    left: -translateX,
    right: widthPx - translateX,
    top: -translateY,
    bottom: heightPx - translateY,
  };
}

/**
 * The first position on `side` of the node that keeps a label block clear of
 * every block already placed, inside the canvas frame `bounds` and clear of
 * every node shape, or `null` when reaching it would move the block further
 * than `LABEL_MAX_SHIFT_PX`, would have to cross a node shape, or would leave
 * the canvas.
 *
 * `naturalTop` is the block's top at zero displacement on `side`, so on the
 * `above` side the caller passes the anchor's bottom minus the block's height.
 * Each collision with a placed block moves the block to just beyond that block
 * plus the clearance — a tight stack rather than a coarse grid. The pass walks
 * outward from the natural anchor and must not return to a displacement it has
 * already tried: clearing a blocker by arithmetic can round the recomputed
 * block back onto that same blocker and recompute the same displacement, which
 * would hang the frame — every node sits on the origin on the first paint,
 * which stacks every label on one anchor, and a scattered layout reaches the
 * case as well. Termination is therefore structural rather than an invariant
 * of that arithmetic: each pass advances the displacement by at least
 * `LABEL_MIN_SHIFT_STEP_PX`, the guard returns once it passes
 * `LABEL_MAX_SHIFT_PX`, and the loop counts at most
 * `ceil(LABEL_MAX_SHIFT_PX / LABEL_MIN_SHIFT_STEP_PX) + 1` passes — one for
 * every step the displacement could take before the guard, plus the pass that
 * crosses the budget — returning `null` if the counter is ever reached. A
 * displacement that stops growing, or is not a number at all, then ends the
 * pass instead of spinning it. A block that overlaps a node shape is rejected
 * outright rather than pushed past it: a label drawn across another node's
 * shape reads as that node's own name, so the caller tries the other side
 * instead. A block outside the frame is rejected too and for the same reason:
 * displacement only moves a block further from its node, so one that starts
 * past an edge can never be brought back inside, and a name cut off by the
 * canvas edge is no label at all.
 */
function placeBox(
  left: number,
  right: number,
  naturalTop: number,
  heightPx: number,
  side: LabelSide,
  placed: readonly ScreenBox[],
  shapes: readonly ShapeObstacle[],
  bounds: LabelBounds | null,
): ScreenBox | null {
  // Each pass either returns or advances `shiftPx` by at least
  // `LABEL_MIN_SHIFT_STEP_PX`, and a pass whose displacement is past
  // `LABEL_MAX_SHIFT_PX` returns before advancing again, so no more passes
  // than this can run before the guard would have fired. Counting them makes
  // the loop end on the bound itself even where the arithmetic stops making
  // progress, instead of relying on the progress step alone.
  const maxPasses = Math.ceil(LABEL_MAX_SHIFT_PX / LABEL_MIN_SHIFT_STEP_PX) + 1;
  let shiftPx = 0;
  for (let pass = 0; pass < maxPasses; pass += 1) {
    const top = side === 'below' ? naturalTop + shiftPx : naturalTop - shiftPx;
    const box: ScreenBox = { left, right, top, bottom: top + heightPx };
    if (!boxWithinBounds(box, bounds)) {
      return null;
    }
    if (shapes.some((shape) => boxReachesShape(box, shape))) {
      return null;
    }
    if (shiftPx > LABEL_MAX_SHIFT_PX) {
      return null;
    }
    const blocker = placed.find((block) => boxesCollide(box, block));
    if (blocker === undefined) {
      return box;
    }
    // The displacement that puts the block one clearance past the blocker, in
    // the direction this side moves: down for `below`, up for `above`.
    const clearingPx =
      side === 'below'
        ? blocker.bottom + LABEL_CLEARANCE_PX - naturalTop
        : naturalTop - (blocker.top - LABEL_CLEARANCE_PX - heightPx);
    shiftPx = Math.max(shiftPx + LABEL_MIN_SHIFT_STEP_PX, clearingPx);
  }
  return null;
}

/**
 * Is `box` inside the canvas frame, clear of every node shape and clear of
 * every placed block except `own` — the block this one would grow out of? The
 * port line of a placed name asks exactly that: the block is taller (or wider,
 * when the port line is the longer line), and it may only grow where nothing
 * else claims the room.
 */
function boxIsClear(
  box: ScreenBox,
  shapes: readonly ShapeObstacle[],
  placed: readonly ScreenBox[],
  bounds: LabelBounds | null,
  own: ScreenBox,
): boolean {
  if (!boxWithinBounds(box, bounds)) {
    return false;
  }
  if (shapes.some((shape) => boxReachesShape(box, shape))) {
    return false;
  }
  return !placed.some((block) => block !== own && boxesCollide(box, block));
}

/**
 * One label placed by the name pass: the node it names, the side and
 * displacement it landed on, the width of its name line, and the block's box
 * together with where that box sits in the planner's list of placed blocks, so
 * the port pass can grow it in place.
 */
interface NamePlacement {
  readonly label: LabelLayout;
  readonly side: LabelSide;
  readonly shiftPx: number;
  readonly width: number;
  readonly boxIndex: number;
  box: ScreenBox;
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
 * A block's natural anchor is below its node's shape plus `LABEL_GAP_PX`, or
 * symmetrically above it: the radius is graph units and scales with `scale`,
 * the gap is screen px and is added after the scaling, so the block sits the
 * same distance from its node at every zoom. Every node's drawn shape is an
 * obstacle as well as every block already placed, so a label is never painted
 * over another node — a name across a shape reads as that node's name.
 *
 * Placement runs in two passes, because a name is what a node must say and a
 * port line is only a caption beneath it:
 *
 * 1. Every node's name is placed, in rank order, as a name-only block. Below is
 *    preferred; the name flips above its node only when no below position
 *    fits. A name no side can place inside `LABEL_MAX_SHIFT_PX` gets no entry
 *    and is left undrawn this frame — the node keeps its tooltip and its row in
 *    the page's node list, and zooming in separates the nodes while the labels
 *    keep their on-screen size, so the name returns.
 * 2. A port line is added to each placed name that asked for one, at or above
 *    `MIN_PORT_LABEL_ZOOM`, where the taller block still clears every shape,
 *    every other label and the canvas frame. A port line never displaces a
 *    name and never takes the room a later node's name would have used: it is
 *    dropped, and the name keeps its place.
 *
 * `bounds`, when given, is the canvas frame in the same screen px: no block may
 * extend past it, because the canvas clips whatever is drawn beyond its edge
 * and half a name carries no information. Omitting it leaves the frame
 * unbounded, which is what a caller with no frame transform has.
 */
export function planLabelPlacements(
  labels: readonly LabelLayout[],
  measure: (text: string, fontSizePx: number) => number,
  scale: number,
  selectedId: string | null,
  bounds: LabelBounds | null = null,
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
  const placed: ScreenBox[] = [];
  // Every node's shape is an obstacle for every label, including the node's
  // own: a block sits a whole gap outside its own shape, and nothing is drawn
  // across it.
  const shapes = labels.map((label) => shapeObstacle(label, scale));
  const SIDES: readonly LabelSide[] = ['below', 'above'];

  // The name pass: each node's name, in rank order, on the first side that
  // holds it.
  const named: NamePlacement[] = [];
  for (const label of ordered) {
    const centreX = label.x * scale;
    const shapeTop = (label.y - label.radius) * scale;
    const shapeBottom = (label.y + label.radius) * scale;
    const width = measure(label.name, graphPalette.labelFontSize);
    const left = centreX - width / 2;
    const right = centreX + width / 2;

    for (const side of SIDES) {
      const naturalTop =
        side === 'below' ? shapeBottom + LABEL_GAP_PX : shapeTop - LABEL_GAP_PX - NAME_LINE_PX;
      const box = placeBox(
        left,
        right,
        naturalTop,
        NAME_LINE_PX,
        side,
        placed,
        shapes,
        bounds,
      );
      if (box === null) {
        continue;
      }
      const shiftPx = side === 'below' ? box.top - naturalTop : naturalTop - box.top;
      const entry: NamePlacement = {
        label,
        side,
        shiftPx,
        width,
        boxIndex: placed.length,
        box,
      };
      placed.push(box);
      named.push(entry);
      placements.set(label.id, { side, shiftPx, showPorts: false });
      break;
    }
  }

  // The port pass: a caption under (or over) a name that is already placed,
  // kept only where the taller block still fits.
  if (scale >= MIN_PORT_LABEL_ZOOM) {
    for (const entry of named) {
      const ports = entry.label.ports;
      if (ports === null) {
        continue;
      }
      const portWidth = measure(ports, graphPalette.labelFontSize * PORT_LABEL_FONT_RATIO);
      const width = Math.max(entry.width, portWidth);
      const centreX = entry.label.x * scale;
      const left = centreX - width / 2;
      const right = centreX + width / 2;
      // Growing away from the node keeps the anchor the name pass chose: a
      // below block hangs off its top edge and grows downward, an above block
      // hangs off its bottom edge and grows upward.
      const box: ScreenBox =
        entry.side === 'below'
          ? { left, right, top: entry.box.top, bottom: entry.box.bottom + PORT_LINE_PX }
          : { left, right, top: entry.box.top - PORT_LINE_PX, bottom: entry.box.bottom };
      if (!boxIsClear(box, shapes, placed, bounds, entry.box)) {
        continue;
      }
      placed[entry.boxIndex] = box;
      entry.box = box;
      placements.set(entry.label.id, {
        side: entry.side,
        shiftPx: entry.shiftPx,
        showPorts: true,
      });
    }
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
  height,
}: TopologyGraphProps): ReactElement {
  const containerRef = useRef<HTMLDivElement | null>(null);
  const graphRef = useRef<GraphHandle | undefined>(undefined);
  const fittedNodeKeyRef = useRef<string | null>(null);
  const [measured, setMeasured] = useState<{ width: number; height: number } | null>(null);
  const [lastSelectedId, setLastSelectedId] = useState<string | null>(null);
  const [viewportHeightPx, setViewportHeightPx] = useState<number>(readViewportHeight);
  const [cursorId, setCursorId] = useState<string | null>(null);
  const [hasFocus, setHasFocus] = useState(false);
  const helpId = useId();

  const hasNodes = nodes.length > 0;
  const resolvedHeight =
    height !== undefined && height > 0 ? height : defaultHeightForViewport(viewportHeightPx);

  /*
   * Re-read the viewport height when the window resizes, so the graph box
   * follows a taller or shorter window after the first paint. The listener is
   * removed on unmount; nothing else is left running.
   */
  useEffect(() => {
    if (typeof window === 'undefined') {
      return undefined;
    }
    const handleResize = (): void => {
      setViewportHeightPx(readViewportHeight());
    };
    window.addEventListener('resize', handleResize);
    return () => {
      window.removeEventListener('resize', handleResize);
    };
  }, []);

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
   * The node the keyboard cursor sits on: the one the arrow keys last moved
   * to while it is still on the graph, else the page's selection, else the
   * first host, else the first node — so the first key press always has a node
   * to act on. Only a node the graph holds can carry the cursor frame.
   */
  const cursorNodeId = useMemo<string | null>(() => {
    if (cursorId !== null && graphNodes.some((node) => node.id === cursorId)) {
      return cursorId;
    }
    if (
      effectiveSelectedId !== null &&
      graphNodes.some((node) => node.id === effectiveSelectedId)
    ) {
      return effectiveSelectedId;
    }
    const firstHost = graphNodes.find((node) => node.kind === 'host');
    return firstHost?.id ?? graphNodes[0]?.id ?? null;
  }, [cursorId, effectiveSelectedId, graphNodes]);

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
  /*
   * A narrow box cannot usefully be taller than it is wide: at 375 px the
   * canvas is 279 px across, so a 560 px tall box sat mostly empty beneath the
   * clustered hosts. The cap is whole spacing steps of the measured width, with
   * a floor of three steps so a very narrow box still has room to draw.
   */
  const widthCap = Math.max(
    HEIGHT_STEPS_MIN * spacePx[8],
    Math.floor(canvasWidth / spacePx[8]) * spacePx[8],
  );
  const effectiveHeight = Math.min(resolvedHeight, widthCap);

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
   * when its data is stale or its host unhealthy, the dashed ring that says so,
   * the selection ring and the keyboard cursor ring while the wrapper holds
   * focus — and leaves the label to `paintLabels`. The library passes the
   * frame's zoom factor as `globalScale`; the shape stays in graph units, while
   * the ring clearances, stroke widths and dash pattern are screen px and go
   * through `pxToGraphUnits`, so a ring hugs its node at every zoom instead of
   * standing tens of pixels off it.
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

      // The keyboard cursor ring is drawn only while the wrapper holds focus,
      // outside the selection ring, so a focused graph shows which node Enter
      // opens and an unfocused one carries no extra ring.
      if (hasFocus && node.id === cursorNodeId) {
        ctx.save();
        ctx.beginPath();
        ctx.lineWidth = pxToGraphUnits(CURSOR_RING_WIDTH_PX, globalScale);
        ctx.strokeStyle = graphPalette.label;
        ctx.arc(x, y, radius + pxToGraphUnits(CURSOR_RING_GAP_PX, globalScale), 0, FULL_CIRCLE);
        ctx.stroke();
        ctx.restore();
      }
    },
    [degreeById, effectiveSelectedId, hasFocus, cursorNodeId],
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
   * leaving it out changes no collision test. It does decide which blocks the
   * canvas shows, so the planner is given the frame's bounds in those same
   * coordinates: a block past an edge would be painted half-clipped, which is
   * why it is rejected instead. A node the planner left out carries
   * no label this frame, and the block it did place hangs off its node's own
   * shape: the graph-unit radius plus the screen-px `LABEL_GAP_PX` and planned
   * displacement divided by the frame's scale, which is the anchor the planner
   * laid the block out from, so the gap stays the same number of screen px at
   * every zoom. An `above` placement hangs off the node's top edge instead: its
   * bottom sits the gap and displacement above the shape, and the block's whole
   * height — the name line, plus the port line when shown — is subtracted to
   * reach the block's top, so it never covers the shape.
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
      const bounds = frameBounds(
        graphRef.current,
        layouts[0]?.x ?? 0,
        layouts[0]?.y ?? 0,
        scale,
        canvasWidth,
        effectiveHeight,
      );
      const placements = planLabelPlacements(layouts, measure, scale, effectiveSelectedId, bounds);

      for (const label of layouts) {
        const placement = placements.get(label.id);
        if (placement === undefined) {
          continue;
        }
        const { x, y, radius } = label;
        const ports = placement.showPorts ? label.ports : null;
        // The block's own height in graph units, so an `above` placement hangs
        // off the node's top edge without covering its shape.
        const nameLineUnits = labelSize * LABEL_LINE_HEIGHT;
        const portLineUnits = labelSize * PORT_LABEL_FONT_RATIO * LABEL_LINE_HEIGHT;
        const blockHeightUnits = ports === null ? nameLineUnits : nameLineUnits + portLineUnits;
        const gapUnits = (LABEL_GAP_PX + placement.shiftPx) / scale;
        const labelY =
          placement.side === 'below'
            ? y + radius + gapUnits
            : y - radius - gapUnits - blockHeightUnits;
        ctx.save();
        ctx.textAlign = 'center';
        ctx.textBaseline = 'top';
        ctx.fillStyle = graphPalette.label;
        ctx.font = `${labelSize}px ${graphPalette.labelFont}`;
        ctx.fillText(label.name, x, labelY);
        if (ports !== null) {
          ctx.font = `${labelSize * PORT_LABEL_FONT_RATIO}px ${graphPalette.labelFont}`;
          ctx.fillText(ports, x, labelY + nameLineUnits);
        }
        ctx.restore();
      }
    },
    [graphNodes, degreeById, effectiveSelectedId, canvasWidth, effectiveHeight],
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

  /** Key of the node id set, so the first settle's fit runs once per distinct graph. */
  const nodeKey = useMemo(() => graphNodes.map((node) => node.id).sort().join('|'), [graphNodes]);

  /*
   * Frame the whole graph with the padding its canvas can afford. The panel's
   * own Fit to view control and the first settle both go through here, so an
   * over-zoomed view is always one press away from showing every node.
   */
  const handleFitView = useCallback((): void => {
    graphRef.current?.zoomToFit?.(FIT_DURATION_MS, fitPaddingFor(canvasWidth, effectiveHeight));
  }, [canvasWidth, effectiveHeight]);

  /*
   * Frame the graph once it has settled. The fit runs again only when the set
   * of node ids changes, so a 30-second poll that brings no new node leaves the
   * operator's own zoom and pan alone.
   */
  const handleEngineStop = useCallback((): void => {
    if (fittedNodeKeyRef.current === nodeKey) {
      return;
    }
    fittedNodeKeyRef.current = nodeKey;
    handleFitView();
  }, [handleFitView, nodeKey]);

  /*
   * Move the keyboard cursor one step: to the nearest node in the pressed
   * direction when one lies that way, otherwise pan the camera a spacing step
   * so the operator can still reach nodes that sit off-screen. A candidate
   * needs a positive projection along the direction; the score charges twice
   * its perpendicular distance, so a node straight ahead beats a nearer one off
   * to the side, and the first node in graph order wins a tie.
   */
  const moveCursor = useCallback(
    (dx: number, dy: number): void => {
      const graph = graphRef.current;
      if (graph === undefined) {
        return;
      }
      const origin = graphNodes.find((node) => node.id === cursorNodeId);
      if (origin !== undefined) {
        const originX = origin.x ?? 0;
        const originY = origin.y ?? 0;
        let best: CursorCandidate | null = null;
        for (const candidate of graphNodes) {
          if (candidate.id === origin.id) {
            continue;
          }
          const nodeX = candidate.x ?? 0;
          const nodeY = candidate.y ?? 0;
          const deltaX = nodeX - originX;
          const deltaY = nodeY - originY;
          const along = deltaX * dx + deltaY * dy;
          if (along <= 0) {
            continue;
          }
          const perpendicular = Math.abs(dx * deltaY - dy * deltaX);
          const score = along + OFF_AXIS_WEIGHT * perpendicular;
          if (best === null || score < best.score) {
            best = { id: candidate.id, x: nodeX, y: nodeY, score };
          }
        }
        if (best !== null) {
          setCursorId(best.id);
          graph.centerAt(best.x, best.y, KEY_DURATION_MS);
          return;
        }
      }
      // Nothing lies in that direction: pan the camera one spacing step, in
      // graph units so the shift measures the same screen px at any zoom.
      const zoom = graph.zoom() || 1;
      const centre = graph.centerAt();
      graph.centerAt(
        centre.x + (dx * PAN_STEP_PX) / zoom,
        centre.y + (dy * PAN_STEP_PX) / zoom,
        KEY_DURATION_MS,
      );
    },
    [cursorNodeId, graphNodes],
  );

  /** Zoom one step in or out, clamped to the range the keys may reach. */
  const zoomBy = useCallback((factor: number): void => {
    const graph = graphRef.current;
    if (graph === undefined) {
      return;
    }
    const next = Math.min(ZOOM_MAX, Math.max(ZOOM_MIN, graph.zoom() * factor));
    graph.zoom(next, KEY_DURATION_MS);
  }, []);

  /** Open the node the keyboard cursor sits on through the same path a pointer click takes. */
  const selectCursor = useCallback((): void => {
    if (cursorNodeId === null) {
      return;
    }
    const node = graphNodes.find((candidate) => candidate.id === cursorNodeId);
    if (node !== undefined) {
      handleNodeClick(node);
    }
  }, [cursorNodeId, graphNodes, handleNodeClick]);

  /*
   * Keys pressed on the wrapper itself drive the camera and the cursor. An
   * event that came from a control inside the wrapper — the Fit to view button
   * — is left to that control, so Enter and Space keep activating the button
   * rather than opening a node. A modified key belongs to the browser or the
   * operating system. Every key handled here calls `preventDefault` so the page
   * does not scroll under the graph.
   */
  const handleWrapperKeyDown = useCallback(
    (event: KeyboardEvent<HTMLDivElement>): void => {
      if (event.target !== event.currentTarget) {
        return;
      }
      if (event.altKey || event.ctrlKey || event.metaKey) {
        return;
      }
      const direction = ARROW_DIRECTIONS[event.key];
      if (direction !== undefined) {
        event.preventDefault();
        moveCursor(direction.dx, direction.dy);
        return;
      }
      switch (event.key) {
        case '+':
        case '=':
          event.preventDefault();
          zoomBy(ZOOM_STEP);
          return;
        case '-':
        case '_':
          event.preventDefault();
          zoomBy(1 / ZOOM_STEP);
          return;
        case 'Home':
        case '0':
          event.preventDefault();
          handleFitView();
          return;
        case 'Enter':
        case ' ':
          event.preventDefault();
          selectCursor();
          return;
        default:
          return;
      }
    },
    [handleFitView, moveCursor, selectCursor, zoomBy],
  );

  const handleWrapperFocus = useCallback((event: FocusEvent<HTMLDivElement>): void => {
    if (event.target === event.currentTarget) {
      setHasFocus(true);
    }
  }, []);

  const handleWrapperBlur = useCallback((event: FocusEvent<HTMLDivElement>): void => {
    if (event.target === event.currentTarget) {
      setHasFocus(false);
    }
  }, []);

  /*
   * Repaint when the selection, the keyboard cursor or the focus moves. The
   * library repaints only while its simulation runs or when a zoom or pan sets
   * its redraw flag; with the tick budget spent, one of those changes would
   * otherwise wait for the next pointer move. Re-applying the current zoom is a
   * no-op on the camera that sets the flag.
   */
  useEffect(() => {
    const graph = graphRef.current;
    if (graph === undefined || !hasNodes) {
      return;
    }
    graph.zoom(graph.zoom());
  }, [effectiveSelectedId, hasNodes, cursorNodeId, hasFocus]);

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
      role="application"
      tabIndex={0}
      aria-label={ariaLabel}
      aria-describedby={helpId}
      onKeyDown={handleWrapperKeyDown}
      onFocus={handleWrapperFocus}
      onBlur={handleWrapperBlur}
      style={styles.stack}
    >
      <div
        ref={containerRef}
        role="img"
        aria-label={ariaLabel}
        style={{
          ...WRAPPER_STYLE,
          blockSize: `${effectiveHeight}px`,
          borderRadius: radii.md,
          overflow: 'hidden',
        }}
      >
        <ForceGraph2D<GraphNode, GraphLink>
          ref={graphRef}
          graphData={graphData}
          nodeId="id"
          width={canvasWidth}
          height={effectiveHeight}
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
      <div style={styles.legendRow}>
        <ul aria-label={LEGEND_LABEL} style={styles.legendList}>
          {LEGEND_ENTRIES.map((entry) => (
            <li key={entry.label} style={styles.legendItem}>
              <span aria-hidden="true" style={swatchStyle(entry)} />
              {entry.label}
            </li>
          ))}
        </ul>
        <div style={styles.fitControl}>
          <Button variant="secondary" size="sm" onClick={handleFitView}>
            {BUTTON_FIT_VIEW}
          </Button>
        </div>
      </div>
      <p id={helpId} style={styles.help}>
        {LEGEND_NOTE} {KEYBOARD_HELP}
      </p>
    </div>
  );
}

