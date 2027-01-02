/**
 * Canvas geometry tests for the topology graph's labels and rings (finding
 * topology-label-geometry-mixed-units, AAP 0.6.2, 0.6.5, 0.7.5).
 *
 * `react-force-graph-2d` paints every frame under a `translate` + `scale(zoom)`
 * canvas transform and hands each paint callback the frame's zoom factor, so a
 * length written straight into a callback is multiplied by the zoom on screen.
 * The label text and the gaps, ring clearances, ring stroke widths and dash
 * pattern around a node are screen measurements — an operator reads a label
 * beside its node at any zoom, and a stale or selected node keeps a thin ring
 * hugging it — while the node shape itself stays in graph units and scales with
 * the map. These tests pin both halves of that split: a length that must stay
 * constant on screen measures the same number of screen px at every zoom, and
 * the shape keeps its graph-unit radius.
 *
 * jsdom has no 2d context, so the renderer is replaced by a stub that captures
 * the callbacks the component hands it, and the frame is painted onto a
 * recording context that reports every shape, ring and text in graph units with
 * the state each was drawn in. Screen px is then graph units multiplied by the
 * zoom the frame was painted at — the same multiplication the canvas transform
 * performs — so every expectation below is written in the screen px an operator
 * would see.
 */
import { act, render } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import type { TopologyLink, TopologyNode } from '../../api/types';
import { graphPalette, spacePx } from '../../theme';
import { TopologyGraph } from './TopologyGraph';

/** One node as the renderer laid it out: the component's own copy, with coordinates. */
interface LaidOutNode {
  id: string;
  x?: number;
  y?: number;
}

/**
 * The props the component hands the graph renderer, narrowed to the two paint
 * callbacks these tests drive and the laid-out nodes they read.
 */
interface CapturedGraphProps {
  graphData?: { nodes?: LaidOutNode[] };
  nodeCanvasObject?: (
    node: LaidOutNode,
    canvasContext: CanvasRenderingContext2D,
    globalScale: number,
  ) => void;
  onRenderFramePost?: (canvasContext: CanvasRenderingContext2D, globalScale: number) => void;
}

/**
 * The props the stub renderer received. Declared with `vi.hoisted` because a
 * `vi.mock` factory runs before the module's own imports, so the stub cannot
 * close over a plain module constant.
 */
const captured = vi.hoisted((): { props: unknown; frame: ScreenFrame | null } => ({
  props: null,
  frame: null,
}));

/**
 * Replaces the canvas renderer. The component keeps a handle on it to re-apply
 * the current zoom after a selection change, so the stub forwards a ref whose
 * two methods are the no-op equivalents of the library's. It also answers
 * `graph2ScreenCoords` from the frame the case set, which is how the component
 * learns where the canvas edges lie; a case that sets no frame is a canvas
 * whose transform has not been measured yet, and the stub reports that with a
 * non-finite point rather than an invented transform.
 */
vi.mock('react-force-graph-2d', async () => {
  const { forwardRef, useImperativeHandle } = await import('react');
  const Stub = forwardRef<unknown, Record<string, unknown>>(function Stub(props, ref) {
    useImperativeHandle(
      ref,
      () => ({
        zoom: () => 1,
        zoomToFit: () => undefined,
        graph2ScreenCoords: (x: number, y: number) => {
          const frame = captured.frame;
          if (frame === null) {
            return { x: Number.NaN, y: Number.NaN };
          }
          return {
            x: x * frame.scale + frame.translateX,
            y: y * frame.scale + frame.translateY,
          };
        },
      }),
      [],
    );
    captured.props = props;
    return null;
  });
  return { default: Stub };
});

/**
 * The frame transform a case paints at: a graph point lands on the canvas at
 * `x * scale + translateX`, which is what the library's own `graph2ScreenCoords`
 * answers in CSS px.
 */
interface ScreenFrame {
  readonly scale: number;
  readonly translateX: number;
  readonly translateY: number;
}

/** A node shape as the frame drew it, in graph units. */
interface DrawnShape {
  readonly kind: 'circle' | 'square';
  readonly x: number;
  readonly y: number;
  readonly radius: number;
  readonly fill: string;
}

/** A ring as the frame stroked it, in graph units with the line state it was drawn in. */
interface DrawnRing {
  readonly x: number;
  readonly y: number;
  readonly radius: number;
  readonly lineWidth: number;
  readonly dash: readonly number[];
  readonly stroke: string;
}

/** A text line as the frame painted it, in graph units with the font it was drawn in. */
interface DrawnText {
  readonly text: string;
  readonly x: number;
  readonly y: number;
  readonly font: string;
}

type SavedState = readonly [
  string,
  string,
  number,
  string,
  number,
  string,
  string,
  readonly number[],
];

/**
 * A 2d context that records what the frame drew instead of rasterising it. It
 * keeps the save/restore stack of every stateful property the component relies
 * on — the line dash in particular, which the stale ring sets and `restore`
 * rolls back — so a ring is recorded with the state its own node drew it in.
 */
class RecordingContext {
  fillStyle = '';
  strokeStyle = '';
  lineWidth = 1;
  font = '';
  globalAlpha = 1;
  textAlign = 'start';
  textBaseline = 'alphabetic';
  readonly shapes: DrawnShape[] = [];
  readonly rings: DrawnRing[] = [];
  readonly texts: DrawnText[] = [];
  private dash: readonly number[] = [];
  private path: { kind: 'circle'; x: number; y: number; radius: number } | null = null;
  private readonly stack: SavedState[] = [];

  save(): void {
    this.stack.push([
      this.fillStyle,
      this.strokeStyle,
      this.lineWidth,
      this.font,
      this.globalAlpha,
      this.textAlign,
      this.textBaseline,
      this.dash,
    ]);
  }

  restore(): void {
    const saved = this.stack.pop();
    if (saved === undefined) {
      return;
    }
    [
      this.fillStyle,
      this.strokeStyle,
      this.lineWidth,
      this.font,
      this.globalAlpha,
      this.textAlign,
      this.textBaseline,
      this.dash,
    ] = saved;
  }

  beginPath(): void {
    this.path = null;
  }

  setLineDash(dash: readonly number[]): void {
    this.dash = [...dash];
  }

  arc(x: number, y: number, radius: number): void {
    this.path = { kind: 'circle', x, y, radius };
  }

  fillRect(x: number, y: number, width: number, height: number): void {
    // An external leaf is drawn as a square with `fillRect` alone, no path.
    this.shapes.push({
      kind: 'square',
      x: x + width / 2,
      y: y + height / 2,
      radius: width / 2,
      fill: this.fillStyle,
    });
  }

  fill(): void {
    const path = this.path;
    if (path === null || path.kind !== 'circle') {
      return;
    }
    this.shapes.push({
      kind: 'circle',
      x: path.x,
      y: path.y,
      radius: path.radius,
      fill: this.fillStyle,
    });
  }

  stroke(): void {
    const path = this.path;
    if (path === null || path.kind !== 'circle') {
      return;
    }
    this.rings.push({
      x: path.x,
      y: path.y,
      radius: path.radius,
      lineWidth: this.lineWidth,
      dash: [...this.dash],
      stroke: this.strokeStyle,
    });
  }

  fillText(text: string, x: number, y: number): void {
    this.texts.push({ text, x, y, font: this.font });
  }

  /**
   * Deterministic text metric: a glyph advances half the font size, where the
   * font size is the one the component set in graph units.
   */
  measureText(text: string): { width: number } {
    const size = Number.parseFloat(this.font);
    return { width: text.length * (Number.isFinite(size) ? size : 0) * 0.5 };
  }
}

/**
 * A host's unconnected radius in graph units — TopologyGraph's
 * `HOST_NODE_RADIUS`, restated here so the shape's own coordinate space is
 * asserted rather than copied from a previous run.
 */
const HOST_NODE_RADIUS = 6;

/**
 * The screen-px geometry the rings are drawn with: the finding's contract is
 * that these stay the same number of screen px at every zoom. Restated from the
 * component's private constants for the same reason the planner cases restate
 * the line heights.
 */
const STALE_RING_CLEARANCE_PX = 3;
const STALE_RING_WIDTH_PX = 1;
const STALE_RING_DASH_PX = [3, 2];
const SELECTION_RING_CLEARANCE_PX = STALE_RING_CLEARANCE_PX + STALE_RING_WIDTH_PX + 1;
const SELECTION_RING_WIDTH_PX = 2;
/** The keyboard cursor ring sits one stroke and one pixel outside the selection ring. */
const CURSOR_RING_CLEARANCE_PX = SELECTION_RING_CLEARANCE_PX + SELECTION_RING_WIDTH_PX + 1;
const CURSOR_RING_WIDTH_PX = 2;

/**
 * The label's two line heights, restated from the component's private ratios
 * for the same reason the ring geometry above is: an `above` block hangs off
 * the node's top edge by exactly the gap the `below` block keeps beneath it.
 */
const LABEL_LINE_HEIGHT = 1.2;
const PORT_LABEL_FONT_RATIO = 0.85;

/**
 * The zoom factors a frame is painted at: the fit zoom a four-node fleet lands
 * on, the reported 9.51, a plain 1:1 and a zoomed-out 0.5. A length that holds
 * at all five is genuinely independent of the zoom.
 */
const ZOOMS = [0.5, 1, 4.16, 9.51, 11.28];

const HOST_NODE: TopologyNode = {
  id: 'host-a',
  kind: 'host',
  label: 'sim-host-a',
  status: 'up',
  ports: [8080, 5432],
  stale: false,
};

const STALE_HOST_NODE: TopologyNode = {
  id: 'host-b',
  kind: 'host',
  label: 'sim-host-b',
  status: 'up',
  ports: [8080],
  stale: true,
};

/** A frame's recording, with the nodes it was painted for. */
interface PaintedFrame {
  readonly context: RecordingContext;
  readonly nodes: readonly LaidOutNode[];
}

/**
 * Renders the component, positions the nodes the way the force layout would and
 * paints one frame at `scale`.
 *
 * The positions are fixed per node id: the default spacing puts two nodes of
 * one frame far enough apart in screen px that the label planner leaves both at
 * their natural anchor, so a node's own geometry is the only thing under test.
 * A case that wants a collision passes a smaller `spacingUnits`.
 */
function paintFrame(
  nodes: readonly TopologyNode[],
  links: readonly TopologyLink[],
  selectedId: string | null,
  scale: number,
  spacingUnits = 60,
): PaintedFrame {
  captured.props = null;
  render(
    <TopologyGraph nodes={[...nodes]} links={[...links]} onSelect={vi.fn()} selectedId={selectedId} />,
  );
  const props = captured.props as CapturedGraphProps | null;
  if (props === null) {
    throw new Error('the graph renderer received no props');
  }
  const laidOut = props.graphData?.nodes ?? [];
  for (const [index, node] of laidOut.entries()) {
    // 60 graph units apart vertically: at the smallest zoom in ZOOMS that is
    // 30 screen px, more than a label block's height plus its clearance.
    node.x = 0;
    node.y = index * spacingUnits;
  }
  const context = new RecordingContext();
  const canvasContext = context as unknown as CanvasRenderingContext2D;
  for (const node of laidOut) {
    props.nodeCanvasObject?.(node, canvasContext, scale);
  }
  props.onRenderFramePost?.(canvasContext, scale);
  return { context, nodes: laidOut };
}

/** No case inherits the frame transform another case set. */
afterEach(() => {
  captured.frame = null;
});

/**
 * Renders the component with the nodes at explicit graph coordinates — the
 * positions the force layout would have produced — and paints one frame at
 * `frame.scale`, with the handle answering the frame's transform so the label
 * planner can see where the canvas edges are. The box is `canvasHeight` px tall
 * (the setup's ResizeObserver reports the 1024 px width), so a case draws its
 * own small canvas and a node near its edge.
 */
function paintFrameInBox(
  nodes: readonly TopologyNode[],
  links: readonly TopologyLink[],
  positions: readonly { readonly x: number; readonly y: number }[],
  frame: ScreenFrame | null,
  canvasHeight: number,
): { readonly context: RecordingContext; readonly nodes: readonly LaidOutNode[] } {
  captured.props = null;
  captured.frame = frame;
  render(
    <TopologyGraph
      nodes={[...nodes]}
      links={[...links]}
      onSelect={vi.fn()}
      height={canvasHeight}
    />,
  );
  const props = captured.props as CapturedGraphProps | null;
  if (props === null) {
    throw new Error('the graph renderer received no props');
  }
  const laidOut = props.graphData?.nodes ?? [];
  for (const [index, node] of laidOut.entries()) {
    const position = positions[index];
    if (position === undefined) {
      throw new Error(`the case gave no position for node ${node.id}`);
    }
    node.x = position.x;
    node.y = position.y;
  }
  const context = new RecordingContext();
  const canvasContext = context as unknown as CanvasRenderingContext2D;
  const scale = frame?.scale ?? 1;
  for (const node of laidOut) {
    props.nodeCanvasObject?.(node, canvasContext, scale);
  }
  props.onRenderFramePost?.(canvasContext, scale);
  return { context, nodes: laidOut };
}

describe('TopologyGraph label and ring geometry', () => {
  it.each(ZOOMS)(
    'lays the label block %s px below its own node at any zoom, and keeps the node shape in graph units',
    (scale) => {
      const { context, nodes } = paintFrame([HOST_NODE], [], null, scale);
      const node = nodes[0];
      if (node === undefined || node.y === undefined) {
        throw new Error('the frame painted no node with coordinates');
      }
      const shape = context.shapes[0];
      const label = context.texts[0];
      if (shape === undefined || label === undefined) {
        throw new Error('the frame painted no node shape or no label');
      }

      // The shape is drawn in graph units, so it still scales with the zoom.
      expect(shape.kind).toBe('circle');
      expect(shape.radius, 'node radius in graph units').toBeCloseTo(HOST_NODE_RADIUS, 9);

      // The gap between the shape's bottom edge and the label's top is the
      // spacing token in screen px, whatever the frame's zoom factor is.
      const gapPx = (label.y - (node.y + shape.radius)) * scale;
      expect(gapPx, `label gap at zoom ${String(scale)}`).toBeCloseTo(spacePx[2], 9);
    },
  );

  it.each(ZOOMS)(
    'draws the selection ring %s px outside the shape with a 2 px stroke at any zoom',
    (scale) => {
      const { context } = paintFrame([HOST_NODE], [], HOST_NODE.id, scale);
      const shape = context.shapes[0];
      const ring = context.rings[0];
      if (shape === undefined || ring === undefined) {
        throw new Error('the frame painted no node shape or no selection ring');
      }

      expect((ring.radius - shape.radius) * scale, 'selection ring clearance in screen px').toBeCloseTo(
        SELECTION_RING_CLEARANCE_PX,
        9,
      );
      expect(ring.lineWidth * scale, 'selection ring stroke width in screen px').toBeCloseTo(
        SELECTION_RING_WIDTH_PX,
        9,
      );
      expect(ring.dash, 'selection ring is a solid stroke').toEqual([]);
    },
  );

  it.each(ZOOMS)(
    'draws the stale ring %s px outside the shape with its 1 px, 3/2 px dashes at any zoom',
    (scale) => {
      const { context } = paintFrame([STALE_HOST_NODE], [], null, scale);
      const shape = context.shapes[0];
      const ring = context.rings[0];
      if (shape === undefined || ring === undefined) {
        throw new Error('the frame painted no node shape or no stale ring');
      }

      expect((ring.radius - shape.radius) * scale, 'stale ring clearance in screen px').toBeCloseTo(
        STALE_RING_CLEARANCE_PX,
        9,
      );
      expect(ring.lineWidth * scale, 'stale ring stroke width in screen px').toBeCloseTo(
        STALE_RING_WIDTH_PX,
        9,
      );
      expect(ring.dash, 'stale ring dash entries').toHaveLength(STALE_RING_DASH_PX.length);
      for (const [index, expected] of STALE_RING_DASH_PX.entries()) {
        const step = ring.dash[index];
        if (step === undefined) {
          throw new Error(`the stale ring dash has no entry ${String(index)}`);
        }
        expect(step * scale, `stale ring dash step ${String(index)} in screen px`).toBeCloseTo(
          expected,
          9,
        );
      }
    },
  );

  it('keeps the two rings of one frame apart when a stale node is also selected', () => {
    // Both rings are stroked for the same node, so at any zoom the selection
    // ring still sits beyond the stale ring rather than on top of it.
    const scale = 9.51;
    const { context } = paintFrame([STALE_HOST_NODE], [], STALE_HOST_NODE.id, scale);
    const shape = context.shapes[0];
    const [staleRing, selectionRing] = context.rings;
    if (shape === undefined || staleRing === undefined || selectionRing === undefined) {
      throw new Error('the frame painted no shape, stale ring and selection ring');
    }

    expect((staleRing.radius - shape.radius) * scale).toBeCloseTo(STALE_RING_CLEARANCE_PX, 9);
    expect((selectionRing.radius - shape.radius) * scale).toBeCloseTo(
      SELECTION_RING_CLEARANCE_PX,
      9,
    );
    expect(selectionRing.radius).toBeGreaterThan(staleRing.radius);
  });

  it('hangs a blocked label above its node by the same gap it keeps below, and draws it there', () => {
    // 20 graph units apart at 1:1 is 20 screen px: too little room for the
    // upper node's label block plus the gap below it, so that block would cover
    // the lower node's circle and the planner moves it above its own node.
    const scale = 1;
    const { context, nodes } = paintFrame([HOST_NODE, STALE_HOST_NODE], [], null, scale, 20);
    const upper = nodes[0];
    const lower = nodes[1];
    const upperShape = context.shapes[0];
    const lowerShape = context.shapes[1];
    if (
      upper === undefined ||
      lower === undefined ||
      upperShape === undefined ||
      lowerShape === undefined
    ) {
      throw new Error('the frame painted fewer shapes than nodes');
    }
    const upperLabel = context.texts.find((text) => text.text === HOST_NODE.label);
    // The stale node's name line carries its status marker word.
    const lowerLabel = context.texts.find((text) => text.text.startsWith(STALE_HOST_NODE.label));
    if (upperLabel === undefined || lowerLabel === undefined) {
      throw new Error('the frame painted no label for one of the nodes');
    }

    // `above`: the bottom of the block — name and port lines, in graph units —
    // sits the label gap above the node's top edge.
    const labelSize = Number.parseFloat(upperLabel.font);
    const blockHeight =
      labelSize * LABEL_LINE_HEIGHT + labelSize * PORT_LABEL_FONT_RATIO * LABEL_LINE_HEIGHT;
    const upperBlockBottom = upperLabel.y + blockHeight;
    const upperShapeTop = (upper.y ?? 0) - upperShape.radius;
    expect(upperLabel.y, 'the blocked label sits above its node').toBeLessThan(upperShapeTop);
    expect((upperShapeTop - upperBlockBottom) * scale, 'gap above the node in screen px').toBeCloseTo(
      spacePx[2],
      9,
    );

    // The lower node has room, so its label stays below its own shape.
    expect(lowerLabel.y, 'the clear label stays below its node').toBeGreaterThan(
      (lower.y ?? 0) + lowerShape.radius,
    );
    expect(
      (lowerLabel.y - ((lower.y ?? 0) + lowerShape.radius)) * scale,
      'gap below the node in screen px',
    ).toBeCloseTo(spacePx[2], 9);
  });

  it('draws the keyboard cursor ring only while the graph wrapper holds focus', () => {
    const scale = 4.16;
    captured.props = null;
    const { container } = render(
      <TopologyGraph nodes={[HOST_NODE]} links={[]} onSelect={vi.fn()} />,
    );
    const wrapper = container.querySelector<HTMLElement>('[role="application"]');
    if (wrapper === null) {
      throw new Error('TopologyGraph rendered no application wrapper to focus');
    }
    const paint = (): RecordingContext => {
      const props = captured.props as CapturedGraphProps | null;
      if (props === null) {
        throw new Error('the graph renderer received no props');
      }
      const context = new RecordingContext();
      const canvasContext = context as unknown as CanvasRenderingContext2D;
      for (const node of props.graphData?.nodes ?? []) {
        props.nodeCanvasObject?.(node, canvasContext, scale);
      }
      props.onRenderFramePost?.(canvasContext, scale);
      return context;
    };

    // No selection, no stale host and no focus: nothing rings the node.
    expect(paint().rings, 'unfocused frame').toEqual([]);

    act(() => {
      wrapper.focus();
    });
    const focused = paint();
    const shape = focused.shapes[0];
    const ring = focused.rings[0];
    if (shape === undefined || ring === undefined) {
      throw new Error('the focused frame painted no cursor ring');
    }
    expect(focused.rings, 'exactly one cursor ring').toHaveLength(1);
    expect(ring.stroke).toBe(graphPalette.label);
    expect(ring.radius - shape.radius, 'cursor ring clearance').toBeCloseTo(
      CURSOR_RING_CLEARANCE_PX / scale,
      9,
    );
    expect((ring.radius - shape.radius) * scale, 'cursor ring clearance in screen px').toBeCloseTo(
      CURSOR_RING_CLEARANCE_PX,
      9,
    );
    expect(ring.lineWidth * scale, 'cursor ring stroke width in screen px').toBeCloseTo(
      CURSOR_RING_WIDTH_PX,
      9,
    );
    expect(ring.dash, 'cursor ring is a solid stroke').toEqual([]);

    act(() => {
      wrapper.blur();
    });
    expect(paint().rings, 'no ring once focus leaves').toEqual([]);
  });
});

/* ============================================================================
 * Label blocks against the canvas edges (finding topology-label-collisions)
 * ========================================================================== */

/**
 * The box the edge cases paint on: 1024 px wide — the width the test setup's
 * ResizeObserver reports — and this tall, so a node can sit close to an edge.
 */
const BOX_HEIGHT_PX = 200;

/** One label block's height in graph units at 1:1: the name line plus the port line. */
const BLOCK_HEIGHT_UNITS =
  graphPalette.labelFontSize *
  (LABEL_LINE_HEIGHT + PORT_LABEL_FONT_RATIO * LABEL_LINE_HEIGHT);

/** The identity frame a case paints at when it wants the canvas edges at 0 and the box size. */
const IDENTITY_FRAME: ScreenFrame = { scale: 1, translateX: 0, translateY: 0 };

describe('TopologyGraph labels at the canvas edges', () => {
  it('flips a label above its node rather than paint it past the canvas bottom', () => {
    // 190 units down a 200 px box: the label's anchor below the shape would put
    // its block past the bottom edge, where the canvas would clip it.
    const { context, nodes } = paintFrameInBox(
      [HOST_NODE],
      [],
      [{ x: 512, y: 190 }],
      IDENTITY_FRAME,
      BOX_HEIGHT_PX,
    );
    const node = nodes[0];
    const shape = context.shapes[0];
    const name = context.texts.find((text) => text.text === HOST_NODE.label);
    if (node === undefined || shape === undefined || name === undefined) {
      throw new Error('the frame painted no node shape or no name line');
    }

    expect(name.y, 'the block sits above its node').toBeLessThan((node.y ?? 0) - shape.radius);
    const blockBottomScreenPx =
      (name.y + BLOCK_HEIGHT_UNITS) * IDENTITY_FRAME.scale;
    expect(blockBottomScreenPx, 'the whole block is inside the canvas').toBeLessThanOrEqual(
      BOX_HEIGHT_PX,
    );
  });

  it('leaves a label undrawn rather than flip it past the canvas top', () => {
    // host-a's below anchor is covered by host-b's shape 16 units beneath it,
    // and above its own shape sits less than one block inside the box, so the
    // only other side would paint the name across the top edge.
    const { context, nodes } = paintFrameInBox(
      [HOST_NODE, STALE_HOST_NODE],
      [],
      [
        { x: 512, y: 20 },
        { x: 512, y: 36 },
      ],
      IDENTITY_FRAME,
      BOX_HEIGHT_PX,
    );
    expect(
      nodes.map((node) => node.id),
      'the positions belong to these nodes',
    ).toEqual([HOST_NODE.id, STALE_HOST_NODE.id]);

    expect(
      context.texts.filter((text) => text.text === HOST_NODE.label),
      'host-a is not painted above the canvas top',
    ).toEqual([]);
    // The lower node has room beneath it, so its own label is painted there.
    expect(
      context.texts.some((text) => text.text.startsWith(STALE_HOST_NODE.label)),
      'host-b keeps its label below its shape',
    ).toBe(true);
  });

  it('leaves a label undrawn when its block would cross the canvas side', () => {
    // 1020 units across a 1024 px box: the 10-character name is 70 px wide at
    // the 14 px label font, so its block spans 985..1055 and crosses the right
    // edge whichever side of the node it sits on.
    const clipped = paintFrameInBox(
      [HOST_NODE],
      [],
      [{ x: 1020, y: 100 }],
      IDENTITY_FRAME,
      BOX_HEIGHT_PX,
    );
    expect(
      clipped.context.texts.filter((text) => text.text === HOST_NODE.label),
      'no label is painted across the side',
    ).toEqual([]);

    // The same node on a frame with no measured transform is unbounded, which
    // is what the canvas before its first fit amounts to: the label is drawn.
    const unbounded = paintFrameInBox(
      [HOST_NODE],
      [],
      [{ x: 1020, y: 100 }],
      null,
      BOX_HEIGHT_PX,
    );
    expect(
      unbounded.context.texts.some((text) => text.text === HOST_NODE.label),
      'the unbounded frame paints the label',
    ).toBe(true);
  });
});
