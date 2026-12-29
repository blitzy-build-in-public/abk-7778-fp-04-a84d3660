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
import { render } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';

import type { TopologyLink, TopologyNode } from '../../api/types';
import { spacePx } from '../../theme';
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
const captured = vi.hoisted((): { props: unknown } => ({ props: null }));

/**
 * Replaces the canvas renderer. The component keeps a handle on it to re-apply
 * the current zoom after a selection change, so the stub forwards a ref whose
 * two methods are the no-op equivalents of the library's.
 */
vi.mock('react-force-graph-2d', async () => {
  const { forwardRef, useImperativeHandle } = await import('react');
  const Stub = forwardRef<unknown, Record<string, unknown>>(function Stub(props, ref) {
    useImperativeHandle(ref, () => ({ zoom: () => 1, zoomToFit: () => undefined }), []);
    captured.props = props;
    return null;
  });
  return { default: Stub };
});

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
 * The positions are fixed per node id so two nodes of one frame are far enough
 * apart in screen px that the label planner leaves both at their natural
 * anchor; a node's own geometry is then the only thing under test.
 */
function paintFrame(
  nodes: readonly TopologyNode[],
  links: readonly TopologyLink[],
  selectedId: string | null,
  scale: number,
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
    node.y = index * 60;
  }
  const context = new RecordingContext();
  const canvasContext = context as unknown as CanvasRenderingContext2D;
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
});
