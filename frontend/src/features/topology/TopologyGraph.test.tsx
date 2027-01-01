/**
 * Behavioural tests for the topology graph's wrapper and its label placement
 * planner (AAP 0.6.2, 0.6.5, 0.7.5, 0.14.2).
 *
 * The canvas is `react-force-graph-2d`'s to paint and jsdom has neither a
 * layout engine nor a real 2d context, so the renderer is replaced by a stub
 * that records the props the component hands it. What is asserted here is the
 * frame the component owns around it: one `role="img"` wrapper whose accessible
 * label states the snapshot's counts, a height taken from the spacing scale
 * rather than written as a bare length — three tenths of the viewport height in
 * whole spacing steps when the page passes none, capped by the measured width,
 * and the page's own height when it passes one — and an explicit message
 * instead of an empty force graph when the snapshot has no nodes (AAP 0.7.5).
 *
 * The recorded props also carry the node-click handler. The real library cannot
 * deliver a synthetic node click in jsdom, so the cases below invoke the
 * captured `onNodeClick` directly and assert that the component reports the
 * snapshot's own node object through `onSelect` once for a node the snapshot
 * holds, and not at all for an id the snapshot does not hold (AAP 0.10.2 row 8
 * — "node click opens the host").
 *
 * Label placement is asserted through `planLabelPlacements`, the pure planner
 * the frame's `onRenderFramePre` pass feeds. Labels keep a constant on-screen
 * size, so where the force layout parks two nodes closer than the sum of their
 * label half-widths their name lines collide and one node's port line lands
 * under a neighbour's name. The planner takes its text measurement as an
 * argument — there is no 2d context to measure with here — so the cases below
 * supply a deterministic one and assert each shift as arithmetic on the
 * palette's line sizes.
 */
import { act, fireEvent, render, screen, within } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import type { TopologyLink, TopologyNode, TopologyNodeKind } from '../../api/types';
import { graphPalette, radii, spacePx } from '../../theme';
import { TopologyGraph, planLabelPlacements } from './TopologyGraph';
import type { LabelBounds, LabelLayout, LabelPlacement } from './TopologyGraph';

/** One node as the renderer hands it to a click handler: the component's own copy, with coordinates. */
interface LaidOutNode {
  id: string;
  x?: number;
  y?: number;
}

/** The props the component hands the renderer, narrowed to the data and callbacks these cases drive. */
interface CapturedGraphProps {
  graphData?: { nodes?: LaidOutNode[] };
  onNodeClick?: (node: LaidOutNode) => void;
}

/** One imperative call the component made on the renderer's handle. */
interface RecordedCall {
  readonly method: 'zoom' | 'zoomToFit' | 'centerAt';
  readonly args: readonly unknown[];
}

/**
 * The props the stub renderer received, and every imperative call made on its
 * handle. Declared with `vi.hoisted` because a `vi.mock` factory runs before the
 * module's own imports, so the stub cannot close over a plain module constant.
 */
const captured = vi.hoisted((): { props: unknown; calls: RecordedCall[]; camera: Camera } => ({
  props: null,
  calls: [],
  camera: { zoom: 1, centre: { x: 0, y: 0 } },
}));

/**
 * The camera the stub renderer's handle exposes: `zoom` multiplies and reads,
 * `centerAt` pans and reads, `zoomToFit` records the framing request. The real
 * library's camera is the same shape, so the component's calls are recorded as
 * the operator's view would have moved.
 */
interface Camera {
  zoom: number;
  centre: { x: number; y: number };
}

/**
 * Replaces the canvas renderer: jsdom has no 2d context, and the real library
 * cannot deliver a synthetic node click. The component keeps a handle on the
 * renderer to re-apply the current zoom after a selection change and to frame,
 * pan and zoom the view from the keyboard, so the stub forwards a ref whose
 * methods record what they were asked to do.
 */
vi.mock('react-force-graph-2d', async () => {
  const { forwardRef, useImperativeHandle } = await import('react');
  const Stub = forwardRef<unknown, Record<string, unknown>>(function Stub(props, ref) {
    useImperativeHandle(
      ref,
      () => {
        const handle = {
          zoom: (next?: number, durationMs?: number) => {
            captured.calls.push({ method: 'zoom', args: [next, durationMs] });
            if (typeof next === 'number') {
              captured.camera.zoom = next;
            }
            return captured.camera.zoom;
          },
          zoomToFit: (durationMs?: number, padding?: number) => {
            captured.calls.push({ method: 'zoomToFit', args: [durationMs, padding] });
            return undefined;
          },
          centerAt: (x?: number, y?: number, durationMs?: number) => {
            captured.calls.push({ method: 'centerAt', args: [x, y, durationMs] });
            if (typeof x === 'number' && typeof y === 'number') {
              captured.camera.centre = { x, y };
            }
            return { ...captured.camera.centre };
          },
        };
        return handle;
      },
      [],
    );
    captured.props = props;
    return null;
  });
  return { default: Stub };
});

/** Calls the component made on the renderer's handle since the last reset. */
function recordedCalls(method: RecordedCall['method']): readonly RecordedCall[] {
  return captured.calls.filter((call) => call.method === method);
}

/** Forgets the handle calls and camera state the previous case left, so each case starts at rest. */
function resetGraphHandle(): void {
  captured.calls.length = 0;
  captured.camera.zoom = 1;
  captured.camera.centre = { x: 0, y: 0 };
}

afterEach(() => {
  resetGraphHandle();
});

/** The props the last render handed the stub renderer. */
function capturedGraphProps(): CapturedGraphProps {
  if (captured.props === null) {
    throw new Error('TopologyGraph rendered no react-force-graph-2d node');
  }
  return captured.props as CapturedGraphProps;
}

/**
 * The wrapper height the component derives from a viewport height, restated
 * here from the same spacing-scale arithmetic: three tenths of the viewport in
 * whole 64 px steps between three and eight (AAP 0.6.5).
 */
function defaultHeightForViewport(innerHeight: number): number {
  const steps = Math.round((innerHeight * 0.3) / spacePx[8]);
  return Math.min(8, Math.max(3, steps)) * spacePx[8];
}

/** jsdom reports a 768 px tall window, so the omitted-prop default derives 256 px. */
const DEFAULT_HEIGHT_PX = defaultHeightForViewport(window.innerHeight);

/** A host node as the page hands it in. */
const HOST_NODE: TopologyNode = {
  id: 'host-a',
  kind: 'host',
  label: 'sim-host-a',
  status: 'up',
  ports: [8080],
  stale: false,
};

/** The external leaf the host connected to, so the label carries both node counts. */
const EXTERNAL_NODE: TopologyNode = {
  id: 'external-1',
  kind: 'external',
  label: '203.0.113.7',
  status: null,
  ports: [],
  stale: false,
};

/** The snapshot's one edge, between the host and the external leaf. */
const LINK: TopologyLink = {
  source: HOST_NODE.id,
  target: EXTERNAL_NODE.id,
  ports: [443],
  established_count: 2,
};

const NODES: TopologyNode[] = [HOST_NODE, EXTERNAL_NODE];
const LINKS: TopologyLink[] = [LINK];

/** One `height` prop under test and the wrapper height it must resolve to. */
interface HeightCase {
  readonly name: string;
  /** The prop as the page passes it; `undefined` means the page passes none. */
  readonly height: number | undefined;
  readonly expectedBlockSize: string;
}

/**
 * `height` is the only layout input the wrapper takes, so its cases are one
 * table: omitted falls back to the viewport-derived token height, a positive
 * value is honoured, and a non-positive value (the panel has not been measured
 * yet, or a caller passes 0) falls back to the default rather than collapsing
 * the canvas.
 */
const HEIGHT_CASES: readonly HeightCase[] = [
  {
    name: 'no height prop: the wrapper takes the viewport-derived spacing-scale default',
    height: undefined,
    expectedBlockSize: `${DEFAULT_HEIGHT_PX}px`,
  },
  {
    name: 'a positive height: the wrapper takes the height the page asked for',
    height: 400,
    expectedBlockSize: '400px',
  },
  {
    name: 'a zero height: the wrapper falls back to the viewport-derived default',
    height: 0,
    expectedBlockSize: `${DEFAULT_HEIGHT_PX}px`,
  },
];

/** Renders a populated graph and returns the `role="img"` wrapper the component owns. */
function renderGraphWrapper(height?: number): HTMLElement {
  const { container } = render(
    <TopologyGraph
      nodes={NODES}
      links={LINKS}
      onSelect={vi.fn()}
      {...(height === undefined ? {} : { height })}
    />,
  );
  const wrapper = container.querySelector<HTMLElement>('[role="img"]');
  if (wrapper === null) {
    throw new Error('TopologyGraph rendered no role="img" wrapper');
  }
  return wrapper;
}

/**
 * Replaces the test setup's 1024x512 ResizeObserver stub with one that reports
 * a canvas `width` px across, so a narrow-canvas case measures its own box. The
 * returned function restores the observer the setup installed.
 */
function stubCanvasWidth(width: number): () => void {
  const original = globalThis.ResizeObserver;
  class FixedWidthResizeObserver implements ResizeObserver {
    private readonly callback: ResizeObserverCallback;
    private readonly observed = new Set<Element>();
    constructor(callback: ResizeObserverCallback) {
      this.callback = callback;
    }
    observe(target: Element): void {
      this.observed.add(target);
      const entry = {
        target,
        contentRect: { width, height: 512, top: 0, left: 0, bottom: 512, right: width },
      } as unknown as ResizeObserverEntry;
      this.callback([entry], this);
    }
    unobserve(target: Element): void {
      this.observed.delete(target);
    }
    disconnect(): void {
      this.observed.clear();
    }
  }
  globalThis.ResizeObserver = FixedWidthResizeObserver;
  return () => {
    globalThis.ResizeObserver = original;
  };
}

/** The `rgb(...)` form jsdom's CSSOM stores a hex token as, derived from the token itself. */
function rgbOf(hex: string): string {
  const value = hex.replace('#', '');
  const red = Number.parseInt(value.slice(0, 2), 16);
  const green = Number.parseInt(value.slice(2, 4), 16);
  const blue = Number.parseInt(value.slice(4, 6), 16);
  return `rgb(${red}, ${green}, ${blue})`;
}

describe('TopologyGraph wrapper', () => {
  it('announces the snapshot counts through its img role', () => {
    const wrapper = renderGraphWrapper();

    expect(wrapper.getAttribute('aria-label')).toBe(
      'Topology graph: 1 host, 1 external endpoint, 1 connection',
    );
  });

  it.each(HEIGHT_CASES)('$name', ({ height, expectedBlockSize }) => {
    const wrapper = renderGraphWrapper(height);

    expect(wrapper.style.blockSize, `blockSize for height ${String(height)}`).toBe(
      expectedBlockSize,
    );
  });

  it('says the snapshot is empty instead of laying out an empty graph when given no nodes', () => {
    const { container } = render(<TopologyGraph nodes={[]} links={[]} onSelect={vi.fn()} />);

    expect(container.textContent).toBe('No topology in this snapshot.');
    expect(container.querySelector('[role="status"]')).not.toBeNull();
    expect(container.querySelector('[role="img"]')).toBeNull();
  });

  it('re-derives the box height when the viewport height changes', () => {
    // 1080 px tall: three tenths is 324 px, five 64 px steps rounded down, 320 px.
    const innerHeight = vi.spyOn(window, 'innerHeight', 'get').mockReturnValue(1080);
    try {
      const wrapper = renderGraphWrapper();
      expect(wrapper.style.blockSize).toBe(`${spacePx[8] * 5}px`);

      // 900 px tall: 270 px, four steps, 256 px — the table stays above the fold.
      innerHeight.mockReturnValue(900);
      act(() => {
        window.dispatchEvent(new Event('resize'));
      });
      expect(wrapper.style.blockSize).toBe(`${spacePx[8] * 4}px`);
    } finally {
      innerHeight.mockRestore();
    }
  });

  /**
   * A canvas narrower than the viewport-derived height caps the box: the cap is
   * whole 64 px steps of the measured width, floored at three steps so a very
   * narrow box still has room to draw.
   */
  const NARROW_WIDTH_CASES: readonly { readonly width: number; readonly expectedPx: number }[] = [
    { width: 256, expectedPx: spacePx[8] * 4 },
    { width: 128, expectedPx: spacePx[8] * 3 },
  ];

  it.each(NARROW_WIDTH_CASES)(
    'caps a $width px wide canvas at $expectedPx px however tall the viewport is',
    ({ width, expectedPx }) => {
      const restoreObserver = stubCanvasWidth(width);
      const innerHeight = vi.spyOn(window, 'innerHeight', 'get').mockReturnValue(1080);
      try {
        const wrapper = renderGraphWrapper();
        expect(wrapper.style.blockSize).toBe(`${expectedPx}px`);
      } finally {
        restoreObserver();
        innerHeight.mockRestore();
      }
    },
  );
});

/* ============================================================================
 * Legend, fit control and focusable wrapper (finding vis-F44)
 * ========================================================================== */

/**
 * The legend entries the canvas's fills imply, in order, with the shape each
 * swatch draws: a dot for a host, a square for an external leaf. The fills are
 * the palette the canvas paints with, so a swatch cannot drift from its node.
 */
const LEGEND_SWATCHES: readonly {
  readonly label: string;
  readonly fill: string;
  readonly square: boolean;
}[] = [
  { label: 'Host up', fill: graphPalette.hostUp, square: false },
  { label: 'Host degraded', fill: graphPalette.hostDegraded, square: false },
  { label: 'Host down', fill: graphPalette.hostDown, square: false },
  { label: 'Host unknown or pending', fill: graphPalette.hostUnknown, square: false },
  { label: 'External endpoint', fill: graphPalette.external, square: true },
];

/** The framing duration the component fits the graph with, restated from its private constant. */
const FIT_DURATION_MS = 250;

describe('TopologyGraph legend, fit control and wrapper', () => {
  it('wraps the canvas in one focusable application element described by the keyboard help', () => {
    const { container } = render(<TopologyGraph nodes={NODES} links={LINKS} onSelect={vi.fn()} />);
    const wrapper = container.querySelector<HTMLElement>('[role="application"]');
    if (wrapper === null) {
      throw new Error('TopologyGraph rendered no role="application" wrapper');
    }

    expect(wrapper.getAttribute('tabindex')).toBe('0');
    expect(wrapper.getAttribute('aria-label')).toBe(
      'Topology graph: 1 host, 1 external endpoint, 1 connection',
    );
    const helpId = wrapper.getAttribute('aria-describedby') ?? '';
    const help = document.getElementById(helpId);
    if (help === null) {
      throw new Error('the wrapper describes itself by an id that is not in the document');
    }
    expect(help.textContent).toContain('Keyboard: arrow keys move between nodes');
    expect(help.textContent).toContain('Home fits the view');

    // The canvas keeps its own img role and rounded box inside the wrapper.
    const canvasBox = within(wrapper).getByRole('img');
    expect(canvasBox.style.borderRadius).toBe(radii.md);
    expect(canvasBox.style.overflow).toBe('hidden');
  });

  it('names every node fill, its shape and what the radii encode in the legend', () => {
    const { container } = render(<TopologyGraph nodes={NODES} links={LINKS} onSelect={vi.fn()} />);
    const legend = screen.getByRole('list', { name: 'Graph legend' });
    const items = within(legend).getAllByRole('listitem');

    expect(items).toHaveLength(LEGEND_SWATCHES.length);
    for (const [index, swatch] of LEGEND_SWATCHES.entries()) {
      const item = items[index];
      if (item === undefined) {
        throw new Error(`the legend has no entry ${String(index)}`);
      }
      expect(item.textContent, `legend entry ${String(index)}`).toBe(swatch.label);
      const marker = item.querySelector<HTMLElement>('span[aria-hidden="true"]');
      if (marker === null) {
        throw new Error(`legend entry "${swatch.label}" has no hidden swatch`);
      }
      expect(marker.style.backgroundColor, `swatch fill of ${swatch.label}`).toBe(
        rgbOf(swatch.fill),
      );
      expect(marker.style.borderRadius, `swatch shape of ${swatch.label}`).toBe(
        swatch.square ? '0px' : radii.lg,
      );
    }

    expect(container.textContent).toContain('Node size grows with the number of connections');
    expect(container.textContent).toContain('dimmed inside a dashed ring');
  });

  /**
   * The fit padding scales with the canvas's shorter side, an eighth of it
   * clamped between one 12 px step and the 64 px cap. Each case names the box
   * it measures — a 192 px short canvas beside a 256 px one, a 320 px one beside
   * the narrow 279 px width — because the shorter side is the one the fit is
   * limited by and therefore the one the padding has to leave room on.
   */
  const FIT_PADDING_CASES: readonly {
    readonly label: string;
    readonly width: number;
    readonly viewportHeight: number;
    readonly heightPx: number;
    readonly paddingPx: number;
  }[] = [
    // 375 px layout: 279 px wide, 256 px tall — the height is the shorter side, so 32.
    {
      label: 'narrow at the default height',
      width: 279,
      viewportHeight: 812,
      heightPx: 256,
      paddingPx: 32,
    },
    // A short window puts 192 px under the 279 px width, an eighth is 24.
    { label: 'narrow and short', width: 279, viewportHeight: 600, heightPx: 192, paddingPx: 24 },
    // 1280x900 layout: 1024 px wide by 256 px tall, so the height decides: 32.
    {
      label: 'wide at the default height',
      width: 1024,
      viewportHeight: 900,
      heightPx: 256,
      paddingPx: 32,
    },
    // A short window under a wide canvas leaves 192 px the shorter side: 24.
    { label: 'wide and short', width: 1024, viewportHeight: 600, heightPx: 192, paddingPx: 24 },
    // A tall viewport puts the 320 px height under the width, an eighth is 40.
    {
      label: 'wide and tall',
      width: 1024,
      viewportHeight: 1080,
      heightPx: 320,
      paddingPx: 40,
    },
  ];

  it.each(FIT_PADDING_CASES)(
    'frames the graph at $paddingPx px padding for a $width px canvas, $label',
    ({ width, viewportHeight, heightPx, paddingPx }) => {
      const restoreObserver = stubCanvasWidth(width);
      const innerHeight = vi.spyOn(window, 'innerHeight', 'get').mockReturnValue(viewportHeight);
      try {
        const { container } = render(<TopologyGraph nodes={NODES} links={LINKS} onSelect={vi.fn()} />);
        const canvasBox = container.querySelector<HTMLElement>('[role="img"]');
        expect(canvasBox?.style.blockSize, 'canvas box height').toBe(`${heightPx}px`);
        resetGraphHandle();

        fireEvent.click(screen.getByRole('button', { name: 'Fit to view' }));

        const framing = recordedCalls('zoomToFit');
        expect(framing).toHaveLength(1);
        expect(framing[0]?.args).toEqual([FIT_DURATION_MS, paddingPx]);
      } finally {
        restoreObserver();
        innerHeight.mockRestore();
      }
    },
  );
});

/* ============================================================================
 * Keyboard operation (finding vis-F36)
 * ========================================================================== */

/**
 * Three hosts laid out on the graph, so an arrow key has neighbours to choose
 * between: `host-b` lies east of `host-a`, `host-c` lies south of it, and
 * `host-c` is south-west of `host-b`.
 */
const KEYBOARD_NODES: readonly TopologyNode[] = [
  { id: 'host-a', kind: 'host', label: 'sim-host-a', status: 'up', ports: [8080], stale: false },
  { id: 'host-b', kind: 'host', label: 'sim-host-b', status: 'up', ports: [8080], stale: false },
  { id: 'host-c', kind: 'host', label: 'sim-host-c', status: 'up', ports: [8080], stale: false },
];

/** Where the force layout parks each keyboard node, in graph units. */
const KEYBOARD_POSITIONS: Readonly<Record<string, { readonly x: number; readonly y: number }>> = {
  'host-a': { x: 0, y: 0 },
  'host-b': { x: 100, y: 0 },
  'host-c': { x: 0, y: 60 },
};

/** The camera animation each keyboard step asks for, restated from the component. */
const KEY_DURATION_MS = 200;
/** One zoom key press multiplies the scale by 1.25, and the keys clamp to 0.05..20. */
const ZOOM_STEP = 1.25;
const ZOOM_MIN = 0.05;
const ZOOM_MAX = 20;

/** Places the laid-out nodes where the force engine would have left them. */
function layOutNodes(positions: typeof KEYBOARD_POSITIONS): void {
  for (const node of capturedGraphProps().graphData?.nodes ?? []) {
    const position = positions[node.id];
    if (position !== undefined) {
      node.x = position.x;
      node.y = position.y;
    }
  }
}

/** The `role="application"` wrapper keys are pressed on. */
function applicationWrapper(container: HTMLElement): HTMLElement {
  const wrapper = container.querySelector<HTMLElement>('[role="application"]');
  if (wrapper === null) {
    throw new Error('TopologyGraph rendered no role="application" wrapper');
  }
  return wrapper;
}

/** Camera centre moves driven by the keyboard, ignoring the read that precedes a pan. */
function centreMoves(): readonly (readonly unknown[])[] {
  return recordedCalls('centerAt')
    .filter((call) => call.args[0] !== undefined)
    .map((call) => call.args);
}

/** Zoom steps driven by the keyboard, ignoring the repaint effect's re-applied zoom. */
function zoomSteps(): readonly (readonly unknown[])[] {
  return recordedCalls('zoom')
    .filter((call) => call.args[1] !== undefined)
    .map((call) => call.args);
}

describe('TopologyGraph keyboard operation', () => {
  it('moves the cursor to the nearest node in an arrow direction and opens it with Enter', () => {
    const onSelect = vi.fn<(node: TopologyNode) => void>();
    const { container } = render(
      <TopologyGraph nodes={[...KEYBOARD_NODES]} links={[]} onSelect={onSelect} />,
    );
    layOutNodes(KEYBOARD_POSITIONS);
    const wrapper = applicationWrapper(container);
    act(() => {
      wrapper.focus();
    });
    resetGraphHandle();

    // The cursor starts on the first host, host-a; host-b is the only node east.
    fireEvent.keyDown(wrapper, { key: 'ArrowRight' });
    expect(centreMoves(), 'camera centred on host-b').toEqual([[100, 0, KEY_DURATION_MS]]);

    // From host-b the only node south is host-c, off-axis to the west but in
    // range — which proves the cursor moved to host-b on the first key.
    fireEvent.keyDown(wrapper, { key: 'ArrowDown' });
    expect(centreMoves(), 'camera centred on host-c').toEqual([
      [100, 0, KEY_DURATION_MS],
      [0, 60, KEY_DURATION_MS],
    ]);

    // Enter opens the cursor's node through the page's own `onSelect` path.
    fireEvent.keyDown(wrapper, { key: 'Enter' });
    expect(onSelect).toHaveBeenCalledTimes(1);
    expect(onSelect.mock.calls[0]?.[0]).toBe(KEYBOARD_NODES[2]);

    // Space does the same for the node the cursor is on.
    fireEvent.keyDown(wrapper, { key: ' ' });
    expect(onSelect).toHaveBeenCalledTimes(2);
    expect(onSelect.mock.calls[1]?.[0]).toBe(KEYBOARD_NODES[2]);
  });

  it('pans the camera one spacing step when no node lies in the pressed direction', () => {
    const { container } = render(<TopologyGraph nodes={NODES} links={LINKS} onSelect={vi.fn()} />);
    // host-a is the only host and the cursor starts on it; external-1 sits
    // south-east, so nothing lies west of host-a.
    layOutNodes({ [HOST_NODE.id]: { x: 0, y: 0 }, [EXTERNAL_NODE.id]: { x: 100, y: 100 } });
    const wrapper = applicationWrapper(container);
    resetGraphHandle();

    fireEvent.keyDown(wrapper, { key: 'ArrowLeft' });
    // 64 screen px at zoom 1 is 64 graph units.
    expect(centreMoves(), 'pan at 1:1').toEqual([[-spacePx[8], 0, KEY_DURATION_MS]]);

    // At zoom 2 the same 64 screen px is 32 graph units, so the pan keeps its
    // on-screen distance.
    captured.camera.zoom = 2;
    captured.camera.centre = { x: 10, y: 20 };
    fireEvent.keyDown(wrapper, { key: 'ArrowUp' });
    expect(centreMoves(), 'pan at zoom 2').toEqual([
      [-spacePx[8], 0, KEY_DURATION_MS],
      [10, 20 - spacePx[8] / 2, KEY_DURATION_MS],
    ]);
  });

  it('zooms in and out by one step with + and - and clamps the scale', () => {
    const { container } = render(<TopologyGraph nodes={NODES} links={LINKS} onSelect={vi.fn()} />);
    const wrapper = applicationWrapper(container);
    resetGraphHandle();

    fireEvent.keyDown(wrapper, { key: '+' });
    fireEvent.keyDown(wrapper, { key: '-' });
    fireEvent.keyDown(wrapper, { key: '=' });
    fireEvent.keyDown(wrapper, { key: '_' });
    expect(zoomSteps(), 'zoom steps from 1:1').toEqual([
      [ZOOM_STEP, KEY_DURATION_MS],
      [1, KEY_DURATION_MS],
      [ZOOM_STEP, KEY_DURATION_MS],
      [1, KEY_DURATION_MS],
    ]);

    // A held + key cannot run the zoom past the ceiling, and - cannot shrink
    // the map past the floor.
    resetGraphHandle();
    captured.camera.zoom = ZOOM_MAX - 1;
    fireEvent.keyDown(wrapper, { key: '+' });
    captured.camera.zoom = ZOOM_MIN + 0.005;
    fireEvent.keyDown(wrapper, { key: '-' });
    expect(zoomSteps(), 'clamped zoom steps').toEqual([
      [ZOOM_MAX, KEY_DURATION_MS],
      [ZOOM_MIN, KEY_DURATION_MS],
    ]);
  });

  it.each(['Home', '0'])('fits the whole graph on %s with the canvas padding', (key) => {
    const { container } = render(<TopologyGraph nodes={NODES} links={LINKS} onSelect={vi.fn()} />);
    const wrapper = applicationWrapper(container);
    resetGraphHandle();

    fireEvent.keyDown(wrapper, { key });

    const framing = recordedCalls('zoomToFit');
    expect(framing).toHaveLength(1);
    // The setup's ResizeObserver reports a 1024 px wide canvas, but the
    // viewport-derived height is 256 px: the shorter side is the one the fit is
    // limited by, so its eighth — 32 px — is the padding.
    expect(framing[0]?.args).toEqual([FIT_DURATION_MS, DEFAULT_HEIGHT_PX / 8]);
  });

  it('prevents the page from scrolling on handled keys and leaves other keys alone', () => {
    const onSelect = vi.fn();
    const { container } = render(<TopologyGraph nodes={NODES} links={LINKS} onSelect={onSelect} />);
    layOutNodes({ [HOST_NODE.id]: { x: 0, y: 0 }, [EXTERNAL_NODE.id]: { x: 100, y: 100 } });
    const wrapper = applicationWrapper(container);
    resetGraphHandle();

    // `fireEvent` reports false when the key's default was prevented.
    expect(fireEvent.keyDown(wrapper, { key: 'ArrowRight' }), 'arrow key prevented').toBe(false);
    expect(fireEvent.keyDown(wrapper, { key: '+' }), 'zoom key prevented').toBe(false);
    expect(fireEvent.keyDown(wrapper, { key: 'Home' }), 'fit key prevented').toBe(false);
    expect(fireEvent.keyDown(wrapper, { key: 'Enter' }), 'select key prevented').toBe(false);

    // A key the graph does not own is left for the browser.
    resetGraphHandle();
    expect(fireEvent.keyDown(wrapper, { key: 'a' }), 'unrelated key not prevented').toBe(true);
    expect(centreMoves()).toEqual([]);
    expect(zoomSteps()).toEqual([]);
    expect(recordedCalls('zoomToFit')).toEqual([]);

    // A modified key belongs to the browser or the operating system.
    expect(
      fireEvent.keyDown(wrapper, { key: 'ArrowRight', ctrlKey: true }),
      'modified key not prevented',
    ).toBe(true);
    expect(
      fireEvent.keyDown(wrapper, { key: 'ArrowRight', metaKey: true }),
      'meta-modified key not prevented',
    ).toBe(true);
    expect(centreMoves()).toEqual([]);

    // A key pressed on a control inside the wrapper is that control's own: the
    // Fit to view button keeps its Enter and Space activation.
    const fitButton = screen.getByRole('button', { name: 'Fit to view' });
    resetGraphHandle();
    onSelect.mockClear();
    expect(fireEvent.keyDown(fitButton, { key: 'Enter' }), 'button Enter not prevented').toBe(true);
    expect(fireEvent.keyDown(fitButton, { key: ' ' }), 'button Space not prevented').toBe(true);
    expect(onSelect, 'a key on a control inside does not open a node').not.toHaveBeenCalled();
    expect(centreMoves()).toEqual([]);
  });
});

/* ============================================================================
 * Node selection
 * ========================================================================== */

describe('TopologyGraph selection', () => {
  it('reports the snapshot node the engine copied when a node is clicked', () => {
    const onSelect = vi.fn<(node: TopologyNode) => void>();
    render(<TopologyGraph nodes={NODES} links={LINKS} onSelect={onSelect} />);
    const { onNodeClick } = capturedGraphProps();
    if (onNodeClick === undefined) {
      throw new Error('TopologyGraph handed the renderer no node-click handler');
    }

    // The engine hands its own mutable, laid-out copy of the node. `onSelect`
    // must receive the snapshot's own object instead, so the page's selection
    // keys on the same node it holds (AAP 0.10.2 row 8).
    act(() => {
      onNodeClick({ id: HOST_NODE.id, x: 1, y: 2 });
    });

    expect(onSelect).toHaveBeenCalledTimes(1);
    expect(onSelect.mock.calls[0]?.[0]).toBe(HOST_NODE);
  });

  it('reports nothing for a clicked id the snapshot does not hold', () => {
    const onSelect = vi.fn<(node: TopologyNode) => void>();
    render(<TopologyGraph nodes={NODES} links={LINKS} onSelect={onSelect} />);
    const { onNodeClick } = capturedGraphProps();
    if (onNodeClick === undefined) {
      throw new Error('TopologyGraph handed the renderer no node-click handler');
    }

    act(() => {
      onNodeClick({ id: 'not-in-the-snapshot', x: 3, y: 4 });
    });

    expect(onSelect).not.toHaveBeenCalled();
  });
});

/* ============================================================================
 * Label placement
 * ========================================================================== */

/**
 * A host's unconnected radius in graph units — TopologyGraph's
 * `HOST_NODE_RADIUS` — so each case's anchor arithmetic is explicit.
 */
const NODE_RADIUS = 6;

/**
 * The line geometry the planner derives from the palette: `LABEL_LINE_HEIGHT`
 * and `PORT_LABEL_FONT_RATIO` are private to the component, so they are
 * restated here and the line heights computed from the same tokens rather than
 * copied from a number a previous run produced (AAP 0.6.5).
 */
const LABEL_LINE_HEIGHT = 1.2;
const PORT_LABEL_FONT_RATIO = 0.85;
const NAME_LINE_PX = graphPalette.labelFontSize * LABEL_LINE_HEIGHT;
const PORT_LINE_PX = graphPalette.labelFontSize * PORT_LABEL_FONT_RATIO * LABEL_LINE_HEIGHT;
/** One spacing step: the clearance the planner keeps between two label blocks. */
const LABEL_CLEARANCE_PX = spacePx[1];
/**
 * The component's private `LABEL_MAX_SHIFT_PX`: two label blocks, each a name
 * line, a port line and the clearance that follows it — the furthest the
 * planner may move a label block away from its natural anchor.
 */
const LABEL_MAX_SHIFT_PX = (NAME_LINE_PX + PORT_LINE_PX + LABEL_CLEARANCE_PX) * 2;
/** The component's private `MIN_PORT_LABEL_ZOOM`: at it the port line is still eligible. */
const MIN_PORT_LABEL_ZOOM = 0.7;

/**
 * Deterministic text metric: a glyph advances half the font size, so a string
 * is `characters × fontSizePx / 2` wide and every expected shift below is
 * arithmetic rather than a captured measurement.
 */
function measureHalfEm(text: string, fontSizePx: number): number {
  return (text.length * fontSizePx) / 2;
}

/**
 * One planner input: a node of `kind` at (x, y) in graph units, `NODE_RADIUS`
 * wide unless the node's own drawn `radius` is named, with its two lines.
 */
function labelLayout(
  id: string,
  kind: TopologyNodeKind,
  name: string,
  x: number,
  y: number,
  ports: string | null,
  radius: number = NODE_RADIUS,
): LabelLayout {
  return { id, kind, x, y, radius, name, ports };
}

/**
 * One planner case: the labels, zoom and selection the planner is called with,
 * and the placement it must return per node id. A `null` expectation asserts
 * that the node gets no entry at all — the frame leaves its label undrawn.
 */
interface PlacementCase {
  readonly name: string;
  readonly labels: readonly LabelLayout[];
  readonly scale: number;
  readonly selectedId: string | null;
  /** The canvas frame the planner may place inside; omitted means an unbounded frame. */
  readonly bounds?: LabelBounds;
  readonly expected: readonly (readonly [string, LabelPlacement | null])[];
}

/**
 * The placement situations, written as inputs to the one planner:
 *
 * - (a) nodes far enough apart that no block reaches another;
 * - (b) two hosts whose name lines overlap: the lower-ranked name drops one
 *   name line plus the clearance, and the first host's port line is then
 *   dropped because that room now belongs to the second host's name;
 * - (c) a selected external leaf that outranks a host which otherwise wins;
 * - (d) the port line withheld below `MIN_PORT_LABEL_ZOOM` and kept at it;
 * - (e) a stack of three names: every name keeps its own line and the port
 *   line goes only to the lowest one, where nothing sits under it;
 * - (f) a label whose below forms both cover the node below: it flips above
 *   with its port line;
 * - (g) a label blocked below by another node's shape alone flips above;
 * - (h) a label squeezed between two node shapes on both sides is left undrawn;
 * - (i) a label whose only free side would cross the canvas top is left undrawn,
 *   where the same layout unbounded flips above;
 * - (j) a label whose below forms run past the canvas bottom flips above instead;
 * - (k) a label whose block is wider than the frame at its side is left undrawn;
 * - (l) a fifth name in one stack runs past the shift budget and flips above;
 * - (m) a block that clips the empty corner of a host circle's bounding square
 *   is still placed, because the obstacle is the disc that is painted.
 */
const PLACEMENT_CASES: readonly PlacementCase[] = [
  {
    name: '(a) labels far apart keep their natural anchor and their port line',
    labels: [
      labelLayout('host-a', 'host', 'sim-host-a', 100, 100, '8080'),
      labelLayout('host-b', 'host', 'sim-host-b', 400, 100, '9090'),
    ],
    scale: 1,
    selectedId: null,
    expected: [
      ['host-a', { side: 'below', shiftPx: 0, showPorts: true }],
      ['host-b', { side: 'below', shiftPx: 0, showPorts: true }],
    ],
  },
  {
    name: '(b) overlapping name lines: the lower-ranked name drops one name line below, and the first keeps no port line',
    labels: [
      labelLayout('host-a', 'host', 'sim-host-a', 100, 100, '8080'),
      labelLayout('host-b', 'host', 'sim-host-b', 120, 100, '9090'),
    ],
    scale: 1,
    selectedId: null,
    expected: [
      // host-b's name needs the room directly under host-a's name, so host-a's
      // port line — the caption that would have gone there — is the one given up.
      ['host-a', { side: 'below', shiftPx: 0, showPorts: false }],
      ['host-b', { side: 'below', shiftPx: NAME_LINE_PX + LABEL_CLEARANCE_PX, showPorts: true }],
    ],
  },
  {
    name: '(c) the selected external leaf keeps its anchor over a host that would otherwise win',
    labels: [
      labelLayout('host-a', 'host', 'sim-host-a', 100, 100, '8080'),
      labelLayout('external-1', 'external', '203.0.113.7', 100, 100, null),
    ],
    scale: 1,
    selectedId: 'external-1',
    expected: [
      ['external-1', { side: 'below', shiftPx: 0, showPorts: false }],
      ['host-a', { side: 'below', shiftPx: NAME_LINE_PX + LABEL_CLEARANCE_PX, showPorts: true }],
    ],
  },
  {
    name: '(c) with nothing selected the host wins the same anchor instead',
    labels: [
      labelLayout('host-a', 'host', 'sim-host-a', 100, 100, '8080'),
      labelLayout('external-1', 'external', '203.0.113.7', 100, 100, null),
    ],
    scale: 1,
    selectedId: null,
    expected: [
      ['host-a', { side: 'below', shiftPx: 0, showPorts: false }],
      ['external-1', { side: 'below', shiftPx: NAME_LINE_PX + LABEL_CLEARANCE_PX, showPorts: false }],
    ],
  },
  {
    name: '(d) below the port-label zoom the port line is dropped and the name kept',
    labels: [labelLayout('host-a', 'host', 'sim-host-a', 100, 100, '8080')],
    scale: MIN_PORT_LABEL_ZOOM - 0.2,
    selectedId: null,
    expected: [['host-a', { side: 'below', shiftPx: 0, showPorts: false }]],
  },
  {
    name: '(d) at the port-label zoom the port line is still offered',
    labels: [labelLayout('host-a', 'host', 'sim-host-a', 100, 100, '8080')],
    scale: MIN_PORT_LABEL_ZOOM,
    selectedId: null,
    expected: [['host-a', { side: 'below', shiftPx: 0, showPorts: true }]],
  },
  {
    // Three hosts at the same point: the names stack one name line plus the
    // clearance apart, and only the lowest one has room for its port line,
    // because the room under the other two names belongs to the next name.
    name: '(e) a stack of three names keeps every name and gives the port line to the lowest one',
    labels: [
      labelLayout('host-a', 'host', 'sim-host-a', 100, 100, '8080'),
      labelLayout('host-b', 'host', 'sim-host-b', 100, 100, '8080'),
      labelLayout('host-c', 'host', 'sim-host-c', 100, 99, '8080'),
    ],
    scale: 1,
    selectedId: null,
    expected: [
      ['host-a', { side: 'below', shiftPx: 0, showPorts: false }],
      ['host-b', { side: 'below', shiftPx: NAME_LINE_PX + LABEL_CLEARANCE_PX, showPorts: false }],
      [
        'host-c',
        {
          // One unit higher than the other two, so its own anchor starts a
          // pixel higher and its displacement is a pixel more.
          side: 'below',
          shiftPx: (NAME_LINE_PX + LABEL_CLEARANCE_PX) * 2 + 1,
          showPorts: true,
        },
      ],
    ],
  },
  {
    // host-b's below anchor would put its block across host-a's shape (y 194 to
    // 206 for a six-unit radius at scale 1), whether or not the port line is
    // drawn, so the label goes above its node with the port line instead.
    name: '(f) a label whose below forms both cover the node below flips above with its port line',
    labels: [
      labelLayout('host-a', 'host', 'sim-host-a', 100, 200, null),
      labelLayout('host-b', 'host', 'sim-host-b', 100, 176, '8080'),
    ],
    scale: 1,
    selectedId: null,
    expected: [
      ['host-a', { side: 'below', shiftPx: 0, showPorts: false }],
      ['host-b', { side: 'above', shiftPx: 0, showPorts: true }],
    ],
  },
  {
    // host-a sits far enough below host-b that host-a's own label is clear, but
    // its shape blocks host-b's below anchor; nothing is above host-b.
    name: '(g) a label blocked below by another node shape alone flips above',
    labels: [
      labelLayout('host-a', 'host', 'sim-host-a', 100, 140, null),
      labelLayout('host-b', 'host', 'sim-host-b', 100, 100, '8080'),
    ],
    scale: 1,
    selectedId: null,
    expected: [
      ['host-a', { side: 'below', shiftPx: 0, showPorts: false }],
      ['host-b', { side: 'above', shiftPx: 0, showPorts: true }],
    ],
  },
  {
    // host-z sits between host-c's shape above it and host-b's shape below it:
    // no below or above form clears both, so its label is left undrawn while
    // the other two place normally.
    name: '(h) a label whose both sides are blocked by node shapes is left undrawn',
    labels: [
      labelLayout('host-b', 'host', 'sim-host-b', 100, 130, null),
      labelLayout('host-c', 'host', 'sim-host-c', 100, 70, null),
      labelLayout('host-z', 'host', 'sim-host-z', 100, 100, '8080'),
    ],
    scale: 1,
    selectedId: null,
    expected: [
      ['host-b', { side: 'below', shiftPx: 0, showPorts: false }],
      ['host-c', { side: 'above', shiftPx: 0, showPorts: false }],
      ['host-z', null],
    ],
  },
  {
    // The same sandwich as (g), but the canvas top sits at y=0 and host-a
    // starts 20 units down: the above block would begin above the edge, so that
    // form is rejected and the label is left undrawn instead of being clipped.
    name: '(i) a label whose only free side crosses the canvas top is left undrawn',
    labels: [
      labelLayout('host-a', 'host', 'sim-host-a', 100, 20, '8080'),
      labelLayout('host-b', 'host', 'sim-host-b', 100, 36, '8080'),
    ],
    scale: 1,
    selectedId: null,
    bounds: { left: 0, right: 400, top: 0, bottom: 200 },
    expected: [
      ['host-a', null],
      ['host-b', { side: 'below', shiftPx: 0, showPorts: true }],
    ],
  },
  {
    // A frame 120 px tall whose node sits at y=100: both below forms run past
    // the bottom edge, so the label flips above its node and stays inside.
    name: '(j) a label whose below forms run past the canvas bottom flips above',
    labels: [labelLayout('host-a', 'host', 'sim-host-a', 100, 100, '8080')],
    scale: 1,
    selectedId: null,
    bounds: { left: 0, right: 400, top: 0, bottom: 120 },
    expected: [['host-a', { side: 'above', shiftPx: 0, showPorts: true }]],
  },
  {
    // The frame ends at x=120 while the 70 px-wide block centred on x=100 spans
    // 65..135: no side of the node puts the block inside the frame.
    name: '(k) a label wider than the frame at its side is left undrawn',
    labels: [labelLayout('host-a', 'host', 'sim-host-a', 100, 100, '8080')],
    scale: 1,
    selectedId: null,
    bounds: { left: 0, right: 120, top: 0, bottom: 400 },
    expected: [['host-a', null]],
  },
  {
    // Five names at one point: the fifth would have to drop four name lines and
    // four clearances — 4 × (NAME_LINE_PX + LABEL_CLEARANCE_PX) = 83.2 px — past
    // the LABEL_MAX_SHIFT_PX budget of 70.16 px, so it flips above its node
    // instead, where nothing else is drawn.
    name: '(l) a fifth name in one stack runs past the shift budget and flips above',
    labels: [
      labelLayout('host-a', 'host', 'sim-host-a', 100, 100, '8080'),
      labelLayout('host-b', 'host', 'sim-host-b', 100, 100, '8080'),
      labelLayout('host-c', 'host', 'sim-host-c', 100, 100, '8080'),
      labelLayout('host-d', 'host', 'sim-host-d', 100, 100, '8080'),
      labelLayout('host-e', 'host', 'sim-host-e', 100, 100, '8080'),
    ],
    scale: 1,
    selectedId: null,
    expected: [
      ['host-a', { side: 'below', shiftPx: 0, showPorts: false }],
      ['host-b', { side: 'below', shiftPx: NAME_LINE_PX + LABEL_CLEARANCE_PX, showPorts: false }],
      [
        'host-c',
        { side: 'below', shiftPx: (NAME_LINE_PX + LABEL_CLEARANCE_PX) * 2, showPorts: false },
      ],
      [
        'host-d',
        { side: 'below', shiftPx: (NAME_LINE_PX + LABEL_CLEARANCE_PX) * 3, showPorts: true },
      ],
      ['host-e', { side: 'above', shiftPx: 0, showPorts: true }],
    ],
  },
  {
    // host-b's below block spans x 107.5..114.5 and its nearest point to host-a's
    // centre (100, 100) is (107.5, 108), 10.97 px away: outside the disc's radius
    // plus clearance (6 + 4), but inside the bounding square grown by the same
    // clearance. The disc is what is painted, so the block stays below rather
    // than being pushed above the node.
    name: '(m) a block clipping only the empty corner of a host circle keeps its below anchor',
    labels: [
      labelLayout('host-a', 'host', 'a', 100, 100, null),
      labelLayout('host-b', 'host', 'b', 111, 94, null),
    ],
    scale: 1,
    selectedId: null,
    expected: [
      ['host-a', { side: 'below', shiftPx: 0, showPorts: false }],
      ['host-b', { side: 'below', shiftPx: 0, showPorts: false }],
    ],
  },
];

describe('planLabelPlacements', () => {
  it.each(PLACEMENT_CASES)('$name', ({ labels, scale, selectedId, bounds, expected }) => {
    const placements = planLabelPlacements(labels, measureHalfEm, scale, selectedId, bounds ?? null);

    expect(placements.size, 'placed labels').toBe(
      expected.filter(([, placement]) => placement !== null).length,
    );
    for (const [id, placement] of expected) {
      const actual = placements.get(id);
      if (placement === null) {
        expect(actual, `${id} is left undrawn`).toBeUndefined();
        continue;
      }
      if (actual === undefined) {
        throw new Error(`expected a placement for ${id}, got none`);
      }
      expect(actual.side, `${id} side`).toBe(placement.side);
      if (placement.shiftPx === 0) {
        expect(actual.shiftPx, `${id} stays at its natural anchor`).toBe(0);
      } else {
        expect(actual.shiftPx, `${id} shift`).toBeCloseTo(placement.shiftPx, 9);
      }
      expect(actual.showPorts, `${id} port line`).toBe(placement.showPorts);
    }
  });

  /**
   * The geometry every placement must satisfy, restated from what the planner
   * is given: a placed label block is the width of its widest line and the
   * height of its lines, anchored a gap outside its own node shape on the side
   * it was placed, and displaced by `shiftPx` away from the node.
   */
  function placedBox(
    label: LabelLayout,
    placement: LabelPlacement,
    scale: number,
  ): { left: number; right: number; top: number; bottom: number } {
    const nameWidth = measureHalfEm(label.name, graphPalette.labelFontSize);
    const portWidth =
      placement.showPorts && label.ports !== null
        ? measureHalfEm(label.ports, graphPalette.labelFontSize * PORT_LABEL_FONT_RATIO)
        : 0;
    const width = Math.max(nameWidth, portWidth);
    const height = NAME_LINE_PX + (placement.showPorts ? PORT_LINE_PX : 0);
    const centreX = label.x * scale;
    const top =
      placement.side === 'below'
        ? (label.y + label.radius) * scale + spacePx[2] + placement.shiftPx
        : (label.y - label.radius) * scale - spacePx[2] - placement.shiftPx - height;
    return { left: centreX - width / 2, right: centreX + width / 2, top, bottom: top + height };
  }

  /** Whether two boxes touch once the planner's clearance around both is added. */
  function collide(
    first: { left: number; right: number; top: number; bottom: number },
    second: { left: number; right: number; top: number; bottom: number },
  ): boolean {
    return (
      first.left < second.right + LABEL_CLEARANCE_PX &&
      second.left < first.right + LABEL_CLEARANCE_PX &&
      first.top < second.bottom + LABEL_CLEARANCE_PX &&
      second.top < first.bottom + LABEL_CLEARANCE_PX
    );
  }

  /**
   * Whether `box` reaches the shape the planner keeps clear of around `label`:
   * the square an external leaf is drawn as, or the disc a host is drawn as —
   * a circle is reached when the point of the box nearest its centre lies
   * within the radius plus the clearance.
   */
  function reachesShape(
    box: { left: number; right: number; top: number; bottom: number },
    label: LabelLayout,
    scale: number,
  ): boolean {
    const centreX = label.x * scale;
    const centreY = label.y * scale;
    const radius = label.radius * scale;
    if (label.kind === 'external') {
      return collide(box, {
        left: centreX - radius,
        right: centreX + radius,
        top: centreY - radius,
        bottom: centreY + radius,
      });
    }
    const nearestX = Math.min(Math.max(centreX, box.left), box.right);
    const nearestY = Math.min(Math.max(centreY, box.top), box.bottom);
    const reach = radius + LABEL_CLEARANCE_PX;
    return (
      (nearestX - centreX) * (nearestX - centreX) + (nearestY - centreY) * (nearestY - centreY) <
      reach * reach
    );
  }

  it.each(PLACEMENT_CASES)(
    'never draws a label over a node shape or another label: $name',
    ({ labels, scale, selectedId, bounds }) => {
      const placements = planLabelPlacements(labels, measureHalfEm, scale, selectedId, bounds ?? null);
      const boxes: { id: string; box: ReturnType<typeof placedBox> }[] = [];
      for (const label of labels) {
        const placement = placements.get(label.id);
        if (placement === undefined) {
          continue;
        }
        const box = placedBox(label, placement, scale);
        if (bounds !== undefined) {
          // A block past the frame is clipped by the canvas edge, so a placed
          // block lies wholly inside the frame it was given.
          expect(box.left, `${label.id}'s block inside the left edge`).toBeGreaterThanOrEqual(
            bounds.left,
          );
          expect(box.right, `${label.id}'s block inside the right edge`).toBeLessThanOrEqual(
            bounds.right,
          );
          expect(box.top, `${label.id}'s block inside the top edge`).toBeGreaterThanOrEqual(
            bounds.top,
          );
          expect(box.bottom, `${label.id}'s block inside the bottom edge`).toBeLessThanOrEqual(
            bounds.bottom,
          );
        }
        for (const shape of labels) {
          expect(
            reachesShape(box, shape, scale),
            `${label.id}'s label box overlaps the shape of ${shape.id} at (${shape.x}, ${shape.y})`,
          ).toBe(false);
        }
        for (const placed of boxes) {
          expect(
            collide(box, placed.box),
            `${label.id}'s label box overlaps ${placed.id}'s label box`,
          ).toBe(false);
        }
        boxes.push({ id: label.id, box });
      }
    },
  );

  /**
   * The first paint of a snapshot has no laid-out positions yet, so every node
   * sits on the origin and every label stacks on one anchor. Six names is the
   * depth at which the sixth is pushed above the fifth, and clearing a blocker
   * by arithmetic can round the recomputed block one ulp back inside it — the
   * displacement that clears it then repeats unchanged for ever and the tab
   * stops responding. Every label must still be placed, and pass the same
   * geometry checks as the cases above.
   */
  it('places every name in a six-node stack on the origin without spinning on a blocker it cleared', () => {
    const labels = [
      'sim-host-a',
      'sim-host-b',
      'sim-host-c',
      'sim-host-d',
      'sim-host-e',
      'sim-host-f',
    ].map((name) => labelLayout(name, 'host', name, 0, 0, null));

    const placements = planLabelPlacements(labels, measureHalfEm, 1, null);

    expect(placements.size, 'every name is placed').toBe(labels.length);
    const boxes: { id: string; box: ReturnType<typeof placedBox> }[] = [];
    for (const label of labels) {
      const placement = placements.get(label.id);
      if (placement === undefined) {
        throw new Error(`expected a placement for ${label.id}, got none`);
      }
      const box = placedBox(label, placement, 1);
      for (const shape of labels) {
        expect(
          reachesShape(box, shape, 1),
          `${label.id}'s label box overlaps the shape of ${shape.id}`,
        ).toBe(false);
      }
      for (const placed of boxes) {
        expect(collide(box, placed.box), `${label.id}'s label box overlaps ${placed.id}'s`).toBe(
          false,
        );
      }
      boxes.push({ id: label.id, box });
    }
    // Four names stack below the origin, the fifth moves above it, and the sixth
    // lands past the fifth rather than back on it.
    expect(labels.map((label) => placements.get(label.id)?.side)).toEqual([
      'below',
      'below',
      'below',
      'below',
      'above',
      'above',
    ]);
    expect(placements.get('sim-host-f')?.shiftPx).toBeGreaterThan(
      NAME_LINE_PX + LABEL_CLEARANCE_PX,
    );
  });

  /**
   * The spin is not confined to a stack on one anchor. This is a captured
   * early layout of six fixture nodes — hosts at radius 6 and 8.4, external
   * leaves at radius 5 — in which the block for `qa-empty-host-4` above its
   * node lands an ulp inside the block it just cleared and recomputes the same
   * displacement: an arithmetic-only pass spins there for ever and the frame
   * never paints. Every returned placement must still clear every node shape
   * and every other placed block, inside the shift budget.
   */
  it('places a scattered layout with zero-link hosts without spinning on a cleared blocker', () => {
    const labels = [
      labelLayout(
        'qa-auth-failed-host-0',
        'host',
        'qa-auth-failed-host',
        -21.83668613433838,
        10.477825999259949,
        null,
        6,
      ),
      labelLayout(
        'edge-gateway-02-1',
        'host',
        'edge-gateway-02',
        -14.708483219146729,
        16.845252513885498,
        null,
        8.4,
      ),
      labelLayout(
        'web-01-2',
        'external',
        'web-01',
        -13.638115525245667,
        4.820566177368164,
        null,
        5,
      ),
      labelLayout(
        '172.22.0.6:8000-3',
        'host',
        '172.22.0.6:8000',
        -24.67909812927246,
        1.4972037076950073,
        null,
        6,
      ),
      labelLayout(
        'qa-empty-host-4',
        'host',
        'qa-empty-host',
        -17.403266429901123,
        1.8077319860458374,
        null,
        6,
      ),
      labelLayout(
        'edge-gateway-02-5',
        'external',
        'edge-gateway-02',
        11.563584208488464,
        20.908620357513428,
        null,
        5,
      ),
    ];

    const placements = planLabelPlacements(labels, measureHalfEm, 1, null);

    const boxes: { id: string; box: ReturnType<typeof placedBox> }[] = [];
    for (const label of labels) {
      const placement = placements.get(label.id);
      if (placement === undefined) {
        continue;
      }
      expect(
        placement.shiftPx,
        `${label.id}'s shift stays inside the budget`,
      ).toBeLessThanOrEqual(LABEL_MAX_SHIFT_PX);
      const box = placedBox(label, placement, 1);
      for (const shape of labels) {
        expect(
          reachesShape(box, shape, 1),
          `${label.id}'s label box overlaps the shape of ${shape.id}`,
        ).toBe(false);
      }
      for (const placed of boxes) {
        expect(collide(box, placed.box), `${label.id}'s label box overlaps ${placed.id}'s`).toBe(
          false,
        );
      }
      boxes.push({ id: label.id, box });
    }
    // The name whose placement the arithmetic-only pass spun on is still drawn
    // above its node, moved clear of the block that held it, and the leaf at
    // the far side of the layout still lands below its own node.
    expect(placements.get('qa-empty-host-4')?.side, 'the blocked name flips above its node').toBe(
      'above',
    );
    expect(placements.get('qa-empty-host-4')?.shiftPx ?? 0).toBeGreaterThan(0);
    expect(placements.get('edge-gateway-02-5')?.side, 'the leaf keeps its below anchor').toBe(
      'below',
    );
  });
});
