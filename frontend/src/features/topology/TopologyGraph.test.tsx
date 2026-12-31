/**
 * Behavioural tests for the topology graph's wrapper and its label placement
 * planner (AAP 0.6.2, 0.6.5, 0.7.5, 0.14.2).
 *
 * The canvas is `react-force-graph-2d`'s to paint and jsdom has neither a
 * layout engine nor a real 2d context, so the renderer is replaced by a stub
 * that records the props the component hands it. What is asserted here is the
 * frame the component owns around it: one `role="img"` wrapper whose accessible
 * label states the snapshot's counts, a height taken from the spacing scale
 * rather than written as a bare length — 560px when the page passes none, and
 * the page's own height when it passes one — and an explicit message instead of
 * an empty force graph when the snapshot has no nodes (AAP 0.7.5).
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
import { act, render } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';

import type { TopologyLink, TopologyNode, TopologyNodeKind } from '../../api/types';
import { graphPalette, spacePx } from '../../theme';
import { TopologyGraph, planLabelPlacements } from './TopologyGraph';
import type { LabelLayout, LabelPlacement } from './TopologyGraph';

/** One node as the renderer hands it to a click handler: the component's own copy, with coordinates. */
interface LaidOutNode {
  id: string;
  x?: number;
  y?: number;
}

/** The props the component hands the renderer, narrowed to the node-click callback these cases drive. */
interface CapturedGraphProps {
  onNodeClick?: (node: LaidOutNode) => void;
}

/**
 * The props the stub renderer received. Declared with `vi.hoisted` because a
 * `vi.mock` factory runs before the module's own imports, so the stub cannot
 * close over a plain module constant.
 */
const captured = vi.hoisted((): { props: unknown } => ({ props: null }));

/**
 * Replaces the canvas renderer: jsdom has no 2d context, and the real library
 * cannot deliver a synthetic node click. The component keeps a handle on the
 * renderer to re-apply the current zoom after a selection change, so the stub
 * forwards a ref whose two methods are the no-op equivalents of the library's.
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

/** The props the last render handed the stub renderer. */
function capturedGraphProps(): CapturedGraphProps {
  if (captured.props === null) {
    throw new Error('TopologyGraph rendered no react-force-graph-2d node');
  }
  return captured.props as CapturedGraphProps;
}

/**
 * The default wrapper height, derived from the spacing scale exactly as the
 * component derives it (AAP 0.6.5).
 */
const DEFAULT_HEIGHT_PX = spacePx[8] * 8 + spacePx[7];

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
 * table: omitted falls back to the default token-derived height, a positive
 * value is honoured, and a non-positive value (the panel has not been measured
 * yet, or a caller passes 0) falls back to the default rather than collapsing
 * the canvas.
 */
const HEIGHT_CASES: readonly HeightCase[] = [
  {
    name: 'no height prop: the wrapper takes the spacing-scale default',
    height: undefined,
    expectedBlockSize: `${DEFAULT_HEIGHT_PX}px`,
  },
  {
    name: 'a positive height: the wrapper takes the height the page asked for',
    height: 400,
    expectedBlockSize: '400px',
  },
  {
    name: 'a zero height: the wrapper falls back to the default',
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

/** One planner input: a node of `kind` at (x, y) in graph units, `NODE_RADIUS` wide, with its two lines. */
function labelLayout(
  id: string,
  kind: TopologyNodeKind,
  name: string,
  x: number,
  y: number,
  ports: string | null,
): LabelLayout {
  return { id, kind, x, y, radius: NODE_RADIUS, name, ports };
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
  readonly expected: readonly (readonly [string, LabelPlacement | null])[];
}

/**
 * All six placement situations, written as inputs to the one planner:
 *
 * - (a) nodes far enough apart that no block reaches another;
 * - (b) two hosts whose name lines overlap, the lower-ranked one pushed to just
 *   below the higher-ranked block plus the clearance;
 * - (c) a selected external leaf that outranks a host which otherwise wins;
 * - (d) the port line withheld below `MIN_PORT_LABEL_ZOOM` and kept at it;
 * - (e) a label a stack pushes past the displacement budget, left undrawn;
 * - (f) a name that fits where its port line would collide with the node below.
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
      ['host-a', { shiftPx: 0, showPorts: true }],
      ['host-b', { shiftPx: 0, showPorts: true }],
    ],
  },
  {
    name: '(b) overlapping name lines: the lower-ranked label drops one full block below the other',
    labels: [
      labelLayout('host-a', 'host', 'sim-host-a', 100, 100, '8080'),
      labelLayout('host-b', 'host', 'sim-host-b', 120, 100, '9090'),
    ],
    scale: 1,
    selectedId: null,
    expected: [
      ['host-a', { shiftPx: 0, showPorts: true }],
      // host-a's name and port lines plus the clearance below them.
      ['host-b', { shiftPx: NAME_LINE_PX + PORT_LINE_PX + LABEL_CLEARANCE_PX, showPorts: true }],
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
      ['external-1', { shiftPx: 0, showPorts: false }],
      ['host-a', { shiftPx: NAME_LINE_PX + LABEL_CLEARANCE_PX, showPorts: true }],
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
      ['host-a', { shiftPx: 0, showPorts: true }],
      [
        'external-1',
        { shiftPx: NAME_LINE_PX + PORT_LINE_PX + LABEL_CLEARANCE_PX, showPorts: false },
      ],
    ],
  },
  {
    name: '(d) below the port-label zoom the port line is dropped and the name kept',
    labels: [labelLayout('host-a', 'host', 'sim-host-a', 100, 100, '8080')],
    scale: MIN_PORT_LABEL_ZOOM - 0.2,
    selectedId: null,
    expected: [['host-a', { shiftPx: 0, showPorts: false }]],
  },
  {
    name: '(d) at the port-label zoom the port line is still offered',
    labels: [labelLayout('host-a', 'host', 'sim-host-a', 100, 100, '8080')],
    scale: MIN_PORT_LABEL_ZOOM,
    selectedId: null,
    expected: [['host-a', { shiftPx: 0, showPorts: true }]],
  },
  {
    // host-a and host-b stack from y=100; host-c's anchor at y=99 would have to
    // drop 71.16 px, past the budget of two blocks (70.16 px).
    name: '(e) a label a stack pushes past the shift budget is left undrawn',
    labels: [
      labelLayout('host-a', 'host', 'sim-host-a', 100, 100, '8080'),
      labelLayout('host-b', 'host', 'sim-host-b', 100, 100, '8080'),
      labelLayout('host-c', 'host', 'sim-host-c', 100, 99, '8080'),
    ],
    scale: 1,
    selectedId: null,
    expected: [
      ['host-a', { shiftPx: 0, showPorts: true }],
      ['host-b', { shiftPx: NAME_LINE_PX + PORT_LINE_PX + LABEL_CLEARANCE_PX, showPorts: true }],
      ['host-c', null],
    ],
  },
  {
    // host-b's name-only block ends 7.2 px above host-a's — 3.2 px more than the
    // clearance — while its port line would put the block's bottom 7.08 px
    // inside host-a's block, so the name fits untouched and the port line does not.
    name: '(f) a name that fits where its port line does not: the port line is dropped, the name stays put',
    labels: [
      labelLayout('host-a', 'host', 'sim-host-a', 100, 200, null),
      labelLayout('host-b', 'host', 'sim-host-b', 100, 176, '8080'),
    ],
    scale: 1,
    selectedId: null,
    expected: [
      ['host-a', { shiftPx: 0, showPorts: false }],
      ['host-b', { shiftPx: 0, showPorts: false }],
    ],
  },
];

describe('planLabelPlacements', () => {
  it.each(PLACEMENT_CASES)('$name', ({ labels, scale, selectedId, expected }) => {
    const placements = planLabelPlacements(labels, measureHalfEm, scale, selectedId);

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
      if (placement.shiftPx === 0) {
        expect(actual.shiftPx, `${id} stays at its natural anchor`).toBe(0);
      } else {
        expect(actual.shiftPx, `${id} shift`).toBeCloseTo(placement.shiftPx, 9);
      }
      expect(actual.showPorts, `${id} port line`).toBe(placement.showPorts);
    }
  });
});
