/**
 * Behavioural tests for the topology graph's wrapper (AAP 0.6.2, 0.6.5, 0.7.5,
 * 0.14.2).
 *
 * The canvas is `react-force-graph-2d`'s to paint and jsdom has neither a
 * layout engine nor a real 2d context, so what is asserted here is the frame
 * the component owns around it: one `role="img"` wrapper whose accessible label
 * states the snapshot's counts, a height taken from the spacing scale rather
 * than written as a bare length — 560px when the page passes none, and the
 * page's own height when it passes one — and an explicit message instead of an
 * empty force graph when the snapshot has no nodes (AAP 0.7.5).
 */
import { render } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';

import type { TopologyLink, TopologyNode } from '../../api/types';
import { spacePx } from '../../theme';
import { TopologyGraph } from './TopologyGraph';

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
