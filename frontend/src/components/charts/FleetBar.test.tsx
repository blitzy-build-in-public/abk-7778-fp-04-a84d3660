/**
 * Behavioural tests for the per-host comparison bars (plans 0.6.2, 0.6.5, 0.7.5,
 * 0.9.2, 0.14.2).
 *
 * The fleet overview draws three read-only `FleetBar` charts for its top CPU,
 * memory and disk consumers (no `onBarClick`) and a clickable one elsewhere, so
 * the contracts pinned here are:
 *
 * - The `<figure>` always carries `role="img"` and its accessible name, built
 *   from the bars, the unit and the row count, whether or not the caller
 *   supplies `onBarClick` — a read-only chart is named exactly as a clickable
 *   one (plans 0.6.5, 0.9.2). The name format is the component's own; the
 *   expectations below spell it out from the inputs each case passes rather
 *   than reading it back from the component.
 * - Recharts' accessibility layer is off, because the `<figure>` already names
 *   the chart: the chart's own SVG is neither a `role="application"` landmark
 *   nor a tab stop (plans 0.6.5, 0.9.2).
 * - `onBarClick` is progressive enhancement for the click handler only: a
 *   clicked bar hands over its row when the caller supplies the callback, and
 *   a read-only chart renders the same chart with no handler to run.
 * - Loading and empty windows say so through `StateMessage` and draw no chart
 *   at all (plans 0.6.4, 0.7.5); a chart with nothing to compare never renders
 *   an empty axis.
 *
 * Recharts 3.11 sizes a `ResponsiveContainer` from the element's
 * `clientWidth` / `clientHeight`, which `src/test/setup.ts` answers with one
 * fixed 1024x512 box for every element, so the chart lays out in jsdom. Every
 * fixture is a constant: no wall clock, no network, no state shared between
 * cases (plan 0.14.2).
 */
import { fireEvent } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';

import { renderWithProviders } from '../../test/render';
import { FleetBar } from './FleetBar';
import type { FleetBarProps, FleetBarRow, FleetBarSpec } from './FleetBar';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

const CPU_LABEL = 'CPU %';
const MEMORY_LABEL = 'Memory %';

/** Two hosts the fleet overview would chart side by side. */
const WEB_01: FleetBarRow = { label: 'web-01', cpu: 42, mem: 61 };
const WEB_02: FleetBarRow = { label: 'web-02', cpu: 71, mem: 38 };

const TWO_ROWS: FleetBarRow[] = [WEB_01, WEB_02];

/** One bar spec keyed `cpu`, so it also resolves to `chartColors.cpu`. */
const CPU_BAR: FleetBarSpec = { key: 'cpu', label: CPU_LABEL };

/** A second bar spec keyed `mem`, the shape of a two-bar comparison. */
const MEMORY_BAR: FleetBarSpec = { key: 'mem', label: MEMORY_LABEL };

/**
 * The accessible name `FleetBar` gives a comparison, in its own format:
 * `bar chart: <bar labels> (<unit>) across <N> rows`, with the unit block
 * omitted when the caller gives none. Built here from the fixtures above so a
 * change to the wording has to be a deliberate change to these expectations.
 */
const TWO_ROW_CPU_NAME = `bar chart: ${CPU_LABEL} (%) across ${TWO_ROWS.length} rows`;

/** The same format with both bars named in bar-spec order. */
const TWO_ROW_TWO_BAR_NAME = `bar chart: ${CPU_LABEL}, ${MEMORY_LABEL} (%) across ${TWO_ROWS.length} rows`;

/* ============================================================================
 * DOM helpers
 * ========================================================================== */

/** Every bar Recharts drew: one rectangle group per row per bar. */
function barRectangles(container: HTMLElement): Element[] {
  return Array.from(container.querySelectorAll('.recharts-bar-rectangle'));
}

/** Renders the chart over the two fixture rows with the defaults a case does not override. */
function renderBar(overrides: Partial<FleetBarProps> = {}) {
  return renderWithProviders(
    <FleetBar data={TWO_ROWS} bars={[CPU_BAR]} unit="%" {...overrides} />,
  );
}

/* ============================================================================
 * Accessible name
 * ========================================================================== */

describe('FleetBar accessible name', () => {
  it('names a read-only comparison chart for assistive technology', () => {
    const { container, getByRole } = renderBar();

    const chart = getByRole('img', { name: TWO_ROW_CPU_NAME });
    expect(chart.tagName).toBe('FIGURE');
    expect(chart).toHaveAccessibleName(TWO_ROW_CPU_NAME);
    expect(barRectangles(container)).toHaveLength(TWO_ROWS.length);
  });

  it('gives a clickable chart the identical role and accessible name', () => {
    const readOnly = renderBar();
    const readOnlyLabel = readOnly.getByRole('img', { name: TWO_ROW_CPU_NAME }).getAttribute(
      'aria-label',
    );
    readOnly.unmount();

    const { getByRole } = renderBar({ onBarClick: vi.fn() });
    const clickable = getByRole('img', { name: TWO_ROW_CPU_NAME });

    expect(clickable.tagName).toBe('FIGURE');
    expect(clickable.getAttribute('aria-label')).toBe(readOnlyLabel);
  });

  it('names both bars and the row count of a two-bar chart', () => {
    const { getByRole } = renderBar({ bars: [CPU_BAR, MEMORY_BAR] });

    expect(getByRole('img', { name: TWO_ROW_TWO_BAR_NAME })).toBeInTheDocument();
  });
});

/* ============================================================================
 * Chart accessibility layer
 * ========================================================================== */

describe('FleetBar chart accessibility layer', () => {
  it('leaves the figure as the only named chart surface: no application svg and no chart tab stop', () => {
    const { container, getByRole } = renderBar();

    // The figure still carries the accessible name, and Recharts' own
    // accessibility layer stays off, so the chart's SVG is neither a
    // `role="application"` landmark nor a focusable stop of its own (plans
    // 0.6.5, 0.9.2).
    expect(getByRole('img', { name: TWO_ROW_CPU_NAME }).tagName).toBe('FIGURE');
    expect(container.querySelector('svg[role="application"]')).toBeNull();
    expect(container.querySelector('[role="application"]')).toBeNull();
    expect(container.querySelector('svg[tabindex]')).toBeNull();
  });
});

/* ============================================================================
 * Bar click path
 * ========================================================================== */

describe('FleetBar bar clicks', () => {
  it('calls onBarClick with the clicked row only when the caller supplies one', () => {
    const onBarClick = vi.fn();
    const clickable = renderBar({ onBarClick });

    const [clickableBar] = barRectangles(clickable.container);
    expect(clickableBar).toBeDefined();
    if (clickableBar !== undefined) {
      fireEvent.click(clickableBar);
    }
    expect(onBarClick).toHaveBeenCalledTimes(1);
    expect(onBarClick).toHaveBeenCalledWith(WEB_01);
    clickable.unmount();

    // Read-only chart: the same bars render and a click has no handler to run.
    const readOnly = renderBar();
    const [readOnlyBar] = barRectangles(readOnly.container);
    expect(readOnlyBar).toBeDefined();
    if (readOnlyBar !== undefined) {
      expect(() => fireEvent.click(readOnlyBar)).not.toThrow();
    }
    expect(barRectangles(readOnly.container)).toHaveLength(TWO_ROWS.length);
    expect(onBarClick).toHaveBeenCalledTimes(1);
  });
});

/* ============================================================================
 * Loading and empty states
 * ========================================================================== */

/** One state in which there is nothing to chart, and the sentence it shows. */
interface StateCase {
  readonly name: string;
  readonly props: Partial<FleetBarProps>;
  readonly message: string;
  readonly busy: boolean;
}

const STATE_CASES: readonly StateCase[] = [
  { name: 'loading', props: { loading: true }, message: 'Loading…', busy: true },
  { name: 'an empty window', props: { data: [] }, message: 'no data in this window', busy: false },
  { name: 'no bar specs', props: { bars: [] }, message: 'no data in this window', busy: false },
];

describe('FleetBar states without a chart', () => {
  it.each(STATE_CASES)(
    'says $name through StateMessage and draws no chart',
    ({ props, message, busy }) => {
      const { container, getByRole, getByText, queryByRole } = renderBar(props);

      expect(getByText(message)).toBeInTheDocument();
      const status = getByRole('status');
      if (busy) {
        expect(status).toHaveAttribute('aria-busy', 'true');
      } else {
        expect(status).not.toHaveAttribute('aria-busy');
      }
      expect(queryByRole('img')).toBeNull();
      expect(container.querySelector('figure')).toBeNull();
      expect(container.querySelector('svg')).toBeNull();
      expect(barRectangles(container)).toHaveLength(0);
    },
  );
});
