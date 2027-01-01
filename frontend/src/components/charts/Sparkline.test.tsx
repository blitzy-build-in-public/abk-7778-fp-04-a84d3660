/**
 * Behavioural tests for the host-row sparkline (plans 0.6.2, 0.6.5, 0.7.5,
 * 0.9.2, 0.14.2).
 *
 * The fleet hosts table draws one `Sparkline` per row to show that host's CPU
 * trend, so the contracts pinned here are:
 *
 * - A series of two or more usable samples draws one line, in the colour the
 *   row's tone names, inside a wrapper image named for the row; there is no
 *   axis, legend or tooltip to hover (plan 0.6.2).
 * - Recharts' accessibility layer is off, because the wrapper already names the
 *   chart: the sparkline's own SVG is neither a `role="application"` landmark
 *   nor a tab stop (plans 0.6.5, 0.9.2).
 * - Fewer than two usable samples say `no data` instead of drawing an empty
 *   axis (plan 0.7.5), as inline muted text inside a labelled group whose box
 *   is the chart's own height — a trend cell must not grow to fit a panel.
 *
 * Recharts 3.11 sizes a `ResponsiveContainer` from the element's `clientWidth`
 * / `clientHeight`, which `src/test/setup.ts` answers with one fixed 1024x512
 * box for every element, so the chart lays out in jsdom. Every fixture is a
 * constant: no wall clock, no network, no state shared between cases (plan
 * 0.14.2).
 */
import { describe, expect, it } from 'vitest';

import type { SeriesPoint } from '../../api/types';
import { colors, fontSizes, lineHeight } from '../../theme';
import { renderWithProviders } from '../../test/render';
import { Sparkline } from './Sparkline';
import type { SparklineProps, SparklineTone } from './Sparkline';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** Accessible name the hosts table gives one row's trend, as the fixtures set it. */
const ROW_LABEL = 'CPU last hour for host-a';

/** Three samples thirty seconds apart: enough for a trend. */
const TREND: SeriesPoint[] = [
  ['2026-05-04T10:00:00.000Z', 41],
  ['2026-05-04T10:00:30.000Z', 44.5],
  ['2026-05-04T10:01:00.000Z', 39],
];

/** Series a sparkline cannot draw: fewer than two usable samples. */
interface UndrawableCase {
  readonly name: string;
  readonly data: SeriesPoint[];
}

const UNDRAWABLE_CASES: readonly UndrawableCase[] = [
  { name: 'an empty series', data: [] },
  { name: 'a single-sample series', data: [['2026-05-04T10:00:00.000Z', 42]] },
  {
    name: 'a series whose only values are not finite',
    data: [
      ['2026-05-04T10:00:00.000Z', Number.NaN],
      ['2026-05-04T10:00:30.000Z', Number.NaN],
    ],
  },
];

/** Every tone a row can claim, with the theme token it draws in. */
const TONE_COLOURS: ReadonlyArray<{ readonly tone: SparklineTone; readonly colour: string }> = [
  { tone: 'up', colour: colors.success },
  { tone: 'warning', colour: colors.warning },
  { tone: 'critical', colour: colors.critical },
  { tone: 'neutral', colour: colors.textMuted },
];

/* ============================================================================
 * DOM helpers
 * ========================================================================== */

/**
 * A theme hex as jsdom stores it in `element.style`: the CSSOM normalises a
 * colour written in a style object to `rgb()`, so an inline style assertion
 * compares against this form rather than the token string itself.
 */
function rgbOf(hex: string): string {
  const value = hex.replace('#', '');
  const red = Number.parseInt(value.slice(0, 2), 16);
  const green = Number.parseInt(value.slice(2, 4), 16);
  const blue = Number.parseInt(value.slice(4, 6), 16);
  return `rgb(${red}, ${green}, ${blue})`;
}

/** Renders one row's sparkline over the trend with the defaults a case does not override. */
function renderSparkline(overrides: Partial<SparklineProps> = {}) {
  return renderWithProviders(
    <Sparkline data={TREND} tone="up" label={ROW_LABEL} {...overrides} />,
  );
}

/* ============================================================================
 * Trend
 * ========================================================================== */

describe('Sparkline trend', () => {
  it('draws one line in the row tone inside a named image, with no axes or tooltip', () => {
    const { container, getByRole } = renderSparkline();

    const surface = getByRole('img', { name: ROW_LABEL });
    expect(surface.tagName).toBe('DIV');

    const curve = container.querySelector('.recharts-line-curve');
    expect(curve).not.toBeNull();
    expect(curve?.getAttribute('stroke')).toBe(colors.success);
    expect(container.querySelector('.recharts-cartesian-axis')).toBeNull();
    expect(container.querySelector('.recharts-legend-wrapper')).toBeNull();
    expect(container.querySelector('.recharts-tooltip-wrapper')).toBeNull();
  });

  it.each(TONE_COLOURS)('strokes a $tone row in the $colour token', ({ tone, colour }) => {
    const { container } = renderSparkline({ tone });

    const curve = container.querySelector('.recharts-line-curve');
    expect(curve?.getAttribute('stroke')).toBe(colour);
  });

  it('keeps the named image as the only chart surface: no application svg and no chart tab stop', () => {
    const { container, getByRole } = renderSparkline();

    // Recharts defaults its accessibility layer on in 3.x, which would make the
    // sparkline's own SVG a focusable `role="application"` with no name of its
    // own inside the labelled wrapper above (plans 0.6.5, 0.9.2).
    expect(getByRole('img', { name: ROW_LABEL })).toBeInTheDocument();
    expect(container.querySelector('svg[role="application"]')).toBeNull();
    expect(container.querySelector('[role="application"]')).toBeNull();
    expect(container.querySelector('svg[tabindex]')).toBeNull();
  });
});

/* ============================================================================
 * No data
 * ========================================================================== */

describe('Sparkline no data state', () => {
  it.each(UNDRAWABLE_CASES)(
    'says no data inline for $name instead of drawing an axis',
    ({ data }) => {
      const { container, getByRole, queryByRole } = renderSparkline({ data });

      // The wrapper is a labelled group, so the note's own `role="status"` text
      // is not silenced the way a `role="img"` ancestor would silence it.
      const group = getByRole('group', { name: ROW_LABEL });
      expect(queryByRole('img')).toBeNull();
      expect(container.querySelector('.recharts-surface')).toBeNull();

      const note = getByRole('status');
      expect(note.textContent).toBe('no data');
      // Muted body text at the smallest type step on the tight leading: one
      // line of row-height text rather than a padded panel (plans 0.6.3, 0.6.5).
      expect(note.style.color).toBe(rgbOf(colors.textMuted));
      expect(note.style.fontSize).toBe(fontSizes.xs);
      expect(note.style.lineHeight).toBe(String(lineHeight.tight));
      // The box is the chart's own height, so an empty trend cell keeps its
      // row's height instead of stretching the table (plan 0.6.5).
      expect(group.style.blockSize).toBe('24px');
    },
  );
});
