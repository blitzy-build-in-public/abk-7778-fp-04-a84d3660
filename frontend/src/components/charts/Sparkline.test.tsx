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
 * - A series is plotted against its own extent, so a constant reading draws
 *   through the vertical middle of the box instead of against its top edge,
 *   and a varying one spreads across the box instead of being squashed toward
 *   zero.
 * - Fewer than two usable samples say `no data` instead of drawing an empty
 *   axis (plan 0.7.5), as inline muted text inside the same named image every
 *   trend cell renders — with the state appended to its name — whose box is
 *   the chart's own height, so a trend cell never grows to fit a panel.
 *
 * Recharts 3.11 sizes a `ResponsiveContainer` from the element's `clientWidth`
 * / `clientHeight`, which `src/test/setup.ts` answers with one fixed 1024x512
 * box for every element, so the chart lays out in jsdom. Every fixture is a
 * constant: no wall clock, no network, no state shared between cases (plan
 * 0.14.2).
 */
import { describe, expect, it } from 'vitest';

import type { SeriesPoint } from '../../api/types';
import { colors, fontSizes, lineHeight, spacePx } from '../../theme';
import { renderWithProviders } from '../../test/render';
import { Sparkline } from './Sparkline';
import type { SparklineProps, SparklineTone } from './Sparkline';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** Accessible name the hosts table gives one row's trend, as the fixtures set it. */
const ROW_LABEL = 'CPU last hour for host-a';

/** Accessible name of the no-data cell: the row's name, an em dash, and its state. */
const NO_DATA_NAME = `${ROW_LABEL} \u2014 no data`;

/** Height of the default box, which the path coordinates below are measured against. */
const BOX_HEIGHT = spacePx[5];

/** Three samples thirty seconds apart: enough for a trend, and it varies. */
const TREND: SeriesPoint[] = [
  ['2026-05-04T10:00:00.000Z', 41],
  ['2026-05-04T10:00:30.000Z', 44.5],
  ['2026-05-04T10:01:00.000Z', 39],
];

/** A host reporting the same reading every time, as a quiet host does. */
const CONSTANT_TREND: SeriesPoint[] = [
  ['2026-05-04T10:00:00.000Z', 42],
  ['2026-05-04T10:00:30.000Z', 42],
  ['2026-05-04T10:01:00.000Z', 42],
];

/** A host reporting nothing but zero, where the flat domain has no scale to pad by. */
const ZERO_TREND: SeriesPoint[] = [
  ['2026-05-04T10:00:00.000Z', 0],
  ['2026-05-04T10:00:30.000Z', 0],
  ['2026-05-04T10:01:00.000Z', 0],
];

/**
 * One y-domain case: where the drawn path's coordinates must sit inside the
 * box, as fractions of its height from the top edge. A flat series holds the
 * single middle value; a varying one reaches both edges.
 */
interface DomainCase {
  readonly name: string;
  readonly data: SeriesPoint[];
  readonly top: number;
  readonly bottom: number;
}

const DOMAIN_CASES: readonly DomainCase[] = [
  { name: 'a constant series', data: CONSTANT_TREND, top: 0.5, bottom: 0.5 },
  { name: 'a constant zero series', data: ZERO_TREND, top: 0.5, bottom: 0.5 },
  { name: 'a varying series', data: TREND, top: 0, bottom: 1 },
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

/**
 * The y coordinates the plotted line is drawn through, in drawing order. The
 * line's `d` attribute is a run of `M` and `C` commands whose coordinate pairs
 * are written `x,y`, so scanning the pairs yields every point and control point
 * without pinning the exact path string Recharts emits.
 */
function curveYCoordinates(container: HTMLElement): number[] {
  const d = container.querySelector('.recharts-line-curve')?.getAttribute('d');
  if (d === null || d === undefined || d === '') {
    throw new Error('the sparkline drew no line path');
  }
  return Array.from(d.matchAll(/(-?\d+(?:\.\d+)?),(-?\d+(?:\.\d+)?)/g), (pair) =>
    Number(pair[2]),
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
 * Y domain
 * ========================================================================== */

describe('Sparkline y domain', () => {
  it.each(DOMAIN_CASES)(
    'maps the series\' own extent onto the box for $name',
    ({ data, top, bottom }) => {
      const { container, getByRole } = renderSparkline({ data });

      const ys = curveYCoordinates(container);
      expect(ys.length).toBeGreaterThan(0);
      // Every point the line is drawn through stays inside the extent, and the
      // extreme points reach both of its bounds: a flat series is a line across
      // the vertical middle of the box (12 of 24) rather than against the top
      // edge, and a varying one uses the whole box instead of being squashed
      // toward zero by Recharts' implicit `[0, 'auto']` domain.
      for (const y of ys) {
        expect(y).toBeGreaterThanOrEqual(BOX_HEIGHT * top - 0.01);
        expect(y).toBeLessThanOrEqual(BOX_HEIGHT * bottom + 0.01);
      }
      expect(Math.min(...ys)).toBeCloseTo(BOX_HEIGHT * top, 2);
      expect(Math.max(...ys)).toBeCloseTo(BOX_HEIGHT * bottom, 2);
      // The hidden axis that carries the domain draws nothing: the cell is
      // still one named image with no visible axis inside it (plan 0.6.2).
      expect(getByRole('img', { name: ROW_LABEL })).toBeInTheDocument();
      expect(container.querySelector('.recharts-cartesian-axis')).toBeNull();
    },
  );
});

/* ============================================================================
 * No data
 * ========================================================================== */

describe('Sparkline no data state', () => {
  it.each(UNDRAWABLE_CASES)(
    'says no data inline for $name instead of drawing an axis',
    ({ data }) => {
      const { container, getByRole, getByText, queryByRole } = renderSparkline({ data });

      // The cell is the same named image a drawn trend is, with its state
      // spelled into the name; the plain name a drawn trend claims is not used.
      const surface = getByRole('img', { name: NO_DATA_NAME });
      expect(queryByRole('img', { name: ROW_LABEL })).toBeNull();
      expect(container.querySelector('.recharts-surface')).toBeNull();
      // `role="img"` makes descendants presentational, so the note claims no
      // live-region role of its own.
      expect(queryByRole('status')).toBeNull();

      const note = getByText('no data');
      expect(note.textContent).toBe('no data');
      // Muted body text at the smallest type step on the tight leading: one
      // line of row-height text rather than a padded panel (plans 0.6.3, 0.6.5).
      expect(note.style.color).toBe(rgbOf(colors.textMuted));
      expect(note.style.fontSize).toBe(fontSizes.xs);
      expect(note.style.lineHeight).toBe(String(lineHeight.tight));
      // One line: the note cannot wrap, so it stays inside the 24 px box and
      // its min-content width widens the Trend column instead of splitting the
      // two words over two line boxes (plan 0.6.5).
      expect(note.style.whiteSpace).toBe('nowrap');
      // The box is the chart's own height, so an empty trend cell keeps its
      // row's height instead of stretching the table (plan 0.6.5).
      expect(surface.style.blockSize).toBe('24px');
    },
  );
});
