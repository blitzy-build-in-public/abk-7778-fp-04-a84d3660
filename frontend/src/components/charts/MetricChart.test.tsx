/**
 * Behavioural tests for the threshold-aware metric time series (plans 0.6.2,
 * 0.6.4 gap 1, 0.6.5, 0.7.5, 0.14.2).
 *
 * The chart is where an operator reads a host's metric family against the rule
 * that pages, so the contracts every chart screen inherits are pinned here:
 *
 * - The threshold `ReferenceLine` is drawn only when the caller supplies a
 *   finite threshold. The rule a chart belongs to hands its own value over; a
 *   chart whose rule does not apply passes nothing and draws no line.
 * - Its label is the threshold formatted by `formatMetricValue` — the same
 *   formatter the axis ticks and the tooltip use — unless the caller names a
 *   label of their own, which is kept verbatim.
 * - A window holding nothing finite says `no data in this window` through
 *   `StateMessage` instead of drawing an empty axis, and a timestamp one
 *   series lacks stays a gap rather than becoming a zero (plans N3, 0.7.5).
 * - A silence wider than 1.5× the sampling cadence the series imply breaks
 *   every line: the pivot synthesises one all-null row inside it, never a
 *   straight segment across it, while caller-supplied rows are plotted as given
 *   (plans N3, 0.4.6).
 * - The x axis spans the window the caller asked for when it passes a usable
 *   one (plans N1, 0.7.5): a short series inside a long window leaves the rest
 *   of the window visibly empty, a sample outside the window is clipped at the
 *   plot edge rather than widening the axis, and a chart with no usable window
 *   keeps the data extent it has always drawn.
 * - The chart is one named `role="img"` and nothing inside it is a focusable
 *   `role="application"` without a name of its own (plan 0.6.5).
 * - A threshold label is drawn inside the plot band above its own line: a
 *   threshold near the axis floor never prints over the x-axis tick labels
 *   below the plot, and thresholds close enough to collide stack into distinct
 *   labels instead of overlapping each other (plan 0.6.4 gap 1, 0.7.5).
 *
 * Recharts 3.11 sizes a `ResponsiveContainer` from the element's `clientWidth`
 * and `clientHeight`, which `src/test/setup.ts` answers with one fixed 1024x512
 * box for every element, so the chart lays out in jsdom and each assertion
 * below reads the rendered SVG. Every expected colour comes from the `theme.ts`
 * token the component itself reads, never from a copied hex string (plan
 * 0.6.5), and every timestamp is a fixed constant: no wall clock, no network,
 * no state shared between cases (plan 0.14.2).
 */
import { describe, expect, it } from 'vitest';

import { renderWithProviders } from '../../test/render';
import { chart, chartColors, colors, spacePx } from '../../theme';
import { MetricChart, formatMetricValue, windowAxisTicks } from './MetricChart';
import type {
  MetricChartProps,
  MetricChartSeries,
  MetricChartThreshold,
  MetricChartWindow,
  MetricUnit,
} from './MetricChart';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** 2025-01-01T00:00:00Z, the first report instant of every window below. */
const T0 = 1_735_689_600_000;

/** The report cadence the plan sets (0.4.2), so consecutive samples are 30 s apart. */
const STEP_MS = 30_000;

const T1 = T0 + STEP_MS;
const T2 = T0 + 2 * STEP_MS;
const T3 = T0 + 3 * STEP_MS;

/** One hour in milliseconds, the step the window fixtures below are built from. */
const HOUR_MS = 3_600_000;

/** One day in milliseconds, the span the long window fixtures below are built from. */
const DAY_MS = 24 * HOUR_MS;

/** One four-sample series keyed `cpu`, so it resolves to `chartColors.cpu`. */
const CPU_SERIES: MetricChartSeries = {
  key: 'cpu',
  label: 'CPU',
  points: [
    [T0, 40],
    [T1, 52.5],
    [T2, 91.2],
    [T3, 44],
  ],
};

/**
 * A day-long window that opens an hour of empty time before the CPU series and
 * closes 23 hours after it: the shape a host that reported for 90 seconds
 * inside a "Last 24 hours" chart produces.
 */
const DAY_WINDOW: MetricChartWindow = { from: T0 - HOUR_MS, to: T0 + 23 * HOUR_MS };

/**
 * A two-hour series whose samples sit an hour either side of `T0`, so a chart
 * windowed to `[T0, T0 + 3h]` holds one sample before its start and one inside.
 */
const STRADDLING_CPU_SERIES: MetricChartSeries = {
  key: 'cpu',
  label: 'CPU',
  points: [
    [T0 - HOUR_MS, 10],
    [T0 + HOUR_MS, 20],
  ],
};

/**
 * A second series sampled only at the window's two edges: the two middle
 * timestamps are absent from it and must plot as gaps, never as zeros.
 */
const SPARSE_MEM_SERIES: MetricChartSeries = {
  key: 'mem',
  label: 'Memory',
  points: [
    [T0, 60],
    [T3, 65],
  ],
};

/** One finite sample: a single point cannot draw a segment of its own. */
const SINGLE_SAMPLE_SERIES: MetricChartSeries = {
  key: 'mem',
  label: 'Memory',
  points: [[T1, 55]],
};

/** A series with no samples at all. */
const EMPTY_CPU_SERIES: MetricChartSeries = { key: 'cpu', label: 'CPU', points: [] };

/**
 * A series whose key is the timestamp column's own name, carrying the same
 * samples as `CPU_SERIES`: its values must land in the row's `values`, never on
 * `t`, so the x axis keeps its timestamps.
 */
const TIMESTAMP_KEYED_SERIES: MetricChartSeries = {
  key: 't',
  label: 'Throughput',
  points: CPU_SERIES.points,
};

/**
 * A three-minute silence: six 30 s intervals, the hole a host leaves in its
 * series when its agent stops and later reports again (plan N3).
 */
const SILENCE_MS = 180_000;

/** A 30 s series that reports twice, falls silent for `silenceMs`, then reports twice more. */
function seriesWithSilence(silenceMs: number): MetricChartSeries {
  return {
    key: 'cpu',
    label: 'CPU',
    points: [
      [T0, 40],
      [T1, 52.5],
      [T2, 91.2],
      [T2 + silenceMs, 60],
      [T2 + silenceMs + STEP_MS, 48],
    ],
  };
}

/**
 * A 30 s series that reports for a minute, falls silent for three minutes and
 * then reports again: without a break the hole would be drawn as one straight
 * segment across the gap.
 */
const GAP_CPU_SERIES: MetricChartSeries = seriesWithSilence(SILENCE_MS);

/** A second 30 s series silent over the same three minutes as `GAP_CPU_SERIES`. */
const GAP_MEM_SERIES: MetricChartSeries = {
  key: 'mem',
  label: 'Memory',
  points: [
    [T0, 60],
    [T1, 62.5],
    [T2, 65],
    [T2 + SILENCE_MS, 66],
    [T2 + SILENCE_MS + STEP_MS, 64],
  ],
};

/**
 * The same silence a caller hands over already pivoted: one row per reported
 * timestamp and none inside the hole, which the chart must plot as given.
 */
const GAP_PRE_PIVOTED_ROWS: NonNullable<MetricChartProps['data']> = [
  { t: T0, values: { cpu: 40 } },
  { t: T1, values: { cpu: 52.5 } },
  { t: T2, values: { cpu: 91.2 } },
  { t: T2 + SILENCE_MS, values: { cpu: 60 } },
  { t: T2 + SILENCE_MS + STEP_MS, values: { cpu: 48 } },
];

/** Rows a caller has already pivoted, the shape the `data` prop takes. */
const PRE_PIVOTED_ROWS: NonNullable<MetricChartProps['data']> = [
  { t: T0, values: { cpu: 40 } },
  { t: T1, values: { cpu: 52.5 } },
];

/** The props a case leaves unset fall back to one four-sample CPU series in percent. */
const BASE_PROPS: Pick<MetricChartProps, 'unit' | 'series'> = { unit: '%', series: [CPU_SERIES] };

/* ============================================================================
 * DOM helpers
 * ========================================================================== */

/** Everything `container` holds for `selector`, as an array rather than a live list. */
function queryAll<T extends Element>(container: HTMLElement, selector: string): T[] {
  return Array.from(container.querySelectorAll<T>(selector));
}

/** The threshold lines drawn: Recharts renders one group per `ReferenceLine`. */
function referenceLines(container: HTMLElement): Element[] {
  return queryAll(container, '.recharts-reference-line');
}

/**
 * Every text element Recharts draws for a `ReferenceLine` label, in DOM order.
 * Recharts paints that label in its own layer rather than inside the
 * `recharts-reference-line` group, and axis ticks carry their own classes, so
 * `text.recharts-label` reads the threshold label and nothing else.
 */
function thresholdLabels(container: HTMLElement): string[] {
  return queryAll<SVGTextElement>(container, 'text.recharts-label').map(
    (label) => label.textContent ?? '',
  );
}

/** The legend entries: the series labels the chart was handed, in series order. */
function legendLabels(container: HTMLElement): string[] {
  return queryAll(container, '.recharts-legend-item-text').map((entry) => entry.textContent ?? '');
}

/** Every `circle` the plot draws: Recharts' dot layer is the only source of them. */
function dots(container: HTMLElement): SVGCircleElement[] {
  return queryAll<SVGCircleElement>(container, 'circle');
}

/** The one marker a single-sample series draws, or an error naming how many were found. */
function singleDot(container: HTMLElement): SVGCircleElement {
  const found = dots(container);
  const [dot] = found;
  if (found.length !== 1 || dot === undefined) {
    throw new Error(`expected exactly one dot, found ${String(found.length)}`);
  }
  return dot;
}

/** True when the chart drew a curve segment in `color` — the mark a multi-sample series leaves. */
function drawsCurveFor(container: HTMLElement, color: string): boolean {
  return queryAll<SVGPathElement>(
    container,
    'path.recharts-line-curve, path.recharts-area-curve',
  ).some(
    (curve) => curve.getAttribute('stroke') === color && (curve.getAttribute('d') ?? '') !== '',
  );
}

/**
 * The x-axis tick labels, in DOM order. Recharts 3.11 paints them as
 * `text.recharts-cartesian-axis-tick-value` inside
 * `g.recharts-xAxis-tick-labels`, outside the `g.recharts-xAxis` group.
 */
function xAxisTickLabels(container: HTMLElement): string[] {
  return queryAll<SVGTextElement>(
    container,
    'g.recharts-xAxis-tick-labels text.recharts-cartesian-axis-tick-value',
  ).map((label) => label.textContent ?? '');
}

/**
 * A numeric SVG attribute, or an error naming the value that was absent: a
 * geometry assertion reading `NaN` from a missing attribute would pass or fail
 * by accident.
 */
function numericAttribute(element: Element, name: string): number {
  const raw = element.getAttribute(name);
  const value = raw === null ? Number.NaN : Number(raw);
  if (!Number.isFinite(value)) {
    throw new Error(`expected a finite ${name} attribute, found ${String(raw)}`);
  }
  return value;
}

/**
 * The vertical centre of each threshold label, in DOM order: the label's `y`
 * attribute, which the label's `verticalAnchor="middle"` makes the centre of
 * the box it was placed in rather than the top of the text.
 */
function thresholdLabelCentres(container: HTMLElement): number[] {
  return queryAll<SVGTextElement>(container, 'text.recharts-label').map((label) =>
    numericAttribute(label, 'y'),
  );
}

/** The y each threshold `ReferenceLine` is actually drawn at, in DOM order. */
function thresholdLineYs(container: HTMLElement): number[] {
  return queryAll<SVGLineElement>(container, '.recharts-reference-line-line').map((line) =>
    numericAttribute(line, 'y1'),
  );
}

/**
 * The y of each x-axis tick label: the ticks are painted under the x axis, so
 * every one of them sits below the plot band a threshold label must stay in.
 */
function xAxisTickLabelYs(container: HTMLElement): number[] {
  return queryAll<SVGTextElement>(
    container,
    'g.recharts-xAxis-tick-labels text.recharts-cartesian-axis-tick-value',
  ).map((label) => numericAttribute(label, 'y'));
}

/** The breaks between consecutive values once sorted ascending. */
function sortedGaps(values: readonly number[]): number[] {
  const sorted = [...values].sort((left, right) => left - right);
  return sorted.slice(1).map((value, index) => value - (sorted[index] ?? value));
}

/**
 * Every x coordinate the path's `d` attribute names, in order. Recharts writes
 * the curve as SVG commands followed by `x,y` pairs, so a pair match reads the
 * coordinates without depending on which command precedes them.
 */
function pathXCoordinates(path: SVGPathElement): number[] {
  const d = path.getAttribute('d') ?? '';
  const coordinates: number[] = [];
  for (const match of d.matchAll(/(-?\d+(?:\.\d+)?),(-?\d+(?:\.\d+)?)/g)) {
    const x = match[1];
    if (x !== undefined) {
      coordinates.push(Number(x));
    }
  }
  return coordinates;
}

/**
 * Leftmost and rightmost x the curve of the series drawn in `color` reaches,
 * which is how a case reads where the x axis placed the plotted data.
 */
function curveXExtent(container: HTMLElement, color: string): [number, number] {
  const curve = queryAll<SVGPathElement>(
    container,
    'path.recharts-line-curve, path.recharts-area-curve',
  ).find((path) => path.getAttribute('stroke') === color);
  if (curve === undefined) {
    throw new Error(`expected a curve stroked in ${color}`);
  }
  const coordinates = pathXCoordinates(curve);
  const [first, second] = coordinates;
  if (first === undefined || second === undefined) {
    throw new Error('expected a curve with at least two drawn positions');
  }
  return [Math.min(...coordinates), Math.max(...coordinates)];
}

/** The curve path stroked in `color`, or an error naming the colour that was not found. */
function curveFor(container: HTMLElement, color: string): SVGPathElement {
  const curve = queryAll<SVGPathElement>(
    container,
    'path.recharts-line-curve, path.recharts-area-curve',
  ).find((path) => path.getAttribute('stroke') === color);
  if (curve === undefined) {
    throw new Error(`expected a curve stroked in ${color}`);
  }
  return curve;
}

/**
 * How many segments a curve's `d` attribute draws: every continuous run opens
 * with an `M` command, so two of them mean the line broke in between.
 */
function curveSegmentCount(path: SVGPathElement): number {
  const d = path.getAttribute('d') ?? '';
  return (d.match(/M/g) ?? []).length;
}

/** Renders the chart with the defaults a case does not override, through the shared harness. */
function renderChart(overrides: Partial<MetricChartProps> = {}) {
  return renderWithProviders(<MetricChart {...BASE_PROPS} {...overrides} />);
}

/* ============================================================================
 * Cases shared by more than one assertion
 * ========================================================================== */

/** One unit's threshold and the exact label the chart must draw for it. */
interface ThresholdLabelCase {
  readonly unit: MetricUnit;
  readonly threshold: number;
  readonly expected: string;
}

/**
 * The default threshold label reads in the same format as the y-axis ticks and
 * the tooltip: one decimal for a percentage, the binary scale for bytes and
 * rates (plan 0.4.2 units). The label is the threshold formatted in its unit,
 * never the raw number glued to the unit's spelling (`1024bytes`).
 */
const THRESHOLD_LABEL_CASES: readonly ThresholdLabelCase[] = [
  { unit: '%', threshold: 90, expected: '90.0%' },
  { unit: 'bytes', threshold: 1024, expected: '1.0 KiB' },
  { unit: 'B/s', threshold: 1_048_576, expected: '1.0 MiB/s' },
];

/** The two shapes a window with nothing finite arrives in. */
interface EmptyWindowCase {
  readonly name: string;
  readonly props: Partial<MetricChartProps>;
}

const EMPTY_WINDOW_CASES: readonly EmptyWindowCase[] = [
  { name: 'a series with no samples', props: { series: [EMPTY_CPU_SERIES] } },
  {
    name: 'a pre-pivoted row holding only a null value',
    props: { data: [{ t: T0, values: { cpu: null } }] },
  },
];

/** The two renderings a chart takes; a single-sample marker is required in both. */
interface MarkerMode {
  readonly name: string;
  readonly area: boolean;
}

const MARKER_MODES: readonly MarkerMode[] = [
  { name: 'line', area: false },
  { name: 'area', area: true },
];

/** A one-sample series beside a multi-sample one, in both row sources the chart accepts. */
interface MixedSeriesCase {
  readonly name: string;
  readonly data?: MetricChartProps['data'];
}

const MIXED_SERIES_CASES: readonly MixedSeriesCase[] = [
  { name: 'rows pivoted from the series points' },
  {
    name: 'pre-pivoted rows carrying a null where the single sample is absent',
    data: [
      { t: T0, values: { cpu: 40, mem: null } },
      { t: T1, values: { cpu: 52.5, mem: 55 } },
    ],
  },
];

/** A tick inside a window of a day or more: the date joins the time on the label. */
const DATE_TICK = /^\d{2} [A-Za-z]{3}, \d{2}:\d{2}$/;

/** A tick inside a window under an hour: seconds keep neighbouring labels distinct. */
const SECOND_TICK = /^\d{2}:\d{2}:\d{2}$/;

/** A window the chart cannot plot, so it keeps the data extent. */
interface UnusableWindowCase {
  readonly name: string;
  readonly bounds: MetricChartWindow;
}

const UNUSABLE_WINDOW_CASES: readonly UnusableWindowCase[] = [
  { name: 'a window that ends before it starts', bounds: { from: T3, to: T0 } },
  { name: 'a window of zero length', bounds: { from: T2, to: T2 } },
  { name: 'a window whose start does not parse', bounds: { from: 'not-a-timestamp', to: T3 } },
  { name: 'a window whose end is not finite', bounds: { from: T0, to: Number.POSITIVE_INFINITY } },
];

/* ============================================================================
 * MetricChart
 * ========================================================================== */

describe('MetricChart', () => {
  it('draws a supplied series as a line and names it in the legend', () => {
    const { container, getByRole } = renderChart({ title: 'CPU utilisation' });

    expect(getByRole('heading', { name: 'CPU utilisation' })).toBeInTheDocument();
    expect(legendLabels(container)).toEqual(['CPU']);
    expect(queryAll(container, '.recharts-line')).toHaveLength(1);
    expect(drawsCurveFor(container, chartColors.cpu)).toBe(true);
    expect(getByRole('img', { name: 'CPU utilisation — CPU metric chart' })).toBeInTheDocument();
  });

  it('draws a supplied series as a filled area in its theme colour when asked', () => {
    const { container } = renderChart({ area: true });

    expect(queryAll(container, '.recharts-area')).toHaveLength(1);
    expect(queryAll(container, '.recharts-line')).toHaveLength(0);
    expect(legendLabels(container)).toEqual(['CPU']);
    expect(drawsCurveFor(container, chartColors.cpu)).toBe(true);
  });

  it('draws no threshold line and no threshold label when no rule applies', () => {
    const { container } = renderChart();

    expect(referenceLines(container)).toHaveLength(0);
    expect(thresholdLabels(container)).toEqual([]);
  });

  it('draws one threshold line labelled with the threshold formatted in the unit', () => {
    const { container } = renderChart({ threshold: 90 });

    expect(referenceLines(container)).toHaveLength(1);
    expect(thresholdLabels(container)).toEqual(['90.0%']);
  });

  it('draws no threshold line for a threshold that is not finite', () => {
    const { container } = renderChart({ threshold: Number.NaN });

    expect(referenceLines(container)).toHaveLength(0);
    expect(thresholdLabels(container)).toEqual([]);
  });

  it.each(THRESHOLD_LABEL_CASES)(
    'labels a $unit threshold of $threshold "$expected", never the raw number beside the unit',
    ({ unit, threshold, expected }) => {
      const { container } = renderChart({ unit, threshold });

      expect(referenceLines(container)).toHaveLength(1);
      expect(thresholdLabels(container)).toEqual([expected]);
      expect(container.textContent).not.toContain(`${String(threshold)}${unit}`);
    },
  );

  it('keeps a caller-supplied thresholdLabel verbatim over the formatted default', () => {
    const { container } = renderChart({ threshold: 90, thresholdLabel: 'CPU rule' });

    expect(referenceLines(container)).toHaveLength(1);
    expect(thresholdLabels(container)).toEqual(['CPU rule']);
    expect(container.textContent).not.toContain('90.0%');
  });

  it('draws one line per finite thresholds entry, labelled from each entry', () => {
    const { container } = renderChart({
      thresholds: [
        { value: 70, label: 'CPU warning > 70%' },
        { value: Number.NaN, label: 'CPU ignored' },
        { value: 85, label: 'CPU critical > 85%' },
      ],
    });

    // A second rule on the same metric keeps its own line; a non-finite entry
    // draws none rather than a line at zero.
    expect(referenceLines(container)).toHaveLength(2);
    expect(thresholdLabels(container)).toEqual(['CPU warning > 70%', 'CPU critical > 85%']);
  });

  it('labels a thresholds entry without a label with the value formatted in the unit', () => {
    const { container } = renderChart({ thresholds: [{ value: 85 }] });

    expect(referenceLines(container)).toHaveLength(1);
    expect(thresholdLabels(container)).toEqual(['85.0%']);
  });

  it('draws the threshold line beside every thresholds entry when both are supplied', () => {
    const { container } = renderChart({
      threshold: 90,
      thresholdLabel: 'CPU rule',
      thresholds: [
        { value: 70, label: 'CPU warning > 70%' },
        { value: 85, label: 'CPU critical > 85%' },
      ],
    });

    expect(referenceLines(container)).toHaveLength(3);
    expect(thresholdLabels(container)).toEqual(['CPU rule', 'CPU warning > 70%', 'CPU critical > 85%']);
  });

  it.each(EMPTY_WINDOW_CASES)(
    'says the window is empty for $name and draws no axis and no series',
    ({ props }) => {
      const { container, getByText } = renderChart(props);

      expect(getByText('no data in this window')).toBeInTheDocument();
      expect(queryAll(container, '.recharts-cartesian-axis')).toHaveLength(0);
      expect(queryAll(container, '.recharts-line')).toHaveLength(0);
      expect(container.querySelector('svg')).toBeNull();
    },
  );

  it('replaces the default sentence with the caller-supplied emptyMessage', () => {
    const { container, getByText, queryByText } = renderChart({
      series: [EMPTY_CPU_SERIES],
      emptyMessage: 'host stopped reporting',
    });

    expect(getByText('host stopped reporting')).toBeInTheDocument();
    expect(queryByText('no data in this window')).toBeNull();
    expect(queryAll(container, '.recharts-cartesian-axis')).toHaveLength(0);
  });

  it('renders the loading state, marked busy, with no axis while loading', () => {
    const { container, getByRole } = renderChart({ loading: true, title: 'CPU' });

    expect(getByRole('heading', { name: 'CPU' })).toBeInTheDocument();
    expect(getByRole('status')).toHaveAttribute('aria-busy', 'true');
    expect(queryAll(container, '.recharts-cartesian-axis')).toHaveLength(0);
    expect(queryAll(container, '.recharts-line')).toHaveLength(0);
    expect(container.querySelector('svg')).toBeNull();
  });

  it('draws one line per series when their timestamps do not coincide', () => {
    const { container } = renderChart({ series: [CPU_SERIES, SPARSE_MEM_SERIES] });

    expect(queryAll(container, '.recharts-line')).toHaveLength(2);
    expect(legendLabels(container)).toEqual(['CPU', 'Memory']);
    expect(drawsCurveFor(container, chartColors.cpu)).toBe(true);
    expect(drawsCurveFor(container, chartColors.mem)).toBe(true);
  });

  it('plots pre-pivoted rows even when the series carries no points of its own', () => {
    const { container } = renderChart({ series: [EMPTY_CPU_SERIES], data: PRE_PIVOTED_ROWS });

    expect(queryAll(container, '.recharts-line')).toHaveLength(1);
    expect(drawsCurveFor(container, chartColors.cpu)).toBe(true);
  });

  it.each(MARKER_MODES)(
    'plots a series keyed t without overwriting the row timestamp in $name mode',
    ({ area }) => {
      const reference = renderChart({ area });
      const { container } = renderChart({ series: [TIMESTAMP_KEYED_SERIES], area });

      // The timestamp column survives: the x axis keeps the tick labels and the
      // curve keeps the x positions of an equivalent `cpu`-keyed series over the
      // same samples.
      expect(xAxisTickLabels(container)).toEqual(xAxisTickLabels(reference.container));
      expect(xAxisTickLabels(container).length).toBeGreaterThan(0);
      expect(curveXExtent(container, colors.textMuted)).toEqual(
        curveXExtent(reference.container, chartColors.cpu),
      );
      // The values landed under `values.t`, so the curve is drawn in the muted
      // tone the theme resolves an unknown key to, and the legend names it.
      expect(drawsCurveFor(container, colors.textMuted)).toBe(true);
      expect(legendLabels(container)).toEqual(['Throughput']);
    },
  );

  it.each(MARKER_MODES)(
    'draws one themed marker for a single-sample series in $name mode',
    ({ area }) => {
      const { container } = renderChart({ series: [SINGLE_SAMPLE_SERIES], area });

      const dot = singleDot(container);
      // The marker is painted in the series colour resolved from the theme and
      // keeps that same colour on its stroke — never Recharts' `#fff` fallback.
      expect(dot.getAttribute('fill')).toBe(chartColors.mem);
      expect(dot.getAttribute('stroke')).toBe(chartColors.mem);
      expect(Number(dot.getAttribute('r'))).toBe(spacePx[1] / 2);
    },
  );

  it.each(MIXED_SERIES_CASES)(
    'marks the single-sample series and curves the two-sample series for $name',
    ({ data }) => {
      const { container } = renderChart({ series: [CPU_SERIES, SINGLE_SAMPLE_SERIES], data });

      expect(singleDot(container).getAttribute('fill')).toBe(chartColors.mem);
      expect(drawsCurveFor(container, chartColors.cpu)).toBe(true);
    },
  );

  it.each(MARKER_MODES)(
    'dashes the stroke of the series that asks for a pattern in $name mode',
    ({ area }) => {
      // Two directions of one family share a chart: the partner series carries
      // the theme's secondary pattern so the pair is separable by line style
      // even where both hold the same value and their curves coincide.
      const { container } = renderChart({
        series: [
          CPU_SERIES,
          { ...SPARSE_MEM_SERIES, strokeDasharray: chart.secondarySeries.strokeDasharray },
        ],
        area,
      });

      const curves = queryAll<SVGPathElement>(container, 'path.recharts-curve');
      const dashed = curves.filter((curve) => curve.getAttribute('stroke') === chartColors.mem);
      const solid = curves.filter((curve) => curve.getAttribute('stroke') === chartColors.cpu);

      expect(dashed.length).toBeGreaterThan(0);
      expect(solid.length).toBeGreaterThan(0);
      for (const curve of dashed) {
        expect(curve.getAttribute('stroke-dasharray')).toBe(chart.secondarySeries.strokeDasharray);
      }
      for (const curve of solid) {
        expect(curve.getAttribute('stroke-dasharray')).toBeNull();
      }
    },
  );
});

/* ============================================================================
 * Liveness gaps (plan N3, 0.4.6)
 * ========================================================================== */

/** A silence a 30 s series can hold, and whether the line must break across it. */
interface SilenceCase {
  readonly name: string;
  readonly silenceMs: number;
  readonly breaks: boolean;
}

/**
 * One missed 30 s report is 60 s, past the 1.5 × 30 s = 45 s that the liveness
 * sweep calls degraded (plan 0.4.6), so the line breaks; exactly 1.5 intervals
 * stays one segment; a three-minute outage breaks too.
 */
const SILENCE_CASES: readonly SilenceCase[] = [
  { name: 'one missed report (60 s)', silenceMs: 2 * STEP_MS, breaks: true },
  { name: 'exactly 1.5 intervals (45 s)', silenceMs: 1.5 * STEP_MS, breaks: false },
  { name: 'a three-minute outage (180 s)', silenceMs: SILENCE_MS, breaks: true },
];

describe('MetricChart liveness gaps', () => {
  it('leaves a continuous 30 s series in one segment', () => {
    const { container } = renderChart();

    expect(curveSegmentCount(curveFor(container, chartColors.cpu))).toBe(1);
  });

  it.each(SILENCE_CASES)(
    'handles $name: line breaks = $breaks',
    ({ silenceMs, breaks }) => {
      const { container } = renderChart({ series: [seriesWithSilence(silenceMs)] });
      const segments = curveSegmentCount(curveFor(container, chartColors.cpu));

      if (breaks) {
        expect(segments).toBeGreaterThanOrEqual(2);
      } else {
        expect(segments).toBe(1);
      }
    },
  );

  it('breaks every series across a silence they share, whatever key each plots', () => {
    const { container } = renderChart({ series: [GAP_CPU_SERIES, GAP_MEM_SERIES] });

    // Both series stop for the same three minutes: the synthesised row is null
    // for every key, so both curves break across the hole (plan N3).
    expect(curveSegmentCount(curveFor(container, chartColors.cpu))).toBeGreaterThanOrEqual(2);
    expect(curveSegmentCount(curveFor(container, chartColors.mem))).toBeGreaterThanOrEqual(2);
  });

  it('plots caller-supplied rows as given, adding no row inside a silence they carry', () => {
    const { container } = renderChart({
      series: [EMPTY_CPU_SERIES],
      data: GAP_PRE_PIVOTED_ROWS,
    });

    // The caller's rows are what gets plotted: the hole they carry stays theirs
    // to draw, so the pivot injects no synthetic row and the curve stays whole.
    expect(curveSegmentCount(curveFor(container, chartColors.cpu))).toBe(1);
  });
});

/* ============================================================================
 * x-axis window (plan N1, 0.7.5)
 * ========================================================================== */

/**
 * The ladder a windowed x axis is labelled with. Recharts takes a time axis's
 * ticks from the samples when none are given, so without a ladder of the
 * window's own a host that reported for part of a day-long window carried a
 * single tick label at its last sample and nothing across the empty rest.
 */
describe('windowAxisTicks', () => {
  it('ladders an hour-long window at five-minute boundaries inside it', () => {
    const ticks = windowAxisTicks(T0, T0 + HOUR_MS);

    expect(ticks).toBeDefined();
    // Both ends of the hour are five-minute boundaries, so the ladder opens at
    // its start and closes on its end: thirteen ticks, never more.
    expect(ticks).toHaveLength(13);
    expect(ticks?.[0]).toBe(T0);
    expect(ticks?.[ticks.length - 1]).toBe(T0 + HOUR_MS);
    expect(ticks?.every((tick) => tick % (5 * 60_000) === 0)).toBe(true);
  });

  it('labels a day-long window every two hours across the whole of it', () => {
    const ticks = windowAxisTicks(T0 - HOUR_MS, T0 + 23 * HOUR_MS);

    // The fixture opens an hour before the day boundary and closes 23 hours
    // after it: every two-hour boundary inside it, from midnight to 22:00.
    expect(ticks).toHaveLength(12);
    expect(ticks?.[0]).toBe(T0);
    expect(ticks?.[ticks.length - 1]).toBe(T0 + 22 * HOUR_MS);
    expect(ticks?.every((tick) => (tick - T0) % (2 * HOUR_MS) === 0)).toBe(true);
  });

  it('ladders a week at day boundaries and a month at three-day boundaries', () => {
    const week = windowAxisTicks(T0, T0 + 7 * DAY_MS);
    const month = windowAxisTicks(T0, T0 + 30 * DAY_MS);

    expect(week).toHaveLength(8);
    expect(week?.every((tick) => (tick - T0) % DAY_MS === 0)).toBe(true);
    // Thirty days at three-day steps: ten boundaries, where a day step would
    // have asked for thirty-one. The first sits two days in, because a
    // three-day boundary is not the window's own start.
    expect(month).toHaveLength(10);
    expect(month?.every((tick) => tick % (3 * DAY_MS) === 0)).toBe(true);
    expect(month?.[0]).toBeGreaterThanOrEqual(T0);
    expect(month?.[9]).toBeLessThanOrEqual(T0 + 30 * DAY_MS);
  });

  it('keeps every tick inside the window it labels', () => {
    const windows: ReadonlyArray<readonly [number, number]> = [
      [T0 + 17_000, T0 + 90_000],
      [T0 + HOUR_MS / 3, T0 + 5 * HOUR_MS + 12_345],
      [T0 - 3 * DAY_MS - 1, T0 + 11 * DAY_MS],
    ];

    for (const [from, to] of windows) {
      const ticks = windowAxisTicks(from, to);

      expect(ticks).toBeDefined();
      expect(ticks?.length).toBeGreaterThanOrEqual(2);
      for (const tick of ticks ?? []) {
        expect(tick).toBeGreaterThanOrEqual(from);
        expect(tick).toBeLessThanOrEqual(to);
      }
    }
  });

  it.each([
    { name: 'a window shorter than one second', from: T0 + 900, to: T0 + 1_200 },
    { name: 'a window of zero length', from: T0, to: T0 },
    { name: 'a window that ends before it starts', from: T3, to: T0 },
    { name: 'a start that is not finite', from: Number.NaN, to: T0 + HOUR_MS },
    { name: 'an end that is not finite', from: T0, to: Number.POSITIVE_INFINITY },
  ])('offers no ladder for $name, leaving Recharts its own ticks', ({ from, to }) => {
    expect(windowAxisTicks(from, to)).toBeUndefined();
  });
});

describe('MetricChart x-axis window', () => {
  it('spans the requested window instead of the data extent, leaving the empty part empty', () => {
    const plain = renderChart();
    const windowed = renderChart({ window: DAY_WINDOW });

    const [plainStart, plainEnd] = curveXExtent(plain.container, chartColors.cpu);
    const [windowedStart, windowedEnd] = curveXExtent(windowed.container, chartColors.cpu);

    // The same 90-second series: alone it fills the plot from edge to edge, and
    // inside the day-long window it is a sliver a 960th of the axis wide, set
    // one empty hour in from the left edge rather than stretched across it.
    expect(windowedEnd - windowedStart).toBeLessThan((plainEnd - plainStart) / 20);
    expect(windowedStart).toBeGreaterThan(plainStart);

    // The ticks read the window's length, not the series': a day or more puts
    // the date on the label where 90 seconds of data printed seconds alone.
    const windowedTicks = xAxisTickLabels(windowed.container);
    expect(windowedTicks.length).toBeGreaterThan(0);
    expect(windowedTicks.every((label) => DATE_TICK.test(label))).toBe(true);
    expect(xAxisTickLabels(plain.container).every((label) => SECOND_TICK.test(label))).toBe(true);

    // ...and they label the whole day, not the 90 seconds of data: the ladder
    // is the window's own, so the empty hours carry their own boundaries and
    // each label is a distinct time across it.
    expect(windowedTicks.length).toBeGreaterThanOrEqual(8);
    expect(new Set(windowedTicks).size).toBe(windowedTicks.length);
  });

  it('clips a sample outside the window at the plot edge instead of widening the axis', () => {
    const plain = renderChart({ series: [STRADDLING_CPU_SERIES] });
    const windowed = renderChart({
      series: [STRADDLING_CPU_SERIES],
      window: { from: T0, to: T0 + 3 * HOUR_MS },
    });

    const [plainStart, plainEnd] = curveXExtent(plain.container, chartColors.cpu);
    const [windowedStart, windowedEnd] = curveXExtent(windowed.container, chartColors.cpu);

    // Alone, the two-hour series sets both plot edges. In the three-hour window
    // its first sample falls an hour before the window opens, so it is drawn
    // past the plot's left edge under the curve's clip path, and the in-window
    // sample lands a third of the way across an axis that still spans exactly
    // the window.
    expect(windowedStart).toBeLessThan(plainStart);
    expect(windowedEnd).toBeCloseTo(plainStart + (plainEnd - plainStart) / 3, 6);
  });

  it.each(UNUSABLE_WINDOW_CASES)(
    'draws the data extent for $name, exactly as a chart with no window does',
    ({ bounds }) => {
      const plain = renderChart();
      const fallback = renderChart({ window: bounds });

      expect(xAxisTickLabels(fallback.container)).toEqual(xAxisTickLabels(plain.container));
      expect(curveXExtent(fallback.container, chartColors.cpu)).toEqual(
        curveXExtent(plain.container, chartColors.cpu),
      );
    },
  );
});

/* ============================================================================
 * Accessibility (plan 0.6.5)
 * ========================================================================== */

describe('MetricChart accessibility', () => {
  it.each(MARKER_MODES)(
    'exposes one named image in $name mode and no unnamed focusable svg inside it',
    ({ area }) => {
      const { container, getByRole, queryByRole } = renderChart({
        title: 'CPU utilisation',
        area,
      });

      // Recharts 3.11's accessibility layer would make the inner svg a focusable
      // `role="application"` with no name; the wrapper `role="img"` carries the
      // chart's name, so the chart is one named image with no unlabelled tab
      // stop of its own inside it.
      expect(queryAll(container, 'svg').length).toBeGreaterThan(0);
      expect(queryByRole('application')).toBeNull();
      expect(container.querySelector('[role="application"]')).toBeNull();
      expect(container.querySelector('svg[tabindex]')).toBeNull();
      expect(container.querySelector('[tabindex="0"]')).toBeNull();
      expect(getByRole('img', { name: 'CPU utilisation — CPU metric chart' })).toBeInTheDocument();
    },
  );
});

/* ============================================================================
 * Threshold label placement (plan 0.6.4 gap 1, 0.7.5)
 * ========================================================================== */

/**
 * The thresholds of a crowded chart: a rule at each end of the 0-100 % domain
 * and three rules close enough that Recharts' fixed `insideTopRight` label
 * position painted their texts over each other and, for the 1 % rule, over the
 * x-axis tick labels below the plot.
 */
const CROWDED_THRESHOLDS: readonly MetricChartThreshold[] = [
  { value: 0, label: 'CPU idle floor > 0%' },
  { value: 1, label: 'CPU fire rule > 1%' },
  { value: 90, label: 'CPU warning > 90%' },
  { value: 95, label: 'CPU critical > 95%' },
  { value: 100, label: 'CPU ceiling > 100%' },
];

describe('MetricChart threshold label placement', () => {
  it('keeps a threshold near the axis floor above its line and clear of the x-axis ticks', () => {
    const { container } = renderChart({
      thresholds: [{ value: 1, label: 'CPU fire rule > 1%' }],
    });

    const [labelY] = thresholdLabelCentres(container);
    const [lineY] = thresholdLineYs(container);
    if (labelY === undefined || lineY === undefined) {
      throw new Error('expected one threshold label and one threshold line');
    }
    const tickYs = xAxisTickLabelYs(container);

    expect(thresholdLabels(container)).toEqual(['CPU fire rule > 1%']);
    expect(tickYs.length).toBeGreaterThan(0);
    // The label sits above its own line, inside the plot band...
    expect(labelY).toBeLessThan(lineY);
    expect(labelY).toBeGreaterThan(0);
    // ...and clear of every x-axis tick label, which Recharts paints below the
    // plot: not even the bottom of the label's box reaches down to them.
    for (const tickY of tickYs) {
      expect(tickY).toBeGreaterThan(lineY);
      expect(tickY).toBeGreaterThan(labelY + spacePx[4] / 2);
    }
  });

  it('stacks crowded thresholds into distinct, non-overlapping labels inside the plot', () => {
    const { container } = renderChart({ thresholds: CROWDED_THRESHOLDS });

    const centres = thresholdLabelCentres(container);
    const lineYs = thresholdLineYs(container);

    expect(queryAll(container, '.recharts-reference-line')).toHaveLength(CROWDED_THRESHOLDS.length);
    expect(thresholdLabels(container)).toEqual(CROWDED_THRESHOLDS.map((entry) => entry.label ?? ''));
    expect(centres).toHaveLength(CROWDED_THRESHOLDS.length);

    // Every label has its own centre and any two are at least one label box
    // height apart, so no two labels overlap.
    expect(new Set(centres).size).toBe(CROWDED_THRESHOLDS.length);
    const gaps = sortedGaps(centres);
    expect(gaps).toHaveLength(CROWDED_THRESHOLDS.length - 1);
    expect(gaps.every((gap) => gap >= spacePx[4])).toBe(true);

    // Every label box lies inside the plot's vertical span: the highest line
    // (the 100 % threshold) tops the band and the lowest line (0 %) is the x
    // axis at its bottom, so a box inside them never reaches the tick labels
    // painted below the plot.
    const plotTop = Math.min(...lineYs);
    const plotBottom = Math.max(...lineYs);
    const halfBox = spacePx[4] / 2;
    for (const centre of centres) {
      expect(centre - halfBox).toBeGreaterThanOrEqual(plotTop);
      expect(centre + halfBox).toBeLessThanOrEqual(plotBottom);
    }
  });
});

/* ============================================================================
 * formatMetricValue
 * ========================================================================== */

/** One value and the exact string its unit prints it as. */
interface FormatValueCase {
  readonly unit: MetricUnit;
  readonly value: number;
  readonly expected: string;
}

/**
 * The exact strings an axis tick, a tooltip and a table cell all show: one
 * decimal for a percentage, sized by 1024 into the binary unit for bytes and
 * rates, whole bytes below one KiB, and no locale-dependent grouping or
 * separator (plan 0.14.1).
 */
const FORMAT_VALUE_CASES: readonly FormatValueCase[] = [
  { unit: '%', value: 90, expected: '90.0%' },
  { unit: '%', value: 42.35, expected: '42.4%' },
  { unit: '%', value: -1.2, expected: '-1.2%' },
  { unit: 'bytes', value: 0, expected: '0 B' },
  { unit: 'bytes', value: 1023, expected: '1023 B' },
  { unit: 'bytes', value: 1536, expected: '1.5 KiB' },
  { unit: 'bytes', value: 1048576, expected: '1.0 MiB' },
  { unit: 'bytes', value: 40265318400, expected: '37.5 GiB' },
  { unit: 'B/s', value: 0, expected: '0 B/s' },
  { unit: 'B/s', value: 1536, expected: '1.5 KiB/s' },
  { unit: 'B/s', value: 1827341.5, expected: '1.7 MiB/s' },
];

/** Em dash (U+2014), the string of a value that cannot be read — never a zero (plan N3). */
const EM_DASH = '\u2014';

/** Every shape an unreadable value reaches the formatter in. */
interface UnreadableValueCase {
  readonly name: string;
  readonly value: number | null | undefined;
}

const UNREADABLE_VALUE_CASES: readonly UnreadableValueCase[] = [
  { name: 'null', value: null },
  { name: 'undefined', value: undefined },
  { name: 'NaN', value: Number.NaN },
  { name: 'Infinity', value: Number.POSITIVE_INFINITY },
];

describe('formatMetricValue', () => {
  it.each(FORMAT_VALUE_CASES)('formats $unit $value as "$expected"', ({ unit, value, expected }) => {
    expect(formatMetricValue(unit, value)).toBe(expected);
  });

  it.each(UNREADABLE_VALUE_CASES)('reads $name as an em dash, never a zero', ({ value }) => {
    expect(formatMetricValue('%', value)).toBe(EM_DASH);
  });
});

