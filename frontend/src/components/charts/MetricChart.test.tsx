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
import { chartColors, spacePx } from '../../theme';
import { MetricChart, formatMetricValue } from './MetricChart';
import type { MetricChartProps, MetricChartSeries, MetricUnit } from './MetricChart';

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

/** Rows a caller has already pivoted, the shape the `data` prop takes. */
const PRE_PIVOTED_ROWS: NonNullable<MetricChartProps['data']> = [
  { t: T0, cpu: 40 },
  { t: T1, cpu: 52.5 },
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
    props: { data: [{ t: T0, cpu: null }] },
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
      { t: T0, cpu: 40, mem: null },
      { t: T1, cpu: 52.5, mem: 55 },
    ],
  },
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

