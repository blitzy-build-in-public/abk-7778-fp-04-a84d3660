/**
 * Behavioural tests for the threshold-aware metric chart (AAP 0.6.2, 0.6.4 gap 1,
 * 0.6.5, 0.7.5).
 *
 * The chart is where an operator reads a host's metric family against the rule
 * that pages, so the contract asserted here is the one every chart screen
 * inherits: the threshold `ReferenceLine` labels itself in the unit the axis
 * ticks and the tooltip use unless the caller names its own label, a window
 * with nothing finite says so through `StateMessage` instead of drawing an
 * empty axis, and a series holding a single finite sample still leaves a
 * visible mark on the plot rather than bare axes.
 *
 * Recharts measures its `ResponsiveContainer` from the box `src/test/setup.ts`
 * stubs (1024x512), so the chart lays out in jsdom and the assertions read the
 * rendered SVG rather than a prop. Every colour expectation is derived from the
 * `theme.ts` token the component reads, never from a copied hex string.
 */
import { render } from '@testing-library/react';
import type { RenderResult } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import { chartColors, spacePx } from '../../theme';
import { MetricChart } from './MetricChart';
import type { MetricChartProps, MetricChartSeries, MetricUnit } from './MetricChart';

/** The three report instants the fixtures plot: 30 s apart, the cadence the AAP sets. */
const T0 = 1_700_000_000_000;
const T1 = T0 + 30_000;
const T2 = T0 + 60_000;

/** One three-sample series keyed `cpu`, so it resolves to `chartColors.cpu`. */
const CPU_SERIES: MetricChartSeries = {
  key: 'cpu',
  label: 'CPU',
  points: [
    [T0, 12],
    [T1, 14],
    [T2, 16],
  ],
};

/**
 * One series keyed `mem`, so it resolves to `chartColors.mem`, holding a single
 * finite sample: one point cannot draw a segment of its own.
 */
const SINGLE_SAMPLE_SERIES: MetricChartSeries = {
  key: 'mem',
  label: 'Memory',
  points: [[T1, 55]],
};

/** The props a test leaves unset fall back to one three-sample CPU series in percent. */
const BASE_PROPS: Pick<MetricChartProps, 'unit' | 'series'> = {
  unit: '%',
  series: [CPU_SERIES],
};

/** Renders the chart with the defaults a test does not override. */
function renderChart(overrides: Partial<MetricChartProps> = {}): RenderResult {
  return render(<MetricChart {...BASE_PROPS} {...overrides} />);
}

/**
 * Every text element Recharts draws for the threshold `ReferenceLine`'s label,
 * in DOM order. Axis ticks carry their own class, so this reads the label alone
 * and never matches a tick that formats to the same string.
 */
function thresholdLabels(container: HTMLElement): string[] {
  return Array.from(container.querySelectorAll<SVGTextElement>('text.recharts-label')).map(
    (label) => label.textContent ?? '',
  );
}

/** Every `circle` the plot draws: Recharts' dot layer is the only source of them. */
function dots(container: HTMLElement): SVGCircleElement[] {
  return Array.from(container.querySelectorAll<SVGCircleElement>('circle'));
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
  const curves = container.querySelectorAll<SVGPathElement>(
    'path.recharts-line-curve, path.recharts-area-curve',
  );
  return Array.from(curves).some(
    (curve) => curve.getAttribute('stroke') === color && (curve.getAttribute('d') ?? '') !== '',
  );
}

/** One unit's threshold and the exact label the chart must render for it. */
interface ThresholdLabelCase {
  readonly unit: MetricUnit;
  readonly threshold: number;
  readonly expected: string;
}

/**
 * The default threshold label, in the same format as the y-axis ticks and the
 * tooltip: one decimal for a percentage, the binary scale for bytes and rates
 * (AAP 0.4.2 units). The label is the threshold formatted in its unit, never
 * the raw number glued to the unit's spelling (`1024bytes`, `1048576B/s`).
 */
const THRESHOLD_LABEL_CASES: readonly ThresholdLabelCase[] = [
  { unit: '%', threshold: 90, expected: '90.0%' },
  { unit: 'bytes', threshold: 1024, expected: '1.0 KiB' },
  { unit: 'B/s', threshold: 1_048_576, expected: '1.0 MiB/s' },
];

describe('MetricChart threshold label', () => {
  it.each(THRESHOLD_LABEL_CASES)(
    'formats a $unit threshold of $threshold as "$expected"',
    ({ unit, threshold, expected }) => {
      const { container } = renderChart({ unit, threshold });

      expect(thresholdLabels(container)).toEqual([expected]);
    },
  );

  it('draws no threshold label when the caller supplies no threshold', () => {
    const { container } = renderChart({ threshold: 90 });

    expect(thresholdLabels(container)).not.toEqual([]);

    const { container: withoutThreshold } = renderChart();

    expect(thresholdLabels(withoutThreshold)).toEqual([]);
  });

  it('keeps a caller-supplied thresholdLabel verbatim over the formatted default', () => {
    const { container } = renderChart({
      unit: 'bytes',
      threshold: 1024,
      thresholdLabel: 'Memory ceiling',
    });

    expect(thresholdLabels(container)).toEqual(['Memory ceiling']);
    expect(container.textContent).not.toContain('1024bytes');
  });
});

/** A window holding nothing finite: the chart must say so rather than draw bare axes (AAP 0.7.5). */
interface EmptyWindowCase {
  readonly name: string;
  readonly props: Partial<MetricChartProps>;
}

const EMPTY_WINDOW_CASES: readonly EmptyWindowCase[] = [
  {
    name: 'a series with no samples',
    props: { series: [{ key: 'cpu', label: 'CPU', points: [] }] },
  },
  {
    name: 'a pre-pivoted row holding only a null value',
    props: { data: [{ t: T0, cpu: null }] },
  },
];

describe('MetricChart empty state', () => {
  it.each(EMPTY_WINDOW_CASES)('says the window is empty for $name and draws no chart', ({ props }) => {
    const { container, getByRole } = renderChart({
      ...props,
      emptyMessage: 'host stopped reporting',
    });

    expect(container.querySelector('svg')).toBeNull();
    expect(dots(container)).toEqual([]);
    expect(getByRole('status')).toHaveTextContent('host stopped reporting');
  });
});

/** The two renderings a chart can take; a single-sample marker is required in both. */
const MARKER_MODES: readonly { readonly name: string; readonly area: boolean }[] = [
  { name: 'line', area: false },
  { name: 'area', area: true },
];

describe('MetricChart single-sample marker', () => {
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
        { t: T0, cpu: 12, mem: null },
        { t: T1, cpu: 14, mem: 55 },
      ],
    },
  ];

  it.each(MIXED_SERIES_CASES)(
    'marks the single-sample series and curves the two-sample series for $name',
    ({ data }) => {
      const { container } = renderChart({
        series: [CPU_SERIES, SINGLE_SAMPLE_SERIES],
        data,
      });

      expect(singleDot(container).getAttribute('fill')).toBe(chartColors.mem);
      expect(drawsCurveFor(container, chartColors.cpu)).toBe(true);
    },
  );
});
