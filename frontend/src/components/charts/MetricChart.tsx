/**
 * MetricChart — the threshold-aware metric time series (plan 0.6.2, 0.6.4 gap 1).
 *
 * Plan 0.6.4 gap 1 is why alert thresholds are drawn here rather than by the
 * screen: the rule rows the evaluator reads carry the thresholds, the screen
 * hands those same values over, and this component draws one Recharts
 * `ReferenceLine` per threshold over the series the rules judge, so the
 * operator sees how close a host is to every value that pages. A family with
 * several enabled rules (a 70% warning beside an 85% critical, 0.4.6) gets one
 * line per rule; a chart whose rules do not apply passes no threshold, and then
 * no line is drawn at all.
 *
 * Three plan rules shape the rest of the file:
 *
 * - Every colour, font, font size, grid, axis, tick, tooltip, threshold, legend
 *   and series value comes from `theme.ts` (plan 0.6.5). No hex, font stack,
 *   dash pattern or length literal is written at a use site: a caller names a
 *   series `key`, and the colour is resolved from the theme for it.
 * - A gap is data (plan N3, 0.6.4): a timestamp one series lacks stays `null`
 *   rather than becoming a zero, and every line is drawn with
 *   `connectNulls={false}` so a host that stopped reporting shows a break.
 * - A window with nothing to plot says so through `StateMessage` (plan 0.7.5)
 *   instead of drawing an empty axis.
 *
 * The component is pure and props-fed (plan 0.4.5): it fetches nothing, owns no
 * timer, and neither accepts nor computes a `step`, `bucket` or `resolution` —
 * the server picks the resolution and the caller only passes its label.
 */
import { useCallback, useMemo } from 'react';
import type { CSSProperties, ReactElement, ReactNode } from 'react';
import {
  Area,
  AreaChart,
  CartesianGrid,
  Legend,
  Line,
  LineChart,
  ReferenceLine,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts';
import type { TooltipValueType } from 'recharts';

import type { SeriesPoint } from '../../api/types';
import {
  borderWidth,
  chart,
  chartColors,
  colors,
  fonts,
  fontSizes,
  lineHeight,
  radii,
  space,
  spacePx,
} from '../../theme';
import { StateMessage } from '../ui/StateMessage';

/* ============================================================================
 * Public types
 * ========================================================================== */

/** Unit a series is plotted in: decides the default y-domain and the value format. */
export type MetricUnit = '%' | 'bytes' | 'B/s';

/**
 * A sample the chart accepts. The wire sends `SeriesPoint` — `[isoTimestamp,
 * value]` — while a screen holding points in memory may hand over epoch
 * milliseconds; both normalise through `toEpochMs`.
 */
export type MetricChartPoint = [number | string, number];

/** One plotted series: the row key it reads, its legend label and its samples. */
export interface MetricChartSeries {
  /** Row key the series reads; also the `chartColors` key its colour resolves from. */
  key: string;
  /** Legend label. The chart invents no label of its own. */
  label: string;
  /** Optional colour override; omitted resolves from the theme for `key`. */
  color?: string;
  /** Samples in either timestamp form; sorted and de-duplicated by the pivot. */
  points: ReadonlyArray<SeriesPoint | MetricChartPoint>;
}

/**
 * One pre-pivoted row: `t` is the x value in epoch milliseconds and every
 * series key holds its value, or `null` where that series has no sample.
 */
export interface MetricChartRow {
  t: number;
  [seriesKey: string]: number | null;
}

/**
 * One alert threshold to draw: the rule's effective threshold and the line's
 * label. A non-finite `value` draws no line, and an omitted `label` defaults to
 * the value formatted in the chart's `unit`, the same formatter the axis ticks
 * and the tooltip use (plan 0.6.4 gap 1).
 */
export interface MetricChartThreshold {
  /** Threshold value to draw; a non-finite value draws no line. */
  value: number;
  /** Label of the threshold line; defaults to `formatMetricValue(unit, value)`. */
  label?: string;
}

/** y-axis bounds; `'auto'` lets Recharts take that end of the domain from the data. */
type YDomain = [number | 'auto', number | 'auto'];

/** Props of {@link MetricChart}. */
export interface MetricChartProps {
  /** Chart heading; rendered as an `<h3>` when present. */
  title?: string;
  /** Series to plot; each `key` is a column of the rows and each `label` its legend text. */
  series: MetricChartSeries[];
  /**
   * Pre-pivoted rows. Omitted, the rows are pivoted from `series[].points` over
   * the union of every series' timestamps; supplied, they are plotted as given.
   */
  data?: MetricChartRow[];
  /** Unit the values are in; selects the default y-domain and the value format. */
  unit: MetricUnit;
  /** Alert threshold to draw. Absent or not finite, no line is drawn. */
  threshold?: number;
  /** Label of the threshold line; defaults to the threshold formatted in `unit`. */
  thresholdLabel?: string;
  /**
   * Further alert thresholds to draw, one `ReferenceLine` per finite entry, so
   * every enabled rule on the metric gets its own line (plan 0.4.6, 0.7.5).
   * Drawn alongside `threshold` rather than replacing it; an entry whose
   * `value` is not finite draws no line.
   */
  thresholds?: readonly MetricChartThreshold[];
  /** y-axis bounds; a percentage chart is 0-100 unless this overrides it. */
  yDomain?: YDomain;
  /** Plot height in pixels; defaults to `DEFAULT_CHART_HEIGHT`. */
  height?: number;
  /** Renders the loading state instead of the plot. */
  loading?: boolean;
  /** Sentence of the empty state; defaults to `DEFAULT_EMPTY_MESSAGE`. */
  emptyMessage?: string;
  /** Draws filled areas instead of plain lines. */
  area?: boolean;
  /** Caption naming the resolution the server chose, e.g. `raw (30 s)`. */
  resolutionLabel?: string;
}

/* ============================================================================
 * Layout constants — every value below is derived from `theme.ts`
 * ========================================================================== */

/** Plot height when a caller names none: five times the largest spacing step. */
const DEFAULT_CHART_HEIGHT = spacePx[7] * 5;

/** Space inside the plot: room for the top tick label and for the trailing x tick. */
const CHART_MARGIN = {
  top: spacePx[2],
  right: spacePx[3],
  bottom: spacePx[1],
  left: spacePx[1],
};

/**
 * y-axis gutter, wide enough for the longest formatted tick the units produce —
 * a rate such as `976.6 KiB/s`, which wraps onto two lines at the base
 * `spacePx[8]` width and then pushes its first line above the plot.
 */
const Y_AXIS_WIDTH = spacePx[8] + spacePx[3];

/** Distance between a tick label and its axis rule. */
const TICK_MARGIN = spacePx[1];

/** Smallest gap between two x tick labels, so a dense window cannot overlap them. */
const X_TICK_MIN_GAP = spacePx[5];

/** Legend icon edge, one spacing step above the tick font size. */
const LEGEND_ICON_SIZE = spacePx[3];

/**
 * Stroke width of a plotted series, in SVG user units. The design layer
 * exports no chart line-width token — `theme.borderWidth` is spent on
 * form-control edges — so the series width is stated once here.
 */
const SERIES_STROKE_WIDTH = 2;

/**
 * Fill opacity of an `area` series. Recharts needs a number for `fillOpacity`
 * and the design layer defines no chart opacity token; this value keeps the
 * stroke dominant over the fill on the dark surface.
 */
const AREA_FILL_OPACITY = 0.18;

/**
 * Fewest finite samples that draw a segment: one point cannot, so a series
 * holding at least one but fewer than this many finite samples has no mark of
 * its own on the plot unless one is drawn for it.
 */
const MIN_SEGMENT_SAMPLES = 2;

/**
 * Radius of the marker standing in for a one-sample series, in SVG user
 * units: half a `spacePx[1]` step. The design layer exports no chart
 * dot-radius token — the same gap `SERIES_STROKE_WIDTH` is stated for — so the
 * size is derived from the spacing scale once here.
 */
const SINGLE_SAMPLE_DOT_RADIUS = spacePx[1] / 2;

/**
 * Recharts draws neither a curve nor a dot for a series whose finite samples
 * sit among `null` rows (`shouldRenderDots` is true only when `dot` is set or
 * the whole points array has length 1), and its own fallback dot for the
 * length-1 case is an unthemed `#fff` circle. A series without a segment is
 * therefore given a marker painted in its resolved series colour; the stroke it
 * inherits from the series is that same colour, so no off-theme fill or edge
 * reaches the DOM. A series with a segment keeps `dot={false}` so a dense
 * window is not painted with dots.
 */
function singleSampleDot(stroke: string): { r: number; fill: string } {
  return { r: SINGLE_SAMPLE_DOT_RADIUS, fill: stroke };
}

/** Sentence of the empty state: an operator learns the window is empty, not that a host is idle. */
const DEFAULT_EMPTY_MESSAGE = 'no data in this window';

/** Value shown where a number cannot be read: an em dash, never a zero (plan N3). */
const EM_DASH = '\u2014';

/** Span at or above this shows the date beside the time on the x axis. */
const DAY_MS = 86_400_000;

/**
 * Span under this carries seconds on the x axis: a 30-second cadence packed
 * into a few minutes would otherwise print the same minute twice.
 */
const HOUR_MS = 3_600_000;

/* ============================================================================
 * Theme-bound Recharts props and styles
 * ========================================================================== */

const GRID_PROPS = {
  stroke: chart.grid.stroke,
  strokeDasharray: chart.grid.strokeDasharray,
};

const AXIS_LINE_PROPS = { stroke: chart.axis.stroke };

/**
 * Tick typography travels in `style` rather than as `font-size` / `font-family`
 * attributes: Recharts sizes a tick label from the tick's `style` alone, so an
 * attribute-only font size is sized at the inherited body font and a rate label
 * such as `976.6 KiB/s` wraps onto two lines.
 *
 * The size is the CSS-length token (`fontSizes.xs`, the same 12 the tick scale
 * holds as a number) because Recharts copies this object onto its sizing span
 * through `element.style`, where a unitless number is dropped and the span
 * would be sized at the 16px body font instead.
 */
const TICK_PROPS = {
  fill: chart.tick.fill,
  style: {
    fontFamily: chart.tick.fontFamily,
    fontSize: fontSizes.xs,
  },
};

const THRESHOLD_LINE_PROPS = {
  stroke: chart.threshold.stroke,
  strokeDasharray: chart.threshold.strokeDasharray,
};

const ROOT_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[3],
  minWidth: 0,
};

const HEADER_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'baseline',
  gap: space[2],
  minWidth: 0,
};

const TITLE_STYLE: CSSProperties = {
  margin: 0,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.tight,
  color: colors.text,
  overflowWrap: 'break-word',
};

const CAPTION_STYLE: CSSProperties = {
  margin: 0,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.tight,
  color: colors.textMuted,
};

/** The plot box; `minWidth: 0` lets it shrink inside a flex or grid parent. */
const PLOT_STYLE: CSSProperties = {
  minWidth: 0,
};

const TOOLTIP_STYLE: CSSProperties = {
  backgroundColor: chart.tooltip.background,
  border: chart.tooltip.border,
  borderRadius: radii.sm,
  color: chart.tooltip.color,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
};

const TOOLTIP_LABEL_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
};

const TOOLTIP_ITEM_STYLE: CSSProperties = {
  color: chart.tooltip.color,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
};

const LEGEND_STYLE: CSSProperties = {
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  color: colors.textMuted,
  paddingBlockStart: space[1],
};

/**
 * Legend text is painted with the body text tone; the series colour stays on
 * the legend icon beside it, so the label reads at full contrast.
 */
const LEGEND_LABEL_STYLE: CSSProperties = {
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
};

/* ============================================================================
 * Time formatting
 * ========================================================================== */

/**
 * Explicit locale and options: the browser's default locale changes field
 * order and separators, so leaving it unset would let one machine lay the
 * ticks out differently from the next. Times stay in the viewer's own zone,
 * which is what an operator comparing a chart against a log expects.
 */
const TIME_FORMATTER = new Intl.DateTimeFormat('en-GB', {
  hour: '2-digit',
  minute: '2-digit',
  hour12: false,
});

const SECOND_TIME_FORMATTER = new Intl.DateTimeFormat('en-GB', {
  hour: '2-digit',
  minute: '2-digit',
  second: '2-digit',
  hour12: false,
});

const DATE_TIME_FORMATTER = new Intl.DateTimeFormat('en-GB', {
  day: '2-digit',
  month: 'short',
  hour: '2-digit',
  minute: '2-digit',
  hour12: false,
});

const TOOLTIP_TIME_FORMATTER = new Intl.DateTimeFormat('en-GB', {
  day: '2-digit',
  month: 'short',
  hour: '2-digit',
  minute: '2-digit',
  second: '2-digit',
  hour12: false,
});

/**
 * Time of day for a window under a day, date and time for a longer one, and
 * seconds for a window under an hour so a short raw window keeps its ticks
 * distinct.
 */
function formatAxisTime(t: number, spanMs: number): string {
  if (spanMs >= DAY_MS) {
    return DATE_TIME_FORMATTER.format(t);
  }
  if (spanMs < HOUR_MS) {
    return SECOND_TIME_FORMATTER.format(t);
  }
  return TIME_FORMATTER.format(t);
}

/** The hovered row's timestamp; a label of any other shape is passed through as text. */
function formatTooltipLabel(label: ReactNode): string {
  if (typeof label === 'number') {
    return Number.isFinite(label) ? TOOLTIP_TIME_FORMATTER.format(label) : EM_DASH;
  }
  if (typeof label === 'string') {
    return label;
  }
  return '';
}

/* ============================================================================
 * Value formatting
 * ========================================================================== */

/** Binary scale shared by bytes and bytes-per-second (plan 0.4.2 units). */
const BINARY_UNITS = ['B', 'KiB', 'MiB', 'GiB', 'TiB'] as const;
const BINARY_STEP = 1024;
const RATE_SUFFIX = '/s';

/**
 * Scales a value by 1024 into the binary unit that keeps it below the step and
 * appends `suffix` (`''` for bytes, `/s` for a rate). Whole bytes below one
 * KiB print with no decimal, so `0` reads `0 B` rather than `0.0 B`.
 */
function formatBinaryScale(value: number, suffix: string): string {
  const sign = value < 0 ? '-' : '';
  let magnitude = Math.abs(value);
  let unitIndex = 0;
  while (magnitude >= BINARY_STEP && unitIndex < BINARY_UNITS.length - 1) {
    magnitude /= BINARY_STEP;
    unitIndex += 1;
  }
  const unit: string = BINARY_UNITS[unitIndex] ?? 'B';
  const digits = unitIndex === 0 ? magnitude.toFixed(0) : magnitude.toFixed(1);
  return `${sign}${digits} ${unit}${suffix}`;
}

/**
 * Formats one metric value in its unit, independently of locale: the same
 * string on every machine and in every axis tick, tooltip and table cell that
 * shows it.
 *
 * - A value that is absent or not finite reads as an em dash, never as zero.
 * - A percentage carries one decimal: `90.0%`, `42.4%`, `-1.2%`.
 * - Bytes and rates use the binary scale: `0 B`, `1.5 KiB`, `1.0 MiB`,
 *   `37.5 GiB`, and the same with `/s` for a rate.
 */
export function formatMetricValue(unit: MetricUnit, value: number | null | undefined): string {
  if (value === null || value === undefined || !Number.isFinite(value)) {
    return EM_DASH;
  }
  switch (unit) {
    case '%':
      return `${value.toFixed(1)}%`;
    case 'bytes':
      return formatBinaryScale(value, '');
    case 'B/s':
      return formatBinaryScale(value, RATE_SUFFIX);
  }
}

/**
 * Narrows a tooltip value to a number `formatMetricValue` can read. Recharts
 * passes the raw row value, which may be absent, a string or an array.
 */
function toNumberOrNull(value: unknown): number | null {
  if (typeof value === 'number') {
    return Number.isFinite(value) ? value : null;
  }
  if (typeof value === 'string') {
    const parsed = Number(value);
    return Number.isFinite(parsed) ? parsed : null;
  }
  return null;
}

/* ============================================================================
 * Series normalisation and pivoting
 * ========================================================================== */

/**
 * Reads a sample's timestamp as epoch milliseconds. The wire sends ISO-8601
 * text and an in-memory series may hold milliseconds; `Date.parse` answers NaN
 * for text it cannot read, which the caller drops rather than plotting at zero.
 */
function toEpochMs(timestamp: number | string): number {
  if (typeof timestamp === 'number') {
    return timestamp;
  }
  return Date.parse(timestamp);
}

/**
 * Sorts one series' samples by timestamp and keeps the last value where two
 * samples share a timestamp. A sample whose timestamp or value is not a finite
 * number is dropped: a gap is the truth, a zero would not be.
 */
function normalisePoints(
  points: ReadonlyArray<SeriesPoint | MetricChartPoint>,
): Array<[number, number]> {
  const byTimestamp = new Map<number, number>();
  for (const point of points) {
    const t = toEpochMs(point[0]);
    const value = point[1];
    if (!Number.isFinite(t) || !Number.isFinite(value)) {
      continue;
    }
    byTimestamp.set(t, value);
  }
  return [...byTimestamp.entries()].sort((left, right) => left[0] - right[0]);
}

/**
 * A row carrying every series key, so a timestamp a series lacks reads as
 * `null` rather than as an absent property.
 */
function createRow(t: number, keys: readonly string[]): MetricChartRow {
  const row: MetricChartRow = { t };
  for (const key of keys) {
    row[key] = null;
  }
  return row;
}

/**
 * Builds the row set from `series[].points` over the union of every series'
 * timestamps. A timestamp only some series hold leaves the others `null` —
 * never `0` and never interpolated — which is what lets `connectNulls={false}`
 * draw a stopped host as a gap (plan N3).
 */
function pivotSeries(series: readonly MetricChartSeries[]): MetricChartRow[] {
  const keys = series.map((entry) => entry.key);
  const rows = new Map<number, MetricChartRow>();
  for (const entry of series) {
    for (const [t, value] of normalisePoints(entry.points)) {
      let row = rows.get(t);
      if (row === undefined) {
        row = createRow(t, keys);
        rows.set(t, row);
      }
      row[entry.key] = value;
    }
  }
  return [...rows.values()].sort((left, right) => left.t - right.t);
}

/** A row's value for `key` when it is a finite number, or `null` where it is a gap. */
function finiteRowValue(row: MetricChartRow, key: string): number | null {
  const value = row[key];
  return typeof value === 'number' && Number.isFinite(value) ? value : null;
}

/** True when at least one row carries a finite value for one of the plotted series. */
function hasPlottableValue(rows: readonly MetricChartRow[], keys: readonly string[]): boolean {
  return rows.some((row) => keys.some((key) => finiteRowValue(row, key) !== null));
}

/**
 * Finite sample count per series key over the plotted rows, so the component
 * knows once per row set which series cannot draw a segment of their own and
 * need the single-sample marker instead.
 */
function countFiniteSamples(
  rows: readonly MetricChartRow[],
  keys: readonly string[],
): Map<string, number> {
  const counts = new Map<string, number>();
  for (const key of keys) {
    counts.set(key, 0);
  }
  for (const row of rows) {
    for (const key of keys) {
      if (finiteRowValue(row, key) !== null) {
        counts.set(key, (counts.get(key) ?? 0) + 1);
      }
    }
  }
  return counts;
}

/* ============================================================================
 * Colour and labelling
 * ========================================================================== */

/**
 * `chartColors` as a lookup, so a series key that is not a metric family
 * (`cpu`, `mem`, `disk`, `net`) resolves without a cast and without an
 * unchecked index into the theme object.
 */
const COLOR_BY_SERIES_KEY: ReadonlyMap<string, string> = new Map(Object.entries(chartColors));

/** A caller's own colour wins; otherwise the family colour from the theme, otherwise muted text. */
function resolveSeriesColor(entry: MetricChartSeries): string {
  if (entry.color !== undefined && entry.color !== '') {
    return entry.color;
  }
  return COLOR_BY_SERIES_KEY.get(entry.key) ?? colors.textMuted;
}

/**
 * Names the plot for assistive technology from its title and the series it
 * holds, falling back to the unit when a caller supplies neither.
 */
function chartAriaLabel(
  title: string | undefined,
  series: readonly MetricChartSeries[],
  unit: MetricUnit,
): string {
  const labels = series.map((entry) => entry.label).filter((label) => label !== '');
  const prefix = [title ?? '', labels.join(', ')].filter((part) => part !== '').join(' \u2014 ');
  return prefix === '' ? `${unit} metric chart` : `${prefix} metric chart`;
}

/* ============================================================================
 * Component
 * ========================================================================== */

/**
 * Threshold-aware metric time series: one line (or filled area) per series, one
 * `ReferenceLine` per alert threshold a rule supplies, and a `StateMessage`
 * wherever the window holds nothing to plot.
 */
export function MetricChart({
  title,
  series,
  data,
  unit,
  threshold,
  thresholdLabel,
  thresholds,
  yDomain,
  height = DEFAULT_CHART_HEIGHT,
  loading = false,
  emptyMessage,
  area = false,
  resolutionLabel,
}: MetricChartProps): ReactElement {
  // Pivoting is skipped for rows the caller already shaped: a screen holding a
  // pre-pivoted table hands over exactly what it wants plotted.
  const rows = useMemo<MetricChartRow[]>(
    () => (data === undefined ? pivotSeries(series) : data),
    [data, series],
  );

  const seriesKeys = useMemo(() => series.map((entry) => entry.key), [series]);

  // Finite samples per series over the rows actually plotted: a series holding
  // one of them draws no segment, so it is given a visible marker below.
  const sampleCounts = useMemo(() => countFiniteSamples(rows, seriesKeys), [rows, seriesKeys]);

  // Window length in milliseconds, which decides whether an x tick needs the
  // date beside the time.
  const spanMs = useMemo(() => {
    let first = Number.POSITIVE_INFINITY;
    let last = Number.NEGATIVE_INFINITY;
    for (const row of rows) {
      if (!Number.isFinite(row.t)) {
        continue;
      }
      first = Math.min(first, row.t);
      last = Math.max(last, row.t);
    }
    return Number.isFinite(first) && Number.isFinite(last) ? last - first : 0;
  }, [rows]);

  const formatXAxisTick = useCallback(
    (value: number) => formatAxisTime(value, spanMs),
    [spanMs],
  );
  const formatYAxisTick = useCallback(
    (value: number) => formatMetricValue(unit, value),
    [unit],
  );
  const formatTooltipValue = useCallback(
    (value: TooltipValueType | undefined) => formatMetricValue(unit, toNumberOrNull(value)),
    [unit],
  );

  const showTitle = title !== undefined && title !== '';
  const showCaption = resolutionLabel !== undefined && resolutionLabel !== '';
  const header =
    showTitle || showCaption ? (
      <div style={HEADER_STYLE}>
        {showTitle ? <h3 style={TITLE_STYLE}>{title}</h3> : null}
        {showCaption ? <span style={CAPTION_STYLE}>{resolutionLabel}</span> : null}
      </div>
    ) : null;

  if (loading) {
    return (
      <div style={ROOT_STYLE}>
        {header}
        <StateMessage kind="loading" />
      </div>
    );
  }

  // Nothing finite to draw: an empty axis would read as a flat, healthy host,
  // so the window says it is empty instead (plan N3, 0.7.5).
  if (!hasPlottableValue(rows, seriesKeys)) {
    return (
      <div style={ROOT_STYLE}>
        {header}
        <StateMessage kind="empty" message={emptyMessage ?? DEFAULT_EMPTY_MESSAGE} />
      </div>
    );
  }

  const chartHeight = Number.isFinite(height) && height > 0 ? height : DEFAULT_CHART_HEIGHT;
  const domain: YDomain = yDomain ?? (unit === '%' ? [0, 100] : [0, 'auto']);

  // Plan 0.6.4 gap 1: a threshold line exists only for a finite threshold a
  // rule supplies. `threshold` is the single-threshold prop of plan 0.6.2 and
  // `thresholds` carries every enabled rule's threshold for the family; both
  // are drawn, one `ReferenceLine` per finite value, so no rule's line is
  // silently dropped. `ifOverflow="extendDomain"` keeps a threshold above the
  // current data maximum visible instead of clipping it away.
  const thresholdInputs: readonly MetricChartThreshold[] = [
    ...(threshold === undefined ? [] : [{ value: threshold, label: thresholdLabel }]),
    ...(thresholds ?? []),
  ];
  const thresholdLines: ReactNode[] = thresholdInputs.flatMap((entry, index) => {
    if (!Number.isFinite(entry.value)) {
      return [];
    }
    return [
      <ReferenceLine
        key={`threshold-${String(index)}`}
        y={entry.value}
        {...THRESHOLD_LINE_PROPS}
        strokeWidth={borderWidth}
        ifOverflow="extendDomain"
        label={{
          // The default reads in the same format as the axis ticks and the
          // tooltip, so a bytes or rate threshold prints `1.0 KiB` / `1.0 MiB/s`
          // instead of the raw number glued to the unit's spelling.
          value: entry.label ?? formatMetricValue(unit, entry.value),
          position: 'insideTopRight',
          fill: chart.threshold.stroke,
          fontSize: chart.tick.fontSize,
          fontFamily: chart.tick.fontFamily,
        }}
      />,
    ];
  });

  const chrome: ReactNode[] = [
    <CartesianGrid key="grid" {...GRID_PROPS} />,
    <XAxis
      key="x-axis"
      dataKey="t"
      type="number"
      scale="time"
      domain={['dataMin', 'dataMax']}
      {...AXIS_LINE_PROPS}
      tick={TICK_PROPS}
      tickMargin={TICK_MARGIN}
      minTickGap={X_TICK_MIN_GAP}
      tickFormatter={formatXAxisTick}
    />,
    <YAxis
      key="y-axis"
      domain={domain}
      width={Y_AXIS_WIDTH}
      {...AXIS_LINE_PROPS}
      tick={TICK_PROPS}
      tickMargin={TICK_MARGIN}
      tickFormatter={formatYAxisTick}
    />,
    <Tooltip
      key="tooltip"
      isAnimationActive={false}
      contentStyle={TOOLTIP_STYLE}
      labelStyle={TOOLTIP_LABEL_STYLE}
      itemStyle={TOOLTIP_ITEM_STYLE}
      labelFormatter={formatTooltipLabel}
      formatter={formatTooltipValue}
    />,
    <Legend
      key="legend"
      verticalAlign="bottom"
      iconSize={LEGEND_ICON_SIZE}
      wrapperStyle={LEGEND_STYLE}
      labelStyle={LEGEND_LABEL_STYLE}
    />,
  ];

  chrome.push(...thresholdLines);

  // `connectNulls={false}` is what makes a gap visible; `isAnimationActive`
  // stays off because the design layer animates state changes, not data
  // (plan 0.6.3). A series with one finite sample carries a marker instead of
  // a segment (`singleSampleDot`).
  const seriesNodes: ReactNode[] = series.map((entry) => {
    const stroke = resolveSeriesColor(entry);
    const finiteSamples = sampleCounts.get(entry.key) ?? 0;
    const dot =
      finiteSamples > 0 && finiteSamples < MIN_SEGMENT_SAMPLES
        ? singleSampleDot(stroke)
        : false;
    return area ? (
      <Area
        key={entry.key}
        type="monotone"
        dataKey={entry.key}
        name={entry.label}
        stroke={stroke}
        fill={stroke}
        fillOpacity={AREA_FILL_OPACITY}
        strokeWidth={SERIES_STROKE_WIDTH}
        dot={dot}
        connectNulls={false}
        isAnimationActive={false}
      />
    ) : (
      <Line
        key={entry.key}
        type="monotone"
        dataKey={entry.key}
        name={entry.label}
        stroke={stroke}
        strokeWidth={SERIES_STROKE_WIDTH}
        dot={dot}
        connectNulls={false}
        isAnimationActive={false}
      />
    );
  });

  const children: ReactNode[] = [...chrome, ...seriesNodes];

  return (
    <div style={ROOT_STYLE}>
      {header}
      <div role="img" aria-label={chartAriaLabel(title, series, unit)} style={PLOT_STYLE}>
        <ResponsiveContainer width="100%" height={chartHeight}>
          {area ? (
            <AreaChart data={rows} margin={CHART_MARGIN}>
              {children}
            </AreaChart>
          ) : (
            <LineChart data={rows} margin={CHART_MARGIN}>
              {children}
            </LineChart>
          )}
        </ResponsiveContainer>
      </div>
    </div>
  );
}

