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
 * Four plan rules shape the rest of the file:
 *
 * - Every colour, font, font size, grid, axis, tick, tooltip, threshold, legend
 *   and series value comes from `theme.ts` (plan 0.6.5). No hex, font stack,
 *   dash pattern or length literal is written at a use site: a caller names a
 *   series `key`, and the colour is resolved from the theme for it.
 * - A gap is data (plan N3, 0.6.4): a timestamp one series lacks stays `null`
 *   rather than becoming a zero, and every line is drawn with
 *   `connectNulls={false}` so a host that stopped reporting shows a break. A
 *   silence in which no series reported leaves no timestamp in the union at
 *   all, so the pivot synthesises one all-null row inside every span wider
 *   than 1.5× the sampling cadence it infers from the series themselves
 *   (plan 0.4.6): without that row the break would never appear and the outage
 *   would read as a straight line of data.
 * - A window with nothing to plot says so through `StateMessage` (plan 0.7.5)
 *   instead of drawing an empty axis.
 * - When the caller passes the window it requested, the x axis spans that
 *   window rather than the data extent (plan N1, 0.7.5): the part of the window
 *   the host never reported into is visibly empty, and a sample reaching past
 *   either bound is clipped at the plot edge instead of widening the axis.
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
  Text,
  Tooltip,
  XAxis,
  YAxis,
  usePlotArea,
  useYAxisScale,
} from 'recharts';
import type {
  AxisDomain,
  LabelProps,
  PlotArea,
  ScaleFunction,
  TooltipValueType,
  ViewBox,
} from 'recharts';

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

/** One plotted series: the `values` key it reads, its legend label and its samples. */
export interface MetricChartSeries {
  /**
   * Key the series' values are stored under in each row's `values`; also the
   * `chartColors` key its colour resolves from.
   */
  key: string;
  /** Legend label. The chart invents no label of its own. */
  label: string;
  /** Optional colour override; omitted resolves from the theme for `key`. */
  color?: string;
  /**
   * Optional dash pattern for this series' stroke. Two directions of one metric
   * family share a chart, so the partner series is told apart by line style as
   * well as by tone — and stays visible where both hold the same value and the
   * curves coincide.
   */
  strokeDasharray?: string;
  /** Samples in either timestamp form; sorted and de-duplicated by the pivot. */
  points: ReadonlyArray<SeriesPoint | MetricChartPoint>;
}

/**
 * One pre-pivoted row: `t` is the x value in epoch milliseconds and `values`
 * holds every series' value under its `MetricChartSeries.key`, or `null` where
 * that series has no sample. Series values live in their own namespace rather
 * than beside `t`, so a series keyed `t` cannot overwrite the timestamp column.
 */
export interface MetricChartRow {
  t: number;
  values: Readonly<Record<string, number | null>>;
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

/**
 * The time window the screen asked for, so the chart can plot the window rather
 * than the data extent: a host that reported for part of the window is drawn
 * over that part of the axis instead of being stretched across the whole of it,
 * which is what makes the empty rest of the window read as empty (plan N1,
 * 0.7.5).
 *
 * Both bounds take the timestamp forms `toEpochMs` reads — ISO-8601 text or
 * epoch milliseconds. A window whose bounds are not finite, or whose `to` does
 * not follow its `from`, is ignored and the axis falls back to the data extent.
 */
export interface MetricChartWindow {
  /** Window start; ISO-8601 text or epoch milliseconds. */
  from: number | string;
  /** Window end, after `from`; ISO-8601 text or epoch milliseconds. */
  to: number | string;
}

/** y-axis bounds; `'auto'` lets Recharts take that end of the domain from the data. */
type YDomain = [number | 'auto', number | 'auto'];

/** Props of {@link MetricChart}. */
export interface MetricChartProps {
  /** Chart heading; rendered as an `<h3>` when present. */
  title?: string;
  /**
   * Series to plot; each `key` names a column of every row's `values` and each
   * `label` its legend text.
   */
  series: MetricChartSeries[];
  /**
   * Pre-pivoted rows, each carrying its timestamp `t` and a `values` object
   * keyed by series key. Omitted, the rows are pivoted from `series[].points`
   * over the union of every series' timestamps, with one all-null row
   * synthesised inside each silence wider than 1.5× the inferred cadence;
   * supplied, they are plotted as given and no row is added.
   */
  data?: MetricChartRow[];
  /** Unit the values are in; selects the default y-domain and the value format. */
  unit: MetricUnit;
  /**
   * The window the chart is asked to represent, in either timestamp form
   * `toEpochMs` reads. When both bounds are finite and `to` follows `from`, the
   * x axis spans exactly `[from, to]` — clipped at the plot edge, so a sample
   * outside the window does not widen the axis — and the tick format follows
   * the window's own length. Absent or unusable, the axis hugs the data extent.
   */
  window?: MetricChartWindow;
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

/**
 * Height of the box a threshold label reserves in the collision plan: one
 * `spacePx[4]` step, the line box of the 12 px tick font the label is painted
 * in. The plan measures this box rather than the glyphs, so it never has to
 * touch the DOM to know whether two labels would collide.
 */
const THRESHOLD_LABEL_HEIGHT = spacePx[4];

/** Clearance a threshold label keeps from its line and from a neighbour: `spacePx[1]`. */
const THRESHOLD_LABEL_GAP = spacePx[1];

/**
 * Inset of the right-aligned threshold label from the plot's right edge:
 * `spacePx[1]`, so the text never touches the plot border.
 */
const THRESHOLD_LABEL_INSET = spacePx[1];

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

/**
 * Steps a window-spanning x-axis ladder may take, ascending: seconds, minute
 * and hour multiples, then days. One of them labels a window at its own
 * wall-clock boundaries — five minutes across an hour, two hours across a day,
 * a day across a week — so the axis reads as the window even where the samples
 * do not reach.
 */
const WINDOW_TICK_STEPS_MS: readonly number[] = [
  1_000,
  2_000,
  5_000,
  10_000,
  15_000,
  30_000,
  60_000,
  120_000,
  300_000,
  600_000,
  900_000,
  1_800_000,
  HOUR_MS,
  2 * HOUR_MS,
  3 * HOUR_MS,
  6 * HOUR_MS,
  12 * HOUR_MS,
  DAY_MS,
  2 * DAY_MS,
  3 * DAY_MS,
  5 * DAY_MS,
  7 * DAY_MS,
  14 * DAY_MS,
  30 * DAY_MS,
];

/**
 * Most boundaries a window-spanning ladder places. Recharts still thins the
 * ladder to the labels the plot's width holds, so this ceiling only keeps it
 * fine enough for a narrow chart without asking for hundreds of ticks a wide
 * one would drop.
 */
const MAX_WINDOW_TICKS = 13;

/* ============================================================================
 * Theme-bound Recharts props and styles
 * ========================================================================== */

const GRID_PROPS = {
  stroke: chart.grid.stroke,
  strokeDasharray: chart.grid.strokeDasharray,
};

const AXIS_LINE_PROPS = { stroke: chart.axis.stroke };

/**
 * x-axis bounds for a chart with no usable `window`: the extent of the plotted
 * rows, which is the only axis a chart without a window has ever drawn.
 */
const DATA_EXTENT_X_DOMAIN: AxisDomain = ['dataMin', 'dataMax'];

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

/**
 * The ticks a windowed x axis needs so its labels span the window instead of
 * the samples. With no `ticks` of its own Recharts builds a time axis's ticks
 * from the data's own timestamps, so a host that reported for an hour inside a
 * 24-hour window left the axis with a single label at the data's right edge and
 * no way to read the empty rest of the window. These are the wall-clock
 * boundaries of the finest step in `WINDOW_TICK_STEPS_MS` whose count stays
 * within `MAX_WINDOW_TICKS`: every boundary past the window's start and inside
 * its end.
 *
 * Returns `undefined` when the bounds cannot be read, end before they start or
 * hold fewer than two boundaries, which leaves the chart with the ticks
 * Recharts derives itself.
 */
export function windowAxisTicks(fromMs: number, toMs: number): number[] | undefined {
  if (!Number.isFinite(fromMs) || !Number.isFinite(toMs) || toMs <= fromMs) {
    return undefined;
  }
  let step = 0;
  for (const candidate of WINDOW_TICK_STEPS_MS) {
    // The ladder ascends, so `step` ends on the smallest qualifying candidate,
    // or on the largest step when even that asks for more ticks than allowed.
    step = candidate;
    const count = Math.floor(toMs / candidate) - Math.ceil(fromMs / candidate) + 1;
    if (count <= MAX_WINDOW_TICKS) {
      break;
    }
  }
  const last = Math.floor(toMs / step) * step;
  const ticks: number[] = [];
  for (let tick = Math.ceil(fromMs / step) * step; tick <= last; tick += step) {
    ticks.push(tick);
  }
  return ticks.length >= 2 ? ticks : undefined;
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
 * A row while the pivot fills it: the shape of {@link MetricChartRow} with its
 * `values` still writable.
 */
interface MutableMetricChartRow {
  t: number;
  values: Record<string, number | null>;
}

/**
 * A row whose `values` carries every series key as `null`, so a timestamp a
 * series lacks reads as `null` rather than as an absent property — and the
 * timestamp stays in `t`, out of reach of any series key.
 */
function createRow(t: number, keys: readonly string[]): MutableMetricChartRow {
  const values: Record<string, number | null> = {};
  for (const key of keys) {
    values[key] = null;
  }
  return { t, values };
}

/**
 * A silence wider than this many inferred sampling intervals is a liveness gap
 * rather than sampling jitter: the liveness sweep marks a host degraded past
 * 1.5 intervals (plan 0.4.6), and the chart draws the same break there.
 */
const GAP_CADENCE_FACTOR = 1.5;

/**
 * Fewest samples a series needs before the spacing between them says anything
 * about cadence.
 */
const MIN_CADENCE_SAMPLES = 2;

/** One series' samples after normalisation, paired with the `values` key they fill. */
interface NormalisedSeries {
  readonly key: string;
  readonly points: ReadonlyArray<readonly [number, number]>;
}

/**
 * Median of one series' consecutive positive sample deltas, in milliseconds, or
 * `null` when the series holds fewer than two samples and has no spacing to
 * measure. The median ignores the very silence a gap leaves behind, so a series
 * that stopped reporting still carries the cadence it reported at before it
 * stopped.
 */
function medianSampleDeltaMs(points: ReadonlyArray<readonly [number, number]>): number | null {
  if (points.length < MIN_CADENCE_SAMPLES) {
    return null;
  }
  const deltas: number[] = [];
  for (let index = 1; index < points.length; index += 1) {
    const previous = points[index - 1];
    const current = points[index];
    if (previous === undefined || current === undefined) {
      continue;
    }
    const delta = current[0] - previous[0];
    if (delta > 0) {
      deltas.push(delta);
    }
  }
  if (deltas.length === 0) {
    return null;
  }
  deltas.sort((left, right) => left - right);
  const middle = Math.floor(deltas.length / 2);
  const upper = deltas[middle];
  if (upper === undefined) {
    return null;
  }
  if (deltas.length % 2 === 1) {
    return upper;
  }
  const lower = deltas[middle - 1] ?? upper;
  return (lower + upper) / 2;
}

/**
 * The sampling cadence the chart infers from the series' own samples: the
 * smallest median consecutive-sample delta across them. A series with a wide
 * median is sparse by nature — a five-minute rollup, or two samples hours
 * apart — and must not mask the finer series it shares the plot with, so the
 * finest median wins. `null` when no series holds two samples: rows that
 * sparse have nothing to measure a gap against.
 */
function inferCadenceMs(entries: readonly NormalisedSeries[]): number | null {
  let cadence: number | null = null;
  for (const entry of entries) {
    const median = medianSampleDeltaMs(entry.points);
    if (median !== null && (cadence === null || median < cadence)) {
      cadence = median;
    }
  }
  return cadence;
}

/**
 * Builds the row set from `series[].points` over the union of every series'
 * timestamps. Each row keeps its timestamp in `t` and its series values in
 * `values`, keyed by series key: a timestamp only some series hold leaves the
 * others' `values` entry `null` — never `0` and never interpolated — which is
 * what lets `connectNulls={false}` draw a stopped host as a gap (plan N3).
 *
 * A timestamp no series holds leaves no row in that union, so a silence in
 * which nothing reported would be joined into one straight segment. The pivot
 * therefore infers the chart's sampling cadence — the smallest median
 * consecutive-sample delta any series shows — and wherever two consecutive
 * union timestamps sit more than 1.5× that cadence apart, it inserts one
 * synthetic row at `previous + cadence` whose `values` entry is `null` for
 * every series key. One all-null row is enough for every line to break across
 * the silence; a chart whose series hold no two samples between them has no
 * cadence to judge by and gets none: two samples alone cannot tell a cadence
 * from a gap.
 */
function pivotSeries(series: readonly MetricChartSeries[]): MetricChartRow[] {
  const keys = series.map((entry) => entry.key);
  const normalised: NormalisedSeries[] = series.map((entry) => ({
    key: entry.key,
    points: normalisePoints(entry.points),
  }));
  const rows = new Map<number, MutableMetricChartRow>();
  for (const entry of normalised) {
    for (const [t, value] of entry.points) {
      let row = rows.get(t);
      if (row === undefined) {
        row = createRow(t, keys);
        rows.set(t, row);
      }
      row.values[entry.key] = value;
    }
  }
  const sorted = [...rows.values()].sort((left, right) => left.t - right.t);
  const cadence = inferCadenceMs(normalised);
  if (cadence === null) {
    return sorted;
  }
  const gapThresholdMs = cadence * GAP_CADENCE_FACTOR;
  const pivoted: MutableMetricChartRow[] = [];
  let previous: MutableMetricChartRow | undefined;
  for (const row of sorted) {
    if (previous !== undefined && row.t - previous.t > gapThresholdMs) {
      const gapT = previous.t + cadence;
      // Strictly between the two union timestamps by construction, so the
      // synthetic row cannot duplicate a union timestamp and the result stays
      // sorted by `t`.
      if (gapT < row.t && !rows.has(gapT)) {
        pivoted.push(createRow(gapT, keys));
      }
    }
    pivoted.push(row);
    previous = row;
  }
  return pivoted;
}

/** A row's `values` entry for `key` when it is a finite number, or `null` where it is a gap. */
function finiteRowValue(row: MetricChartRow, key: string): number | null {
  const value = row.values[key];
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

/**
 * A Recharts `dataKey` reading one series' value out of a row's `values`
 * namespace. Recharts resolves a function `dataKey` through
 * `getValueByDataKey` for curves, dots and tooltip payloads, so a series reads
 * its own column whether or not its key names a property of the row itself.
 */
type SeriesValueReader = (row: MetricChartRow) => number | null | undefined;

/** Builds the reader for one series key, reading `values[key]` from every row. */
function seriesValueReader(key: string): SeriesValueReader {
  return (row) => row.values[key];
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
 * Threshold label placement
 * ========================================================================== */

/**
 * One threshold label's vertical extent inside the plot, in SVG user units: the
 * band the collision plan reserves for it. The height is fixed rather than
 * measured so two labels' boxes can be compared without touching the DOM.
 */
interface ThresholdLabelBox {
  /** Top edge of the box. */
  readonly top: number;
  /** Bottom edge of the box, one `THRESHOLD_LABEL_HEIGHT` below the top. */
  readonly bottom: number;
}

/**
 * Props of {@link ThresholdLabel}: the props Recharts hands a `ReferenceLine`'s
 * label `content` — the label's own `value` and the line's rect as `viewBox` —
 * plus the placement facts `MetricChart` attaches so a label can see the
 * neighbouring thresholds it shares the plot with. Every field is optional
 * because Recharts types `content` against a plain `LabelProps`, and a label
 * rendered outside `MetricChart` carries none of the placement facts.
 */
type ThresholdLabelProps = LabelProps & {
  /** The threshold value this label's line is drawn at. */
  readonly thresholdValue?: number;
  /** Every finite threshold on the chart, in draw order, duplicates included. */
  readonly thresholdValues?: readonly number[];
  /** This label's index into `thresholdValues`. */
  readonly thresholdIndex?: number;
};

/** The box a label occupies when its top edge sits at `top`. */
function thresholdLabelBox(top: number): ThresholdLabelBox {
  return { top, bottom: top + THRESHOLD_LABEL_HEIGHT };
}

/** True when two label boxes share any vertical extent. */
function boxesOverlap(left: ThresholdLabelBox, right: ThresholdLabelBox): boolean {
  return left.top < right.bottom && left.bottom > right.top;
}

/** `value` limited to `[minimum, maximum]`. */
function clamp(value: number, minimum: number, maximum: number): number {
  return Math.min(Math.max(value, minimum), maximum);
}

/**
 * The box each threshold label takes inside the plot band, in the order
 * `lineYs` arrives.
 *
 * The placement rules, in the order each label is held to them:
 *
 * 1. A label belongs above its line, `THRESHOLD_LABEL_GAP` clear of it, so the
 *    line it annotates stays visible beneath it.
 * 2. A line at the plot's top edge has no room above it, so its label drops
 *    below the line instead: below the top edge is still inside the plot,
 *    whereas above it is not.
 * 3. Every box is clamped into `[plotTop, plotBottom - height]`. The plot's
 *    bottom edge is the x axis and the tick labels are painted below that
 *    line, so a box inside the band can never land on them — which is what
 *    Recharts' own `insideTopRight` did for a threshold near the axis floor,
 *    because it anchored the glyphs' top edge to the line and let them hang
 *    downward past the axis.
 * 4. Labels are planned in ascending line position, ties broken by arrival
 *    order, and a box that overlaps a placed box walks clear: above the
 *    occupied block when the plot has room above it, below the block
 *    otherwise. The plan is a pure function of the line positions and the
 *    plot, so the same thresholds always place identically however the rules
 *    were listed.
 * 5. When the occupied block fills the band between the plot's edges, the box
 *    takes the nearest slot inside the plot that clears every placed box, and
 *    when the band holds no clear slot at all — more labels than the plot can
 *    stack — it stays at its clamped position, pinned inside the plot rather
 *    than pushed out over the axis.
 */
function planThresholdLabelBoxes(
  lineYs: readonly number[],
  plotTop: number,
  plotBottom: number,
): ThresholdLabelBox[] {
  const height = THRESHOLD_LABEL_HEIGHT;
  const gap = THRESHOLD_LABEL_GAP;
  // The lowest top edge that still keeps a box inside the plot. A band shorter
  // than one label has no such edge: every box then pins to the plot's top.
  const lowestTop = Math.max(plotTop, plotBottom - height);
  const order = lineYs
    .map((_, index) => index)
    .sort((left, right) => {
      const leftY = lineYs[left] ?? plotTop;
      const rightY = lineYs[right] ?? plotTop;
      return leftY === rightY ? left - right : leftY - rightY;
    });

  const boxes: Array<ThresholdLabelBox | undefined> = lineYs.map(() => undefined);
  const placed: ThresholdLabelBox[] = [];

  for (const index of order) {
    const lineY = lineYs[index] ?? plotTop;
    // Rules 1-3: above the line, below it when the plot's top edge is in the
    // way, and clamped into the plot band either way.
    const above = lineY - gap - height;
    const preferredTop = above < plotTop ? lineY + gap : above;
    let box = thresholdLabelBox(clamp(preferredTop, plotTop, lowestTop));

    // Rule 4: walk the box clear of the boxes already placed. A candidate is
    // always a placed box's top or bottom edge shifted by one gap and one box
    // height — at most two per placed box — and a position already tried is
    // never tried again, so the walk cannot outlast that set of positions.
    const tried = new Set<number>([box.top]);
    for (let step = 0; step <= placed.length * 2; step += 1) {
      const overlapping = placed.filter((other) => boxesOverlap(box, other));
      if (overlapping.length === 0) {
        break;
      }
      const blockTop = Math.min(...overlapping.map((other) => other.top));
      const blockBottom = Math.max(...overlapping.map((other) => other.bottom));
      const candidates = [blockTop - gap - height, blockBottom + gap].filter(
        (candidate) => candidate >= plotTop && candidate <= lowestTop && !tried.has(candidate),
      );
      const [candidate] = candidates;
      if (candidate === undefined) {
        break;
      }
      tried.add(box.top);
      tried.add(candidate);
      box = thresholdLabelBox(candidate);
    }

    // Rule 5: the walk found no clear side, so the box takes the nearest clear
    // slot inside the plot, and stays where it is when there is none.
    if (placed.some((other) => boxesOverlap(box, other))) {
      const clearTop = nearestClearThresholdTop(placed, box.top, plotTop, plotBottom);
      if (clearTop !== null) {
        box = thresholdLabelBox(clearTop);
      }
    }

    boxes[index] = box;
    placed.push(box);
  }

  return boxes.map((box) => box ?? thresholdLabelBox(plotTop));
}

/**
 * The top edge nearest `preferredTop` where a fresh box clears every placed box
 * by `THRESHOLD_LABEL_GAP` and stays inside the plot, or `null` when the band
 * holds no clear slot at all. The candidates are the ends of the free
 * stretches — the plot's top, the box's own preferred top, and the space just
 * above or below each placed box — because any other position inside a free
 * stretch is further from `preferredTop` than one of those ends.
 */
function nearestClearThresholdTop(
  placed: readonly ThresholdLabelBox[],
  preferredTop: number,
  plotTop: number,
  plotBottom: number,
): number | null {
  const height = THRESHOLD_LABEL_HEIGHT;
  const gap = THRESHOLD_LABEL_GAP;
  const lowestTop = Math.max(plotTop, plotBottom - height);
  const candidates: number[] = [plotTop, clamp(preferredTop, plotTop, lowestTop)];
  for (const box of placed) {
    candidates.push(box.top - gap - height, box.bottom + gap);
  }

  let nearest: number | null = null;
  let nearestDistance = Number.POSITIVE_INFINITY;
  for (const candidate of candidates) {
    if (candidate < plotTop || candidate > lowestTop) {
      continue;
    }
    const box = thresholdLabelBox(candidate);
    const clears = placed.every(
      (other) => box.bottom + gap <= other.top || box.top >= other.bottom + gap,
    );
    if (!clears) {
      continue;
    }
    const distance = Math.abs(candidate - preferredTop);
    if (distance < nearestDistance) {
      nearest = candidate;
      nearestDistance = distance;
    }
  }
  return nearest;
}

/**
 * Pixel y of one threshold's line, clamped into the plot band, or `null` when
 * the chart gives no geometry to place it: no plot area, no y scale, no finite
 * value, or a value the scale cannot map to a finite pixel.
 */
function thresholdLinePixelY(
  plot: PlotArea | undefined,
  yScale: ScaleFunction | undefined,
  value: number | undefined,
): number | null {
  if (
    plot === undefined ||
    yScale === undefined ||
    value === undefined ||
    !Number.isFinite(value)
  ) {
    return null;
  }
  const pixel = yScale(value);
  if (pixel === undefined || !Number.isFinite(pixel)) {
    return null;
  }
  return clamp(pixel, plot.y, plot.y + plot.height);
}

/**
 * The y of the line's own rect, when Recharts supplied a cartesian one: the
 * anchor of last resort for a label whose chart geometry the hooks could not
 * give.
 */
function viewBoxLineY(viewBox: ViewBox | undefined): number | null {
  if (viewBox === undefined || !('y' in viewBox) || !Number.isFinite(viewBox.y)) {
    return null;
  }
  return viewBox.y;
}

/** The right edge of the line's own rect, when Recharts supplied a cartesian one. */
function viewBoxRightEdge(viewBox: ViewBox | undefined): number | null {
  if (viewBox === undefined || !('x' in viewBox) || !('width' in viewBox)) {
    return null;
  }
  const right = viewBox.x + viewBox.width;
  return Number.isFinite(right) ? right : null;
}

/**
 * One threshold's label, drawn inside the plot area at the position the
 * collision plan reserved for it.
 *
 * Recharts computes a horizontal `ReferenceLine`'s label rect from the line's
 * own rect, which has zero height, so its built-in positions anchor the text
 * to a zero-height box: `insideTopRight` put the glyphs' top edge on the line
 * and let them hang downward, straight over the x-axis tick labels for a
 * threshold near the axis floor, and stacked several rules' labels on top of
 * each other. This component positions the text from the plot geometry
 * instead: `usePlotArea` gives the band the data is drawn in and
 * `useYAxisScale` maps each threshold value to its line's pixel y, so the text
 * sits centred in a planned box that stays inside the plot.
 *
 * A label whose chart geometry is unavailable — the hooks return nothing, or
 * the y scale cannot map this line — falls back to the line's own rect: the
 * text sits just above the line's right end, where a zero-height rect still
 * says something true, rather than crashing or vanishing.
 */
function ThresholdLabel({
  value,
  thresholdValue,
  thresholdValues,
  thresholdIndex,
  viewBox,
}: ThresholdLabelProps): ReactElement | null {
  const plot = usePlotArea();
  const yScale = useYAxisScale();

  // Every drawable line's pixel y, in the order the chart drew them, with each
  // one's index in `thresholdValues` beside it: a threshold the scale cannot
  // map takes no part in the plan instead of shifting the others.
  const lineYs: number[] = [];
  const lineIndexes: number[] = [];
  const thresholds = thresholdValues ?? [];
  thresholds.forEach((threshold, index) => {
    const lineY = thresholdLinePixelY(plot, yScale, threshold);
    if (lineY !== null) {
      lineYs.push(lineY);
      lineIndexes.push(index);
    }
  });

  // This label's own line: its entry in the plan when it has one, otherwise
  // the value it was handed. `null` leaves the label to the rect fallback.
  const planIndex = thresholdIndex === undefined ? -1 : lineIndexes.indexOf(thresholdIndex);
  const ownLineY =
    planIndex >= 0
      ? (lineYs[planIndex] ?? null)
      : thresholdLinePixelY(plot, yScale, thresholdValue);

  // The right edge the label is right-aligned against: the plot's, inset so
  // the text never touches the plot border, or the line rect's own right edge
  // when there is no plot area.
  const rightEdge = plot === undefined ? viewBoxRightEdge(viewBox) : plot.x + plot.width;

  if (plot !== undefined && ownLineY !== null && rightEdge !== null) {
    // With no threshold list to plan against — a label rendered on its own —
    // the plan holds just this label's line.
    const planYs = planIndex >= 0 ? lineYs : [ownLineY];
    const boxes = planThresholdLabelBoxes(planYs, plot.y, plot.y + plot.height);
    const box = boxes[planIndex >= 0 ? planIndex : 0];
    if (box !== undefined) {
      return (
        <Text
          className="recharts-label"
          x={rightEdge - THRESHOLD_LABEL_INSET}
          y={box.top + THRESHOLD_LABEL_HEIGHT / 2}
          textAnchor="end"
          verticalAnchor="middle"
          fill={chart.threshold.stroke}
          fontSize={chart.tick.fontSize}
          fontFamily={chart.tick.fontFamily}
        >
          {value}
        </Text>
      );
    }
  }

  // No chart geometry: sit the text above the line at the line rect's right
  // end. A zero-height rect cannot say more than that, and without a plot band
  // there is nothing to measure a collision against.
  const fallbackLineY = viewBoxLineY(viewBox) ?? ownLineY;
  if (fallbackLineY === null || rightEdge === null) {
    return null;
  }
  return (
    <Text
      className="recharts-label"
      x={rightEdge - THRESHOLD_LABEL_INSET}
      y={fallbackLineY - THRESHOLD_LABEL_GAP}
      textAnchor="end"
      verticalAnchor="end"
      fill={chart.threshold.stroke}
      fontSize={chart.tick.fontSize}
      fontFamily={chart.tick.fontFamily}
    >
      {value}
    </Text>
  );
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
  window: chartWindow,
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

  // One `dataKey` reader per series key, built once per key list so Recharts
  // receives the same function identity on every render instead of a fresh
  // closure: it resolves a function `dataKey` for each curve point, dot and
  // tooltip payload.
  const seriesValueReaders = useMemo<ReadonlyMap<string, SeriesValueReader>>(() => {
    const readers = new Map<string, SeriesValueReader>();
    for (const key of seriesKeys) {
      readers.set(key, seriesValueReader(key));
    }
    return readers;
  }, [seriesKeys]);

  // Finite samples per series over the rows actually plotted: a series holding
  // one of them draws no segment, so it is given a visible marker below.
  const sampleCounts = useMemo(() => countFiniteSamples(rows, seriesKeys), [rows, seriesKeys]);

  // The requested window, read once as epoch milliseconds. A window whose
  // bounds are unreadable, or that ends before it starts, is no window at all:
  // the chart then falls back to the data extent, which is what every caller
  // passing no window has always got.
  const windowBounds = useMemo<readonly [number, number] | null>(() => {
    if (chartWindow === undefined) {
      return null;
    }
    const fromMs = toEpochMs(chartWindow.from);
    const toMs = toEpochMs(chartWindow.to);
    if (!Number.isFinite(fromMs) || !Number.isFinite(toMs) || toMs <= fromMs) {
      return null;
    }
    return [fromMs, toMs];
  }, [chartWindow]);

  // Window length in milliseconds, which decides whether an x tick needs the
  // date beside the time. A chart plotting a requested window takes its span
  // from that window, so 90 seconds of data inside a 24-hour window still
  // carries dates on the ticks it draws (plan N1, 0.7.5).
  const spanMs = useMemo(() => {
    if (windowBounds !== null) {
      return windowBounds[1] - windowBounds[0];
    }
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
  }, [rows, windowBounds]);

  // The ticks of a windowed axis: the window's own wall-clock boundaries, so a
  // host that reported for part of the window still has a labelled axis across
  // the whole of it rather than a label wherever its last sample happens to
  // fall. A chart without a usable window keeps the ticks Recharts derives.
  const windowTicks = useMemo(
    () => (windowBounds === null ? undefined : windowAxisTicks(windowBounds[0], windowBounds[1])),
    [windowBounds],
  );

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
  // The requested window when the chart has a usable one, the data extent
  // otherwise. `allowDataOverflow` clips a sample that falls outside the window
  // at the plot edge instead of letting it widen the domain past `[from, to]`.
  const xDomain: AxisDomain = windowBounds ?? DATA_EXTENT_X_DOMAIN;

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

  // The finite thresholds in draw order, duplicates included: the list every
  // threshold label plans its box against, so a label sees the neighbouring
  // lines it shares the plot with. A non-finite threshold draws no line and so
  // takes no place in the list.
  const thresholdValues: number[] = thresholdInputs
    .map((entry) => entry.value)
    .filter((value) => Number.isFinite(value));

  // Zero-based position of the next finite entry in `thresholdValues`. The walk
  // below visits `thresholdInputs` in the same order, so the k-th finite entry
  // it meets sits at `thresholdValues[k]` — its own line's place in the
  // collision plan.
  let thresholdIndex = 0;
  const thresholdLines: ReactNode[] = thresholdInputs.flatMap((entry, index) => {
    if (!Number.isFinite(entry.value)) {
      return [];
    }
    // The label is placed by `ThresholdLabel` rather than by Recharts' built-in
    // positions: Recharts computes a horizontal ReferenceLine's label rect from
    // the line's own rect, which has zero height, so `insideTopRight` anchored
    // the glyphs' top edge to the line and hung them downward over the x-axis
    // tick labels, with no collision avoidance between lines.
    const label: ThresholdLabelProps = {
      content: ThresholdLabel,
      // The default reads in the same format as the axis ticks and the
      // tooltip, so a bytes or rate threshold prints `1.0 KiB` / `1.0 MiB/s`
      // instead of the raw number glued to the unit's spelling.
      value: entry.label ?? formatMetricValue(unit, entry.value),
      thresholdValue: entry.value,
      thresholdValues,
      thresholdIndex,
    };
    thresholdIndex += 1;
    return [
      <ReferenceLine
        key={`threshold-${String(index)}`}
        y={entry.value}
        {...THRESHOLD_LINE_PROPS}
        strokeWidth={borderWidth}
        ifOverflow="extendDomain"
        label={label}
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
      domain={xDomain}
      allowDataOverflow={windowBounds !== null}
      ticks={windowTicks}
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
  // a segment (`singleSampleDot`). Each `Line`/`Area` reads its column through
  // its own `dataKey` reader into the row's `values`, while the `XAxis` keeps
  // reading the row's timestamp `t` for the x position.
  const seriesNodes: ReactNode[] = series.map((entry) => {
    const stroke = resolveSeriesColor(entry);
    const dataKey = seriesValueReaders.get(entry.key) ?? seriesValueReader(entry.key);
    const finiteSamples = sampleCounts.get(entry.key) ?? 0;
    const dot =
      finiteSamples > 0 && finiteSamples < MIN_SEGMENT_SAMPLES
        ? singleSampleDot(stroke)
        : false;
    return area ? (
      <Area
        key={entry.key}
        type="monotone"
        dataKey={dataKey}
        name={entry.label}
        stroke={stroke}
        fill={stroke}
        fillOpacity={AREA_FILL_OPACITY}
        strokeWidth={SERIES_STROKE_WIDTH}
        strokeDasharray={entry.strokeDasharray}
        dot={dot}
        connectNulls={false}
        isAnimationActive={false}
      />
    ) : (
      <Line
        key={entry.key}
        type="monotone"
        dataKey={dataKey}
        name={entry.label}
        stroke={stroke}
        strokeWidth={SERIES_STROKE_WIDTH}
        strokeDasharray={entry.strokeDasharray}
        dot={dot}
        connectNulls={false}
        isAnimationActive={false}
      />
    );
  });

  const children: ReactNode[] = [...chrome, ...seriesNodes];

  // Recharts 3.11 turns its `accessibilityLayer` on by default, which makes the
  // inner <svg> a focusable `role="application"` holding no name of its own —
  // one unlabelled tab stop per chart, nine on the Metrics tab alone. The
  // wrapper div below already carries `role="img"` and the chart's
  // `aria-label`, so that is the chart's accessible representation and the
  // inner layer stays off on both the line and the area chart.
  return (
    <div style={ROOT_STYLE}>
      {header}
      <div role="img" aria-label={chartAriaLabel(title, series, unit)} style={PLOT_STYLE}>
        <ResponsiveContainer width="100%" height={chartHeight}>
          {area ? (
            <AreaChart data={rows} margin={CHART_MARGIN} accessibilityLayer={false}>
              {children}
            </AreaChart>
          ) : (
            <LineChart data={rows} margin={CHART_MARGIN} accessibilityLayer={false}>
              {children}
            </LineChart>
          )}
        </ResponsiveContainer>
      </div>
    </div>
  );
}

