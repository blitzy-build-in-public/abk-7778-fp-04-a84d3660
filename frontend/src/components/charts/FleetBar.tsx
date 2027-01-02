/**
 * FleetBar — per-host comparison bars (plan 0.6.2, 0.7.5, 0.11.1).
 *
 * Plan 0.6.2 fixes this as a Recharts `BarChart` for per-host comparison, and
 * plan 0.7.5's fleet overview is the screen that renders it (the top CPU,
 * memory and disk consumers). Every colour, font, font size, grid, axis, tick,
 * tooltip and length below comes from `theme.ts` (plan 0.6.5): a caller names a
 * bar by its `key`, and the bar's colour is resolved from the theme for that
 * key — the `chartColors` family when the key is `cpu`, `mem`, `disk` or `net`,
 * the muted text tone otherwise — so no screen can paint a bar in an off-theme
 * colour and one metric family keeps one colour across every chart.
 *
 * Two plan rules shape the rest of the file:
 *
 * - A window with nothing to compare says so through `StateMessage` (plan
 *   0.6.4, 0.7.5) instead of drawing an empty axis. Loading wins over empty,
 *   and neither of those states renders a chart at all.
 * - The bars do not animate: plan 0.6.3 confines `--fv-transition-fast` to
 *   hover and state transitions, never to data, so every `Bar` carries
 *   `isAnimationActive={false}`.
 *
 * The component is pure and props-fed (plan 0.4.5): it fetches nothing, owns no
 * timer and no socket, and keeps no state. `data` order is the axis order, so
 * the caller controls the ranking and nothing here sorts or mutates the rows it
 * is given.
 *
 * The `<figure>` always carries `role="img"` and its accessible name from
 * `comparisonLabel`, so a read-only comparison chart — the fleet overview's
 * top-consumer panels pass no `onBarClick` — reaches assistive technology with
 * the same role and summary as a clickable one (plan 0.6.5, 0.9.2). A drawn
 * bar is not keyboard focusable, so `onBarClick` is progressive enhancement for
 * the click handler only: the consuming screen must offer a keyboard-reachable
 * equivalent of the same destination (the fleet host table's row or link).
 */
import { useCallback } from 'react';
import type { CSSProperties, ReactElement } from 'react';
import {
  Bar,
  BarChart,
  CartesianGrid,
  Legend,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts';
import type { TooltipValueType } from 'recharts';

import { chart, chartColors, colors, fonts, fontSizes, radii, space, spacePx } from '../../theme';
import type { ChartSeries } from '../../theme';
import { StateMessage } from '../ui/StateMessage';
import { formatMetricValue } from './MetricChart';
import type { MetricUnit } from './MetricChart';

/* ============================================================================
 * Public types
 * ========================================================================== */

/**
 * One comparison row: the category label on the x axis and one numeric field
 * per bar key. `label` is the row's own name — the axis prints it as given and
 * the chart invents no label of its own.
 */
export type FleetBarRow = { label: string } & Record<string, number | string>;

/**
 * One bar of the comparison: the row field it reads, its legend name and an
 * optional colour override. Omitted, the colour resolves from the theme for
 * `key` and falls back to the muted text tone.
 */
export interface FleetBarSpec {
  /** Row key the bar reads; also the `chartColors` key its colour resolves from. */
  key: string;
  /** Legend and tooltip name of the bar; defaults to `key`. */
  label?: string;
  /** Optional colour override; omitted resolves from the theme for `key`. */
  color?: string;
}

/** Props of {@link FleetBar}. */
export interface FleetBarProps {
  /** Comparison rows in the order they are drawn: the array order is the axis order. */
  data: FleetBarRow[];
  /** Bars to draw, one per row field; a legend appears only when there is more than one. */
  bars: FleetBarSpec[];
  /** Plot height in pixels; defaults to `DEFAULT_BAR_HEIGHT`. */
  height?: number;
  /** Unit the values are in; formats the y-axis ticks and the tooltip values. */
  unit?: MetricUnit;
  /** Renders the loading state instead of the plot. */
  loading?: boolean;
  /** Sentence of the empty state; defaults to `DEFAULT_EMPTY_MESSAGE`. */
  emptyMessage?: string;
  /**
   * Called with the row a clicked bar belongs to. A bar is not focusable, so
   * this is a pointer shortcut beside the keyboard-reachable control the
   * consuming screen provides for the same destination.
   */
  onBarClick?: (row: FleetBarRow) => void;
}

/* ============================================================================
 * Layout constants — every value below is derived from `theme.ts`
 * ========================================================================== */

/** Plot height when a caller names none: five times the largest spacing step. */
const DEFAULT_BAR_HEIGHT = spacePx[7] * 5;

/**
 * Space inside the plot: room for the top tick label, and on the right half a
 * tick label's width beyond the last band — the last category's label is
 * centred under its band, so it overhangs the plot's right edge and would
 * otherwise sit flush against the SVG's own edge on a wide card. A wider gutter
 * would drop the middle category label on a three-up card, so this is the
 * smallest step that holds the overhang.
 */
const CHART_MARGIN = {
  top: spacePx[2],
  right: spacePx[5],
  bottom: spacePx[1],
  left: spacePx[1],
};

/**
 * y-axis gutter, wide enough for the longest formatted tick a unit produces —
 * a rate such as `976.6 KiB/s` takes more than the base `spacePx[8]` width.
 */
const Y_AXIS_WIDTH = spacePx[8] + spacePx[3];

/** Distance between a tick label and its axis rule. */
const TICK_MARGIN = spacePx[1];

/** Legend icon edge, one spacing step above the tick font size. */
const LEGEND_ICON_SIZE = spacePx[3];

/** Fewest bars that earn a legend: one bar explains itself in the axis label. */
const LEGEND_MIN_SERIES = 2;

/**
 * Corner radius of a bar, in SVG user units. Recharts takes a number for
 * `radius` while `theme.radii` carries CSS lengths, so the numeric part of the
 * small radius token is read once here rather than stated at a use site.
 */
const BAR_RADIUS = Number.parseInt(radii.sm, 10);

/**
 * Fill opacity of the tooltip's hover band. Recharts' own default paints the
 * hovered category with an opaque light grey that is not in the palette, so
 * the band is painted in the theme's border tone at a low opacity instead. The
 * design layer exports no opacity token (the same gap the area fill in
 * `MetricChart` names), so the value is named once here.
 */
const CURSOR_FILL_OPACITY = 0.35;

/** Sentence of the empty state: the window holds nothing to compare. */
const DEFAULT_EMPTY_MESSAGE = 'no data in this window';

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
 * attribute-only size would be inherited from the body font and a rate label
 * such as `976.6 KiB/s` would wrap onto two lines at the wrong size. The size
 * is the CSS-length token because Recharts copies this object onto its sizing
 * span through `element.style`, where a unitless number is dropped.
 */
const TICK_PROPS = {
  fill: chart.tick.fill,
  style: {
    fontFamily: chart.tick.fontFamily,
    fontSize: fontSizes.xs,
  },
};

/** The plot box: a figure carries a default inset the design layer does not ask for. */
const FIGURE_STYLE: CSSProperties = {
  margin: 0,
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

/** Hover band behind the hovered category: the theme's border tone, no edge. */
const TOOLTIP_CURSOR = {
  fill: colors.border,
  fillOpacity: CURSOR_FILL_OPACITY,
  stroke: 'none',
};

const LEGEND_STYLE: CSSProperties = {
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  color: colors.textMuted,
  paddingBlockStart: space[1],
};

/**
 * Legend text is painted with the body text tone; the bar colour stays on the
 * legend icon beside it, so the label reads at full contrast.
 */
const LEGEND_LABEL_STYLE: CSSProperties = {
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
};

/* ============================================================================
 * Colour, value and label helpers
 * ========================================================================== */

/**
 * True when a bar key names a chart family in the theme. The guard states what
 * `key in chartColors` proves, so `chartColors[key]` is read without a cast
 * and without an unchecked index into the theme object.
 */
function isChartSeries(key: string): key is ChartSeries {
  return key in chartColors;
}

/** A spec's own colour wins; otherwise the family colour from the theme, otherwise muted text. */
function resolveBarColor(spec: FleetBarSpec): string {
  if (spec.color !== undefined && spec.color !== '') {
    return spec.color;
  }
  return isChartSeries(spec.key) ? chartColors[spec.key] : colors.textMuted;
}

/**
 * Reads a tooltip value as a finite number for `formatMetricValue`. Recharts
 * hands over the raw row value, which may be a string or an array; anything it
 * cannot read as a finite number formats as an em dash rather than as zero.
 */
function finiteValue(value: TooltipValueType | undefined): number | null {
  if (typeof value === 'number') {
    return Number.isFinite(value) ? value : null;
  }
  if (typeof value === 'string') {
    const parsed = Number(value);
    return Number.isFinite(parsed) ? parsed : null;
  }
  return null;
}

/** Tooltip text for a chart with no unit: the value as it stands, empty when absent. */
function plainValue(value: TooltipValueType | undefined): string {
  if (value === undefined) {
    return '';
  }
  if (typeof value === 'number' || typeof value === 'string') {
    return String(value);
  }
  const parts: string[] = [];
  for (const part of value) {
    parts.push(String(part));
  }
  return parts.join(', ');
}

/**
 * Names the comparison for assistive technology: the bars by their legend
 * labels, the unit when the caller gives one, and how many rows are compared.
 * Every chart carries it, whether or not the caller supplies `onBarClick`, so
 * a read-only chart is named exactly as a clickable one.
 */
function comparisonLabel(
  bars: readonly FleetBarSpec[],
  rows: readonly FleetBarRow[],
  unit?: MetricUnit,
): string {
  const series = bars.map((spec) => spec.label ?? spec.key).join(', ');
  const unitText = unit === undefined ? '' : ` (${unit})`;
  const rowText = rows.length === 1 ? '1 row' : `${rows.length} rows`;
  return `bar chart: ${series}${unitText} across ${rowText}`;
}

/* ============================================================================
 * Bar click handling
 * ========================================================================== */

/**
 * The fields of Recharts' bar-click argument this component reads. Recharts
 * passes its `BarRectangleItem`, whose `payload` is the row behind the
 * rectangle and whose `originalDataIndex` is that row's position in the
 * displayed data; the shape is typed here because the library's own
 * declaration is marked internal and types `payload` as `any`.
 */
interface BarClickArgument {
  readonly payload?: unknown;
  readonly originalDataIndex?: number;
}

/** True when a value is one of the rows the caller handed over. */
function isFleetBarRow(value: unknown): value is FleetBarRow {
  return (
    typeof value === 'object' &&
    value !== null &&
    'label' in value &&
    typeof value.label === 'string'
  );
}

/**
 * The row a bar click names: the rectangle's `payload` when it is a row the
 * chart was given, else the displayed row at the rectangle's original index.
 * Anything else yields `undefined`, so the handler never runs with an object
 * the chart was not handed.
 */
function rowAtClick(
  argument: BarClickArgument,
  data: readonly FleetBarRow[],
): FleetBarRow | undefined {
  if (isFleetBarRow(argument.payload)) {
    return argument.payload;
  }
  const index = argument.originalDataIndex;
  return index === undefined ? undefined : data[index];
}

/* ============================================================================
 * Component
 * ========================================================================== */

/**
 * Per-host comparison bars: one bar per `FleetBarSpec` on every row, the themed
 * chart chrome around them, and a `StateMessage` wherever there is nothing to
 * compare.
 */
export function FleetBar({
  data,
  bars,
  height = DEFAULT_BAR_HEIGHT,
  unit,
  loading = false,
  emptyMessage,
  onBarClick,
}: FleetBarProps): ReactElement {
  const formatAxisTick = useCallback(
    (value: number): string => (unit === undefined ? String(value) : formatMetricValue(unit, value)),
    [unit],
  );
  const formatTooltipValue = useCallback(
    (value: TooltipValueType | undefined): string =>
      unit === undefined ? plainValue(value) : formatMetricValue(unit, finiteValue(value)),
    [unit],
  );
  const handleBarClick = useCallback(
    (argument: BarClickArgument): void => {
      if (onBarClick === undefined) {
        return;
      }
      const row = rowAtClick(argument, data);
      if (row !== undefined) {
        onBarClick(row);
      }
    },
    [data, onBarClick],
  );

  if (loading) {
    return <StateMessage kind="loading" />;
  }

  // Nothing to compare: an empty axis would read as a flat, idle fleet, so the
  // surface says the window is empty instead (plan 0.6.4, 0.7.5).
  if (data.length === 0 || bars.length === 0) {
    return <StateMessage kind="empty" message={emptyMessage ?? DEFAULT_EMPTY_MESSAGE} />;
  }

  const chartHeight = Number.isFinite(height) && height > 0 ? height : DEFAULT_BAR_HEIGHT;
  const clickable = onBarClick !== undefined;

  return (
    <figure style={FIGURE_STYLE} role="img" aria-label={comparisonLabel(bars, data, unit)}>
      <ResponsiveContainer width="100%" height={chartHeight}>
        <BarChart data={data} margin={CHART_MARGIN} accessibilityLayer={false}>
          {/*
            `accessibilityLayer` is off because Recharts defaults it on in 3.x,
            which turns the inner SVG into a focusable `role="application"`
            with no accessible name of its own — a tab stop announcing an
            unlabelled application inside the `<figure role="img">` above that
            already carries the chart's name (AAP 0.6.5, 0.9.2).
          */}
          <CartesianGrid {...GRID_PROPS} />
          <XAxis
            dataKey="label"
            {...AXIS_LINE_PROPS}
            tick={TICK_PROPS}
            tickMargin={TICK_MARGIN}
          />
          <YAxis
            width={Y_AXIS_WIDTH}
            {...AXIS_LINE_PROPS}
            tick={TICK_PROPS}
            tickMargin={TICK_MARGIN}
            tickFormatter={formatAxisTick}
          />
          <Tooltip
            isAnimationActive={false}
            cursor={TOOLTIP_CURSOR}
            contentStyle={TOOLTIP_STYLE}
            labelStyle={TOOLTIP_LABEL_STYLE}
            itemStyle={TOOLTIP_ITEM_STYLE}
            formatter={formatTooltipValue}
          />
          {bars.length >= LEGEND_MIN_SERIES ? (
            <Legend
              verticalAlign="bottom"
              iconSize={LEGEND_ICON_SIZE}
              wrapperStyle={LEGEND_STYLE}
              labelStyle={LEGEND_LABEL_STYLE}
            />
          ) : null}
          {bars.map((spec) => (
            <Bar
              key={spec.key}
              dataKey={spec.key}
              name={spec.label ?? spec.key}
              fill={resolveBarColor(spec)}
              radius={BAR_RADIUS}
              isAnimationActive={false}
              onClick={clickable ? handleBarClick : undefined}
            />
          ))}
        </BarChart>
      </ResponsiveContainer>
    </figure>
  );
}
