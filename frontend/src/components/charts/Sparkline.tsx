/**
 * Sparkline — the host row's inline trend (AAP 0.6.2, 0.11.1).
 *
 * Plan 0.6.2 fixes this component as a `LineChart` with its axes and tooltip
 * disabled: a fleet-table row has room for the shape of a series and nothing
 * else. Three rules shape everything below.
 *
 * - Every trend cell is one named image, with data or without. Both surfaces
 *   are a `role="img"` wrapper named for the row, and the no-data one names its
 *   state in that same label (`"CPU last hour — no data"`), so a screen reader
 *   hears the same kind of surface in every row and learns from the cell itself
 *   which rows have nothing to draw (AAP 0.6.5, 0.9.2).
 * - A row must never look like a flat zero series. Fewer than two usable
 *   samples cannot describe a trend, and an axis holding one dot reads as a
 *   flat line, so the component renders a muted `no data` note inside the
 *   chart's own footprint instead of a chart (AAP 0.6.4, 0.7.5). The note is
 *   inline text, not the padded `StateMessage` panel: a host row is one line
 *   tall, and an empty trend cell must not stretch it.
 * - A coloured sparkline always means something. The stroke is the status
 *   colour its tone names — `success` for a healthy host, `warning` for a
 *   degraded one, `critical` for a fault, `textMuted` for a row with no state
 *   to claim — so the colour is never decoration. The surrounding row carries
 *   the same state as text, which is what keeps the meaning off colour alone
 *   (AAP 0.7.5).
 *
 * The component is pure and props-fed — no fetch, no query hook, no timer, no
 * socket (AAP 0.4.5). Every colour, length and font comes from `theme.ts`
 * (AAP 0.6.5); the series does not animate, because plan 0.6.3 confines motion
 * to hover and state transitions; and nothing here formats a number or a date,
 * so no locale can change what it renders.
 */
import { useMemo } from 'react';
import type { CSSProperties, ReactElement } from 'react';
import { Line, LineChart, ResponsiveContainer, YAxis } from 'recharts';

import type { SeriesPoint } from '../../api/types';
import { colors, fonts, fontSizes, lineHeight, space, spacePx } from '../../theme';

/**
 * The state a host row reads its trend in — four of the tones its badge already
 * claims (`StatusTone`), so a sparkline never wears a colour the row has not
 * earned: `up` is healthy, `warning` is degraded but still serving, `critical`
 * is a fault, and `neutral` is a row with no state to claim.
 */
export type SparklineTone = 'neutral' | 'up' | 'warning' | 'critical';

/** Props of {@link Sparkline}. */
export interface SparklineProps {
  /** Samples as the metrics endpoint returns them: `[ISO-8601 time, value]`, in any order. */
  data: SeriesPoint[];
  /** Status the row claims; selects the stroke colour. Defaults to `neutral`. */
  tone?: SparklineTone;
  /** Height of the component's box in pixels. Defaults to `DEFAULT_SPARKLINE_HEIGHT`. */
  height?: number;
  /** Width of the component's box: a pixel count or any CSS length. Defaults to `'100%'`. */
  width?: number | string;
  /**
   * Accessible name of the surface, e.g. `"CPU last hour"`. Defaults to
   * `'sparkline'`. The no-data surface appends its state to this name.
   */
  label?: string;
}

/**
 * Stroke colour per tone, from `theme.colors` and nowhere else (AAP 0.6.5). The
 * four are the tokens a host's health is already drawn in, so a green
 * sparkline means what a green badge means and `neutral` is the muted tone of
 * a row that claims no state.
 */
const TONE_COLOR: Record<SparklineTone, string> = {
  neutral: colors.textMuted,
  up: colors.success,
  warning: colors.warning,
  critical: colors.critical,
};

/**
 * Height of the default box: one `spacePx[5]` step (24px), which fits the
 * content of a dense table row without stretching the row.
 */
const DEFAULT_SPARKLINE_HEIGHT = spacePx[5];

/** Width the box takes when the caller names none: the whole table cell. */
const DEFAULT_WIDTH = '100%';

/** Inset around the no-data note, one `space[1]` step, so its text never touches the cell edge. */
const BOX_PADDING = space[1];

/**
 * Fewest samples that describe a trend. One point cannot, and two are what turn
 * a dot into a line (AAP 0.7.5).
 */
const MIN_TREND_SAMPLES = 2;

/**
 * Share of a flat series' value added above and below it to give the line a
 * vertical domain it can be drawn in. A series whose finite values are all
 * equal has no extent of its own, so without a pad the plot would collapse to
 * a single row of pixels; ten per cent either side keeps the line clear of
 * either edge whatever the magnitude.
 */
const FLAT_SERIES_PADDING_RATIO = 0.1;

/**
 * Smallest pad a flat series gets, in the series' own units. A constant zero —
 * or a value whose ratio is finer than a pixel — has no magnitude to take a
 * share of, and an unpadded `[0, 0]` domain gives the plot a zero height, so
 * the pad is floored here instead of vanishing.
 */
const FLAT_SERIES_MIN_PADDING = 1;

/** Accessible name when the caller supplies none. Wording, not a design value. */
const DEFAULT_LABEL = 'sparkline';

/**
 * The empty surface's text. Plan 0.7.5 requires a window with no data to say so
 * rather than draw an empty axis, and this is what the row says.
 */
const NO_DATA_MESSAGE = 'no data';

/**
 * Separator between the row's name and the state a no-data surface adds, the
 * same em dash `MetricChart` joins its accessible name with (`\u2014`).
 */
const EM_DASH = '\u2014';

/**
 * No inset between the component's box and the plot area. Recharts' own default
 * margin is 5px a side, which would take 10 of the 24px height and flatten the
 * very trend the sparkline exists to show; zero is not a design value and needs
 * no token (AAP 0.6.5).
 */
const PLOT_MARGIN = { top: 0, right: 0, bottom: 0, left: 0 } as const;

/**
 * The no-data box: the chart's own height and no more. It is a flex row so the
 * note centres on the chart's line height, and the inset sits inside the box
 * (`boxSizing: 'border-box'`) so the component still spans exactly the width
 * its caller gave it instead of overhanging the table cell by its padding.
 */
const EMPTY_BOX_STYLE: CSSProperties = {
  display: 'flex',
  alignItems: 'center',
  boxSizing: 'border-box',
  paddingInline: BOX_PADDING,
};

/**
 * The no-data note: muted body text at the smallest type step, set on the tight
 * leading, so the cell reads as one line of row-height text rather than as a
 * panel (AAP 0.6.3, 0.6.5).
 *
 * The note cannot wrap. At 768 px the fleet table's Trend cell leaves about
 * 35 px of content box, and the two words need about 43 px on one line, so
 * without `nowrap` the note breaks into two line boxes that stand 30 px tall
 * inside the 24 px box and overhang it. With `nowrap` the note stays on one
 * line, and because it cannot wrap the flex box's min-content width is the note
 * itself, so the table's auto layout gives the Trend column that width — the
 * same trade `NAME_STYLE` and `AGE_STYLE` make in `HostTable`, widening the
 * table into `Table`'s own horizontal scroll region instead of shrinking the
 * text. `nowrap` is a CSS keyword, not a design value, so it needs no token
 * (AAP 0.6.5).
 */
const NO_DATA_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.tight,
  whiteSpace: 'nowrap',
};

/** One plotted sample, ready for the line's `dataKey="v"`. */
interface SparklinePoint {
  /** Sample time in epoch milliseconds — the ordering key, never rendered. */
  t: number;
  /** The sample's value, or `null` where the host reported none, so the line draws a gap. */
  v: number | null;
}

/**
 * Recharts accepts a responsive size as a pixel number or as a percent template
 * type (`Percent`, which its root module does not export). The template type is
 * redeclared here so a caller's width can be narrowed to it by shape rather
 * than asserted.
 */
type PercentSize = `${number}%`;

/** The percent shape `ResponsiveContainer` accepts: digits, an optional fraction, a `%`. */
const PERCENT_LENGTH = /^\d+(?:\.\d+)?%$/;

/** Narrows a caller's CSS length to the percent form Recharts will take as a size. */
function isPercentSize(value: string): value is PercentSize {
  return PERCENT_LENGTH.test(value);
}

/**
 * The width `ResponsiveContainer` is given. The wrapper carries every CSS
 * length the caller may pass (`inlineSize: width`), so the container only needs
 * a number it can use as pixels or a percent: any other length — a viewport
 * unit, an `auto` — leaves it to fill that wrapper at 100%.
 */
function responsiveWidth(width: number | string): number | PercentSize {
  if (typeof width === 'number') {
    return width;
  }
  return isPercentSize(width) ? width : DEFAULT_WIDTH;
}

/**
 * The stroke a tone draws in. The `switch` is exhaustive over `SparklineTone`,
 * so a tone added to the union is a compile error until it is given a colour
 * (AAP 0.14.1); a value that reaches the bundle only at runtime, from a backend
 * newer than this build, narrows to `never` and keeps the muted neutral stroke
 * instead of claiming a status the host has not earned.
 */
function toneStroke(tone: SparklineTone): string {
  switch (tone) {
    case 'neutral':
      return TONE_COLOR.neutral;
    case 'up':
      return TONE_COLOR.up;
    case 'warning':
      return TONE_COLOR.warning;
    case 'critical':
      return TONE_COLOR.critical;
    default: {
      const exhaustiveCheck: never = tone;
      return TONE_COLOR[exhaustiveCheck] ?? TONE_COLOR.neutral;
    }
  }
}

/**
 * Turns wire points into plotted points. Unsorted input is sorted by time — a
 * series handed back out of order would otherwise draw a sawtooth that never
 * happened — a sample whose timestamp cannot be read is dropped because it has
 * no position on the time axis, and a non-finite value becomes `null` so a
 * missing sample draws a gap rather than dropping to zero (`connectNulls` is
 * false, AAP 0.4.5).
 */
function buildPoints(data: readonly SeriesPoint[]): SparklinePoint[] {
  const points: SparklinePoint[] = [];
  for (const [timestamp, value] of data) {
    const at = Date.parse(timestamp);
    if (!Number.isFinite(at)) {
      continue;
    }
    points.push({ t: at, v: Number.isFinite(value) ? value : null });
  }
  return points.sort((left, right) => left.t - right.t);
}

/** Samples a line can be drawn through: everything the host actually reported. */
function countUsable(points: readonly SparklinePoint[]): number {
  let usable = 0;
  for (const point of points) {
    if (point.v !== null) {
      usable += 1;
    }
  }
  return usable;
}

/** Vertical extent the plot maps onto the box, in the series' own units. */
type ValueDomain = readonly [number, number];

/**
 * The y domain the line is plotted against: the series' own lowest and highest
 * finite values, so a narrow variation fills the cell and shows its shape
 * instead of being squashed toward zero by Recharts' implicit `[0, 'auto']`
 * domain. A series whose finite values are all equal has no extent of its own,
 * so it is padded symmetrically around that value — the line then sits through
 * the middle of the box rather than against the top edge, which is how a
 * constant series should read. Only ever called after the usable-sample guard
 * below, so at least two finite values exist and both bounds are finite.
 */
function valueDomain(points: readonly SparklinePoint[]): ValueDomain {
  let min = Number.POSITIVE_INFINITY;
  let max = Number.NEGATIVE_INFINITY;
  for (const point of points) {
    if (point.v === null) {
      continue;
    }
    min = Math.min(min, point.v);
    max = Math.max(max, point.v);
  }
  if (min === max) {
    const pad = Math.max(Math.abs(min) * FLAT_SERIES_PADDING_RATIO, FLAT_SERIES_MIN_PADDING);
    return [min - pad, max + pad];
  }
  return [min, max];
}

/**
 * The host row's sparkline: the trend of one series in the row's status colour,
 * or the `no data` state when fewer than two samples can be drawn.
 */
export function Sparkline({
  data,
  tone = 'neutral',
  height = DEFAULT_SPARKLINE_HEIGHT,
  width = DEFAULT_WIDTH,
  label,
}: SparklineProps): ReactElement {
  const points = useMemo(() => buildPoints(data), [data]);
  const stroke = toneStroke(tone);
  const accessibleName = label === undefined || label === '' ? DEFAULT_LABEL : label;
  const boxStyle: CSSProperties = { minWidth: 0, inlineSize: width };

  // Fewer than two usable samples cannot describe a trend, and an axis whose
  // only dot sits on a baseline reads as a flat zero series — the one thing a
  // row must never show. The surface stays the same named image the drawn
  // trend is, with the state spelled into its name so the cell reports both
  // what it is for and why it is empty. The note inside carries no role of its
  // own: `role="img"` makes its descendants presentational, so a `role="status"`
  // on the note would be ignored while claiming a live region that is never
  // announced. The box is exactly as tall as the chart it stands in for, so an
  // empty trend cell keeps its row's height.
  if (countUsable(points) < MIN_TREND_SAMPLES) {
    return (
      <div
        role="img"
        aria-label={`${accessibleName} ${EM_DASH} ${NO_DATA_MESSAGE}`}
        style={{ ...boxStyle, ...EMPTY_BOX_STYLE, blockSize: height }}
      >
        <span style={NO_DATA_STYLE}>{NO_DATA_MESSAGE}</span>
      </div>
    );
  }

  const domain = valueDomain(points);

  return (
    <div role="img" aria-label={accessibleName} style={{ ...boxStyle, blockSize: height }}>
      <ResponsiveContainer width={responsiveWidth(width)} height={height}>
        <LineChart data={points} margin={PLOT_MARGIN} accessibilityLayer={false}>
          {/*
            No visible XAxis, YAxis, Tooltip, Legend or CartesianGrid: plan
            0.6.2 asks for a line and nothing else. The hidden YAxis below
            renders no axis of its own (`hide`), only the numeric domain; without
            it Recharts falls back to `[0, 'auto']`, which positions a constant
            series against zero and a rounded ceiling — the line then sits at the
            top edge of the cell and a narrow variation is squashed into a few
            pixels. `valueDomain` gives the axis the series' own extent, so a
            flat series draws through the middle of the box and a varying one
            spreads across it. `theme.ts` carries no stroke-width number for an
            SVG series (`chart.series` is the colour map), so the line keeps
            Recharts' 1px default instead of a literal here (AAP 0.6.5).
            `activeDot` is off for the same reason as the tooltip: there is no
            hover state behind a dot to show. `isAnimationActive` is off because
            plan 0.6.3 confines motion to hover and state transitions.
            `accessibilityLayer` is off because Recharts defaults it on in 3.x,
            which makes the inner SVG a focusable `role="application"` with no
            name inside the labelled `role="img"` wrapper above — a tab stop
            that announces an unlabelled application instead of the row's trend
            (AAP 0.6.5, 0.9.2).
          */}
          <YAxis hide domain={domain} />
          <Line
            type="monotone"
            dataKey="v"
            stroke={stroke}
            dot={false}
            activeDot={false}
            connectNulls={false}
            isAnimationActive={false}
          />
        </LineChart>
      </ResponsiveContainer>
    </div>
  );
}
