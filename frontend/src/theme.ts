/**
 * Typed mirror of `src/styles/tokens.css`, the JavaScript half of the design
 * layer contract (AAP 0.6.1, 0.6.3, 0.6.5).
 *
 * `styles/tokens.css` and this file are the only places a colour, spacing,
 * radius, shadow, font or motion value may be written: Recharts, xterm.js and
 * react-force-graph-2d accept JavaScript values rather than CSS custom
 * properties, so charts, the terminal and the topology graph read them here.
 * Values are character-identical to the matching `--fv-*` custom properties; a
 * token changed here is changed in `styles/tokens.css` in the same commit.
 *
 * Ten of the tokens below are an intentional additive extension of AAP 0.6.3:
 * no value the plan's token table fixes is changed, and every 0.6.3 row stands
 * exactly as specified, including the four chart-series colours chosen for its
 * open chart-series row. This file and the `styles/tokens.css` header are the
 * design record that carries the extension, one entry per token here and one
 * table row there:
 *
 * - `--fv-color-link` (`colors.link`, `#60a5fa`) — link text on the dark
 *   surfaces: 7.02:1 on `bg`, 5.75:1 on `surface`, 7.93:1 on `control`, where
 *   the brand fill `--fv-color-primary` is 2.83:1 on `surface`, below the WCAG
 *   AA 4.5:1 minimum for normal-size text.
 * - `--fv-color-warning-text` (`colors.warningText`, `#fbbf24`) — warning
 *   text on the dark surfaces: 10.69:1 on `bg`, 8.76:1 on `surface`, 12.08:1 on
 *   `control`, where the status fill `--fv-color-warning` is 3.56:1 on `bg`.
 * - `--fv-color-critical-text` (`colors.criticalText`, `#f87171`) — critical
 *   text on the dark surfaces: 6.45:1 on `bg`, 5.29:1 on `surface`, 7.29:1 on
 *   `control`, where the status fill `--fv-color-critical` is 2.76:1 on `bg`.
 * - `--fv-color-control` (`colors.control`, `#020617`) — the form-control
 *   fill, one step below `--fv-color-surface` so a field inside a panel has a
 *   well of its own; text `#e2e8f0` 16.36:1 and muted text `#94a3b8` 7.87:1 on
 *   the fill.
 * - `--fv-border-width` (`borderWidth`, `1px`) — the rule width of a form
 *   control's edge: not a colour, so no contrast ratio; its own token because a
 *   rule width is a layout length rather than a spacing step.
 * - `--fv-font-weight-regular` (`fontWeights.regular`, `400`) — the body and
 *   resting text weight that carries no emphasis; a weight is a unitless
 *   number, so no contrast ratio.
 * - `--fv-font-weight-semibold` (`fontWeights.semibold`, `600`) — the
 *   emphasised weight: the active nav link, table headers, the fleet total row
 *   and the token-reveal warning; a weight is a unitless number, so no
 *   contrast ratio.
 * - `--fv-outline-offset` (`outlineOffset.outward`, `2px`) — the offset the
 *   global `*:focus-visible` rule draws its ring at outside the focused box; a
 *   length, so no contrast ratio.
 * - `--fv-outline-offset-inset` (`outlineOffset.inset`, `-2px`) — the inset
 *   twin of that offset, for focusable boxes a horizontal scroller would clip
 *   the ring on; a length, so no contrast ratio.
 * - `--fv-tracking-wide` (`tracking.wide`, `0.04em`) — the letter spacing of
 *   the uppercase table-header band; a typographic tracking value, so no
 *   contrast ratio.
 *
 * 6. Text contrast: the 4.5:1 floor is this design layer's own chosen constraint
 *    (WCAG AA for normal-size text), not an AAP requirement — an accessibility
 *    audit is out of scope (plan 0.9.2), and this design record is where the rule
 *    lives. Every tone defined here for text clears 4.5:1 on each dark surface it
 *    is drawn on — --fv-color-bg, --fv-color-surface and --fv-color-control:
 *    --fv-color-text 14.48/11.87/16.36, --fv-color-text-muted 6.96/5.71/7.87,
 *    --fv-color-link 7.02/5.75/7.93, --fv-color-critical-text 6.45/5.29/7.29 and
 *    --fv-color-warning-text 10.69/8.76/12.08 (bg/surface/control). A search-hit
 *    fill built as --fv-color-primary at 22% over --fv-color-surface keeps
 *    --fv-color-text at 9.7:1, above the same floor. A token change that takes any
 *    of these below 4.5:1 departs from this design record.
 */
import type { ITheme } from '@xterm/xterm';

/** Core palette — `--fv-color-*`. One dark theme only (AAP 0.9.2). */
export const colors = {
  primary: '#2563eb',
  /**
   * The brand tone for LINK text on the dark surfaces. `primary` is the brand
   * fill and measures 2.83:1 on `surface`, below the 4.5:1 WCAG AA minimum for
   * normal-size text, while this tone measures 7.02:1 on `bg`, 5.75:1 on
   * `surface` and 7.93:1 on `control`.
   */
  link: '#60a5fa',
  success: '#15803d',
  warning: '#b45309',
  /**
   * The warning tone for TEXT on the dark surfaces. `warning` is the status
   * fill and measures 3.56:1 on `bg`, below the 4.5:1 WCAG AA minimum for
   * normal-size text, while this tone measures 10.69:1 on `bg`, 8.76:1 on
   * `surface` and 12.08:1 on `control`. Amber-400, distinct from every
   * `chartColors` series (the disk series is amber-500, #f59e0b), so a series
   * colour still never doubles as a status tone.
   */
  warningText: '#fbbf24',
  critical: '#b91c1c',
  /**
   * The critical tone for TEXT on the dark surfaces. `critical` is the status
   * fill and measures 2.76:1 on `bg`, below the 4.5:1 WCAG AA minimum for
   * normal-size text, while this tone measures 6.45:1 on `bg`, 5.29:1 on
   * `surface` and 7.29:1 on `control`.
   */
  criticalText: '#f87171',
  neutral: '#475569',
  bg: '#0f172a',
  surface: '#1e293b',
  /**
   * The fill of a form control, one step below `surface` (which `Card` paints)
   * so a field inside a panel reads as a well of its own instead of the panel's
   * exact fill. Tailwind slate-950, the same family as `bg` slate-900,
   * `surface` slate-800 and `border` slate-700. `text` measures 16.36:1 on this
   * fill and `textMuted` 7.87:1, both clear of the WCAG AA 4.5:1 minimum.
   */
  control: '#020617',
  border: '#334155',
  text: '#e2e8f0',
  textMuted: '#94a3b8',
} as const;

export type ColorToken = keyof typeof colors;

/**
 * One colour per metric family — `--fv-chart-cpu|mem|disk|net`, identical on
 * every screen. None repeats a status colour: a red badge always means
 * something is wrong (AAP 0.7.5).
 */
export const chartColors = {
  cpu: '#38bdf8',
  mem: '#a78bfa',
  disk: '#f59e0b',
  net: '#34d399',
} as const;

export type ChartSeries = keyof typeof chartColors;

/**
 * Eight spacing steps — `--fv-space-1..8`. `space` holds CSS lengths for style
 * objects; `spacePx` holds the same scale as numbers for canvas maths in the
 * topology graph.
 */
export const space = {
  1: '4px',
  2: '8px',
  3: '12px',
  4: '16px',
  5: '24px',
  6: '32px',
  7: '48px',
  8: '64px',
} as const;

export const spacePx = {
  1: 4,
  2: 8,
  3: 12,
  4: 16,
  5: 24,
  6: 32,
  7: 48,
  8: 64,
} as const;

export type SpaceStep = keyof typeof space;

/** Font stacks — `--fv-font-body` and `--fv-font-mono`, byte-identical. */
export const fonts = {
  body: "system-ui, -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, 'Helvetica Neue', Arial, sans-serif",
  mono: "ui-monospace, SFMono-Regular, 'SF Mono', Menlo, Consolas, 'Liberation Mono', 'Courier New', monospace",
} as const;

export type FontToken = keyof typeof fonts;

/** Type scale — `--fv-text-xs..xl`; `fontSizePx` is the same scale as numbers. */
export const fontSizes = {
  xs: '12px',
  sm: '14px',
  md: '16px',
  lg: '20px',
  xl: '24px',
} as const;

export const fontSizePx = {
  xs: 12,
  sm: 14,
  md: 16,
  lg: 20,
  xl: 24,
} as const;

export type FontSizeToken = keyof typeof fontSizes;

/** Unitless line-height multipliers — `--fv-leading-tight` / `--fv-leading-normal`. */
export const lineHeight = {
  tight: 1.25,
  normal: 1.5,
} as const;

export type LineHeightToken = keyof typeof lineHeight;

/**
 * Font weights — `--fv-font-weight-regular` / `--fv-font-weight-semibold`. A
 * weight is a unitless number, so it carries no contrast ratio.
 */
export const fontWeights = {
  regular: 400,
  semibold: 600,
} as const;

export type FontWeightToken = keyof typeof fontWeights;

/**
 * Letter spacing — mirrors `--fv-tracking-wide`, the tracking of the uppercase
 * table-header band. A typographic value, so it carries no contrast ratio, and
 * it exists so no component writes `0.04em` (AAP 0.6.5).
 */
export const tracking = {
  wide: '0.04em',
} as const;

export type TrackingToken = keyof typeof tracking;

/** Corner radii — `--fv-radius-sm|md|lg`. */
export const radii = {
  sm: '4px',
  md: '8px',
  lg: '12px',
} as const;

export type RadiusToken = keyof typeof radii;

/**
 * The one rule width a form control's edge is drawn at — mirrors
 * `--fv-border-width`. It is deliberately its own token because a rule width is
 * a layout length rather than a spacing step, and it exists so no component
 * writes `1px`: AAP 0.6.5 keeps value literals in `styles/tokens.css` and this
 * file, never in a component. It is a length, not a colour, so it carries no
 * contrast ratio.
 */
export const borderWidth = '1px' as const;

/**
 * Focus-ring offsets — mirrors `--fv-outline-offset` (`outward`) and
 * `--fv-outline-offset-inset` (`inset`). The global `*:focus-visible` rule of
 * `styles/tokens.css` draws its ring `outward` outside the focused box; the
 * `inset` twin keeps the same ring inside a box a horizontal scroller would
 * clip it on, such as a table row or the table's own scroll region. A length,
 * so it carries no contrast ratio, and it exists so no component writes `-2px`
 * (AAP 0.6.5).
 */
export const outlineOffset = {
  outward: '2px',
  inset: '-2px',
} as const;

export type OutlineOffsetToken = keyof typeof outlineOffset;

/** Elevation — `--fv-shadow-1|2`. */
export const shadows = {
  1: '0 1px 2px rgba(0, 0, 0, 0.45), 0 1px 3px rgba(0, 0, 0, 0.3)',
  2: '0 8px 24px rgba(0, 0, 0, 0.5), 0 2px 6px rgba(0, 0, 0, 0.35)',
} as const;

export type ShadowToken = keyof typeof shadows;

/** Layering contract every primitive honours — `--fv-z-sticky|dialog|toast`. */
export const zIndex = {
  sticky: 10,
  dialog: 100,
  toast: 1000,
} as const;

export type ZIndexLayer = keyof typeof zIndex;

/** Hover and state transitions only, never on data — `--fv-transition-fast`. */
export const transition = '120ms ease-out' as const;

/**
 * Expands a six-digit hex token to `rgba()` so translucent derivations stay
 * tied to the palette instead of introducing a second colour literal.
 */
function withAlpha(hex: string, alpha: number): string {
  const value = hex.replace('#', '');
  const red = Number.parseInt(value.slice(0, 2), 16);
  const green = Number.parseInt(value.slice(2, 4), 16);
  const blue = Number.parseInt(value.slice(4, 6), 16);
  return `rgba(${red}, ${green}, ${blue}, ${alpha})`;
}

/**
 * xterm.js theme. The ANSI palette is the dashboard's token set so a shell
 * reads as part of the dashboard rather than as a second colour scheme. The
 * tokens carry one shade per hue, so the bright ANSI slots reuse the base
 * token; selection is `primary` at 35% over `surface`.
 */
export const xtermTheme = {
  background: colors.bg,
  foreground: colors.text,
  cursor: colors.primary,
  cursorAccent: colors.bg,
  selectionBackground: withAlpha(colors.primary, 0.35),
  black: colors.bg,
  red: colors.critical,
  green: colors.success,
  yellow: colors.warning,
  blue: chartColors.cpu,
  magenta: chartColors.mem,
  cyan: chartColors.net,
  white: colors.text,
  brightBlack: colors.textMuted,
  brightRed: colors.critical,
  brightGreen: colors.success,
  brightYellow: colors.warning,
  brightBlue: chartColors.cpu,
  brightMagenta: chartColors.mem,
  brightCyan: chartColors.net,
  brightWhite: colors.text,
} as const satisfies ITheme;

/**
 * react-force-graph-2d palette (`TopologyGraph`). `staleOpacity` and
 * `downOpacity` dim a host that stopped reporting instead of removing it, so
 * the node keeps its last known ports with a visible staleness marker
 * (AAP 0.7.5, 0.10.2 feature 8).
 */
export const graphPalette = {
  background: colors.bg,
  hostUp: colors.success,
  hostDegraded: colors.warning,
  hostDown: colors.critical,
  hostUnknown: colors.neutral,
  external: colors.textMuted,
  link: colors.border,
  linkHighlight: colors.primary,
  label: colors.text,
  labelFont: fonts.body,
  labelFontSize: fontSizePx.sm,
  staleOpacity: 0.45,
  downOpacity: 0.45,
} as const;

/**
 * Recharts chrome for `MetricChart` and its siblings: grid, axis, tick,
 * tooltip and the alert threshold `ReferenceLine` all come from here, so no
 * chart component writes a colour or a dash pattern (AAP 0.6.4 gap 1).
 */
export const chart = {
  grid: { stroke: colors.border, strokeDasharray: '3 3' },
  axis: { stroke: colors.border },
  tick: {
    fill: colors.textMuted,
    fontSize: fontSizePx.xs,
    fontFamily: fonts.body,
  },
  tooltip: {
    background: colors.surface,
    border: `1px solid ${colors.border}`,
    color: colors.text,
  },
  threshold: { stroke: colors.critical, strokeDasharray: '4 4' },
  series: chartColors,
  /**
   * The partner of a family's own series in a chart that carries two
   * directions of one metric — network `received` and `sent`. The family token
   * paints the primary series, so the second takes the muted text tone plus a
   * dash: two channels that separate the pair without relying on a hue that is
   * almost the family's own, and that keep both visible where the two
   * directions hold the same values and their curves lie on top of each other.
   */
  secondarySeries: { color: colors.textMuted, strokeDasharray: '8 4' },
} as const;
