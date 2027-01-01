/**
 * Availability summary panel of the Uptime & SLA screen (plan 0.7.5, 0.7.1,
 * 0.11.1).
 *
 * The panel answers one question — how available was this scope over the
 * selected window — with the three figures the plan names: availability
 * percent, downtime and incident count. It is also the folder's single
 * formatter home: `SlaReportTable` and `UptimePage` import `formatPercent`,
 * `formatAvailabilityPercent`, `formatTargetPercent`, `formatDurationSeconds`
 * and `formatCount` from here, so no second spelling of a percentage or a
 * duration can drift between the summary and the table beneath it.
 *
 * - An availability percentage is printed with `formatAvailabilityPercent`,
 *   never with the fixed-decimal `formatPercent`: it shows the smallest number
 *   of decimals at which the printed figure compares to the target the same
 *   way the raw value does, so 99.8970 % against a 99.9 % target reads
 *   `99.897%` beside "Below target" rather than a rounded `99.90%` that looks
 *   like it meets the target. The verdict stays the raw comparison, which is
 *   what makes the figure and the verdict agree by construction. When that raw
 *   comparison falls short the value and its "Below target" line both carry
 *   `colors.criticalText` (the tint the SLA table's availability cells use),
 *   while a figure meeting the target keeps `colors.text` and a muted
 *   "Meets target" line; the verdict stays in the DOM as text, so colour is
 *   never the only cue.
 * - The target itself is printed with `formatTargetPercent`, which widens past
 *   one decimal only when the target needs it (`99.9%`, but `99.95%`), so a
 *   two-decimal target is never shown as `100.0%`.
 *
 * Four facts the panel states rather than leaving an operator to guess:
 *
 * - The figures come from the availability intervals in `host_status_events`,
 *   never from sample counts (plan 0.4.4, 0.7.2): an ingest gap is not an
 *   outage, while a stalled agent's silence is.
 * - The Downtime figure is the judged window's unavailable time — its total
 *   seconds minus the seconds availability intervals cover as up — which is
 *   the rule the SLA report's `downtime_seconds` uses, so the summary and the
 *   table beneath it state one number for one window. It is deliberately not
 *   `totals.down_seconds`: that field sums recorded `down` intervals only,
 *   while host-time inside the judged window that no interval covers (the span
 *   before a newly enrolled host's first report, say) is in neither
 *   `up_seconds` nor `down_seconds` and still counts in the denominator the
 *   availability percentage divides by. Pairing that field with the percentage
 *   would read `0s` of downtime beside a figure below 100 % and leave the
 *   whole of it to the SLA table's row.
 * - The contractual per-host figures with the target comparison live in the
 *   SLA report table below, so an operator knows which number is the contract
 *   (plan 0.7.5).
 * - Silencing an alert suppresses notification delivery only: the host's
 *   downtime still counts here and in the SLA report, because silencing is the
 *   only suppression the product has and there are no maintenance windows
 *   (plan 0.9.2).
 *
 * The component is presentational. `UptimePage` owns the queries and passes
 * the totals and the incident count in, so this module imports no query hook,
 * holds no state and no effect, and keeps no copy of its props. That is also
 * why the window type is declared structurally below instead of importing
 * `api/queries.ts`: no presentational panel pulls the query layer into its
 * module graph.
 *
 * No chart lives here — the trend belongs to the charts folder and this panel
 * is figures (plan 0.6.2). Every colour, spacing, font size and line height
 * comes from `theme.ts`; this file writes no design literal of its own (plan
 * 0.6.5).
 */
import type { CSSProperties, ReactElement } from 'react';

import type { UptimeTotals } from '../../api/types';
import { Card } from '../../components/ui/Card';
import { StateMessage } from '../../components/ui/StateMessage';
import { colors, fonts, fontSizes, lineHeight, space } from '../../theme';

/* ============================================================================
 * Number formatting — the folder's only formatters
 * ========================================================================== */

/** Rendered in place of a figure that cannot be computed. */
const EM_DASH = '—';

const SECONDS_PER_MINUTE = 60;
const SECONDS_PER_HOUR = 3600;
const SECONDS_PER_DAY = 86400;

/**
 * Largest-first duration units for the compact format. The seconds step has no
 * divisor of its own, which is what makes it the remainder.
 */
const DURATION_UNITS: readonly (readonly [number, string])[] = [
  [SECONDS_PER_DAY, 'd'],
  [SECONDS_PER_HOUR, 'h'],
  [SECONDS_PER_MINUTE, 'm'],
  [1, 's'],
];

/**
 * Integer grouping for counts. The locale is pinned because the dashboard is
 * single-locale (plan 0.9.2 excludes internationalisation) and the folder's
 * examples — `0`, `1,204` — are comma-grouped.
 */
const COUNT_FORMAT = new Intl.NumberFormat('en-US', { maximumFractionDigits: 0 });

/**
 * UTC bounds of a window. `dateStyle` and `timeStyle` cannot be combined with
 * a `timeZoneName` component option, so the zone is appended as text where a
 * bound is rendered.
 */
const WINDOW_BOUND_FORMAT = new Intl.DateTimeFormat('en-US', {
  dateStyle: 'medium',
  timeStyle: 'short',
  timeZone: 'UTC',
});

/**
 * A percentage with no space before the sign, rounded to a fixed number of
 * decimals: `99.94%`, `100.00%`, `0.00%`. `null`, `undefined` and any
 * non-finite value render `—` rather than `NaN%`, so a figure the server could
 * not compute never reads as a real one. Availability percentages judged
 * against a report target go through {@link formatAvailabilityPercent} instead,
 * which picks a precision that cannot contradict the verdict.
 */
export function formatPercent(value: number | null | undefined, digits = 2): string {
  if (typeof value !== 'number' || !Number.isFinite(value)) {
    return EM_DASH;
  }
  // `toFixed` raises for a digit count outside 0–100; an out-of-range request
  // falls back to the two decimals the contract names instead of throwing
  // during render.
  const precision = Number.isInteger(digits) && digits >= 0 && digits <= 100 ? digits : 2;
  return `${value.toFixed(precision)}%`;
}

/**
 * Decimals an availability figure starts at: the two the folder has always
 * shown, so an ordinary value (`99.75%`, `100.00%`, `99.88%`) reads unchanged.
 */
const AVAILABILITY_MIN_DECIMALS = 2;

/**
 * Most decimals an availability figure may take to agree with its verdict.
 * `toFixed` itself accepts up to 100, and 20 is the widest span over which a
 * double's decimal expansion still carries meaning (a double holds about 17
 * significant digits). A raw availability so close to the target that even 20
 * decimals round across it — within 1e-20 — is printed at this bound rather
 * than never rendering; the verdict remains the raw comparison.
 */
const AVAILABILITY_MAX_DECIMALS = 20;

/** Decimals a target is printed with at minimum: the one `Target 99.9%` has always had. */
const TARGET_MIN_DECIMALS = 1;

/**
 * Most decimals a target is printed with to represent it exactly. Six is past
 * any percentage an operator types into the target field (`99.95`, `99.999`);
 * a target no width in this span represents exactly falls back to one decimal.
 */
const TARGET_MAX_DECIMALS = 6;

/**
 * An availability percentage printed at a precision that agrees with the
 * report's target verdict.
 *
 * A row is judged on the raw value — `value >= target`, the comparison the SLA
 * table's `isMeetingTarget` and the summary's own `meetsTarget` both make —
 * while the printed figure is rounded. Rounding 99.8970 to two decimals yields
 * `99.90%`, which reads as meeting a 99.9 % target the row is judged below.
 * This formatter therefore picks the smallest number of decimals, starting at
 * two, at which the rounded figure compares to `target` the same way the raw
 * value does, and returns `${value.toFixed(digits)}%`. Ordinary values are
 * unchanged (`99.75` against 99.9 -> `99.75%`, `100` against 99.9 ->
 * `100.00%`), while `99.897` against 99.9 renders `99.897%` (99.897 < 99.9,
 * agreeing with the verdict) and `99.8999` renders `99.8999%`. The search is
 * bounded by `AVAILABILITY_MAX_DECIMALS` (20); a non-finite value renders `—`.
 */
export function formatAvailabilityPercent(
  value: number | null | undefined,
  target: number,
): string {
  if (typeof value !== 'number' || !Number.isFinite(value)) {
    return EM_DASH;
  }
  const rawMeetsTarget = value >= target;
  for (let digits = AVAILABILITY_MIN_DECIMALS; digits <= AVAILABILITY_MAX_DECIMALS; digits += 1) {
    if ((Number(value.toFixed(digits)) >= target) === rawMeetsTarget) {
      return `${value.toFixed(digits)}%`;
    }
  }
  return `${value.toFixed(AVAILABILITY_MAX_DECIMALS)}%`;
}

/**
 * A target percentage printed at the narrowest width that represents it
 * exactly.
 *
 * The target is echoed in three places — the page's "Target in use" context
 * line, the summary's target note and the SLA table's header note. A fixed one
 * decimal rounds a two-decimal target (`99.95`) to `100.0%`, stating a target
 * nobody entered; this formatter prints the smallest number of decimals from
 * one up to `TARGET_MAX_DECIMALS` (six) at which the printed figure equals the
 * target's own value: `99.9` -> `99.9%`, `99.5` -> `99.5%`, `100` -> `100.0%`,
 * `99.95` -> `99.95%`, `99.99` -> `99.99%`. A target that no width in that span
 * represents exactly falls back to one decimal, and a non-finite target renders
 * `—`.
 */
export function formatTargetPercent(target: number): string {
  if (!Number.isFinite(target)) {
    return EM_DASH;
  }
  for (let digits = TARGET_MIN_DECIMALS; digits <= TARGET_MAX_DECIMALS; digits += 1) {
    if (Number(target.toFixed(digits)) === target) {
      return `${target.toFixed(digits)}%`;
    }
  }
  return formatPercent(target, TARGET_MIN_DECIMALS);
}

/**
 * A duration as at most two of the largest units, with no space between a
 * value and its unit: `0s`, `45s`, `12m 5s`, `1h 12m`, `1d 2h`. Parts are
 * floored, so a part-second never rounds a duration past its real length, and
 * zero-valued units are skipped, which is why 3,600 seconds is `1h` rather
 * than `1h 0m`. A negative or non-finite duration renders `—`.
 */
export function formatDurationSeconds(totalSeconds: number | null | undefined): string {
  if (typeof totalSeconds !== 'number' || !Number.isFinite(totalSeconds) || totalSeconds < 0) {
    return EM_DASH;
  }
  let remaining = Math.floor(totalSeconds);
  const parts: string[] = [];
  for (const [size, suffix] of DURATION_UNITS) {
    const count = Math.floor(remaining / size);
    if (count > 0) {
      parts.push(`${count}${suffix}`);
      remaining -= count * size;
    }
    if (parts.length === 2) {
      break;
    }
  }
  return parts.length === 0 ? '0s' : parts.join(' ');
}

/** A whole count with grouping: `0`, `1,204`. A non-finite value renders `—`. */
export function formatCount(value: number | null | undefined): string {
  if (typeof value !== 'number' || !Number.isFinite(value)) {
    return EM_DASH;
  }
  return COUNT_FORMAT.format(value);
}

/* ============================================================================
 * Window helpers — display only, deliberately not exported
 * ========================================================================== */

/** One window bound in UTC; a bound that cannot be parsed is shown as given. */
function formatWindowBound(value: string): string {
  const ms = Date.parse(value);
  if (Number.isNaN(ms)) {
    return value;
  }
  return `${WINDOW_BOUND_FORMAT.format(new Date(ms))} UTC`;
}

/** The resolved window as text, or `null` when the page passed none. */
function formatWindow(requestedWindow: UptimeWindow | undefined): string | null {
  if (requestedWindow === undefined) {
    return null;
  }
  return `${formatWindowBound(requestedWindow.from)} → ${formatWindowBound(requestedWindow.to)}`;
}

/**
 * Seconds the resolved window covers, or `null` when it cannot be measured —
 * an unparseable bound, or a window that ends before it starts. Used only for
 * the panel heading and never for a figure: the figures are the server's
 * totals.
 */
function windowSpanSeconds(requestedWindow: UptimeWindow | undefined): number | null {
  if (requestedWindow === undefined) {
    return null;
  }
  const fromMs = Date.parse(requestedWindow.from);
  const toMs = Date.parse(requestedWindow.to);
  if (Number.isNaN(fromMs) || Number.isNaN(toMs) || toMs < fromMs) {
    return null;
  }
  return (toMs - fromMs) / 1000;
}

/* ============================================================================
 * Props
 * ========================================================================== */

/**
 * The resolved `from`/`to` window, structurally the `TimeWindow` interface
 * `api/queries.ts` declares. Declared here so this panel never imports the
 * query layer.
 */
export interface UptimeWindow {
  from: string;
  to: string;
}

/**
 * Props of {@link UptimeSummary}. Every figure arrives already fetched: the
 * panel renders what it is handed and asks for nothing.
 */
export interface UptimeSummaryProps {
  /**
   * Interval-derived totals from `GET /api/v1/uptime` (`UptimeResponse.totals`).
   * Absent until the first response arrives, which is the loading state while
   * `loading` is set and the empty state once it is not. The panel's Downtime
   * figure is derived from these totals as the judged window's width minus its
   * up seconds — the rule the SLA report's `downtime_seconds` uses — and never
   * read from `down_seconds`, which counts recorded down intervals only.
   */
  totals?: UptimeTotals;
  /**
   * Incidents inside the window, taken from `GET /api/v1/reports/sla`'s
   * `fleet.incident_count`.
   *
   * `GET /api/v1/uptime` cannot supply it: that response's `totals` carries
   * only `up_seconds`, `down_seconds`, `total_seconds` and
   * `availability_percent` (plan 0.7.3, `backend/app/schemas/uptime.py`). The
   * SLA report is the other interval-derived source (plan 0.4.6), so the count
   * is read from there and is never guessed from `intervals.length`.
   */
  incidentCount?: number;
  /** The target percentage the report was requested with, echoed for context. */
  target: number;
  /** The resolved window the page requested. */
  window?: UptimeWindow;
  /** Display name of the scope the figures cover; `Fleet` when none is given. */
  hostLabel?: string;
  /** True while a request is in flight; with no totals yet the panel shows `loading`. */
  loading?: boolean;
  /** Failure message of the last request; when set the panel shows the error state. */
  error?: string | null;
  /** Retry handler wired to the error state's action. */
  onRetry?: () => void;
}

/* ============================================================================
 * Styles — every value is a `theme.ts` token (plan 0.6.5)
 * ========================================================================== */

const BODY_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[4],
  minWidth: 0,
};

/** Carries the figure group's accessible name around the definition list. */
const GROUP_STYLE: CSSProperties = { minWidth: 0 };

const LIST_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  gap: space[5],
  margin: 0,
  padding: 0,
  minWidth: 0,
};

/**
 * One figure. `flex: 1 1 auto` lets three figures share a wide panel evenly
 * while still wrapping to a second row when the panel is narrow enough that
 * the value text would be clipped.
 */
const FIGURE_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[2],
  flex: '1 1 auto',
  minWidth: 0,
};

const LABEL_STYLE: CSSProperties = {
  margin: 0,
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.tight,
};

const VALUE_CELL_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[1],
  // A `dd` is indented by the browser's own stylesheet; the figure cell resets
  // it so label and value align at the same inline start.
  margin: 0,
  minWidth: 0,
};

/** The visually dominant text of a figure. */
const VALUE_STYLE: CSSProperties = {
  fontFamily: fonts.body,
  fontSize: fontSizes.xl,
  lineHeight: lineHeight.tight,
  color: colors.text,
  // Tabular figures keep a live-updating percentage from shifting width.
  fontVariantNumeric: 'tabular-nums',
  overflowWrap: 'break-word',
};

const DETAIL_STYLE: CSSProperties = {
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.normal,
  color: colors.textMuted,
};

/** The scope label in the card header's trailing slot. */
const SCOPE_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.tight,
};

const CONTEXT_STYLE: CSSProperties = {
  margin: 0,
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  overflowWrap: 'break-word',
};

const NOTES_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[2],
  minWidth: 0,
};

const NOTE_STYLE: CSSProperties = {
  margin: 0,
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  overflowWrap: 'break-word',
};

/* ============================================================================
 * Figures and the panel
 * ========================================================================== */

/**
 * Unavailable seconds of the judged window: the host-time `totals` measures
 * against minus the seconds availability intervals cover as up.
 *
 * This is the rule the SLA report's `downtime_seconds` uses
 * (`total_seconds - available_seconds`), so the summary figure and the SLA
 * table's row state one number for one window. `totals.down_seconds` is not
 * it: that field sums recorded `down` intervals only, and the host-time inside
 * the judged window that no interval covers — the span before a newly enrolled
 * host's first report, say — is in neither `up_seconds` nor `down_seconds`
 * while still counting in `total_seconds`, which is the denominator the
 * availability percentage beside this figure divides by.
 *
 * `undefined` when either operand is not finite, so the figure renders `—`
 * rather than `NaN` or a negative duration.
 */
function unavailableSeconds(totals: UptimeTotals): number | undefined {
  if (!Number.isFinite(totals.total_seconds) || !Number.isFinite(totals.up_seconds)) {
    return undefined;
  }
  // `up_seconds` can only exceed `total_seconds` if the two figures did not
  // describe one window; clamping keeps the figure a real duration rather than
  // a negative one the formatter would turn into `—`.
  return Math.max(0, totals.total_seconds - totals.up_seconds);
}

/** Props of the private {@link Figure} element: one term and its value. */
interface FigureProps {
  /** The `<dt>` label naming the figure. */
  label: string;
  /** The figure itself, already formatted, as text. */
  value: string;
  /** Secondary line beneath the value, e.g. the rounded minutes of downtime. */
  detail?: string;
  /** Colour of the value; defaults to `colors.text`. */
  valueColor?: string;
  /** Colour of the detail line; defaults to `colors.textMuted`. */
  detailColor?: string;
}

/**
 * One labelled figure: a `<dt>` label over a visually dominant `<dd>` value,
 * optionally with a muted detail line. The wrapper `div` is what HTML allows
 * inside a `<dl>` to group a term with its definition.
 */
function Figure({
  label,
  value,
  detail,
  valueColor = colors.text,
  detailColor = colors.textMuted,
}: FigureProps): ReactElement {
  return (
    <div style={FIGURE_STYLE}>
      <dt style={LABEL_STYLE}>{label}</dt>
      <dd style={VALUE_CELL_STYLE}>
        <span style={{ ...VALUE_STYLE, color: valueColor }}>{value}</span>
        {detail === undefined ? null : (
          <span style={{ ...DETAIL_STYLE, color: detailColor }}>{detail}</span>
        )}
      </dd>
    </div>
  );
}

/**
 * Availability summary: three figures over the selected window, the context
 * they were computed for, and the rules an operator must not have to guess —
 * intervals are the source, downtime is the window's unavailable time (its
 * total minus its up seconds, the rule the SLA report's `downtime_seconds`
 * uses), and silencing suppresses delivery only.
 *
 * Four states, in order of precedence: a failed request, a first load with no
 * totals yet, a window with no totals at all, and the figures. A healthy
 * window is the fourth state, never the empty one: it reads `100.00%` with
 * `0s` of downtime and `0` incidents.
 */
export function UptimeSummary(props: UptimeSummaryProps): ReactElement {
  // `window` leaves the props object under a longer name so the global
  // `window` stays readable inside this component.
  const {
    totals,
    incidentCount,
    target,
    window: requestedWindow,
    hostLabel,
    loading = false,
    error = null,
    onRetry,
  } = props;

  const scopeLabel = hostLabel === undefined || hostLabel === '' ? 'Fleet' : hostLabel;
  const windowText = formatWindow(requestedWindow);
  const spanSeconds = windowSpanSeconds(requestedWindow);
  const title =
    spanSeconds === null
      ? 'Availability'
      : `Availability, last ${formatDurationSeconds(spanSeconds)}`;
  const groupLabel =
    windowText === null
      ? `Availability figures for ${scopeLabel}`
      : `Availability figures for ${scopeLabel}, ${windowText}`;

  const errorMessage = error === null || error === '' ? null : error;
  const targetText = `Availability target ${formatTargetPercent(target)} — a report parameter, not a stored commitment`;
  const contextText = windowText === null ? targetText : `Window ${windowText} · ${targetText}`;

  let content: ReactElement;
  if (errorMessage !== null) {
    content = <StateMessage kind="error" message={errorMessage} onRetry={onRetry} />;
  } else if (totals === undefined && loading) {
    content = <StateMessage kind="loading" message="Loading availability totals…" />;
  } else if (totals === undefined) {
    content = <StateMessage kind="empty" message="No availability recorded for this window" />;
  } else {
    const percentFinite = Number.isFinite(totals.availability_percent);
    const meetsTarget = percentFinite && totals.availability_percent >= target;
    // A finite availability below the target carries the critical text tone on
    // its verdict line as well as its value, the same tint the SLA table's
    // availability cells use; a figure meeting the target keeps the muted
    // detail tone because the design layer has no success-text token.
    const belowTarget = percentFinite && !meetsTarget;
    // The same figure the SLA table's downtime column carries, derived from the
    // totals the availability percentage beside it is computed from.
    const downtimeSeconds = unavailableSeconds(totals);
    const downtimeMinutesDetail =
      downtimeSeconds !== undefined && downtimeSeconds >= SECONDS_PER_MINUTE
        ? `≈ ${Math.round(downtimeSeconds / SECONDS_PER_MINUTE)} min`
        : undefined;

    content = (
      <div
        role="group"
        aria-label={groupLabel}
        aria-busy={loading ? true : undefined}
        style={GROUP_STYLE}
      >
        <dl style={LIST_STYLE}>
          <Figure
            label="Availability"
            // Printed at a precision that agrees with the raw comparison the
            // verdict makes, so the figure and "Below target" cannot contradict
            // each other.
            value={formatAvailabilityPercent(totals.availability_percent, target)}
            // The verdict is text, so nothing relies on colour alone; the tint
            // reinforces it with the readable critical tone (`colors.critical`
            // measures 2.76:1 on the dark surfaces and is a status fill only).
            // The verdict line beneath the figure carries the same tone when
            // the figure is below target, and stays muted when it meets it.
            detail={percentFinite ? (meetsTarget ? 'Meets target' : 'Below target') : undefined}
            valueColor={belowTarget ? colors.criticalText : colors.text}
            detailColor={belowTarget ? colors.criticalText : colors.textMuted}
          />
          <Figure
            label="Downtime"
            value={formatDurationSeconds(downtimeSeconds)}
            detail={downtimeMinutesDetail}
          />
          <Figure label="Incidents" value={formatCount(incidentCount)} />
        </dl>
      </div>
    );
  }

  return (
    <Card title={title} actions={<span style={SCOPE_STYLE}>{scopeLabel}</span>}>
      <div style={BODY_STYLE}>
        {content}
        <p style={CONTEXT_STYLE}>{contextText}</p>
        <div style={NOTES_STYLE}>
          <p style={NOTE_STYLE}>
            Availability is derived from host availability intervals (host_status_events) for the
            selected window, not from sample counts. The contractual per-host figures with the
            target comparison are in the SLA report table below.
          </p>
          <p style={NOTE_STYLE}>
            Silencing an alert suppresses notification delivery only; the host’s downtime still
            counts here and in the SLA report.
          </p>
        </div>
      </div>
    </Card>
  );
}
