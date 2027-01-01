/**
 * Deployment time formatting — the one duration policy and the one timestamp
 * format every deployment surface reads from (plan 0.7.5, 0.14.2).
 *
 * Three screens describe the same deployment record: the progress panel
 * (`DeploymentProgress`), the history table (`DeploymentTable`) and the host
 * tab's current-commit card (`DeploymentsTab`). Each of them used to format the
 * record itself — one rounding the span while another truncated it, one leaving
 * the locale unset while another pinned it — so the same run could read
 * `Duration 1s` on the output card and `0s` in its own history row, and its
 * start time could read two ways on one screen. Both values now come from here,
 * so one record cannot be described twice with two answers.
 *
 * This module holds formatting policy only: no colour, length, radius, shadow or
 * font value lives here (plan 0.6.5), and the two ratios below are time-unit
 * conversions rather than design values.
 */

/* ============================================================================
 * Constants
 * ========================================================================== */

/** Milliseconds in one second; also the span below which a run is `"<1s"`. */
const MS_PER_SECOND = 1_000;

/** Seconds in one minute. */
const SECONDS_PER_MINUTE = 60;

/** Minutes in one hour. */
const MINUTES_PER_HOUR = 60;

/**
 * What a run that finished inside its first second reads as. Truncating it to
 * whole seconds would report `0s` for a deployment that demonstrably took time,
 * so the sub-second convention is `"<1s"` on every surface.
 */
const SUB_SECOND_DURATION = '<1s';

/**
 * One formatter with an explicit locale: the browser's default locale changes
 * field order and separators, so leaving it unset would lay the same instant
 * out differently on two machines. Times stay in the viewer's own zone, which
 * is what an operator comparing a deployment against a log expects.
 */
const TIMESTAMP_FORMATTER = new Intl.DateTimeFormat('en-GB', {
  dateStyle: 'short',
  timeStyle: 'medium',
});

/* ============================================================================
 * Formatters
 * ========================================================================== */

/**
 * How long a deployment took: `"<1s"` under one second, `42s` under a minute,
 * `3m 12s` under an hour and `1h 04m` at or above it, with the minutes
 * zero-padded to two digits so the hours form keeps one width (plan 0.7.5).
 *
 * Returns `null` while the run has no finish timestamp or either timestamp
 * cannot be parsed. A negative span — a clock corrected mid-run — is clamped to
 * zero rather than shown as negative, and reads `"<1s"` like any other
 * sub-second record. Whole seconds are truncated rather than rounded, so a run
 * is never reported as longer than it was.
 */
export function formatDeploymentDuration(
  startedAt: string,
  finishedAt: string | null,
): string | null {
  if (finishedAt === null) {
    return null;
  }
  const started = Date.parse(startedAt);
  const finished = Date.parse(finishedAt);
  if (!Number.isFinite(started) || !Number.isFinite(finished)) {
    return null;
  }
  const elapsedMs = Math.max(0, finished - started);
  if (elapsedMs < MS_PER_SECOND) {
    return SUB_SECOND_DURATION;
  }
  const totalSeconds = Math.floor(elapsedMs / MS_PER_SECOND);
  if (totalSeconds < SECONDS_PER_MINUTE) {
    return `${String(totalSeconds)}s`;
  }
  const totalMinutes = Math.floor(totalSeconds / SECONDS_PER_MINUTE);
  if (totalMinutes < MINUTES_PER_HOUR) {
    return `${String(totalMinutes)}m ${String(totalSeconds % SECONDS_PER_MINUTE)}s`;
  }
  const hours = Math.floor(totalMinutes / MINUTES_PER_HOUR);
  const minutes = totalMinutes % MINUTES_PER_HOUR;
  return `${String(hours)}h ${String(minutes).padStart(2, '0')}m`;
}

/**
 * An ISO-8601 instant in the deployment screens' one timestamp format, or `null`
 * for an absent or unparsable value so the caller renders its own placeholder
 * rather than `"Invalid Date"`. The layout is en-GB short date with medium time
 * (`31/12/2026, 20:30:59`), and the zone is the viewer's own.
 */
export function formatDeploymentTimestamp(value: string | null): string | null {
  if (value === null) {
    return null;
  }
  const parsed = Date.parse(value);
  if (!Number.isFinite(parsed)) {
    return null;
  }
  return TIMESTAMP_FORMATTER.format(new Date(parsed));
}
