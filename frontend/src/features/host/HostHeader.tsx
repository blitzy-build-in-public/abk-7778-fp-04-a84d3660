/**
 * Host header — the per-host status strip above the six host tabs (plan 0.7.5,
 * requirement N3).
 *
 * It answers three questions in one glance: is this host healthy, how fresh is
 * its data, and can its clock be trusted. The rule it exists to enforce is plan
 * 0.7.5 / N3 — a host that stopped reporting must never look merely quiet — so
 * the status word and the age of the last report are always on screen, and
 * `down`, `degraded`, `pending`, `auth_failed` and `disabled` each state their
 * case in words through `StateMessage`.
 *
 * Three boundaries this file keeps:
 *
 * - The status is read from `HostSummary.status` and never re-derived from
 *   timestamps: the backend marks `up`/`degraded`/`down` on its own liveness
 *   sweep (plan 0.4.6), and the header shows that one value.
 * - The metrics read is shared, never duplicated. While a chart screen holds a
 *   range for this host the header reads that same range, so both observers
 *   share one cache entry and the chart screen's 30 s poll is the only poll of
 *   it; alone on the page the header keeps that cadence on its own one-hour
 *   window (plan 0.4.5). Nothing here polls faster, and the age label ticks
 *   from a local one-second timer that starts no request.
 * - The report cadence is measured from raw samples only, because a rollup's
 *   bucket spacing is not a report interval (plan 0.4.4, plan 0.10.2).
 *
 * Every colour, spacing, radius and type value comes from `theme.ts`, and
 * colour reaches the screen only through `StatusBadge` tones (plan 0.6.5).
 */
import { keepPreviousData, useQuery } from '@tanstack/react-query';
import { useEffect, useMemo, useState } from 'react';
import type { CSSProperties, ReactElement } from 'react';

import type { ApiRequestError } from '../../api/client';
import { hostMetricsQueryOptions } from '../../api/queries';
import type {
  HostStatus,
  HostSummary,
  MetricResolution,
  MetricResponse,
  MetricSeries,
  SeriesPoint,
} from '../../api/types';
import { StatusBadge, hostStatusTone } from '../../components/ui/Badge';
import { StateMessage } from '../../components/ui/StateMessage';
import type { StateMessageKind } from '../../components/ui/StateMessage';
import {
  DEFAULT_RANGE,
  RESOLUTION_LABELS,
  useClaimedMetricRange,
  useMetricRange,
} from '../../hooks/useMetricRange';
import { colors, fonts, fontSizes, lineHeight, radii, space } from '../../theme';

/**
 * Props of {@link HostHeader}: the host row the parent screen has already
 * loaded. `host.id` is the only id the header takes — a second `hostId` prop
 * would let the two disagree.
 */
export interface HostHeaderProps {
  host: HostSummary;
}

/**
 * A gap wider than ten configured intervals is a host that was not reporting,
 * not a cadence. While the control plane is away the agent spools its reports
 * and flushes them in sequence order on recovery (plan 0.4.2), so one outage in
 * the window would otherwise drag the measured interval far above the value the
 * host actually reports at.
 */
const CADENCE_GAP_FACTOR = 10;

/**
 * A gap narrower than a quarter of the configured interval is a duplicate or a
 * spooled report landing twice — a retried window can arrive twice, which plan
 * 0.4.2 deduplicates for alerting but InfluxDB stores at its original
 * timestamp — and never a cadence a host reports at.
 */
const CADENCE_TIGHT_FACTOR = 0.25;

/**
 * Plan 0.10.2 measures the inter-report delta as 30 s ± 2 s, so a measured
 * interval further than 2 s from the configured one is drift worth showing.
 */
const CADENCE_TOLERANCE_SECONDS = 2;

/**
 * Plan 0.4.2: a clock offset beyond 60 s is flagged. The warning is derived at
 * read time from the single stored `clock_offset_ms`, so it can never disagree
 * with the number it describes, and it changes no evaluation result.
 */
const CLOCK_SKEW_THRESHOLD_MS = 60_000;

/** The age label is refreshed once a second; this is a display tick, not a poll. */
const AGE_TICK_MS = 1_000;

/** Below three samples there are fewer than two gaps, so no median to trust. */
const MIN_CADENCE_POINTS = 3;

/** The whole-host CPU series tag the aggregate is stored under (plan 0.4.2). */
const CPU_TOTAL_TAG_VALUE = 'cpu-total';

/**
 * Normalises one `SeriesPoint` timestamp to epoch milliseconds. The declared
 * type is an ISO-8601 string, but the wire may also carry epoch numbers — a
 * number above 1e11 is milliseconds, a smaller one seconds — so both forms are
 * read here instead of trusting the declared type alone. An unparseable value
 * returns `null`, which drops that sample rather than letting a NaN gap poison
 * the median.
 */
function toMillis(value: string | number): number | null {
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) {
      return null;
    }
    // 1e11 ms is 1973; 1e11 s is the year 5138. The boundary separates the two
    // units for every date a fleet can report.
    return value > 1e11 ? value : value * 1_000;
  }
  const parsed = Date.parse(value);
  return Number.isFinite(parsed) ? parsed : null;
}

/**
 * How long ago the last report arrived, in the compact form the header uses:
 * `never` for a host with no receipt time, `Ns` below a minute, `Nm Ns` below
 * an hour, `Nh Nm` below a day and `Nd Nh` beyond it.
 *
 * Non-finite and negative input also return `never`: a missing timestamp parses
 * to NaN and a clock that puts the receipt time in the future would otherwise
 * print `-3s` or `NaNs`, and neither is a true statement about the host.
 */
export function formatReportAge(ms: number): string {
  if (!Number.isFinite(ms) || ms < 0) {
    return 'never';
  }

  const totalSeconds = Math.floor(ms / 1_000);
  if (totalSeconds < 60) {
    return `${totalSeconds}s`;
  }

  const totalMinutes = Math.floor(totalSeconds / 60);
  if (totalMinutes < 60) {
    return `${totalMinutes}m ${totalSeconds % 60}s`;
  }

  const totalHours = Math.floor(totalMinutes / 60);
  if (totalHours < 24) {
    return `${totalHours}h ${totalMinutes % 60}m`;
  }

  const totalDays = Math.floor(totalHours / 24);
  return `${totalDays}d ${totalHours % 24}h`;
}

/**
 * The *measured* report interval of a series, in seconds, rounded to one
 * decimal — derived from sample timestamps rather than from the configured
 * `report_interval_seconds`, so drift is observable instead of assumed (plan
 * 0.4.2, plan 0.10.2).
 *
 * The filters discard what is not a cadence. Gaps wider than 10× the configured
 * interval are host outages — or a spool flushing after one — and would pull the
 * median far above the real interval. Gaps narrower than 0.25× are duplicate or
 * replayed samples and would pull it far below. Gaps that survive are reduced
 * to their median rather than their mean so a single outlier among good
 * samples moves nothing at all.
 *
 * Returns `null` when fewer than three usable points remain (fewer than two
 * gaps, so no median) or when no gap survives the filters — a host that is not
 * reporting has no measurable cadence, and `measuring…` is the honest answer
 * rather than a fabricated number.
 */
export function measureCadence(points: SeriesPoint[], configuredSeconds: number): number | null {
  if (!Number.isFinite(configuredSeconds) || configuredSeconds <= 0) {
    return null;
  }

  const timestamps: number[] = [];
  for (const [rawTimestamp] of points) {
    const ms = toMillis(rawTimestamp);
    if (ms !== null) {
      timestamps.push(ms);
    }
  }
  if (timestamps.length < MIN_CADENCE_POINTS) {
    return null;
  }

  // Chronological order is what makes a "consecutive" difference a positive gap;
  // sorting a copy is cheap and keeps the function independent of the order a
  // response happened to serialise its points in.
  timestamps.sort((a, b) => a - b);

  const minGapMs = configuredSeconds * 1_000 * CADENCE_TIGHT_FACTOR;
  const maxGapMs = configuredSeconds * 1_000 * CADENCE_GAP_FACTOR;

  const gaps: number[] = [];
  let previous: number | null = null;
  for (const timestamp of timestamps) {
    if (previous !== null) {
      const gap = timestamp - previous;
      if (gap >= minGapMs && gap <= maxGapMs) {
        gaps.push(gap);
      }
    }
    previous = timestamp;
  }
  if (gaps.length === 0) {
    return null;
  }

  gaps.sort((a, b) => a - b);
  const middle = Math.floor(gaps.length / 2);
  const upper = gaps[middle];
  if (upper === undefined) {
    return null;
  }
  let medianMs = upper;
  if (gaps.length % 2 === 0) {
    const lower = gaps[middle - 1];
    if (lower === undefined) {
      return null;
    }
    medianMs = (lower + upper) / 2;
  }

  return Math.round(medianMs / 100) / 10;
}
/**
 * Seconds as a short quantity with its unit: `30 s`, `30.5 s`, `90 s`. The
 * measured cadence already carries one decimal, and a configured interval or a
 * clock offset is a whole number of seconds, so a trailing `.0` is dropped.
 */
function formatSeconds(seconds: number): string {
  const rounded = Math.round(seconds * 10) / 10;
  return `${rounded} s`;
}

/**
 * The status word the badge carries beside the host name. The value comes from
 * the API and is only given a readable spelling here, never recomputed: plan
 * 0.4.6 puts the `up`/`degraded`/`down` decision in the backend's liveness
 * sweep, and deriving a second opinion in the browser would let the two
 * disagree.
 *
 * The switch is exhaustive over `HostStatus`, so a status the backend adds
 * fails the build until it has a label here.
 */
function statusLabel(status: HostStatus): string {
  switch (status) {
    case 'up':
      return 'up';
    case 'degraded':
      return 'degraded';
    case 'down':
      return 'down';
    case 'pending':
      return 'pending';
    case 'auth_failed':
      return 'auth failed';
    case 'disabled':
      return 'disabled';
    default: {
      const exhaustiveCheck: never = status;
      // Unreachable for a `HostStatus`: a value from a newer backend is shown
      // as it arrived rather than dressed in a status it has not earned.
      return exhaustiveCheck;
    }
  }
}

/**
 * The age of the last accepted report, or `never` when the host has no receipt
 * time. `formatReportAge` maps an unparseable timestamp (NaN) and a receipt
 * time in the future (negative age) to `never` too, so the label stays a true
 * statement rather than printing `NaNs` or a negative number of seconds.
 */
function reportAge(lastReportAt: string | null, now: number): string {
  if (lastReportAt === null) {
    return 'never';
  }
  return formatReportAge(now - Date.parse(lastReportAt));
}

/**
 * The last-report phrase the status messages embed: `2m 5s ago`, or `never`
 * when there is no receipt time to age — never `never ago`.
 */
function describeLastReport(lastReportAt: string | null, now: number): string {
  const age = reportAge(lastReportAt, now);
  return age === 'never' ? 'never' : `${age} ago`;
}

/**
 * The whole-host CPU series of a metrics response: the one tagged
 * `cpu=cpu-total`, the aggregate the alert rules read (plan 0.4.2). A response
 * with no such tag falls back to its first series, so a change in the tag shape
 * costs the choice of series rather than the whole cadence line.
 */
function selectCpuTotalSeries(series: readonly MetricSeries[]): MetricSeries | undefined {
  const total = series.find((entry) => entry.tag.cpu === CPU_TOTAL_TAG_VALUE);
  return total ?? series[0];
}

/**
 * The cadence line: the measured interval beside the configured one, or a
 * legible non-answer. `not measurable` means the metrics read failed;
 * `measuring…` means the window holds too few raw samples to measure yet; and a
 * window the server answered from a rollup has bucket spacing rather than
 * report spacing, so the configured interval is stated with the reason the
 * cadence cannot be read there (plan 0.4.4, plan 0.10.2). None of them
 * fabricates a number (plan 0.4.2: drift is shown, never assumed).
 */
function cadenceSummary(
  measured: number | null,
  configuredSeconds: number,
  failed: boolean,
  resolution: MetricResolution | null,
): string {
  if (failed) {
    return 'not measurable';
  }
  if (resolution !== null && resolution !== 'raw') {
    return `configured ${configuredSeconds} s · not measurable at this range's ${RESOLUTION_LABELS[resolution]}`;
  }
  if (measured === null) {
    return 'measuring…';
  }
  return `measured ${formatSeconds(measured)} (configured ${configuredSeconds} s)`;
}

/** What a non-healthy host announces: the state-message kind and its sentence. */
interface HostStatusMessage {
  kind: StateMessageKind;
  message: string;
}

/**
 * The sentence a host's own state has to say, or `null` while it is up (plan
 * 0.7.5, N3). Every state other than `up` explains itself in words, so a
 * stopped, pending, rejected or disabled host reads as that state instead of as
 * a quiet region.
 *
 * `lastReport` is the formatted phrase from `describeLastReport`, so the age in
 * the sentence is the same age the definition list shows.
 */
function statusMessageFor(
  status: HostStatus,
  lastReport: string,
  intervalSeconds: number,
): HostStatusMessage | null {
  switch (status) {
    case 'down':
      return {
        kind: 'error',
        message: `Stopped reporting — last report ${lastReport}. The agent is not reachable; metrics show a gap, not zeros.`,
      };
    case 'degraded':
      return {
        kind: 'error',
        message: `Reports are arriving late — last report ${lastReport} (expected every ${intervalSeconds} s).`,
      };
    case 'pending':
      return {
        kind: 'empty',
        message:
          'This host has not reported yet. Install the agent with its one-time token to start monitoring.',
      };
    case 'auth_failed':
      return {
        kind: 'error',
        message:
          "The agent's token was rejected. Rotate the host token and reinstall it on the host.",
      };
    case 'disabled':
      return {
        kind: 'empty',
        message: "This host is disabled. Its agent's reports are not accepted.",
      };
    case 'up':
      return null;
    default:
      // A status from a backend newer than this bundle: announcing nothing is
      // better than inventing a state, and `statusLabel` above already makes a
      // new `HostStatus` member a compile error.
      return null;
  }
}

/**
 * Layout for the strip. Every value comes from `theme.ts`; the grid gives each
 * `<dt>`/`<dd>` pair its own row while the auto column keeps the terms aligned
 * whatever their length.
 */
const styles = {
  root: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[4],
    minWidth: 0,
    color: colors.text,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
  },
  heading: {
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'center',
    gap: space[3],
    minWidth: 0,
  },
  title: {
    margin: 0,
    minWidth: 0,
    fontFamily: fonts.body,
    fontSize: fontSizes.xl,
    lineHeight: lineHeight.tight,
    color: colors.text,
    overflowWrap: 'break-word',
  },
  facts: {
    display: 'grid',
    gridTemplateColumns: 'auto minmax(0, 1fr)',
    columnGap: space[4],
    rowGap: space[2],
    margin: 0,
    padding: 0,
    minWidth: 0,
  },
  term: {
    margin: 0,
    color: colors.textMuted,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
  },
  value: {
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'center',
    gap: space[2],
    margin: 0,
    minWidth: 0,
    color: colors.text,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
    overflowWrap: 'break-word',
  },
  labels: {
    display: 'flex',
    flexWrap: 'wrap',
    gap: space[2],
    margin: 0,
    padding: 0,
    listStyle: 'none',
    minWidth: 0,
  },
  labelChip: {
    display: 'inline-flex',
    alignItems: 'center',
    maxWidth: '100%',
    paddingBlock: space[1],
    paddingInline: space[2],
    borderRadius: radii.sm,
    backgroundColor: colors.control,
    color: colors.text,
    fontFamily: fonts.mono,
    fontSize: fontSizes.xs,
    lineHeight: lineHeight.tight,
    overflowWrap: 'break-word',
  },
  skew: {
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'center',
    gap: space[2],
    margin: 0,
    minWidth: 0,
    color: colors.text,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
  },
} as const satisfies Record<string, CSSProperties>;

/**
 * The per-host status strip: the host's name and status badge, a definition
 * list of cadence, last-report age, agent version, open alerts and labels, the
 * clock-skew warning when the stored offset passes a minute, and the message
 * the host's state earns. The header holds no interactive control — every
 * action on a host lives in the tabs below it.
 */
export function HostHeader({ host }: HostHeaderProps): ReactElement {
  const [now, setNow] = useState<number>(() => Date.now());

  // A one-second display tick so the age label stays honest between the 15 s
  // data polls and the 30 s metrics poll. It requests nothing and animates
  // nothing (plan 0.4.5, plan 0.6.3).
  useEffect(() => {
    const timer = setInterval(() => {
      setNow(Date.now());
    }, AGE_TICK_MS);
    return () => {
      clearInterval(timer);
    };
  }, []);

  // The chart screen mounted for this host owns the range its four family reads
  // use. Following that claim puts the header's cpu read on the same cache entry
  // as the chart's, instead of on a second entry of its own that nothing else
  // reads; with no chart screen mounted the header falls back to one hour, the
  // window whose raw samples are the reports themselves (plan 0.4.4).
  const claimedRange = useClaimedMetricRange(host.id);
  const effectiveRange = claimedRange ?? DEFAULT_RANGE;
  const { from, to, pollIntervalMs } = useMetricRange({
    initialRange: DEFAULT_RANGE,
    range: effectiveRange,
  });
  const metrics = useQuery<MetricResponse, ApiRequestError>({
    ...hostMetricsQueryOptions(
      host.id,
      { family: 'cpu', from, to, rangeKey: effectiveRange },
      { incrementalPolls: true },
    ),
    enabled: host.id !== '',
    placeholderData: keepPreviousData,
    // While a chart screen holds the range it polls this same cache entry every
    // report interval, so the header's observer adds no second poll of it; the
    // chart's 30 s cadence is the one poll, and the data is still at most one
    // report interval old (plan 0.4.5). Alone on the page the header keeps that
    // cadence itself.
    refetchInterval: claimedRange === null ? pollIntervalMs : false,
  });

  // The resolution the server chose for this window. Only raw samples are
  // report-spaced: a 5 m or 1 h rollup has bucket spacing of its own, which
  // would read as a measured cadence and a drift badge that no host reported
  // (plan 0.4.4).
  const resolution = metrics.data?.resolution ?? null;

  const measuredCadence = useMemo<number | null>(() => {
    if (metrics.data === undefined || metrics.data.resolution !== 'raw') {
      return null;
    }
    const series = selectCpuTotalSeries(metrics.data.series);
    if (series === undefined) {
      return null;
    }
    return measureCadence(series.points, host.report_interval_seconds);
  }, [metrics.data, host.report_interval_seconds]);

  // A failed read is reported as `not measurable` rather than as the last
  // number that happened to arrive: plan 0.4.5 warns against showing an empty
  // or stale chart where the truth is "the host stopped reporting".
  const cadenceMeasured = metrics.isError ? null : measuredCadence;
  const cadenceDrifted =
    cadenceMeasured !== null &&
    Math.abs(cadenceMeasured - host.report_interval_seconds) > CADENCE_TOLERANCE_SECONDS;

  const lastReportAge = reportAge(host.last_report_at, now);
  const statusMessage = statusMessageFor(
    host.status,
    describeLastReport(host.last_report_at, now),
    host.report_interval_seconds,
  );

  const clockOffsetMs = host.clock_offset_ms ?? 0;
  // `clock_offset_ms` is backend time minus host time (plan 0.4.2), so a
  // positive offset puts the host clock behind the fleet clock and a negative
  // one puts it ahead.
  const clockSkewed = Math.abs(clockOffsetMs) > CLOCK_SKEW_THRESHOLD_MS;
  const clockSkewText = clockSkewed
    ? `Host clock is ${formatSeconds(Math.abs(clockOffsetMs) / 1_000)} ${
        clockOffsetMs < 0 ? 'ahead of' : 'behind'
      } the fleet clock. Samples are aligned to the fleet clock, and alert windows use receipt time.`
    : '';

  const agentVersion =
    host.agent_version === null || host.agent_version === '' ? 'unknown' : host.agent_version;
  const labelEntries = Object.entries(host.labels);

  return (
    <section aria-label="Host status" style={styles.root}>
      <div style={styles.heading}>
        <h1 style={styles.title}>{host.name}</h1>
        <StatusBadge tone={hostStatusTone(host.status)} label={statusLabel(host.status)} />
      </div>

      <dl style={styles.facts}>
        <dt style={styles.term}>Report cadence</dt>
        <dd style={styles.value}>
          <span>
            {cadenceSummary(
              cadenceMeasured,
              host.report_interval_seconds,
              metrics.isError,
              resolution,
            )}
          </span>
          {cadenceDrifted ? <StatusBadge tone="warning" label="cadence drift" /> : null}
        </dd>

        <dt style={styles.term}>Last report</dt>
        <dd style={styles.value}>
          <span>{lastReportAge}</span>
        </dd>

        <dt style={styles.term}>Agent version</dt>
        <dd style={styles.value}>
          <span>{agentVersion}</span>
        </dd>

        <dt style={styles.term}>Open alerts</dt>
        <dd style={styles.value}>
          <span>{host.open_alerts}</span>
        </dd>

        {/* Uptime is omitted on purpose: neither `HostSummary` nor
            `HostLatestMetrics` declares an uptime field, and deriving one from
            `last_report_at` would print a number the API never sent. */}

        {labelEntries.length === 0 ? null : (
          <>
            <dt style={styles.term}>Labels</dt>
            <dd style={styles.value}>
              <ul style={styles.labels}>
                {labelEntries.map(([key, value]) => (
                  <li key={key} style={styles.labelChip}>
                    {`${key}=${value}`}
                  </li>
                ))}
              </ul>
            </dd>
          </>
        )}
      </dl>

      {clockSkewed ? (
        <p style={styles.skew}>
          <StatusBadge tone="warning" label="clock skew" />
          <span>{clockSkewText}</span>
        </p>
      ) : null}

      {statusMessage === null ? null : (
        <StateMessage kind={statusMessage.kind} message={statusMessage.message} />
      )}
    </section>
  );
}

/**
 * Default export alongside the named one, so `HostDetailPage` and `router` can
 * import the header either way.
 */
export default HostHeader;

