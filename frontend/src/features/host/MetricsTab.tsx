/**
 * MetricsTab — the four metric families of one host, each chart drawn against
 * the alert thresholds of the rules that judge it (plan 0.6.2, 0.6.4 gap 1,
 * 0.7.5, 0.10.2 feature 1).
 *
 * The tab is the `metrics` child route of `/hosts/:id`. It reads CPU, memory,
 * disk and network from `GET /api/v1/hosts/{id}/metrics` through
 * `useHostMetrics`, and three plan rules shape everything below.
 *
 * - **The server chooses the resolution (plan 0.4.4).** The range becomes a
 *   `from`/`to` window in `useMetricRange` and nothing else: this file asks for
 *   no resolution of its own, and it only *displays* what the response echoed
 *   (`raw` up to 6 h, `5m` up to 30 d, `1h` beyond). The feedback is
 *   display-only — `useMetricRange` never derives the window from the
 *   resolution — so it cannot refetch or loop.
 * - **The thresholds belong to the rules, not to this file (plan 0.4.6, 0.6.4
 *   gap 1).** `effectiveThresholds` reads every `alert_rules` row the evaluator
 *   reads for a metric family, honouring this host's override on each, and
 *   hands them all to `MetricChart`, which draws one `ReferenceLine` per rule.
 *   A family with no rule, a disabled rule or a rule that has not loaded yet
 *   draws no line: no default threshold is invented here.
 * - **An empty window says so, in the terms of the bucket that answered it
 *   (plan 0.7.5, N3, 0.4.4).** `MetricChart` renders its own `StateMessage`
 *   when a window holds no finite sample, so the tab draws no empty axis and
 *   stacks no second empty state on top of it; a failed read is an error state
 *   with a retry, never an empty chart. The sentence follows the resolution the
 *   server echoed: a raw window (≤ 6 h) is answered from the host's own
 *   samples, so there "the host may have stopped reporting" is the truthful
 *   possibility, while a `5m`/`1h` window is answered from a rollup bucket the
 *   aggregation task fills on its own schedule and says so instead — a host
 *   shown UP with a recent report is never blamed for a bucket still empty.
 *
 * Polling is `useHostMetrics`' own 30-second cadence, one report interval
 * (plan 0.4.5): this file starts no timer and overrides no interval. The poll
 * itself re-reads only the trailing slice of a raw window (`api/queries.ts`),
 * so the bytes each poll costs do not grow with the selected range. The tab
 * performs no host action (plan 0.9.2) — the only controls it holds are the
 * `TimeRangePicker` and the retry buttons of its error states.
 *
 * What the charts draw is bounded (`MAX_PLOTTED_ROWS`): a raw 6 h window holds
 * 720 samples per series and a 30 d 5 m window 8,640, and Recharts lays out
 * every row it is handed. The series passed to a chart are therefore reduced by
 * min/max bucketing (`thinChartSeries`), which keeps peaks and threshold
 * crossings while the breakdown table and the latest values still read the
 * untrimmed points. Each chart is a memoised `MetricChart` whose props stay
 * referentially stable while its family's data is unchanged, so one family's
 * response does not redraw the other three, and it is drawn from a deferred
 * copy of its series (`DeferredMetricChart`) so a switch that changes every
 * family at once is committed as a transition in slices rather than as one
 * long task.
 *
 * Every colour, spacing, font and length comes from `theme.ts` (plan 0.6.5).
 * No raw `<button>`, `<input>`, `<select>` or `<table>` appears here: the
 * controls and the breakdown grid are the `TimeRangePicker`, `StateMessage`,
 * `StatusBadge` and `Table` primitives.
 */
import { memo, useDeferredValue, useMemo, useState } from 'react';
import type { CSSProperties, ReactElement } from 'react';
import { useParams } from 'react-router';

import type { ApiRequestError } from '../../api/client';
import { useAlertRules, useHostMetrics } from '../../api/queries';
import type {
  AlertMetric,
  AlertRuleWithOverrides,
  MetricResolution,
  MetricSeries,
  SeriesPoint,
} from '../../api/types';
import { MetricChart, formatMetricValue } from '../../components/charts/MetricChart';
import type {
  MetricChartPoint,
  MetricChartProps,
  MetricChartSeries,
  MetricUnit,
} from '../../components/charts/MetricChart';
import { TimeRangePicker } from '../../components/charts/TimeRangePicker';
import { StatusBadge } from '../../components/ui/Badge';
import { Card } from '../../components/ui/Card';
import { StateMessage } from '../../components/ui/StateMessage';
import { Table } from '../../components/ui/Table';
import type { TableColumn } from '../../components/ui/Table';
import { RESOLUTION_LABELS, useSharedMetricRange } from '../../hooks/useMetricRange';
import { chart, chartColors, colors, fonts, fontSizes, lineHeight, space } from '../../theme';

/* ============================================================================
 * Rule metrics, wire field names and series keys
 * ========================================================================== */

/** The three numeric rule metrics the charts draw a threshold for (plan 0.4.6). */
const CPU_RULE_METRIC: AlertMetric = 'cpu.usage_total';
const MEM_RULE_METRIC: AlertMetric = 'mem.used_percent';
const DISK_RULE_METRIC: AlertMetric = 'disk.used_percent';

/** InfluxDB fields of the four families as the metrics endpoint returns them (plan 0.4.2). */
const CPU_FIELD_TOTAL = 'usage_total';
const CPU_FIELD_IDLE = 'usage_idle';
const MEM_FIELD_USED_PERCENT = 'used_percent';
const DISK_FIELD_USED_PERCENT = 'used_percent';
const DISK_FIELD_FREE_BYTES = 'free_bytes';
const DISK_FIELD_INODES_FREE = 'inodes_free';
const NET_FIELD_RECV_BPS = 'recv_bps';
const NET_FIELD_SENT_BPS = 'sent_bps';

/**
 * `usage_total` is never stored: the evaluator derives it as `100 − usage_idle`
 * (plan 0.4.6). The chart applies the same derivation so the plotted line and
 * the threshold drawn over it judge the same number.
 */
const CPU_TOTAL_BASE = 100;

/** `tmpfs` is stored but excluded from alert evaluation, so its rows say so (plan 0.4.6). */
const TMPFS_FSTYPE = 'tmpfs';

/** Series keys, which is what `MetricChart` resolves the family colour from. */
const CPU_SERIES_KEY = 'cpu';
const MEM_SERIES_KEY = 'mem';
const DISK_SERIES_KEY = 'disk';

/**
 * The two network directions cannot share the family key: `MetricChart` uses a
 * series' `key` both as the row column it plots and as its lookup into
 * `theme.chartColors`, so a second series keyed `net` would overwrite the first
 * and both lines would draw the same values. Received draws in the network
 * family token `chartColors.net`; sent takes `theme.chart.secondarySeries` —
 * the muted text tone plus a dash — so the two lines and their legend swatches
 * are told apart without the tooltip, by tone and by line style, and both stay
 * visible where loopback's two directions hold the same value and the curves
 * coincide (plan 0.6.3, 0.6.5; finding ux-F04).
 */
const NET_RECEIVED_KEY = 'net-received';
const NET_SENT_KEY = 'net-sent';

/** Labels for a tag value a host left blank, so no legend or cell is empty. */
const FALLBACK_MOUNT_LABEL = 'filesystem';
const FALLBACK_INTERFACE_LABEL = 'interface';

/**
 * The sentence an empty raw window carries (plan 0.7.5, N3, 0.10.2 feature 1):
 * a chart never shows a blank axis, and a raw window of at most 6 h is answered
 * from the host's own samples, so "the host may have stopped reporting" is the
 * truthful possibility there.
 */
const RAW_EMPTY_WINDOW_MESSAGE =
  'No data in this window. The host may have stopped reporting; check its status above.';

/**
 * The sentence an empty rollup window carries at `resolution` (plan 0.4.4,
 * 0.7.5): a `5m` or `1h` window is answered from a bucket the Flux aggregation
 * task fills on its own schedule (`raw_to_5m` every 5 minutes, `5m_to_1h` every
 * hour), so a range wider than 6 h can hold no points while the host is
 * reporting normally. The sentence names the resolution and the rollup and
 * says nothing about the host's health (plan N3).
 */
function rollupEmptyWindowMessage(resolution: MetricResolution): string {
  return `No data in this window at the ${RESOLUTION_LABELS[resolution]} resolution. This range is answered from the rollup, which fills as the aggregation task runs; a range of 6 hours or less reads the raw samples.`;
}

/**
 * The empty-window sentence of every resolution the server echoes: one value
 * per resolution, built once at module load, so the `emptyMessage` a chart is
 * handed is one of three fixed strings for `MemoMetricChart`'s prop comparison
 * rather than a sentence rebuilt on every render.
 */
const EMPTY_WINDOW_MESSAGES: Record<MetricResolution, string> = {
  raw: RAW_EMPTY_WINDOW_MESSAGE,
  '5m': rollupEmptyWindowMessage('5m'),
  '1h': rollupEmptyWindowMessage('1h'),
};

/**
 * The sentence a chart with nothing to plot says for the resolution the server
 * echoed: the stopped-reporting sentence while no answer has arrived (`null`)
 * or for a raw window, and the rollup sentence for a rollup window, so a
 * healthy host shown UP is never blamed for a rollup bucket still empty (plan
 * 0.7.5, N3, 0.4.4). Both are module constants, which keeps the memoised
 * chart's props referentially stable.
 */
function emptyWindowMessage(resolution: MetricResolution | null): string {
  return resolution === null ? RAW_EMPTY_WINDOW_MESSAGE : EMPTY_WINDOW_MESSAGES[resolution];
}

/** The backend's code for an unreachable metrics store (plan 0.3.3). */
const STORAGE_UNAVAILABLE_CODE = 'storage_unavailable';

/** Said in place of the store's own error, because the host's monitoring is unaffected. */
const STORAGE_UNAVAILABLE_MESSAGE =
  "Metrics storage is unavailable. Charts cannot be read right now — the host's monitoring is unaffected.";

/** Rendered where a value could not be read: never a zero (plan N3). */
const EM_DASH = '—';

/** The y-domain of a percentage chart (plan 0.6.2): percentages live in 0–100. */
const PERCENT_DOMAIN: [number, number] = [0, 100];

/**
 * Most rows one drawn chart is handed. The server answers a 6 h raw window
 * with 720 samples per series (one per 30 s report, plan 0.4.4) and a 30 d 5 m
 * window with 8,640, and Recharts lays out every row it is given — the 6 h
 * range switch spent a 91 ms long task drawing them. 240 rows is at least
 * three pixels per row across a desktop plot, so peaks and threshold crossings
 * still read; it sits above the 120 rows a raw hour holds, so the default
 * range is never thinned, and below the 288 rows a 24 h 5 m window holds, so
 * every range stays bounded.
 */
export const MAX_PLOTTED_ROWS = 240;

/**
 * The series of a chart with nothing to plot. One shared array, so the
 * memoised chart's `series` prop is the same reference on every render and an
 * empty Disk or Network card is not redrawn whenever the tab re-renders.
 */
const EMPTY_SERIES: MetricChartSeries[] = [];

/* ============================================================================
 * Threshold lookup — the rule rows the evaluator reads
 * ========================================================================== */

/** One threshold a host is judged by, with the comparison and its line label. */
interface ThresholdInfo {
  readonly value: number;
  readonly comparison: 'gt' | 'lt';
  readonly label: string;
}

/**
 * Every threshold this host is judged by for one metric family, read from the
 * same `alert_rules` rows the evaluator reads rather than from a constant in
 * this file (plan 0.4.6, 0.6.4 gap 1). A constant would keep drawing 90% after
 * an operator changed the rule, and the operator would be reading a chart the
 * pager no longer agrees with.
 *
 * Every rule of the family enabled for this host is returned, not only the
 * first. `alert_rules` constrains `name` alone, so a 70% warning beside an 85%
 * critical are two rows; taking the first would leave the second rule's line
 * undrawn and let the API's id order decide which threshold an operator sees.
 *
 * Override precedence is the evaluator's: a row in `alert_rule_overrides` for
 * this host replaces `threshold` and `enabled`, and a null override field means
 * "inherit", which is why each falls back with `??` rather than by truthiness.
 * A disabled rule, an `absent` rule (which compares presence, not a number) or
 * a rule whose effective threshold is not a finite number is skipped, and a
 * rule set that has not arrived yields no thresholds and so draws no line. The
 * result is sorted ascending by threshold value so the drawn order comes from
 * the values rather than the API's order, with equal values keeping rule order.
 */
function effectiveThresholds(
  ruleSet: readonly AlertRuleWithOverrides[] | undefined,
  hostId: string,
  metric: AlertMetric,
): ThresholdInfo[] {
  if (ruleSet === undefined) {
    return [];
  }
  const thresholds: ThresholdInfo[] = [];
  for (const entry of ruleSet) {
    if (entry.rule.metric !== metric) {
      continue;
    }
    const override = entry.overrides.find((candidate) => candidate.host_id === hostId);
    const enabled = override?.enabled ?? entry.rule.enabled;
    if (!enabled) {
      continue;
    }
    if (entry.rule.comparison === 'absent') {
      continue;
    }

    const value = override?.threshold ?? entry.rule.threshold;
    if (value === null || !Number.isFinite(value)) {
      continue;
    }

    const comparison = entry.rule.comparison === 'lt' ? 'lt' : 'gt';
    const operator = comparison === 'lt' ? '<' : '>';
    thresholds.push({
      value,
      comparison,
      label: `${entry.rule.name} ${operator} ${value}${entry.rule.unit}`,
    });
  }
  // `Array.prototype.sort` is stable, so two rules sharing a threshold value
  // keep their rule order instead of swapping between renders.
  thresholds.sort((left, right) => left.value - right.value);
  return thresholds;
}

/**
 * Whether an observed value breaches any of a family's thresholds, using the
 * evaluator's own comparison for each (plan 0.4.6): `gt` fires above the
 * threshold, `lt` below it, and equality never breaches. A value over one
 * rule's threshold is over the line whichever rule drew it.
 */
function breachesThreshold(value: number | null, thresholds: readonly ThresholdInfo[]): boolean {
  if (value === null) {
    return false;
  }
  return thresholds.some((threshold) =>
    threshold.comparison === 'lt' ? value < threshold.value : value > threshold.value,
  );
}

/* ============================================================================
 * Bounded plotting — at most MAX_PLOTTED_ROWS rows per chart
 * ========================================================================== */

/** A sample with the instant it sits at, in epoch milliseconds. */
interface PreparedSample {
  readonly ms: number;
  readonly value: number;
  readonly point: SeriesPoint | MetricChartPoint;
}

/** One series' samples that carry a readable timestamp, ascending by time. */
interface PreparedSeries {
  readonly samples: readonly PreparedSample[];
}

/** A point's instant in epoch milliseconds; the wire sends ISO text, a screen may hold numbers. */
function sampleMs(point: SeriesPoint | MetricChartPoint): number {
  return typeof point[0] === 'number' ? point[0] : Date.parse(point[0]);
}

/**
 * Reduces a chart's series to at most `rowCap` plotted rows by min/max
 * bucketing over the union of their timestamps.
 *
 * Why bucketing rather than every Nth sample: a spike or a threshold crossing
 * can fall between any two dropped samples, and an operator reading a chart to
 * see how close a host came to its alert threshold must not be shown a line
 * that never reached it. Each bucket therefore keeps, for every series, the
 * timestamp of its lowest and its highest value, so both extremes survive, and
 * each series' first and last timestamp are kept as well, so every line still
 * spans its own extent.
 *
 * The buckets are cut from the *union* of the series' timestamps, so the rows a
 * chart is handed are shared by all its series: a series keeps its own points
 * at the kept timestamps and loses nothing else, so thinning never introduces a
 * `null` row between a series' own samples — which `connectNulls={false}` would
 * draw as a break.
 *
 * At or below the cap the input is returned unchanged — the same array
 * reference — so an unchanged family keeps the prop identity the memoised chart
 * compares. Above it, a series that held points never comes back empty and a
 * one-sample series keeps its single point, so an empty window and a
 * single-sample marker both still render. `rowCap` must leave room for each
 * series' two extents and one bucket's extremes (`4 * series.length` rows);
 * `MAX_PLOTTED_ROWS` leaves far more, and a smaller cap still keeps the
 * extrema of a single bucket.
 */
export function thinChartSeries(
  series: MetricChartSeries[],
  rowCap: number = MAX_PLOTTED_ROWS,
): MetricChartSeries[] {
  if (series.length === 0) {
    return series;
  }

  const prepared: PreparedSeries[] = series.map((entry) => {
    // The chart's own normalisation: one point per instant, the last value
    // winning, and a point with no readable timestamp left out of the rows.
    const byMs = new Map<number, PreparedSample>();
    for (const point of entry.points) {
      const ms = sampleMs(point);
      if (Number.isFinite(ms)) {
        byMs.set(ms, { ms, value: point[1], point });
      }
    }
    return { samples: [...byMs.values()].sort((left, right) => left.ms - right.ms) };
  });

  const timestampSet = new Set<number>();
  for (const item of prepared) {
    for (const sample of item.samples) {
      timestampSet.add(sample.ms);
    }
  }
  const timestamps = [...timestampSet].sort((left, right) => left - right);
  if (timestamps.length <= rowCap) {
    return series;
  }

  // The extent of every series is kept unconditionally, so a line never loses
  // its own start or end; the rest of the row budget is shared between buckets.
  const kept = new Set<number>();
  for (const item of prepared) {
    const first = item.samples[0];
    const last = item.samples[item.samples.length - 1];
    if (first !== undefined) {
      kept.add(first.ms);
    }
    if (last !== undefined) {
      kept.add(last.ms);
    }
  }

  // Each bucket keeps at most two timestamps per series, so the budget left
  // after the extents decides how many buckets the rows are cut into.
  const bucketCount = Math.max(1, Math.floor((rowCap - kept.size) / (2 * prepared.length)));
  const bucketOfMs = new Map<number, number>();
  for (let index = 0; index < timestamps.length; index += 1) {
    const ms = timestamps[index];
    if (ms !== undefined) {
      const bucket = Math.floor((index * bucketCount) / timestamps.length);
      bucketOfMs.set(ms, Math.min(bucketCount - 1, bucket));
    }
  }

  for (const item of prepared) {
    let bucket = -1;
    let lowest: PreparedSample | undefined;
    let highest: PreparedSample | undefined;
    const keepExtremes = (): void => {
      if (lowest !== undefined) {
        kept.add(lowest.ms);
      }
      if (highest !== undefined) {
        kept.add(highest.ms);
      }
    };
    for (const sample of item.samples) {
      const sampleBucket = bucketOfMs.get(sample.ms) ?? 0;
      if (sampleBucket !== bucket) {
        keepExtremes();
        bucket = sampleBucket;
        lowest = undefined;
        highest = undefined;
      }
      if (!Number.isFinite(sample.value)) {
        continue;
      }
      if (lowest === undefined || sample.value < lowest.value) {
        lowest = sample;
      }
      if (highest === undefined || sample.value > highest.value) {
        highest = sample;
      }
    }
    keepExtremes();
  }

  return series.map((entry, index) => {
    const item = prepared[index];
    if (item === undefined) {
      return entry;
    }
    let points: Array<SeriesPoint | MetricChartPoint> = item.samples
      .filter((sample) => kept.has(sample.ms))
      .map((sample) => sample.point);
    // A series that held points never comes back empty: an empty series loses
    // its line and reads as "no data in this window", so the first point of a
    // series whose samples all lacked a readable timestamp is kept instead.
    if (points.length === 0 && entry.points.length > 0) {
      const firstPoint = entry.points[0];
      if (firstPoint !== undefined) {
        points = [firstPoint];
      }
    }
    return { ...entry, points };
  });
}

/* ============================================================================
 * Series construction
 * ========================================================================== */

/** The series of `field` in a family response, matched exactly. */
function findField(series: readonly MetricSeries[], field: string): MetricSeries | undefined {
  return series.find((entry) => entry.field === field);
}

/**
 * The series of `field`, falling back to the only series a response holds:
 * with one series there is no choice to make, and the server's own field name
 * then stands for whatever it sent.
 */
function pickSeries(series: readonly MetricSeries[], field: string): MetricSeries | undefined {
  const matched = findField(series, field);
  if (matched !== undefined) {
    return matched;
  }
  return series.length === 1 ? series[0] : undefined;
}

/**
 * The value of a series' newest finite sample, or `null` when it holds none.
 * Timestamps are compared as epoch milliseconds rather than trusted to arrive
 * sorted, and a sample whose timestamp or value cannot be read is skipped: a
 * gap is the truth, a zero would not be (plan N3).
 */
function latestValue(points: readonly SeriesPoint[]): number | null {
  let latest: number | null = null;
  let latestMs = Number.NEGATIVE_INFINITY;
  for (const [timestamp, value] of points) {
    const ms = Date.parse(timestamp);
    if (!Number.isFinite(ms) || !Number.isFinite(value)) {
      continue;
    }
    if (ms > latestMs) {
      latestMs = ms;
      latest = value;
    }
  }
  return latest;
}

/** The newest finite value of every field a response carries, keyed by field. */
function latestByField(series: readonly MetricSeries[]): Map<string, number> {
  const values = new Map<string, number>();
  for (const entry of series) {
    const value = latestValue(entry.points);
    if (value !== null) {
      values.set(entry.field, value);
    }
  }
  return values;
}

/**
 * The whole-host CPU total: a `usage_total` series when one ever arrives, else
 * `100 − usage_idle` point by point — the derivation the evaluator applies
 * (plan 0.4.6), so the chart and the threshold agree — else whichever single
 * series the response holds.
 */
function cpuTotalPoints(series: readonly MetricSeries[]): SeriesPoint[] {
  const total = findField(series, CPU_FIELD_TOTAL);
  if (total !== undefined) {
    return total.points;
  }
  const idle = findField(series, CPU_FIELD_IDLE);
  if (idle !== undefined) {
    return idle.points.map(
      ([timestamp, value]): SeriesPoint => [timestamp, CPU_TOTAL_BASE - value],
    );
  }
  return pickSeries(series, CPU_FIELD_TOTAL)?.points ?? [];
}

/** One mounted filesystem as the breakdown table and its chart read it. */
interface DiskMount {
  readonly key: string;
  readonly label: string;
  readonly device: string;
  readonly fstype: string;
  readonly tmpfs: boolean;
  readonly usedPercent: number | null;
  readonly freeBytes: number | null;
  readonly inodesFree: number | null;
  /** The `used_percent` series as a one-entry chart series list, empty when absent. */
  readonly chartSeries: MetricChartSeries[];
}

/**
 * Groups a disk response into one entry per filesystem: a disk read answers one
 * series per field per filesystem (plan 0.4.2), and the tag tuple
 * `device`/`path`/`fstype` is what identifies one. The mount path is the label
 * and the alert target a disk rule opens its instance on (plan 0.4.6), falling
 * back to the device when a host reports no path.
 */
function groupDiskMounts(series: readonly MetricSeries[]): DiskMount[] {
  interface DiskGroup {
    readonly device: string;
    readonly path: string;
    readonly fstype: string;
    readonly fields: Map<string, MetricSeries>;
  }

  const groups = new Map<string, DiskGroup>();
  for (const entry of series) {
    const device = entry.tag.device ?? '';
    const path = entry.tag.path ?? '';
    const fstype = entry.tag.fstype ?? '';
    const key = `${device}|${path}|${fstype}`;
    let group = groups.get(key);
    if (group === undefined) {
      group = { device, path, fstype, fields: new Map<string, MetricSeries>() };
      groups.set(key, group);
    }
    // The first series of a field wins, so a duplicated record can never
    // replace a value the server already sent.
    if (!group.fields.has(entry.field)) {
      group.fields.set(entry.field, entry);
    }
  }

  const mounts: DiskMount[] = [];
  for (const [key, group] of groups) {
    const label =
      group.path !== '' ? group.path : group.device !== '' ? group.device : FALLBACK_MOUNT_LABEL;
    const usedPoints = group.fields.get(DISK_FIELD_USED_PERCENT)?.points ?? [];
    mounts.push({
      key,
      label,
      device: group.device,
      fstype: group.fstype,
      tmpfs: group.fstype.trim().toLowerCase() === TMPFS_FSTYPE,
      usedPercent: latestValue(usedPoints),
      freeBytes: latestValue(group.fields.get(DISK_FIELD_FREE_BYTES)?.points ?? []),
      inodesFree: latestValue(group.fields.get(DISK_FIELD_INODES_FREE)?.points ?? []),
      // Only the drawn series is thinned: `usedPercent`, `freeBytes` and
      // `inodesFree` above read the newest sample of the untrimmed points, and
      // the breakdown table shows those.
      chartSeries:
        usedPoints.length === 0
          ? []
          : thinChartSeries([{ key: DISK_SERIES_KEY, label, points: usedPoints }]),
    });
  }
  return mounts;
}

/** One network interface: both directions as chart series, either may be absent. */
interface NetInterface {
  readonly key: string;
  readonly chartSeries: MetricChartSeries[];
}

/**
 * Groups a network response into one entry per interface, each holding the
 * `recv_bps` and `sent_bps` series it reported (plan 0.4.2).
 */
function groupNetInterfaces(series: readonly MetricSeries[]): NetInterface[] {
  interface NetGroup {
    received?: MetricSeries;
    sent?: MetricSeries;
  }

  const groups = new Map<string, NetGroup>();
  for (const entry of series) {
    const name = entry.tag.interface ?? '';
    let group = groups.get(name);
    if (group === undefined) {
      group = {};
      groups.set(name, group);
    }
    if (entry.field === NET_FIELD_RECV_BPS && group.received === undefined) {
      group.received = entry;
    } else if (entry.field === NET_FIELD_SENT_BPS && group.sent === undefined) {
      group.sent = entry;
    }
  }

  const interfaces: NetInterface[] = [];
  for (const [name, group] of groups) {
    const label = name !== '' ? name : FALLBACK_INTERFACE_LABEL;
    const chartSeries: MetricChartSeries[] = [];
    if (group.received !== undefined) {
      chartSeries.push({
        key: NET_RECEIVED_KEY,
        label: `${label} received`,
        points: group.received.points,
        color: chartColors.net,
      });
    }
    if (group.sent !== undefined) {
      chartSeries.push({
        key: NET_SENT_KEY,
        label: `${label} sent`,
        points: group.sent.points,
        // The family token paints `received`; the second direction takes the
        // theme's secondary-series treatment — muted tone plus a dash — so the
        // pair is separable without the tooltip, and both stay visible where
        // loopback's two directions hold the same value and the curves
        // coincide (plan 0.6.3, 0.6.5; ux-F04).
        color: chart.secondarySeries.color,
        strokeDasharray: chart.secondarySeries.strokeDasharray,
      });
    }
    interfaces.push({ key: label, chartSeries: thinChartSeries(chartSeries) });
  }
  return interfaces;
}

/* ============================================================================
 * Latest values and formatting
 * ========================================================================== */

/** One field of a family's latest-value definition list. */
interface LatestField {
  readonly field: string;
  readonly label: string;
  readonly unit: MetricUnit;
}

/** The five CPU fields a report carries (plan 0.4.2), all percentages. */
const CPU_LATEST_FIELDS: readonly LatestField[] = [
  { field: 'usage_user', label: 'User', unit: '%' },
  { field: 'usage_system', label: 'System', unit: '%' },
  { field: 'usage_idle', label: 'Idle', unit: '%' },
  { field: 'usage_iowait', label: 'IO wait', unit: '%' },
  { field: 'usage_steal', label: 'Steal', unit: '%' },
];

/** The memory fields worth a line beside the chart: used, total, available, cached and swap. */
const MEM_LATEST_FIELDS: readonly LatestField[] = [
  { field: 'used_percent', label: 'Used', unit: '%' },
  { field: 'total_bytes', label: 'Total', unit: 'bytes' },
  { field: 'available_bytes', label: 'Available', unit: 'bytes' },
  { field: 'cached_bytes', label: 'Cached', unit: 'bytes' },
  { field: 'swap_used_percent', label: 'Swap', unit: '%' },
];

/**
 * Integer grouping for inode counts. The locale is pinned because the dashboard
 * is single-locale (plan 0.9.2 excludes internationalisation), so the same
 * count prints the same way on every machine.
 */
const COUNT_FORMAT = new Intl.NumberFormat('en-US', { maximumFractionDigits: 0 });

/** A whole count with grouping, or an em dash when no count could be read. */
function formatCount(value: number | null): string {
  return value === null || !Number.isFinite(value) ? EM_DASH : COUNT_FORMAT.format(value);
}

/** A tag value as a table cell: the value itself, or an em dash when it is blank. */
function cellText(value: string): string {
  return value === '' ? EM_DASH : value;
}

/* ============================================================================
 * Styles — every value comes from theme.ts (plan 0.6.5)
 * ========================================================================== */

const PAGE_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[4],
  minWidth: 0,
};

const TOOLBAR_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  gap: space[3],
  minWidth: 0,
};

const TOOLBAR_NOTE_STYLE: CSSProperties = {
  margin: 0,
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.normal,
};

const CARD_BODY_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[5],
  minWidth: 0,
};

const LATEST_LIST_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  rowGap: space[3],
  columnGap: space[6],
  margin: 0,
  minWidth: 0,
};

const LATEST_ITEM_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[1],
  minWidth: 0,
};

const LATEST_TERM_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.tight,
};

const LATEST_VALUE_STYLE: CSSProperties = {
  margin: 0,
  color: colors.text,
  fontFamily: fonts.mono,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.tight,
};

const CELL_STACK_STYLE: CSSProperties = {
  display: 'inline-flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  gap: space[2],
  minWidth: 0,
};

/* ============================================================================
 * Small pieces of the tab
 * ========================================================================== */

/**
 * A family's newest values as a definition list. Rendered only once a field has
 * a value: before that the chart's own loading or empty state is the whole
 * story, and a list of em dashes would say nothing an operator can use.
 */
function LatestValues({
  values,
  fields,
}: {
  values: Map<string, number> | null;
  fields: readonly LatestField[];
}): ReactElement | null {
  if (values === null || values.size === 0) {
    return null;
  }
  return (
    <dl style={LATEST_LIST_STYLE}>
      {fields.map((item) => (
        <div key={item.field} style={LATEST_ITEM_STYLE}>
          <dt style={LATEST_TERM_STYLE}>{item.label}</dt>
          <dd style={LATEST_VALUE_STYLE}>{formatMetricValue(item.unit, values.get(item.field))}</dd>
        </div>
      ))}
    </dl>
  );
}

/**
 * The error state of one family. An unreachable store is named as an outage,
 * with the sentence that keeps the host's monitoring in view (plan 0.3.3,
 * 0.7.5); any other failure carries the server's own message. Both offer the
 * retry, and neither draws a chart.
 */
function errorState(error: ApiRequestError, onRetry: () => void): ReactElement {
  const message =
    error.code === STORAGE_UNAVAILABLE_CODE ? STORAGE_UNAVAILABLE_MESSAGE : error.message;
  return <StateMessage kind="error" message={message} onRetry={onRetry} />;
}

/**
 * The filesystem breakdown below the disk chart: the newest reading of every
 * mount, with the two marks the plan gives a row — a mount over any of the
 * effective thresholds, and a `tmpfs` mount, which is stored but never alerted
 * (plan 0.4.6). The table renders nothing when the window returned no
 * filesystem, because the chart's empty state already explains the card.
 */
function DiskBreakdown({
  rows,
  thresholds,
}: {
  rows: readonly DiskMount[];
  thresholds: readonly ThresholdInfo[];
}): ReactElement | null {
  if (rows.length === 0) {
    return null;
  }

  const columns: TableColumn<DiskMount>[] = [
    { key: 'mount', header: 'Mount', render: (row) => row.label },
    { key: 'device', header: 'Device', render: (row) => cellText(row.device) },
    { key: 'fstype', header: 'Type', render: (row) => cellText(row.fstype) },
    {
      key: 'used',
      header: 'Used %',
      align: 'right',
      render: (row) => (
        <span style={CELL_STACK_STYLE}>
          <span>{formatMetricValue('%', row.usedPercent)}</span>
          {row.tmpfs ? (
            <StatusBadge tone="neutral" label="not alerted" />
          ) : breachesThreshold(row.usedPercent, thresholds) ? (
            <StatusBadge tone="warning" label="over threshold" />
          ) : null}
        </span>
      ),
    },
    {
      key: 'free',
      header: 'Free',
      align: 'right',
      render: (row) => formatMetricValue('bytes', row.freeBytes),
    },
    {
      key: 'inodes',
      header: 'Inodes free',
      align: 'right',
      render: (row) => formatCount(row.inodesFree),
    },
  ];

  return (
    <Table
      caption="Filesystems in this window"
      columns={columns}
      rows={[...rows]}
      rowKey={(row) => row.key}
    />
  );
}

/* ============================================================================
 * Component
 * ========================================================================== */

/**
 * `MetricChart` memoised for this tab. Four family reads settle one after the
 * other and the range anchor slides every report interval, so the tab renders
 * several times per poll; without memoising, each of those renders would redraw
 * every mounted chart — a 6 h raw chart lays out hundreds of rows — including
 * the families whose data did not change. The props compared here are all
 * referentially stable while a family's response is unchanged: the series come
 * from a `useMemo` per query response (thinned inside it), the thresholds from
 * a `useMemo` per rules response, the y-domain, the empty sentence of each
 * echoed resolution and the empty series are module constants, and unit, title,
 * loading and resolution label are primitives compared by value.
 */
const MemoMetricChart = memo(MetricChart);

/**
 * One chart of the tab: `MemoMetricChart` drawn from a deferred copy of its
 * series.
 *
 * A range switch changes all four families at once — a cached range answers
 * from the cache the moment the button is pressed — and a poll's four responses
 * can settle in one batch, so nine Recharts charts are redrawn in a single
 * commit. Each chart is several milliseconds of main-thread work, which is what
 * makes a switch a long task. Holding the series back by one deferred value
 * makes React render the charts as a transition and yield between them, so the
 * tab's headings, range buttons and tables still update in the urgent render
 * while the nine plots are drawn in time slices.
 *
 * While the deferred render is pending the chart keeps the series it already
 * had — the same thing `keepPreviousData` shows while a ranged read is in
 * flight — so nothing blanks. `useDeferredValue` returns the value it is given
 * on the first render, so a chart mounted with its data in hand draws at once.
 */
const DeferredMetricChart = memo(function DeferredMetricChart(
  props: MetricChartProps,
): ReactElement {
  const series = useDeferredValue(props.series);
  return <MemoMetricChart {...props} series={series} />;
});

/**
 * The Metrics tab: CPU, memory, disk and network for the host named in the
 * route, each chart drawn against the alert thresholds of the rules that judge
 * it, and the resolution the server chose named on every chart.
 */
export function MetricsTab(): ReactElement {
  const { id } = useParams<{ id: string }>();
  const hostId = id ?? '';

  // The resolution the last response echoed. It is kept only so the chart
  // caption can name it: `useMetricRange` never derives `from`, `to`, `range`
  // or the poll cadence from the resolution, so this feedback cannot refetch
  // or loop (plan 0.4.4).
  const [serverResolution, setServerResolution] = useState<MetricResolution | undefined>(undefined);
  // The tab owns the range its four family reads use, so it publishes it for
  // this host: the host header follows the same range and shares these cache
  // entries instead of polling a window of its own (plan 0.4.5).
  const { range, setRange, from, to, resolutionLabel } = useSharedMetricRange(hostId, {
    initialRange: '1h',
    resolution: serverResolution,
  });

  // One hook per family, each on its own 30-second poll (plan 0.4.5). An empty
  // host id leaves every read disabled, which is how a route without an id
  // costs no request.
  const cpuQuery = useHostMetrics(hostId, { family: 'cpu', from, to, rangeKey: range });
  const memQuery = useHostMetrics(hostId, { family: 'mem', from, to, rangeKey: range });
  const diskQuery = useHostMetrics(hostId, { family: 'disk', from, to, rangeKey: range });
  const netQuery = useHostMetrics(hostId, { family: 'net', from, to, rangeKey: range });
  // Rules and their per-host overrides arrive together, which is what lets this
  // host's effective thresholds be resolved here (plan 0.4.6).
  const rulesQuery = useAlertRules({ enabled: hostId !== '' });

  const cpuResolution = cpuQuery.data?.resolution;
  const memResolution = memQuery.data?.resolution;
  const diskResolution = diskQuery.data?.resolution;
  const netResolution = netQuery.data?.resolution;

  // The server's answer is copied into state during render — the adjustment
  // React documents for a value derived from outside the component — because
  // `useMetricRange` runs before the queries whose data carries it. The guard
  // makes the copy idempotent: once stored, the value is never written again,
  // so the render settles on the first answer instead of looping.
  const chosenResolution = cpuResolution ?? memResolution ?? diskResolution ?? netResolution;
  if (chosenResolution !== undefined && chosenResolution !== serverResolution) {
    setServerResolution(chosenResolution);
  }

  const rules = rulesQuery.data;
  const cpuThresholds = useMemo(
    () => effectiveThresholds(rules, hostId, CPU_RULE_METRIC),
    [rules, hostId],
  );
  const memThresholds = useMemo(
    () => effectiveThresholds(rules, hostId, MEM_RULE_METRIC),
    [rules, hostId],
  );
  const diskThresholds = useMemo(
    () => effectiveThresholds(rules, hostId, DISK_RULE_METRIC),
    [rules, hostId],
  );

  // The drawn series are thinned to `MAX_PLOTTED_ROWS` rows here, in the same
  // `useMemo` that builds them: the result keeps its identity while the family's
  // response is unchanged, which is what lets the memoised chart skip a render,
  // and the latest values below still read the untrimmed points.
  const cpuSeries = useMemo<MetricChartSeries[]>(() => {
    if (cpuQuery.data === undefined) {
      return [];
    }
    const points = cpuTotalPoints(cpuQuery.data.series);
    return points.length === 0
      ? []
      : thinChartSeries([{ key: CPU_SERIES_KEY, label: 'total', points }]);
  }, [cpuQuery.data]);

  const memSeries = useMemo<MetricChartSeries[]>(() => {
    if (memQuery.data === undefined) {
      return [];
    }
    const used = pickSeries(memQuery.data.series, MEM_FIELD_USED_PERCENT);
    if (used === undefined || used.points.length === 0) {
      return [];
    }
    return thinChartSeries([{ key: MEM_SERIES_KEY, label: 'used', points: used.points }]);
  }, [memQuery.data]);

  const cpuLatest = useMemo<Map<string, number> | null>(
    () => (cpuQuery.data === undefined ? null : latestByField(cpuQuery.data.series)),
    [cpuQuery.data],
  );
  const memLatest = useMemo<Map<string, number> | null>(
    () => (memQuery.data === undefined ? null : latestByField(memQuery.data.series)),
    [memQuery.data],
  );

  const diskMounts = useMemo<DiskMount[]>(
    () => (diskQuery.data === undefined ? [] : groupDiskMounts(diskQuery.data.series)),
    [diskQuery.data],
  );
  const netInterfaces = useMemo<NetInterface[]>(
    () => (netQuery.data === undefined ? [] : groupNetInterfaces(netQuery.data.series)),
    [netQuery.data],
  );

  // A route that names no host can read nothing, and the hooks above are
  // disabled while that is true, so the tab says what is missing.
  if (hostId === '') {
    return (
      <StateMessage
        kind="error"
        message="No host is named in this address, so there are no metrics to show."
      />
    );
  }

  // One chart per filesystem and per interface, because `MetricChart` keys both
  // the row column it plots and the family colour by a series' `key`: two
  // filesystems keyed `disk` would share one column, and the second would
  // overwrite the first. Each of those charts is titled in the same
  // "<family> usage" form CPU and Memory already use, with the mount or the
  // interface after the em dash `MetricChart`'s accessible name separates its
  // parts with (plan 0.7.5), so a card holding several charts says which one an
  // operator is reading and a card with nothing to plot still names its family.
  const diskCharts = diskMounts.filter((mount) => mount.chartSeries.length > 0);
  const netCharts = netInterfaces.filter((entry) => entry.chartSeries.length > 0);

  return (
    <div style={PAGE_STYLE}>
      <div role="group" aria-label="Metric range" style={TOOLBAR_STYLE}>
        <TimeRangePicker value={range} onChange={setRange} />
        <p style={TOOLBAR_NOTE_STYLE}>Resolution is chosen by the server for this range.</p>
      </div>

      <Card title="CPU">
        <div style={CARD_BODY_STYLE}>
          {cpuQuery.error === null ? (
            <>
              <DeferredMetricChart
                title="CPU usage"
                series={cpuSeries}
                unit="%"
                window={{ from, to }}
                yDomain={PERCENT_DOMAIN}
                thresholds={cpuThresholds}
                loading={cpuQuery.isLoading}
                emptyMessage={emptyWindowMessage(cpuResolution ?? null)}
                resolutionLabel={resolutionLabel}
              />
              <LatestValues values={cpuLatest} fields={CPU_LATEST_FIELDS} />
            </>
          ) : (
            errorState(cpuQuery.error, () => {
              void cpuQuery.refetch();
            })
          )}
        </div>
      </Card>

      <Card title="Memory">
        <div style={CARD_BODY_STYLE}>
          {memQuery.error === null ? (
            <>
              <DeferredMetricChart
                title="Memory usage"
                series={memSeries}
                unit="%"
                window={{ from, to }}
                yDomain={PERCENT_DOMAIN}
                thresholds={memThresholds}
                loading={memQuery.isLoading}
                emptyMessage={emptyWindowMessage(memResolution ?? null)}
                resolutionLabel={resolutionLabel}
              />
              <LatestValues values={memLatest} fields={MEM_LATEST_FIELDS} />
            </>
          ) : (
            errorState(memQuery.error, () => {
              void memQuery.refetch();
            })
          )}
        </div>
      </Card>

      <Card title="Disk">
        <div style={CARD_BODY_STYLE}>
          {diskQuery.error !== null ? (
            errorState(diskQuery.error, () => {
              void diskQuery.refetch();
            })
          ) : (
            <>
              {diskCharts.length === 0 ? (
                <DeferredMetricChart
                  title="Disk usage"
                  series={EMPTY_SERIES}
                  unit="%"
                  window={{ from, to }}
                  yDomain={PERCENT_DOMAIN}
                  loading={diskQuery.isLoading}
                  emptyMessage={emptyWindowMessage(diskResolution ?? null)}
                  resolutionLabel={resolutionLabel}
                />
              ) : (
                diskCharts.map((mount) => (
                  <DeferredMetricChart
                    key={mount.key}
                    title={`Disk usage — ${mount.label}`}
                    series={mount.chartSeries}
                    unit="%"
                    window={{ from, to }}
                    yDomain={PERCENT_DOMAIN}
                    // A `tmpfs` mount is stored but never evaluated (plan 0.4.6),
                    // so its chart carries no threshold to suggest otherwise.
                    thresholds={mount.tmpfs ? undefined : diskThresholds}
                    loading={diskQuery.isLoading}
                    emptyMessage={emptyWindowMessage(diskResolution ?? null)}
                    resolutionLabel={resolutionLabel}
                  />
                ))
              )}
              <DiskBreakdown rows={diskMounts} thresholds={diskThresholds} />
            </>
          )}
        </div>
      </Card>

      <Card title="Network">
        <div style={CARD_BODY_STYLE}>
          {netQuery.error !== null ? (
            errorState(netQuery.error, () => {
              void netQuery.refetch();
            })
          ) : netCharts.length === 0 ? (
            // The network family has no alert rule in plan 0.4.6, so no chart
            // here ever draws a threshold line.
            <DeferredMetricChart
              title="Network usage"
              series={EMPTY_SERIES}
              unit="B/s"
              window={{ from, to }}
              loading={netQuery.isLoading}
              emptyMessage={emptyWindowMessage(netResolution ?? null)}
              resolutionLabel={resolutionLabel}
            />
          ) : (
            netCharts.map((entry) => (
              <DeferredMetricChart
                key={entry.key}
                title={`Network usage — ${entry.key}`}
                series={entry.chartSeries}
                unit="B/s"
                window={{ from, to }}
                loading={netQuery.isLoading}
                emptyMessage={emptyWindowMessage(netResolution ?? null)}
                resolutionLabel={resolutionLabel}
              />
            ))
          )}
        </div>
      </Card>
    </div>
  );
}

export default MetricsTab;

