import { useCallback, useEffect, useMemo, useState, useSyncExternalStore } from 'react';

import type { MetricResolution } from '../api/types';

export type TimeRange = '1h' | '6h' | '24h' | '7d' | '30d';

export interface RangeOption {
  value: TimeRange;
  label: string;
}

export const RANGE_OPTIONS: readonly RangeOption[] = [
  { value: '1h', label: 'Last hour' },
  { value: '6h', label: 'Last 6 hours' },
  { value: '24h', label: 'Last 24 hours' },
  { value: '7d', label: 'Last 7 days' },
  { value: '30d', label: 'Last 30 days' },
];

export const DEFAULT_RANGE: TimeRange = '1h';

export const REPORT_INTERVAL_MS = 30_000;

const RANGE_DURATION_MS: Record<TimeRange, number> = {
  '1h': 3_600_000,
  '6h': 21_600_000,
  '24h': 86_400_000,
  '7d': 604_800_000,
  '30d': 2_592_000_000,
};

export const RESOLUTION_LABELS: Record<MetricResolution, string> = {
  raw: 'raw (30 s)',
  '5m': '5-minute average',
  '1h': '1-hour average',
};

export function rangeDurationMs(range: TimeRange): number {
  return RANGE_DURATION_MS[range];
}

/**
 * Turns a range into the window a chart screen requests. The result carries
 * exactly `from` and `to`: the server picks the resolution from the window
 * (raw ≤ 6h, 5m ≤ 30d, 1h beyond), so no `step`, `bucket` or `resolution`
 * parameter may ever be produced here.
 */
export function rangeToWindow(range: TimeRange, now: number): { from: string; to: string } {
  return {
    from: new Date(now - rangeDurationMs(range)).toISOString(),
    to: new Date(now).toISOString(),
  };
}

/**
 * The relative look-back each range asks for, written out per range rather than
 * assembled from the value: the API reads a look-back only in its own
 * `-<count><m|h|d>` grammar, so a range added later whose unit that grammar
 * does not take fails to compile here instead of sending a bound the server
 * refuses.
 */
const RANGE_LOOKBACKS: Record<TimeRange, string> = {
  '1h': '-1h',
  '6h': '-6h',
  '24h': '-24h',
  '7d': '-7d',
  '30d': '-30d',
};

/**
 * Turns a range into the relative look-back a polled window requests. This is
 * the range's one home (plan 0.6.4 gap 2): the server anchors a look-back at
 * the instant each request arrives, and anchors a missing upper bound at that
 * same instant, so a screen that polls or refetches on a pushed event reads the
 * freshest window of that length rather than one frozen when the operator chose
 * it. The result is the look-back alone: the server picks the resolution from
 * the window, so no `step`, `bucket` or `resolution` parameter may ever be
 * produced here.
 */
export function rangeToLookback(range: TimeRange): string {
  return RANGE_LOOKBACKS[range];
}

export interface MetricRangeOptions {
  initialRange?: TimeRange;
  resolution?: MetricResolution | null;
  /**
   * Whether the window slides forward once per report interval. Defaults to
   * `true` for the polled chart screens, whose data must be at most one report
   * interval old (plan N5). A screen whose `from`/`to` keys an on-demand report
   * query passes `false`, so the window stays fixed on the instant it mounted
   * or the range was last chosen and only a parameter change re-runs the
   * report (plan 0.4.5).
   */
  slideWindow?: boolean;
  /**
   * The range another mounted screen owns for the same host — what
   * `useClaimedMetricRange` returns — or `undefined` while no screen owns one.
   * When given, the hook reports that range and its window instead of its own
   * selection, so its reads land on the cache entry the owning screen already
   * polls rather than on a second entry of their own. The hook's own selection
   * is untouched, so a consumer falls back to it the moment the claim goes.
   */
  range?: TimeRange;
}

export interface MetricRange {
  range: TimeRange;
  setRange: (next: TimeRange) => void;
  from: string;
  to: string;
  pollIntervalMs: number;
  resolution: MetricResolution | null;
  resolutionLabel: string;
}

export function useMetricRange(options?: MetricRangeOptions): MetricRange {
  const [selectedRange, setRangeState] = useState<TimeRange>(
    options?.initialRange ?? DEFAULT_RANGE,
  );
  const [anchorMs, setAnchorMs] = useState<number>(() => Date.now());
  const slideWindow = options?.slideWindow ?? true;
  // A range another screen owns wins over this hook's own selection: the caller
  // is following the screen that polls the cache entry, so its window has to be
  // that screen's window (plan 0.4.5).
  const range = options?.range ?? selectedRange;

  // Slides the window once per report interval so chart data is at most one
  // report interval old. The metrics query is keyed by `range`, not by
  // `from`/`to`, so advancing `to` refetches the same cache entry. A caller
  // whose window keys an on-demand report query turns the slide off: no timer
  // is scheduled at all, so its reports re-run only on a parameter change
  // (plan 0.4.5).
  useEffect(() => {
    if (!slideWindow) {
      return;
    }
    const timer = setInterval(() => {
      setAnchorMs(Date.now());
    }, REPORT_INTERVAL_MS);
    return () => {
      clearInterval(timer);
    };
  }, [slideWindow]);

  // Re-anchors in the same update as the range change, so a newly chosen range
  // is measured from now rather than from whenever the component mounted.
  const setRange = useCallback((next: TimeRange) => {
    setRangeState(next);
    setAnchorMs(Date.now());
  }, []);

  const { from, to } = useMemo(() => rangeToWindow(range, anchorMs), [range, anchorMs]);
  const resolution = options?.resolution ?? null;

  return {
    range,
    setRange,
    from,
    to,
    pollIntervalMs: REPORT_INTERVAL_MS,
    resolution,
    resolutionLabel: resolution === null ? '' : RESOLUTION_LABELS[resolution],
  };
}

/* ============================================================================
 * The range a mounted chart screen holds for a host
 * ========================================================================== */

/**
 * Which range each mounted chart screen currently shows, keyed by the host the
 * screen belongs to.
 *
 * Two screens of the same host can read the same metrics cache entry only when
 * they agree on its `rangeKey` (plan 0.4.5, `queryKeys.hostMetrics` in
 * `api/queries.ts`). The host header needs a cpu series to measure the report
 * cadence, and the chart tabs hold the range the operator chose: without this
 * store the header would keep a second entry of its own, polled on its own 30 s
 * timer for as long as the page stayed open. The screen that owns the range
 * publishes it here while it is mounted, and the header follows it.
 *
 * The store is module-scoped and read through `useSyncExternalStore` — no
 * provider and no context, the shape `hooks/useStream.ts` already uses — and an
 * entry exists only while its owner is mounted, so a range can never leak from
 * one mount or one test into the next.
 */
const claimedRanges = new Map<string, TimeRange>();

const claimListeners = new Set<() => void>();

/** Tells every subscriber the claimed ranges changed. */
function notifyClaims(): void {
  // A copy of the set, because a listener that unsubscribes during delivery
  // would otherwise shorten the loop that is still running.
  for (const listener of [...claimListeners]) {
    listener();
  }
}

/** Subscribes to claim changes; the returned function unsubscribes. */
function subscribeToClaims(listener: () => void): () => void {
  claimListeners.add(listener);
  return () => {
    claimListeners.delete(listener);
  };
}

/**
 * The range a mounted screen holds for `owner`, or `null` when none does. The
 * snapshot is a `TimeRange` string or `null`, so React's identity comparison
 * sees a change exactly when the claimed range changes.
 */
function claimedRange(owner: string): TimeRange | null {
  return claimedRanges.get(owner) ?? null;
}

/**
 * The metric range of a screen that owns it: exactly `useMetricRange`, plus it
 * publishes the selected range for `owner` — the host id the screen shows —
 * while it is mounted and releases it on unmount. An empty owner claims
 * nothing, which is what a route without a host id needs.
 *
 * A range change is written over the existing entry in place rather than by
 * releasing and re-claiming it: a subscriber that saw `null` in between would
 * fall back to its own range, creating the very second cache entry and second
 * poll this store exists to prevent.
 */
export function useSharedMetricRange(owner: string, options?: MetricRangeOptions): MetricRange {
  const metricRange = useMetricRange(options);
  const { range } = metricRange;

  // Publishes the claim, and rewrites it in place when the range changes. The
  // entry belongs to this mount, so the release lives in its own effect keyed
  // on the owner alone: a range change must never clear the claim.
  useEffect(() => {
    if (owner === '') {
      return;
    }
    claimedRanges.set(owner, range);
    notifyClaims();
  }, [owner, range]);

  useEffect(() => {
    if (owner === '') {
      return;
    }
    return () => {
      claimedRanges.delete(owner);
      notifyClaims();
    };
  }, [owner]);

  return metricRange;
}

/**
 * The range a mounted screen currently holds for `owner`, or `null` when none
 * is mounted. A consumer passes the result to `useMetricRange({ range })` so
 * its reads share that screen's cache entry, and stops polling the entry itself
 * while a claim exists.
 */
export function useClaimedMetricRange(owner: string): TimeRange | null {
  const getSnapshot = useCallback(
    (): TimeRange | null => (owner === '' ? null : claimedRange(owner)),
    [owner],
  );
  return useSyncExternalStore(subscribeToClaims, getSnapshot);
}
