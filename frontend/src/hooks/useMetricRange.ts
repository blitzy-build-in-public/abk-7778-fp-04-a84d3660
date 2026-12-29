import { useCallback, useEffect, useMemo, useState } from 'react';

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
  const [range, setRangeState] = useState<TimeRange>(options?.initialRange ?? DEFAULT_RANGE);
  const [anchorMs, setAnchorMs] = useState<number>(() => Date.now());
  const slideWindow = options?.slideWindow ?? true;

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
