/**
 * Unit tests for the metric-range hook (`frontend/src/hooks/useMetricRange.ts`,
 * AAP 0.6.4 gap 2: the single place a chart screen turns a range into the
 * window it requests).
 *
 * One half of the file pins arithmetic: every range maps to the window its name
 * promises, measured from the instant it was chosen, and slides forward once
 * per report interval so chart data is at most one interval old (AAP N5). A
 * screen whose window keys an on-demand report query switches the slide off
 * (`slideWindow: false`), so its window stays on the instant it mounted or the
 * range was last chosen and its reports re-run only on a parameter change
 * (AAP 0.4.5).
 *
 * The other half pins a negative, which is why the hook is tested directly: the
 * server chooses the resolution from the window it is asked for (raw ≤ 6h, 5m ≤
 * 30d, 1h beyond — AAP 0.4.4) and `GET /hosts/{id}/metrics` accepts no
 * client-supplied `step` (AAP 0.7.3). A client that could send one would ask
 * for raw 30-day data and disagree with the rule the backend applies. So the
 * window builder emits only `from` and `to`, the hook's returned object carries
 * no resolution parameter, and the `resolution` the server reports changes
 * nothing but the label it renders.
 *
 * The clock is pinned to one fixed instant in `beforeEach`, so the ISO strings
 * and durations asserted here are the same on every run and in any test order.
 */
import { act, renderHook } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import type { MetricResolution } from '../api/types';
import {
  DEFAULT_RANGE,
  RANGE_OPTIONS,
  REPORT_INTERVAL_MS,
  rangeDurationMs,
  rangeToWindow,
  useClaimedMetricRange,
  useMetricRange,
  useSharedMetricRange,
} from './useMetricRange';
import type { TimeRange } from './useMetricRange';

/** The fixed instant every case measures from: the report timestamp of AAP 0.4.2. */
const NOW = Date.parse('2026-05-04T10:15:30.000Z');

/** The ISO-8601 form a window endpoint carries, so a wrong instant reads plainly. */
function iso(ms: number): string {
  return new Date(ms).toISOString();
}

/** One range and the exact span its name promises. */
interface RangeDuration {
  range: TimeRange;
  ms: number;
}

const RANGE_DURATIONS: ReadonlyArray<RangeDuration> = [
  { range: '1h', ms: 3_600_000 },
  { range: '6h', ms: 21_600_000 },
  { range: '24h', ms: 86_400_000 },
  { range: '7d', ms: 604_800_000 },
  { range: '30d', ms: 2_592_000_000 },
];

/** One server-chosen resolution and the label the dashboard shows for it. */
interface ResolutionCase {
  resolution: MetricResolution;
  label: string;
}

const RESOLUTION_CASES: ReadonlyArray<ResolutionCase> = [
  { resolution: 'raw', label: 'raw (30 s)' },
  { resolution: '5m', label: '5-minute average' },
  { resolution: '1h', label: '1-hour average' },
];

/**
 * Keys whose presence on either surface would mean the client had chosen a
 * resolution: names a window endpoint must never carry (AAP 0.7.3).
 */
const FORBIDDEN_WINDOW_KEYS = ['step', 'bucket', 'resolution', 'interval', 'limit'] as const;

/** Keys the hook result itself must not carry, the same rule at the other surface. */
const FORBIDDEN_RESULT_KEYS = ['step', 'bucket', 'resolutionParam', 'interval'] as const;

beforeEach(() => {
  vi.useFakeTimers();
  vi.setSystemTime(NOW);
});

afterEach(() => {
  vi.useRealTimers();
});

describe('RANGE_OPTIONS', () => {
  it('offers exactly the five ranges, in ascending order', () => {
    expect(RANGE_OPTIONS).toHaveLength(5);
    expect(RANGE_OPTIONS.map((option) => option.value)).toEqual(['1h', '6h', '24h', '7d', '30d']);
  });

  it('carries the labels the time range picker renders verbatim', () => {
    expect(RANGE_OPTIONS.map((option) => [option.value, option.label])).toEqual([
      ['1h', 'Last hour'],
      ['6h', 'Last 6 hours'],
      ['24h', 'Last 24 hours'],
      ['7d', 'Last 7 days'],
      ['30d', 'Last 30 days'],
    ]);
  });

  it('gives every option a non-empty label', () => {
    for (const option of RANGE_OPTIONS) {
      expect(option.label.trim()).not.toBe('');
    }
  });
});

describe('range defaults', () => {
  it('defaults to the last hour', () => {
    expect(DEFAULT_RANGE).toBe('1h');
  });

  it('polls once per agent report interval', () => {
    expect(REPORT_INTERVAL_MS).toBe(30_000);
  });
});

describe('rangeDurationMs', () => {
  it.each(RANGE_DURATIONS)('measures $range as $ms ms', ({ range, ms }) => {
    expect(rangeDurationMs(range)).toBe(ms);
  });
});

describe('rangeToWindow', () => {
  it.each(RANGE_DURATIONS)('spans exactly $ms ms ending at now for $range', ({ range, ms }) => {
    const endpoints = rangeToWindow(range, NOW);

    expect(endpoints.to).toBe(iso(NOW));
    expect(Date.parse(endpoints.to) - Date.parse(endpoints.from)).toBe(ms);
  });

  it('starts the last hour exactly 3 600 000 ms before now', () => {
    expect(rangeToWindow('1h', NOW)).toEqual({
      from: iso(NOW - 3_600_000),
      to: iso(NOW),
    });
  });

  it('emits only from and to, so no resolution parameter can ride along', () => {
    const keys = Object.keys(rangeToWindow('30d', NOW));

    expect([...keys].sort()).toEqual(['from', 'to']);
    for (const forbidden of FORBIDDEN_WINDOW_KEYS) {
      expect(keys).not.toContain(forbidden);
    }
  });
});

describe('useMetricRange', () => {
  it('starts on the default range with a report-interval poll cadence', () => {
    const { result } = renderHook(() => useMetricRange());
    const window = rangeToWindow('1h', NOW);

    expect(result.current.range).toBe('1h');
    expect(result.current.pollIntervalMs).toBe(REPORT_INTERVAL_MS);
    expect(result.current.from).toBe(window.from);
    expect(result.current.to).toBe(window.to);
  });

  it('honours an initial range', () => {
    const { result } = renderHook(() => useMetricRange({ initialRange: '24h' }));

    expect(result.current.range).toBe('24h');
    expect(Date.parse(result.current.to) - Date.parse(result.current.from)).toBe(86_400_000);
  });

  it('moves the window when the range changes', () => {
    const { result } = renderHook(() => useMetricRange());

    act(() => {
      result.current.setRange('7d');
    });

    expect(result.current.range).toBe('7d');
    expect(Date.parse(result.current.to) - Date.parse(result.current.from)).toBe(604_800_000);
  });

  it('measures a changed range from the moment it is chosen, not from mount', () => {
    const { result } = renderHook(() => useMetricRange({ initialRange: '24h' }));

    act(() => {
      vi.setSystemTime(NOW + 60_000);
    });
    act(() => {
      result.current.setRange('1h');
    });

    expect(result.current.range).toBe('1h');
    expect(result.current.to).toBe(iso(NOW + 60_000));
    expect(result.current.from).toBe(iso(NOW + 60_000 - 3_600_000));
  });

  it('slides the window forward by one report interval without changing its length', () => {
    const { result } = renderHook(() => useMetricRange());
    const lengthBefore = Date.parse(result.current.to) - Date.parse(result.current.from);

    expect(lengthBefore).toBe(3_600_000);

    act(() => {
      vi.advanceTimersByTime(REPORT_INTERVAL_MS);
    });

    expect(result.current.to).toBe(iso(NOW + REPORT_INTERVAL_MS));
    expect(Date.parse(result.current.to) - Date.parse(result.current.from)).toBe(lengthBefore);
  });

  it.each([1, 4])(
    'keeps a fixed window unchanged after %i report intervals when the slide is off',
    (intervals) => {
      const { result } = renderHook(() => useMetricRange({ slideWindow: false }));
      const window = rangeToWindow('1h', NOW);

      act(() => {
        vi.advanceTimersByTime(REPORT_INTERVAL_MS * intervals);
      });

      expect(result.current.range).toBe('1h');
      expect(result.current.from).toBe(window.from);
      expect(result.current.to).toBe(window.to);
    },
  );

  it('re-anchors a fixed window at the chosen instant when a range is chosen later', () => {
    const { result } = renderHook(() =>
      useMetricRange({ slideWindow: false, initialRange: '24h' }),
    );

    act(() => {
      vi.advanceTimersByTime(REPORT_INTERVAL_MS * 3);
    });
    expect(result.current.to).toBe(iso(NOW));

    act(() => {
      result.current.setRange('6h');
    });

    expect(result.current.range).toBe('6h');
    expect(result.current.to).toBe(iso(NOW + REPORT_INTERVAL_MS * 3));
    expect(result.current.from).toBe(iso(NOW + REPORT_INTERVAL_MS * 3 - 21_600_000));
  });
});

describe('sharing a range with another screen', () => {
  it('publishes the range of a mounted owner for the host it shows', () => {
    const { result } = renderHook(() => ({
      owner: useSharedMetricRange('host-1', { initialRange: '24h' }),
      claimed: useClaimedMetricRange('host-1'),
    }));

    expect(result.current.owner.range).toBe('24h');
    expect(result.current.claimed).toBe('24h');
  });

  it('publishes a range change in place, so a follower never renders a null claim', () => {
    // Every value the follower is handed, in render order. A publisher that
    // released the claim before re-claiming the new range would hand it a null
    // in between, which is what would send it back to its own range and create
    // the second cache entry this store exists to prevent.
    const seen: (TimeRange | null)[] = [];
    const { result } = renderHook(() => {
      const owner = useSharedMetricRange('host-1', { initialRange: '1h' });
      const claimed = useClaimedMetricRange('host-1');
      seen.push(claimed);
      return { owner, claimed };
    });

    expect(result.current.claimed).toBe('1h');
    // Only what the range change renders: the mount's own first render, before
    // the owner's publish effect had run, is not part of the transition.
    seen.length = 0;

    act(() => {
      result.current.owner.setRange('6h');
    });

    expect(result.current.claimed).toBe('6h');
    // The claim the follower saw on the way there: the old range until the
    // owner's effect published the new one, and the new range from then on. A
    // release-then-claim would have put a null in between.
    expect(seen).toEqual(['1h', '6h']);
  });

  it('releases the claim on unmount so it cannot leak into a later mount', () => {
    const owner = renderHook(() => useSharedMetricRange('host-1', { initialRange: '7d' }));
    const follower = renderHook(() =>
      useMetricRange({ initialRange: '1h', range: useClaimedMetricRange('host-1') ?? undefined }),
    );
    expect(follower.result.current.range).toBe('7d');

    act(() => {
      owner.unmount();
    });

    expect(renderHook(() => useClaimedMetricRange('host-1')).result.current).toBeNull();
    expect(follower.result.current.range).toBe('1h');
  });

  it('claims nothing for an empty owner, so a route without a host id shares nothing', () => {
    const { result } = renderHook(() => {
      const owner = useSharedMetricRange('', { initialRange: '30d' });
      return {
        owner,
        empty: useClaimedMetricRange(''),
        other: useClaimedMetricRange('host-1'),
      };
    });

    expect(result.current.owner.range).toBe('30d');
    expect(result.current.empty).toBeNull();
    expect(result.current.other).toBeNull();
  });

  it('makes a consumer that passes the claim follow the owner range and window', () => {
    const { result } = renderHook(() => {
      const owner = useSharedMetricRange('host-1', { initialRange: '1h' });
      const claimed = useClaimedMetricRange('host-1');
      const follower = useMetricRange({ initialRange: '1h', range: claimed ?? undefined });
      return { owner, follower };
    });

    const hour = rangeToWindow('1h', NOW);
    expect(result.current.follower.range).toBe('1h');
    expect(result.current.follower.from).toBe(hour.from);
    expect(result.current.follower.to).toBe(hour.to);

    act(() => {
      result.current.owner.setRange('6h');
    });

    const sixHours = rangeToWindow('6h', NOW);
    expect(result.current.follower.range).toBe('6h');
    expect(result.current.follower.from).toBe(sixHours.from);
    expect(result.current.follower.to).toBe(sixHours.to);
  });

  it('reports the owner range and window instead of its own selection', () => {
    const { result } = renderHook(() => useMetricRange({ initialRange: '24h', range: '6h' }));

    const sixHours = rangeToWindow('6h', NOW);
    expect(result.current.range).toBe('6h');
    expect(result.current.from).toBe(sixHours.from);
    expect(result.current.to).toBe(sixHours.to);
    // The slide still applies to the followed window: data stays at most one
    // report interval old (plan N5).
    act(() => {
      vi.advanceTimersByTime(REPORT_INTERVAL_MS);
    });
    expect(result.current.to).toBe(iso(NOW + REPORT_INTERVAL_MS));
    expect(result.current.range).toBe('6h');
  });
});

describe('the resolution the server reports', () => {
  it.each(RESOLUTION_CASES)('labels $resolution as "$label"', ({ resolution, label }) => {
    const { result } = renderHook(() => useMetricRange({ resolution }));

    expect(result.current.resolution).toBe(resolution);
    expect(result.current.resolutionLabel).toBe(label);
  });

  it('labels nothing until a resolution has been received', () => {
    const { result } = renderHook(() => useMetricRange());

    expect(result.current.resolution).toBeNull();
    expect(result.current.resolutionLabel).toBe('');
  });

  it('labels nothing for an explicit null resolution', () => {
    const { result } = renderHook(() => useMetricRange({ resolution: null }));

    expect(result.current.resolution).toBeNull();
    expect(result.current.resolutionLabel).toBe('');
  });

  it('leaves the window, the range and the poll cadence untouched', () => {
    const raw = renderHook(() => useMetricRange({ resolution: 'raw' }));
    const hourly = renderHook(() => useMetricRange({ resolution: '1h' }));

    expect(hourly.result.current.from).toBe(raw.result.current.from);
    expect(hourly.result.current.to).toBe(raw.result.current.to);
    expect(hourly.result.current.range).toBe(raw.result.current.range);
    expect(hourly.result.current.pollIntervalMs).toBe(raw.result.current.pollIntervalMs);
  });

  it('exposes no resolution or step parameter on the hook result', () => {
    const { result } = renderHook(() => useMetricRange({ resolution: '5m' }));
    const keys = Object.keys(result.current);

    // `resolution` and `resolutionLabel` are display fields the server reported;
    // anything that would ask the server for a resolution is what must be absent.
    expect([...keys].sort()).toEqual([
      'from',
      'pollIntervalMs',
      'range',
      'resolution',
      'resolutionLabel',
      'setRange',
      'to',
    ]);
    for (const forbidden of FORBIDDEN_RESULT_KEYS) {
      expect(keys).not.toContain(forbidden);
    }
  });
});
