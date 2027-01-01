/**
 * Behavioural tests for `HostHeader.tsx` — the per-host status strip above the
 * six host tabs (AAP 0.7.5, 0.10.2 row 1).
 *
 * What is pinned here is the header's one metrics read and the cadence line it
 * feeds, because the Metrics tab mounted below it reads the same endpoint:
 *
 * - **While a chart screen holds a range for the host, the header reads that
 *   range** (finding host-header-duplicate-cpu-poll). The chart screen and the
 *   header then share one cache entry for the cpu family, so the page issues one
 *   cpu read per report interval. Before the claim was shared the header kept a
 *   second entry on its own one-hour window and polled it every 30 s for the
 *   lifetime of the page, which put a fifth cpu read in every poll cycle once
 *   the operator had selected another range.
 * - **Alone on the page the header keeps that cadence itself** on its own
 *   one-hour window: one read at mount and one read per report interval after
 *   it (AAP 0.4.5).
 * - **The cadence is measured from raw samples only.** A 5 m or 1 h rollup has
 *   bucket spacing rather than report spacing — 300 s or 3 600 s, which would
 *   read as a measured cadence and a drift badge no host reported — so the
 *   header states the configured interval and that the range cannot be measured
 *   instead (AAP 0.4.4, N3). A failed read and a window with too few raw
 *   samples keep their own legible non-answers.
 *
 * Every case drives the real header, the real range and claim hooks and the
 * real query cache over the hand-written fetch double in `src/test/render.tsx`
 * (AAP 0.5.4 pins no mocking library). The clock is pinned and advanced
 * explicitly, so the poll cycles a case counts are exact rather than timed
 * (AAP 0.14.2).
 */
import { act, fireEvent, screen } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { ReactElement } from 'react';

import { useHostMetrics } from '../../api/queries';
import type { HostSummary, MetricResponse } from '../../api/types';
import { REPORT_INTERVAL_MS, useSharedMetricRange } from '../../hooks/useMetricRange';
import type { TimeRange } from '../../hooks/useMetricRange';
import { createFetchStub, renderWithProviders } from '../../test/render';
import type { FetchStub, FetchStubHandlers, StubResponse } from '../../test/render';
import { HostHeader } from './HostHeader';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** A host id in the ULID form `hosts.id` carries. */
const HOST_ID = '01JQZX9K3M4N5P6Q7R8S9T0V1W';

/** The fixed instant every case measures from. */
const NOW = Date.parse('2026-05-04T10:15:30.000Z');

/** A host that is reporting every 30 s, so the header has a cadence to measure. */
const HOST: HostSummary = {
  id: HOST_ID,
  name: 'sim-a',
  status: 'up',
  last_report_at: '2026-05-04T10:15:00.000Z',
  report_interval_seconds: 30,
  clock_offset_ms: 0,
  agent_version: '1.0.0',
  token_last_four: null,
  token_created_at: null,
  token_revoked_at: null,
  open_alerts: 2,
  labels: {},
};

/** One hour, in seconds: the header's own window when no screen holds a range. */
const HOUR_SECONDS = 3_600;

/** Six hours, in seconds: the largest window the server answers from raw samples. */
const SIX_HOURS_SECONDS = 21_600;

/**
 * The trailing slice an incremental raw poll asks for (`RAW_TAIL_POLL_SPAN_MS`
 * in `api/queries.ts`: three report intervals).
 */
const RAW_TAIL_SECONDS = 90;

/** Three raw samples one report interval apart: the header measures 30 s. */
const RAW_METRICS: MetricResponse = {
  resolution: 'raw',
  series: [
    {
      field: 'usage_idle',
      tag: { cpu: 'cpu-total' },
      points: [
        ['2026-05-04T10:14:00.000Z', 88],
        ['2026-05-04T10:14:30.000Z', 88],
        ['2026-05-04T10:15:00.000Z', 88],
      ],
    },
  ],
};

/**
 * A rolled-up answer whose points sit one 5-minute bucket apart. Measuring the
 * gaps here would report a 300 s cadence and a drift badge — the reason the
 * header measures raw samples only.
 */
const FIVE_MINUTE_METRICS: MetricResponse = {
  resolution: '5m',
  series: [
    {
      field: 'usage_idle',
      tag: { cpu: 'cpu-total' },
      points: [
        ['2026-05-04T10:05:00.000Z', 88],
        ['2026-05-04T10:10:00.000Z', 88],
        ['2026-05-04T10:15:00.000Z', 88],
      ],
    },
  ],
};

/** A raw answer with no samples yet: the header says `measuring…`. */
const EMPTY_METRICS: MetricResponse = { resolution: 'raw', series: [] };

/** A failed metrics read (AAP 0.7.3 uniform error envelope). */
const SERVER_ERROR: StubResponse = {
  status: 500,
  body: { error: { code: 'internal_error', message: 'Metrics store is unavailable', details: {} } },
};

/** The cadence line a raw window with report-spaced samples earns. */
const MEASURED_30_S = 'measured 30 s (configured 30 s)';

/** The sentence a rollup window earns instead of a fabricated cadence. */
const FIVE_MINUTE_SENTENCE =
  "configured 30 s · not measurable at this range's 5-minute average";

/**
 * A chart screen's side of the page: it holds a range for this host through
 * `useSharedMetricRange` and reads the cpu family on it, the way `MetricsTab`
 * does for its four families (AAP 0.4.5).
 */
function ChartSection({
  initialRange,
  nextRange,
}: {
  readonly initialRange: TimeRange;
  readonly nextRange?: TimeRange;
}): ReactElement {
  const { range, setRange, from, to } = useSharedMetricRange(HOST_ID, { initialRange });
  useHostMetrics(HOST_ID, { family: 'cpu', from, to, rangeKey: range });
  return (
    <>
      <p>{`chart section holds ${range}`}</p>
      {nextRange === undefined ? null : (
        <button type="button" onClick={() => setRange(nextRange)}>
          {`hold ${nextRange}`}
        </button>
      )}
    </>
  );
}

/* ============================================================================
 * Harness
 * ========================================================================== */

let stub: FetchStub | null = null;

/** Installs the fetch double for one case; the afterEach hook restores the global. */
function installStub(handlers: FetchStubHandlers): FetchStub {
  const installed = createFetchStub(handlers);
  installed.install();
  stub = installed;
  return installed;
}

/**
 * Answers the way the server does: raw for a window up to 6 h, the 5 m rollup
 * beyond it (AAP 0.4.4). The answer is chosen from the window each request
 * carries, so a case cannot pass on a response the server would not have sent.
 */
function serverMetrics(): FetchStubHandlers {
  return {
    'GET /api/v1/hosts/:id/metrics': (call) => {
      const params = new URL(call.url).searchParams;
      const seconds =
        (Date.parse(params.get('to') ?? '') - Date.parse(params.get('from') ?? '')) / 1_000;
      return { body: seconds > SIX_HOURS_SECONDS ? FIVE_MINUTE_METRICS : RAW_METRICS };
    },
  };
}

/**
 * The window of every cpu metrics read the stub has seen, in seconds, oldest
 * first. A wrong range or a duplicate read reads plainly as a wrong list.
 */
function cpuReads(installed: FetchStub): number[] {
  return installed
    .callsFor('GET', '/api/v1/hosts/:id/metrics')
    .filter((call) => new URL(call.url).searchParams.get('family') === 'cpu')
    .map((call) => {
      const params = new URL(call.url).searchParams;
      return (Date.parse(params.get('to') ?? '') - Date.parse(params.get('from') ?? '')) / 1_000;
    });
}

/**
 * Let the promise chains a case started settle, and run the zero-delay timers
 * TanStack Query schedules its notifications with: the fake clock runs a timer
 * scheduled at the current instant only once it moves past it, so the advance is
 * one millisecond rather than none (AAP 0.14.2).
 */
async function settle(): Promise<void> {
  await act(async () => {
    await vi.advanceTimersByTimeAsync(1);
  });
}

/**
 * Poll `assert` across those advances until it stops throwing, so a case waits
 * for the state it describes rather than for a duration. The assertion's own
 * failure is re-thrown once the passes run out.
 */
async function waitUntil(assert: () => void, passes = 100): Promise<void> {
  for (let pass = 0; ; pass += 1) {
    try {
      assert();
      return;
    } catch (error) {
      if (pass >= passes) {
        throw error instanceof Error ? error : new Error(String(error));
      }
    }
    await settle();
  }
}

/** Advances the fake clock by one report interval, flushing what it wakes. */
async function advanceOnePollInterval(): Promise<void> {
  await act(async () => {
    await vi.advanceTimersByTimeAsync(REPORT_INTERVAL_MS);
  });
}

beforeEach(() => {
  // AAP 0.14.2: no wall clock. The fixed instant makes every window an exact
  // value, and the fake clock is advanced deterministically by the cases that
  // count poll cycles.
  vi.useFakeTimers();
  vi.setSystemTime(NOW);
});

afterEach(() => {
  stub?.uninstall();
  stub = null;
  vi.useRealTimers();
});

/* ============================================================================
 * The shared read
 * ========================================================================== */

describe('HostHeader: the metrics read it shares with a chart screen', () => {
  it('follows the range a chart screen holds, so one cpu read per interval serves the page', async () => {
    const installed = installStub(serverMetrics());
    const { queryClient } = renderWithProviders(
      <>
        <HostHeader host={HOST} />
        <ChartSection initialRange="1h" nextRange="6h" />
      </>,
    );

    // On the default range the header and the chart screen read one cache
    // entry, so the page makes one cpu read, not one per screen.
    await waitUntil(() => {
      expect(cpuReads(installed)).toEqual([HOUR_SECONDS]);
    });

    // Nothing is polled before a report interval has passed.
    installed.reset();
    await act(async () => {
      await vi.advanceTimersByTimeAsync(12_000);
    });
    expect(cpuReads(installed)).toEqual([]);

    // The header follows the switch, so it costs one read of the 6 h window and
    // no read of the one-hour window the header used to keep to itself.
    fireEvent.click(screen.getByRole('button', { name: 'hold 6h' }));
    await waitUntil(() => {
      expect(cpuReads(installed)).toEqual([SIX_HOURS_SECONDS]);
    });

    // One live cache entry for the cpu family, and it is the 6 h one: the
    // header reads what the chart screen reads, and no entry on the header's
    // own one-hour window is left with anything observing it.
    const observedCpuQueries = queryClient
      .getQueryCache()
      .findAll({ queryKey: ['host', HOST_ID, 'metrics', 'cpu'] })
      .filter((query) => query.getObserversCount() > 0);
    expect(observedCpuQueries.map((query) => query.queryKey)).toEqual([
      ['host', HOST_ID, 'metrics', 'cpu', '6h'],
    ]);

    // Both screens observe that entry, and only the chart screen's observer
    // carries a poll: the header's observer is configured with none, because a
    // second 30 s timer on the same entry is a second read per cycle (AAP 0.4.5).
    const cpuQuery = queryClient
      .getQueryCache()
      .find({ queryKey: ['host', HOST_ID, 'metrics', 'cpu', '6h'] });
    const pollIntervals = (cpuQuery?.observers ?? []).map(
      (observer) => observer.options.refetchInterval,
    );
    expect(pollIntervals).toHaveLength(2);
    expect(pollIntervals.filter((interval) => interval === REPORT_INTERVAL_MS)).toHaveLength(1);
    expect(pollIntervals.filter((interval) => interval === false)).toHaveLength(1);

    // Each poll cycle is one read — the chart screen's tail of the 6 h window.
    installed.reset();
    await advanceOnePollInterval();
    expect(cpuReads(installed)).toEqual([RAW_TAIL_SECONDS]);

    installed.reset();
    await advanceOnePollInterval();
    expect(cpuReads(installed)).toEqual([RAW_TAIL_SECONDS]);

    // The cadence line still reports the measured interval, read from the raw
    // samples the 6 h window carries (AAP 0.10.2 row 1).
    await waitUntil(() => {
      expect(screen.getByText(MEASURED_30_S)).toBeInTheDocument();
    });
    expect(screen.queryByText('cadence drift')).toBeNull();
  });

  it('keeps its own 30 s poll of a one-hour window when no chart screen holds the host', async () => {
    const installed = installStub(serverMetrics());
    renderWithProviders(<HostHeader host={HOST} />);

    await waitUntil(() => {
      expect(cpuReads(installed)).toEqual([HOUR_SECONDS]);
    });

    // With no claim the header is the only reader, so it polls at one report
    // interval: one incremental tail read per cycle, and no faster (AAP 0.4.5).
    installed.reset();
    await advanceOnePollInterval();
    expect(cpuReads(installed)).toEqual([RAW_TAIL_SECONDS]);

    expect(screen.getByText(MEASURED_30_S)).toBeInTheDocument();
  });
});

/* ============================================================================
 * The cadence line
 * ========================================================================== */

describe('HostHeader: the cadence line', () => {
  it('states that a rollup window cannot be measured instead of fabricating a cadence', async () => {
    const installed = installStub(serverMetrics());
    renderWithProviders(
      <>
        <HostHeader host={HOST} />
        <ChartSection initialRange="24h" />
      </>,
    );

    // The 24 h window is answered from the 5 m rollup, whose 300 s bucket
    // spacing is not a report interval (AAP 0.4.4).
    await waitUntil(() => {
      expect(screen.getByText(FIVE_MINUTE_SENTENCE)).toBeInTheDocument();
    });
    await waitUntil(() => {
      expect(cpuReads(installed)).toContain(24 * HOUR_SECONDS);
    });

    // Nothing was measured, so nothing can have drifted: no fabricated number
    // and no drift badge (AAP N3).
    expect(screen.queryByText(/^measured /)).toBeNull();
    expect(screen.queryByText('cadence drift')).toBeNull();
  });

  const NON_ANSWERS: readonly {
    readonly name: string;
    readonly handler: () => StubResponse;
    readonly expected: string;
  }[] = [
    {
      name: 'a raw window that holds no samples yet',
      handler: () => ({ body: EMPTY_METRICS }),
      expected: 'measuring…',
    },
    {
      name: 'a failed metrics read',
      handler: () => SERVER_ERROR,
      expected: 'not measurable',
    },
  ];

  it.each(NON_ANSWERS)('answers "$expected" for $name, with no drift badge', async ({
    handler,
    expected,
  }) => {
    installStub({ 'GET /api/v1/hosts/:id/metrics': handler });
    renderWithProviders(<HostHeader host={HOST} />);

    await waitUntil(() => {
      expect(screen.getByText(expected)).toBeInTheDocument();
    });
    expect(screen.queryByText('cadence drift')).toBeNull();
  });
});
