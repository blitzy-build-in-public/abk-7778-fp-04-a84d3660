/**
 * Behavioural tests for `MetricsTab.tsx` — the host detail Metrics tab
 * (AAP 0.7.5 host detail → Metrics, 0.4.6 threshold configuration model, 0.6.4
 * gap 1, 0.14.2 component tests).
 *
 * `alert_rules` constrains a rule's `name` alone, so a single metric family can
 * carry several enabled rules (a 70% warning beside an 85% critical). The tab
 * once took the first rule matching the family, which left every later rule's
 * threshold undrawn and let the API's id order decide the line an operator
 * saw. What is pinned here is that every enabled rule of the family draws its
 * own threshold line, in ascending value order rather than API order, and that
 * the per-host override replaces `enabled` and `threshold` for this host alone
 * (AAP 0.4.6): disabling one rule removes its line while the global rule keeps
 * drawing, and an overridden threshold is the one labelled.
 *
 * One case pins the network family's two series: an interface carries `recv_bps`
 * and `sent_bps` as one chart's pair, received in the family token
 * `chartColors.net` and sent in the theme's secondary-series treatment — the
 * muted text tone plus a dash — so the two lines and their legend swatches are
 * told apart without the tooltip, and both stay visible where the directions
 * hold the same value (finding ux-F04, AAP 0.6.3, 0.6.5).
 *
 * The chart headings are pinned as well: every family's charts carry a title in
 * the "CPU usage" / "Memory usage" form the tab already used, so the Disk and
 * Network cards name each filesystem and interface they draw and their empty
 * states still say which family they stand for.
 *
 * And the row count a drawn chart is handed is pinned: a raw 6 h window holds
 * 720 samples per series, so `thinChartSeries` reduces it to at most
 * `MAX_PLOTTED_ROWS` rows by min/max bucketing over the union of the series'
 * timestamps — keeping each peak inside a bucket that dropped its neighbours,
 * each series' first and last sample, and leaving the input's array reference
 * alone when the rows already fit. The last case reads the rendered CPU curve
 * and checks both that it plots no more than the cap and that it still reaches
 * its spike.
 *
 * The sentence an empty window carries follows the resolution the server
 * echoed (AAP 0.4.4, 0.7.5, N3): a raw window (≤ 6 h) is answered from the
 * host's own samples and still says the host may have stopped reporting, while
 * a `5m`/`1h` window is answered from a rollup bucket the aggregation task
 * fills on its own schedule, so it names that resolution and the rollup and
 * blames no host shown UP.
 *
 * Every case drives the real component, the real query hooks and the
 * hand-written fetch double in `src/test/render.tsx` (AAP 0.5.4 pins no mocking
 * library). Recharts 3.11 lays out in jsdom from the fixed box
 * `src/test/setup.ts` answers for every element, so each assertion reads the
 * rendered SVG the way `MetricChart.test.tsx` does. No clock is advanced and no
 * state is shared between cases (AAP 0.14.2).
 */
import { waitFor, within } from '@testing-library/react';
import { Route, Routes } from 'react-router';
import { afterEach, describe, expect, it } from 'vitest';

import type {
  AlertRule,
  AlertRuleOverride,
  AlertRuleWithOverrides,
  MetricResolution,
  MetricResponse,
} from '../../api/types';
import type { MetricChartSeries } from '../../components/charts/MetricChart';
import { createFetchStub, renderWithProviders } from '../../test/render';
import type { FetchStub, FetchStubHandlers } from '../../test/render';
import { chart, chartColors } from '../../theme';
import { MAX_PLOTTED_ROWS, MetricsTab, thinChartSeries } from './MetricsTab';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** A host id in the ULID form `hosts.id` carries. */
const HOST_ID = '01JQZX9K3M4N5P6Q7R8S9T0V1W';

/** The tab's URL inside the `/hosts/:id` layout route. */
const TAB_ROUTE = `/hosts/${HOST_ID}/metrics`;

/** Two samples one report interval apart (AAP 0.4.2), so the chart draws a line. */
const T0 = '2025-01-01T00:00:00.000Z';
const T1 = '2025-01-01T00:00:30.000Z';

/** CPU as the agent reports it: `usage_idle`, from which the tab derives `usage_total`. */
const CPU_METRICS: MetricResponse = {
  resolution: 'raw',
  series: [{ field: 'usage_idle', tag: { cpu: 'cpu-total' }, points: [[T0, 40], [T1, 42]] }],
};

/** A memory read with no rule of its own, so only the CPU chart may draw a line. */
const MEM_METRICS: MetricResponse = {
  resolution: 'raw',
  series: [{ field: 'used_percent', tag: {}, points: [[T0, 50], [T1, 52]] }],
};

/** An empty family response: the chart says the window holds nothing to plot. */
const EMPTY_METRICS: MetricResponse = { resolution: 'raw', series: [] };

/**
 * An empty family response as the server answers it at `resolution`: an empty
 * rollup bucket (`5m`, `1h`) echoes the resolution it read, which is what the
 * empty-window sentence is built from (AAP 0.4.4).
 */
function emptyMetrics(resolution: MetricResolution): MetricResponse {
  return { resolution, series: [] };
}

/**
 * Disk as two filesystems answer it: one `used_percent` series per mount, each
 * tagged with its `device`/`path`/`fstype` tuple (AAP 0.4.2), so the tab draws
 * one chart and one heading per mount.
 */
const DISK_METRICS: MetricResponse = {
  resolution: 'raw',
  series: [
    {
      field: 'used_percent',
      tag: { device: '/dev/vda1', path: '/', fstype: 'ext4' },
      points: [
        [T0, 40],
        [T1, 42],
      ],
    },
    {
      field: 'used_percent',
      tag: { device: '/dev/vdb1', path: '/data', fstype: 'ext4' },
      points: [
        [T0, 60],
        [T1, 62],
      ],
    },
  ],
};

/** Network as one interface answers it: both directions under the interface tag. */
const NET_METRICS: MetricResponse = {
  resolution: 'raw',
  series: [
    {
      field: 'recv_bps',
      tag: { interface: 'eth0' },
      points: [
        [T0, 1024],
        [T1, 2048],
      ],
    },
    {
      field: 'sent_bps',
      tag: { interface: 'eth0' },
      points: [
        [T0, 512],
        [T1, 768],
      ],
    },
  ],
};

/** One `alert_rules` row of the CPU family, in the shape `GET /alert-rules` returns. */
function cpuRule(
  id: number,
  name: string,
  threshold: number,
  severity: AlertRule['severity'],
  enabled = true,
): AlertRule {
  return {
    id,
    name,
    metric: 'cpu.usage_total',
    comparison: 'gt',
    threshold,
    unit: '%',
    target: '',
    consecutive_breaches: 2,
    severity,
    channels: [],
    channel_config: null,
    repeat_interval_seconds: 3600,
    enabled,
  };
}

/** The critical rule: the lowest id, so API order would put its line first. */
const RULE_CRITICAL = cpuRule(10, 'CPU critical', 85, 'critical');

/** The warning rule: a second enabled rule on the same metric. */
const RULE_WARNING = cpuRule(12, 'CPU warning', 70, 'warning');

/** A retired rule on the same metric: disabled globally, so it draws nothing. */
const RULE_DISABLED = cpuRule(13, 'CPU retired', 60, 'warning', false);

/** A per-host override row for this host; null fields inherit the rule's value (AAP 0.4.6). */
function hostOverride(ruleId: number, fields: Partial<AlertRuleOverride> = {}): AlertRuleOverride {
  return {
    rule_id: ruleId,
    host_id: HOST_ID,
    threshold: null,
    consecutive_breaches: null,
    target: null,
    enabled: null,
    ...fields,
  };
}

/* ============================================================================
 * Harness
 * ========================================================================== */

/** The reads the tab makes: one metrics read per family plus the rules list. */
function tabHandlers(
  ruleSet: readonly AlertRuleWithOverrides[],
  families: {
    cpu?: MetricResponse;
    mem?: MetricResponse;
    disk?: MetricResponse;
    net?: MetricResponse;
  } = {},
): FetchStubHandlers {
  return {
    'GET /api/v1/alert-rules': () => ({ body: ruleSet }),
    'GET /api/v1/hosts/:id/metrics': (call) => {
      const family = new URL(call.url).searchParams.get('family');
      if (family === 'cpu') {
        return { body: families.cpu ?? CPU_METRICS };
      }
      if (family === 'mem') {
        return { body: families.mem ?? MEM_METRICS };
      }
      if (family === 'disk') {
        return { body: families.disk ?? EMPTY_METRICS };
      }
      return { body: families.net ?? EMPTY_METRICS };
    },
  };
}

let stub: FetchStub | null = null;

/** Installs the fetch double for one case; the `afterEach` hook restores the global. */
function installStub(handlers: FetchStubHandlers): FetchStub {
  const installed = createFetchStub(handlers);
  installed.install();
  stub = installed;
  return installed;
}

afterEach(() => {
  stub?.uninstall();
  stub = null;
});

/** Renders the tab at its `/hosts/:id/metrics` route. */
function renderMetricsTab(): ReturnType<typeof renderWithProviders> {
  return renderWithProviders(
    <Routes>
      <Route path="/hosts/:id/metrics" element={<MetricsTab />} />
    </Routes>,
    { route: TAB_ROUTE },
  );
}

/** The threshold lines drawn: Recharts renders one group per `ReferenceLine`. */
function referenceLines(container: HTMLElement): Element[] {
  return Array.from(container.querySelectorAll('.recharts-reference-line'));
}

/**
 * Every text element Recharts draws for a threshold label, in DOM order. The
 * label sits in Recharts' own layer with `recharts-label`, which axis ticks do
 * not carry, so this reads the threshold labels and nothing else.
 */
function thresholdLabels(container: HTMLElement): string[] {
  return Array.from(container.querySelectorAll('text.recharts-label')).map(
    (label) => label.textContent ?? '',
  );
}

/**
 * The `Card` section whose own `<h2>` carries `cardTitle`. `Card` renders its
 * title as an `<h2>` inside a `<section aria-labelledby>`, so the section is
 * the card an operator sees and everything inside it belongs to that card.
 */
function cardFor(container: HTMLElement, cardTitle: string): HTMLElement {
  const cardHeading = within(container).getByRole('heading', { level: 2, name: cardTitle });
  const card = cardHeading.closest('section');
  if (card === null) {
    throw new Error(`the "${cardTitle}" card is not inside a section`);
  }
  return card;
}

/**
 * The chart sub-headings inside one `Card`, in DOM order. Each `MetricChart`
 * renders its `title` as an `<h3>` beside the resolution caption
 * (`MetricChart.tsx`), so the `<h3>` list is what an operator sees as the
 * chart headings of that card.
 */
function cardHeadings(container: HTMLElement, cardTitle: string): string[] {
  return within(cardFor(container, cardTitle))
    .getAllByRole('heading', { level: 3 })
    .map((heading) => heading.textContent ?? '');
}

/* ============================================================================
 * MetricsTab threshold resolution
 * ========================================================================== */

describe('MetricsTab: every enabled rule draws its threshold', () => {
  it('draws one line per enabled rule on the metric, ordered by threshold value', async () => {
    installStub(
      tabHandlers([
        { rule: RULE_CRITICAL, overrides: [] },
        { rule: RULE_WARNING, overrides: [] },
        { rule: RULE_DISABLED, overrides: [] },
      ]),
    );
    const { container } = renderMetricsTab();

    await waitFor(() => {
      expect(thresholdLabels(container)).toEqual(['CPU warning > 70%', 'CPU critical > 85%']);
    });
    // Two enabled rules, two lines; the disabled rule draws none. The warning
    // line is listed first because its value is lower, not because its id is.
    expect(referenceLines(container)).toHaveLength(2);
  });

  it('drops the line of a rule a per-host override disables, keeping the global rule', async () => {
    installStub(
      tabHandlers([
        { rule: RULE_CRITICAL, overrides: [] },
        {
          rule: RULE_WARNING,
          overrides: [hostOverride(RULE_WARNING.id, { enabled: false })],
        },
      ]),
    );
    const { container } = renderMetricsTab();

    await waitFor(() => {
      expect(thresholdLabels(container)).toEqual(['CPU critical > 85%']);
    });
    expect(referenceLines(container)).toHaveLength(1);
  });

  it('labels a per-host overridden threshold instead of the global one', async () => {
    installStub(
      tabHandlers([
        { rule: RULE_CRITICAL, overrides: [] },
        {
          rule: RULE_WARNING,
          overrides: [hostOverride(RULE_WARNING.id, { threshold: 65 })],
        },
      ]),
    );
    const { container } = renderMetricsTab();

    await waitFor(() => {
      expect(thresholdLabels(container)).toEqual(['CPU warning > 65%', 'CPU critical > 85%']);
    });
    expect(referenceLines(container)).toHaveLength(2);
  });
});

/* ============================================================================
 * MetricsTab chart headings
 * ========================================================================== */

describe('MetricsTab: every chart is titled', () => {
  it('titles each filesystem and interface chart the way CPU and Memory are titled', async () => {
    installStub(tabHandlers([], { disk: DISK_METRICS, net: NET_METRICS }));
    const { container } = renderMetricsTab();

    // The Disk card holds one chart per filesystem and the Network card one per
    // interface: each carries the family heading and its series after the em
    // dash `MetricChart`'s accessible name uses. The T1 sample is the newest
    // point of each response, so its arrival is when the per-series headings
    // replace the family-only ones.
    await waitFor(() => {
      expect(cardHeadings(container, 'Disk')).toEqual(['Disk usage — /', 'Disk usage — /data']);
      expect(cardHeadings(container, 'Network')).toEqual(['Network usage — eth0']);
    });
    expect(cardHeadings(container, 'CPU')).toEqual(['CPU usage']);
    expect(cardHeadings(container, 'Memory')).toEqual(['Memory usage']);
  });

  it('still titles an empty Disk or Network card by its family', async () => {
    installStub(tabHandlers([]));
    const { container } = renderMetricsTab();

    await waitFor(() => {
      expect(cardHeadings(container, 'Disk')).toEqual(['Disk usage']);
      expect(cardHeadings(container, 'Network')).toEqual(['Network usage']);
    });
  });
});

/* ============================================================================
 * The bounded row count a drawn chart is handed
 * ========================================================================== */

/** A raw 6 h window at the report interval: 720 samples 30 s apart. */
const RAW_SAMPLES = 720;
const SAMPLE_STEP_MS = 30_000;

/** CPU idle of a 40 % busy host, and of a 95 % spike; the chart plots `100 − idle`. */
const CPU_IDLE_BASELINE = 60;
const CPU_IDLE_SPIKE = 5;

/**
 * Least vertical excursion, in SVG pixels, that proves the drawn spike is on
 * the line: the stubbed 1024×512 plot maps 0–100 % over roughly 180 px, so the
 * 40 % → 95 % spike spans about 100 px and a line that dropped it spans none.
 */
const SPIKE_MIN_Y_SPAN = 50;

/** The instant of a sample at `index` of a series starting at `T0`. */
function isoAt(index: number, stepMs: number = SAMPLE_STEP_MS): string {
  return new Date(Date.parse(T0) + index * stepMs).toISOString();
}

/** One chart series of `count` samples `stepMs` apart, valued by `valueAt`. */
function sampleSeries(
  count: number,
  stepMs: number,
  valueAt: (index: number) => number,
  key: string,
  label = 'total',
): MetricChartSeries {
  const points: Array<[string, number]> = [];
  for (let index = 0; index < count; index += 1) {
    points.push([isoAt(index, stepMs), valueAt(index)]);
  }
  return { key, label, points };
}

/**
 * A raw 6 h CPU response whose one spike sits at `spikeIndex`, so a case can
 * tell a thinned line that kept its peak from one that dropped it.
 */
function cpuRawWindow(spikeIndex: number): MetricResponse {
  const points: Array<[string, number]> = [];
  for (let index = 0; index < RAW_SAMPLES; index += 1) {
    points.push([isoAt(index), index === spikeIndex ? CPU_IDLE_SPIKE : CPU_IDLE_BASELINE]);
  }
  return {
    resolution: 'raw',
    series: [{ field: 'usage_idle', tag: { cpu: 'cpu-total' }, points }],
  };
}

/**
 * Vertices a Recharts monotone line path draws: one `M` per contiguous segment
 * plus one `C` per further point of that segment (`connectNulls={false}` starts
 * a new `M` wherever a series has a gap).
 */
function curveVertices(curve: Element): number {
  const d = curve.getAttribute('d') ?? '';
  return (d.match(/M/g)?.length ?? 0) + (d.match(/C/g)?.length ?? 0);
}

/** Every y coordinate in a curve's path, control points included. */
function curveYs(curve: Element): number[] {
  const d = curve.getAttribute('d') ?? '';
  const ys: number[] = [];
  for (const match of d.matchAll(/(-?\d+(?:\.\d+)?),(-?\d+(?:\.\d+)?)/g)) {
    const y = Number(match[2]);
    if (Number.isFinite(y)) {
      ys.push(y);
    }
  }
  return ys;
}

describe('thinChartSeries', () => {
  it('returns the same array when the rows already fit the cap', () => {
    const series = [sampleSeries(MAX_PLOTTED_ROWS, SAMPLE_STEP_MS, () => 10, 'cpu')];

    expect(thinChartSeries(series)).toBe(series);
    expect(thinChartSeries(series, MAX_PLOTTED_ROWS + 1)).toBe(series);
  });

  it('caps a 720-sample raw window, keeping its spike, its extents and its order', () => {
    const raw = sampleSeries(
      RAW_SAMPLES,
      SAMPLE_STEP_MS,
      (index) => (index === 301 ? 99 : 10),
      'cpu',
    );

    const thinned = thinChartSeries([raw]);
    const points = thinned[0]?.points ?? [];

    expect(points.length).toBeGreaterThan(1);
    expect(points.length).toBeLessThanOrEqual(MAX_PLOTTED_ROWS);
    // The spike sits inside a bucket whose other samples are dropped; min/max
    // bucketing keeps it where dropping every Nth sample could lose it.
    expect(points).toContainEqual([isoAt(301), 99]);
    // The first and last sample survive, so the line spans its window, and the
    // kept samples stay in ascending time order.
    expect(points[0]).toEqual([isoAt(0), 10]);
    expect(points[points.length - 1]).toEqual([isoAt(RAW_SAMPLES - 1), 10]);
    const times = points.map((point) => Date.parse(String(point[0])));
    expect([...times].sort((left, right) => left - right)).toEqual(times);
    // Nothing is invented: every kept point is a point the server sent.
    const serverTimes = new Set(raw.points.map(([timestamp]) => timestamp));
    for (const point of points) {
      expect(serverTimes.has(String(point[0]))).toBe(true);
    }
  });

  it('keeps each series\' extrema on the union of their timestamps', () => {
    // Both directions of one interface arrive at the same instants; each has a
    // peak of its own, and both lines keep the same rows afterwards.
    const received = sampleSeries(
      600,
      SAMPLE_STEP_MS,
      (index) => (index === 100 ? 90 : 1),
      'net-received',
      'eth0 received',
    );
    const sent = sampleSeries(
      600,
      SAMPLE_STEP_MS,
      (index) => (index === 300 ? 80 : 1),
      'net-sent',
      'eth0 sent',
    );

    const thinned = thinChartSeries([received, sent], 60);
    const receivedPoints = thinned[0]?.points ?? [];
    const sentPoints = thinned[1]?.points ?? [];

    expect(receivedPoints.length).toBeLessThanOrEqual(60);
    expect(sentPoints.length).toBeLessThanOrEqual(60);
    expect(receivedPoints).toContainEqual([isoAt(100), 90]);
    expect(sentPoints).toContainEqual([isoAt(300), 80]);
    expect(receivedPoints.map(([timestamp]) => String(timestamp))).toEqual(
      sentPoints.map(([timestamp]) => String(timestamp)),
    );
  });

  it('never empties a series that held points and keeps a one-sample series', () => {
    const long = sampleSeries(500, SAMPLE_STEP_MS, () => 5, 'cpu');
    const single: MetricChartSeries = { key: 'mem', label: 'used', points: [[isoAt(120), 55]] };
    const unreadable: MetricChartSeries = {
      key: 'disk',
      label: 'filesystem',
      points: [['not-a-timestamp', 12]],
    };

    const thinned = thinChartSeries([long, single, unreadable], 40);

    expect(thinned[0]?.points.length).toBeGreaterThan(0);
    expect(thinned[1]?.points).toEqual([[isoAt(120), 55]]);
    expect(thinned[2]?.points).toEqual([['not-a-timestamp', 12]]);
  });
});

describe('MetricsTab: a wide raw window is drawn within the row cap', () => {
  it('plots at most MAX_PLOTTED_ROWS rows for a 720-sample 6 h response and still reaches its spike', async () => {
    installStub(tabHandlers([], { cpu: cpuRawWindow(301) }));
    const { container } = renderMetricsTab();

    await waitFor(() => {
      expect(cardFor(container, 'CPU').querySelectorAll('path.recharts-line-curve')).toHaveLength(1);
    });
    const curve = cardFor(container, 'CPU').querySelector('path.recharts-line-curve');
    if (curve === null) {
      throw new Error('the CPU chart drew no line');
    }

    const vertices = curveVertices(curve);
    expect(vertices).toBeGreaterThan(1);
    expect(vertices).toBeLessThanOrEqual(MAX_PLOTTED_ROWS);

    // The spike is still on the line: the percentage axis maps the 40 % → 95 %
    // excursion over roughly a hundred pixels in the stubbed plot, while a line
    // whose peak was dropped would be flat at 40 % and span nothing.
    const ys = curveYs(curve);
    expect(ys.length).toBeGreaterThan(0);
    expect(Math.max(...ys) - Math.min(...ys)).toBeGreaterThan(SPIKE_MIN_Y_SPAN);
  });
});

/* ============================================================================
 * Network family tones
 * ========================================================================== */

/**
 * The strokes of the line curves inside one rendered chart, in DOM order.
 * Recharts draws one `path.recharts-line-curve` per plotted series, so a chart
 * holding two series reads back as two strokes.
 */
function curveStrokes(chart: HTMLElement): string[] {
  return Array.from(chart.querySelectorAll('path.recharts-line-curve')).map(
    (curve) => curve.getAttribute('stroke') ?? '',
  );
}

describe('MetricsTab: the two network directions are distinguishable', () => {
  it('draws received in the net family token and sent in the secondary series treatment', async () => {
    installStub(tabHandlers([], { net: NET_METRICS }));
    const { getByRole } = renderMetricsTab();

    const netChart = await waitFor(() => getByRole('img', { name: /eth0 received, eth0 sent/ }));
    const strokes = curveStrokes(netChart);
    // Read from the same tokens the component reads, never a copied hex.
    const sentTone = chart.secondarySeries.color;

    expect(strokes).toHaveLength(2);
    expect(strokes).toContain(chartColors.net);
    expect(strokes).toContain(sentTone);
    expect(sentTone).not.toBe(chartColors.net);

    // Colour is not the only channel: only the sent curve carries the dash, so
    // the legend's two swatches differ in line style as well as in tone and
    // both curves stay visible where the directions hold the same value.
    const curves = Array.from(netChart.querySelectorAll('path.recharts-line-curve'));
    const dashed = curves.filter(
      (curve) => curve.getAttribute('stroke-dasharray') === chart.secondarySeries.strokeDasharray,
    );
    expect(dashed).toHaveLength(1);
    for (const curve of dashed) {
      expect(curve.getAttribute('stroke')).toBe(sentTone);
    }
    expect(
      curves.filter((curve) => curve.getAttribute('stroke-dasharray') === null),
    ).toHaveLength(1);
  });
});

/* ============================================================================
 * The empty-window sentence follows the answered bucket
 * ========================================================================== */

describe('MetricsTab: an empty window names the bucket that answered it', () => {
  it.each([
    { resolution: 'raw' as const, bucket: 'raw (30 s)', rollup: false },
    { resolution: '5m' as const, bucket: '5-minute average', rollup: true },
    { resolution: '1h' as const, bucket: '1-hour average', rollup: true },
  ])('reads a $resolution empty window in its own terms', async ({ resolution, bucket, rollup }) => {
    // All four families answer empty at one resolution, as they do for a range
    // whose rollup bucket the aggregation task has not filled yet (AAP 0.4.4).
    const empty = emptyMetrics(resolution);
    installStub(tabHandlers([], { cpu: empty, mem: empty, disk: empty, net: empty }));
    const { container } = renderMetricsTab();

    const cpuCard = cardFor(container, 'CPU');
    // The loading state is a status surface too, so wait for the sentence
    // itself rather than for any status announcement.
    await waitFor(() => {
      expect(within(cpuCard).getByRole('status').textContent).toContain('No data in this window');
    });
    const sentence = within(cpuCard).getByRole('status').textContent ?? '';

    if (rollup) {
      // A rollup window names its resolution and the rollup, and says nothing
      // about the host, which the header above still shows UP.
      expect(sentence).toContain(`No data in this window at the ${bucket} resolution.`);
      expect(sentence).toContain('rollup');
      expect(sentence).not.toContain('stopped reporting');
      expect(sentence.toLowerCase()).not.toContain('host');
    } else {
      // A raw window is the host's own samples, so the stopped-reporting notice
      // stays (AAP N3, 0.10.2 feature 1) and no rollup is named.
      expect(sentence).toBe(
        'No data in this window. The host may have stopped reporting; check its status above.',
      );
      expect(sentence).not.toContain('rollup');
    }
  });
});
