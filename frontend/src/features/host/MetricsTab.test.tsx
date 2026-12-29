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
 * Every case drives the real component, the real query hooks and the
 * hand-written fetch double in `src/test/render.tsx` (AAP 0.5.4 pins no mocking
 * library). Recharts 3.11 lays out in jsdom from the fixed box
 * `src/test/setup.ts` answers for every element, so each assertion reads the
 * rendered SVG the way `MetricChart.test.tsx` does. No clock is advanced and no
 * state is shared between cases (AAP 0.14.2).
 */
import { waitFor } from '@testing-library/react';
import { Route, Routes } from 'react-router';
import { afterEach, describe, expect, it } from 'vitest';

import type {
  AlertRule,
  AlertRuleOverride,
  AlertRuleWithOverrides,
  MetricResponse,
} from '../../api/types';
import { createFetchStub, renderWithProviders } from '../../test/render';
import type { FetchStub, FetchStubHandlers } from '../../test/render';
import { MetricsTab } from './MetricsTab';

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
function tabHandlers(ruleSet: readonly AlertRuleWithOverrides[]): FetchStubHandlers {
  return {
    'GET /api/v1/alert-rules': () => ({ body: ruleSet }),
    'GET /api/v1/hosts/:id/metrics': (call) => {
      const family = new URL(call.url).searchParams.get('family');
      if (family === 'cpu') {
        return { body: CPU_METRICS };
      }
      if (family === 'mem') {
        return { body: MEM_METRICS };
      }
      return { body: EMPTY_METRICS };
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
