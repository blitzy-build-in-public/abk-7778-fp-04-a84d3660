/**
 * Behavioural tests for `AlertTable.tsx` — the alert queue's instance table
 * (AAP 0.6.2, 0.7.5; findings F13/F20/F66/F72/F80/F82/F84 and F14's threshold).
 *
 * The component is rendered directly rather than through `AlertsPage`, so a
 * case can place any state of instance in the queue and pin the clock it
 * measures against. What the cases pin:
 *
 * - **State renders through `StatusBadge` in a tone per state** (AAP 0.6.2,
 *   0.7.5; findings F13/F72): firing is critical, acknowledged warning,
 *   pending neutral and resolved success, measured from the fill the badge
 *   actually rendered.
 * - **The observed reading sits over the threshold it breached** (finding
 *   F14): `vs > 90 %` for a `gt` rule, `vs not reporting` for the host-down
 *   rule, and `alertThresholdText` words each comparison in the rule's own
 *   terms.
 * - **A resolved instance's age is measured from `resolved_at`** (finding
 *   F82): its `<time>` carries that instant as `datetime`, names it in the
 *   tooltip and formats the duration from it, while an open instance keeps
 *   `started_at`.
 * - **The layout follows the measured container** (findings F66/F80/F20/F84):
 *   the full nine-column layout caps the host link, gives the identity cell a
 *   minimum width and lets its headers wrap; below `WIDE_LAYOUT_MIN_WIDTH` the
 *   queue becomes Alert + Actions with every fact stacked in one cell, and the
 *   History view's actionless queue becomes the single Alert column.
 * - **The Window filter names the window the query runs under**: `All time`
 *   while the filters carry no `from`/`to` — what `GET /api/v1/alerts` lists
 *   every retained instance for — the range a relative look-back names or an
 *   absolute window's span equals, and choosing a range writes the relative
 *   look-back as `from` with no `to` bound, so the server anchors the upper
 *   bound at each request (finding RF-24); choosing `All time` drops both
 *   bounds.
 * - **The empty sentence is the caller's when it passes one** (F42 support).
 *
 * Determinism (AAP 0.14.2): the clock is a fixed `now` prop, the observer is a
 * stub the case drives itself, and every case builds its own query cache and
 * router through `test/render.tsx` — no case reads the wall clock or depends on
 * another's order.
 */
import { act, fireEvent, screen, within } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import type { AlertFilters } from '../../api/queries';
import type {
  AlertContextRule,
  AlertInstance,
  AlertState,
  AlertWithContext,
  HostSummary,
} from '../../api/types';
import type { StatusTone } from '../../components/ui/Badge';
import { Button } from '../../components/ui/Button';
import type { TimeRange } from '../../hooks/useMetricRange';
import { renderWithProviders } from '../../test/render';
import { radii } from '../../theme';
import { AlertTable, alertStateTone, alertThresholdText, formatAlertAge } from './AlertTable';
import type { AlertTableProps } from './AlertTable';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** The one host the queue's rows belong to. */
const HOST: HostSummary = {
  id: '01JQ8Z6T9K4M2X5V7B1C3D5E7F',
  name: 'sim-host-a',
  status: 'up',
  last_report_at: '2026-05-04T10:15:30Z',
  report_interval_seconds: 30,
  clock_offset_ms: null,
  agent_version: '1.0.0',
  token_last_four: null,
  token_created_at: null,
  token_revoked_at: null,
  open_alerts: 1,
  labels: {},
};

/** A percentage rule comparing `gt` 90 %. */
const CPU_RULE: AlertContextRule = {
  id: 7,
  name: 'CPU above 90%',
  metric: 'cpu.usage_total',
  comparison: 'gt',
  threshold: 90,
  unit: '%',
  target: '',
  consecutive_breaches: 2,
  severity: 'critical',
  channels: ['email'],
  channel_config: { recipients: ['ops@fleetview.local'] },
  repeat_interval_seconds: 3600,
  enabled: true,
};

/** The system-owned host-down rule: an `absent` comparison on `host.alive`. */
const HOST_DOWN_RULE: AlertContextRule = {
  id: 8,
  name: 'Host down',
  metric: 'host.alive',
  comparison: 'absent',
  threshold: null,
  unit: '',
  target: '',
  consecutive_breaches: 1,
  severity: 'critical',
  channels: ['email'],
  channel_config: null,
  repeat_interval_seconds: 300,
  enabled: true,
};

/** A process rule: an `absent` comparison on `process.present`. */
const PROCESS_RULE: AlertContextRule = {
  id: 9,
  name: 'nginx running',
  metric: 'process.present',
  comparison: 'absent',
  threshold: null,
  unit: '',
  target: 'nginx.service',
  consecutive_breaches: 1,
  severity: 'warning',
  channels: [],
  channel_config: null,
  repeat_interval_seconds: 60,
  enabled: true,
};

/**
 * The instant every age is measured against: 45 minutes after the fixture
 * start and 5 minutes after the fixture resolution, so the two candidate
 * instants format to different durations.
 */
const NOW = Date.parse('2026-05-04T10:45:00Z');

const STARTED_AT = '2026-05-04T10:00:00Z';
const RESOLVED_AT = '2026-05-04T10:40:00Z';

/** One queue row, with whichever fields a case overrides. */
function rowWith(
  instance: Partial<AlertInstance> & Pick<AlertInstance, 'id'>,
  rule: AlertContextRule = CPU_RULE,
): AlertWithContext {
  const base: AlertInstance = {
    id: instance.id,
    host_id: HOST.id,
    rule_id: rule.id,
    target: '',
    state: 'firing',
    severity: 'critical',
    started_at: STARTED_AT,
    acknowledged_at: null,
    acknowledged_by: null,
    resolved_at: null,
    silenced_until: null,
    silence_reason: null,
    value: 93.4,
    breach_count: 2,
  };
  return { instance: { ...base, ...instance }, rule, host: HOST };
}

/** The state fills AAP 0.6.3 fixes: how a state's tone resolves in jsdom. */
const STATE_FILLS: readonly (readonly [AlertState, string, StatusTone, string])[] = [
  ['pending', 'Pending', 'neutral', 'rgb(71, 85, 105)'],
  ['firing', 'Firing', 'critical', 'rgb(185, 28, 28)'],
  ['acknowledged', 'Acknowledged', 'warning', 'rgb(180, 83, 9)'],
  ['resolved', 'Resolved', 'up', 'rgb(21, 128, 61)'],
];

/* ============================================================================
 * Harness
 * ========================================================================== */

/** Renders the queue with the props a case does not override. */
function renderTable(overrides: Partial<AlertTableProps> = {}): void {
  renderWithProviders(
    <AlertTable
      rows={[]}
      loading={false}
      error={null}
      filters={{}}
      onFiltersChange={() => undefined}
      hosts={[{ id: HOST.id, name: HOST.name }]}
      now={NOW}
      {...overrides}
    />,
  );
}

/** The queue's table element, the scope every assertion reads within. */
function alertTable(): HTMLElement {
  return screen.getByRole('table', { name: 'Alert instances' });
}

/** The column headers' text, in display order. */
function headerTexts(): (string | null)[] {
  return within(alertTable())
    .getAllByRole('columnheader')
    .map((header) => header.textContent);
}

/**
 * A `ResizeObserver` the case fires itself: the observer records when it is
 * observing and releases on disconnect, so a size reaches exactly the mounted
 * tables and an unmounted table hears nothing.
 */
class ControlledResizeObserver implements ResizeObserver {
  private static readonly observing = new Set<ControlledResizeObserver>();
  private readonly callback: ResizeObserverCallback;

  constructor(callback: ResizeObserverCallback) {
    this.callback = callback;
  }

  observe(): void {
    ControlledResizeObserver.observing.add(this);
  }

  unobserve(): void {
    ControlledResizeObserver.observing.delete(this);
  }

  disconnect(): void {
    ControlledResizeObserver.observing.delete(this);
  }

  /** Delivers one container width to every observer still observing. */
  static deliver(width: number): void {
    const entry = { contentRect: { width } } as unknown as ResizeObserverEntry;
    for (const observer of ControlledResizeObserver.observing) {
      act(() => {
        observer.callback([entry], observer);
      });
    }
  }

  /** Drops every observer a previous case left behind. */
  static reset(): void {
    ControlledResizeObserver.observing.clear();
  }
}

/** Installs the controlled observer and clears any recorded from a prior case. */
function stubResizeObserver(): void {
  ControlledResizeObserver.reset();
  vi.stubGlobal('ResizeObserver', ControlledResizeObserver);
}

beforeEach(() => {
  ControlledResizeObserver.reset();
});

afterEach(() => {
  ControlledResizeObserver.reset();
});

/**
 * The component's tooltip format for an instant, built the same way here so
 * the expectation names the resolved instant rather than the run's clock.
 */
function localInstant(iso: string): string {
  return new Intl.DateTimeFormat(undefined, {
    year: 'numeric',
    month: 'short',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    hourCycle: 'h23',
  }).format(new Date(Date.parse(iso)));
}

/* ============================================================================
 * State badges
 * ========================================================================== */

describe('AlertTable: the STATE cell', () => {
  it.each(STATE_FILLS)(
    'renders the %s state through StatusBadge in its documented tone fill',
    (state, label, tone, fill) => {
      expect(alertStateTone(state)).toBe(tone);

      renderTable({
        rows: [
          rowWith({
            id: 1,
            state,
            resolved_at: state === 'resolved' ? RESOLVED_AT : null,
          }),
        ],
      });

      const badge = within(alertTable()).getByText(label);
      // The badge is the primitive's filled capsule, not a bare span: the state
      // carries a fill and a radius from the design tokens.
      expect(badge.tagName).toBe('SPAN');
      expect(badge.style.backgroundColor).toBe(fill);
      expect(badge.style.borderRadius).toBe(radii.sm);
    },
  );

  it('keeps a silencing badge neutral beside the state badge', () => {
    renderTable({
      rows: [
        rowWith({
          id: 1,
          state: 'firing',
          silenced_until: '2099-01-01T00:00:00Z',
          silence_reason: 'planned maintenance',
        }),
      ],
    });

    const table = within(alertTable());
    expect(table.getByText('Firing').style.backgroundColor).toBe('rgb(185, 28, 28)');
    const silenced = table.getByText('silenced');
    expect(silenced.style.backgroundColor).toBe('rgb(71, 85, 105)');
  });

  it('draws the same badge in the compact layout', () => {
    stubResizeObserver();
    renderTable({ rows: [rowWith({ id: 1, state: 'acknowledged' })] });

    act(() => {
      ControlledResizeObserver.deliver(400);
    });

    const badge = within(alertTable()).getByText('Acknowledged');
    expect(badge.style.backgroundColor).toBe('rgb(180, 83, 9)');
  });
});

/* ============================================================================
 * Threshold
 * ========================================================================== */

describe('AlertTable: the breached threshold', () => {
  it('words each comparison in the rule own terms', () => {
    expect(alertThresholdText(CPU_RULE)).toBe('> 90 %');
    expect(alertThresholdText({ ...CPU_RULE, comparison: 'lt', threshold: 5 })).toBe('< 5 %');
    expect(alertThresholdText({ ...CPU_RULE, threshold: null })).toBe('—');
    expect(
      alertThresholdText({ ...CPU_RULE, threshold: 1.5 * 1024, unit: 'bytes' }),
    ).toBe('> 1.5 KiB');
    expect(alertThresholdText(HOST_DOWN_RULE)).toBe('not reporting');
    expect(alertThresholdText(PROCESS_RULE)).toBe('absent');
  });

  it('shows the observed reading over the threshold a gt rule breaches', () => {
    renderTable({ rows: [rowWith({ id: 1, value: 96.5 })] });

    const table = within(alertTable());
    expect(table.getByText('96.5%')).toBeInTheDocument();
    expect(table.getByText('vs > 90 %')).toBeInTheDocument();
  });

  it('shows the host-down threshold as not reporting beside a missing reading', () => {
    renderTable({ rows: [rowWith({ id: 2, value: null }, HOST_DOWN_RULE)] });

    const table = within(alertTable());
    expect(table.getByText('vs not reporting')).toBeInTheDocument();
    // The missing reading keeps its em dash — and every other em dash the
    // row renders — hidden from assistive technology.
    const dashes = table.getAllByText('—');
    expect(dashes.length).toBeGreaterThan(0);
    expect(dashes.every((node) => node.getAttribute('aria-hidden') === 'true')).toBe(true);
  });

  it('shows the same threshold in the compact facts row', () => {
    stubResizeObserver();
    renderTable({ rows: [rowWith({ id: 1, value: 96.5 })] });

    act(() => {
      ControlledResizeObserver.deliver(400);
    });

    const table = within(alertTable());
    expect(table.getByText('96.5%')).toBeInTheDocument();
    expect(table.getByText('vs > 90 %')).toBeInTheDocument();
  });
});

/* ============================================================================
 * Age
 * ========================================================================== */

describe('AlertTable: the AGE cell', () => {
  it('measures a resolved instance from resolved_at and names that instant', () => {
    renderTable({
      rows: [rowWith({ id: 1, state: 'resolved', resolved_at: RESOLVED_AT, value: null })],
    });

    const table = alertTable();
    const age = table.querySelector(`time[datetime="${RESOLVED_AT}"]`);
    expect(age).not.toBeNull();
    expect(age?.getAttribute('title')).toBe(`resolved ${localInstant(RESOLVED_AT)}`);
    // 5 minutes from resolved_at, where started_at would have read 45m 0s.
    expect(age?.textContent).toBe(formatAlertAge(RESOLVED_AT, NOW));
    expect(age?.textContent).toBe('5m 0s');
    expect(within(table).queryByText('45m 0s')).toBeNull();
  });

  it('keeps measuring an open instance from started_at', () => {
    renderTable({ rows: [rowWith({ id: 1, state: 'firing' })] });

    const age = alertTable().querySelector(`time[datetime="${STARTED_AT}"]`);
    expect(age).not.toBeNull();
    expect(age?.getAttribute('title')).toBe(`started ${localInstant(STARTED_AT)}`);
    expect(age?.textContent).toBe('45m 0s');
  });

  it('measures a resolved instance from resolved_at in the compact facts row too', () => {
    stubResizeObserver();
    renderTable({
      rows: [rowWith({ id: 1, state: 'resolved', resolved_at: RESOLVED_AT, value: null })],
    });

    act(() => {
      ControlledResizeObserver.deliver(400);
    });

    const age = alertTable().querySelector(`time[datetime="${RESOLVED_AT}"]`);
    expect(age?.getAttribute('title')).toBe(`resolved ${localInstant(RESOLVED_AT)}`);
    expect(age?.textContent).toBe('5m 0s');
  });
});

/* ============================================================================
 * Layouts
 * ========================================================================== */

describe('AlertTable: the full layout', () => {
  it('renders all nine columns with the documented widths, a capped host link and wrappable headers', () => {
    renderTable({
      rows: [rowWith({ id: 1 })],
      actions: () => (
        <Button variant="secondary" size="sm">
          Acknowledge
        </Button>
      ),
    });

    expect(headerTexts()).toEqual([
      'Alert',
      'Host',
      'Severity',
      'State',
      'Age',
      'Observed value',
      'Breach count',
      'Silence',
      'Actions',
    ]);

    // The widths sum to 100 including the action column, so no column pushes
    // the last one past the table's edge; the Actions share carries the widest
    // control with its disabled caption at the narrowest wide-layout container.
    const widthOf = (name: string): string =>
      within(alertTable()).getByRole('columnheader', { name }).style.width;
    expect(
      [
        'Alert',
        'Host',
        'Severity',
        'State',
        'Age',
        'Observed value',
        'Breach count',
        'Silence',
        'Actions',
      ].map((name) => Number.parseInt(widthOf(name), 10)),
    ).toEqual([17, 10, 9, 11, 7, 10, 8, 9, 19]);

    // Each header's text sits in a span that may wrap inside the primitive's
    // nowrap header cell, without changing the header's name.
    const hostHeader = within(alertTable()).getByRole('columnheader', { name: 'Host' });
    expect(hostHeader.querySelector<HTMLElement>('span')?.style.whiteSpace).toBe('normal');

    // The host link stays on one line, truncates with its full name in the
    // title and is capped so a long host name cannot squeeze its neighbours.
    const link = within(alertTable()).getByRole('link', { name: HOST.name });
    expect(link).toHaveAttribute('title', HOST.name);
    expect(link.style.maxWidth).toBe('128px');
    expect(link.style.overflow).toBe('hidden');
    expect(link.style.textOverflow).toBe('ellipsis');
    expect(link.style.whiteSpace).toBe('nowrap');

    // The identity cell keeps a minimum width, so the rule name and its target
    // never collapse to a sliver.
    const nameSpan = within(alertTable()).getByText(CPU_RULE.name);
    expect(nameSpan.parentElement?.style.minWidth).toBe('128px');
  });
});

describe('AlertTable: the compact layout', () => {
  it('collapses to Alert and Actions below the wide threshold and restores every column above it', () => {
    stubResizeObserver();
    renderTable({
      rows: [rowWith({ id: 1, state: 'firing', value: 96.5 })],
      actions: () => (
        <Button variant="secondary" size="sm">
          Acknowledge
        </Button>
      ),
    });

    expect(headerTexts()).toHaveLength(9);

    act(() => {
      ControlledResizeObserver.deliver(400);
    });

    // Two columns only, with the actions kept beside the stacked facts.
    expect(headerTexts()).toEqual(['Alert', 'Actions']);
    const table = within(alertTable());
    expect(table.getByRole('columnheader', { name: 'Alert' }).style.width).toBe('76%');
    expect(table.getByRole('columnheader', { name: 'Actions' }).style.width).toBe('24%');
    expect(table.queryByRole('columnheader', { name: 'Host' })).toBeNull();
    expect(table.queryByRole('columnheader', { name: 'Observed value' })).toBeNull();
    expect(table.queryByRole('columnheader', { name: 'State' })).toBeNull();

    // The one cell still carries the row's whole identity: rule, host link,
    // both badges and the facts row with the reading, threshold and age.
    expect(table.getByText(CPU_RULE.name)).toBeInTheDocument();
    expect(table.getByText('host-wide')).toBeInTheDocument();
    const link = table.getByRole('link', { name: HOST.name });
    expect(link).toHaveAttribute('title', HOST.name);
    expect(link.style.maxWidth).toBe('112px');
    expect(table.getByText('critical').style.backgroundColor).toBe('rgb(185, 28, 28)');
    expect(table.getByText('Firing').style.backgroundColor).toBe('rgb(185, 28, 28)');
    expect(table.getByText('96.5%')).toBeInTheDocument();
    expect(table.getByText('vs > 90 %')).toBeInTheDocument();
    expect(table.getByRole('button', { name: 'Acknowledge' })).toBeInTheDocument();

    // A wide measurement restores the full nine-column layout.
    act(() => {
      ControlledResizeObserver.deliver(1100);
    });
    expect(headerTexts()).toHaveLength(9);
    expect(headerTexts()).toContain('Host');
    expect(headerTexts()).toContain('Observed value');
  });

  it('renders the single Alert column when the caller supplies no actions', () => {
    stubResizeObserver();
    renderTable({ rows: [rowWith({ id: 1 })] });

    act(() => {
      ControlledResizeObserver.deliver(400);
    });

    expect(headerTexts()).toEqual(['Alert']);
    expect(within(alertTable()).getByRole('columnheader', { name: 'Alert' }).style.width).toBe(
      '100%',
    );
  });

  it('shows the silenced badge and expiry in the compact badge and facts rows', () => {
    stubResizeObserver();
    renderTable({
      rows: [
        rowWith({
          id: 1,
          silenced_until: '2099-01-01T00:00:00Z',
          silence_reason: 'planned maintenance',
        }),
      ],
    });

    act(() => {
      ControlledResizeObserver.deliver(400);
    });

    const table = within(alertTable());
    expect(table.getByText('silenced').style.backgroundColor).toBe('rgb(71, 85, 105)');
    const until = table.getByText(/^silenced until /u);
    expect(until).toHaveAttribute('datetime', '2099-01-01T00:00:00Z');
    expect(until).toHaveAttribute('title', 'planned maintenance');
  });
});

/* ============================================================================
 * Window filter
 * ========================================================================== */

/** Milliseconds in an hour, so a case states the span a range produces. */
const MS_PER_HOUR = 3_600_000;

/** The Window control's select, found by the label above it. */
function windowSelect(): HTMLSelectElement {
  return screen.getByLabelText<HTMLSelectElement>('Window');
}

/**
 * The five presets and the relative look-back each asks `GET /api/v1/alerts`
 * for, spelled out here rather than derived from the hook so a case pins the
 * wire form the API reads (plan 0.7.3) and the label the operator sees.
 */
interface WindowLookback {
  readonly range: TimeRange;
  readonly lookback: string;
  readonly label: string;
}

const WINDOW_LOOKBACKS: readonly WindowLookback[] = [
  { range: '1h', lookback: '-1h', label: 'Last hour' },
  { range: '6h', lookback: '-6h', label: 'Last 6 hours' },
  { range: '24h', lookback: '-24h', label: 'Last 24 hours' },
  { range: '7d', lookback: '-7d', label: 'Last 7 days' },
  { range: '30d', lookback: '-30d', label: 'Last 30 days' },
];

describe('AlertTable: the WINDOW filter', () => {
  it('reads All time while the filters carry no window', () => {
    renderTable({ filters: {} });

    // `GET /api/v1/alerts` applies no window when neither bound is supplied, so
    // the control must not name a range the request is not running under.
    expect(windowSelect()).toHaveDisplayValue('All time');
    expect(windowSelect()).toHaveValue('all');
  });

  it('reads back the range whose span the applied window equals', () => {
    renderTable({
      filters: {
        from: new Date(NOW - 6 * MS_PER_HOUR).toISOString(),
        to: new Date(NOW).toISOString(),
      },
    });

    expect(windowSelect()).toHaveDisplayValue('Last 6 hours');
    expect(windowSelect()).toHaveValue('6h');
  });

  it.each(WINDOW_LOOKBACKS)(
    'reads back $range from the relative look-back $lookback with no upper bound',
    ({ range, lookback, label }) => {
      renderTable({ filters: { from: lookback } });

      expect(windowSelect()).toHaveDisplayValue(label);
      expect(windowSelect()).toHaveValue(range);
    },
  );

  it('reads All time for a look-back no preset names', () => {
    // An `m`-unit look-back is a window the API accepts but no preset offers, so
    // the control has no range to show for it.
    renderTable({ filters: { from: '-90m' } });

    expect(windowSelect()).toHaveDisplayValue('All time');
    expect(windowSelect()).toHaveValue('all');
  });

  it.each(WINDOW_LOOKBACKS)(
    'asks for the $lookback look-back with no upper bound once $range is chosen, keeping the other filters',
    ({ range, lookback }) => {
      const onFiltersChange = vi.fn<(next: AlertFilters) => void>();
      renderTable({
        // An absolute window no preset names, so every choice is a change and
        // the case also pins that its upper bound cannot linger in `to`.
        filters: {
          state: 'firing',
          host_id: HOST.id,
          from: new Date(NOW - 3 * MS_PER_HOUR).toISOString(),
          to: new Date(NOW - MS_PER_HOUR).toISOString(),
        },
        onFiltersChange,
      });

      fireEvent.change(windowSelect(), { target: { value: range } });

      expect(onFiltersChange).toHaveBeenCalledTimes(1);
      // The look-back alone: the server anchors the upper bound at the instant
      // each request arrives, so the poll and every push refetch read the
      // freshest window instead of one frozen at this click (plan 0.4.5, N5).
      expect(onFiltersChange).toHaveBeenCalledWith({
        state: 'firing',
        host_id: HOST.id,
        from: lookback,
      });
    },
  );

  it('drops both bounds when All time is chosen, keeping the other filters', () => {
    const onFiltersChange = vi.fn<(next: AlertFilters) => void>();
    renderTable({
      filters: {
        state: 'firing',
        from: new Date(NOW - 6 * MS_PER_HOUR).toISOString(),
        to: new Date(NOW).toISOString(),
      },
      onFiltersChange,
    });

    fireEvent.change(windowSelect(), { target: { value: 'all' } });

    expect(onFiltersChange).toHaveBeenCalledTimes(1);
    expect(onFiltersChange).toHaveBeenCalledWith({ state: 'firing' });
  });
});

/* ============================================================================
 * Empty state
 * ========================================================================== */

describe('AlertTable: the empty state', () => {
  it('shows the empty message the caller passes instead of the default', () => {
    renderTable({ rows: [], emptyMessage: 'No active alerts right now.' });

    expect(screen.getByText('No active alerts right now.')).toBeInTheDocument();
    expect(screen.queryByText('No alerts match these filters.')).toBeNull();
  });

  it('keeps the default sentence when the caller passes no empty message', () => {
    renderTable({ rows: [] });

    expect(screen.getByText('No alerts match these filters.')).toBeInTheDocument();
  });
});
