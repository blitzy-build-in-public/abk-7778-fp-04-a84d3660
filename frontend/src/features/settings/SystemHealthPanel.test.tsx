/**
 * Behavioural tests for `SystemHealthPanel.tsx` — the component-health panel of
 * the `/settings` screen (AAP §0.7.3 `GET /api/v1/system/health`, §0.7.4/§0.14.2
 * "every background job's failure is visible in `GET /api/v1/system/health`").
 *
 * Three properties are pinned here, each one a defect when it fails silently:
 *
 * 1. Each of the five components shows a badge whose label is the outcome word —
 *    `ok` or the failure wording — beside the API's own `detail` sentence when
 *    it carries one, so a failing dependency is never hidden behind a colour.
 * 2. Every background job is listed with its last run (the stated `never` when
 *    it has not ticked yet) and its last error (the stated placeholder when the
 *    run raised nothing), so a failing loop is visible on the screen.
 * 3. The report is read on demand: one `GET` on mount, no poll, and the Refresh
 *    button issues a second read.
 */
import { act, fireEvent, screen, within } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import type { HealthReport } from '../../api/types';
import { resetAuthForTests } from '../../hooks/useAuth';
import { resetStreamForTests } from '../../hooks/useStream';
import { createFetchStub, renderWithProviders } from '../../test/render';
import { MISSING_VALUE, SystemHealthPanel } from './SystemHealthPanel';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** The error envelope the API answers with (plan 0.7.3). */
function errorEnvelope(code: string, message: string): { error: Record<string, unknown> } {
  return { error: { code, message, details: {} } };
}

/** A report whose five components and eleven jobs are all healthy. */
const HEALTHY: HealthReport = {
  database: { ok: true, detail: null },
  influx: { ok: true, detail: null },
  agent_channels: { ok: true, detail: '3 connected' },
  workers: {
    ok: true,
    detail: null,
    jobs: [
      { job: 'liveness', last_run_at: '2026-05-04T10:00:00Z', last_error: null },
      { job: 'notifications', last_run_at: null, last_error: null },
    ],
  },
  static_bundle: { ok: true, detail: null },
};

/** A report with a failing store, a failing worker and a missing bundle. */
const DEGRADED: HealthReport = {
  database: { ok: false, detail: 'database unreachable' },
  influx: { ok: false, detail: 'storage_unavailable' },
  agent_channels: { ok: true, detail: '0 connected' },
  workers: {
    ok: false,
    detail: 'failing jobs: retention',
    jobs: [
      { job: 'liveness', last_run_at: '2026-05-04T10:00:00Z', last_error: null },
      {
        job: 'retention',
        last_run_at: '2026-05-04T09:55:00Z',
        last_error: 'partition drop failed',
      },
    ],
  },
  static_bundle: { ok: false, detail: 'bundle missing' },
};

/** The locale format the panel renders with; the expectation uses the same options. */
const TIMESTAMP_FORMATTER = new Intl.DateTimeFormat(undefined, {
  year: 'numeric',
  month: 'short',
  day: 'numeric',
  hour: '2-digit',
  minute: '2-digit',
  hourCycle: 'h23',
});

beforeEach(() => {
  resetAuthForTests();
  resetStreamForTests();
});

afterEach(() => {
  resetAuthForTests();
  resetStreamForTests();
  vi.unstubAllGlobals();
});

/* ============================================================================
 * Rendering
 * ========================================================================== */

describe('SystemHealthPanel — the component report', () => {
  it('renders all five components as ok with the report\u2019s own details', async () => {
    const stub = createFetchStub({
      'GET /api/v1/system/health': () => ({ body: HEALTHY }),
    });
    stub.install();

    renderWithProviders(<SystemHealthPanel />);
    await screen.findByText('3 connected');

    expect(screen.getByText('PostgreSQL')).toBeInTheDocument();
    expect(screen.getByText('InfluxDB')).toBeInTheDocument();
    expect(screen.getByText('Agent channels')).toBeInTheDocument();
    expect(screen.getByText('Background workers')).toBeInTheDocument();
    expect(screen.getByText('Dashboard bundle')).toBeInTheDocument();
    // One `ok` badge per component, and no failure wording anywhere.
    expect(screen.getAllByText('ok')).toHaveLength(5);
    expect(screen.queryByText('unavailable')).not.toBeInTheDocument();
    expect(screen.queryByText('failing')).not.toBeInTheDocument();
  });

  it('wraps each component row so the badge stays inside a narrow card', async () => {
    const stub = createFetchStub({
      'GET /api/v1/system/health': () => ({ body: HEALTHY }),
    });
    stub.install();

    renderWithProviders(<SystemHealthPanel />);
    await screen.findByText('3 connected');

    const list = screen.getByText('PostgreSQL').closest('dl') as HTMLElement | null;
    expect(list).not.toBeNull();
    // The list stacks rows rather than laying out two fixed grid columns: a
    // `max-content minmax(0, 1fr)` grid inside a narrow card gives the detail
    // column zero width, so the badge overhangs the card's edge.
    expect((list as HTMLElement).style.display).toBe('flex');
    const rows = Array.from((list as HTMLElement).children);
    expect(rows).toHaveLength(5);
    for (const row of rows) {
      expect(row.tagName).toBe('DIV');
      expect((row as HTMLElement).style.display).toBe('flex');
      expect((row as HTMLElement).style.flexWrap).toBe('wrap');
      expect(row.querySelector('dt')).not.toBeNull();
      const detail = row.querySelector('dd');
      expect(detail).not.toBeNull();
      // The detail cell's floor is its own badge's width, so the row moves it
      // onto a line of its own instead of squeezing it to nothing.
      expect((detail as HTMLElement).getAttribute('style') ?? '').toContain('min-content');
    }
  });

  it('names every failing component and shows its detail sentence', async () => {
    const stub = createFetchStub({
      'GET /api/v1/system/health': () => ({ body: DEGRADED }),
    });
    stub.install();

    renderWithProviders(<SystemHealthPanel />);
    await screen.findByText('database unreachable');

    expect(screen.getByText('storage_unavailable')).toBeInTheDocument();
    expect(screen.getByText('failing jobs: retention')).toBeInTheDocument();
    expect(screen.getByText('bundle missing')).toBeInTheDocument();
    // Two stores and the bundle read `unavailable`, the workers component `failing`.
    expect(screen.getAllByText('unavailable')).toHaveLength(3);
    expect(screen.getAllByText('failing')).toHaveLength(1);
    // The healthy component keeps its ok badge.
    expect(screen.getAllByText('ok')).toHaveLength(1);
  });

  it('lists every background job with its last run and last error', async () => {
    const stub = createFetchStub({
      'GET /api/v1/system/health': () => ({ body: DEGRADED }),
    });
    stub.install();

    renderWithProviders(<SystemHealthPanel />);
    await screen.findByText('retention');

    const retention = screen.getByText('retention').closest('tr');
    expect(retention).not.toBeNull();
    expect(within(retention as HTMLElement).getByText('partition drop failed')).toBeInTheDocument();
    const lastRun = (retention as HTMLElement).querySelector(
      'time[datetime="2026-05-04T09:55:00Z"]',
    );
    expect(lastRun?.textContent).toBe(
      TIMESTAMP_FORMATTER.format(Date.parse('2026-05-04T09:55:00Z')),
    );

    // The healthy job carries the placeholder instead of an error sentence.
    const liveness = screen.getByText('liveness').closest('tr') as HTMLElement;
    expect(within(liveness).getByText(MISSING_VALUE)).toBeInTheDocument();
  });

  it('states a job that never ran as never rather than a blank cell', async () => {
    const stub = createFetchStub({
      'GET /api/v1/system/health': () => ({ body: HEALTHY }),
    });
    stub.install();

    renderWithProviders(<SystemHealthPanel />);
    await screen.findByText('notifications');

    const notifications = screen.getByText('notifications').closest('tr');
    expect(notifications).not.toBeNull();
    expect(within(notifications as HTMLElement).getByText('never')).toBeInTheDocument();
  });
});

/* ============================================================================
 * Reading cadence and failures
 * ========================================================================== */

describe('SystemHealthPanel — reading cadence and failures', () => {
  it('reads once on mount, never polls, and reads again from Refresh', async () => {
    const stub = createFetchStub({
      'GET /api/v1/system/health': () => ({ body: HEALTHY }),
    });
    stub.install();

    vi.useFakeTimers();
    try {
      renderWithProviders(<SystemHealthPanel />);
      await act(async () => {
        await vi.advanceTimersByTimeAsync(0);
      });
      expect(stub.callsFor('GET', '/api/v1/system/health')).toHaveLength(1);

      await act(async () => {
        await vi.advanceTimersByTimeAsync(120_000);
      });
      expect(stub.callsFor('GET', '/api/v1/system/health')).toHaveLength(1);

      fireEvent.click(screen.getByRole('button', { name: 'Refresh' }));
      await act(async () => {
        await vi.advanceTimersByTimeAsync(0);
      });
      expect(stub.callsFor('GET', '/api/v1/system/health')).toHaveLength(2);
    } finally {
      vi.useRealTimers();
    }
  });

  it('shows the server\u2019s message on a failed read and retries from the panel', async () => {
    let attempts = 0;
    const stub = createFetchStub({
      'GET /api/v1/system/health': () => {
        attempts += 1;
        if (attempts === 1) {
          return {
            status: 503,
            body: errorEnvelope('storage_unavailable', 'the session store is unreachable'),
          };
        }
        return { body: HEALTHY };
      },
    });
    stub.install();

    renderWithProviders(<SystemHealthPanel />);
    await screen.findByText('the session store is unreachable');

    fireEvent.click(screen.getByRole('button', { name: 'Retry' }));

    await screen.findByText('3 connected');
    expect(stub.callsFor('GET', '/api/v1/system/health')).toHaveLength(2);
  });
});
