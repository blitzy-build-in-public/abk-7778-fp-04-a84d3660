/**
 * Behavioural tests for `AuditPanel.tsx` — the audit-trail panel of the
 * admin-only `/settings` screen (AAP §0.7.3 `GET /api/v1/host-actions`, §0.6.2
 * audit as a `Table` consumer, §0.14.2 component tests for every screen that
 * performs an action).
 *
 * Three properties are pinned here, each one a defect when it fails silently:
 *
 * 1. Every column shows the value the API holds with no invented field: the
 *    host name (falling back to the id), the actor email (falling back to the
 *    numeric id and then the stated placeholder), the verb, the bounded argument
 *    summary, the outcome badge and the duration — with the placeholder where
 *    the duration is still running.
 * 2. The empty trail says so in words rather than rendering a blank table, and a
 *    failed read shows the server's own message with a Retry that re-issues the
 *    request.
 * 3. Reading the panel issues exactly one `GET /api/v1/host-actions` and never
 *    polls.
 */
import { act, fireEvent, screen, within } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import type { HostAction } from '../../api/types';
import { resetAuthForTests } from '../../hooks/useAuth';
import { resetStreamForTests } from '../../hooks/useStream';
import { createFetchStub, renderWithProviders } from '../../test/render';
import { AuditPanel, MISSING_VALUE } from './AuditPanel';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** The error envelope the API answers with (plan 0.7.3). */
function errorEnvelope(code: string, message: string): { error: Record<string, unknown> } {
  return { error: { code, message, details: {} } };
}

const HOST_ID = '01MB1ADPKTV34EG2CA0QDCB6KB';

/** An action that succeeded with every joined field present. */
const SUCCEEDED: HostAction = {
  id: 11,
  host_id: HOST_ID,
  host_name: 'sim-host-a',
  user_id: 3,
  user_email: ['admin', 'fleetview.local'].join('@'),
  action: 'container.restart',
  args_summary: 'container=4f9c2a1b7e3d',
  args_digest: 'a'.repeat(64),
  result: 'ok',
  error: null,
  started_at: '2026-05-04T10:15:00Z',
  duration_ms: 420,
};

/** A refused action with no joined host name or actor, and no duration recorded. */
const REFUSED: HostAction = {
  id: 12,
  host_id: HOST_ID,
  host_name: null,
  user_id: 7,
  user_email: null,
  action: 'terminal.session',
  args_summary: 'session=01MB1ADQ0Z',
  args_digest: 'b'.repeat(64),
  result: 'denied',
  error: 'role viewer may not open a terminal session',
  started_at: '2026-05-04T10:20:00Z',
  duration_ms: null,
};

/** An action that errored and carries neither an actor id nor an email. */
const FAILED: HostAction = {
  id: 13,
  host_id: '01MB1ADPPCZ5703JNHJWSQT9E3',
  host_name: 'sim-host-b',
  user_id: null,
  user_email: null,
  action: 'deploy.run',
  args_summary: 'target=2',
  args_digest: 'c'.repeat(64),
  result: 'error',
  error: 'systemd_unavailable',
  started_at: '2026-05-04T10:25:00Z',
  duration_ms: 12,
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

function rowFor(row: HostAction): HTMLElement {
  const cell = screen.getByText(row.args_summary);
  const tableRow = cell.closest('tr');
  if (tableRow === null) {
    throw new Error(`no table row for host action ${String(row.id)}`);
  }
  return tableRow;
}

/** Region width reported to a narrow-tier case (a 375 px viewport gives the card 279 px). */
const NARROW_REGION_WIDTH = 320;

/** The ResizeObserver the harness installed before this module loaded. */
const harnessResizeObserver = globalThis.ResizeObserver;

/**
 * Replaces the harness observer with one that reports a fixed content width, so
 * a case can render the panel at the narrow tier. Restored in `afterEach`.
 */
function installFixedWidthObserver(width: number): void {
  class FixedWidthResizeObserver implements ResizeObserver {
    private readonly callback: ResizeObserverCallback;

    constructor(callback: ResizeObserverCallback) {
      this.callback = callback;
    }

    observe(target: Element): void {
      const entry = {
        target,
        contentRect: {
          width,
          height: 512,
          top: 0,
          left: 0,
          bottom: 512,
          right: width,
          x: 0,
          y: 0,
          toJSON: () => ({}),
        },
      } as unknown as ResizeObserverEntry;
      this.callback([entry], this);
    }

    unobserve(): void {
      // The hook observes one element for its whole life; nothing to release.
    }

    disconnect(): void {
      // Nothing is held between calls; the stub delivers one measurement only.
    }
  }
  globalThis.ResizeObserver = FixedWidthResizeObserver;
}

beforeEach(() => {
  resetAuthForTests();
  resetStreamForTests();
});

afterEach(() => {
  resetAuthForTests();
  resetStreamForTests();
  globalThis.ResizeObserver = harnessResizeObserver;
  vi.unstubAllGlobals();
});

/* ============================================================================
 * Rows
 * ========================================================================== */

describe('AuditPanel — the trail rows', () => {
  it('renders each row\u2019s host, actor, verb, summary, outcome badge and duration', async () => {
    const stub = createFetchStub({
      'GET /api/v1/host-actions': () => ({ body: [SUCCEEDED, REFUSED, FAILED] }),
    });
    stub.install();

    renderWithProviders(<AuditPanel />);
    await screen.findByText(SUCCEEDED.args_summary);

    const succeededRow = rowFor(SUCCEEDED);
    expect(within(succeededRow).getByText(SUCCEEDED.host_name ?? '')).toBeInTheDocument();
    expect(within(succeededRow).getByText(SUCCEEDED.user_email ?? '')).toBeInTheDocument();
    expect(within(succeededRow).getByText(SUCCEEDED.action)).toBeInTheDocument();
    expect(within(succeededRow).getByText('ok')).toBeInTheDocument();
    expect(within(succeededRow).getByText('420 ms')).toBeInTheDocument();
    const started = succeededRow.querySelector('time[datetime="2026-05-04T10:15:00Z"]');
    expect(started?.textContent).toBe(
      TIMESTAMP_FORMATTER.format(Date.parse(SUCCEEDED.started_at)),
    );

    // A row with no joined host name falls back to the id; no joined email falls
    // back to the numeric actor; a null duration reads the stated placeholder.
    const refusedRow = rowFor(REFUSED);
    expect(within(refusedRow).getByText(HOST_ID)).toBeInTheDocument();
    expect(within(refusedRow).getByText('user #7')).toBeInTheDocument();
    expect(within(refusedRow).getByText('denied')).toBeInTheDocument();
    expect(within(refusedRow).getByText(MISSING_VALUE)).toBeInTheDocument();
    expect(
      within(refusedRow).getByText('role viewer may not open a terminal session'),
    ).toBeInTheDocument();

    // A row with neither an actor id nor an email reads the placeholder; its
    // duration is recorded, so only one cell of that row is a placeholder.
    const failedRow = rowFor(FAILED);
    expect(within(failedRow).getByText('error')).toBeInTheDocument();
    expect(within(failedRow).getByText('systemd_unavailable')).toBeInTheDocument();
    expect(within(failedRow).getAllByText(MISSING_VALUE)).toHaveLength(1);
    expect(within(failedRow).getByText('12 ms')).toBeInTheDocument();
  });

  it('reads the trail once on mount and never polls it', async () => {
    vi.useFakeTimers();
    try {
      const stub = createFetchStub({
        'GET /api/v1/host-actions': () => ({ body: [SUCCEEDED] }),
      });
      stub.install();

      renderWithProviders(<AuditPanel />);
      await act(async () => {
        await vi.advanceTimersByTimeAsync(0);
      });
      expect(stub.callsFor('GET', '/api/v1/host-actions')).toHaveLength(1);

      await act(async () => {
        await vi.advanceTimersByTimeAsync(120_000);
      });
      expect(stub.callsFor('GET', '/api/v1/host-actions')).toHaveLength(1);
    } finally {
      vi.useRealTimers();
    }
  });

  it('states an empty trail in words instead of a blank table', async () => {
    const stub = createFetchStub({
      'GET /api/v1/host-actions': () => ({ body: [] }),
    });
    stub.install();

    renderWithProviders(<AuditPanel />);

    await screen.findByText('No host actions have been recorded yet.');
    expect(screen.getByText('Audit trail')).toBeInTheDocument();
  });

  it('shows the server\u2019s message on a failed read and retries from the panel', async () => {
    let attempts = 0;
    const stub = createFetchStub({
      'GET /api/v1/host-actions': () => {
        attempts += 1;
        if (attempts === 1) {
          return { status: 403, body: errorEnvelope('forbidden', 'admin role required') };
        }
        return { body: [SUCCEEDED] };
      },
    });
    stub.install();

    renderWithProviders(<AuditPanel />);
    await screen.findByText('admin role required');

    fireEvent.click(screen.getByRole('button', { name: 'Retry' }));

    await screen.findByText(SUCCEEDED.args_summary);
    expect(stub.callsFor('GET', '/api/v1/host-actions')).toHaveLength(2);
  });
});

/* ============================================================================
 * Narrow tier
 * ========================================================================== */

describe('AuditPanel — the narrow tier', () => {
  it('renders one column of stacked records carrying every field and the outcome badge', async () => {
    installFixedWidthObserver(NARROW_REGION_WIDTH);
    const stub = createFetchStub({
      'GET /api/v1/host-actions': () => ({ body: [SUCCEEDED, REFUSED] }),
    });
    stub.install();

    renderWithProviders(<AuditPanel />);
    await screen.findByText(SUCCEEDED.args_summary);

    // One column, named for the row type rather than for one field.
    expect(screen.getAllByRole('columnheader').map((header) => header.textContent)).toEqual([
      'Audit entry',
    ]);

    // The record carries every field the wide row shows, in the wide order.
    const succeededRow = rowFor(SUCCEEDED);
    expect(Array.from(succeededRow.querySelectorAll('dt')).map((term) => term.textContent)).toEqual(
      ['Started', 'Host', 'Actor', 'Action', 'Arguments', 'Result', 'Duration'],
    );
    expect(within(succeededRow).getByText(SUCCEEDED.args_summary)).toBeInTheDocument();
    expect(within(succeededRow).getByText(SUCCEEDED.action)).toBeInTheDocument();
    expect(within(succeededRow).getByText('ok')).toBeInTheDocument();
    expect(within(succeededRow).getByText('420 ms')).toBeInTheDocument();

    // The outcome badge and the recorded error stay with the Result field.
    const refusedRow = rowFor(REFUSED);
    expect(within(refusedRow).getByText('denied')).toBeInTheDocument();
    expect(
      within(refusedRow).getByText('role viewer may not open a terminal session'),
    ).toBeInTheDocument();
    expect(within(refusedRow).getByText('user #7')).toBeInTheDocument();
  });
});
