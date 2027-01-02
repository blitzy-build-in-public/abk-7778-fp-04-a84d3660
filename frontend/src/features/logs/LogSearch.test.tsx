/**
 * Behavioural tests for the presentational log search panel
 * (`frontend/src/features/logs/LogSearch.tsx`; AAP 0.6.2, 0.6.5, 0.7.5, 0.14.2;
 * findings vis-F32 and vis-F59).
 *
 * Three promises the panel makes about its results table are pinned here:
 *
 * - The results table is bounded and its header stays in view (vis-F32): the
 *   table primitive's scroll region carries the nine-step maximum height and its
 *   own vertical scroll, and every column header is sticky on the region's top
 *   edge, so a long page scrolls inside the table instead of stretching the
 *   document and pushing the Live tail card below it.
 * - At a wide box the five-column table renders unchanged: Time, Host, Source,
 *   Level and Message, with the host name resolved through the fleet list and
 *   linked to `/hosts/{id}`.
 * - Below the token-scale breakpoint the table folds into one stacked
 *   `Log line` column (vis-F59), carrying the same time, host link, source,
 *   level badge and message, so the message sits on screen instead of behind a
 *   horizontal scroll in a 279px card.
 *
 * Determinism (AAP 0.14.2): every render goes through `renderWithProviders`,
 * the fixtures are module-level constants with no clock or network, and the
 * narrow box is delivered by a ResizeObserver the case fires itself rather than
 * by any timer or viewport.
 */
import { act, within } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import type { HostSummary, LogEntry, LogSearchResponse } from '../../api/types';
import { renderWithProviders } from '../../test/render';
import { zIndex } from '../../theme';
import { DEFAULT_LOG_SEARCH_FILTERS, LOG_RESULTS_COMPACT_BREAKPOINT_PX, LogSearch } from './LogSearch';
import type { LogSearchProps } from './LogSearch';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** Two hosts in ULID form, as `hosts.id` carries them. */
const HOST_A = '01J9Z0HOST0000000000000001';
const HOST_B = '01J9Z0HOST0000000000000002';

const HOSTS: readonly HostSummary[] = [
  {
    id: HOST_A,
    name: 'web-1',
    status: 'up',
    last_report_at: '2026-05-04T10:15:00Z',
    report_interval_seconds: 30,
    clock_offset_ms: 0,
    agent_version: '1.0.0',
    token_last_four: null,
    token_created_at: null,
    token_revoked_at: null,
    open_alerts: 0,
    labels: {},
  },
  {
    id: HOST_B,
    name: 'web-2',
    status: 'degraded',
    last_report_at: '2026-05-04T10:15:00Z',
    report_interval_seconds: 30,
    clock_offset_ms: 0,
    agent_version: '1.0.0',
    token_last_four: null,
    token_created_at: null,
    token_revoked_at: null,
    open_alerts: 1,
    labels: {},
  },
];

/** The three rows the page hands the panel, newest first as the API orders them. */
const FIRST_ROW: LogEntry = {
  id: 9002,
  ts: '2026-05-04T10:15:30.000Z',
  host_id: HOST_A,
  source: 'app',
  level: 'error',
  message: 'payment-gateway timeout on charge',
};

const SECOND_ROW: LogEntry = {
  id: 9001,
  ts: '2026-05-04T10:14:00.000Z',
  host_id: HOST_B,
  source: 'access',
  level: 'warn',
  message: 'payment-gateway slow upstream',
};

/** A row whose `host_id` is blank: it renders `unknown` and carries no link. */
const ORPHAN_ROW: LogEntry = {
  id: 8999,
  ts: '2026-05-04T10:12:00.000Z',
  host_id: '',
  source: 'app',
  level: 'info',
  message: 'orphan line with no host id',
};

/** One page of three rows with no successor cursor. */
const RESULT: LogSearchResponse = {
  items: [FIRST_ROW, SECOND_ROW, ORPHAN_ROW],
  next_cursor: null,
};

/** The first row's instant as `formatLogTime` prints it: `HH:MM:SS.mmm` in UTC. */
const FIRST_TIME = '10:15:30.000';

/** Accessible name of the results table, from the panel's own caption. */
const RESULTS_TABLE_NAME = 'Log search results';

/** Accessible name of the scroll region the table primitive wraps around it. */
const RESULTS_REGION_NAME = `Scrollable table: ${RESULTS_TABLE_NAME}`;

/** The headings of the wide table, in column order. */
const WIDE_HEADERS = ['Received', 'Host', 'Source', 'Level', 'Message'];

/** The heading of the folded table's single column. */
const COMPACT_HEADERS = ['Log line'];

/** The box a 375px viewport leaves inside the card, as the QA run measured it. */
const NARROW_BOX_WIDTH = 279;

/** A box above the breakpoint: the width the shared test setup reports. */
const WIDE_BOX_WIDTH = 1024;

/* ============================================================================
 * Helpers
 * ========================================================================== */

/** Callbacks the panel only calls on interaction, which no case here performs. */
const ignoreSubmit = (): void => undefined;
const ignore = (): void => undefined;

/** Renders the panel with the fixture props, returning the render's container. */
function renderLogSearch(overrides: Partial<LogSearchProps> = {}): HTMLElement {
  const { container } = renderWithProviders(
    <LogSearch
      filters={DEFAULT_LOG_SEARCH_FILTERS}
      onSubmit={ignoreSubmit}
      hosts={HOSTS}
      sources={[]}
      result={RESULT}
      searching={false}
      error={null}
      onRetry={ignore}
      page={1}
      canGoBack={false}
      onNextPage={ignore}
      onPreviousPage={ignore}
      {...overrides}
    />,
  );
  return container;
}

/** The headings of the results table, in document order. */
function headersOf(container: HTMLElement): (string | null)[] {
  const table = within(container).getByRole('table', { name: RESULTS_TABLE_NAME });
  return within(table)
    .getAllByRole('columnheader')
    .map((cell) => cell.textContent);
}

/** The body row whose cell carries `message`. */
function rowWithMessage(container: HTMLElement, message: string): HTMLTableRowElement {
  const row = within(container).getByText(message).closest('tr');
  if (row === null) {
    throw new Error(`LogSearch rendered no <tr> around the message "${message}"`);
  }
  return row;
}

/** A ResizeObserver the case drives itself, so the measured width is explicit. */
interface ControlledResizeObserver {
  /** Delivers one content-box width to every callback the panel registered. */
  resize(width: number): void;
}

/**
 * Replaces the global ResizeObserver with one that never fires on its own: the
 * case decides which width the panel measures, so the compact and wide layouts
 * are asserted against a box it chose instead of one the harness reported.
 */
function installControlledResizeObserver(): ControlledResizeObserver {
  const callbacks: ResizeObserverCallback[] = [];

  class Observer implements ResizeObserver {
    constructor(callback: ResizeObserverCallback) {
      callbacks.push(callback);
    }

    observe(): void {
      // Notifications are fired by the case, not on observe.
    }

    unobserve(): void {
      // Nothing to release.
    }

    disconnect(): void {
      // Nothing to release.
    }
  }

  vi.stubGlobal('ResizeObserver', Observer);

  return {
    resize(width: number): void {
      const entry = {
        contentRect: { width, height: 0, top: 0, left: 0, bottom: 0, right: width, x: 0, y: 0 },
      } as unknown as ResizeObserverEntry;
      for (const callback of callbacks) {
        callback([entry], {} as ResizeObserver);
      }
    },
  };
}

afterEach(() => {
  vi.unstubAllGlobals();
});

/* ============================================================================
 * Cases
 * ========================================================================== */

describe('LogSearch results table', () => {
  it('bounds the scroll region at nine spacing steps and sticks its header cells', () => {
    const container = renderLogSearch();
    const view = within(container);

    const region = view.getByRole('region', { name: RESULTS_REGION_NAME });
    // The CSSOM evaluates the spacing scale's `calc(64px * 9)` to `calc(576px)`.
    expect(region.style.maxHeight).toBe('calc(576px)');
    expect(region.style.overflowY).toBe('auto');
    // The bounded region is still the table's sideways scroller and a tab stop.
    expect(region.style.overflowX).toBe('auto');
    expect(region).toHaveAttribute('tabindex', '0');

    // Every header cell stays pinned to the region's top edge, on the sticky
    // layer of the z-index contract, so the rows pass beneath it.
    const headers = view.getAllByRole('columnheader');
    expect(headers.map((cell) => cell.textContent)).toEqual(WIDE_HEADERS);
    for (const header of headers) {
      expect(header.style.position).toBe('sticky');
      expect(header.style.top).toBe('0px');
      expect(header.style.zIndex).toBe(String(zIndex.sticky));
    }
  });

  it('draws the five-column table with resolved host links at the default 1024px box', () => {
    const container = renderLogSearch();

    expect(headersOf(container)).toEqual(WIDE_HEADERS);

    const firstRow = rowWithMessage(container, FIRST_ROW.message);
    expect(within(firstRow).getByText(FIRST_TIME)).toBeInTheDocument();
    expect(within(firstRow).getByRole('link', { name: 'web-1' })).toHaveAttribute(
      'href',
      `/hosts/${HOST_A}`,
    );
    expect(within(firstRow).getByText('app')).toBeInTheDocument();
    expect(within(firstRow).getByText('error')).toBeInTheDocument();

    const secondRow = rowWithMessage(container, SECOND_ROW.message);
    expect(within(secondRow).getByRole('link', { name: 'web-2' })).toHaveAttribute(
      'href',
      `/hosts/${HOST_B}`,
    );
    expect(within(secondRow).getByText('access')).toBeInTheDocument();
    expect(within(secondRow).getByText('warn')).toBeInTheDocument();

    // A row with no host id names no host, so it stays inert text and no link.
    const orphanRow = rowWithMessage(container, ORPHAN_ROW.message);
    expect(within(orphanRow).getByText('unknown')).toBeInTheDocument();
    expect(within(orphanRow).queryByRole('link')).toBeNull();
  });

  it('folds the results into one stacked column when the box is narrower than the breakpoint', () => {
    const observer = installControlledResizeObserver();
    const container = renderLogSearch();

    act(() => {
      observer.resize(NARROW_BOX_WIDTH);
    });

    expect(headersOf(container)).toEqual(COMPACT_HEADERS);

    // The whole line is still there — time, host link, source, level badge and
    // message — in the single column rather than with MESSAGE scrolled away.
    const firstRow = rowWithMessage(container, FIRST_ROW.message);
    expect(within(firstRow).getByText(FIRST_TIME)).toBeInTheDocument();
    expect(within(firstRow).getByRole('link', { name: 'web-1' })).toHaveAttribute(
      'href',
      `/hosts/${HOST_A}`,
    );
    expect(within(firstRow).getByText('app')).toBeInTheDocument();
    expect(within(firstRow).getByText('error')).toBeInTheDocument();

    const secondRow = rowWithMessage(container, SECOND_ROW.message);
    expect(within(secondRow).getByRole('link', { name: 'web-2' })).toHaveAttribute(
      'href',
      `/hosts/${HOST_B}`,
    );
    expect(within(secondRow).getByText('access')).toBeInTheDocument();
    expect(within(secondRow).getByText('warn')).toBeInTheDocument();

    // The inert-host branch survives the fold: no host id, no link.
    const orphanRow = rowWithMessage(container, ORPHAN_ROW.message);
    expect(within(orphanRow).getByText('unknown')).toBeInTheDocument();
    expect(within(orphanRow).queryByRole('link')).toBeNull();

    // The folded table is still the bounded, sticky-header primitive.
    const region = within(container).getByRole('region', { name: RESULTS_REGION_NAME });
    expect(region.style.maxHeight).toBe('calc(576px)');
    expect(region.style.overflowY).toBe('auto');
    for (const header of within(container).getAllByRole('columnheader')) {
      expect(header.style.position).toBe('sticky');
    }
  });

  it('keeps the five-column table at the breakpoint and returns to it when the box grows', () => {
    const observer = installControlledResizeObserver();
    const container = renderLogSearch();

    // One pixel below the breakpoint folds; the breakpoint itself does not, and
    // a box up at the wide fixture's width is the table it always was.
    act(() => {
      observer.resize(LOG_RESULTS_COMPACT_BREAKPOINT_PX - 1);
    });
    expect(headersOf(container)).toEqual(COMPACT_HEADERS);

    act(() => {
      observer.resize(LOG_RESULTS_COMPACT_BREAKPOINT_PX);
    });
    expect(headersOf(container)).toEqual(WIDE_HEADERS);

    act(() => {
      observer.resize(WIDE_BOX_WIDTH);
    });
    expect(headersOf(container)).toEqual(WIDE_HEADERS);
  });

  it('marks the submitted query inside the folded single-column line', () => {
    const observer = installControlledResizeObserver();
    const container = renderLogSearch({
      filters: { ...DEFAULT_LOG_SEARCH_FILTERS, q: '  payment-gateway  ' },
    });

    act(() => {
      observer.resize(NARROW_BOX_WIDTH);
    });

    expect(headersOf(container)).toEqual(COMPACT_HEADERS);
    // Both matching rows carry the term, the folded message marks it exactly as
    // the wide cell does, and the orphan line without it stays unmarked (F33).
    const marked = [...container.querySelectorAll('mark')];
    expect(marked.map((mark) => mark.textContent)).toEqual(['payment-gateway', 'payment-gateway']);
    // The mark sits inside the message span whose title is the whole line.
    expect(marked[0]?.closest('span[title]')?.getAttribute('title')).toBe(FIRST_ROW.message);
    const orphanRow = rowWithMessage(container, ORPHAN_ROW.message);
    expect(orphanRow.querySelectorAll('mark')).toHaveLength(0);
  });
});
