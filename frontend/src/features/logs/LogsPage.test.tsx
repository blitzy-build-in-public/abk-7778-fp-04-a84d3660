/**
 * Behavioural tests for the fleet-wide Logs screen (`frontend/src/features/logs/LogsPage.tsx`,
 * route `/logs`; AAP 0.14.2 component tests for every screen that performs an
 * action, AAP 0.7.3 `GET /logs` and `WS /api/v1/logs/tail`, AAP 0.4.5 on-demand
 * search, AAP 0.7.5 states).
 *
 * The page is the only owner of the log query — the submitted filters, the
 * opaque cursor history, the window frozen at submit and the source the live
 * tail follows — so what is pinned here is that ownership, as behaviour:
 *
 * 1. `buildLogSearchParams` is pure: the default search puts only `from`, `to`
 *    and `limit` on the wire, every filter the operator has not set is absent
 *    rather than empty, the query is trimmed and the cursor passes through
 *    verbatim.
 * 2. The page opens on the last hour of fleet logs with no `host_id` (the
 *    cross-host default), renders the rows with their host name resolved
 *    through the fleet list, and reports per-page counts as per-page.
 * 3. Submitting filters sends them and loads the SUBMITTED host's sources;
 *    Reset returns to the unfiltered first page.
 * 4. Paging hands the opaque `next_cursor` back byte for byte, numbers the
 *    pages from the cursor stack, and — the case this suite was written for —
 *    keeps the page already on screen in the table under `Loading page…` for
 *    the whole of the next page's request instead of emptying it.
 * 5. A failed page keeps the rows already read beside the error and re-reads
 *    the same cursor on Retry; an empty answer reads as an answer, not an error.
 * 6. The live tail is explained rather than shown dead when no host is chosen,
 *    starts a socket for the picked enabled source (operator), refuses a viewer
 *    without minting a ticket, and ends when the host filter changes.
 * 7. A result row's Host cell is the screen's "open the host" action: the
 *    resolved name is an anchor to `/hosts/{id}` (AAP 0.7.5), and a row with no
 *    host id stays inert text rather than a link to nowhere.
 * 8. The per-page count line carries the level distribution (AAP 0.7.5): one
 *    entry per level of the rows it counts, folding a variant-cased spelling
 *    into one entry, beside the host and source counts.
 *
 * Determinism (AAP 0.14.2): every case installs its own fetch stub from
 * `src/test/render.tsx` and renders through `renderWithProviders`, so no query
 * cache, no handler table and no WebSocket registry outlives it. Nothing
 * reaches the network, the socket is the hand-written fake, and no case depends
 * on another's order.
 */
import { fireEvent, screen, waitFor, within } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';

import type { AuthUser, HostSummary, LogEntry, LogSearchResponse, LogSource } from '../../api/types';
import { resetAuthForTests } from '../../hooks/useAuth';
import { createFetchStub, installWebSocketFake, renderWithProviders, seedSessionHint } from '../../test/render';
import type { FetchCall, FetchStub, FetchStubHandlers, StubResponse } from '../../test/render';
import {
  DEFAULT_LOG_SEARCH_FILTERS,
  LOG_PAGE_SIZE,
  LOG_PAGE_SIZES,
  LOG_QUERY_MAX_LENGTH,
} from './LogSearch';
import type { LogPageSize, LogSearchFilters } from './LogSearch';
import { tailStoppedSummary } from './LiveTailPanel';
import { LOG_SEARCH_LIMIT, LogsPage, buildLogSearchParams } from './LogsPage';
import type { LogSearchQueryState } from './LogsPage';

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

/** One enabled and one disabled source: only the enabled one may be tailed. */
const SOURCES: readonly LogSource[] = [
  {
    id: 7,
    name: 'app',
    path: '/var/log/app.log',
    allowed_root: '/var/log',
    enabled: true,
    last_seen_size: 4096,
  },
  {
    id: 8,
    name: 'auth',
    path: '/var/log/auth.log',
    allowed_root: '/var/log',
    enabled: false,
    last_seen_size: null,
  },
];

/** The three rows the stubbed pages carry, newest first as the API orders them. */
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
  host_id: HOST_A,
  source: 'app',
  level: 'info',
  message: 'payment-gateway retry accepted',
};

const THIRD_ROW: LogEntry = {
  id: 9000,
  ts: '2026-05-04T10:13:00.000Z',
  host_id: HOST_B,
  source: 'access',
  level: 'warn',
  message: 'payment-gateway slow upstream',
};

/**
 * A row whose `host_id` is blank: the Host cell renders it `unknown`, and
 * `/hosts/` names no host, so the row cannot carry a link.
 */
const ORPHAN_ROW: LogEntry = {
  id: 8999,
  ts: '2026-05-04T10:12:00.000Z',
  host_id: '',
  source: 'app',
  level: 'info',
  message: 'orphan line with no host id',
};

/**
 * Two opaque cursors in the shape the API issues: the previous page's last
 * `(ts, id)`, one per page boundary.
 */
const CURSOR_1 = '2026-05-04T10:15:30.000Z|9002';
const CURSOR_2 = '2026-05-04T10:14:00.000Z|9001';

/** The one-use ticket the stubbed ticket endpoint hands back for a tail. */
const TAIL_TICKET = ['fvt', 'tail', 'FIXTURE', '4471'].join('_');

/** A fixed window for the pure parameter cases, so no clock is read. */
const WINDOW = { from: '2026-05-04T09:15:30.000Z', to: '2026-05-04T10:15:30.000Z' };

const OPERATOR: AuthUser = { id: 2, email: 'operator@fleetview.local', role: 'operator' };
const VIEWER: AuthUser = { id: 3, email: 'viewer@fleetview.local', role: 'viewer' };

/* ============================================================================
 * Doubles and helpers
 * ========================================================================== */

/** Un-helped resources torn down after each case, newest last. */
let cleanups: (() => void)[] = [];

/** Registers a resource whose `uninstall()` runs after the case. */
function track<T extends { uninstall(): void }>(resource: T): T {
  cleanups.push(() => {
    resource.uninstall();
  });
  return resource;
}

beforeEach(() => {
  cleanups = [];
  resetAuthForTests();
  seedSessionHint();
});

afterEach(() => {
  for (const uninstall of cleanups) {
    uninstall();
  }
  cleanups = [];
  resetAuthForTests();
});

/** A `GET /logs` answer carrying one page and its successor cursor. */
function pageResponse(items: readonly LogEntry[], nextCursor: string | null): StubResponse {
  const body: LogSearchResponse = { items: [...items], next_cursor: nextCursor };
  return { body };
}

/**
 * Answers the session bootstrap `LiveTailPanel`'s `RoleGate` triggers: the
 * refresh call then `GET /auth/me`, so the gate resolves to the given user.
 */
function sessionHandlers(user: AuthUser): FetchStubHandlers {
  return {
    'POST /api/v1/auth/refresh': () => ({
      body: { access_token: 'test-access-token', expires_in: 900 },
    }),
    'GET /api/v1/auth/me': () => ({ body: user }),
  };
}

/** Installs the fleet, source, search and session handlers plus the case's own. */
function installStub(extra: FetchStubHandlers = {}, user: AuthUser = OPERATOR): FetchStub {
  const stub = createFetchStub({
    'GET /api/v1/hosts': () => ({ body: HOSTS }),
    'GET /api/v1/hosts/:id/log-sources': () => ({ body: SOURCES }),
    'GET /api/v1/logs': () => pageResponse([FIRST_ROW], null),
    ...sessionHandlers(user),
    ...extra,
  });
  stub.install();
  track(stub);
  return stub;
}

/** Every `GET /api/v1/logs` request the page made, oldest first, parsed. */
function logRequests(stub: FetchStub): URLSearchParams[] {
  return stub
    .callsFor('GET', '/api/v1/logs')
    .map((call: FetchCall) => new URL(call.url).searchParams);
}

/** The newest `GET /api/v1/logs` request, throwing when the page made none. */
function latestSearch(stub: FetchStub): URLSearchParams {
  const requests = logRequests(stub);
  const latest = requests[requests.length - 1];
  if (latest === undefined) {
    throw new Error('the page made no GET /api/v1/logs request');
  }
  return latest;
}

/** Holds a request open until the case settles it. */
function deferred(): { promise: Promise<void>; resolve: () => void } {
  let settle: () => void = () => {
    throw new Error('deferred() settled before its executor ran');
  };
  const promise = new Promise<void>((resolve) => {
    settle = resolve;
  });
  return {
    promise,
    resolve: () => {
      settle();
    },
  };
}

/** The filter set a case submits, laid over the screen's defaults. */
function filtersWith(overrides: Partial<LogSearchFilters>): LogSearchFilters {
  return { ...DEFAULT_LOG_SEARCH_FILTERS, ...overrides };
}

/* ============================================================================
 * buildLogSearchParams — the pure wire mapping (AAP 0.14.2)
 * ========================================================================== */

describe('buildLogSearchParams', () => {
  /** The default state: every filter at its "any" value, last hour, first page. */
  const DEFAULT_STATE: LogSearchQueryState = {
    filters: DEFAULT_LOG_SEARCH_FILTERS,
    window: WINDOW,
    cursor: null,
  };

  it('sends only the window and the page size for the default search', () => {
    const params = buildLogSearchParams(DEFAULT_STATE);

    expect(params).toEqual({ from: WINDOW.from, to: WINDOW.to, limit: LOG_SEARCH_LIMIT });
    // Absent, never empty: `host_id=` would narrow the fleet query to no host at
    // all, which is the opposite of the cross-host default (AAP 0.7.3).
    expect(Object.keys(params).sort()).toEqual(['from', 'limit', 'to']);
    expect(LOG_SEARCH_LIMIT).toBe(LOG_PAGE_SIZE);
    // The default search asks for the default page size, so a form left alone
    // and the request it produces agree on `limit=100`.
    expect(params.limit).toBe(100);
  });

  it.each([
    { name: 'the smallest offered size', limit: 100 as const },
    { name: 'the middle offered size', limit: 250 as const },
    { name: 'the API ceiling', limit: 500 as const },
  ])('sends $name ($limit) as the limit', ({ limit }) => {
    const params = buildLogSearchParams({
      filters: filtersWith({ limit }),
      window: WINDOW,
      cursor: null,
    });

    expect(params.limit).toBe(limit);
    // A larger page is one request for the same volume: the limit is the only
    // parameter that grows (AAP 0.7.3).
    expect(Object.keys(params).sort()).toEqual(['from', 'limit', 'to']);
  });

  it.each([
    { name: 'zero', limit: 0 },
    { name: 'a value between two offered sizes', limit: 40 },
    { name: 'a value past the API ceiling', limit: 1000 },
  ])('falls back to the default page size for $name', ({ limit }) => {
    // `limit` is typed to the offered sizes, so a filter set built outside the
    // form (restored, hand-built, stale) can only be modelled by widening the
    // value back to the type: the request must still never carry a size the
    // form did not offer, which is what the API would clamp at 1-500.
    const params = buildLogSearchParams({
      filters: filtersWith({ limit: limit as unknown as LogPageSize }),
      window: WINDOW,
      cursor: null,
    });

    expect(params.limit).toBe(LOG_PAGE_SIZE);
    expect(Object.keys(params).sort()).toEqual(['from', 'limit', 'to']);
  });

  it.each([
    { name: 'blank host and source', filters: { hostId: '   ', sourceId: '  ' } },
    { name: 'the "all" level', filters: { level: 'all' as const } },
    { name: 'a blank query', filters: { q: '   ' } },
    { name: 'an empty cursor', filters: {} },
  ])('omits $name', ({ filters }) => {
    const params = buildLogSearchParams({
      filters: filtersWith(filters),
      window: WINDOW,
      cursor: '',
    });

    expect(Object.keys(params).sort()).toEqual(['from', 'limit', 'to']);
  });

  it.each([
    { name: 'a zero source id', sourceId: '0' },
    { name: 'a non-numeric source id', sourceId: 'app' },
    { name: 'a negative source id', sourceId: '-7' },
    { name: 'a fractional source id', sourceId: '7.5' },
  ])('never sends $name as source_id', ({ sourceId }) => {
    const params = buildLogSearchParams({
      filters: filtersWith({ sourceId }),
      window: WINDOW,
      cursor: null,
    });

    expect(params.source_id).toBeUndefined();
    expect(Object.keys(params)).not.toContain('source_id');
  });

  it('carries the set filters, trims text and passes the cursor through verbatim', () => {
    const params = buildLogSearchParams({
      filters: filtersWith({
        hostId: ` ${HOST_A} `,
        sourceId: ' 7 ',
        level: 'error',
        q: '  payment-gateway  ',
      }),
      window: WINDOW,
      cursor: CURSOR_1,
    });

    expect(params).toEqual({
      host_id: HOST_A,
      source_id: 7,
      level: 'error',
      q: 'payment-gateway',
      from: WINDOW.from,
      to: WINDOW.to,
      limit: LOG_SEARCH_LIMIT,
      cursor: CURSOR_1,
    });
  });
});

/* ============================================================================
 * Search: the initial read, submitting filters and resetting
 * ========================================================================== */

describe('LogsPage: the cross-host search', () => {
  it('opens on the last hour of fleet logs with only the window and the page size on the wire', async () => {
    const stub = installStub({
      'GET /api/v1/logs': () => pageResponse([FIRST_ROW], CURSOR_1),
    });

    renderWithProviders(<LogsPage />);

    await waitFor(() => {
      expect(logRequests(stub)).toHaveLength(1);
    });
    const params = latestSearch(stub);
    // Cross-host by default: no host_id, no source_id, no q, no level, no cursor.
    expect([...params.keys()].sort()).toEqual(['from', 'limit', 'to']);
    expect(params.get('limit')).toBe(String(LOG_PAGE_SIZE));

    const from = Date.parse(params.get('from') ?? '');
    const to = Date.parse(params.get('to') ?? '');
    expect(to - from).toBe(3_600_000);

    const table = await screen.findByRole('table', { name: 'Log search results' });
    expect(within(table).getByText(FIRST_ROW.message)).toBeInTheDocument();
    // The row names its host through the fleet list, not by its raw id.
    expect(within(table).getByText('web-1')).toBeInTheDocument();
    expect(within(table).getByText('app')).toBeInTheDocument();

    const summary = screen.getByTestId('log-search-summary');
    expect(summary).toHaveTextContent('Page 1');
    expect(summary).toHaveTextContent('1 line');
    expect(summary).toHaveTextContent('In this page: web-1 1');
    expect(summary).toHaveTextContent('By source, in this page: app 1');
    expect(summary).toHaveTextContent('More results match this query');

    // The pager offers the next page only: there is nothing newer to go back to.
    expect(screen.getByRole('button', { name: 'Older results' })).toBeEnabled();
    expect(screen.getByRole('button', { name: 'Newer results' })).toBeDisabled();

    // The fleet list feeds the host filter; no source list is read until a host
    // has been submitted.
    expect(stub.callsFor('GET', '/api/v1/hosts')).toHaveLength(1);
    expect(stub.callsFor('GET', '/api/v1/hosts/:id/log-sources')).toHaveLength(0);
  });

  it('sends the submitted filters and reads the sources of the submitted host, and Reset returns to the default page', async () => {
    const stub = installStub({
      'GET /api/v1/logs': () => pageResponse([FIRST_ROW], CURSOR_1),
    });

    renderWithProviders(<LogsPage />);
    await waitFor(() => {
      expect(logRequests(stub)).toHaveLength(1);
    });
    await waitFor(() => {
      expect(screen.getByLabelText('Filter by host')).toBeEnabled();
    });

    fireEvent.change(screen.getByLabelText('Filter by host'), { target: { value: HOST_A } });
    fireEvent.change(screen.getByLabelText('Level'), { target: { value: 'error' } });
    fireEvent.change(screen.getByLabelText('Query'), { target: { value: '  payment-gateway  ' } });

    // Nothing is requested until the form is submitted: the source list follows
    // the submitted filters, not the draft.
    expect(logRequests(stub)).toHaveLength(1);
    expect(stub.callsFor('GET', '/api/v1/hosts/:id/log-sources')).toHaveLength(0);

    fireEvent.click(screen.getByRole('button', { name: 'Search' }));

    await waitFor(() => {
      expect(logRequests(stub)).toHaveLength(2);
    });
    const filtered = latestSearch(stub);
    expect(filtered.get('host_id')).toBe(HOST_A);
    expect(filtered.get('level')).toBe('error');
    expect(filtered.get('q')).toBe('payment-gateway');
    expect(filtered.has('cursor')).toBe(false);

    await waitFor(() => {
      expect(stub.callsFor('GET', '/api/v1/hosts/:id/log-sources')).toHaveLength(1);
    });
    const sourceCall = stub.callsFor('GET', '/api/v1/hosts/:id/log-sources')[0];
    expect(sourceCall === undefined ? '' : new URL(sourceCall.url).pathname).toBe(
      `/api/v1/hosts/${HOST_A}/log-sources`,
    );
    // The page stays on the first page of the new search.
    expect(screen.getByTestId('log-search-summary')).toHaveTextContent('Page 1');

    fireEvent.click(screen.getByRole('button', { name: 'Reset' }));

    await waitFor(() => {
      expect(logRequests(stub)).toHaveLength(3);
    });
    const reset = latestSearch(stub);
    expect([...reset.keys()].sort()).toEqual(['from', 'limit', 'to']);
  });

  it('offers 100, 250 and 500 lines per page and sends the chosen size only on Search', async () => {
    const stub = installStub({
      'GET /api/v1/logs': () => pageResponse([FIRST_ROW], CURSOR_1),
    });

    renderWithProviders(<LogsPage />);
    await waitFor(() => {
      expect(logRequests(stub)).toHaveLength(1);
    });
    // The first request carries the default page size; the control offers the
    // three sizes the API accepts, in order, as labelled options.
    expect(latestSearch(stub).get('limit')).toBe(String(LOG_PAGE_SIZE));
    // Wait for the first page to land, so Search is not held in its loading
    // state when the test presses it.
    await screen.findByText(FIRST_ROW.message);
    const pageSize = screen.getByLabelText('Page size');
    expect(pageSize).toHaveValue(String(LOG_PAGE_SIZE));
    expect(
      Array.from((pageSize as HTMLSelectElement).options).map((option) => option.value),
    ).toEqual(LOG_PAGE_SIZES.map((size) => String(size)));
    expect(within(pageSize).getAllByRole('option').map((option) => option.textContent)).toEqual([
      '100 lines',
      '250 lines',
      '500 lines',
    ]);

    fireEvent.change(pageSize, { target: { value: '500' } });

    // The page size is part of the draft: choosing it requests nothing until
    // Search submits the form (AAP 0.4.5 puts log search on demand).
    expect(logRequests(stub)).toHaveLength(1);

    fireEvent.click(screen.getByRole('button', { name: 'Search' }));

    await waitFor(() => {
      expect(logRequests(stub)).toHaveLength(2);
    });
    const larger = latestSearch(stub);
    expect(larger.get('limit')).toBe('500');
    // The chosen size replaces the default rather than joining it.
    expect(larger.getAll('limit')).toEqual(['500']);

    fireEvent.click(screen.getByRole('button', { name: 'Reset' }));

    await waitFor(() => {
      expect(logRequests(stub)).toHaveLength(3);
    });
    expect(latestSearch(stub).get('limit')).toBe(String(LOG_PAGE_SIZE));
    expect(screen.getByLabelText('Page size')).toHaveValue(String(LOG_PAGE_SIZE));
  });

  it('refuses a query over the length limit before any request is sent', async () => {
    const stub = installStub();

    renderWithProviders(<LogsPage />);
    await screen.findByText(FIRST_ROW.message);

    fireEvent.change(screen.getByLabelText('Query'), {
      target: { value: 'x'.repeat(LOG_QUERY_MAX_LENGTH + 1) },
    });
    fireEvent.click(screen.getByRole('button', { name: 'Search' }));

    expect(
      await screen.findByText(`Enter ${String(LOG_QUERY_MAX_LENGTH)} characters or fewer.`),
    ).toBeInTheDocument();
    expect(logRequests(stub)).toHaveLength(1);
  });

  it('reports an empty result as an answer rather than an error', async () => {
    installStub({ 'GET /api/v1/logs': () => pageResponse([], null) });

    renderWithProviders(<LogsPage />);

    expect(await screen.findByText('No log lines match this query')).toBeInTheDocument();
    expect(screen.queryByRole('alert')).not.toBeInTheDocument();
    expect(screen.getByTestId('log-search-summary')).toHaveTextContent('0 lines');
    expect(screen.getByRole('button', { name: 'Older results' })).toBeDisabled();
    expect(screen.getByRole('button', { name: 'Newer results' })).toBeDisabled();
  });

  it('heads the timestamp column as the receipt instant its cells render', async () => {
    installStub({ 'GET /api/v1/logs': () => pageResponse([FIRST_ROW], null) });

    renderWithProviders(<LogsPage />);
    expect(await screen.findByText(FIRST_ROW.message)).toBeInTheDocument();

    const table = screen.getByRole('table', { name: 'Log search results' });
    // The cell renders the store's `ts`, the instant the line was received —
    // not the timestamp the message text can print — so the heading says which
    // instant it shows.
    expect(within(table).getByRole('columnheader', { name: 'Received' })).toBeInTheDocument();
    expect(
      within(table)
        .getAllByRole('columnheader')
        .map((cell) => cell.textContent),
    ).toEqual(['Received', 'Host', 'Source', 'Level', 'Message']);
  });
});

/* ============================================================================
 * The Host column: the "open the host" action (AAP 0.7.5)
 * ========================================================================== */

describe('LogsPage: the Host column link', () => {
  it('links a result row to the host its id names, labelled with the resolved name', async () => {
    installStub({ 'GET /api/v1/logs': () => pageResponse([FIRST_ROW], null) });

    renderWithProviders(<LogsPage />);
    expect(await screen.findByText(FIRST_ROW.message)).toBeInTheDocument();

    const table = screen.getByRole('table', { name: 'Log search results' });
    // The accessible name is the same resolved host name the page-count line
    // uses, and the target is the host detail route of the row's `host_id`.
    expect(within(table).getByRole('link', { name: 'web-1' })).toHaveAttribute(
      'href',
      `/hosts/${HOST_A}`,
    );
  });

  it('renders a row with a blank host id as inert text rather than a dead link', async () => {
    installStub({ 'GET /api/v1/logs': () => pageResponse([ORPHAN_ROW], null) });

    renderWithProviders(<LogsPage />);
    expect(await screen.findByText(ORPHAN_ROW.message)).toBeInTheDocument();

    const table = screen.getByRole('table', { name: 'Log search results' });
    expect(within(table).getByText('unknown')).toBeInTheDocument();
    // `/hosts/` names no host, so the row offers no anchor at all.
    expect(within(table).queryByRole('link')).not.toBeInTheDocument();
  });
});

/* ============================================================================
 * Search-term highlighting in the results table (AAP 0.6.2, 0.10.2 row 6)
 * ========================================================================== */

describe('LogsPage: search-term highlighting', () => {
  it('marks the submitted query in the matching row and leaves a non-matching row unmarked', async () => {
    const stub = installStub({
      'GET /api/v1/logs': () => pageResponse([FIRST_ROW, ORPHAN_ROW], null),
    });

    renderWithProviders(<LogsPage />);
    expect(await screen.findByText(FIRST_ROW.message)).toBeInTheDocument();
    // No query submitted yet: the results carry no highlight at all.
    expect(
      screen.getByRole('table', { name: 'Log search results' }).querySelectorAll('mark'),
    ).toHaveLength(0);

    fireEvent.change(screen.getByLabelText('Query'), { target: { value: '  payment-gateway  ' } });
    fireEvent.click(screen.getByRole('button', { name: 'Search' }));
    await waitFor(() => {
      expect(logRequests(stub)).toHaveLength(2);
    });

    const table = await screen.findByRole('table', { name: 'Log search results' });
    await waitFor(() => {
      expect(table.querySelectorAll('mark')).toHaveLength(1);
    });
    const mark = table.querySelector('mark');
    if (!(mark instanceof HTMLElement)) {
      throw new Error('the search term was not wrapped in a <mark>');
    }

    // The trimmed term is marked on the text the row carried, inside the message
    // cell whose `title` still names the whole line.
    expect(mark.textContent).toBe('payment-gateway');
    expect(mark.closest('span[title]')?.getAttribute('title')).toBe(FIRST_ROW.message);
    expect(mark.closest('tr')?.textContent).toContain(FIRST_ROW.message);
    // The row the query does not occur in stays plain text.
    const other = within(table).getByText(ORPHAN_ROW.message).closest('tr');
    expect(other?.querySelectorAll('mark')).toHaveLength(0);
  });
});

/* ============================================================================
 * The per-page counts: the level distribution (AAP 0.7.5)
 * ========================================================================== */

describe('LogsPage: the level distribution', () => {
  it('counts the page per level and folds a variant-cased spelling into one entry', async () => {
    // `LogLevel` is the closed lower-case vocabulary of `log_entries.level` and
    // the client parses a response without re-validating it, so another casing
    // can only arrive as a raw JSON body — the payload the fold defends against.
    const variantCase = {
      ...FIRST_ROW,
      id: 8998,
      level: 'ERROR',
      message: 'payment-gateway refused the charge',
    };
    installStub({
      'GET /api/v1/logs': () => ({
        body: { items: [FIRST_ROW, variantCase, SECOND_ROW, THIRD_ROW], next_cursor: null },
      }),
    });

    renderWithProviders(<LogsPage />);
    expect(await screen.findByText(FIRST_ROW.message)).toBeInTheDocument();

    const table = screen.getByRole('table', { name: 'Log search results' });
    const summary = screen.getByTestId('log-search-summary');

    // One entry per level of the four rows on the page, largest count first then
    // by label, with both error spellings in the one entry they tone the same.
    expect(summary).toHaveTextContent('By level, in this page: error 2 · info 1 · warn 1');
    // The counts agree with the rows rendered: four rows under the header, and
    // the two spellings the `error 2` entry folded are both among the badges.
    expect(within(table).getAllByRole('row')).toHaveLength(5);
    expect(within(table).getAllByText('error')).toHaveLength(1);
    expect(within(table).getAllByText('ERROR')).toHaveLength(1);
  });
});

/* ============================================================================
 * Paging: the opaque cursor, the retained page and the failed page
 * ========================================================================== */

describe('LogsPage: cursor paging', () => {
  it('sends the opaque cursor verbatim and keeps the previous page on screen while the next page loads', async () => {
    const gate = deferred();
    const stub = installStub({
      'GET /api/v1/logs': async (call: FetchCall) => {
        const cursor = new URL(call.url).searchParams.get('cursor');
        if (cursor === null) {
          return pageResponse([FIRST_ROW], CURSOR_1);
        }
        if (cursor === CURSOR_1) {
          await gate.promise;
          return pageResponse([SECOND_ROW], CURSOR_2);
        }
        return pageResponse([THIRD_ROW], null);
      },
    });

    renderWithProviders(<LogsPage />);
    expect(await screen.findByText(FIRST_ROW.message)).toBeInTheDocument();

    const older = (): HTMLElement => screen.getByRole('button', { name: 'Older results' });
    fireEvent.click(older());

    await waitFor(() => {
      expect(logRequests(stub)).toHaveLength(2);
    });
    // The cursor goes back exactly as the API issued it.
    expect(latestSearch(stub).get('cursor')).toBe(CURSOR_1);

    // While the next page is on the wire the page already on screen stays in
    // the table, with the loading line above it: the table never empties for
    // the length of a page request.
    expect(screen.getByText('Loading page…')).toBeInTheDocument();
    expect(screen.getByTestId('log-search-summary')).toHaveTextContent('Page 2');
    const retained = screen.getByRole('table', { name: 'Log search results' });
    expect(within(retained).getByText(FIRST_ROW.message)).toBeInTheDocument();
    expect(screen.queryByText(SECOND_ROW.message)).not.toBeInTheDocument();

    // The retained page's cursor is the one the request in flight carries, not
    // a further page: the forward pager waits for the answer, so a press while
    // loading cannot push the same cursor a second time and misnumber the page.
    expect(older()).toBeDisabled();
    fireEvent.click(older());
    expect(logRequests(stub)).toHaveLength(2);
    expect(screen.getByTestId('log-search-summary')).toHaveTextContent('Page 2');

    gate.resolve();

    await waitFor(() => {
      expect(screen.getByText(SECOND_ROW.message)).toBeInTheDocument();
    });
    expect(screen.queryByText(FIRST_ROW.message)).not.toBeInTheDocument();
    expect(screen.queryByText('Loading page…')).not.toBeInTheDocument();
    expect(screen.getByTestId('log-search-summary')).toHaveTextContent('Page 2');
    // The second page names a successor, so the pager opens again.
    expect(older()).toBeEnabled();
    expect(screen.getByRole('button', { name: 'Newer results' })).toBeEnabled();

    fireEvent.click(older());

    await waitFor(() => {
      expect(screen.getByText(THIRD_ROW.message)).toBeInTheDocument();
    });
    expect(latestSearch(stub).get('cursor')).toBe(CURSOR_2);
    expect(screen.getByTestId('log-search-summary')).toHaveTextContent('Page 3');
    // The third page has no successor, so it is the end of the road.
    expect(older()).toBeDisabled();

    fireEvent.click(screen.getByRole('button', { name: 'Newer results' }));

    await waitFor(() => {
      expect(screen.getByText(SECOND_ROW.message)).toBeInTheDocument();
    });
    // Going back pops the stack: the second page's own cursor is requested.
    expect(latestSearch(stub).get('cursor')).toBe(CURSOR_1);
    expect(screen.getByTestId('log-search-summary')).toHaveTextContent('Page 2');

    fireEvent.click(screen.getByRole('button', { name: 'Newer results' }));

    await waitFor(() => {
      expect(screen.getByText(FIRST_ROW.message)).toBeInTheDocument();
    });
    // The first page is requested with no cursor at all.
    expect(logRequests(stub)).toHaveLength(5);
    expect(latestSearch(stub).has('cursor')).toBe(false);
    expect(screen.getByTestId('log-search-summary')).toHaveTextContent('Page 1');
    expect(screen.getByRole('button', { name: 'Newer results' })).toBeDisabled();
  });

  it('keeps the retained page beside a failed page and re-reads the same cursor on Retry', async () => {
    let failedPages = 0;
    const stub = installStub({
      'GET /api/v1/logs': (call: FetchCall) => {
        const cursor = new URL(call.url).searchParams.get('cursor');
        if (cursor === null) {
          return pageResponse([FIRST_ROW], CURSOR_1);
        }
        failedPages += 1;
        if (failedPages === 1) {
          return {
            status: 503,
            body: {
              error: {
                code: 'store_unavailable',
                message: 'The log store is unavailable.',
                details: {},
              },
            },
          };
        }
        return pageResponse([SECOND_ROW], null);
      },
    });

    renderWithProviders(<LogsPage />);
    expect(await screen.findByText(FIRST_ROW.message)).toBeInTheDocument();

    fireEvent.click(screen.getByRole('button', { name: 'Older results' }));

    const error = await screen.findByRole('alert');
    expect(error).toHaveTextContent('The log store is unavailable.');
    // The rows already read stay beside the error: a failed page keeps the
    // retained result visible rather than blanking the table (AAP 0.7.5), and
    // `keepPrevious` alone cannot do it because TanStack Query 5 applies
    // `placeholderData` only while a request is pending.
    const retained = screen.getByRole('table', { name: 'Log search results' });
    expect(within(retained).getByText(FIRST_ROW.message)).toBeInTheDocument();
    expect(screen.queryByText('Loading page…')).not.toBeInTheDocument();
    expect(screen.getByTestId('log-search-summary')).toHaveTextContent('Page 2');
    expect(screen.getByRole('button', { name: 'Newer results' })).toBeEnabled();
    // The retained page's cursor is the one the failed request carried, so the
    // forward pager waits for Retry to answer that page.
    expect(screen.getByRole('button', { name: 'Older results' })).toBeDisabled();

    fireEvent.click(screen.getByRole('button', { name: 'Retry' }));

    await waitFor(() => {
      expect(screen.getByText(SECOND_ROW.message)).toBeInTheDocument();
    });
    expect(screen.queryByRole('alert')).not.toBeInTheDocument();
    expect(failedPages).toBe(2);
    // Retry asked for the same page again, with the cursor the failed request
    // carried rather than the first page's absent one.
    expect(latestSearch(stub).get('cursor')).toBe(CURSOR_1);
    expect(screen.getByTestId('log-search-summary')).toHaveTextContent('Page 2');
    expect(screen.queryByText(FIRST_ROW.message)).not.toBeInTheDocument();
  });

  it('shows a first page that fails for a new search on its own, not the previous search rows', async () => {
    const stub = installStub({
      'GET /api/v1/logs': (call: FetchCall) => {
        if (new URL(call.url).searchParams.get('q') === null) {
          return pageResponse([FIRST_ROW], CURSOR_1);
        }
        return {
          status: 503,
          body: {
            error: {
              code: 'store_unavailable',
              message: 'The log store is unavailable.',
              details: {},
            },
          },
        };
      },
    });

    renderWithProviders(<LogsPage />);
    expect(await screen.findByText(FIRST_ROW.message)).toBeInTheDocument();

    fireEvent.change(screen.getByLabelText('Query'), { target: { value: 'payment-gateway' } });
    fireEvent.click(screen.getByRole('button', { name: 'Search' }));

    const error = await screen.findByRole('alert');
    expect(error).toHaveTextContent('The log store is unavailable.');
    // The retained page belongs to the search that produced it: nothing was read
    // for these filters yet, so the error stands on its own with its Retry rather
    // than showing rows this query did not return.
    expect(
      screen.queryByRole('table', { name: 'Log search results' }),
    ).not.toBeInTheDocument();
    expect(screen.queryByText(FIRST_ROW.message)).not.toBeInTheDocument();
    expect(screen.queryByTestId('log-search-summary')).not.toBeInTheDocument();
    expect(latestSearch(stub).get('q')).toBe('payment-gateway');
  });
});

/* ============================================================================
 * Live tail: the source picker, the gate and the stop
 * ========================================================================== */

describe('LogsPage: the live tail', () => {
  it('explains why the tail is unavailable until a host is chosen', async () => {
    installStub();

    renderWithProviders(<LogsPage />);
    await screen.findByText(FIRST_ROW.message);

    const tailSelect = screen.getByLabelText('Tail source');
    expect(tailSelect).toBeDisabled();
    expect(
      screen.getByText(
        'Choose a host in the search filters above — a log source belongs to one host.',
      ),
    ).toBeInTheDocument();
    // Both the control and the panel say why, rather than showing a dead control.
    expect(screen.getByRole('button', { name: 'Start live tail' })).toBeDisabled();
    expect(
      screen.getByText('Select a host in the search filters above first.'),
    ).toBeInTheDocument();
    expect(
      screen.getByText('Select a host and a source to follow its log live.'),
    ).toBeInTheDocument();
    expect(
      screen.getByText(
        'A log source belongs to one host, so the live tail needs a host chosen in the search filters above.',
      ),
    ).toBeInTheDocument();
  });

  it('tails the picked enabled source of the submitted host and ends the tail when the host filter changes', async () => {
    const registry = track(installWebSocketFake());
    const stub = installStub({
      'POST /api/v1/stream/tickets': () => ({
        body: { ticket: TAIL_TICKET, expires_at: '2026-05-04T10:16:30Z' },
      }),
    });

    renderWithProviders(<LogsPage />);
    await screen.findByText(FIRST_ROW.message);
    await waitFor(() => {
      expect(screen.getByLabelText('Filter by host')).toBeEnabled();
    });

    fireEvent.change(screen.getByLabelText('Filter by host'), { target: { value: HOST_A } });
    fireEvent.click(screen.getByRole('button', { name: 'Search' }));

    await waitFor(() => {
      expect(screen.getByLabelText('Tail source')).toBeEnabled();
    });
    const tailSelect = screen.getByLabelText('Tail source');
    // Only the enabled source is offered: a disabled source cannot be tailed.
    expect(within(tailSelect).getAllByRole('option').map((option) => option.textContent)).toEqual([
      'No source selected',
      'app',
    ]);

    fireEvent.change(tailSelect, { target: { value: '7' } });
    fireEvent.click(screen.getByRole('button', { name: 'Start live tail' }));

    await waitFor(() => {
      expect(stub.callsFor('POST', '/api/v1/stream/tickets')).toHaveLength(1);
    });
    const ticketCall = stub.callsFor('POST', '/api/v1/stream/tickets')[0];
    // The ticket is minted for the `logs` resource bound to the picked pair:
    // `TicketParams.source_id` is a JSON number, the socket query spells the
    // same id as decimal text.
    expect(ticketCall?.body).toEqual({
      resource: 'logs',
      params: { host_id: HOST_A, source_id: 7 },
    });

    await waitFor(() => {
      expect(registry.instances).toHaveLength(1);
    });
    expect(registry.last().url).toBe(
      `ws://localhost/api/v1/logs/tail?host_id=${HOST_A}&source_id=7&ticket=${TAIL_TICKET}`,
    );
    // The panel mounts for the picked source, labelled with its name.
    expect(await screen.findByRole('region', { name: 'Live tail for app' })).toBeInTheDocument();
    // A running tail is stopped from the card's actions slot.
    expect(screen.getByRole('button', { name: 'Stop live tail' })).toBeInTheDocument();

    // A source belongs to one host: submitting another host filter ends the tail
    // instead of leaving a stream running for a host the search no longer names.
    fireEvent.change(screen.getByLabelText('Filter by host'), { target: { value: HOST_B } });
    fireEvent.click(screen.getByRole('button', { name: 'Search' }));

    expect(
      await screen.findByText('Select a host and a source to follow its log live.'),
    ).toBeInTheDocument();
    expect(
      screen.queryByRole('region', { name: 'Live tail for app' }),
    ).not.toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Stop live tail' })).not.toBeInTheDocument();

    await waitFor(() => {
      expect(stub.callsFor('GET', '/api/v1/hosts/:id/log-sources')).toHaveLength(2);
    });
    const sourceCalls = stub.callsFor('GET', '/api/v1/hosts/:id/log-sources');
    const secondSourceCall = sourceCalls[1];
    expect(secondSourceCall === undefined ? '' : new URL(secondSourceCall.url).pathname).toBe(
      `/api/v1/hosts/${HOST_B}/log-sources`,
    );
  });

  it('stops a live tail but keeps the panel, its buffer and a stopped summary', async () => {
    const registry = track(installWebSocketFake());
    installStub({
      'POST /api/v1/stream/tickets': () => ({
        body: { ticket: TAIL_TICKET, expires_at: '2026-05-04T10:16:30Z' },
      }),
    });

    renderWithProviders(<LogsPage />);
    await screen.findByText(FIRST_ROW.message);
    await waitFor(() => {
      expect(screen.getByLabelText('Filter by host')).toBeEnabled();
    });

    fireEvent.change(screen.getByLabelText('Filter by host'), { target: { value: HOST_A } });
    fireEvent.click(screen.getByRole('button', { name: 'Search' }));
    await waitFor(() => {
      expect(screen.getByLabelText('Tail source')).toBeEnabled();
    });
    fireEvent.change(screen.getByLabelText('Tail source'), { target: { value: '7' } });
    fireEvent.click(screen.getByRole('button', { name: 'Start live tail' }));

    await waitFor(() => {
      expect(registry.instances).toHaveLength(1);
    });
    const socket = registry.last();
    socket.emitOpen();
    socket.emitMessage({
      type: 'log',
      lines: [
        { ...FIRST_ROW, id: 9101, message: 'tail line one' },
        { ...FIRST_ROW, id: 9102, message: 'tail line two' },
      ],
      dropped: 0,
    });
    expect(await screen.findByText('tail line one')).toBeInTheDocument();

    fireEvent.click(await screen.findByRole('button', { name: 'Stop live tail' }));

    // The panel stays mounted for its source: stopping shows the stopped state
    // in place instead of unmounting the viewer and discarding the buffer.
    expect(await screen.findByRole('region', { name: 'Live tail for app' })).toBeInTheDocument();
    expect(screen.getByTestId('live-tail-status')).toHaveTextContent('Stopped');
    expect(screen.getByText('Live tail stopped — 2 lines buffered.')).toBeInTheDocument();
    expect(screen.getByText('tail line one')).toBeInTheDocument();
    expect(screen.getByText('tail line two')).toBeInTheDocument();
    // The pick stays chosen so Start can resume the same source, and the
    // Stop action belongs to a running tail only.
    expect(screen.getByLabelText('Tail source')).toHaveValue('7');
    expect(screen.getByRole('button', { name: 'Start live tail' })).toBeEnabled();
    expect(screen.queryByRole('button', { name: 'Stop live tail' })).not.toBeInTheDocument();
    // Stop closed the one socket and opened no other.
    expect(socket.closeCalls).toHaveLength(1);
    expect(registry.instances).toHaveLength(1);

    // Start resumes the same source on a fresh socket; Stop returns again.
    fireEvent.click(screen.getByRole('button', { name: 'Start live tail' }));
    await waitFor(() => {
      expect(registry.instances).toHaveLength(2);
    });
    expect(screen.queryByText('Live tail stopped — 2 lines buffered.')).not.toBeInTheDocument();
    registry.last().emitOpen();
    await waitFor(() => {
      expect(screen.getByTestId('live-tail-status')).toHaveTextContent('Live');
    });
    fireEvent.click(await screen.findByRole('button', { name: 'Stop live tail' }));
    await waitFor(() => {
      expect(screen.getByTestId('live-tail-status')).toHaveTextContent('Stopped');
    });

    // A pick change while stopped clears the stopped panel with it.
    fireEvent.change(screen.getByLabelText('Tail source'), { target: { value: '' } });
    expect(
      await screen.findByText('Select a host and a source to follow its log live.'),
    ).toBeInTheDocument();
    expect(
      screen.queryByRole('region', { name: 'Live tail for app' }),
    ).not.toBeInTheDocument();
  });

  it('asks for the search submit when a host is picked in the form but not yet submitted', async () => {
    installStub();

    renderWithProviders(<LogsPage />);
    await screen.findByText(FIRST_ROW.message);
    await waitFor(() => {
      expect(screen.getByLabelText('Filter by host')).toBeEnabled();
    });

    // With no host chosen at all the card still names the missing host.
    expect(
      screen.getByText(
        'Choose a host in the search filters above — a log source belongs to one host.',
      ),
    ).toBeInTheDocument();
    expect(
      screen.getByText('Select a host in the search filters above first.'),
    ).toBeInTheDocument();
    expect(
      screen.getByText(
        'A log source belongs to one host, so the live tail needs a host chosen in the search filters above.',
      ),
    ).toBeInTheDocument();

    // A host picked in the Host select without pressing Search names the
    // search that loads its sources rather than claiming no host is chosen.
    fireEvent.change(screen.getByLabelText('Filter by host'), { target: { value: HOST_A } });

    expect(
      await screen.findByText("Choose Search above to load this host's log sources."),
    ).toBeInTheDocument();
    expect(
      screen.getByText("Choose Search above to load this host's log sources, then pick a source."),
    ).toBeInTheDocument();
    expect(
      screen.getByText(
        "A log source belongs to one host: choose Search above to load this host's sources.",
      ),
    ).toBeInTheDocument();
    expect(
      screen.queryByText('Select a host in the search filters above first.'),
    ).not.toBeInTheDocument();
    expect(
      screen.queryByText(
        'Choose a host in the search filters above — a log source belongs to one host.',
      ),
    ).not.toBeInTheDocument();
    expect(
      screen.queryByText(
        'A log source belongs to one host, so the live tail needs a host chosen in the search filters above.',
      ),
    ).not.toBeInTheDocument();
  });

  it.each([
    { count: 0, expected: 'Live tail stopped — 0 lines buffered.' },
    { count: 1, expected: 'Live tail stopped — 1 line buffered.' },
    { count: 3, expected: 'Live tail stopped — 3 lines buffered.' },
  ])('summarises a stopped tail with $count buffered lines', ({ count, expected }) => {
    expect(tailStoppedSummary(count)).toBe(expected);
  });

  it('refuses the tail for a viewer without minting a ticket', async () => {
    const registry = track(installWebSocketFake());
    const stub = installStub({}, VIEWER);

    renderWithProviders(<LogsPage />);
    await screen.findByText(FIRST_ROW.message);
    await waitFor(() => {
      expect(screen.getByLabelText('Filter by host')).toBeEnabled();
    });

    fireEvent.change(screen.getByLabelText('Filter by host'), { target: { value: HOST_A } });
    fireEvent.click(screen.getByRole('button', { name: 'Search' }));
    await waitFor(() => {
      expect(screen.getByLabelText('Tail source')).toBeEnabled();
    });
    fireEvent.change(screen.getByLabelText('Tail source'), { target: { value: '7' } });
    fireEvent.click(screen.getByRole('button', { name: 'Start live tail' }));

    // The panel's own role gate names the role it needs and opens nothing.
    expect(await screen.findByText('Requires the operator role')).toBeInTheDocument();
    expect(stub.callsFor('POST', '/api/v1/stream/tickets')).toHaveLength(0);
    expect(registry.instances).toHaveLength(0);
    expect(screen.getByRole('button', { name: 'Stop live tail' })).toBeInTheDocument();
  });
});
