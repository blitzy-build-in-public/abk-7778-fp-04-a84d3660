/**
 * Behavioural tests for the host detail Logs tab (`frontend/src/features/host/LogsTab.tsx`,
 * route `/hosts/:id/logs`; AAP 0.14.2 component tests for every screen that
 * performs an action, 0.7.5 "Host detail → Logs", 0.7.3 `GET /api/v1/logs` and
 * `WS /api/v1/logs/tail`, 0.4.5 on-demand search).
 *
 * The tab owns the host's source list, the pick, the submitted search (query,
 * level and frozen window) and the cursor paging, so what is pinned here is that
 * ownership as behaviour:
 *
 * 1. A route with no host id renders `No host selected.` and reads nothing; a
 *    failed source list states the server's own sentence with a Retry that
 *    re-reads the sources; an empty list explains why nothing is followed.
 * 2. A pick that no longer exists in a refetched list falls back to the first
 *    remaining source, and the stored-lines read follows it.
 * 3. Submitting the form sends `host_id`, `source_id`, the trimmed query and the
 *    page limit against the frozen last-hour window, and never polls: search is
 *    on demand (AAP 0.4.5).
 * 4. The Level and Window selects carry the fleet Logs page's own choices: a
 *    chosen level travels as `level=`, the unfiltered `all` is absent from the
 *    request entirely, and a window sends the `from`/`to` measured at submit
 *    (AAP 0.7.5 "filter by level, ... backfill a window").
 * 5. `Load older` hands the opaque `next_cursor` back verbatim on the next read
 *    and keeps the rows already read above the page it appends.
 * 6. Re-submitting the same first-page search refetches in place with the same
 *    parameters: the window is re-measured at submit, and at a fixed clock it is
 *    the one already on screen.
 * 7. Opening the tab starts no tail: no ticket is minted and no socket opened
 *    until the operator picks an enabled source and presses Start live tail.
 *    Stop ends the panel and keeps the pick; a host with no enabled source says
 *    there is nothing to tail while its stored lines stay searchable, and a
 *    viewer reads the gate's role reason and mints no ticket or socket.
 * 8. A failed later page shows its error beside the lines already on screen, and
 *    Retry re-reads the same cursor.
 * 9. An empty answer names the query, level and window it searched rather than
 *    the viewer's generic line, and offers Clear search when it was narrowed.
 *
 * Determinism (AAP 0.14.2): every case installs its own fetch stub from
 * `src/test/render.tsx` and renders through `renderWithProviders` inside a fresh
 * query cache at the route, so no cache, handler table, socket registry or
 * module-scoped store outlives it. The clock is Vitest's fake clock pinned to a
 * fixed instant, so every window is an exact asserted value rather than a
 * duration read from the wall clock, and nothing reaches the network.
 */
import { act, fireEvent, screen, within } from '@testing-library/react';
import { Link, Route, Routes } from 'react-router';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { QueryClient } from '@tanstack/react-query';

import type {
  AuthUser,
  HostDetailResponse,
  HostSummary,
  LogEntry,
  LogSearchResponse,
  LogSource,
  StreamTicket,
} from '../../api/types';
import { queryKeys } from '../../api/queries';
import { resetAuthForTests } from '../../hooks/useAuth';
import { resetStreamForTests } from '../../hooks/useStream';
import { createFetchStub, installWebSocketFake, renderWithProviders, seedSessionHint } from '../../test/render';
import type {
  FetchCall,
  FetchStub,
  FetchStubHandlers,
  StubResponse,
  WebSocketFakeRegistry,
} from '../../test/render';
import { LogsTab, zeroResultMessage } from './LogsTab';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** The host the tab belongs to: a ULID, as `hosts.id` carries them. */
const HOST_ID = '01J9Z0HOST0000000000000001';

/** The host's display name, which the stored lines' host column carries. */
const HOST_NAME = 'sim-a';

/**
 * The instant every case runs at: the window a search measures is an exact
 * value (`from`/`to`) rather than a duration read off the wall clock.
 */
const FIXED_NOW = Date.parse('2026-05-04T10:15:30.000Z');

/** The default last-hour window at `FIXED_NOW`, as `rangeToWindow` builds it. */
const HOUR_WINDOW = {
  from: '2026-05-04T09:15:30.000Z',
  to: '2026-05-04T10:15:30.000Z',
} as const;

/** The page size the tab requests: the largest page `GET /logs` serves (AAP 0.7.3). */
const PAGE_LIMIT = '500';

const HOST: HostSummary = {
  id: HOST_ID,
  name: HOST_NAME,
  status: 'up',
  last_report_at: '2026-05-04T10:15:00.000Z',
  report_interval_seconds: 30,
  clock_offset_ms: 0,
  agent_version: '1.0.0',
  open_alerts: 0,
  labels: {},
  token_last_four: null,
  token_created_at: null,
  token_revoked_at: null,
};

/** `GET /api/v1/hosts/:id` as the host the tab names answers it. */
const HOST_DETAIL: HostDetailResponse = {
  host: HOST,
  counts: { open_alerts: 0, services: 2, deployments: 1, log_sources: 2 },
  latest_metrics: {
    collected_at: '2026-05-04T10:15:00.000Z',
    cpu_percent: 12.5,
    mem_percent: 40.1,
    disk_percent: 55,
    net_recv_bps: 1024,
    net_sent_bps: 512,
  },
};

/** One enabled source and one disabled source: only an enabled one may be tailed. */
const SOURCE_APP: LogSource = {
  id: 7,
  name: 'app',
  path: '/var/log/app.log',
  allowed_root: '/var/log',
  enabled: true,
  last_seen_size: 4096,
};

const SOURCE_AUTH: LogSource = {
  id: 8,
  name: 'auth',
  path: '/var/log/auth.log',
  allowed_root: '/var/log',
  enabled: false,
  last_seen_size: null,
};

/**
 * A second enabled source: the tail picker can offer more than one, so a
 * source change while a stream runs is exercisable.
 */
const SOURCE_API: LogSource = {
  id: 9,
  name: 'api',
  path: '/var/log/api.log',
  allowed_root: '/var/log',
  enabled: true,
  last_seen_size: 2048,
};

/** The first page: newest first, as the API orders it (`ts DESC, id DESC`). */
const FIRST_ROW: LogEntry = {
  id: 9002,
  ts: '2026-05-04T10:15:30.000Z',
  host_id: HOST_ID,
  source: 'app',
  level: 'error',
  message: 'payment-gateway timeout on charge',
};

const SECOND_ROW: LogEntry = {
  id: 9001,
  ts: '2026-05-04T10:14:00.000Z',
  host_id: HOST_ID,
  source: 'app',
  level: 'info',
  message: 'payment-gateway retry accepted',
};

/** The second page, older than every row of the first. */
const THIRD_ROW: LogEntry = {
  id: 9000,
  ts: '2026-05-04T09:50:00.000Z',
  host_id: HOST_ID,
  source: 'app',
  level: 'warn',
  message: 'upstream connection reset',
};

const FOURTH_ROW: LogEntry = {
  id: 8999,
  ts: '2026-05-04T09:40:00.000Z',
  host_id: HOST_ID,
  source: 'app',
  level: 'info',
  message: 'worker started',
};

/**
 * An opaque `next_cursor` in the shape the API issues: the previous page's last
 * `(ts, id)` encoded, carrying characters a client must hand back untouched.
 */
const CURSOR_1 = 'MjAyNi0wNS0wNFQxMDoxNTozMC4wMDBafDkwMDI+ab==';

/** The one-use ticket the stubbed ticket endpoint hands back; never a real secret. */
const TAIL_TICKET: StreamTicket = {
  ticket: ['fvt', 'tail', 'FIXTURE', '4471'].join('_'),
  expires_at: '2026-05-04T10:16:30Z',
};

const OPERATOR: AuthUser = { id: 2, email: ['operator', 'fleetview.local'].join('@'), role: 'operator' };
const VIEWER: AuthUser = { id: 3, email: ['viewer', 'fleetview.local'].join('@'), role: 'viewer' };

/** Wording the cases assert, spelled as the operator reads it. */
const NO_HOST_MESSAGE = 'No host selected.';
const NO_SOURCES_MESSAGE =
  'No log sources are configured on this host. An administrator configures log paths; the agent follows nothing else.';
const TAIL_IDLE_MESSAGE =
  'Press Start live tail to follow the chosen source live; the tail does not backfill lines written earlier.';
const TAIL_NO_ENABLED_MESSAGE =
  'This host has no enabled log sources, so there is nothing to tail. Stored lines remain searchable.';
const TAIL_REASON_NO_SOURCE = 'Choose a source to tail.';
const TAIL_REASON_NO_ENABLED_SOURCES = 'This host has no enabled log sources.';
const SOURCES_CAPTION = 'Log sources';
const OPERATOR_REASON = 'Requires the operator role';

/** The server's own sentence for the failures the cases stage. */
const SOURCES_FAILURE = 'The log sources for this host could not be read.';
const LOAD_FAILURE = 'The older log page could not be read.';

/* ============================================================================
 * Doubles and helpers
 * ========================================================================== */

let registry: WebSocketFakeRegistry;

beforeEach(() => {
  // Both stores are module-scoped singletons, so neither may carry over from an
  // earlier case (AAP 0.14.2).
  resetAuthForTests();
  seedSessionHint();
  resetStreamForTests();
  // AAP 0.14.2: no wall clock. The fixed instant makes every window an exact
  // value, and the fake clock is advanced deterministically by `settle()`.
  vi.useFakeTimers();
  vi.setSystemTime(FIXED_NOW);
  // The live tail panel opens a socket for an enabled source behind its role
  // gate; the hand-written fake keeps that off the network.
  registry = installWebSocketFake();
});

afterEach(() => {
  registry.uninstall();
  vi.useRealTimers();
  resetStreamForTests();
  resetAuthForTests();
});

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

/** The uniform error envelope the API sends on a non-2xx response (AAP 0.7.3). */
function errorEnvelope(code: string, message: string): object {
  return { error: { code, message, details: {} } };
}

/** A `GET /logs` answer carrying one page and its successor cursor. */
function pageResponse(items: readonly LogEntry[], nextCursor: string | null): StubResponse {
  const body: LogSearchResponse = { items: [...items], next_cursor: nextCursor };
  return { body };
}

/**
 * Answers the session bootstrap the live tail's `RoleGate` reads: the refresh
 * call then `GET /auth/me`, so the gate resolves to the given user.
 */
function sessionHandlers(user: AuthUser): FetchStubHandlers {
  return {
    'POST /api/v1/auth/refresh': () => ({
      body: { access_token: ['test', 'access', 'token'].join('-'), expires_in: 900 },
    }),
    'GET /api/v1/auth/me': () => ({ body: user }),
  };
}

/** Installs the host, source, search, ticket and session handlers plus the case's own. */
function installStub(extra: FetchStubHandlers = {}, user: AuthUser = OPERATOR): FetchStub {
  const stub = createFetchStub({
    'GET /api/v1/hosts/:id': () => ({ body: HOST_DETAIL }),
    'GET /api/v1/hosts/:id/log-sources': () => ({ body: [SOURCE_APP, SOURCE_AUTH] }),
    'GET /api/v1/logs': () => pageResponse([FIRST_ROW], null),
    'POST /api/v1/stream/tickets': () => ({ body: TAIL_TICKET }),
    ...sessionHandlers(user),
    ...extra,
  });
  stub.install();
  return stub;
}

/** Installs the stub and renders the tab at its route (`/hosts/:id/logs`). */
function mountTab(
  extra: FetchStubHandlers = {},
  user: AuthUser = OPERATOR,
): { stub: FetchStub; queryClient: QueryClient } {
  const stub = installStub(extra, user);
  const rendered = renderWithProviders(
    <Routes>
      <Route path="/hosts/:id/logs" element={<LogsTab />} />
    </Routes>,
    { route: `/hosts/${HOST_ID}/logs` },
  );
  return { stub, queryClient: rendered.queryClient };
}

/** Every `GET /api/v1/logs` request the tab made, oldest first, parsed. */
function logRequests(stub: FetchStub): URLSearchParams[] {
  return stub
    .callsFor('GET', '/api/v1/logs')
    .map((call: FetchCall) => new URL(call.url).searchParams);
}

/** The newest `GET /api/v1/logs` request, throwing when the tab made none. */
function latestSearch(stub: FetchStub): URLSearchParams {
  const requests = logRequests(stub);
  const latest = requests[requests.length - 1];
  if (latest === undefined) {
    throw new Error('the tab made no GET /api/v1/logs request');
  }
  return latest;
}

/** Whether a ticket request asked for the log-tail surface rather than the dashboard stream. */
function isLogTailTicket(call: FetchCall): boolean {
  const body = call.body;
  return typeof body === 'object' && body !== null && 'resource' in body && body.resource === 'logs';
}

/**
 * The ticket requests the live tail panel minted. A signed-in session also
 * mints the dashboard stream's own ticket, so the two are told apart by the
 * resource each asked for (AAP 0.7.3).
 */
function tailTickets(stub: FetchStub): FetchCall[] {
  return stub.callsFor('POST', '/api/v1/stream/tickets').filter(isLogTailTicket);
}

/** The sockets the tab's tail panel opened, apart from the dashboard stream's. */
function tailSockets(): string[] {
  return registry.instances
    .map((instance) => instance.url)
    .filter((url) => url.includes('/api/v1/logs/tail'));
}

/**
 * Pins the fake clock back to `FIXED_NOW` before a submit: a submit measures its
 * window from the instant it runs, and `settle()` moves the clock one
 * millisecond per pass, so the fixed instant is re-asserted where it matters.
 */
function pinClock(): void {
  vi.setSystemTime(FIXED_NOW);
}

/** The sources table's row for `name`: the row click picks that source. */
function sourceRow(table: HTMLElement, name: string): HTMLElement {
  const row = within(table)
    .getAllByRole('row')
    .find((candidate) => candidate.textContent?.includes(name) === true);
  if (row === undefined) {
    throw new Error(`no log-sources row names ${name}`);
  }
  return row;
}

/** The text of every stored/tail line the viewer rendered, in DOM order. */
function renderedLines(): string[] {
  return screen.getAllByTestId('log-viewer-line').map((line) => line.textContent ?? '');
}

/* ============================================================================
 * The route, the source list and the pick
 * ========================================================================== */

describe('LogsTab: the route and the source list', () => {
  it('renders the no-host state and reads nothing when the route carries no id', () => {
    const stub = installStub();

    renderWithProviders(<LogsTab />);

    expect(screen.getByRole('alert')).toHaveTextContent(NO_HOST_MESSAGE);
    expect(stub.calls).toHaveLength(0);
  });

  it('states the server message when the sources read fails and re-reads them on Retry', async () => {
    let reads = 0;
    const { stub } = mountTab({
      'GET /api/v1/hosts/:id/log-sources': () => {
        reads += 1;
        return reads === 1
          ? { status: 503, body: errorEnvelope('sources_unavailable', SOURCES_FAILURE) }
          : { body: [SOURCE_APP, SOURCE_AUTH] };
      },
    });

    await waitUntil(() => {
      expect(screen.getByRole('alert')).toHaveTextContent(SOURCES_FAILURE);
    });
    expect(screen.queryByRole('table')).toBeNull();
    expect(stub.callsFor('GET', '/api/v1/logs')).toHaveLength(0);

    fireEvent.click(screen.getByRole('button', { name: 'Retry' }));

    await waitUntil(() => {
      expect(stub.callsFor('GET', '/api/v1/hosts/:id/log-sources')).toHaveLength(2);
      expect(screen.getByRole('table', { name: SOURCES_CAPTION })).toBeInTheDocument();
    });
    await waitUntil(() => {
      expect(logRequests(stub)).toHaveLength(1);
    });
    expect(latestSearch(stub).get('source_id')).toBe(String(SOURCE_APP.id));
  });

  it('explains an empty source list and searches nothing', async () => {
    const { stub } = mountTab({
      'GET /api/v1/hosts/:id/log-sources': () => ({ body: [] }),
    });

    await waitUntil(() => {
      expect(screen.getByText(NO_SOURCES_MESSAGE)).toBeInTheDocument();
    });
    expect(screen.queryByRole('table')).toBeNull();
    expect(stub.callsFor('GET', '/api/v1/logs')).toHaveLength(0);
    // No source means nothing to tail, so no log-tail ticket is minted either.
    expect(tailTickets(stub)).toHaveLength(0);
  });

  it('falls back to the first remaining source when the chosen one disappears from a refetched list', async () => {
    let lists = 0;
    const { stub, queryClient } = mountTab({
      'GET /api/v1/hosts/:id/log-sources': () => {
        lists += 1;
        return { body: lists === 1 ? [SOURCE_APP, SOURCE_AUTH] : [SOURCE_APP] };
      },
    });

    await waitUntil(() => {
      expect(logRequests(stub)).toHaveLength(1);
    });
    expect(latestSearch(stub).get('source_id')).toBe(String(SOURCE_APP.id));

    // Pick the second source: the stored-lines card and the read follow it.
    const table = screen.getByRole('table', { name: SOURCES_CAPTION });
    fireEvent.click(sourceRow(table, SOURCE_AUTH.name));
    await waitUntil(() => {
      expect(logRequests(stub)).toHaveLength(2);
      expect(latestSearch(stub).get('source_id')).toBe(String(SOURCE_AUTH.id));
    });
    expect(
      screen.getByRole('heading', { level: 2, name: `Stored lines — ${SOURCE_AUTH.name}` }),
    ).toBeInTheDocument();

    // The chosen source disappears from a refetched list: the first remaining one
    // takes over, and the search reads its lines rather than the removed id.
    void queryClient.invalidateQueries({ queryKey: queryKeys.hostLogSources(HOST_ID) });
    await waitUntil(() => {
      expect(logRequests(stub).length).toBeGreaterThanOrEqual(3);
      expect(latestSearch(stub).get('source_id')).toBe(String(SOURCE_APP.id));
    });
    expect(
      screen.getByRole('heading', { level: 2, name: `Stored lines — ${SOURCE_APP.name}` }),
    ).toBeInTheDocument();
  });
});

/* ============================================================================
 * On-demand search and its controls (AAP 0.4.5, 0.7.3, 0.7.5)
 * ========================================================================== */

describe('LogsTab: the stored-lines search', () => {
  it('sends host_id, source_id, the trimmed query and the page limit, and never polls', async () => {
    const { stub } = mountTab();
    await waitUntil(() => {
      expect(logRequests(stub)).toHaveLength(1);
    });

    // The first read is the first source with no query, level or cursor.
    const initial = latestSearch(stub);
    expect(initial.get('host_id')).toBe(HOST_ID);
    expect(initial.get('source_id')).toBe(String(SOURCE_APP.id));
    expect(initial.get('limit')).toBe(PAGE_LIMIT);
    expect(initial.get('from')).toBe(HOUR_WINDOW.from);
    expect(initial.get('to')).toBe(HOUR_WINDOW.to);
    expect(initial.has('q')).toBe(false);
    expect(initial.has('level')).toBe(false);
    expect(initial.has('cursor')).toBe(false);

    fireEvent.change(screen.getByLabelText('Search stored lines'), {
      target: { value: '  payment-gateway  ' },
    });
    fireEvent.click(screen.getByRole('button', { name: 'Search' }));

    await waitUntil(() => {
      expect(logRequests(stub)).toHaveLength(2);
    });
    const submitted = latestSearch(stub);
    expect(submitted.get('host_id')).toBe(HOST_ID);
    expect(submitted.get('source_id')).toBe(String(SOURCE_APP.id));
    expect(submitted.get('q')).toBe('payment-gateway');
    expect(submitted.get('limit')).toBe(PAGE_LIMIT);
    expect(submitted.has('level')).toBe(false);
    expect(submitted.has('cursor')).toBe(false);

    // On demand only (AAP 0.4.5): nothing is re-issued on a cadence. Advance the
    // clock well past the 30 s report interval and the 15 s host poll.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(90_000);
    });
    expect(logRequests(stub)).toHaveLength(2);
  });

  it("offers the fleet Logs page's level and window choices on labelled selects", async () => {
    const { stub } = mountTab();
    await waitUntil(() => {
      expect(logRequests(stub)).toHaveLength(1);
    });

    const level = screen.getByLabelText('Level');
    const windowSelect = screen.getByLabelText('Window');
    expect(level).toHaveValue('all');
    expect(windowSelect).toHaveValue('1h');
    expect(
      Array.from((level as HTMLSelectElement).options).map((option) => option.value),
    ).toEqual(['all', 'debug', 'info', 'warn', 'error']);
    expect(
      Array.from((windowSelect as HTMLSelectElement).options).map((option) => option.value),
    ).toEqual(['1h', '6h', '24h', '7d', '30d']);
  });

  it('wires the search input to the class its placeholder tone is styled by', async () => {
    mountTab();

    await waitUntil(() => {
      // `LogsTab.css` paints the placeholder from the tokens.css muted tone on
      // this class: an inline style cannot reach a pseudo-element (AAP 0.6.3).
      expect(screen.getByLabelText('Search stored lines')).toHaveClass('fv-logs-search-input');
    });
  });

  it.each([
    {
      name: 'sends the chosen level and the 24-hour window measured at submit',
      level: 'error',
      range: '24h',
      expectedLevel: 'error',
      from: '2026-05-03T10:15:30.000Z',
    },
    {
      name: 'omits the level for All levels and sends the 6-hour window',
      level: 'all',
      range: '6h',
      expectedLevel: null,
      from: '2026-05-04T04:15:30.000Z',
    },
  ])('$name', async ({ level, range, expectedLevel, from }) => {
    const { stub } = mountTab();
    await waitUntil(() => {
      expect(logRequests(stub)).toHaveLength(1);
    });

    fireEvent.change(screen.getByLabelText('Level'), { target: { value: level } });
    fireEvent.change(screen.getByLabelText('Window'), { target: { value: range } });
    // Draft controls change nothing until the form is submitted.
    expect(logRequests(stub)).toHaveLength(1);

    pinClock();
    fireEvent.click(screen.getByRole('button', { name: 'Search' }));

    await waitUntil(() => {
      expect(logRequests(stub)).toHaveLength(2);
    });
    const params = latestSearch(stub);
    expect(params.get('source_id')).toBe(String(SOURCE_APP.id));
    expect(params.has('level')).toBe(expectedLevel !== null);
    expect(params.get('level')).toBe(expectedLevel);
    expect(params.get('from')).toBe(from);
    expect(params.get('to')).toBe(HOUR_WINDOW.to);
  });

  it('refetches in place with the same parameters when the same first-page search is submitted again', async () => {
    const { stub } = mountTab();
    await waitUntil(() => {
      expect(logRequests(stub)).toHaveLength(1);
    });

    pinClock();
    fireEvent.click(screen.getByRole('button', { name: 'Search' }));

    await waitUntil(() => {
      expect(logRequests(stub)).toHaveLength(2);
    });
    const requests = logRequests(stub);
    // Same window, same level, same query: the query key did not move, so the
    // second read is the explicit refresh of the page already on screen.
    expect(requests[1]?.toString()).toBe(requests[0]?.toString());
  });

  it('names the query and window in an empty result and clears the search from there', async () => {
    let reads = 0;
    const { stub } = mountTab({
      'GET /api/v1/logs': () => {
        reads += 1;
        return reads === 2 ? pageResponse([], null) : pageResponse([FIRST_ROW], null);
      },
    });
    await waitUntil(() => {
      expect(renderedLines()).toHaveLength(1);
    });

    fireEvent.change(screen.getByLabelText('Search stored lines'), {
      target: { value: 'zzz-no-such-phrase' },
    });
    pinClock();
    fireEvent.click(screen.getByRole('button', { name: 'Search' }));

    const tailored = 'No stored lines match "zzz-no-such-phrase" in the last hour for app.';
    await waitUntil(() => {
      expect(screen.getByText(tailored)).toBeInTheDocument();
    });
    // The viewer's generic copy is replaced rather than stacked under it, and
    // the panel keeps the viewer's heading.
    expect(screen.queryByText('No lines yet')).toBeNull();
    expect(screen.queryByTestId('log-viewer')).toBeNull();
    expect(screen.getByRole('heading', { level: 2, name: 'Log output' })).toBeInTheDocument();
    expect(screen.getByTestId('logs-result-count')).toHaveTextContent('0 lines');

    pinClock();
    fireEvent.click(screen.getByRole('button', { name: 'Clear search' }));

    await waitUntil(() => {
      expect(logRequests(stub)).toHaveLength(3);
    });
    const cleared = latestSearch(stub);
    expect(cleared.get('host_id')).toBe(HOST_ID);
    expect(cleared.get('source_id')).toBe(String(SOURCE_APP.id));
    // The clear reads the unfiltered last hour again: no q, no level, no cursor.
    expect(cleared.has('q')).toBe(false);
    expect(cleared.has('level')).toBe(false);
    expect(cleared.has('cursor')).toBe(false);
    expect(cleared.get('from')).toBe(HOUR_WINDOW.from);
    expect(cleared.get('to')).toBe(HOUR_WINDOW.to);

    await waitUntil(() => {
      expect(renderedLines()).toHaveLength(1);
    });
    expect(screen.queryByText(tailored)).toBeNull();
    // The draft controls return to the unfiltered defaults with the request.
    expect(screen.getByLabelText('Search stored lines')).toHaveValue('');
    expect(screen.getByLabelText('Level')).toHaveValue('all');
    expect(screen.getByLabelText('Window')).toHaveValue('1h');
  });

  it('names the source and window when an unfiltered search returns nothing, with no clear action', async () => {
    const { stub } = mountTab({
      'GET /api/v1/logs': () => pageResponse([], null),
    });

    await waitUntil(() => {
      expect(screen.getByText('No stored lines for app in the last hour.')).toBeInTheDocument();
    });
    expect(screen.queryByText('No lines yet')).toBeNull();
    expect(screen.getByRole('heading', { level: 2, name: 'Log output' })).toBeInTheDocument();
    expect(screen.getByTestId('logs-result-count')).toHaveTextContent('0 lines');
    expect(screen.queryByRole('button', { name: 'Clear search' })).toBeNull();
    expect(logRequests(stub)).toHaveLength(1);
  });
});

/* ============================================================================
 * The empty-result sentence (AAP 0.7.5, 0.14.2)
 * ========================================================================== */

describe('zeroResultMessage', () => {
  it.each([
    {
      name: 'names the query, the level and the window when both filters are set',
      source: SOURCE_APP.name,
      query: 'zzz',
      level: 'error' as const,
      range: '1h' as const,
      expected: 'No stored lines match "zzz" at error level in the last hour for app.',
    },
    {
      name: 'omits the level for the unfiltered level in a longer window',
      source: SOURCE_APP.name,
      query: 'zzz',
      level: 'all' as const,
      range: '6h' as const,
      expected: 'No stored lines match "zzz" in the last 6 hours for app.',
    },
    {
      name: 'uses the level option label and singular-free wording without a query',
      source: SOURCE_APP.name,
      query: '',
      level: 'warn' as const,
      range: '24h' as const,
      expected: 'No stored lines at warning level in the last 24 hours for app.',
    },
    {
      name: 'names the source and window alone when nothing narrows the search',
      source: SOURCE_APP.name,
      query: '',
      level: 'all' as const,
      range: '30d' as const,
      expected: 'No stored lines for app in the last 30 days.',
    },
    {
      name: 'trims the query and falls back to a plain source name when it is blank',
      source: '   ',
      query: '  payment-gateway  ',
      level: 'all' as const,
      range: '7d' as const,
      expected: 'No stored lines match "payment-gateway" in the last 7 days for this source.',
    },
  ])('$name', ({ source, query, level, range, expected }) => {
    expect(zeroResultMessage(source, query, level, range)).toBe(expected);
  });
});

/* ============================================================================
 * Cursor paging (AAP 0.7.2, 0.7.3)
 * ========================================================================== */

describe('LogsTab: cursor paging', () => {
  it('sends next_cursor verbatim and keeps the rows already read above the appended page', async () => {
    let pages = 0;
    const { stub } = mountTab({
      'GET /api/v1/logs': () => {
        pages += 1;
        return pages === 1
          ? pageResponse([FIRST_ROW, SECOND_ROW], CURSOR_1)
          : pageResponse([THIRD_ROW, FOURTH_ROW], null);
      },
    });

    await waitUntil(() => {
      expect(renderedLines()).toHaveLength(2);
    });
    expect(screen.getByTestId('logs-result-count')).toHaveTextContent('2 lines');

    fireEvent.click(screen.getByRole('button', { name: 'Load older' }));

    await waitUntil(() => {
      expect(logRequests(stub)).toHaveLength(2);
    });
    const params = latestSearch(stub);
    // The cursor is opaque and handed back byte for byte (AAP 0.7.2, 0.7.3).
    expect(params.get('cursor')).toBe(CURSOR_1);
    expect(params.get('host_id')).toBe(HOST_ID);
    expect(params.get('source_id')).toBe(String(SOURCE_APP.id));
    expect(params.get('from')).toBe(HOUR_WINDOW.from);
    expect(params.get('to')).toBe(HOUR_WINDOW.to);

    await waitUntil(() => {
      expect(renderedLines()).toHaveLength(4);
    });
    const lines = renderedLines();
    expect(lines[0]).toContain(FIRST_ROW.message);
    expect(lines[1]).toContain(SECOND_ROW.message);
    expect(lines[2]).toContain(THIRD_ROW.message);
    expect(lines[3]).toContain(FOURTH_ROW.message);
    expect(screen.getByTestId('logs-result-count')).toHaveTextContent('4 lines');
    // The last page carries no successor, so the pager retires.
    expect(screen.queryByRole('button', { name: 'Load older' })).toBeNull();
  });

  it('keeps the lines already on screen when a later page fails, and Retry re-reads the same cursor', async () => {
    let reads = 0;
    const { stub } = mountTab({
      'GET /api/v1/logs': () => {
        reads += 1;
        return reads === 1
          ? pageResponse([FIRST_ROW], CURSOR_1)
          : { status: 503, body: errorEnvelope('logs_unavailable', LOAD_FAILURE) };
      },
    });

    await waitUntil(() => {
      expect(renderedLines()).toHaveLength(1);
    });

    fireEvent.click(screen.getByRole('button', { name: 'Load older' }));

    await waitUntil(() => {
      expect(screen.getByRole('alert')).toHaveTextContent(LOAD_FAILURE);
    });
    // The error is shown beside the lines already read, never instead of them.
    expect(screen.getByText(FIRST_ROW.message)).toBeInTheDocument();
    expect(renderedLines()).toHaveLength(1);
    expect(screen.getByTestId('logs-result-count')).toHaveTextContent('1 line');

    fireEvent.click(screen.getByRole('button', { name: 'Retry' }));

    await waitUntil(() => {
      expect(logRequests(stub)).toHaveLength(3);
    });
    expect(latestSearch(stub).get('cursor')).toBe(CURSOR_1);
  });
});

/* ============================================================================
 * The live tail: the source's enabled state and the role gate
 * ========================================================================== */

describe('LogsTab: the live tail', () => {
  it('starts no stream on open, tails the picked source only on Start and stops on Stop', async () => {
    const { stub } = mountTab();

    await waitUntil(() => {
      expect(screen.getByLabelText('Tail source')).toBeEnabled();
    });
    // Opening the tab starts nothing: no ticket, no socket, no panel.
    expect(tailTickets(stub)).toHaveLength(0);
    expect(tailSockets()).toHaveLength(0);
    expect(screen.queryByRole('region', { name: `Live tail for ${SOURCE_APP.name}` })).toBeNull();
    expect(screen.getByText(TAIL_IDLE_MESSAGE)).toBeInTheDocument();

    // Only the enabled source is offered: the disabled `auth` cannot be tailed.
    const picker = screen.getByLabelText('Tail source');
    expect(
      Array.from((picker as HTMLSelectElement).options).map((option) => option.textContent),
    ).toEqual(['No source selected', SOURCE_APP.name]);
    expect(picker).toHaveValue('');
    // Start names why it is unavailable until a source is picked.
    expect(screen.getByRole('button', { name: 'Start live tail' })).toBeDisabled();
    expect(screen.getByText(TAIL_REASON_NO_SOURCE)).toBeInTheDocument();

    fireEvent.change(picker, { target: { value: String(SOURCE_APP.id) } });
    expect(screen.getByRole('button', { name: 'Start live tail' })).toBeEnabled();
    expect(screen.queryByText(TAIL_REASON_NO_SOURCE)).toBeNull();
    fireEvent.click(screen.getByRole('button', { name: 'Start live tail' }));

    await waitUntil(() => {
      expect(
        screen.getByRole('region', { name: `Live tail for ${SOURCE_APP.name}` }),
      ).toBeInTheDocument();
    });
    // An operator's tail panel mints its single-use ticket and opens its socket.
    const tickets = tailTickets(stub);
    expect(tickets).toHaveLength(1);
    expect(tickets[0]?.body).toEqual({
      resource: 'logs',
      params: { host_id: HOST_ID, source_id: SOURCE_APP.id },
    });
    // The socket opens once the ticket promise resolves.
    await waitUntil(() => {
      expect(tailSockets()).toHaveLength(1);
    });

    // A running tail is stopped from the card's actions slot.
    fireEvent.click(screen.getByRole('button', { name: 'Stop live tail' }));

    await waitUntil(() => {
      expect(
        screen.queryByRole('region', { name: `Live tail for ${SOURCE_APP.name}` }),
      ).toBeNull();
    });
    expect(screen.queryByRole('button', { name: 'Stop live tail' })).toBeNull();
    expect(screen.getByText(TAIL_IDLE_MESSAGE)).toBeInTheDocument();
    // The pick stays chosen so Start can resume it, and stopping minted nothing.
    expect(screen.getByLabelText('Tail source')).toHaveValue(String(SOURCE_APP.id));
    expect(screen.getByRole('button', { name: 'Start live tail' })).toBeEnabled();
    expect(tailTickets(stub)).toHaveLength(1);
  });

  it('says a host with no enabled source has nothing to tail and mints no ticket', async () => {
    const { stub } = mountTab({
      'GET /api/v1/hosts/:id/log-sources': () => ({ body: [SOURCE_AUTH] }),
    });

    await waitUntil(() => {
      expect(screen.getByText(TAIL_NO_ENABLED_MESSAGE)).toBeInTheDocument();
    });
    const picker = screen.getByLabelText('Tail source');
    expect(picker).toBeDisabled();
    expect(
      Array.from((picker as HTMLSelectElement).options).map((option) => option.textContent),
    ).toEqual(['No source selected']);
    expect(screen.getByRole('button', { name: 'Start live tail' })).toBeDisabled();
    expect(screen.getByText(TAIL_REASON_NO_ENABLED_SOURCES)).toBeInTheDocument();
    expect(tailTickets(stub)).toHaveLength(0);
    expect(tailSockets()).toHaveLength(0);
    expect(screen.queryByRole('region', { name: `Live tail for ${SOURCE_AUTH.name}` })).toBeNull();
    // The disabled source's stored lines stay searchable.
    await waitUntil(() => {
      expect(latestSearch(stub).get('source_id')).toBe(String(SOURCE_AUTH.id));
    });
  });

  it('offers every enabled source, remounts the stream on a picker change, and leaves the pick to the sources table alone', async () => {
    const { stub } = mountTab({
      'GET /api/v1/hosts/:id/log-sources': () => ({ body: [SOURCE_APP, SOURCE_API, SOURCE_AUTH] }),
    });
    await waitUntil(() => {
      expect(screen.getByLabelText('Tail source')).toBeEnabled();
    });

    fireEvent.change(screen.getByLabelText('Tail source'), {
      target: { value: String(SOURCE_APP.id) },
    });
    fireEvent.click(screen.getByRole('button', { name: 'Start live tail' }));
    await waitUntil(() => {
      expect(
        screen.getByRole('region', { name: `Live tail for ${SOURCE_APP.name}` }),
      ).toBeInTheDocument();
    });

    // Clicking a Log sources row picks the stored-lines source only: the tail
    // keeps following what its own picker names (AAP 0.7.5 "follow a source").
    const table = screen.getByRole('table', { name: SOURCES_CAPTION });
    fireEvent.click(sourceRow(table, SOURCE_API.name));
    await waitUntil(() => {
      expect(latestSearch(stub).get('source_id')).toBe(String(SOURCE_API.id));
    });
    expect(screen.getByLabelText('Tail source')).toHaveValue(String(SOURCE_APP.id));
    expect(
      screen.getByRole('region', { name: `Live tail for ${SOURCE_APP.name}` }),
    ).toBeInTheDocument();

    // Choosing another enabled source while a stream runs remounts the panel on
    // it, so the new source never shows the previous one's buffer.
    fireEvent.change(screen.getByLabelText('Tail source'), {
      target: { value: String(SOURCE_API.id) },
    });
    await waitUntil(() => {
      expect(
        screen.getByRole('region', { name: `Live tail for ${SOURCE_API.name}` }),
      ).toBeInTheDocument();
    });
    await waitUntil(() => {
      const tickets = tailTickets(stub);
      expect(tickets).toHaveLength(2);
      expect(tickets[1]?.body).toEqual({
        resource: 'logs',
        params: { host_id: HOST_ID, source_id: SOURCE_API.id },
      });
    });

    // Picking the empty option ends the stream, as Stop does.
    fireEvent.change(screen.getByLabelText('Tail source'), { target: { value: '' } });
    await waitUntil(() => {
      expect(
        screen.queryByRole('region', { name: `Live tail for ${SOURCE_API.name}` }),
      ).toBeNull();
    });
    expect(screen.getByText(TAIL_IDLE_MESSAGE)).toBeInTheDocument();
  });

  it('ends a running tail when the route moves to another host and starts nothing when it returns', async () => {
    // A source belongs to exactly one host, so a change of host ends the stream
    // and drops the pick: navigating away and back never resurrects the tail a
    // fresh Start was not pressed for (plan 0.7.5).
    const otherHostId = '01J9Z0HOST0000000000000002';
    const stub = installStub();
    renderWithProviders(
      <>
        <Link to={`/hosts/${otherHostId}/logs`}>go to the other host</Link>
        <Link to={`/hosts/${HOST_ID}/logs`}>go back</Link>
        <Routes>
          <Route path="/hosts/:id/logs" element={<LogsTab />} />
        </Routes>
      </>,
      { route: `/hosts/${HOST_ID}/logs` },
    );

    await waitUntil(() => {
      expect(screen.getByLabelText('Tail source')).toBeEnabled();
    });
    fireEvent.change(screen.getByLabelText('Tail source'), {
      target: { value: String(SOURCE_APP.id) },
    });
    fireEvent.click(screen.getByRole('button', { name: 'Start live tail' }));
    await waitUntil(() => {
      expect(
        screen.getByRole('region', { name: `Live tail for ${SOURCE_APP.name}` }),
      ).toBeInTheDocument();
    });
    expect(tailTickets(stub)).toHaveLength(1);

    fireEvent.click(screen.getByText('go to the other host'));
    await waitUntil(() => {
      expect(
        screen.queryByRole('region', { name: `Live tail for ${SOURCE_APP.name}` }),
      ).toBeNull();
      expect(screen.getByLabelText('Tail source')).toHaveValue('');
    });

    fireEvent.click(screen.getByText('go back'));
    await waitUntil(() => {
      expect(screen.getByLabelText('Tail source')).toHaveValue('');
    });
    expect(
      screen.queryByRole('region', { name: `Live tail for ${SOURCE_APP.name}` }),
    ).toBeNull();
    expect(tailTickets(stub)).toHaveLength(1);
  });

  it('names the role the tail requires for a viewer and opens no ticket or socket', async () => {
    const { stub } = mountTab({}, VIEWER);

    await waitUntil(() => {
      expect(screen.getByText(OPERATOR_REASON)).toBeInTheDocument();
    });
    expect(screen.queryByRole('region', { name: `Live tail for ${SOURCE_APP.name}` })).toBeNull();
    expect(tailTickets(stub)).toHaveLength(0);
    expect(tailSockets()).toHaveLength(0);
    // A viewer still reads the sources and the stored lines.
    expect(logRequests(stub)).toHaveLength(1);
  });
});
