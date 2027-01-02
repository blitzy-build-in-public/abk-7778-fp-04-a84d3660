/**
 * Behavioural tests for the host-detail services tab (`ServicesTab.tsx`) —
 * the failure state that must stay on screen across the 30-second poll
 * (AAP 0.4.5, 0.7.5, 0.14.1), and the on-demand probe action the plan lists
 * among the Services screen's actions (AAP 0.7.5, 0.4.3 `probe.run`).
 *
 * The tab reads `GET /api/v1/services?host_id=` on the 30 s cadence the plan
 * pairs with the pushed `host:<id>` invalidation. A failed read that holds no
 * rows kept its error sentence only until the next poll: query-core clears
 * `error` and reports `status: 'pending'` while it fetches a query that holds no
 * `data` (`fetchState`), so the card fell back to the loading table for the
 * length of the request. The first case holds the poll's answer open and
 * asserts the error state survives the whole request, with no loading table and
 * no loading marker on screen, then recovers to the rows when the poll answers.
 *
 * The Unit / process cell names the process the API reports for a service on a
 * systemd-less host (`service.process`, AAP 0.10.2 row 5): redis shows
 * `redis-server` rather than its display name, and a service the host resolved
 * no process for falls back to `display_name`.
 *
 * The Last check timestamp is held to one line in the wide layout (vis-F16,
 * vis-F63) and the table drops to its compact three-column set below the
 * measured region width, carrying the unit/process and listening ports in the
 * Service cell so the health badge stays visible at 375 (vis-F86).
 *
 * Selecting a row (vis-F15) marks it `aria-selected="true"` with the selection
 * fill, marks the other rows `aria-selected="false"`, keeps the caption suffix
 * and mounts that service's health history, on a pointer click and on Enter.
 *
 * The probe sits behind `<RoleGate required="operator">` and posts to
 * `POST /api/v1/hosts/{id}/probe` with no body. The cases below assert that an
 * operator's press issues exactly one such request, that its per-check answer
 * is rendered (and an empty answer said in words), that a failed probe shows
 * the server's own sentence as an alert without displacing the services table,
 * that a successful probe refreshes the services read, and that a viewer reads
 * the role reason instead of a control and issues no request — the component
 * coverage AAP 0.14.2 requires of a screen that performs an action.
 *
 * Determinism (AAP 0.14.2): each case installs its own fetch stub through
 * `test/render.tsx` and renders through `renderWithProviders` inside a fresh
 * query cache under a route supplying the host id, so no cache, handler table
 * or route entry outlives it; the auth and stream stores are reset around every
 * case, and the clock is Vitest's fake clock rather than the wall clock.
 */
import { act, fireEvent, screen, within } from '@testing-library/react';
import { Route, Routes } from 'react-router';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import type {
  AuthUser,
  ProbeResponse,
  ServiceProbeResult,
  ServiceWithStatus,
} from '../../api/types';
import { resetAuthForTests } from '../../hooks/useAuth';
import { resetStreamForTests } from '../../hooks/useStream';
import { createFetchStub, renderWithProviders, seedSessionHint } from '../../test/render';
import type { FetchStub, FetchStubHandlers, StubResponse } from '../../test/render';
import { colors } from '../../theme';
import { ServicesTab } from './ServicesTab';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** The host the services belong to: a ULID, as `hosts.id` is. */
const HOST_ID = '01J9Z0HOST0000000000000001';

/** The path the services endpoint answers on (AAP 0.7.3). */
const SERVICES_PATH = '/api/v1/services';

/** The probe endpoint for the fixture host: operator+, no request body. */
const PROBE_PATH = `/api/v1/hosts/${HOST_ID}/probe`;

/** The labels the probe control and its answer carry (AAP 0.7.5). */
const PROBE_RUN_LABEL = 'Run probe';
const PROBE_RESULTS_REGION = 'Probe results';

/** The sentence a probe with no configured checks answers with. */
const PROBE_EMPTY_MESSAGE = 'The host answered the probe with no configured checks.';

/** The server's own sentence for the failed probe one case stages. */
const PROBE_FAILURE = 'The host did not answer the probe within the timeout.';

/**
 * The 30-second services poll cadence `useServices` carries (AAP 0.4.5). It is
 * the hook's own constant in `api/queries.ts`; the case advances the fake clock
 * by exactly this interval so the cadence is asserted, not changed.
 */
const SERVICES_POLL_MS = 30_000;

/** The uniform error envelope the API sends on a non-2xx response (AAP 0.7.3). */
function errorEnvelope(code: string, message: string): object {
  return { error: { code, message, details: {} } };
}

/** The server's own sentence for the failed read this case stages. */
const SERVICES_FAILURE = 'The service inventory for this host could not be read.';

/** The default loading sentence of a `StateMessage kind="loading"` (Table's own). */
const LOADING_MESSAGE = 'Loading…';

/** One discovered service, as `GET /api/v1/services` reports it. */
function serviceRow(
  id: number,
  signature: string,
  displayName: string,
  status: ServiceWithStatus['status'],
  process: string | null,
  ports: readonly number[] = [80],
): ServiceWithStatus {
  return {
    service: {
      id,
      signature,
      display_name: displayName,
      // Every simulated host reports no systemd unit (AAP 0.4.3, 0.10.1).
      unit: null,
      // The process discovery resolved for the service, or null when the host
      // named none (AAP 0.10.2 row 5).
      process,
      first_seen_at: '2026-05-04T09:00:00.000Z',
      last_seen_at: '2026-05-04T10:15:00.000Z',
      status,
      ports: [...ports],
    },
    status,
    last_check: '2026-05-04T10:15:00.000Z',
  };
}

/** The two services the held poll answers with. */
const SERVICE_NGINX = serviceRow(1, 'nginx', 'nginx', 'ok', 'nginx');
const SERVICE_REDIS = serviceRow(2, 'redis', 'redis', 'degraded', 'redis-server');

/** A service whose host named neither a unit nor a process and that listens on no port. */
const SERVICE_NO_PORTS = serviceRow(3, 'postgres', 'PostgreSQL', 'ok', null, []);

/**
 * The addresses the fixture sessions sign in with, assembled at run time so no
 * secret scanner reads a fixture as a credential.
 */
const OPERATOR_EMAIL = ['operator', 'fleetview.local'].join('@');
const VIEWER_EMAIL = ['viewer', 'fleetview.local'].join('@');

/** The bearer the session bootstrap hands out; sent, never asserted as a secret. */
const ACCESS_TOKEN = ['test', 'access', 'token'].join('-');

/** The 15-minute access token lifetime the refresh answer carries (AAP 0.3.2). */
const ACCESS_TTL_SECONDS = 900;

/** The two roles the probe's `RoleGate` is tested against. */
const OPERATOR: AuthUser = { id: 2, email: OPERATOR_EMAIL, role: 'operator' };
const VIEWER: AuthUser = { id: 3, email: VIEWER_EMAIL, role: 'viewer' };

/**
 * The checks one probe answers with: a healthy HTTP check, a failing TCP check
 * that names its reason, and a check the agent sent no latency or detail for —
 * the placeholder case the results list renders as `—`.
 */
const PROBE_RESULTS: readonly ServiceProbeResult[] = [
  { name: 'http', status: 'ok', latency_ms: 4, detail: 'GET / returned 200 in 4 ms' },
  {
    name: 'redis-tcp',
    status: 'down',
    latency_ms: 2000,
    detail: 'connect 127.0.0.1:6379 refused',
  },
  { name: 'unit', status: 'unknown', latency_ms: null, detail: null },
];

/** `POST /api/v1/hosts/{id}/probe` as the backend answers it: host and checks. */
function probeResponse(results: readonly ServiceProbeResult[]): StubResponse {
  const body: ProbeResponse = { host_id: HOST_ID, results: [...results] };
  return { body };
}

/**
 * Answers the session bootstrap the probe control's `RoleGate` triggers: the
 * refresh call then `GET /auth/me`, so the gate resolves to the given user.
 */
function sessionHandlers(user: AuthUser): FetchStubHandlers {
  return {
    'POST /api/v1/auth/refresh': () => ({
      body: { access_token: ACCESS_TOKEN, expires_in: ACCESS_TTL_SECONDS },
    }),
    'GET /api/v1/auth/me': () => ({ body: user }),
  };
}

/* ============================================================================
 * Harness
 * ========================================================================== */

/** One services answer the case decides when to send. */
interface HeldResponse {
  /** Handed back to the stub, which awaits it before it builds a `Response`. */
  readonly promise: Promise<StubResponse>;
  /** Sends the answer, letting the in-flight request finish. */
  readonly release: (response: StubResponse) => void;
}

/** Builds a response the case releases when it has finished asserting. */
function holdResponse(): HeldResponse {
  let send: ((response: StubResponse) => void) | null = null;
  const promise = new Promise<StubResponse>((resolve) => {
    send = resolve;
  });
  return {
    promise,
    release: (response: StubResponse): void => {
      send?.(response);
    },
  };
}

/**
 * Let the promise chains a case started settle, and run the zero-delay
 * `setTimeout` TanStack Query schedules its notifications with: the fake clock
 * runs a timer scheduled at the current instant only once it moves past it, so
 * the advance is one millisecond rather than none, and a held poll still leaves
 * the 30 s cadence untouched (AAP 0.14.2).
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
async function waitUntil(assert: () => void, passes = 50): Promise<void> {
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

/**
 * Installs a fetch stub over the case's services handler — plus the session
 * bootstrap when the case signs a user in, and the case's own routes — and
 * renders the tab at its route. Without a user the role gate resolves
 * anonymous, which is what the failed-read case relies on.
 */
function mountTab(
  services: () => StubResponse | Promise<StubResponse>,
  options?: { user?: AuthUser; handlers?: FetchStubHandlers },
): FetchStub {
  const handlers: FetchStubHandlers = { 'GET /api/v1/services': services };
  if (options?.user !== undefined) {
    Object.assign(handlers, sessionHandlers(options.user));
  }
  if (options?.handlers !== undefined) {
    Object.assign(handlers, options.handlers);
  }
  const stub = createFetchStub(handlers);
  stub.install();
  renderWithProviders(
    <Routes>
      <Route path="/hosts/:id/services" element={<ServicesTab />} />
    </Routes>,
    { route: `/hosts/${HOST_ID}/services` },
  );
  return stub;
}

/**
 * Replaces the harness's `ResizeObserver` with one the case drives itself, and
 * returns the trigger that reports `width` to every observer the component
 * constructed. The harness reports the fixed 1024 px box, which keeps the wide
 * layout; a case that wants the compact layout fires a narrow width here after
 * the table has rendered.
 */
function stubResizedWidth(width: number): () => void {
  const callbacks: ResizeObserverCallback[] = [];

  class ControlledResizeObserver implements ResizeObserver {
    constructor(callback: ResizeObserverCallback) {
      callbacks.push(callback);
    }

    observe(): void {
      // The case fires the notification itself, inside its own `act`.
    }

    unobserve(): void {
      // Nothing to release.
    }

    disconnect(): void {
      // Nothing to release.
    }
  }

  vi.stubGlobal('ResizeObserver', ControlledResizeObserver);
  return () => {
    const entry = { contentRect: { width } } as unknown as ResizeObserverEntry;
    act(() => {
      for (const callback of callbacks) {
        callback([entry], {} as ResizeObserver);
      }
    });
  };
}

/** Waits for the role gate to resolve and clicks "Run probe". */
async function clickRunProbe(): Promise<void> {
  await waitUntil(() => {
    expect(screen.getByRole('button', { name: PROBE_RUN_LABEL })).toBeInTheDocument();
  });
  fireEvent.click(screen.getByRole('button', { name: PROBE_RUN_LABEL }));
}

/** The probe's answer region once it has rendered. */
function probeResultsRegion(): HTMLElement {
  return screen.getByRole('region', { name: PROBE_RESULTS_REGION });
}

beforeEach(() => {
  // The auth and stream stores are module-scoped singletons, so neither may
  // carry over from an earlier case (AAP 0.14.2).
  resetAuthForTests();
  seedSessionHint();
  resetStreamForTests();
  // AAP 0.14.2: no wall clock. The 30 s poll starts only when a case advances
  // the fake clock, and the answer a case holds open pins the in-flight state.
  vi.useFakeTimers();
});

afterEach(() => {
  vi.useRealTimers();
  resetStreamForTests();
  resetAuthForTests();
  // The stub is installed with `vi.stubGlobal`, so removing it here keeps a
  // later case from answering through this one's handler table.
  vi.unstubAllGlobals();
});

/* ============================================================================
 * A failed read keeps its state while the poll is in flight
 * ========================================================================== */

describe('ServicesTab: a failed read stays on screen while its poll is in flight', () => {
  it('keeps the error state and shows no loading table until the poll answers', async () => {
    const held = holdResponse();
    let reads = 0;
    const stub = mountTab(() => {
      reads += 1;
      if (reads === 1) {
        return {
          status: 503,
          body: errorEnvelope('services_unavailable', SERVICES_FAILURE),
        };
      }
      // The 30 s poll: the case decides when the answer arrives.
      return reads === 2 ? held.promise : { body: [SERVICE_NGINX, SERVICE_REDIS] };
    });

    // The first read fails: the card states the server's own sentence with a
    // retry and no table (AAP 0.7.5, 0.14.1).
    await waitUntil(() => {
      expect(screen.getByRole('alert')).toHaveTextContent(SERVICES_FAILURE);
    });
    expect(screen.queryByRole('table')).toBeNull();
    expect(stub.callsFor('GET', SERVICES_PATH)).toHaveLength(1);

    // Advance one poll interval: the second read is issued and held open.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(SERVICES_POLL_MS);
    });
    await waitUntil(() => {
      expect(stub.callsFor('GET', SERVICES_PATH)).toHaveLength(2);
    });

    // WHILE that poll is in flight the query holds no data and query-core has
    // cleared its error and reported `pending`. The card must keep the failure
    // instead of swapping to the loading table (AAP 0.4.5, 0.7.5, 0.14.1).
    expect(screen.getByRole('alert')).toHaveTextContent(SERVICES_FAILURE);
    expect(screen.queryByRole('table')).toBeNull();
    // Neither the loading table nor a loading state message is on screen.
    expect(document.querySelector('[aria-busy="true"]')).toBeNull();
    expect(screen.queryByText(LOADING_MESSAGE)).toBeNull();

    // The held poll answers with the inventory: the failure clears and the rows
    // render with no loading marker beside them.
    await act(async () => {
      held.release({ body: [SERVICE_NGINX, SERVICE_REDIS] });
      await vi.advanceTimersByTimeAsync(0);
    });
    await waitUntil(() => {
      expect(screen.getByRole('table')).toBeInTheDocument();
    });
    const table = screen.getByRole('table');
    expect(within(table).getAllByRole('row')).toHaveLength(3);
    expect(table).toHaveTextContent('nginx');
    expect(table).toHaveTextContent('redis');
    expect(screen.queryByRole('alert')).toBeNull();
    expect(screen.queryByText(SERVICES_FAILURE)).toBeNull();
    expect(document.querySelector('[aria-busy="true"]')).toBeNull();
  });
});

/* ============================================================================
 * The Unit / process cell (AAP 0.10.2 row 5)
 * ========================================================================== */

/** The second line of a systemd-less Unit / process cell. */
const NO_SYSTEMD_UNIT_LABEL = 'no systemd unit';

/** The services table: the tab's first table, ahead of the health history card. */
function servicesTable(): HTMLElement {
  const table = screen.getAllByRole('table')[0];
  if (table === undefined) {
    throw new Error('the tab rendered no services table');
  }
  return table;
}

/** One body row of the services table, by its position below the header row. */
function serviceRowAt(index: number): HTMLElement {
  const row = within(servicesTable()).getAllByRole('row')[index + 1];
  if (row === undefined) {
    throw new Error(`the services table rendered no row ${index}`);
  }
  return row;
}

/**
 * A `theme.ts` hex token as jsdom's CSSOM serialises it in `element.style`, so
 * the selection-fill assertion compares the token the row painted rather than a
 * second colour literal.
 */
function rgbOf(hex: string): string {
  const value = hex.replace('#', '');
  const red = Number.parseInt(value.slice(0, 2), 16);
  const green = Number.parseInt(value.slice(2, 4), 16);
  const blue = Number.parseInt(value.slice(4, 6), 16);
  return `rgb(${red}, ${green}, ${blue})`;
}

/** Share of `--fv-color-primary` in a selected row's fill (plan 0.6.3). */
const SELECTED_ROW_PRIMARY_PERCENT = 22;

/** The remaining share, which the selection fill takes from `surface`. */
const SELECTED_ROW_SURFACE_PERCENT = 100 - SELECTED_ROW_PRIMARY_PERCENT;

/**
 * A selected row's fill as jsdom's CSSOM stores it: `Table` writes
 * `color-mix()` over the hex tokens and jsdom serialises each token to `rgb()`,
 * spelling out the complementary percentage the component leaves implicit.
 */
function selectedRowFill(): string {
  const primary = `${rgbOf(colors.primary)} ${SELECTED_ROW_PRIMARY_PERCENT}%`;
  const surface = `${rgbOf(colors.surface)} ${SELECTED_ROW_SURFACE_PERCENT}%`;
  return `color-mix(in srgb, ${primary}, ${surface})`;
}

/** The Unit / process cell of a services row: its second column. */
function unitProcessCellOf(row: HTMLElement): HTMLElement {
  const cell = row.querySelectorAll('td')[1];
  if (cell === undefined) {
    throw new Error('the services row rendered no Unit / process cell');
  }
  return cell;
}

describe('ServicesTab: the Unit / process cell names the reported process', () => {
  it('renders the process the API reports rather than the display name', async () => {
    mountTab(() => ({ body: [SERVICE_NGINX, SERVICE_REDIS] }));

    await waitUntil(() => {
      expect(within(screen.getByRole('table')).getAllByRole('row')).toHaveLength(3);
    });

    // redis: display name `redis`, process `redis-server` — the cell names the
    // process, which is the value §0.10.2 row 5 lists.
    const redisCell = unitProcessCellOf(serviceRowAt(1));
    expect(within(redisCell).getByText('redis-server')).toBeInTheDocument();
    expect(within(redisCell).queryByText('redis')).toBeNull();
    expect(redisCell).toHaveTextContent(NO_SYSTEMD_UNIT_LABEL);

    // nginx: the two coincide, so the cell reads the same either way.
    const nginxCell = unitProcessCellOf(serviceRowAt(0));
    expect(within(nginxCell).getByText('nginx')).toBeInTheDocument();
    expect(nginxCell).toHaveTextContent(NO_SYSTEMD_UNIT_LABEL);
  });

  it('falls back to the display name when the host reported no process', async () => {
    const SERVICE_POSTGRES = serviceRow(3, 'postgres', 'PostgreSQL', 'ok', null);
    mountTab(() => ({ body: [SERVICE_POSTGRES] }));

    await waitUntil(() => {
      expect(within(screen.getByRole('table')).getByText(NO_SYSTEMD_UNIT_LABEL)).toBeInTheDocument();
    });

    const cell = unitProcessCellOf(serviceRowAt(0));
    expect(within(cell).getByText('PostgreSQL')).toBeInTheDocument();
    expect(cell).toHaveTextContent(NO_SYSTEMD_UNIT_LABEL);
  });
});

/* ============================================================================
 * The Last check timestamp (vis-F16, vis-F63)
 * ========================================================================== */

/** The `<time>` a services row's Last check cell renders. */
function lastCheckTimeOf(row: HTMLElement): HTMLTimeElement {
  const time = row.querySelector('time');
  if (time === null) {
    throw new Error('the services row rendered no Last check timestamp');
  }
  return time;
}

describe('ServicesTab: the Last check timestamp', () => {
  it('holds the timestamp on a single line in the wide layout', async () => {
    mountTab(() => ({ body: [SERVICE_NGINX, SERVICE_REDIS] }));

    await waitUntil(() => {
      expect(within(screen.getByRole('table')).getAllByRole('row')).toHaveLength(3);
    });

    // The wide column has room for the whole `14:02:11 · 12 s ago` string, so
    // the timestamp is held to one line instead of wrapping to two or three.
    expect(lastCheckTimeOf(serviceRowAt(0)).style.whiteSpace).toBe('nowrap');
    expect(lastCheckTimeOf(serviceRowAt(1)).style.whiteSpace).toBe('nowrap');
  });
});

describe('ServicesTab: the compact layout in a narrow region (vis-F86)', () => {
  it('drops to three columns and carries the process and ports in the Service cell', async () => {
    const REPORT_WIDTH_PX = 279;
    const fireNarrow = stubResizedWidth(REPORT_WIDTH_PX);
    mountTab(() => ({ body: [SERVICE_NGINX, SERVICE_REDIS, SERVICE_NO_PORTS] }));

    await waitUntil(() => {
      expect(within(screen.getByRole('table')).getAllByRole('row')).toHaveLength(4);
    });

    fireNarrow();

    await waitUntil(() => {
      expect(within(screen.getByRole('table')).getAllByRole('columnheader')).toHaveLength(3);
    });

    const table = screen.getByRole('table');
    expect(within(table).getAllByRole('columnheader').map((cell) => cell.textContent)).toEqual([
      'Service',
      'Health',
      'Last check',
    ]);

    // The audit and port values the wide Unit / process and Ports columns show
    // move into the Service cell's third line, so no value is lost at 375.
    const nginxRow = serviceRowAt(0);
    expect(within(nginxRow).getByText('nginx · ports 80')).toBeInTheDocument();
    const redisRow = serviceRowAt(1);
    expect(within(redisRow).getByText('redis-server · ports 80')).toBeInTheDocument();
    const noPortsRow = serviceRowAt(2);
    expect(within(noPortsRow).getByText('PostgreSQL · no listening ports')).toBeInTheDocument();

    // The health badge stays on screen and the timestamp is free to wrap inside
    // its narrow column instead of widening the table past its region.
    expect(within(redisRow).getByText('degraded')).toBeInTheDocument();
    expect(lastCheckTimeOf(redisRow).style.whiteSpace).toBe('');
  });

  it('keeps the wide five-column layout while the region is wide', async () => {
    mountTab(() => ({ body: [SERVICE_NGINX, SERVICE_REDIS] }));

    await waitUntil(() => {
      expect(within(screen.getByRole('table')).getAllByRole('row')).toHaveLength(3);
    });

    // The harness reports 1024 px, above the compact threshold.
    expect(within(screen.getByRole('table')).getAllByRole('columnheader')).toHaveLength(5);
  });
});

/* ============================================================================
 * Row selection (vis-F15)
 * ========================================================================== */

/** Health-history answer the selection cases need once the card mounts. */
const EMPTY_HEALTH_EVENTS = { events: [] };

describe('ServicesTab: selecting a row', () => {
  it('marks the clicked row selected, paints it and keeps the caption and history', async () => {
    mountTab(() => ({ body: [SERVICE_NGINX, SERVICE_REDIS] }), {
      handlers: { 'GET /api/v1/services/:id/health': () => ({ body: EMPTY_HEALTH_EVENTS }) },
    });

    await waitUntil(() => {
      expect(within(servicesTable()).getAllByRole('row')).toHaveLength(3);
    });

    // Nothing is selected yet: the table is selection-aware and every row says
    // it is not the selected one.
    expect(serviceRowAt(0)).toHaveAttribute('aria-selected', 'false');
    expect(serviceRowAt(1)).toHaveAttribute('aria-selected', 'false');

    fireEvent.click(serviceRowAt(1));

    await waitUntil(() => {
      expect(serviceRowAt(1)).toHaveAttribute('aria-selected', 'true');
    });
    expect(serviceRowAt(0)).toHaveAttribute('aria-selected', 'false');
    expect(serviceRowAt(1).style.backgroundColor).toBe(selectedRowFill());
    // The selection is still named in the caption suffix, and the selected
    // service's health history mounts beneath the table.
    expect(servicesTable()).toHaveAccessibleName('Discovered services — redis selected');
    expect(screen.getByRole('table', { name: 'Health history for redis' })).toBeInTheDocument();
  });

  it('selects the focused row on Enter', async () => {
    mountTab(() => ({ body: [SERVICE_NGINX, SERVICE_REDIS] }), {
      handlers: { 'GET /api/v1/services/:id/health': () => ({ body: EMPTY_HEALTH_EVENTS }) },
    });

    await waitUntil(() => {
      expect(within(servicesTable()).getAllByRole('row')).toHaveLength(3);
    });

    fireEvent.keyDown(serviceRowAt(0), { key: 'Enter' });

    await waitUntil(() => {
      expect(serviceRowAt(0)).toHaveAttribute('aria-selected', 'true');
    });
    expect(serviceRowAt(1)).toHaveAttribute('aria-selected', 'false');
    expect(serviceRowAt(0).style.backgroundColor).toBe(selectedRowFill());
  });
});

/* ============================================================================
 * On-demand probe (AAP 0.7.5 "Host detail → Services", 0.4.3 `probe.run`)
 * ========================================================================== */

describe('ServicesTab: the on-demand probe', () => {
  it('issues one bodyless POST for the host, renders its checks and refreshes the services read', async () => {
    const stub = mountTab(() => ({ body: [SERVICE_NGINX, SERVICE_REDIS] }), {
      user: OPERATOR,
      handlers: { [`POST ${PROBE_PATH}`]: () => probeResponse(PROBE_RESULTS) },
    });

    await waitUntil(() => {
      expect(screen.getByRole('button', { name: PROBE_RUN_LABEL })).toBeInTheDocument();
    });
    // Nothing has been probed yet: the card carries the control and no answer.
    expect(screen.queryByRole('region', { name: PROBE_RESULTS_REGION })).toBeNull();
    expect(stub.callsFor('GET', SERVICES_PATH)).toHaveLength(1);

    fireEvent.click(screen.getByRole('button', { name: PROBE_RUN_LABEL }));

    await waitUntil(() => {
      expect(stub.callsFor('POST', PROBE_PATH)).toHaveLength(1);
      expect(screen.getByRole('region', { name: PROBE_RESULTS_REGION })).toBeInTheDocument();
    });

    // Exactly one POST to the route's host, and no body: absent means "all of
    // the host's configured checks" (AAP 0.7.5).
    const [call] = stub.callsFor('POST', PROBE_PATH);
    expect(call?.method).toBe('POST');
    expect(call?.path).toBe(PROBE_PATH);
    expect(call?.body).toBeNull();
    expect(call?.headers['Content-Type']).toBeUndefined();

    // The answer renders as the agent returned it: one entry per check, keyed
    // by check name, each with its status label, latency and detail.
    const results = probeResultsRegion();
    expect(results).toHaveTextContent('The host answered the probe for 3 checks.');
    expect(within(results).getAllByRole('listitem')).toHaveLength(3);
    expect(within(results).getByText('http')).toBeInTheDocument();
    expect(within(results).getByText('ok')).toBeInTheDocument();
    expect(within(results).getByText('4 ms')).toBeInTheDocument();
    expect(within(results).getByText('GET / returned 200 in 4 ms')).toBeInTheDocument();
    expect(within(results).getByText('redis-tcp')).toBeInTheDocument();
    expect(within(results).getByText('down')).toBeInTheDocument();
    expect(within(results).getByText('2000 ms')).toBeInTheDocument();
    expect(within(results).getByText('connect 127.0.0.1:6379 refused')).toBeInTheDocument();
    expect(within(results).getByText('unit')).toBeInTheDocument();
    expect(within(results).getByText('unknown')).toBeInTheDocument();
    // A null latency reads the placeholder, and a null detail renders nothing.
    expect(within(results).getByText('—')).toBeInTheDocument();

    // The success invalidated the ['services'] prefix, so the mounted services
    // read is refreshed rather than left stale (AAP 0.4.5).
    await waitUntil(() => {
      expect(stub.callsFor('GET', SERVICES_PATH)).toHaveLength(2);
    });
    // The table the probe ran against stays on screen beneath the answer.
    const table = screen.getByRole('table');
    expect(within(table).getAllByRole('row')).toHaveLength(3);
    expect(table).toHaveTextContent('redis');
  });

  it('shows the server message as an alert when the probe fails and keeps the services table', async () => {
    const stub = mountTab(() => ({ body: [SERVICE_NGINX, SERVICE_REDIS] }), {
      user: OPERATOR,
      handlers: {
        [`POST ${PROBE_PATH}`]: () => ({
          status: 503,
          body: errorEnvelope('agent_unavailable', PROBE_FAILURE),
        }),
      },
    });

    await clickRunProbe();

    await waitUntil(() => {
      expect(screen.getByRole('alert')).toHaveTextContent(PROBE_FAILURE);
    });
    expect(stub.callsFor('POST', PROBE_PATH)).toHaveLength(1);
    // The failure is rendered with no results block, and the services table it
    // ran against stays on screen (AAP 0.7.5, 0.14.1).
    expect(screen.queryByRole('region', { name: PROBE_RESULTS_REGION })).toBeNull();
    const table = screen.getByRole('table');
    expect(within(table).getAllByRole('row')).toHaveLength(3);
    expect(table).toHaveTextContent('redis');
  });

  it('says the host answered with no configured checks when the probe returns no results', async () => {
    const stub = mountTab(() => ({ body: [SERVICE_NGINX] }), {
      user: OPERATOR,
      handlers: { [`POST ${PROBE_PATH}`]: () => probeResponse([]) },
    });

    await clickRunProbe();

    await waitUntil(() => {
      expect(screen.getByRole('region', { name: PROBE_RESULTS_REGION })).toBeInTheDocument();
    });
    const results = probeResultsRegion();
    expect(results).toHaveTextContent(PROBE_EMPTY_MESSAGE);
    expect(within(results).queryByRole('list')).toBeNull();
    expect(stub.callsFor('POST', PROBE_PATH)).toHaveLength(1);
  });

  it('shows a viewer the role reason, no probe control and issues no request', async () => {
    const stub = mountTab(() => ({ body: [SERVICE_NGINX, SERVICE_REDIS] }), { user: VIEWER });

    await waitUntil(() => {
      expect(screen.getByRole('table')).toBeInTheDocument();
      expect(screen.getByText('Requires the operator role')).toBeInTheDocument();
    });

    expect(screen.queryByRole('button', { name: PROBE_RUN_LABEL })).toBeNull();
    expect(screen.queryByRole('region', { name: PROBE_RESULTS_REGION })).toBeNull();
    expect(stub.callsFor('POST', PROBE_PATH)).toHaveLength(0);
    // No request reached the probe path at all, whatever its method.
    expect(stub.calls.filter((call) => call.path.includes('/probe'))).toEqual([]);
  });
});
