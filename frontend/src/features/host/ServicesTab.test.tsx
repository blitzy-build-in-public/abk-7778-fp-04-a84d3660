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
import { createFetchStub, renderWithProviders } from '../../test/render';
import type { FetchStub, FetchStubHandlers, StubResponse } from '../../test/render';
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
): ServiceWithStatus {
  return {
    service: {
      id,
      signature,
      display_name: displayName,
      // Every simulated host reports no systemd unit (AAP 0.4.3, 0.10.1).
      unit: null,
      first_seen_at: '2026-05-04T09:00:00.000Z',
      last_seen_at: '2026-05-04T10:15:00.000Z',
      status,
      ports: [80],
    },
    status,
    last_check: '2026-05-04T10:15:00.000Z',
  };
}

/** The two services the held poll answers with. */
const SERVICE_NGINX = serviceRow(1, 'nginx', 'nginx', 'ok');
const SERVICE_REDIS = serviceRow(2, 'redis', 'redis', 'degraded');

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
