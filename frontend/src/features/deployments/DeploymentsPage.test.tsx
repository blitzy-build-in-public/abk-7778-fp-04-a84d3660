/**
 * Behavioural tests for the cross-host deployments screen
 * (`frontend/src/features/deployments/DeploymentsPage.tsx`; AAP 0.7.5 the
 * Deployments screen, 0.7.3 the deployment endpoints, 0.4.4 and 0.7.3 the
 * server-picked resolution, 0.4.3 the target-id-and-revision deploy request,
 * 0.10.2 feature 7 deploy and rollback, 0.14.1 distinct visible states,
 * 0.14.2 component tests for every screen that performs an action and
 * deterministic tests).
 *
 * The screen performs two actions — start a deploy and roll back a deployment
 * — so AAP 0.14.2 requires a component test for it, and every state it can
 * render is pinned here:
 *
 * 1. The heading and the two cards, and the Deploy panel's states driven by
 *    `useHosts`: loading, a failed fleet read with a retry that re-requests
 *    the list, an empty fleet, and the role gate that gives an operator the
 *    form and tells a viewer which role it needs.
 * 2. The History panel's states driven by `useDeployments`: a failed read with
 *    a retry, an empty window (the unfiltered sentence, and the filtered one
 *    once the host or status filter narrows it — finding F42), rows named by
 *    the fleet list, and the host id fallback when the fleet list could not be
 *    loaded.
 * 3. The filters: a host and a status choice each reach `GET /api/v1/deployments`
 *    as `host_id` / `status`, a new window moves `from`/`to`, no request ever
 *    carries a `step`, `bucket` or `resolution` (AAP 0.4.4, 0.7.3), and a host
 *    filter naming a host that has left the fleet reverts to "All hosts". The
 *    window control renders `compact` — `space[1]` gap over `Button`'s `xs`
 *    pills — and its cell carries no negative inline-end margin, which is what
 *    keeps all five ranges on one row inside the card's own content box at 768px
 *    (finding deployments-window-pills-negative-margin).
 * 4. Following a deployment: the form's deploy and the table's confirmed
 *    rollback each mount the "Deployment output" panel for the id the server
 *    returned, and it stays mounted once the run reaches a terminal status;
 *    the deploy confirmation names the host chosen in the form's selector by
 *    its display name rather than by its ULID (AAP 0.4.2, 0.6.2).
 * 5. The history window: the page keeps the window it opened on and issues no
 *    further history request across report intervals (AAP 0.4.5), so the read
 *    is on demand per query and never re-keys on the anchor timer.
 * 6. Re-anchoring on creation: a deploy from the form and a confirmed rollback
 *    each move the window's anchor to the instant the row was created, so the
 *    next history read covers the new row's `started_at` and the row appears in
 *    the History table without a reload (AAP 0.7.5, finding F03), while the
 *    window still spans the chosen range and carries no resolution parameter.
 * 7. The deploy form's required semantics: the "Deploy host" select conveys its
 *    requirement with `aria-required` and carries neither a native `required`
 *    attribute nor an invalid state while the resting "All hosts" choice is
 *    selected, and the error state — the "Choose a host." message with
 *    `aria-invalid="true"` on the control — appears only after a failed submit
 *    (finding RF-06-deploy-host-aria-invalid).
 *
 * Determinism (AAP 0.14.2): each case installs its own fetch stub from
 * `test/render.tsx` and its own WebSocket registry, renders through
 * `renderWithProviders` inside a fresh query cache, and resets the shared
 * stream and session stores around it, so no cache, handler table, socket or
 * topic survives a case. Nothing reaches the network, the cases run on real
 * timers except the report-interval case, which installs a fake clock from its
 * own `beforeEach`, and the re-anchor cases, which pin only `Date` with
 * `vi.setSystemTime` so the wall clock can move past a created deployment's
 * `started_at` while the fetch stub and Testing Library keep real timers. No
 * assertion depends on another case's order.
 */
import { act, fireEvent, screen, waitFor, within } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import type { AuthUser, Deployment, DeploymentTarget, HostSummary, StreamTicket } from '../../api/types';
import { resetAuthForTests } from '../../hooks/useAuth';
import { RANGE_OPTIONS, REPORT_INTERVAL_MS } from '../../hooks/useMetricRange';
import { resetStreamForTests } from '../../hooks/useStream';
import {
  createFetchStub,
  installWebSocketFake,
  renderWithProviders,
  seedSessionHint,
} from '../../test/render';
import type {
  FetchCall,
  FetchStub,
  FetchStubHandlers,
  StubHandler,
  StubResponse,
  WebSocketFakeRegistry,
} from '../../test/render';
import { fontSizes, space } from '../../theme';
import { DeploymentsPage } from './DeploymentsPage';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/**
 * The addresses the fixtures sign in with, assembled at run time so no secret
 * scanner reads a fixture as a credential.
 */
const OPERATOR_EMAIL = ['operator', 'fleetview.local'].join('@');
const VIEWER_EMAIL = ['viewer', 'fleetview.local'].join('@');

/** The 15-minute access token lifetime the refresh answer carries (AAP 0.3.2). */
const ACCESS_TTL_SECONDS = 900;

/** The bearer the session bootstrap hands out; never asserted as a secret, only sent. */
const ACCESS_TOKEN = ['test', 'access', 'token'].join('-');

/** The session an operator case signs in as. */
const OPERATOR: AuthUser = { id: 2, email: OPERATOR_EMAIL, role: 'operator' };

/** The session a viewer case signs in as. */
const VIEWER: AuthUser = { id: 3, email: VIEWER_EMAIL, role: 'viewer' };

/** The two hosts the fleet list reports. Their ids are ULIDs, as `hosts.id` is. */
const HOST_A: HostSummary = {
  id: '01JQZX9K3M4N5P6Q7R8S9T0V1W',
  name: 'web-1',
  status: 'up',
  last_report_at: '2026-05-04T10:15:00Z',
  report_interval_seconds: 30,
  clock_offset_ms: null,
  agent_version: '0.1.0',
  token_last_four: null,
  token_created_at: null,
  token_revoked_at: null,
  open_alerts: 0,
  labels: {},
};

const HOST_B: HostSummary = {
  ...HOST_A,
  id: '01JQZX9K3M4N5P6Q7R8S9T0V2X',
  name: 'web-2',
  status: 'degraded',
};

/** The one deployment target the operator's host offers. */
const TARGET: DeploymentTarget = {
  id: 3,
  repo_path: '/srv/app',
  remote: 'origin',
  branch: 'main',
  service_kind: 'compose',
  service_name: 'web',
  compose_file: 'docker-compose.yml',
};

/** How the target reads in the form's select and the confirmation (AAP 0.7.3). */
const TARGET_LABEL = 'web (compose) · origin/main';

/** 40-hex commit shas, as `deployments.from_sha`/`to_sha` carry (AAP 0.7.2). */
const SHA_OLD = 'a'.repeat(40);
const SHA_NEW = 'b'.repeat(40);
const SHA_NEXT = 'c'.repeat(40);

/** A finished deployment on host A, the row the history table lists. */
const SUCCEEDED_ROW: Deployment = {
  id: 12,
  host_id: HOST_A.id,
  target_id: TARGET.id,
  requested_by: 1,
  kind: 'deploy',
  from_sha: SHA_OLD,
  to_sha: SHA_NEW,
  status: 'succeeded',
  started_at: '2026-05-04T10:15:00Z',
  finished_at: '2026-05-04T10:15:42Z',
  output_excerpt: 'service restarted\n',
};

/** The row the deploy under test creates: still running. */
const RUNNING_ROW: Deployment = {
  ...SUCCEEDED_ROW,
  status: 'running',
  finished_at: null,
  output_excerpt: null,
};

/** The row a rollback of `SUCCEEDED_ROW` creates: its own record, reversed shas. */
const ROLLBACK_ROW: Deployment = {
  ...SUCCEEDED_ROW,
  id: 21,
  kind: 'rollback',
  from_sha: SHA_NEW,
  to_sha: SHA_OLD,
  status: 'running',
  finished_at: null,
  output_excerpt: null,
};

/** The single-use ticket the stubbed `POST /api/v1/stream/tickets` hands back. */
const TICKET: StreamTicket = { ticket: 't-1', expires_at: '2026-05-04T10:16:30Z' };

/** The progress socket the panel opens for the deployment the form started. */
const DEPLOY_STREAM_PATH = `/api/v1/deployments/${String(RUNNING_ROW.id)}/stream`;

/** The progress socket the panel opens for the deployment the rollback created. */
const ROLLBACK_STREAM_PATH = `/api/v1/deployments/${String(ROLLBACK_ROW.id)}/stream`;

/**
 * The sentences and names the page renders, spelled here rather than imported:
 * the copy is what the operator reads, so the case that asserts it asserts the
 * wording.
 */
const PAGE_TITLE = 'Deployments';
const DEPLOY_CARD = 'Deploy';
const HISTORY_CARD = 'History';
const OUTPUT_CARD = 'Deployment output';
const HISTORY_TABLE = 'Deployment history';
const FILTERS_GROUP = 'Deployment history filters';
const LOADING_HOSTS_MESSAGE = 'Loading hosts…';
const EMPTY_FLEET_MESSAGE = 'No hosts are enrolled yet.';
const EMPTY_HISTORY_MESSAGE = 'No deployments in this window.';
const EMPTY_FILTERED_HISTORY_MESSAGE = 'No deployments match these filters in this window.';
const HOSTS_UNAVAILABLE_HINT = 'The host list is unavailable.';
const HOST_REQUIRED_MESSAGE = 'Choose a host.';
const OPERATOR_ONLY_REASON = 'Requires the operator role';

/** The server's own sentences for the failed reads these cases stage. */
const HOSTS_FAILURE = 'The fleet directory is unavailable.';
const HISTORY_FAILURE = 'The deployment store is unavailable.';

/** A window's length in milliseconds, and the two lengths these cases choose. */
const DAY_MS = 86_400_000;
const WEEK_MS = 7 * DAY_MS;

/**
 * Query parameters the deployments endpoint never takes: the server picks the
 * resolution from the window (AAP 0.4.4, 0.7.3).
 */
const FORBIDDEN_PARAMS = ['step', 'bucket', 'resolution'] as const;

/* ============================================================================
 * Harness
 * ========================================================================== */

let registry: WebSocketFakeRegistry;

beforeEach(() => {
  // Both stores are module-scoped singletons: the stream hook keeps the held
  // topics and the session hook keeps the token, so neither may carry over.
  resetAuthForTests();
  seedSessionHint();
  resetStreamForTests();
  registry = installWebSocketFake();
});

afterEach(() => {
  resetStreamForTests();
  resetAuthForTests();
  registry.uninstall();
});

/** Answers the session bootstrap: a refresh for an access token, then the identity. */
function sessionHandlers(user: AuthUser): FetchStubHandlers {
  return {
    'POST /api/v1/auth/refresh': () => ({
      body: { access_token: ACCESS_TOKEN, expires_in: ACCESS_TTL_SECONDS },
    }),
    'GET /api/v1/auth/me': () => ({ body: user }),
  };
}

/**
 * Installs a fetch stub over the session bootstrap plus the case's own routes
 * and renders the page inside a fresh query cache.
 */
function mountPage(
  handlers: FetchStubHandlers,
  user: AuthUser = OPERATOR,
): { stub: FetchStub; queryClient: ReturnType<typeof renderWithProviders>['queryClient'] } {
  const stub = createFetchStub({ ...sessionHandlers(user), ...handlers });
  stub.install();
  const { queryClient } = renderWithProviders(<DeploymentsPage />);
  return { stub, queryClient };
}

/** The card or panel a case reads, by the accessible name its heading gives it. */
function region(name: string): HTMLElement {
  return screen.getByRole('region', { name });
}

/** The history filter row: the host, status and window controls. */
function filters(): HTMLElement {
  return within(region(HISTORY_CARD)).getByRole('group', { name: FILTERS_GROUP });
}

/** Every `GET /api/v1/deployments` request recorded so far, oldest first. */
function historyCalls(stub: FetchStub): FetchCall[] {
  return stub.callsFor('GET', '/api/v1/deployments');
}

/** The query string of the most recent `GET /api/v1/deployments`, parsed. */
function lastHistorySearch(stub: FetchStub): URLSearchParams {
  const calls = historyCalls(stub);
  const call = calls[calls.length - 1];
  if (call === undefined) {
    throw new Error('no GET /api/v1/deployments request was recorded');
  }
  return new URL(call.url).searchParams;
}

/** The length of the window a history request asked for, in milliseconds. */
function windowSpanMs(params: URLSearchParams): number {
  const from = params.get('from');
  const to = params.get('to');
  if (from === null || to === null) {
    throw new Error('the request carried no from/to window');
  }
  return Date.parse(to) - Date.parse(from);
}

/** Fails when any history request carried a resolution parameter (AAP 0.4.4). */
function expectNoResolutionParams(stub: FetchStub): void {
  for (const call of historyCalls(stub)) {
    const params = new URL(call.url).searchParams;
    for (const name of FORBIDDEN_PARAMS) {
      expect(params.has(name), `${call.url} carried a ${name} parameter`).toBe(false);
    }
  }
}

/** A promise a case settles explicitly, so it can hold a read open. */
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

/** The uniform error envelope the API answers a failed read with (AAP 0.7.3). */
function errorResponse(status: number, message: string): StubResponse {
  return { status, body: { error: { code: 'unavailable', message, details: {} } } };
}

/** The fleet list and an empty history, for the cases that only need a loaded page. */
function loadedHandlers(): FetchStubHandlers {
  return {
    'GET /api/v1/hosts': () => ({ body: [HOST_A, HOST_B] }),
    'GET /api/v1/deployments': () => ({ body: [] }),
  };
}

/* ============================================================================
 * The screen
 * ========================================================================== */

describe('DeploymentsPage: the screen', () => {
  it('renders the Deployments heading over its Deploy and History cards', async () => {
    mountPage(loadedHandlers());

    expect(screen.getByRole('heading', { level: 1, name: PAGE_TITLE })).toBeInTheDocument();
    // Each card is a named region, so the panels are reachable by name.
    expect(region(DEPLOY_CARD)).toBeInTheDocument();
    expect(region(HISTORY_CARD)).toBeInTheDocument();
    // The history's own table sits inside the History card.
    expect(
      await within(region(HISTORY_CARD)).findByRole('table', { name: HISTORY_TABLE }),
    ).toBeInTheDocument();
  });
});

/* ============================================================================
 * The Deploy panel
 * ========================================================================== */

describe('DeploymentsPage: the Deploy panel', () => {
  it('names the loading fleet state until the host list answers', async () => {
    const gate = deferred();
    mountPage({
      'GET /api/v1/hosts': async () => {
        await gate.promise;
        return { body: [HOST_A] };
      },
      'GET /api/v1/deployments': () => ({ body: [] }),
    });

    // While the fleet read is open the card says it is loading rather than
    // flashing an empty fleet or a form with no hosts to offer.
    expect(within(region(DEPLOY_CARD)).getByText(LOADING_HOSTS_MESSAGE)).toBeInTheDocument();
    expect(
      within(region(DEPLOY_CARD)).queryByRole('combobox', { name: 'Deployment target' }),
    ).toBeNull();

    gate.resolve();

    // The fleet answered, so the gated form takes the loading state's place.
    expect(
      await within(region(DEPLOY_CARD)).findByRole('combobox', { name: 'Deployment target' }),
    ).toBeInTheDocument();
    expect(within(region(DEPLOY_CARD)).queryByText(LOADING_HOSTS_MESSAGE)).toBeNull();
  });

  it('shows the fleet failure with a retry that re-requests the host list', async () => {
    let hostsReads = 0;
    const { stub } = mountPage({
      'GET /api/v1/hosts': () => {
        hostsReads += 1;
        if (hostsReads === 1) {
          return errorResponse(503, HOSTS_FAILURE);
        }
        return { body: [HOST_A] };
      },
      'GET /api/v1/deployments': () => ({ body: [] }),
    });

    // The server's own sentence, not an empty card and not "no hosts".
    expect(await within(region(DEPLOY_CARD)).findByRole('alert')).toHaveTextContent(
      HOSTS_FAILURE,
    );
    expect(within(region(DEPLOY_CARD)).queryByText(EMPTY_FLEET_MESSAGE)).toBeNull();
    // The host filter has no options to offer and says why.
    expect(within(region(HISTORY_CARD)).getByText(HOSTS_UNAVAILABLE_HINT)).toBeInTheDocument();

    fireEvent.click(within(region(DEPLOY_CARD)).getByRole('button', { name: 'Retry' }));

    expect(stub.callsFor('GET', '/api/v1/hosts')).toHaveLength(2);
    expect(
      await within(region(DEPLOY_CARD)).findByRole('combobox', { name: 'Deployment target' }),
    ).toBeInTheDocument();
  });

  it('says no host is enrolled when the fleet is empty', async () => {
    mountPage({
      'GET /api/v1/hosts': () => ({ body: [] }),
      'GET /api/v1/deployments': () => ({ body: [] }),
    });

    expect(await within(region(DEPLOY_CARD)).findByText(EMPTY_FLEET_MESSAGE)).toBeInTheDocument();
    // Nothing to deploy to: no form and no error to retry.
    expect(
      within(region(DEPLOY_CARD)).queryByRole('combobox', { name: 'Deployment target' }),
    ).toBeNull();
    expect(within(region(DEPLOY_CARD)).queryByRole('button', { name: 'Retry' })).toBeNull();
  });

  it('gives an operator the deploy form with its host, target and revision fields', async () => {
    mountPage(loadedHandlers(), OPERATOR);

    // The operator role resolves through the session bootstrap, then the form.
    expect(
      await within(region(DEPLOY_CARD)).findByRole('combobox', { name: 'Deployment target' }),
    ).toBeInTheDocument();
    expect(within(region(DEPLOY_CARD)).getByRole('combobox', { name: 'Deploy host' })).toBeInTheDocument();
    expect(within(region(DEPLOY_CARD)).getByRole('textbox', { name: 'Revision' })).toBeInTheDocument();
    expect(within(region(DEPLOY_CARD)).getByRole('button', { name: DEPLOY_CARD })).toBeInTheDocument();
    expect(within(region(DEPLOY_CARD)).queryByText(OPERATOR_ONLY_REASON)).toBeNull();
  });

  it('marks the Deploy host select required without reporting it invalid before a submit', async () => {
    mountPage(loadedHandlers(), OPERATOR);

    const deploy = region(DEPLOY_CARD);
    const hostSelect = await within(deploy).findByRole('combobox', { name: 'Deploy host' });

    // The resting "All hosts" choice is a valid value: the requirement reaches
    // assistive technology through aria-required, while the native `required`
    // attribute and any invalid state are absent until a submit fails (finding
    // RF-06-deploy-host-aria-invalid).
    expect(hostSelect).toHaveValue('');
    expect(hostSelect).toHaveAttribute('aria-required', 'true');
    expect(hostSelect).not.toHaveAttribute('required');
    expect(hostSelect).not.toHaveAttribute('aria-invalid');
    expect(hostSelect).toBeValid();
  });

  it('reports the missing host only when the form is submitted without one', async () => {
    mountPage(loadedHandlers(), OPERATOR);

    const deploy = region(DEPLOY_CARD);
    const hostSelect = await within(deploy).findByRole('combobox', { name: 'Deploy host' });
    // The fleet list names the options the selector offers, so its first option
    // marks the point the form is fully loaded.
    expect(
      await within(deploy).findByRole('option', { name: new RegExp(HOST_A.name) }),
    ).toBeInTheDocument();

    expect(within(deploy).queryByText(HOST_REQUIRED_MESSAGE)).toBeNull();
    expect(hostSelect).toBeValid();

    fireEvent.click(within(deploy).getByRole('button', { name: DEPLOY_CARD }));

    // The error state exists only after the failed submit: the form's own
    // validation sets the message and the control's aria-invalid together.
    const message = await within(deploy).findByText(HOST_REQUIRED_MESSAGE);
    expect(message).toHaveAttribute('role', 'alert');
    expect(hostSelect).toHaveAttribute('aria-invalid', 'true');
    expect(hostSelect).toBeInvalid();
  });

  it('tells a viewer the deploy form requires the operator role', async () => {
    mountPage(loadedHandlers(), VIEWER);

    expect(
      await within(region(DEPLOY_CARD)).findByText(OPERATOR_ONLY_REASON),
    ).toBeInTheDocument();
    expect(
      within(region(DEPLOY_CARD)).queryByRole('combobox', { name: 'Deployment target' }),
    ).toBeNull();
    expect(within(region(DEPLOY_CARD)).queryByRole('button', { name: DEPLOY_CARD })).toBeNull();
  });
});

/* ============================================================================
 * The History panel
 * ========================================================================== */

describe('DeploymentsPage: the History panel', () => {
  it('shows the history failure with a retry that re-requests the window', async () => {
    let historyReads = 0;
    const { stub } = mountPage({
      'GET /api/v1/hosts': () => ({ body: [HOST_A] }),
      'GET /api/v1/deployments': () => {
        historyReads += 1;
        if (historyReads === 1) {
          return errorResponse(500, HISTORY_FAILURE);
        }
        return { body: [] };
      },
    });

    // The failure replaces the table and carries the server's own sentence.
    expect(await within(region(HISTORY_CARD)).findByRole('alert')).toHaveTextContent(
      HISTORY_FAILURE,
    );
    expect(within(region(HISTORY_CARD)).queryByRole('table')).toBeNull();

    fireEvent.click(within(region(HISTORY_CARD)).getByRole('button', { name: 'Retry' }));

    expect(historyCalls(stub)).toHaveLength(2);
    expect(
      await within(region(HISTORY_CARD)).findByText(EMPTY_HISTORY_MESSAGE),
    ).toBeInTheDocument();
  });

  it('says the window holds no deployments', async () => {
    mountPage(loadedHandlers());

    expect(
      await within(region(HISTORY_CARD)).findByText(EMPTY_HISTORY_MESSAGE),
    ).toBeInTheDocument();
    expect(within(region(HISTORY_CARD)).getByRole('table', { name: HISTORY_TABLE })).toBeInTheDocument();
  });

  it('says no deployment matches the filters once the history is narrowed', async () => {
    mountPage(loadedHandlers());

    // Unfiltered, the empty history reads as an empty window.
    expect(
      await within(region(HISTORY_CARD)).findByText(EMPTY_HISTORY_MESSAGE),
    ).toBeInTheDocument();

    // The host options come from the fleet list, so wait for them to arrive.
    expect(await within(filters()).findByRole('option', { name: HOST_B.name })).toBeInTheDocument();
    fireEvent.change(within(filters()).getByRole('combobox', { name: 'Filter by host' }), {
      target: { value: HOST_B.id },
    });
    expect(
      await within(region(HISTORY_CARD)).findByText(EMPTY_FILTERED_HISTORY_MESSAGE),
    ).toBeInTheDocument();
    expect(within(region(HISTORY_CARD)).queryByText(EMPTY_HISTORY_MESSAGE)).toBeNull();

    // An applied status filter narrows it the same way, and clearing the host
    // filter on its own returns the unfiltered sentence.
    fireEvent.change(within(filters()).getByRole('combobox', { name: 'Filter by host' }), {
      target: { value: '' },
    });
    expect(
      await within(region(HISTORY_CARD)).findByText(EMPTY_HISTORY_MESSAGE),
    ).toBeInTheDocument();
    fireEvent.change(within(filters()).getByRole('combobox', { name: 'Status' }), {
      target: { value: 'succeeded' },
    });
    expect(
      await within(region(HISTORY_CARD)).findByText(EMPTY_FILTERED_HISTORY_MESSAGE),
    ).toBeInTheDocument();
  });

  it('lists a deployment under the host name from the fleet list', async () => {
    mountPage({
      'GET /api/v1/hosts': () => ({ body: [HOST_A, HOST_B] }),
      'GET /api/v1/deployments': () => ({ body: [SUCCEEDED_ROW] }),
    });

    const table = await within(region(HISTORY_CARD)).findByRole('table', { name: HISTORY_TABLE });
    // The Host column resolves the row's host_id through the fleet list.
    expect(await within(table).findByText(HOST_A.name)).toBeInTheDocument();
    expect(within(table).getByText('succeeded')).toBeInTheDocument();
    expect(within(table).getByText('Deploy')).toBeInTheDocument();
    expect(within(table).queryByText(HOST_A.id)).toBeNull();
  });

  it('falls back to the host id when the fleet list could not be loaded', async () => {
    mountPage({
      'GET /api/v1/hosts': () => errorResponse(503, HOSTS_FAILURE),
      'GET /api/v1/deployments': () => ({ body: [SUCCEEDED_ROW] }),
    });

    const table = await within(region(HISTORY_CARD)).findByRole('table', { name: HISTORY_TABLE });
    // No name to resolve the row against, so the table names the host by id and
    // the filter says the host list is unavailable rather than silently empty.
    expect(await within(table).findByText(HOST_A.id)).toBeInTheDocument();
    expect(within(region(HISTORY_CARD)).getByText(HOSTS_UNAVAILABLE_HINT)).toBeInTheDocument();
  });
});

/* ============================================================================
 * The filters
 * ========================================================================== */

describe('DeploymentsPage: the history filters', () => {
  it('narrows the query to the chosen host and status', async () => {
    const { stub } = mountPage(loadedHandlers());

    // The host options come from the fleet list, so wait for them to arrive.
    expect(await within(filters()).findByRole('option', { name: HOST_B.name })).toBeInTheDocument();
    await waitFor(() => {
      expect(historyCalls(stub)).toHaveLength(1);
    });
    expect(lastHistorySearch(stub).get('host_id')).toBeNull();
    expect(lastHistorySearch(stub).get('status')).toBeNull();

    fireEvent.change(within(filters()).getByRole('combobox', { name: 'Filter by host' }), {
      target: { value: HOST_B.id },
    });
    await waitFor(() => {
      expect(historyCalls(stub)).toHaveLength(2);
    });
    expect(lastHistorySearch(stub).get('host_id')).toBe(HOST_B.id);
    expect(lastHistorySearch(stub).get('status')).toBeNull();

    fireEvent.change(within(filters()).getByRole('combobox', { name: 'Status' }), {
      target: { value: 'failed' },
    });
    await waitFor(() => {
      expect(historyCalls(stub)).toHaveLength(3);
    });
    expect(lastHistorySearch(stub).get('host_id')).toBe(HOST_B.id);
    expect(lastHistorySearch(stub).get('status')).toBe('failed');
    expectNoResolutionParams(stub);
  });

  it('asks for the chosen window and never for a step, bucket or resolution', async () => {
    const { stub } = mountPage(loadedHandlers());

    // The history opens on the 24-hour window the screen names for it.
    await waitFor(() => {
      expect(historyCalls(stub)).toHaveLength(1);
    });
    const opened = lastHistorySearch(stub);
    expect(opened.get('from')).not.toBeNull();
    expect(windowSpanMs(opened)).toBe(DAY_MS);
    expectNoResolutionParams(stub);

    fireEvent.click(within(filters()).getByRole('button', { name: 'Last 7 days' }));

    await waitFor(() => {
      expect(historyCalls(stub)).toHaveLength(2);
    });
    const widened = lastHistorySearch(stub);
    expect(windowSpanMs(widened)).toBe(WEEK_MS);
    expect(widened.get('from')).not.toBe(opened.get('from'));
    expectNoResolutionParams(stub);
  });

  it('renders the window pills compact, with no negative margin reaching past the card padding', async () => {
    const { stub } = mountPage(loadedHandlers());
    await waitFor(() => {
      expect(historyCalls(stub)).toHaveLength(1);
    });

    const picker = within(filters()).getByRole('group', { name: 'Time range' });

    // One spacing step tighter than the picker's default, so the five ranges fit
    // the card's content box at 768px without the row widening past it.
    expect(picker.style.gap).toBe(space[1]);

    const pills = within(picker).getAllByRole('button');
    expect(pills.map((pill) => pill.textContent)).toEqual(
      RANGE_OPTIONS.map((option) => option.label),
    );
    for (const pill of pills) {
      const which = pill.textContent ?? '';
      // Logical padding: React writes it through `setProperty`, so it reads back
      // by its CSS name.
      expect(pill.style.getPropertyValue('padding-inline'), `padding-inline of ${which}`).toBe(
        space[2],
      );
      expect(pill.style.fontSize, `fontSize of ${which}`).toBe(fontSizes.xs);
    }

    // The cell ends on the table's own trailing edge: no negative inline-end
    // margin lending the card's `space[5]` padding (finding
    // deployments-window-pills-negative-margin).
    const windowCell = picker.parentElement;
    expect(windowCell).not.toBeNull();
    expect(windowCell?.style.getPropertyValue('margin-inline-end')).toBe('');
    expect(windowCell?.style.getPropertyValue('margin')).toBe('');
  });

  it('reverts a host filter naming a host that has left the fleet', async () => {
    // The fleet reports both hosts until the case departs one of them, so the
    // count of fleet reads cannot decide what the list holds.
    let departed = false;
    const { stub, queryClient } = mountPage({
      'GET /api/v1/hosts': () => ({ body: departed ? [HOST_A] : [HOST_A, HOST_B] }),
      'GET /api/v1/deployments': () => ({ body: [] }),
    });

    expect(await within(filters()).findByRole('option', { name: HOST_B.name })).toBeInTheDocument();
    fireEvent.change(within(filters()).getByRole('combobox', { name: 'Filter by host' }), {
      target: { value: HOST_B.id },
    });
    await waitFor(() => {
      expect(historyCalls(stub)).toHaveLength(2);
      expect(lastHistorySearch(stub).get('host_id')).toBe(HOST_B.id);
    });

    // The fleet list refetches without that host: the filter cannot keep naming
    // a host the page no longer offers, so it falls back to every host.
    departed = true;
    void queryClient.invalidateQueries({ queryKey: ['hosts'] });

    await waitFor(() => {
      expect(within(filters()).getByRole('combobox', { name: 'Filter by host' })).toHaveValue('');
    });
    await waitFor(() => {
      expect(historyCalls(stub)).toHaveLength(3);
    });
    expect(lastHistorySearch(stub).get('host_id')).toBeNull();
    expect(within(filters()).queryByRole('option', { name: HOST_B.name })).toBeNull();
    expectNoResolutionParams(stub);
  });
});

/* ============================================================================
 * Following a deployment
 * ========================================================================== */

describe('DeploymentsPage: following a deployment', () => {
  it('follows a deployment started from the form and keeps it on screen when it finishes', async () => {
    const { stub } = mountPage({
      'GET /api/v1/hosts': () => ({ body: [HOST_A] }),
      'GET /api/v1/hosts/:id/deployment-targets': () => ({ body: [TARGET] }),
      'GET /api/v1/deployments': (call) => {
        const params = new URL(call.url).searchParams;
        // The history window holds nothing yet; the unfiltered list the output
        // panel reads holds the run the form just started.
        return { body: params.has('from') ? [] : [RUNNING_ROW] };
      },
      'POST /api/v1/deployments': () => ({
        body: { deployment_id: RUNNING_ROW.id, status: 'running' },
      }),
      'POST /api/v1/stream/tickets': () => ({ body: TICKET }),
    });

    // The form asks for a host first, then offers that host's targets.
    const deploy = region(DEPLOY_CARD);
    await within(deploy).findByRole('combobox', { name: 'Deployment target' });
    fireEvent.change(within(deploy).getByRole('combobox', { name: 'Deploy host' }), {
      target: { value: HOST_A.id },
    });
    expect(await within(deploy).findByRole('option', { name: TARGET_LABEL })).toBeInTheDocument();
    fireEvent.change(within(deploy).getByRole('combobox', { name: 'Deployment target' }), {
      target: { value: String(TARGET.id) },
    });

    fireEvent.click(within(deploy).getByRole('button', { name: DEPLOY_CARD }));

    // The confirmation names the target and the revision before anything is sent,
    // and it names the host the operator picked in the form's selector by its
    // display name rather than by its ULID (AAP 0.4.2, 0.6.2).
    const dialog = await screen.findByRole('dialog');
    expect(within(dialog).getByRole('heading', { name: `Deploy to ${HOST_A.name}?` })).toBeInTheDocument();
    expect(dialog).toHaveTextContent(TARGET_LABEL);
    expect(dialog).toHaveTextContent(`on ${HOST_A.name}.`);
    expect(dialog).toHaveTextContent('branch head');
    expect(dialog).not.toHaveTextContent(HOST_A.id);
    expect(stub.callsFor('POST', '/api/v1/deployments')).toHaveLength(0);

    fireEvent.click(within(dialog).getByRole('button', { name: DEPLOY_CARD }));

    // Only the configured target id and the idempotency key reach the wire: no
    // path, service name or command does (AAP 0.4.3).
    await waitFor(() => {
      expect(stub.callsFor('POST', '/api/v1/deployments')).toHaveLength(1);
    });
    const post = stub.callsFor('POST', '/api/v1/deployments')[0];
    if (post === undefined) {
      throw new Error('the deploy request was never sent');
    }
    const body = post.body as Record<string, unknown>;
    expect(Object.keys(body).sort()).toEqual(['host_id', 'request_id', 'target_id']);
    expect(body.host_id).toBe(HOST_A.id);
    expect(body.target_id).toBe(TARGET.id);

    // The page now follows the id the server returned: the panel leads with the
    // row's status, which is the stream panel's own card and not the loading
    // card the route shows while the list is still being read.
    await waitFor(() => {
      expect(within(region(OUTPUT_CARD)).getByText('running')).toBeInTheDocument();
    });
    await waitFor(() => {
      expect(registry.byUrl(DEPLOY_STREAM_PATH)).toBeDefined();
    });

    // The run reaches a terminal status on its own socket: the panel names the
    // outcome and stays mounted so the operator still sees the result.
    const socket = registry.byUrl(DEPLOY_STREAM_PATH);
    if (socket === undefined) {
      throw new Error('the deployment socket was never opened');
    }
    act(() => {
      socket.emitOpen();
      socket.emitMessage({ type: 'status', status: 'succeeded', to_sha: SHA_NEXT });
    });
    await waitFor(() => {
      expect(within(region(OUTPUT_CARD)).getByText('succeeded')).toBeInTheDocument();
    });
    expect(screen.getByRole('region', { name: OUTPUT_CARD })).toBeInTheDocument();
    expect(registry.byUrl(DEPLOY_STREAM_PATH)).toBeDefined();
  });

  it('follows the deployment a confirmed rollback creates', async () => {
    const { stub } = mountPage({
      'GET /api/v1/hosts': () => ({ body: [HOST_A] }),
      'GET /api/v1/hosts/:id/deployment-targets': () => ({ body: [TARGET] }),
      'GET /api/v1/deployments': (call) => {
        const params = new URL(call.url).searchParams;
        return { body: params.has('from') ? [SUCCEEDED_ROW] : [ROLLBACK_ROW] };
      },
      'POST /api/v1/deployments/:id/rollback': () => ({
        body: { deployment_id: ROLLBACK_ROW.id },
      }),
      'POST /api/v1/stream/tickets': () => ({ body: TICKET }),
    });

    const table = await within(region(HISTORY_CARD)).findByRole('table', { name: HISTORY_TABLE });
    fireEvent.click(await within(table).findByRole('button', { name: 'Roll back' }));

    // The confirmation names the host being reversed and creates a new record.
    const dialog = await screen.findByRole('dialog');
    expect(within(dialog).getByRole('heading', { name: `Roll back ${HOST_A.name}?` })).toBeInTheDocument();
    expect(stub.callsFor('POST', '/api/v1/deployments/:id/rollback')).toHaveLength(0);

    fireEvent.click(within(dialog).getByRole('button', { name: 'Roll back' }));

    await waitFor(() => {
      expect(stub.callsFor('POST', '/api/v1/deployments/:id/rollback')).toHaveLength(1);
    });
    const post = stub.callsFor('POST', '/api/v1/deployments/:id/rollback')[0];
    if (post === undefined) {
      throw new Error('the rollback request was never sent');
    }
    // The rollback request carries nothing but its idempotency key, and it
    // addresses the deployment the operator confirmed.
    expect(Object.keys(post.body as Record<string, unknown>)).toEqual(['request_id']);
    expect(post.path).toBe(`/api/v1/deployments/${String(SUCCEEDED_ROW.id)}/rollback`);

    // The page follows the rollback row's id: its progress card is on screen
    // with the new run's status, and its own socket opens for that id.
    await waitFor(() => {
      expect(within(region(OUTPUT_CARD)).getByText('running')).toBeInTheDocument();
    });
    await waitFor(() => {
      expect(registry.byUrl(ROLLBACK_STREAM_PATH)).toBeDefined();
    });
  });
});

/* ============================================================================
 * Re-anchoring the history window when this page creates a deployment (F03)
 * ========================================================================== */

describe('DeploymentsPage: creating a deployment re-anchors the history window (AAP 0.7.5)', () => {
  /** The instant the page mounts on: the window the history opens on ends here. */
  const MOUNTED_AT = Date.parse('2026-05-04T10:15:00Z');
  /** A minute later, when the operator starts the deploy or the rollback. */
  const CREATED_AT = Date.parse('2026-05-04T10:16:00Z');
  const CREATED_AT_ISO = new Date(CREATED_AT).toISOString();

  /** The row the deploy creates: it begins after the window the page opened on. */
  const STARTED_ROW: Deployment = {
    ...RUNNING_ROW,
    id: 31,
    to_sha: SHA_NEXT,
    started_at: CREATED_AT_ISO,
  };

  /** The row the rollback creates: its own record, beginning a minute after mount. */
  const ROLLED_BACK_ROW: Deployment = {
    ...ROLLBACK_ROW,
    id: 41,
    started_at: CREATED_AT_ISO,
  };

  beforeEach(() => {
    // Only `Date` is faked: the wall clock moves past a deployment's
    // `started_at` while the fetch stub, Query's notify timer and Testing
    // Library's own waits stay on real timers.
    vi.setSystemTime(MOUNTED_AT);
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  /**
   * A `GET /api/v1/deployments` handler behaving like the server: a windowed
   * history read returns only the rows whose `started_at` falls inside
   * `[from, to]`, so a window that ends before a row began cannot show it; the
   * unfiltered read `DeploymentProgress` makes returns every row.
   */
  function serverWindow(rows: readonly Deployment[]): StubHandler {
    return (call) => {
      const params = new URL(call.url).searchParams;
      const from = params.get('from');
      const to = params.get('to');
      if (from === null || to === null) {
        return { body: rows };
      }
      const start = Date.parse(from);
      const end = Date.parse(to);
      return {
        body: rows.filter((row) => {
          const startedAt = Date.parse(row.started_at);
          return startedAt >= start && startedAt <= end;
        }),
      };
    };
  }

  it('re-anchors the window after a deploy from the form so the new row enters the history', async () => {
    const { stub } = mountPage({
      'GET /api/v1/hosts': () => ({ body: [HOST_A] }),
      'GET /api/v1/hosts/:id/deployment-targets': () => ({ body: [TARGET] }),
      'GET /api/v1/deployments': serverWindow([STARTED_ROW]),
      'POST /api/v1/deployments': () => ({
        body: { deployment_id: STARTED_ROW.id, status: 'running' },
      }),
      'POST /api/v1/stream/tickets': () => ({ body: TICKET }),
    });

    // The history opens on the 24-hour window ending at mount, which predates
    // the row staged here, so the table starts empty.
    expect(await within(region(HISTORY_CARD)).findByText(EMPTY_HISTORY_MESSAGE)).toBeInTheDocument();
    await waitFor(() => {
      expect(historyCalls(stub)).toHaveLength(1);
    });
    const opened = lastHistorySearch(stub);
    expect(opened.get('to')).toBe(new Date(MOUNTED_AT).toISOString());
    expect(windowSpanMs(opened)).toBe(DAY_MS);

    // The deploy starts a minute later: the mount-time window's `to` now
    // predates the row the deploy creates.
    vi.setSystemTime(CREATED_AT);

    const deploy = region(DEPLOY_CARD);
    fireEvent.change(within(deploy).getByRole('combobox', { name: 'Deploy host' }), {
      target: { value: HOST_A.id },
    });
    expect(await within(deploy).findByRole('option', { name: TARGET_LABEL })).toBeInTheDocument();
    fireEvent.change(within(deploy).getByRole('combobox', { name: 'Deployment target' }), {
      target: { value: String(TARGET.id) },
    });
    fireEvent.click(within(deploy).getByRole('button', { name: DEPLOY_CARD }));

    const dialog = await screen.findByRole('dialog');
    fireEvent.click(within(dialog).getByRole('button', { name: DEPLOY_CARD }));
    await waitFor(() => {
      expect(stub.callsFor('POST', '/api/v1/deployments')).toHaveLength(1);
    });

    // The page re-anchored the fixed window to the instant it created the row,
    // so the next history read ends there, still spans 24 hours, and its `to`
    // covers the deployment's `started_at`.
    await waitFor(() => {
      expect(lastHistorySearch(stub).get('to')).toBe(CREATED_AT_ISO);
    });
    const reanchored = lastHistorySearch(stub);
    const to = reanchored.get('to');
    if (to === null) {
      throw new Error('the re-anchored request carried no to');
    }
    expect(Date.parse(to)).toBeGreaterThanOrEqual(Date.parse(STARTED_ROW.started_at));
    expect(windowSpanMs(reanchored)).toBe(DAY_MS);
    expect(reanchored.get('from')).toBe(new Date(CREATED_AT - DAY_MS).toISOString());
    expect(reanchored.get('host_id')).toBeNull();
    expect(reanchored.get('status')).toBeNull();

    // The row the deploy created is now rendered in the History table.
    const table = await within(region(HISTORY_CARD)).findByRole('table', { name: HISTORY_TABLE });
    expect(await within(table).findByText('running')).toBeInTheDocument();
    expect(within(table).getByText(SHA_NEXT.slice(0, 7))).toBeInTheDocument();
    expect(within(table).queryByText(EMPTY_HISTORY_MESSAGE)).toBeNull();
    expectNoResolutionParams(stub);
  });

  it('re-anchors the window after a confirmed rollback so the rollback row enters the history', async () => {
    const { stub } = mountPage({
      'GET /api/v1/hosts': () => ({ body: [HOST_A] }),
      'GET /api/v1/hosts/:id/deployment-targets': () => ({ body: [TARGET] }),
      'GET /api/v1/deployments': serverWindow([SUCCEEDED_ROW, ROLLED_BACK_ROW]),
      'POST /api/v1/deployments/:id/rollback': () => ({
        body: { deployment_id: ROLLED_BACK_ROW.id },
      }),
      'POST /api/v1/stream/tickets': () => ({ body: TICKET }),
    });

    // The window ending at mount holds the finished row but not the rollback
    // row, whose `started_at` is still a minute away.
    const table = await within(region(HISTORY_CARD)).findByRole('table', { name: HISTORY_TABLE });
    fireEvent.click(await within(table).findByRole('button', { name: 'Roll back' }));
    await waitFor(() => {
      expect(historyCalls(stub)).toHaveLength(1);
    });
    expect(lastHistorySearch(stub).get('to')).toBe(new Date(MOUNTED_AT).toISOString());
    expect(within(table).getByText('succeeded')).toBeInTheDocument();
    expect(within(table).queryByText('Rollback')).toBeNull();

    // The rollback is created a minute later, after the mount-time window's end.
    vi.setSystemTime(CREATED_AT);

    const dialog = await screen.findByRole('dialog');
    fireEvent.click(within(dialog).getByRole('button', { name: 'Roll back' }));
    await waitFor(() => {
      expect(stub.callsFor('POST', '/api/v1/deployments/:id/rollback')).toHaveLength(1);
    });

    // The re-anchored window ends at the instant the rollback row was created
    // and still spans the chosen 24 hours.
    await waitFor(() => {
      expect(lastHistorySearch(stub).get('to')).toBe(CREATED_AT_ISO);
    });
    const reanchored = lastHistorySearch(stub);
    const to = reanchored.get('to');
    if (to === null) {
      throw new Error('the re-anchored request carried no to');
    }
    expect(Date.parse(to)).toBeGreaterThanOrEqual(Date.parse(ROLLED_BACK_ROW.started_at));
    expect(windowSpanMs(reanchored)).toBe(DAY_MS);
    expect(reanchored.get('from')).toBe(new Date(CREATED_AT - DAY_MS).toISOString());

    // Both rows are in the History table: the finished deploy and the rollback
    // the operator just started.
    expect(await within(table).findByText('Rollback')).toBeInTheDocument();
    expect(within(table).getByText('running')).toBeInTheDocument();
    expect(within(table).getByText('succeeded')).toBeInTheDocument();
    // Both rows resolve their host through the fleet list.
    expect(within(table).getAllByText(HOST_A.name)).toHaveLength(2);
    expectNoResolutionParams(stub);
  });
});

/* ============================================================================
 * The history window over time
 * ========================================================================== */

describe('DeploymentsPage: the history window stays fixed between range changes (AAP 0.4.5)', () => {
  /** The instant the fake clock starts on, so a slid anchor would read a new window. */
  const NOW = Date.parse('2026-05-04T10:15:00Z');

  beforeEach(() => {
    // setup.ts resets to real timers in its own beforeEach, which runs first;
    // this one installs the fake clock the report-interval case advances.
    vi.useFakeTimers();
    vi.setSystemTime(NOW);
  });

  /** Flushes the fetch, its resolve and TanStack Query's zero-delay notify timer. */
  async function settle(): Promise<void> {
    await act(async () => {
      await vi.advanceTimersByTimeAsync(0);
    });
  }

  it('keeps its window and issues no further history request across report intervals', async () => {
    const { stub } = mountPage(loadedHandlers());
    await settle();
    await settle();

    // The history has rendered over the 24-hour window the screen opens on.
    expect(within(region(HISTORY_CARD)).getByText(EMPTY_HISTORY_MESSAGE)).toBeInTheDocument();
    expect(historyCalls(stub)).toHaveLength(1);
    const opened = lastHistorySearch(stub);
    expect(windowSpanMs(opened)).toBe(DAY_MS);

    // Three report intervals later the window has not slid: no new `from`/`to`,
    // so no new query key and no second history request. The clock itself moved,
    // so an anchor timer would have read a new instant and re-keyed the query.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(REPORT_INTERVAL_MS * 3);
    });
    await settle();

    expect(Date.now()).toBe(NOW + REPORT_INTERVAL_MS * 3);
    expect(historyCalls(stub)).toHaveLength(1);
    expect(lastHistorySearch(stub).get('from')).toBe(opened.get('from'));
    expect(lastHistorySearch(stub).get('to')).toBe(opened.get('to'));

    // The clock really advanced: the fleet list's 15 s fallback poll ran.
    expect(stub.callsFor('GET', '/api/v1/hosts').length).toBeGreaterThan(1);

    // The window the screen reported did not move either.
    expect(within(region(HISTORY_CARD)).getByText(EMPTY_HISTORY_MESSAGE)).toBeInTheDocument();
    expectNoResolutionParams(stub);
  });
});
