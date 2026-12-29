/**
 * Behavioural tests for the deployment-progress panel's id contract and its
 * missing-row states (`frontend/src/features/deployments/DeploymentProgress.tsx`;
 * AAP 0.7.3 deployment endpoints and stream socket, 0.4.5 deployment push
 * topic, 0.7.5 states that name themselves, 0.10.2 feature 7 streamed output,
 * 0.14.1 distinct visible states, 0.14.2 deterministic component tests).
 *
 * `Deployment.id` and `DeploymentAccepted.deployment_id` are numbers on the wire
 * (`api/types.ts`), and the screen that starts a deploy mounts this panel with
 * `deployment_id` straight from the accepted response. A numeric prop the
 * panel compared against the stringified row id would never match: the panel
 * would render "This deployment could not be loaded." and open no socket,
 * which is exactly what the operator would see after clicking Deploy. The cases
 * below pin both halves of the contract:
 *
 * 1. The numeric id the API returns — and the same id pre-formatted as a
 *    string — resolve the row from `GET /api/v1/deployments` and render the
 *    output panel, and the socket they open addresses
 *    `/api/v1/deployments/<id>/stream`.
 * 2. A numeric id the list does not hold, with no `initial` row to fall back
 *    on, still reaches the not-found state and mints no ticket: the miss path
 *    must survive the normalisation as well.
 *
 * A missing row is not the same thing as a deployment that does not exist. The
 * unfiltered list the panel reads is a shared cache entry the deploy and
 * rollback mutations invalidate, so a panel mounted right afterwards can meet a
 * stale cached list without the new row while its refetch is in flight. AAP
 * 0.14.1 forbids naming that state as a failure, and the cases pin all three
 * behaviours it implies: the stale-cache window shows the loading card and then
 * the row the refetch delivers, a completed post-mount read without the row
 * still shows the not-found card, and a later background refetch keeps that
 * card instead of flipping it back to loading.
 *
 * Determinism (AAP 0.14.2): each case installs its own fetch stub from
 * `test/render.tsx` and its own WebSocket registry, renders through
 * `renderWithProviders`, and resets the shared stream and session stores
 * before it starts, so no query cache, handler table, socket or topic survives
 * a case. Nothing reaches the network and the cases run on real timers.
 */
import { screen, waitFor } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';

import { queryKeys } from '../../api/queries';
import type { Deployment, DeploymentAccepted, StreamTicket } from '../../api/types';
import { resetAuthForTests } from '../../hooks/useAuth';
import { resetStreamForTests } from '../../hooks/useStream';
import { createFetchStub, installWebSocketFake, renderWithProviders } from '../../test/render';
import type { FetchStub, WebSocketFakeRegistry } from '../../test/render';
import { DeploymentProgress } from './DeploymentProgress';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** The host the deployment runs on: a ULID, as `hosts.id` is. */
const HOST_ID = '01JQZX9K3M4N5P6Q7R8S9T0V1W';

/** The deployment under test: a numeric row id on the wire (`api/types.ts`). */
const DEPLOYMENT_ID = 12;

/** A deployment id the list below does not hold, so the miss path is exercised. */
const ABSENT_DEPLOYMENT_ID = 13;

/** The accepted response `POST /api/v1/deployments` returns for this run (AAP 0.7.3). */
const ACCEPTED: DeploymentAccepted = { deployment_id: DEPLOYMENT_ID, status: 'running' };

/** The row `GET /api/v1/deployments` carries for the deployment under test. */
const DEPLOYMENT: Deployment = {
  id: DEPLOYMENT_ID,
  host_id: HOST_ID,
  target_id: 3,
  requested_by: 1,
  kind: 'deploy',
  from_sha: 'a'.repeat(40),
  to_sha: 'b'.repeat(40),
  status: 'running',
  started_at: '2026-05-04T10:15:00Z',
  finished_at: null,
  output_excerpt: null,
};

/** The single-use ticket the stubbed `POST /api/v1/stream/tickets` hands back. */
const TICKET: StreamTicket = { ticket: 't-1', expires_at: '2026-05-04T10:16:30Z' };

/** The progress socket of the deployment under test, as `wsUrl` addresses it. */
const STREAM_PATH = `/api/v1/deployments/${String(ACCEPTED.deployment_id)}/stream`;

/** The card the output panel renders, in both the found and the not-found state. */
const CARD_TITLE = 'Deployment output';

/** The badge label of the fixture row: `running` (AAP 0.7.5). */
const STATUS_LABEL = 'running';

/** The sentence the panel shows for an id neither the list nor `initial` holds. */
const NOT_FOUND_MESSAGE = 'This deployment could not be loaded.';

/** The sentence the panel shows while the row it follows has not arrived yet. */
const WAITING_MESSAGE = 'Waiting for output…';

/**
 * A deployment the cached unfiltered list holds instead of the one followed, so
 * a stale cache is genuinely missing the row rather than empty.
 */
const STALE_ROW: Deployment = {
  ...DEPLOYMENT,
  id: DEPLOYMENT_ID - 1,
  status: 'succeeded',
  finished_at: '2026-05-04T10:16:00Z',
  output_excerpt: 'deployed abc1234\n',
};

/** One form of the id a caller may hand the panel. */
interface IdForm {
  /** How the case reads in the test title. */
  readonly form: string;
  /** The prop value mounted. */
  readonly deploymentId: string | number;
}

/**
 * Both forms the panel accepts for one deployment: the number from the API and
 * the same id pre-formatted as a string (AAP 0.7.3, `api/types.ts`).
 */
const ID_FORMS: readonly IdForm[] = [
  { form: 'the numeric id the accepted response carries', deploymentId: ACCEPTED.deployment_id },
  { form: 'the same id pre-formatted as a string', deploymentId: String(ACCEPTED.deployment_id) },
];

/* ============================================================================
 * Harness
 * ========================================================================== */

let stub: FetchStub;
let registry: WebSocketFakeRegistry;

beforeEach(() => {
  // Both stores are module-scoped singletons: the stream hook keeps the held
  // topics and the session hook keeps the token, so neither may carry over.
  resetAuthForTests();
  resetStreamForTests();
  registry = installWebSocketFake();
});

afterEach(() => {
  resetStreamForTests();
  resetAuthForTests();
  registry.uninstall();
});

/** The cold-start bootstrap every case answers the same way: no session cookie. */
const UNAUTHENTICATED_REFRESH = {
  status: 401,
  body: { error: { code: 'unauthenticated', message: 'no session', details: {} } },
};

/**
 * Installs the fetch double one case needs: the session bootstrap, the
 * deployment list and the ticket mint.
 *
 * `useStream()` reads the session through `useAuth()`, whose bootstrap asks
 * `POST /api/v1/auth/refresh`. Answering it with a refusal is the normal cold
 * start with no cookie, so the shared dashboard socket never opens and the
 * only socket a case can see is the deployment's own.
 */
function installStub(deployments: readonly Deployment[]): FetchStub {
  stub = createFetchStub({
    'POST /api/v1/auth/refresh': () => UNAUTHENTICATED_REFRESH,
    'GET /api/v1/deployments': () => ({ body: deployments }),
    'POST /api/v1/stream/tickets': () => ({ body: TICKET }),
  });
  stub.install();
  return stub;
}

/**
 * A promise a case settles explicitly, so it can hold a list read open and
 * observe the panel while the refetch is still in flight.
 */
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

/* ============================================================================
 * The id contract
 * ========================================================================== */

describe('DeploymentProgress: the deployment id the API returns', () => {
  it.each(ID_FORMS)('resolves the row and streams it for $form', async ({ deploymentId }) => {
    const fetchStub = installStub([DEPLOYMENT]);

    renderWithProviders(<DeploymentProgress deploymentId={deploymentId} />);

    // The output panel is up — the row's status badge is rendered only by the
    // stream panel, never by the not-found branch — and the miss sentence is
    // absent once the list has answered.
    expect(await screen.findByText(STATUS_LABEL)).toBeInTheDocument();
    expect(screen.getByRole('heading', { name: CARD_TITLE })).toBeInTheDocument();
    expect(screen.queryByText(NOT_FOUND_MESSAGE)).toBeNull();

    // The id reached the socket in its string form, carrying the minted ticket.
    await waitFor(() => {
      expect(registry.instances).toHaveLength(1);
    });
    const socket = registry.byUrl(STREAM_PATH);
    expect(socket?.url).toContain(`${STREAM_PATH}?ticket=${TICKET.ticket}`);
    expect(fetchStub.callsFor('POST', '/api/v1/stream/tickets')).toHaveLength(1);
  });

  it('falls to the not-found state for a numeric id the list does not hold', async () => {
    const fetchStub = installStub([DEPLOYMENT]);

    renderWithProviders(<DeploymentProgress deploymentId={ABSENT_DEPLOYMENT_ID} />);

    // The list holds the other deployment, so the miss proves the id is
    // compared rather than any row being taken.
    expect(await screen.findByText(NOT_FOUND_MESSAGE)).toBeInTheDocument();
    expect(screen.queryByText(STATUS_LABEL)).toBeNull();
    // Nothing to stream: no ticket is minted and no socket is opened.
    expect(fetchStub.callsFor('POST', '/api/v1/stream/tickets')).toHaveLength(0);
    expect(registry.instances).toHaveLength(0);
  });
});

/* ============================================================================
 * A row the list has not delivered yet
 * ========================================================================== */

describe('DeploymentProgress: a row the unfiltered list has not delivered yet', () => {
  it('shows the loading card while the mount refetch of a stale cached list is in flight', async () => {
    const gate = deferred();
    const fetchStub = createFetchStub({
      'POST /api/v1/auth/refresh': () => UNAUTHENTICATED_REFRESH,
      'GET /api/v1/deployments': async () => {
        await gate.promise;
        return { body: [DEPLOYMENT] };
      },
      'POST /api/v1/stream/tickets': () => ({ body: TICKET }),
    });
    fetchStub.install();

    // The unfiltered list a previous read cached, without the deployment a
    // deploy or a rollback just created: what this panel meets when it mounts
    // after that mutation and the invalidation refetch has not landed yet.
    renderWithProviders(<DeploymentProgress deploymentId={DEPLOYMENT_ID} />, {
      seed: (queryClient) => {
        queryClient.setQueryData(queryKeys.deployments({}), [STALE_ROW]);
      },
    });

    // Nothing has been proven absent yet, so the loading card stands where the
    // error card would tell the operator the deployment could not be loaded.
    expect(screen.getByText(WAITING_MESSAGE)).toBeInTheDocument();
    expect(screen.queryByText(NOT_FOUND_MESSAGE)).toBeNull();
    expect(fetchStub.callsFor('POST', '/api/v1/stream/tickets')).toHaveLength(0);
    expect(registry.instances).toHaveLength(0);

    await waitFor(() => {
      expect(fetchStub.callsFor('GET', '/api/v1/deployments')).toHaveLength(1);
    });
    // The mount refetch is under way and still has not answered: the loading
    // card holds for its whole flight.
    expect(screen.getByText(WAITING_MESSAGE)).toBeInTheDocument();
    expect(screen.queryByText(NOT_FOUND_MESSAGE)).toBeNull();

    gate.resolve();

    // The refetch delivered the row, so the stream panel takes the loading
    // card's place and the deployment's socket opens for it.
    expect(await screen.findByText(STATUS_LABEL)).toBeInTheDocument();
    expect(screen.getByRole('heading', { name: CARD_TITLE })).toBeInTheDocument();
    expect(screen.queryByText(NOT_FOUND_MESSAGE)).toBeNull();
    await waitFor(() => {
      expect(registry.byUrl(STREAM_PATH)).toBeDefined();
    });
    expect(fetchStub.callsFor('POST', '/api/v1/stream/tickets')).toHaveLength(1);
  });

  it('keeps the not-found card when a later background refetch is in flight', async () => {
    const gate = deferred();
    let reads = 0;
    const fetchStub = createFetchStub({
      'POST /api/v1/auth/refresh': () => UNAUTHENTICATED_REFRESH,
      'GET /api/v1/deployments': async () => {
        reads += 1;
        if (reads > 1) {
          await gate.promise;
        }
        return { body: [STALE_ROW] };
      },
      'POST /api/v1/stream/tickets': () => ({ body: TICKET }),
    });
    fetchStub.install();

    const { queryClient } = renderWithProviders(
      <DeploymentProgress deploymentId={DEPLOYMENT_ID} />,
    );

    // The mount read completed after the observer mounted and the row is not in
    // it: only now does the panel say the deployment could not be loaded.
    expect(await screen.findByText(NOT_FOUND_MESSAGE)).toBeInTheDocument();
    expect(screen.queryByText(WAITING_MESSAGE)).toBeNull();

    // A background refetch — the push invalidation or a poll — starts and does
    // not answer. The absence was already proven, so the card stays put instead
    // of flickering back to the waiting state.
    void queryClient.invalidateQueries({ queryKey: ['deployments'] });
    await waitFor(() => {
      expect(fetchStub.callsFor('GET', '/api/v1/deployments')).toHaveLength(2);
    });
    expect(screen.getByText(NOT_FOUND_MESSAGE)).toBeInTheDocument();
    expect(screen.queryByText(WAITING_MESSAGE)).toBeNull();

    gate.resolve();
    await waitFor(() => {
      expect(fetchStub.callsFor('GET', '/api/v1/deployments')).toHaveLength(2);
      expect(screen.getByText(NOT_FOUND_MESSAGE)).toBeInTheDocument();
    });
    expect(screen.queryByText(WAITING_MESSAGE)).toBeNull();
    expect(fetchStub.callsFor('POST', '/api/v1/stream/tickets')).toHaveLength(0);
    expect(registry.instances).toHaveLength(0);
  });
});
