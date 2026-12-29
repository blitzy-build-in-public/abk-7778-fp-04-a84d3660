/**
 * Behavioural tests for the deployment-progress panel's id contract
 * (`frontend/src/features/deployments/DeploymentProgress.tsx`; AAP 0.7.3
 * deployment endpoints and stream socket, 0.4.5 deployment push topic, 0.10.2
 * feature 7 streamed output, 0.14.2 deterministic component tests).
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
 * Determinism (AAP 0.14.2): each case installs its own fetch stub from
 * `test/render.tsx` and its own WebSocket registry, renders through
 * `renderWithProviders`, and resets the shared stream and session stores
 * before it starts, so no query cache, handler table, socket or topic survives
 * a case. Nothing reaches the network and the cases run on real timers.
 */
import { screen, waitFor } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';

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
    'POST /api/v1/auth/refresh': () => ({
      status: 401,
      body: { error: { code: 'unauthenticated', message: 'no session', details: {} } },
    }),
    'GET /api/v1/deployments': () => ({ body: deployments }),
    'POST /api/v1/stream/tickets': () => ({ body: TICKET }),
  });
  stub.install();
  return stub;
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
