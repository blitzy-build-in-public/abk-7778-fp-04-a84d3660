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
 * A deployment that reaches a terminal status while its output socket is still
 * CONNECTING is not aborted. Closing a connecting socket fails the handshake in
 * the browser and discards the excerpt and terminal status frame the server
 * replays to every new socket (AAP 0.7.3), so the socket is left to open, the
 * replay is rendered without the polled-excerpt label, and the socket is closed
 * with 1000 once open — both when the status poll reports the terminal row and
 * when the panel unmounts mid-handshake.
 *
 * A deployment the progress socket reports as not found ends the stream at
 * once. The socket closes an accepted connection with `4404` when the id names
 * no deployment (`backend/app/api/routes_deployments.py`); the panel treats
 * that as terminal, names the deployment-not-found state, offers no Reconnect
 * control, never retries and never falls back to poll-only, while the row's
 * stored excerpt still renders (AAP 0.4.5, 0.7.5, 0.14.1).
 *
 * A finished run's summary line reports the duration the shared formatter
 * (`format.ts`) gives, and never a figure of its own: a run that finished inside
 * its first second reads `Duration <1s`, and a run of about a second reads
 * `Duration 1s` — the same strings the history table and the host tab's
 * current-commit card print for the same record (AAP 0.7.5).
 *
 * Determinism (AAP 0.14.2): each case installs its own fetch stub from
 * `test/render.tsx` and its own WebSocket registry, renders through
 * `renderWithProviders`, and resets the shared stream and session stores
 * before it starts, so no query cache, handler table, socket or topic survives
 * a case. Nothing reaches the network and the cases run on real timers.
 */
import { act, screen, waitFor } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';

import { queryKeys } from '../../api/queries';
import type { Deployment, DeploymentAccepted, StreamTicket } from '../../api/types';
import { resetAuthForTests } from '../../hooks/useAuth';
import { resetStreamForTests } from '../../hooks/useStream';
import { createFetchStub, installWebSocketFake, renderWithProviders, seedSessionHint } from '../../test/render';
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

/**
 * The row the list reports once a 0-second run has finished: `succeeded` with a
 * stored excerpt, so the panel would fall back to the excerpt if the socket
 * never delivered a frame.
 */
const TERMINAL_ROW: Deployment = {
  ...DEPLOYMENT,
  to_sha: 'c'.repeat(40),
  status: 'succeeded',
  finished_at: '2026-05-04T10:15:01Z',
  output_excerpt: 'stored excerpt line\n',
};

/** The label the panel shows above output it took from the stored excerpt. */
const FALLBACK_LABEL = 'output so far (from status polling)';

/** The sentence the panel shows when the progress socket reports the row missing. */
const DEPLOYMENT_NOT_FOUND_NOTICE = 'This deployment was not found — live output is unavailable.';

/** Close code the progress socket sends when the deployment id names no row. */
const CLOSE_DEPLOYMENT_NOT_FOUND = 4404;

/** The poll-only notice and its reconnect control, neither of which `4404` may show. */
const POLL_ONLY_NOTICE = 'Live output unavailable — status is polling every 10 s.';
const RECONNECT_LABEL = 'Reconnect live output';

/** The stream-lost toast, whose "status still polling" claim is false for a missing row. */
const STREAM_LOST_TOAST = 'Live output disconnected — status still polling';

/**
 * How long a case waits past the first retry delay: `RETRY_BASE_MS` is 1 s with
 * ±20 % jitter, so a panel that retried would have minted a second ticket and
 * opened a second socket inside this window.
 */
const FIRST_RETRY_WINDOW_MS = 1300;

/** One line the server streams over the progress socket (AAP 0.7.3). */
const STREAMED_LINE = 'deploy: pulled origin/main and restarted demo.service';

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

/**
 * A row still `running` whose stored excerpt is the only output the panel can
 * show once its socket settles without having delivered a frame.
 */
const RUNNING_EXCERPT_ROW: Deployment = {
  ...DEPLOYMENT,
  output_excerpt: 'stored excerpt line\n',
};

/**
 * The durations the finished-run summary must report beside the shared
 * formatter's label: the sub-second run both reviews found reading `Duration 1s`
 * here and `0s` in the history row, and a run of about a second.
 */
const FINISHED_DURATION_CASES: readonly {
  readonly label: string;
  readonly finishedAt: string;
  readonly expected: string;
}[] = [
  { label: 'a sub-second run', finishedAt: '2026-05-04T10:15:00.533Z', expected: '<1s' },
  { label: 'a run of about a second', finishedAt: '2026-05-04T10:15:01.019Z', expected: '1s' },
];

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
  seedSessionHint();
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

/* ============================================================================
 * A terminal status while the output socket is still connecting
 * ========================================================================== */

describe('DeploymentProgress: a terminal status while the socket is still connecting', () => {
  it('leaves the connecting socket to stream the finished run and its replay', async () => {
    let reads = 0;
    const fetchStub = createFetchStub({
      'POST /api/v1/auth/refresh': () => UNAUTHENTICATED_REFRESH,
      'GET /api/v1/deployments': () => {
        reads += 1;
        return { body: [reads === 1 ? DEPLOYMENT : TERMINAL_ROW] };
      },
      'POST /api/v1/stream/tickets': () => ({ body: TICKET }),
    });
    fetchStub.install();

    const { queryClient } = renderWithProviders(
      <DeploymentProgress deploymentId={DEPLOYMENT_ID} />,
    );

    expect(await screen.findByText(STATUS_LABEL)).toBeInTheDocument();
    await waitFor(() => {
      expect(registry.byUrl(STREAM_PATH)).toBeDefined();
    });
    const socket = registry.byUrl(STREAM_PATH);
    if (socket === undefined) {
      throw new Error('the deployment socket was never opened');
    }
    expect(socket.readyState).toBe(socket.CONNECTING);

    // The 0-second run reached its terminal status in the list while the
    // handshake was still in flight.
    await queryClient.invalidateQueries({ queryKey: ['deployments'] });
    expect(await screen.findByText('succeeded')).toBeInTheDocument();
    expect(socket.readyState).toBe(socket.CONNECTING);

    // A socket in CONNECTING is not aborted: closing it there fails the
    // handshake in the browser and throws the server's replay away.
    expect(socket.closeCalls).toHaveLength(0);

    // The handshake completes and the server replays the run's output and its
    // terminal status frame (AAP 0.7.3).
    act(() => {
      socket.emitOpen();
      socket.emitMessage({ type: 'output', line: STREAMED_LINE, stream: 'stdout' });
      socket.emitMessage({ type: 'status', status: 'succeeded', to_sha: TERMINAL_ROW.to_sha });
    });

    expect(await screen.findByText(STREAMED_LINE)).toBeInTheDocument();
    expect(screen.queryByText(FALLBACK_LABEL)).toBeNull();
    expect(socket.closeCalls).toEqual([{ code: 1000, reason: '' }]);
  });

  it('closes a connecting socket only once it opens when the panel unmounts', async () => {
    const fetchStub = installStub([DEPLOYMENT]);
    const { unmount } = renderWithProviders(
      <DeploymentProgress deploymentId={DEPLOYMENT_ID} />,
    );

    expect(await screen.findByText(STATUS_LABEL)).toBeInTheDocument();
    await waitFor(() => {
      expect(registry.byUrl(STREAM_PATH)).toBeDefined();
    });
    const socket = registry.byUrl(STREAM_PATH);
    if (socket === undefined) {
      throw new Error('the deployment socket was never opened');
    }
    expect(socket.readyState).toBe(socket.CONNECTING);
    expect(fetchStub.callsFor('POST', '/api/v1/stream/tickets')).toHaveLength(1);

    // The panel goes away mid-handshake: the socket is not aborted, and its
    // close waits for the open it then makes with the same code.
    unmount();
    expect(socket.closeCalls).toHaveLength(0);

    act(() => {
      socket.emitOpen();
    });
    expect(socket.closeCalls).toEqual([{ code: 1000, reason: '' }]);
  });
});

/* ============================================================================
 * A deployment the progress socket reports as not found
 * ========================================================================== */

describe('DeploymentProgress: a deployment the progress socket reports as not found', () => {
  it('ends the stream with its own notice and never retries or polls', async () => {
    const fetchStub = installStub([DEPLOYMENT]);

    renderWithProviders(<DeploymentProgress deploymentId={DEPLOYMENT_ID} />);

    expect(await screen.findByText(STATUS_LABEL)).toBeInTheDocument();
    await waitFor(() => {
      expect(registry.byUrl(STREAM_PATH)).toBeDefined();
    });
    const socket = registry.byUrl(STREAM_PATH);
    if (socket === undefined) {
      throw new Error('the deployment socket was never opened');
    }
    expect(fetchStub.callsFor('POST', '/api/v1/stream/tickets')).toHaveLength(1);

    // The server accepted the socket and then found no deployment for the id
    // (close 4404): the panel names that state instead of treating the close
    // as a dropped connection.
    act(() => {
      socket.emitOpen();
      socket.emitClose(CLOSE_DEPLOYMENT_NOT_FOUND);
    });

    const notice = await screen.findByText(DEPLOYMENT_NOT_FOUND_NOTICE);
    expect(notice).toHaveAttribute('role', 'status');

    // Not the poll-only fallback: no Reconnect control, and no stream-lost
    // toast claiming the status is still polling.
    expect(screen.queryByText(POLL_ONLY_NOTICE)).toBeNull();
    expect(screen.queryByRole('button', { name: RECONNECT_LABEL })).toBeNull();
    expect(screen.queryByText(STREAM_LOST_TOAST)).toBeNull();

    // Nothing retries: past the first backoff delay no second ticket has been
    // minted and no second socket has been opened.
    await act(async () => {
      await new Promise<void>((resolve) => {
        setTimeout(resolve, FIRST_RETRY_WINDOW_MS);
      });
    });
    expect(fetchStub.callsFor('POST', '/api/v1/stream/tickets')).toHaveLength(1);
    expect(registry.instances).toHaveLength(1);
  });

  it('still renders the stored excerpt under the missing notice', async () => {
    const fetchStub = installStub([RUNNING_EXCERPT_ROW]);

    renderWithProviders(<DeploymentProgress deploymentId={DEPLOYMENT_ID} />);

    expect(await screen.findByText(STATUS_LABEL)).toBeInTheDocument();
    await waitFor(() => {
      expect(registry.byUrl(STREAM_PATH)).toBeDefined();
    });
    const socket = registry.byUrl(STREAM_PATH);
    if (socket === undefined) {
      throw new Error('the deployment socket was never opened');
    }

    act(() => {
      socket.emitOpen();
      socket.emitClose(CLOSE_DEPLOYMENT_NOT_FOUND);
    });

    // The socket settled in the missing state, so the row's stored excerpt is
    // the output the operator sees (AAP 0.4.5).
    expect(await screen.findByText(DEPLOYMENT_NOT_FOUND_NOTICE)).toBeInTheDocument();
    expect(await screen.findByText(FALLBACK_LABEL)).toBeInTheDocument();
    expect(screen.getByText('stored excerpt line')).toBeInTheDocument();
    expect(fetchStub.callsFor('POST', '/api/v1/stream/tickets')).toHaveLength(1);
    expect(registry.instances).toHaveLength(1);
  });
});

/* ============================================================================
 * A finished run's duration
 * ========================================================================== */

describe("DeploymentProgress: a finished run's duration", () => {
  it.each(FINISHED_DURATION_CASES)(
    'reports $expected in the summary for $label',
    async ({ finishedAt, expected }) => {
      installStub([{ ...TERMINAL_ROW, finished_at: finishedAt }]);

      renderWithProviders(<DeploymentProgress deploymentId={DEPLOYMENT_ID} />);

      // The list already holds the finished row, so the summary line is on
      // screen without a frame from the socket — and reads exactly what the
      // shared formatter gives for this record's span.
      expect(await screen.findByText(`Duration ${expected}`)).toBeInTheDocument();
    },
  );
});
