/**
 * Behavioural tests for `ContainerActions.tsx` — the allowlisted lifecycle
 * controls for one container, their confirmation dialogs and the toast each
 * attempt leaves (AAP 0.4.3, 0.6.2, 0.7.3, 0.7.5, 0.14.2).
 *
 * The component is the whole reach the browser has into a host's Docker
 * daemon, so what is pinned here is the wiring an operator meets:
 *
 * 1. Availability follows the daemon's own state: `Start` is inert with its
 *    reason while the container runs, `Stop` while it does not, and the reason
 *    reaches assistive technology through the disabled control's `title` and
 *    the visible caption its `aria-describedby` points at.
 * 2. `Start` fires with no confirmation because it takes nothing away; `Stop`
 *    and `Restart` are gated behind `ConfirmDialog` (AAP 0.6.2), so a cancelled
 *    dialog sends nothing and a confirmed one sends exactly one
 *    `POST /api/v1/hosts/{id}/containers/{cid}/actions` carrying `{action}`.
 * 3. The success toast names the verb and the container and never the audit row
 *    id, which stays on the response `onResult` receives.
 * 4. Every failure is visible and claims nothing about success: the host's
 *    rejection, the wait a `429` asked for, the role sentence and the neutral
 *    sentence for a fault that reported no usable reason (AAP 0.7.5, 0.14.1).
 * 5. A viewer reads the role reason instead of facing a dead control, and the
 *    Logs control exists only when the parent hands it an `onOpenLogs`.
 *
 * Determinism (AAP 0.14.2): each case installs its own fetch stub through
 * `test/render.tsx` and renders through `renderWithProviders`, so no query
 * cache, no route entry and no handler table outlives it; the session store the
 * role gate reads is reset around every case; the cases run on real timers, read
 * no clock and reach no network beyond the stub.
 */
import { fireEvent, screen, waitFor, within } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import type { AuthUser, Container, ContainerActionResponse } from '../../api/types';
import { resetAuthForTests } from '../../hooks/useAuth';
import { createFetchStub, renderWithProviders, seedSessionHint } from '../../test/render';
import type { FetchStub, FetchStubHandlers, StubHandler } from '../../test/render';
import { ContainerActions } from './ContainerActions';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** The host the container runs on: a ULID, as `hosts.id` is. */
const HOST_ID = '01J9Z0HOST0000000000000001';

/** The container every case acts on. */
const CONTAINER_ID = 'c0n71a1ner00000000000001';
const CONTAINER_NAME = 'fleetview-edge';

/** The handler key and the path the actions endpoint answers on (AAP 0.7.3). */
const ACTIONS_HANDLER_KEY = 'POST /api/v1/hosts/:id/containers/:cid/actions';
const ACTIONS_PATH = `/api/v1/hosts/${HOST_ID}/containers/${CONTAINER_ID}/actions`;

/** The `host_actions` row id the control plane records and returns (AAP 0.4.3). */
const AUDIT_ID = 57;

/** The accessible names of the controls this component renders. */
const START_NAME = `Start ${CONTAINER_NAME}`;
const STOP_NAME = 'Stop';
const RESTART_NAME = 'Restart';
const LOGS_NAME = `View logs for ${CONTAINER_NAME}`;

/** The reasons the unavailable verb states, and the reason a viewer reads (AAP 0.7.5). */
const ALREADY_RUNNING_REASON = 'Container is already running';
const NOT_RUNNING_REASON = 'Container is not running';
const OPERATOR_REASON = 'Requires the operator role';

/** The signed-in operator the controls gate on. */
const OPERATOR: AuthUser = { id: 7, email: 'operator@fleetview.local', role: 'operator' };

/** The signed-in viewer: read-only, so the gate names the role instead of mounting controls. */
const VIEWER: AuthUser = { id: 8, email: 'viewer@fleetview.local', role: 'viewer' };

/** One container as the host reports it, in the daemon's own state string. */
function containerIn(state: string): Container {
  return {
    id: CONTAINER_ID,
    name: CONTAINER_NAME,
    image: 'nginx:1.27',
    state,
    status: state === 'running' ? 'Up 4 minutes' : 'Exited (0) 2 minutes ago',
    ports: [],
    labels: {},
  };
}

/** The fixture container in the two states one of the lifecycle verbs is unavailable in. */
const RUNNING = containerIn('running');
const STOPPED = containerIn('exited');

/** One actions answer: the container as the daemon now reports it and the audit row. */
function actionResponse(container: Container): ContainerActionResponse {
  return { container, audit_id: AUDIT_ID };
}

/** The uniform error envelope the API sends on a non-2xx response (AAP 0.7.3). */
function errorEnvelope(code: string, message: string): object {
  return { error: { code, message, details: {} } };
}

/** The two verbs that interrupt a container's processes, so they are confirmed (AAP 0.6.2). */
interface DestructiveCase {
  readonly verb: 'stop' | 'restart';
  /** The row control and the dialog's confirm label: both carry the verb itself. */
  readonly controlName: string;
  readonly dialogTitle: string;
  /** The toast sentence a confirmed action reports. */
  readonly successSentence: string;
}

const DESTRUCTIVE_CASES: readonly DestructiveCase[] = [
  {
    verb: 'stop',
    controlName: STOP_NAME,
    dialogTitle: 'Stop container',
    successSentence: `Stopped ${CONTAINER_NAME}`,
  },
  {
    verb: 'restart',
    controlName: RESTART_NAME,
    dialogTitle: 'Restart container',
    successSentence: `Restarted ${CONTAINER_NAME}`,
  },
];

/** One way an action can fail, the answer that produces it and the sentence it earns. */
interface FailureCase {
  readonly label: string;
  readonly respond: StubHandler;
  readonly expected: string;
}

const FAILURE_CASES: readonly FailureCase[] = [
  {
    label: 'a 422 whose validation refused the request',
    respond: () => ({ status: 422, body: errorEnvelope('validation_error', 'unknown_container.') }),
    expected: 'The host rejected the request: unknown_container.',
  },
  {
    label: 'a 429 that asked for a wait',
    respond: () => ({
      status: 429,
      body: errorEnvelope('rate_limited', 'Too many requests'),
      headers: { 'Retry-After': '12' },
    }),
    expected: 'Rate limited — retry in 12s.',
  },
  {
    label: 'a 403 the server answered a role change with',
    respond: () => ({ status: 403, body: errorEnvelope('forbidden', 'Forbidden') }),
    expected: 'The operator role is required to act on a container.',
  },
  {
    label: 'a 503 whose server reported the agent did not answer',
    respond: () => ({
      status: 503,
      body: errorEnvelope('internal_error', 'The agent did not answer.'),
    }),
    expected: 'The host did not accept the action: The agent did not answer.',
  },
  {
    label: 'a 500 that carried no error envelope to quote',
    respond: () => ({ status: 500 }),
    expected: 'The host did not accept the action.',
  },
  {
    label: 'a request that never reached the control plane',
    respond: () => {
      throw new Error('socket hang up');
    },
    expected: 'The host did not accept the action.',
  },
];

/* ============================================================================
 * Harness
 * ========================================================================== */

/** Answers the session bootstrap the role gate triggers: refresh cookie then `/auth/me`. */
function sessionHandlers(user: AuthUser): FetchStubHandlers {
  return {
    'POST /api/v1/auth/refresh': () => ({
      body: { access_token: 'test-access-token', expires_in: 900 },
    }),
    'GET /api/v1/auth/me': () => ({ body: user }),
  };
}

/** Installs a fetch stub with the session handlers plus the case's own routes. */
function installStub(extra: FetchStubHandlers, user: AuthUser = OPERATOR): FetchStub {
  const stub = createFetchStub({ ...sessionHandlers(user), ...extra });
  stub.install();
  return stub;
}

/** A stub whose actions endpoint answers with `respond`, for the signed-in `user`. */
function installActionStub(respond: StubHandler, user: AuthUser = OPERATOR): FetchStub {
  return installStub({ [ACTIONS_HANDLER_KEY]: respond }, user);
}

beforeEach(() => {
  resetAuthForTests();
  seedSessionHint();
});

afterEach(() => {
  resetAuthForTests();
  // The stub is installed with `vi.stubGlobal`, so removing it here keeps a
  // later case from answering through this one's handler table.
  vi.unstubAllGlobals();
});

/* ============================================================================
 * Availability: the daemon's state decides which verb is unavailable
 * ========================================================================== */

describe('ContainerActions: the container state decides which verb is unavailable', () => {
  it('disables Start on a running container, names the reason, and sends nothing when it is clicked', async () => {
    const onResult = vi.fn<(result: ContainerActionResponse) => void>();
    const stub = installActionStub(() => ({ body: actionResponse(RUNNING) }));
    renderWithProviders(
      <ContainerActions hostId={HOST_ID} container={RUNNING} onResult={onResult} />,
    );

    const start = await screen.findByRole('button', { name: START_NAME });

    expect(start).toBeDisabled();
    expect(start).toHaveAttribute('title', ALREADY_RUNNING_REASON);
    expect(start).toHaveAccessibleDescription(ALREADY_RUNNING_REASON);
    // The reason is the visible caption beneath the row, pointed at by the
    // disabled control's own `aria-describedby`.
    const caption = screen.getByText(ALREADY_RUNNING_REASON);
    expect(caption).toBeVisible();
    expect(start).toHaveAttribute('aria-describedby', caption.id);
    // The two verbs that are available for a running container stay usable.
    expect(screen.getByRole('button', { name: STOP_NAME })).toBeEnabled();
    expect(screen.getByRole('button', { name: RESTART_NAME })).toBeEnabled();

    fireEvent.click(start);

    expect(stub.callsFor('POST', ACTIONS_PATH)).toHaveLength(0);
    expect(screen.queryByRole('status')).toBeNull();
    expect(onResult).not.toHaveBeenCalled();
  });

  it('disables Stop on a stopped container with its reason, and Start sends {action:start} at once', async () => {
    const response = actionResponse(RUNNING);
    const onResult = vi.fn<(result: ContainerActionResponse) => void>();
    const stub = installActionStub(() => ({ body: response }));
    const { container } = renderWithProviders(
      <ContainerActions hostId={HOST_ID} container={STOPPED} onResult={onResult} />,
    );

    const stop = await screen.findByRole('button', { name: STOP_NAME });

    expect(stop).toBeDisabled();
    expect(stop).toHaveAttribute('title', NOT_RUNNING_REASON);
    expect(stop).toHaveAccessibleDescription(NOT_RUNNING_REASON);
    const caption = screen.getByText(NOT_RUNNING_REASON);
    expect(caption).toBeVisible();
    expect(stop).toHaveAttribute('aria-describedby', caption.id);

    const start = screen.getByRole('button', { name: START_NAME });
    expect(start).toBeEnabled();

    fireEvent.click(start);

    await waitFor(() => {
      expect(stub.callsFor('POST', ACTIONS_PATH)).toHaveLength(1);
    });
    // Start takes nothing away, so no confirmation stands between it and the
    // request (AAP 0.6.2).
    expect(screen.queryByRole('dialog')).toBeNull();
    const [call] = stub.callsFor('POST', ACTIONS_PATH);
    expect(call?.body).toEqual({ action: 'start' });

    const toast = await screen.findByRole('status');
    expect(toast).toHaveTextContent(`Started ${CONTAINER_NAME}`);
    // The audit row id is the server's record, never operator-facing copy.
    expect(toast).not.toHaveTextContent(String(AUDIT_ID));
    // The toast mounts at body level, not inside the action cell: the pinned
    // ACTIONS column is a `position: sticky; z-index: 10` stacking context, so a
    // fixed toast inside it would paint beneath every later row's pinned cell.
    expect(container.contains(toast)).toBe(false);
    expect(document.body.contains(toast)).toBe(true);

    await waitFor(() => {
      expect(onResult).toHaveBeenCalledWith(response);
    });
    expect(onResult).toHaveBeenCalledTimes(1);
    expect(stub.callsFor('POST', ACTIONS_PATH)).toHaveLength(1);
  });
});

/* ============================================================================
 * Destructive verbs: the confirmation dialog is the gate
 * ========================================================================== */

describe('ContainerActions: Stop and Restart are confirmed before a request leaves the page', () => {
  it.each(DESTRUCTIVE_CASES)(
    'opens the "$dialogTitle" dialog for $verb and sends nothing when it is cancelled',
    async ({ controlName, dialogTitle }) => {
      const stub = installActionStub(() => ({ body: actionResponse(RUNNING) }));
      renderWithProviders(<ContainerActions hostId={HOST_ID} container={RUNNING} />);

      fireEvent.click(await screen.findByRole('button', { name: controlName }));

      const dialog = await screen.findByRole('dialog', { name: dialogTitle });
      // The dialog names the container and the signals its processes receive.
      expect(dialog).toHaveTextContent(CONTAINER_NAME);
      expect(stub.callsFor('POST', ACTIONS_PATH)).toHaveLength(0);

      fireEvent.click(within(dialog).getByRole('button', { name: 'Cancel' }));

      await waitFor(() => {
        expect(screen.queryByRole('dialog')).toBeNull();
      });
      expect(stub.callsFor('POST', ACTIONS_PATH)).toHaveLength(0);
      expect(screen.queryByRole('status')).toBeNull();
    },
  );

  it.each(DESTRUCTIVE_CASES)(
    'sends {action:$verb} once on confirm, closes the dialog and toasts "$successSentence"',
    async ({ verb, controlName, dialogTitle, successSentence }) => {
      // The daemon's own answer: a stop leaves the container stopped, a restart
      // leaves it running again.
      const response = actionResponse(verb === 'stop' ? STOPPED : RUNNING);
      const onResult = vi.fn<(result: ContainerActionResponse) => void>();
      const stub = installActionStub(() => ({ body: response }));
      renderWithProviders(
        <ContainerActions hostId={HOST_ID} container={RUNNING} onResult={onResult} />,
      );

      fireEvent.click(await screen.findByRole('button', { name: controlName }));
      const dialog = await screen.findByRole('dialog', { name: dialogTitle });
      fireEvent.click(within(dialog).getByRole('button', { name: controlName }));

      await waitFor(() => {
        expect(stub.callsFor('POST', ACTIONS_PATH)).toHaveLength(1);
      });
      expect(stub.callsFor('POST', ACTIONS_PATH)[0]?.body).toEqual({ action: verb });

      const toast = await screen.findByRole('status');
      expect(toast).toHaveTextContent(successSentence);
      expect(toast).not.toHaveTextContent(String(AUDIT_ID));
      await waitFor(() => {
        expect(screen.queryByRole('dialog')).toBeNull();
      });
      expect(onResult).toHaveBeenCalledWith(response);
      expect(stub.callsFor('POST', ACTIONS_PATH)).toHaveLength(1);
    },
  );
});

/* ============================================================================
 * Failure mapping: every failure is visible and claims no success
 * ========================================================================== */

describe('ContainerActions: a failed action is visible and claims no success', () => {
  it.each(FAILURE_CASES)(
    'answers $label with "$expected"',
    async ({ respond, expected }) => {
      const stub = installActionStub(respond);
      const onResult = vi.fn<(result: ContainerActionResponse) => void>();
      renderWithProviders(
        <ContainerActions hostId={HOST_ID} container={STOPPED} onResult={onResult} />,
      );

      fireEvent.click(await screen.findByRole('button', { name: START_NAME }));

      const toast = await screen.findByRole('status');
      expect(toast).toHaveTextContent(expected);
      // The failure sentence is the whole outcome: nothing claims success and
      // the parent receives no result to act on.
      expect(screen.queryByText(`Started ${CONTAINER_NAME}`)).toBeNull();
      expect(onResult).not.toHaveBeenCalled();
      // A refused or failed action is not retried.
      expect(stub.callsFor('POST', ACTIONS_PATH)).toHaveLength(1);
    },
  );
});

/* ============================================================================
 * Role gate: a viewer reads the reason instead of facing a dead control
 * ========================================================================== */

describe('ContainerActions: the controls are gated to operator and above', () => {
  it('gives a viewer the role reason in a status region and renders no control at all', async () => {
    const onOpenLogs = vi.fn<(container: Container) => void>();
    const stub = installActionStub(() => ({ body: actionResponse(RUNNING) }), VIEWER);
    renderWithProviders(
      <ContainerActions hostId={HOST_ID} container={RUNNING} onOpenLogs={onOpenLogs} />,
    );

    const reason = await screen.findByText(OPERATOR_REASON);
    expect(reason).toHaveAttribute('role', 'status');
    expect(screen.queryAllByRole('button')).toHaveLength(0);
    expect(screen.queryByRole('button', { name: START_NAME })).toBeNull();
    expect(screen.queryByRole('button', { name: STOP_NAME })).toBeNull();
    expect(screen.queryByRole('button', { name: RESTART_NAME })).toBeNull();
    expect(screen.queryByRole('button', { name: LOGS_NAME })).toBeNull();
    expect(stub.callsFor('POST', ACTIONS_PATH)).toHaveLength(0);
    expect(onOpenLogs).not.toHaveBeenCalled();
  });
});

/* ============================================================================
 * Logs: the control exists only when the parent opens the drawer
 * ========================================================================== */

describe('ContainerActions: the Logs control belongs to the parent', () => {
  it('hands the container to onOpenLogs when Logs is activated, and sends no action', async () => {
    const onOpenLogs = vi.fn<(container: Container) => void>();
    const stub = installActionStub(() => ({ body: actionResponse(RUNNING) }));
    renderWithProviders(
      <ContainerActions hostId={HOST_ID} container={RUNNING} onOpenLogs={onOpenLogs} />,
    );

    fireEvent.click(await screen.findByRole('button', { name: LOGS_NAME }));

    expect(onOpenLogs).toHaveBeenCalledTimes(1);
    expect(onOpenLogs).toHaveBeenCalledWith(RUNNING);
    // Opening the drawer is not a host action, so nothing is sent.
    expect(stub.callsFor('POST', ACTIONS_PATH)).toHaveLength(0);
  });

  it('renders no Logs control when the parent supplies no handler', async () => {
    installActionStub(() => ({ body: actionResponse(RUNNING) }));
    renderWithProviders(<ContainerActions hostId={HOST_ID} container={RUNNING} />);

    await screen.findByRole('button', { name: START_NAME });
    expect(screen.queryByRole('button', { name: LOGS_NAME })).toBeNull();
    expect(screen.queryByText('Logs')).toBeNull();
    // The three lifecycle verbs are unaffected.
    expect(screen.getByRole('button', { name: STOP_NAME })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: RESTART_NAME })).toBeInTheDocument();
  });
});
