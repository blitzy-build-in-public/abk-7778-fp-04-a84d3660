/**
 * Behavioural tests for `TerminalTab.tsx` — the `terminal` tab of
 * `/hosts/:id` (AAP 0.4.5 terminal isolation, 0.7.5 host detail → Terminal,
 * 0.14.2 component tests for every screen that performs an action).
 *
 * One case is pinned here, and it is the one no other component test reaches:
 * the terminal session belongs to the host in the URL. `TerminalSessionPanel`
 * holds the phase, the session and its single-use ticket, so a route-param
 * change on the shared `/hosts/:id/terminal` route must unmount the previous
 * host's panel — closing its socket so the old PTY ends — and mount a fresh
 * idle panel for the new host, rather than leaving one host's live shell
 * mounted under another host's header (AAP 0.4.5: "Isolation is structural:
 * each session owns its own channel stream id and its own browser socket").
 *
 * The real `TerminalTab`, the real `Terminal` and the real mutation hook run
 * over the hand-written fetch and WebSocket doubles in `src/test/render.tsx`
 * (AAP 0.5.4 pins no mocking library). The module stores are reset around each
 * case and the doubles are uninstalled afterwards, so no case depends on
 * another's order (AAP 0.14.2). `Terminal`'s teardown is deferred to the next
 * task (`setTimeout(..., 0)`), so the close is asserted through `waitFor`
 * instead of synchronously.
 */
import { act, fireEvent, screen, waitFor } from '@testing-library/react';
import { Link, Route, Routes } from 'react-router';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';

import type {
  AuthUser,
  TerminalClientFrame,
  TerminalSession,
} from '../../api/types';
import { resetAuthForTests } from '../../hooks/useAuth';
import { resetStreamForTests } from '../../hooks/useStream';
import { createFetchStub, installWebSocketFake, renderWithProviders } from '../../test/render';
import type {
  FetchStub,
  FetchStubHandlers,
  WebSocketFakeRegistry,
} from '../../test/render';
import { TerminalTab } from './TerminalTab';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** Two hosts in the ULID form `hosts.id` carries. */
const HOST_A_ID = '01JQZX9K3M4N5P6Q7R8S9T0V1W';
const HOST_B_ID = '01JQZX9K3M4N5P6Q7R8S9T0V2X';

/** The session ids in the ULID form `terminal_sessions.id` carries. */
const SESSION_A_ID = '01JTERMINALSESSION00000000A';
const SESSION_B_ID = '01JTERMINALSESSION00000000B';

/** The 15-minute access token lifetime AAP 0.3.2 sets. */
const ACCESS_TTL_SECONDS = 900;

/** The bearer the session bootstrap hands out; never asserted as a secret, only sent. */
const ACCESS_TOKEN = ['test', 'access', 'token'].join('-');

/** The identity the stub signs the session in as; the email is assembled at run time. */
const OPERATOR: AuthUser = {
  id: 2,
  email: ['operator', 'fleetview.local'].join('@'),
  role: 'operator',
};

/** `POST /api/v1/hosts/{id}/terminal/sessions` for host A (AAP 0.7.3). */
const SESSION_A: TerminalSession = {
  session_id: SESSION_A_ID,
  ws_url: `/api/v1/terminals/${SESSION_A_ID}`,
  ticket: 'ticket-host-a-1',
  expires_at: '2026-05-04T10:16:30Z',
};

/** `POST /api/v1/hosts/{id}/terminal/sessions` for host B (AAP 0.7.3). */
const SESSION_B: TerminalSession = {
  session_id: SESSION_B_ID,
  ws_url: `/api/v1/terminals/${SESSION_B_ID}`,
  ticket: 'ticket-host-b-1',
  expires_at: '2026-05-04T10:17:00Z',
};

/** The control that moves the router to the other host's terminal path. */
const SWITCH_HOST_LABEL = 'Switch to another host';

/** The copy `TerminalTab` renders, spelled here so the case asserts the wording. */
const OPEN_TERMINAL_LABEL = 'Open terminal';
const IDLE_HINT =
  "The shell runs on the host under the agent's privilege. At most two terminal sessions can be open on one host at a time.";

/* ============================================================================
 * Harness
 * ========================================================================== */

/**
 * The signed-in session plus the session-creation endpoint, which answers with
 * the host the request named: host A's session for host A's path, host B's for
 * host B's.
 */
function terminalHandlers(): FetchStubHandlers {
  return {
    'POST /api/v1/auth/refresh': () => ({
      body: { access_token: ACCESS_TOKEN, expires_in: ACCESS_TTL_SECONDS },
    }),
    'GET /api/v1/auth/me': () => ({ body: OPERATOR }),
    'POST /api/v1/hosts/:id/terminal/sessions': (call) => ({
      body: call.path === `/api/v1/hosts/${HOST_B_ID}/terminal/sessions` ? SESSION_B : SESSION_A,
    }),
  };
}

let stub: FetchStub | null = null;
let sockets: WebSocketFakeRegistry | null = null;

/** Installs a fetch stub for one case; the afterEach hook restores the global. */
function installStub(handlers: FetchStubHandlers): FetchStub {
  const installed = createFetchStub(handlers);
  installed.install();
  stub = installed;
  return installed;
}

/** Replaces the global `WebSocket` for one case; the afterEach hook restores it. */
function installSockets(): WebSocketFakeRegistry {
  const registry = installWebSocketFake();
  sockets = registry;
  return registry;
}

/**
 * Renders the `/hosts/:id/terminal` route with a link beside it that navigates
 * to host B's terminal path on the same route pattern — the history-navigation
 * shape that re-renders `TerminalTab` with a different `:id`.
 */
function renderTerminalRoute(route: string): ReturnType<typeof renderWithProviders> {
  return renderWithProviders(
    <>
      <Link to={`/hosts/${HOST_B_ID}/terminal`}>{SWITCH_HOST_LABEL}</Link>
      <Routes>
        <Route path="/hosts/:id/terminal" element={<TerminalTab />} />
      </Routes>
    </>,
    { route },
  );
}

/** The terminal surface that carries the component's state attributes. */
function sessionSurface(container: HTMLElement): HTMLElement {
  const surface = container.querySelector<HTMLElement>('[data-session-state]');
  if (surface === null) {
    throw new Error('Terminal rendered no [data-session-state] surface');
  }
  return surface;
}

beforeEach(() => {
  resetAuthForTests();
  resetStreamForTests();
});

afterEach(() => {
  resetAuthForTests();
  resetStreamForTests();
  sockets?.uninstall();
  stub?.uninstall();
  sockets = null;
  stub = null;
});

/* ============================================================================
 * Host-bound session isolation
 * ========================================================================== */

describe('TerminalTab: the session belongs to the host in the URL', () => {
  it('closes the previous host session and starts from an idle panel when the host changes', async () => {
    const installed = installStub(terminalHandlers());
    const registry = installSockets();
    const { container } = renderTerminalRoute(`/hosts/${HOST_A_ID}/terminal`);

    // The role gate resolves the session bootstrap, then the idle panel offers
    // the one action that opens a shell.
    fireEvent.click(await screen.findByRole('button', { name: OPEN_TERMINAL_LABEL }));

    await waitFor(() => {
      expect(registry.instances).toHaveLength(1);
    });
    const hostASocket = registry.last();
    expect(hostASocket.url).toContain(SESSION_A.ws_url);
    expect(hostASocket.url).toContain(`ticket=${encodeURIComponent(SESSION_A.ticket)}`);

    act(() => {
      hostASocket.emitOpen();
    });

    // Host A's terminal is live: the socket is open and xterm's keyboard
    // surface is mounted inside the panel.
    expect(sessionSurface(container).getAttribute('data-session-state')).toBe('open');
    expect(container.querySelector('.xterm-helper-textarea')).not.toBeNull();

    fireEvent.click(screen.getByRole('link', { name: SWITCH_HOST_LABEL }));

    // Host B's terminal starts idle: the "Open terminal" control and its hint
    // are shown, and no xterm keyboard surface is mounted anywhere.
    expect(await screen.findByRole('button', { name: OPEN_TERMINAL_LABEL })).toBeInTheDocument();
    expect(screen.getByText(IDLE_HINT)).toBeInTheDocument();
    expect(container.querySelector('.xterm-helper-textarea')).toBeNull();

    // Host A's socket was told to close the PTY and then closed (its teardown
    // is deferred to the next task), and no socket exists for host B yet.
    await waitFor(() => {
      expect(hostASocket.closeCalls).toEqual([{ code: 1000, reason: '' }]);
    });
    const closeFrames = hostASocket
      .sent<TerminalClientFrame>()
      .filter((frame) => frame.type === 'close');
    expect(closeFrames).toEqual([{ type: 'close' }]);
    expect(registry.instances).toHaveLength(1);

    // Opening a session again asks host B — the host in the URL — for it.
    fireEvent.click(screen.getByRole('button', { name: OPEN_TERMINAL_LABEL }));

    await waitFor(() => {
      expect(registry.instances).toHaveLength(2);
    });
    expect(
      installed
        .callsFor('POST', '/api/v1/hosts/:id/terminal/sessions')
        .map((call) => call.path),
    ).toEqual([
      `/api/v1/hosts/${HOST_A_ID}/terminal/sessions`,
      `/api/v1/hosts/${HOST_B_ID}/terminal/sessions`,
    ]);
    const hostBSocket = registry.last();
    expect(hostBSocket).not.toBe(hostASocket);
    expect(hostBSocket.url).toContain(SESSION_B.ws_url);
    expect(hostBSocket.url).toContain(`ticket=${encodeURIComponent(SESSION_B.ticket)}`);
  });
});
