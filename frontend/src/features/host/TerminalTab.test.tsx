/**
 * Behavioural tests for `TerminalTab.tsx` — the `terminal` tab of
 * `/hosts/:id` (AAP 0.4.5 terminal isolation, 0.7.5 host detail → Terminal,
 * 0.14.2 component tests for every screen that performs an action).
 *
 * The cases pinned here are the ones no other component test reaches: the
 * terminal session belongs to the host in the URL, the ended state names the
 * close reason and code, the stage takes its height from the session and the
 * viewport, its closed state is a centred inline row, and "Open another
 * session" opens a session in one click. `TerminalSessionPanel` holds the
 * phase, the session and its single-use ticket, so a route-param change on
 * the shared `/hosts/:id/terminal` route must unmount the previous host's
 * panel — closing its socket so the old PTY ends — and mount a fresh idle
 * panel for the new host, rather than leaving one host's live shell mounted
 * under another host's header (AAP 0.4.5: "Isolation is structural: each
 * session owns its own channel stream id and its own browser socket").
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
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import type {
  AuthUser,
  TerminalClientFrame,
  TerminalSession,
} from '../../api/types';
import { resetAuthForTests } from '../../hooks/useAuth';
import { resetStreamForTests } from '../../hooks/useStream';
import { createFetchStub, installWebSocketFake, renderWithProviders, seedSessionHint } from '../../test/render';
import type {
  FakeWebSocket,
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

/** The fresh session a second create call for host A answers with (a reopen). */
const SESSION_A_REOPENED: TerminalSession = {
  session_id: '01JTERMINALSESSION00000000C',
  ws_url: '/api/v1/terminals/01JTERMINALSESSION00000000C',
  ticket: 'ticket-host-a-2',
  expires_at: '2026-05-04T10:18:00Z',
};

/** The control that moves the router to the other host's terminal path. */
const SWITCH_HOST_LABEL = 'Switch to another host';

/** The copy `TerminalTab` renders, spelled here so the case asserts the wording. */
const OPEN_TERMINAL_LABEL = 'Open terminal';
const OPEN_ANOTHER_SESSION_LABEL = 'Open another session';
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

/** The stage the panel gives a height only while a session is live. */
function terminalStage(container: HTMLElement): HTMLElement {
  const stage = container.querySelector<HTMLElement>('[data-terminal-stage]');
  if (stage === null) {
    throw new Error('TerminalTab rendered no [data-terminal-stage] element');
  }
  return stage;
}

/**
 * A `ResizeObserver` the case fires itself: it records the elements the panel
 * observes and whether it has been disconnected, so one notification can be
 * delivered on demand and the observed ancestors asserted. The vitest config's
 * `unstubGlobals` restores the environment's own observer after each case.
 */
class ControlledResizeObserver implements ResizeObserver {
  static instances: ControlledResizeObserver[] = [];

  readonly observed: Element[] = [];
  disconnected = false;
  private readonly callback: ResizeObserverCallback;

  constructor(callback: ResizeObserverCallback) {
    this.callback = callback;
    ControlledResizeObserver.instances.push(this);
  }

  observe(target: Element): void {
    this.observed.push(target);
  }

  unobserve(target: Element): void {
    const index = this.observed.indexOf(target);
    if (index >= 0) {
      this.observed.splice(index, 1);
    }
  }

  disconnect(): void {
    this.disconnected = true;
    this.observed.length = 0;
  }

  /** Delivers one notification, as a browser does when an observed box resizes. */
  notify(): void {
    act(() => {
      this.callback([], this);
    });
  }

  /** Drops every observer a previous case left behind. */
  static reset(): void {
    ControlledResizeObserver.instances = [];
  }
}

/** The live stage a case opened under the controlled observer. */
interface LiveStage {
  readonly stage: HTMLElement;
  readonly socket: FakeWebSocket;
  readonly unmount: () => void;
  readonly stageObserver: ControlledResizeObserver;
}

/**
 * Renders the route and opens one live session with the controlled observer
 * installed, at the 1280x900 baseline where a stage 455px down the document
 * leaves 421px above the fold. The returned `stageObserver` is the one that
 * subscribed to the stage's ancestors — `Terminal` builds an observer of its own
 * for the surface inside the stage, and that one is not the stage's.
 */
async function openLiveStage(): Promise<LiveStage> {
  ControlledResizeObserver.reset();
  vi.stubGlobal('ResizeObserver', ControlledResizeObserver);
  installStub(terminalHandlers());
  const registry = installSockets();
  const { container, unmount } = renderTerminalRoute(`/hosts/${HOST_A_ID}/terminal`);
  const openButton = await screen.findByRole('button', { name: OPEN_TERMINAL_LABEL });
  const stage = terminalStage(container);
  Object.defineProperty(stage, 'getBoundingClientRect', {
    configurable: true,
    value: () => ({ top: 455, width: 1048.92, height: 0 }) as DOMRect,
  });
  fireEvent.click(openButton);
  await waitFor(() => {
    expect(registry.instances).toHaveLength(1);
  });
  const socket = registry.last();
  act(() => {
    socket.emitOpen();
  });
  const observers = ControlledResizeObserver.instances.filter((observer) =>
    observer.observed.some((element) => element !== stage && element.contains(stage)),
  );
  expect(observers).toHaveLength(1);
  const stageObserver = observers[0];
  if (stageObserver === undefined) {
    throw new Error('TerminalTab subscribed no observer to the stage ancestors');
  }
  return { stage, socket, unmount, stageObserver };
}

/** The `{"error": {code, message, details}}` envelope the API answers with (AAP 0.7.3). */
function errorEnvelope(code: string, message: string): object {
  return { error: { code, message, details: {} } };
}

beforeEach(() => {
  resetAuthForTests();
  seedSessionHint();
  resetStreamForTests();
});

afterEach(() => {
  resetAuthForTests();
  resetStreamForTests();
  sockets?.uninstall();
  stub?.uninstall();
  vi.unstubAllGlobals();
  ControlledResizeObserver.reset();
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

/* ============================================================================
 * The ended state names the close reason and the close code (AAP 0.7.5)
 * ========================================================================== */

interface EndedCase {
  readonly label: string;
  readonly end: (socket: FakeWebSocket) => void;
  readonly message: string;
  readonly code: string;
}

/**
 * The two wire shapes a live session ends on: the socket closes with a code, or
 * the server sends its `closed` frame. Both must show the sentence that names
 * the reason and the close code the browser saw, because a generic "connection
 * lost" is not a diagnosable end state.
 */
const ENDED_CASES: readonly EndedCase[] = [
  {
    label: 'a socket closed with the backend-restart code',
    end: (socket) => {
      socket.emitClose(1012, 'service restart');
    },
    message: 'The backend restarted, so the session ended.',
    code: 'Close code 1012.',
  },
  {
    label: 'a server closed frame with reason idle_timeout',
    end: (socket) => {
      socket.emitMessage(JSON.stringify({ type: 'closed', reason: 'idle_timeout' }));
    },
    message: 'The session reached its idle timeout.',
    code: 'Close code 1000.',
  },
];

describe('TerminalTab: the ended state names the close reason and code', () => {
  it.each(ENDED_CASES)(
    'shows the close sentence and close code for $label',
    async ({ end, message, code }) => {
      installStub(terminalHandlers());
      const registry = installSockets();
      renderTerminalRoute(`/hosts/${HOST_A_ID}/terminal`);

      fireEvent.click(await screen.findByRole('button', { name: OPEN_TERMINAL_LABEL }));
      await waitFor(() => {
        expect(registry.instances).toHaveLength(1);
      });
      const socket = registry.last();
      act(() => {
        socket.emitOpen();
      });

      act(() => {
        end(socket);
      });

      expect(await screen.findByText(message)).toBeInTheDocument();
      expect(screen.getByText(code)).toBeInTheDocument();
    },
  );
});

/* ============================================================================
 * The stage reserves no height until a session is live (AAP 0.7.5)
 * ========================================================================== */

describe('TerminalTab: the stage takes its height from the session and the viewport', () => {
  it('reserves no fixed height while idle', async () => {
    installStub(terminalHandlers());
    installSockets();
    const { container } = renderTerminalRoute(`/hosts/${HOST_A_ID}/terminal`);

    expect(await screen.findByText(IDLE_HINT)).toBeInTheDocument();
    expect(screen.getByRole('button', { name: OPEN_TERMINAL_LABEL })).toBeInTheDocument();
    // The idle prompt sits in normal flow; no block size is written on the stage.
    expect(terminalStage(container).style.blockSize).toBe('');
  });

  it('sizes the live stage from the viewport and re-measures on resize, never below 320px', async () => {
    installStub(terminalHandlers());
    const registry = installSockets();
    const { container } = renderTerminalRoute(`/hosts/${HOST_A_ID}/terminal`);
    const openButton = await screen.findByRole('button', { name: OPEN_TERMINAL_LABEL });
    const stage = terminalStage(container);

    // jsdom's window is 1024x768 and its rectangles are 0x0 at the document top,
    // so the live stage takes the viewport minus the 24px fold gutter: 744px.
    const originalInnerHeight = window.innerHeight;
    try {
      fireEvent.click(openButton);
      await waitFor(() => {
        expect(registry.instances).toHaveLength(1);
      });
      expect(stage.style.blockSize).toBe('744px');

      window.innerHeight = 500;
      act(() => {
        window.dispatchEvent(new Event('resize'));
      });
      expect(stage.style.blockSize).toBe('476px');

      // A viewport too short to hold a terminal stops at the 320px floor.
      window.innerHeight = 100;
      act(() => {
        window.dispatchEvent(new Event('resize'));
      });
      expect(stage.style.blockSize).toBe('320px');

      // The 1280x900 baseline: a stage 455px down the document leaves 421px
      // above the fold once the card's 24px bottom padding is kept clear.
      window.innerHeight = 900;
      Object.defineProperty(stage, 'getBoundingClientRect', {
        configurable: true,
        value: () => ({ top: 455, width: 1048.92, height: 0 }) as DOMRect,
      });
      act(() => {
        window.dispatchEvent(new Event('resize'));
      });
      expect(stage.style.blockSize).toBe('421px');
    } finally {
      window.innerHeight = originalInnerHeight;
    }
  });

  it('seeds the create request with the viewport-derived rows and the stage width', async () => {
    const installed = installStub(terminalHandlers());
    const registry = installSockets();
    const { container } = renderTerminalRoute(`/hosts/${HOST_A_ID}/terminal`);
    const openButton = await screen.findByRole('button', { name: OPEN_TERMINAL_LABEL });
    const stage = terminalStage(container);

    // The 1280x900 baseline again: 421px of live stage at 18.9px per cell seeds
    // 22 rows, and the stage's 1048.92px at 8.4px per cell seeds 124 columns.
    const originalInnerHeight = window.innerHeight;
    try {
      window.innerHeight = 900;
      Object.defineProperty(stage, 'getBoundingClientRect', {
        configurable: true,
        value: () => ({ top: 455, width: 1048.92, height: 0 }) as DOMRect,
      });
      fireEvent.click(openButton);
      await waitFor(() => {
        expect(registry.instances).toHaveLength(1);
      });
      expect(
        installed.callsFor('POST', '/api/v1/hosts/:id/terminal/sessions')[0]?.body,
      ).toEqual({ cols: 124, rows: 22 });
    } finally {
      window.innerHeight = originalInnerHeight;
    }
  });
});

/* ============================================================================
 * The live stage re-measures when content appears above it (AAP 0.10.2)
 * ========================================================================== */

interface StageObserverTeardownCase {
  readonly label: string;
  readonly teardown: (socket: FakeWebSocket, unmount: () => void) => Promise<void>;
}

/**
 * The two ways the live stage stops existing: the session ends, or the panel
 * unmounts. Both drop the effect that sized the stage, so its observer is
 * disconnected and an ancestor resize can no longer measure a stage that is
 * gone.
 */
const STAGE_OBSERVER_TEARDOWN_CASES: readonly StageObserverTeardownCase[] = [
  {
    label: 'the session ends',
    teardown: async (socket) => {
      act(() => {
        socket.emitClose(1012, 'service restart');
      });
      expect(
        await screen.findByText('The backend restarted, so the session ended.'),
      ).toBeInTheDocument();
    },
  },
  {
    label: 'the panel unmounts',
    teardown: (_socket, unmount) => {
      unmount();
      return Promise.resolve();
    },
  },
];

describe('TerminalTab: the live stage re-measures when content appears above it', () => {
  it('re-measures the stage when an ancestor resizes, with no window resize', async () => {
    const originalInnerHeight = window.innerHeight;
    try {
      window.innerHeight = 900;
      const { stage, stageObserver } = await openLiveStage();
      expect(stage.style.blockSize).toBe('421px');

      // Every observed element is a strict ancestor of the stage — the boxes
      // that grow when content appears above the card — never the stage itself.
      expect(stageObserver.observed.length).toBeGreaterThan(0);
      for (const element of stageObserver.observed) {
        expect(element).not.toBe(stage);
        expect(element.contains(stage)).toBe(true);
      }

      // The shell's alert banner and the stale-data notice push the stage 100px
      // further down the document; no window resize is dispatched.
      Object.defineProperty(stage, 'getBoundingClientRect', {
        configurable: true,
        value: () => ({ top: 555, width: 1048.92, height: 0 }) as DOMRect,
      });
      stageObserver.notify();

      // 900 − 555 − 24 = 321px above the fold, down from 421px.
      expect(stage.style.blockSize).toBe('321px');
      expect(stageObserver.disconnected).toBe(false);
    } finally {
      window.innerHeight = originalInnerHeight;
    }
  });

  it.each(STAGE_OBSERVER_TEARDOWN_CASES)(
    'disconnects the stage observer when $label',
    async ({ teardown }) => {
      const originalInnerHeight = window.innerHeight;
      try {
        window.innerHeight = 900;
        const { socket, unmount, stageObserver } = await openLiveStage();
        expect(stageObserver.disconnected).toBe(false);

        await teardown(socket, unmount);

        expect(stageObserver.disconnected).toBe(true);
        expect(stageObserver.observed).toHaveLength(0);
      } finally {
        window.innerHeight = originalInnerHeight;
      }
    },
  );
});

/* ============================================================================
 * The closed state is a full-width centred row (AAP 0.7.5)
 * ========================================================================== */

describe('TerminalTab: the ended state is a centred inline row, not a StateMessage tile', () => {
  it('renders the sentence beside an aria-hidden dot and the close code with no status tile', async () => {
    installStub(terminalHandlers());
    const registry = installSockets();
    const { container } = renderTerminalRoute(`/hosts/${HOST_A_ID}/terminal`);

    fireEvent.click(await screen.findByRole('button', { name: OPEN_TERMINAL_LABEL }));
    await waitFor(() => {
      expect(registry.instances).toHaveLength(1);
    });
    const socket = registry.last();
    act(() => {
      socket.emitOpen();
    });
    act(() => {
      socket.emitClose(1012, 'service restart');
    });

    const sentence = await screen.findByText('The backend restarted, so the session ended.');
    expect(screen.getByText('Close code 1012.')).toBeInTheDocument();
    // No StateMessage tile: neither of its roles is rendered in the ended panel.
    expect(container.querySelector('[role="status"]')).toBeNull();
    expect(container.querySelector('[role="alert"]')).toBeNull();
    // The ended stage is in flow too: nothing reserves a terminal's height.
    expect(terminalStage(container).style.blockSize).toBe('');

    // The dot is a decorative sibling on the sentence's own row, beside the text
    // rather than stacked above a paragraph.
    const row = sentence.parentElement;
    expect(row).not.toBeNull();
    const dot = row?.querySelector('span[aria-hidden="true"]');
    expect(dot).not.toBeNull();
    expect(dot?.parentElement).toBe(row);
    expect(sentence.tagName).toBe('SPAN');
    expect(row?.style.display).toBe('flex');

    // The row's block spans the stage and centres its contents.
    const block = row?.parentElement;
    expect(block?.style.display).toBe('flex');
    expect(block?.style.flexDirection).toBe('column');
    expect(block?.style.alignItems).toBe('center');
    expect(block?.style.width).toBe('100%');
    expect(block?.style.textAlign).toBe('center');
  });
});

/* ============================================================================
 * "Open another session" opens a session in one click
 * ========================================================================== */

describe('TerminalTab: "Open another session" opens a session', () => {
  it('sends a second create request and mounts a new socket from the ended state', async () => {
    let creates = 0;
    const installed = installStub({
      ...terminalHandlers(),
      'POST /api/v1/hosts/:id/terminal/sessions': () => {
        creates += 1;
        return { body: creates === 1 ? SESSION_A : SESSION_A_REOPENED };
      },
    });
    const registry = installSockets();
    renderTerminalRoute(`/hosts/${HOST_A_ID}/terminal`);

    fireEvent.click(await screen.findByRole('button', { name: OPEN_TERMINAL_LABEL }));
    await waitFor(() => {
      expect(registry.instances).toHaveLength(1);
    });
    const first = registry.last();
    act(() => {
      first.emitOpen();
    });
    act(() => {
      first.emitClose(1012, 'service restart');
    });
    expect(await screen.findByText('The backend restarted, so the session ended.')).toBeInTheDocument();

    fireEvent.click(screen.getByRole('button', { name: OPEN_ANOTHER_SESSION_LABEL }));

    await waitFor(() => {
      expect(registry.instances).toHaveLength(2);
    });
    const reopened = registry.last();
    expect(reopened).not.toBe(first);
    expect(reopened.url).toContain(SESSION_A_REOPENED.ws_url);
    expect(reopened.url).toContain(`ticket=${encodeURIComponent(SESSION_A_REOPENED.ticket)}`);
    expect(
      installed
        .callsFor('POST', '/api/v1/hosts/:id/terminal/sessions')
        .map((call) => call.path),
    ).toEqual([
      `/api/v1/hosts/${HOST_A_ID}/terminal/sessions`,
      `/api/v1/hosts/${HOST_A_ID}/terminal/sessions`,
    ]);
    // The ended sentence and its close code are gone once the session is live.
    expect(screen.queryByText('The backend restarted, so the session ended.')).toBeNull();
    expect(screen.queryByText('Close code 1012.')).toBeNull();
    expect(screen.getByRole('button', { name: 'End session' })).toBeInTheDocument();
  });

  it('replaces the ended sentence with the refusal when the reopen is refused', async () => {
    let creates = 0;
    installStub({
      ...terminalHandlers(),
      'POST /api/v1/hosts/:id/terminal/sessions': () => {
        creates += 1;
        if (creates === 1) {
          return { body: SESSION_A };
        }
        return {
          status: 409,
          body: errorEnvelope('conflict', 'terminal session limit reached'),
        };
      },
    });
    const registry = installSockets();
    renderTerminalRoute(`/hosts/${HOST_A_ID}/terminal`);

    fireEvent.click(await screen.findByRole('button', { name: OPEN_TERMINAL_LABEL }));
    await waitFor(() => {
      expect(registry.instances).toHaveLength(1);
    });
    const socket = registry.last();
    act(() => {
      socket.emitOpen();
    });
    act(() => {
      socket.emitClose(1012, 'service restart');
    });
    expect(await screen.findByText('The backend restarted, so the session ended.')).toBeInTheDocument();

    fireEvent.click(screen.getByRole('button', { name: OPEN_ANOTHER_SESSION_LABEL }));

    expect(
      await screen.findByText(
        'This host already has the maximum of two terminal sessions. End one of them and try again.',
      ),
    ).toBeInTheDocument();
    expect(screen.queryByText('The backend restarted, so the session ended.')).toBeNull();
    expect(screen.queryByText('Close code 1012.')).toBeNull();
    expect(screen.getByRole('button', { name: OPEN_TERMINAL_LABEL })).toBeInTheDocument();
    // The refusal opened no socket: the panel is back in its idle state.
    expect(registry.instances).toHaveLength(1);
  });
});
