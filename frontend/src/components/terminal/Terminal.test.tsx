/**
 * Behavioural tests for the interactive terminal: the transport, the input
 * gate, the close-code policy, flow control, resize and the session's lifetime
 * (AAP 0.4.5, 0.6.4 gap 3, 0.7.3, 0.7.5, 0.14.2).
 *
 * What is asserted is observable behaviour only: the frames the component sent
 * and received, the banner and closed-state text it rendered, the
 * `data-session-state` / `data-accepting-input` attributes on its surface, and
 * the callbacks it invoked. Nothing here reads xterm's internals.
 *
 * The real component runs over the hand-written `FakeWebSocket` double in
 * `src/test/render.tsx` (AAP 0.5.4 pins no mocking library) with fake timers.
 * Every socket is created in the `CONNECTING` state and driven by the test, so
 * no network and no wall clock take part. The terminal takes no provider, so
 * the tests mount it with Testing Library's `render`: `renderWithProviders`
 * would wrap the tree and replace it on `rerender`, unmounting the session the
 * re-render test is about.
 *
 * Two rules of the component shape the cases below, and both follow from the
 * single-use ticket of AAP 0.4.5:
 *
 * - A socket that never completed its handshake may still hold an unused
 *   ticket, so its transient close is retried under the bounded backoff
 *   (500 ms, 1 s, 2 s) and gives up as `connection_lost` once the budget is
 *   spent. The reconnect tests therefore close the socket before opening it.
 * - A socket that opened has spent the ticket, and `POST /stream/tickets` mints
 *   for `stream`, `logs` and `containers` only (AAP 0.7.3), so no endpoint
 *   refreshes a ticket for an existing session. A later transient drop on an
 *   opened socket therefore ends the session as `connection_lost` at once,
 *   rather than presenting a consumed ticket for a `4401` refusal.
 *
 * xterm.js mounts its DOM renderer under jsdom, so the keyboard path
 * (`.xterm-helper-textarea` → `onData`) and the write path are real. jsdom
 * reports no text metrics and no layout, though, so the resize case installs a
 * per-test double for the browser text-measurement API and for the element box
 * the fit addon reads; that is what makes a measured size change reproducible
 * here without touching xterm's internals.
 */
import { act, fireEvent, render } from '@testing-library/react';
import { StrictMode } from 'react';
import type { ReactElement } from 'react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import type { TerminalClientFrame, TerminalServerFrame } from '../../api/types';
import { installWebSocketFake } from '../../test/render';
import type { FakeWebSocket, WebSocketFakeRegistry } from '../../test/render';
import {
  canAcceptInput,
  DEFAULT_IDLE_TIMEOUT_MS,
  nextFlowCommand,
  TERMINAL_HIGH_WATER_BYTES,
  TERMINAL_LOW_WATER_BYTES,
  Terminal,
} from './Terminal';
import type { TerminalCloseReason, TerminalState } from './Terminal';

/* ============================================================================
 * Fixtures and helpers
 * ========================================================================== */

/** The session id in the ULID form `terminal_sessions.id` carries. */
const SESSION_ID = '01JTERMINALSESSION000000000';

/** `ws_url` exactly as the session-creation response returns it. */
const WS_URL = `/api/v1/terminals/${SESSION_ID}`;

/** The single-use, 60-second ticket the session-creation response handed out. */
const TICKET = 'tkt_single_use_abc123';

/** The requested initial geometry the suite mounts with. */
const COLS = 120;
const ROWS = 40;

/** The reconnect delays the bounded backoff schedules, in order. */
const RETRY_DELAYS_MS = [500, 1_000, 2_000] as const;

/** Well past the largest backoff delay (2 s); the idle watchdog stays far away. */
const PAST_ALL_RETRIES_MS = 10_000;

/** How long a resize observation must settle before the component re-measures. */
const RESIZE_DEBOUNCE_MS = 120;

/** What one test may vary about the mounted terminal. */
interface TerminalOptions {
  readonly ticket?: string;
  readonly cols?: number;
  readonly rows?: number;
  readonly onClose?: (reason: TerminalCloseReason, closeCode: number | null) => void;
  readonly onExit?: (code: number) => void;
}

let registry: WebSocketFakeRegistry;

beforeEach(() => {
  vi.useFakeTimers();
  registry = installWebSocketFake();
  vi.clearAllMocks();
});

afterEach(() => {
  // `uninstall` restores every global the registry stubbed, WebSocket included.
  registry.uninstall();
  vi.useRealTimers();
  vi.restoreAllMocks();
});

/** The terminal under the suite's standard props. */
function terminalElement(options: TerminalOptions = {}): ReactElement {
  return (
    <Terminal
      sessionId={SESSION_ID}
      wsUrl={WS_URL}
      ticket={options.ticket ?? TICKET}
      cols={options.cols ?? COLS}
      rows={options.rows ?? ROWS}
      onClose={options.onClose}
      onExit={options.onExit}
    />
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

/**
 * The sentence the component is showing: the status banner while the session is
 * live, or the resolved StateMessage once it is closed. Both carry a role, so
 * the assertion never has to search past the component's own markup.
 */
function statusText(container: HTMLElement): string {
  const node = container.querySelector<HTMLElement>('[role="status"], [role="alert"]');
  return node?.textContent ?? '';
}

/** xterm's hidden textarea: the keyboard surface the operator actually types into. */
function keyboardSurface(container: HTMLElement): HTMLElement {
  const textarea = container.querySelector<HTMLElement>('.xterm-helper-textarea');
  if (textarea === null) {
    throw new Error('xterm mounted no .xterm-helper-textarea keyboard surface');
  }
  return textarea;
}

/** Types one character at the terminal's keyboard surface. */
function typeKeystroke(container: HTMLElement): void {
  fireEvent.keyDown(keyboardSurface(container), { key: 'a', code: 'KeyA', keyCode: 65 });
}

/** Every frame the component sent, parsed and typed as a client frame. */
function sentFrames(socket: FakeWebSocket): TerminalClientFrame[] {
  return socket.sent<TerminalClientFrame>();
}

/** How many frames of one client type the component sent. */
function countFrames(socket: FakeWebSocket, type: TerminalClientFrame['type']): number {
  return sentFrames(socket).filter((frame) => frame.type === type).length;
}

/** Plays one server frame, serialised exactly as the control plane sends it. */
function deliver(socket: FakeWebSocket, frame: TerminalServerFrame): void {
  act(() => {
    socket.emitMessage(JSON.stringify(frame));
  });
}

/* ============================================================================
 * Transport, ticket and first frame
 * ========================================================================== */

describe('terminal transport', () => {
  it('renders connecting, then open, with the single-use ticket as the only credential on the socket URL', () => {
    const { container } = render(terminalElement());
    const surface = sessionSurface(container);

    expect(statusText(container)).toContain('Connecting to the host...');
    expect(surface.getAttribute('data-session-state')).toBe('connecting');
    expect(surface.getAttribute('data-accepting-input')).toBe('false');

    expect(registry.instances).toHaveLength(1);
    const socket = registry.last();
    expect(socket.url).toContain(`/api/v1/terminals/${SESSION_ID}`);
    expect(socket.url.endsWith(`ticket=${encodeURIComponent(TICKET)}`)).toBe(true);
    // No bearer token ever rides a socket URL (AAP 0.4.5).
    expect(socket.url).not.toContain('Bearer');
    expect(socket.url).not.toContain('access_token');

    act(() => {
      socket.emitOpen();
    });

    expect(statusText(container)).toContain('Connected');
    expect(surface.getAttribute('data-session-state')).toBe('open');
    expect(surface.getAttribute('data-accepting-input')).toBe('true');
  });

  it('URL-encodes a ticket carrying reserved characters and adds no second credential', () => {
    const ticket = 'tkt+single/use=abc';
    render(terminalElement({ ticket }));

    const socket = registry.last();
    expect(socket.url.endsWith(`ticket=${encodeURIComponent(ticket)}`)).toBe(true);
    expect(socket.url).toContain('ticket=tkt%2Bsingle%2Fuse%3Dabc');
    // Exactly one ticket parameter: a duplicate would let a stale value win.
    expect(socket.url.match(/ticket=/g)).toHaveLength(1);
    expect(socket.url).not.toContain('access_token');
  });

  it('sends the requested geometry as the first frame when the container measures nothing', () => {
    render(terminalElement());
    const socket = registry.last();

    act(() => {
      socket.emitOpen();
    });

    const first = sentFrames(socket)[0];
    if (first === undefined || first.type !== 'resize') {
      throw new Error(`expected a resize frame first, got ${JSON.stringify(first)}`);
    }
    expect(first).toEqual({ type: 'resize', cols: COLS, rows: ROWS });
    // A hidden container measures nothing; the requested size is what reaches
    // the PTY, so a NaN or 0 dimension fails here rather than on the wire.
    expect(Number.isInteger(first.cols)).toBe(true);
    expect(Number.isInteger(first.rows)).toBe(true);
    expect(first.cols).toBeGreaterThan(0);
    expect(first.rows).toBeGreaterThan(0);
    expect(sentFrames(socket)).toHaveLength(1);
  });

  it('opens no second socket when re-rendered with unchanged props', () => {
    const { container, rerender } = render(terminalElement());
    const socket = registry.last();
    act(() => {
      socket.emitOpen();
    });

    rerender(terminalElement());
    rerender(terminalElement());

    expect(registry.instances).toHaveLength(1);
    expect(registry.last()).toBe(socket);
    expect(sessionSurface(container).getAttribute('data-session-state')).toBe('open');
  });
});

/* ============================================================================
 * The input gate (AAP 0.6.4 gap 3: never silently accept input while disconnected)
 * ========================================================================== */

const INPUT_GATE_CASES: readonly { state: TerminalState; accepts: boolean }[] = [
  { state: 'connecting', accepts: false },
  { state: 'reconnecting', accepts: false },
  { state: 'closed', accepts: false },
  { state: 'open', accepts: true },
];

describe('terminal input gate', () => {
  it.each(INPUT_GATE_CASES)('canAcceptInput($state) is $accepts', ({ state, accepts }) => {
    expect(canAcceptInput(state)).toBe(accepts);
  });

  it('sends a keystroke as an input frame while open, and nothing once the spent socket drops', () => {
    const { container } = render(terminalElement());
    const socket = registry.last();
    act(() => {
      socket.emitOpen();
    });

    typeKeystroke(container);
    expect(sentFrames(socket)).toContainEqual({ type: 'input', data: 'a' });

    // The socket completed its handshake, so the single-use ticket is spent: the
    // drop resolves the session instead of retrying with a consumed ticket.
    act(() => {
      socket.emitClose(1006, 'abnormal');
    });

    const surface = sessionSurface(container);
    expect(surface.getAttribute('data-session-state')).toBe('closed');
    expect(surface.getAttribute('data-accepting-input')).toBe('false');

    const sentBeforeKeystroke = socket.sentFrames.length;
    typeKeystroke(container);
    act(() => {
      vi.advanceTimersByTime(PAST_ALL_RETRIES_MS);
    });
    expect(socket.sentFrames).toHaveLength(sentBeforeKeystroke);
    expect(countFrames(socket, 'input')).toBe(1);
  });

  it('sends nothing while reconnecting, before the retry socket opens', () => {
    const { container } = render(terminalElement());
    const first = registry.last();
    act(() => {
      first.emitClose(1006, 'abnormal');
    });

    const surface = sessionSurface(container);
    expect(surface.getAttribute('data-session-state')).toBe('reconnecting');
    expect(surface.getAttribute('data-accepting-input')).toBe('false');

    typeKeystroke(container);
    expect(first.sentFrames).toHaveLength(0);

    act(() => {
      vi.advanceTimersByTime(RETRY_DELAYS_MS[0]);
    });
    const retry = registry.last();
    expect(registry.instances).toHaveLength(2);

    // The retry socket is still CONNECTING: the gate holds until it opens.
    typeKeystroke(container);
    expect(retry.sentFrames).toHaveLength(0);
    expect(first.sentFrames).toHaveLength(0);
  });

  it('sends nothing once a server closed frame has ended the session', () => {
    const { container } = render(terminalElement());
    const socket = registry.last();
    act(() => {
      socket.emitOpen();
    });
    deliver(socket, { type: 'closed', reason: 'host_restarted' });

    const sentBeforeKeystroke = socket.sentFrames.length;
    typeKeystroke(container);
    act(() => {
      vi.advanceTimersByTime(PAST_ALL_RETRIES_MS);
    });

    expect(socket.sentFrames).toHaveLength(sentBeforeKeystroke);
    expect(countFrames(socket, 'input')).toBe(0);
    expect(sessionSurface(container).getAttribute('data-session-state')).toBe('closed');
  });
});

/* ============================================================================
 * The keyboard escape (AAP 0.6.5: every control keeps a keyboard path)
 * ========================================================================== */

describe('terminal keyboard escape', () => {
  it('leaves Shift+Tab to the browser and still sends plain Tab to the PTY', () => {
    const { container } = render(terminalElement());
    const socket = registry.last();
    act(() => {
      socket.emitOpen();
    });

    const textarea = keyboardSurface(container);
    // A Shift+Tab keydown must reach the browser untouched: xterm skips its own
    // handling without preventing the default, so Tab navigation moves focus to
    // the previous focusable control and no backtab reaches the shell.
    const shiftTab = new KeyboardEvent('keydown', {
      key: 'Tab',
      code: 'Tab',
      keyCode: 9,
      shiftKey: true,
      bubbles: true,
      cancelable: true,
    });
    act(() => {
      textarea.dispatchEvent(shiftTab);
    });
    expect(shiftTab.defaultPrevented).toBe(false);
    expect(countFrames(socket, 'input')).toBe(0);

    // Plain Tab is the shell's completion key: it must still be sent as `\t`.
    act(() => {
      fireEvent.keyDown(textarea, { key: 'Tab', code: 'Tab', keyCode: 9 });
    });
    expect(countFrames(socket, 'input')).toBe(1);
    expect(sentFrames(socket)).toContainEqual({ type: 'input', data: '\t' });
  });

  it('describes the terminal surface with the hint that names the Shift+Tab chord', () => {
    const { container } = render(terminalElement());
    const surface = sessionSurface(container);
    const describedBy = surface.getAttribute('aria-describedby');
    expect(describedBy).not.toBeNull();

    const hint = [...container.querySelectorAll<HTMLElement>('[id]')].find(
      (element) => element.id === describedBy,
    );
    expect(hint?.textContent).toContain('Tab is sent to the shell.');
    expect(hint?.textContent).toContain('Shift+Tab moves focus out of the terminal.');
  });
});

/* ============================================================================
 * Close codes, close reasons and end states (AAP 0.4.5, 0.7.5)
 * ========================================================================== */

interface CloseCodeCase {
  readonly code: number;
  readonly reason: TerminalCloseReason;
  readonly text: string;
}

/** Every close code the terminal contract documents, each after a handshake. */
const CLOSE_CODE_CASES: readonly CloseCodeCase[] = [
  { code: 1000, reason: 'closed', text: 'Disconnected - connection closed.' },
  { code: 1001, reason: 'host_restarted', text: 'Disconnected - host restarted.' },
  { code: 1012, reason: 'backend_restarted', text: 'Disconnected - backend restarted.' },
  { code: 4401, reason: 'auth_error', text: 'Terminal session unauthorised' },
  { code: 4403, reason: 'auth_error', text: 'Terminal session unauthorised' },
  { code: 4408, reason: 'session_expired', text: 'Session expired.' },
];

interface ClosedFrameCase {
  readonly reason: string;
  readonly expected: TerminalCloseReason;
  readonly code: number;
  readonly text: string;
}

/** Server `closed` frames: the named reasons, and any other rendered verbatim. */
const CLOSED_FRAME_CASES: readonly ClosedFrameCase[] = [
  {
    reason: 'host_restarted',
    expected: 'host_restarted',
    code: 1001,
    text: 'Disconnected - host restarted.',
  },
  {
    reason: 'agent_restarted',
    expected: 'host_restarted',
    code: 1001,
    text: 'Disconnected - host restarted.',
  },
  {
    reason: 'backend_restarted',
    expected: 'backend_restarted',
    code: 1012,
    text: 'Disconnected - backend restarted.',
  },
  { reason: 'session_expired', expected: 'session_expired', code: 4408, text: 'Session expired.' },
  { reason: 'idle_timeout', expected: 'session_expired', code: 1000, text: 'Session expired.' },
  { reason: 'kernel panic', expected: 'closed', code: 1000, text: 'Disconnected - kernel panic.' },
  { reason: '', expected: 'closed', code: 1000, text: 'Disconnected - connection closed.' },
];

describe('terminal close codes and end states', () => {
  it.each(CLOSE_CODE_CASES)(
    'keeps close code $code as $reason and never retries it',
    ({ code, reason, text }) => {
      const onClose = vi.fn();
      const { container } = render(terminalElement({ onClose }));
      const socket = registry.last();

      // The documented wire shape: the server accepts the socket, then closes it
      // with the code, so the refusal lands after the handshake completed.
      act(() => {
        socket.emitOpen();
        socket.emitClose(code, 'closed by the control plane');
      });

      expect(onClose).toHaveBeenCalledTimes(1);
      expect(onClose).toHaveBeenCalledWith(reason, code);
      expect(statusText(container)).toContain(text);
      expect(statusText(container)).toContain(`Close code ${String(code)}.`);
      expect(sessionSurface(container).getAttribute('data-session-state')).toBe('closed');
      expect(sessionSurface(container).getAttribute('data-accepting-input')).toBe('false');

      act(() => {
        vi.advanceTimersByTime(PAST_ALL_RETRIES_MS);
      });
      expect(registry.instances).toHaveLength(1);
      expect(onClose).toHaveBeenCalledTimes(1);
    },
  );

  it.each(CLOSED_FRAME_CASES)(
    'renders a server closed frame with reason "$reason" as $expected',
    ({ reason, expected, code, text }) => {
      const onClose = vi.fn();
      const { container } = render(terminalElement({ onClose }));
      const socket = registry.last();
      act(() => {
        socket.emitOpen();
      });

      deliver(socket, { type: 'closed', reason });

      expect(statusText(container)).toContain(text);
      expect(statusText(container)).toContain(`Close code ${String(code)}.`);
      expect(statusText(container)).toContain('Open a new session to continue.');
      expect(sessionSurface(container).getAttribute('data-session-state')).toBe('closed');
      expect(sessionSurface(container).getAttribute('data-accepting-input')).toBe('false');
      expect(onClose).toHaveBeenCalledTimes(1);
      expect(onClose).toHaveBeenCalledWith(expected, code);

      act(() => {
        vi.advanceTimersByTime(PAST_ALL_RETRIES_MS);
      });
      expect(registry.instances).toHaveLength(1);
      expect(onClose).toHaveBeenCalledTimes(1);
    },
  );

  it('shows the shell exit code and reports it once', () => {
    const onClose = vi.fn();
    const onExit = vi.fn();
    const { container } = render(terminalElement({ onClose, onExit }));
    const socket = registry.last();
    act(() => {
      socket.emitOpen();
    });

    deliver(socket, { type: 'exit', exit_code: 137 });

    expect(statusText(container)).toContain('Shell exited with code 137.');
    expect(statusText(container)).toContain('Close code 1000.');
    expect(statusText(container)).toContain('Open a new session to continue.');
    expect(onExit).toHaveBeenCalledTimes(1);
    expect(onExit).toHaveBeenCalledWith(137);
    expect(onClose).toHaveBeenCalledTimes(1);
    expect(onClose).toHaveBeenCalledWith('exit', 1000);
    expect(sessionSurface(container).getAttribute('data-session-state')).toBe('closed');
    expect(sessionSurface(container).getAttribute('data-accepting-input')).toBe('false');

    // The socket close that follows the exit frame must not report a second outcome.
    act(() => {
      vi.advanceTimersByTime(PAST_ALL_RETRIES_MS);
    });
    expect(onClose).toHaveBeenCalledTimes(1);
    expect(onExit).toHaveBeenCalledTimes(1);
    expect(registry.instances).toHaveLength(1);
  });

  it('ends the session as session_expired once the idle timeout passes with no traffic', () => {
    const onClose = vi.fn();
    const { container } = render(terminalElement({ onClose }));
    const socket = registry.last();
    act(() => {
      socket.emitOpen();
    });

    act(() => {
      vi.advanceTimersByTime(DEFAULT_IDLE_TIMEOUT_MS - 1);
    });
    expect(sessionSurface(container).getAttribute('data-session-state')).toBe('open');

    // One output frame restarts the watchdog, so the next full window must pass.
    deliver(socket, { type: 'data', seq: 1, data: 'still here' });
    act(() => {
      vi.advanceTimersByTime(DEFAULT_IDLE_TIMEOUT_MS - 1);
    });
    expect(sessionSurface(container).getAttribute('data-session-state')).toBe('open');

    act(() => {
      vi.advanceTimersByTime(1);
    });

    expect(statusText(container)).toContain('Session expired.');
    expect(statusText(container)).toContain('Close code 4408.');
    expect(sessionSurface(container).getAttribute('data-session-state')).toBe('closed');
    expect(countFrames(socket, 'close')).toBe(1);
    expect(onClose).toHaveBeenCalledTimes(1);
    expect(onClose).toHaveBeenCalledWith('session_expired', 4408);
    expect(socket.closeCalls).toEqual([{ code: 1000, reason: '' }]);
  });
});

/* ============================================================================
 * The console record of a close (AAP 0.7.5: a failure is never silent)
 * ========================================================================== */

interface ConsoleRecordCase {
  readonly label: string;
  readonly end: (socket: FakeWebSocket) => void;
  readonly line: string;
}

const CONSOLE_RECORD_CASES: readonly ConsoleRecordCase[] = [
  {
    label: 'a backend-restart socket close',
    end: (socket) => {
      socket.emitClose(1012, 'service restart');
    },
    line: 'terminal session closed: reason=backend_restarted close_code=1012',
  },
  {
    label: 'a server closed frame with reason idle_timeout',
    end: (socket) => {
      socket.emitMessage(JSON.stringify({ type: 'closed', reason: 'idle_timeout' }));
    },
    line: 'terminal session closed: reason=session_expired close_code=1000',
  },
];

describe('terminal close console record', () => {
  it.each(CONSOLE_RECORD_CASES)(
    'logs one diagnostic line for $label that names the reason and the close code',
    ({ end, line }) => {
      const warn = vi.spyOn(console, 'warn').mockImplementation(() => undefined);
      render(terminalElement());
      const socket = registry.last();
      act(() => {
        socket.emitOpen();
      });

      act(() => {
        end(socket);
      });

      expect(warn).toHaveBeenCalledTimes(1);
      expect(warn).toHaveBeenCalledWith(line);
      // The exact line is the assertion: no ticket, frame payload or typed
      // text can be in it.
      expect(String(warn.mock.calls[0]?.[0])).not.toContain(TICKET);

      act(() => {
        vi.advanceTimersByTime(PAST_ALL_RETRIES_MS);
      });
      expect(warn).toHaveBeenCalledTimes(1);
    },
  );
});

/* ============================================================================
 * The reconnect decision and its bounded backoff (AAP 0.4.5)
 * ========================================================================== */

describe('terminal reconnect policy', () => {
  it('retries a socket that never opened after 500 ms and reaches open on the retry', () => {
    const onClose = vi.fn();
    const { container } = render(terminalElement({ onClose }));
    const first = registry.last();

    act(() => {
      first.emitClose(1006, 'abnormal');
    });

    expect(statusText(container)).toContain('Connection lost - reconnecting (attempt 1 of 3)');
    expect(sessionSurface(container).getAttribute('data-session-state')).toBe('reconnecting');
    expect(sessionSurface(container).getAttribute('data-accepting-input')).toBe('false');

    act(() => {
      vi.advanceTimersByTime(RETRY_DELAYS_MS[0] - 1);
    });
    expect(registry.instances).toHaveLength(1);

    act(() => {
      vi.advanceTimersByTime(1);
    });
    expect(registry.instances).toHaveLength(2);
    const retry = registry.last();
    expect(retry.url).toBe(first.url);

    act(() => {
      retry.emitOpen();
    });
    expect(statusText(container)).toContain('Connected');
    expect(sessionSurface(container).getAttribute('data-session-state')).toBe('open');
    expect(sessionSurface(container).getAttribute('data-accepting-input')).toBe('true');
    expect(onClose).not.toHaveBeenCalled();
  });

  it('gives up as connection_lost after three bounded retries at 500 / 1000 / 2000 ms', () => {
    const onClose = vi.fn();
    const { container } = render(terminalElement({ onClose }));
    const first = registry.last();

    act(() => {
      first.emitClose(1006, 'abnormal');
    });

    for (const [index, delay] of RETRY_DELAYS_MS.entries()) {
      const attempt = index + 1;
      expect(statusText(container)).toContain(
        `Connection lost - reconnecting (attempt ${String(attempt)} of 3)`,
      );
      const socketsBefore = registry.instances.length;

      // The delay is exact: nothing is retried before it elapses, and the retry
      // arrives on its last millisecond.
      act(() => {
        vi.advanceTimersByTime(delay - 1);
      });
      expect(registry.instances).toHaveLength(socketsBefore);
      expect(onClose).not.toHaveBeenCalled();

      act(() => {
        vi.advanceTimersByTime(1);
      });
      expect(registry.instances).toHaveLength(socketsBefore + 1);
      const socket = registry.last();
      expect(socket.url).toBe(first.url);

      act(() => {
        socket.emitClose(1006, 'abnormal');
      });
    }

    expect(registry.instances).toHaveLength(1 + RETRY_DELAYS_MS.length);
    expect(statusText(container)).toContain('Connection lost - could not reconnect.');
    expect(sessionSurface(container).getAttribute('data-session-state')).toBe('closed');
    expect(onClose).toHaveBeenCalledTimes(1);
    expect(onClose).toHaveBeenCalledWith('connection_lost', 1006);

    act(() => {
      vi.advanceTimersByTime(PAST_ALL_RETRIES_MS);
    });
    expect(registry.instances).toHaveLength(1 + RETRY_DELAYS_MS.length);
    expect(onClose).toHaveBeenCalledTimes(1);
  });

  it('treats a retried socket that opened as spending the ticket, so its later drop ends the session', () => {
    const onClose = vi.fn();
    const { container } = render(terminalElement({ onClose }));

    act(() => {
      registry.last().emitClose(1006, 'abnormal');
    });
    act(() => {
      vi.advanceTimersByTime(RETRY_DELAYS_MS[0]);
    });
    const retry = registry.last();
    expect(registry.instances).toHaveLength(2);

    act(() => {
      retry.emitOpen();
    });
    act(() => {
      retry.emitClose(1006, 'abnormal');
    });

    expect(statusText(container)).toContain('Connection lost - could not reconnect.');
    expect(sessionSurface(container).getAttribute('data-session-state')).toBe('closed');
    expect(onClose).toHaveBeenCalledTimes(1);
    expect(onClose).toHaveBeenCalledWith('connection_lost', 1006);

    act(() => {
      vi.advanceTimersByTime(PAST_ALL_RETRIES_MS);
    });
    expect(registry.instances).toHaveLength(2);
  });

  it('resolves a 4401 refusal on a retried socket as an auth error with no further retry', () => {
    const onClose = vi.fn();
    const { container } = render(terminalElement({ onClose }));

    act(() => {
      registry.last().emitClose(1006, 'abnormal');
    });
    act(() => {
      vi.advanceTimersByTime(RETRY_DELAYS_MS[0]);
    });
    expect(registry.instances).toHaveLength(2);

    act(() => {
      registry.last().emitClose(4401, 'ticket already used');
    });

    expect(statusText(container)).toContain('Terminal session unauthorised');
    expect(sessionSurface(container).getAttribute('data-session-state')).toBe('closed');
    expect(onClose).toHaveBeenCalledTimes(1);
    expect(onClose).toHaveBeenCalledWith('auth_error', 4401);

    act(() => {
      vi.advanceTimersByTime(PAST_ALL_RETRIES_MS);
    });
    expect(registry.instances).toHaveLength(2);
    expect(onClose).toHaveBeenCalledTimes(1);
  });
});

/* ============================================================================
 * Flow control and sequence accounting (AAP 0.4.5)
 * ========================================================================== */

interface FlowCase {
  readonly pendingBytes: number;
  readonly paused: boolean;
  readonly expected: 'pause' | 'resume' | null;
}

const FLOW_CASES: readonly FlowCase[] = [
  { pendingBytes: 0, paused: false, expected: null },
  { pendingBytes: TERMINAL_HIGH_WATER_BYTES - 1, paused: false, expected: null },
  { pendingBytes: TERMINAL_HIGH_WATER_BYTES, paused: false, expected: 'pause' },
  { pendingBytes: TERMINAL_HIGH_WATER_BYTES + 1, paused: false, expected: 'pause' },
  // Paused at or above the high mark: neither a second pause nor a resume.
  { pendingBytes: TERMINAL_HIGH_WATER_BYTES, paused: true, expected: null },
  // Between the marks while paused: the hysteresis that stops pause/resume flapping.
  { pendingBytes: TERMINAL_LOW_WATER_BYTES + 1, paused: true, expected: null },
  { pendingBytes: TERMINAL_LOW_WATER_BYTES, paused: true, expected: 'resume' },
  { pendingBytes: 0, paused: true, expected: 'resume' },
];

describe('terminal flow control', () => {
  it.each(FLOW_CASES)(
    'nextFlowCommand($pendingBytes, paused: $paused) is $expected',
    ({ pendingBytes, paused, expected }) => {
      expect(nextFlowCommand(pendingBytes, paused)).toBe(expected);
    },
  );

  it('pauses the agent once when output crosses the high water mark and resumes after the buffer drains', async () => {
    const { container } = render(terminalElement());
    const socket = registry.last();
    act(() => {
      socket.emitOpen();
    });

    const flood = 'x'.repeat(TERMINAL_HIGH_WATER_BYTES + 1);
    deliver(socket, { type: 'data', seq: 1, data: flood });
    expect(countFrames(socket, 'pause')).toBe(1);
    expect(countFrames(socket, 'resume')).toBe(0);

    // A second flood while already paused must not repeat the pause.
    deliver(socket, { type: 'data', seq: 2, data: flood });
    expect(countFrames(socket, 'pause')).toBe(1);

    // xterm's write scheduler drains on a task; one millisecond is far short of
    // the idle watchdog and enough for both writes to land.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1);
    });

    expect(countFrames(socket, 'pause')).toBe(1);
    expect(countFrames(socket, 'resume')).toBe(1);
    expect(sessionSurface(container).getAttribute('data-session-state')).toBe('open');
  });

  it('reports a sequence gap in the banner while staying in the open state', () => {
    const { container } = render(terminalElement());
    const socket = registry.last();
    act(() => {
      socket.emitOpen();
    });

    deliver(socket, { type: 'data', seq: 1, data: 'a' });
    // Frames 2 to 5 never arrived, so four are missing between the two.
    deliver(socket, { type: 'data', seq: 6, data: 'b' });

    expect(statusText(container)).toContain('4 frames dropped');
    expect(statusText(container)).toContain('Connected');
    expect(sessionSurface(container).getAttribute('data-session-state')).toBe('open');
    expect(sessionSurface(container).getAttribute('data-accepting-input')).toBe('true');
  });
});

/* ============================================================================
 * Debounced container resize
 * ========================================================================== */

describe('terminal resize', () => {
  it('debounces a resize and sends a new resize frame only when the measured geometry changes', async () => {
    // jsdom reports no text metrics and no layout, so the fit addon measures
    // nothing on its own. The two doubles below supply the browser measurement
    // it reads — a 10 x 10 px character cell, and the box of the element the
    // terminal is mounted in — which is what makes a measured size change
    // reproducible in this harness.
    class MeasuredCellContext {
      font = '';

      measureText(text: string): {
        width: number;
        fontBoundingBoxAscent: number;
        fontBoundingBoxDescent: number;
      } {
        return { width: text.length * 10, fontBoundingBoxAscent: 8, fontBoundingBoxDescent: 2 };
      }
    }

    class MeasuredOffscreenCanvas {
      readonly width: number;
      readonly height: number;

      constructor(width: number, height: number) {
        this.width = width;
        this.height = height;
      }

      getContext(): MeasuredCellContext {
        return new MeasuredCellContext();
      }
    }

    vi.stubGlobal('OffscreenCanvas', MeasuredOffscreenCanvas);

    const observerCallbacks: ResizeObserverCallback[] = [];

    /** A ResizeObserver the test fires itself, so no notification races a timer. */
    class ControlledResizeObserver implements ResizeObserver {
      constructor(callback: ResizeObserverCallback) {
        observerCallbacks.push(callback);
      }

      observe(): void {
        // Notifications are fired by the test.
      }

      unobserve(): void {
        // Nothing to release.
      }

      disconnect(): void {
        // Nothing to release.
      }
    }

    vi.stubGlobal('ResizeObserver', ControlledResizeObserver);

    const box = { width: '1200px', height: '400px' };
    let surface: HTMLElement | null = null;
    const computedStyle = window.getComputedStyle.bind(window);
    vi.spyOn(window, 'getComputedStyle').mockImplementation((element: Element) => {
      const computed = computedStyle(element);
      if (surface === null || element !== surface) {
        return computed;
      }
      return {
        getPropertyValue: (property: string): string => {
          if (property === 'width') {
            return box.width;
          }
          if (property === 'height') {
            return box.height;
          }
          return computed.getPropertyValue(property);
        },
      } as CSSStyleDeclaration;
    });

    const { container } = render(terminalElement());
    surface = sessionSurface(container);
    const socket = registry.last();
    act(() => {
      socket.emitOpen();
    });

    const initial = sentFrames(socket)[0];
    if (initial === undefined || initial.type !== 'resize') {
      throw new Error(`expected a resize frame first, got ${JSON.stringify(initial)}`);
    }
    expect(Number.isInteger(initial.cols)).toBe(true);
    expect(Number.isInteger(initial.rows)).toBe(true);

    const fireResize = (): void => {
      for (const callback of observerCallbacks) {
        callback([], {} as ResizeObserver);
      }
    };

    // Nothing is sent until the drag has settled for the full debounce window.
    act(() => {
      fireResize();
    });
    await act(async () => {
      await vi.advanceTimersByTimeAsync(RESIZE_DEBOUNCE_MS - 1);
    });
    expect(sentFrames(socket)).toHaveLength(1);

    // The re-measure reports the same geometry, so no duplicate frame is sent.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1);
    });
    expect(sentFrames(socket)).toHaveLength(1);

    // A genuinely larger box produces exactly one new resize frame.
    box.width = '2000px';
    act(() => {
      fireResize();
    });
    await act(async () => {
      await vi.advanceTimersByTimeAsync(RESIZE_DEBOUNCE_MS);
    });

    const frames = sentFrames(socket);
    expect(frames).toHaveLength(2);
    const resized = frames[1];
    if (resized === undefined || resized.type !== 'resize') {
      throw new Error(`expected a second resize frame, got ${JSON.stringify(resized)}`);
    }
    expect(Number.isInteger(resized.cols)).toBe(true);
    expect(Number.isInteger(resized.rows)).toBe(true);
    expect(resized.cols).toBeGreaterThan(0);
    expect(resized.rows).toBeGreaterThan(0);
    expect(resized.cols).toBeGreaterThan(initial.cols);
    expect(resized.rows).toBe(initial.rows);

    // The same box once more: still no third frame.
    act(() => {
      fireResize();
    });
    await act(async () => {
      await vi.advanceTimersByTimeAsync(RESIZE_DEBOUNCE_MS);
    });
    expect(sentFrames(socket)).toHaveLength(2);
  });
});

/* ============================================================================
 * Lifetime: teardown and the deferred-ticket safeguard
 * ========================================================================== */

describe('terminal lifetime', () => {
  it('sends close, closes the socket and detaches every handler when the panel unmounts', () => {
    const onClose = vi.fn();
    const { unmount } = render(terminalElement({ onClose }));
    const socket = registry.last();
    act(() => {
      socket.emitOpen();
    });
    const sentBeforeUnmount = socket.sentFrames.length;

    unmount();
    // Teardown is deferred by one task, so React 19 StrictMode's development
    // double-invoke cannot close a socket the second setup still needs.
    act(() => {
      vi.advanceTimersByTime(1);
    });

    const frames = sentFrames(socket);
    expect(frames).toHaveLength(sentBeforeUnmount + 1);
    expect(frames[frames.length - 1]).toEqual({ type: 'close' });
    expect(socket.closeCalls).toEqual([{ code: 1000, reason: '' }]);
    expect(socket.onopen).toBeNull();
    expect(socket.onmessage).toBeNull();
    expect(socket.onclose).toBeNull();
    expect(socket.onerror).toBeNull();

    const settled = socket.sentFrames.length;
    act(() => {
      vi.advanceTimersByTime(PAST_ALL_RETRIES_MS);
    });
    expect(socket.sentFrames).toHaveLength(settled);
    expect(registry.instances).toHaveLength(1);
    // Unmounting is not a session outcome: onClose reports session ends only.
    expect(onClose).not.toHaveBeenCalled();
  });

  it('adopts the session under StrictMode double-invoked effects, spending the ticket on one socket', () => {
    const onClose = vi.fn();
    const { container, unmount } = render(<StrictMode>{terminalElement({ onClose })}</StrictMode>);

    expect(registry.instances).toHaveLength(1);
    const socket = registry.last();

    act(() => {
      socket.emitOpen();
    });
    expect(sessionSurface(container).getAttribute('data-session-state')).toBe('open');

    // The adopted socket is the live one: a frame it emits drives the state
    // machine and the banner the operator reads.
    deliver(socket, { type: 'data', seq: 1, data: 'a' });
    deliver(socket, { type: 'data', seq: 6, data: 'b' });
    expect(statusText(container)).toContain('4 frames dropped');

    act(() => {
      vi.advanceTimersByTime(PAST_ALL_RETRIES_MS);
    });
    expect(registry.instances).toHaveLength(1);
    expect(onClose).not.toHaveBeenCalled();

    unmount();
    act(() => {
      vi.advanceTimersByTime(1);
    });
    expect(socket.closeCalls).toEqual([{ code: 1000, reason: '' }]);
  });

  it('tears the old session down on its deferred timer when a new panel mounts with the same props', () => {
    const first = render(terminalElement());
    const firstSocket = registry.last();
    act(() => {
      firstSocket.emitOpen();
    });
    first.unmount();

    const second = render(terminalElement());
    const secondSocket = registry.last();
    expect(registry.instances).toHaveLength(2);

    act(() => {
      vi.advanceTimersByTime(1);
    });

    expect(firstSocket.closeCalls).toEqual([{ code: 1000, reason: '' }]);
    expect(firstSocket.onmessage).toBeNull();
    expect(secondSocket.closeCalls).toHaveLength(0);
    expect(secondSocket.onmessage).not.toBeNull();

    second.unmount();
    act(() => {
      vi.advanceTimersByTime(1);
    });
    expect(secondSocket.closeCalls).toEqual([{ code: 1000, reason: '' }]);
  });
});

