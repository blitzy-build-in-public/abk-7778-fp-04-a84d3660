/**
 * Behavioural tests for the terminal's reconnect decision and close-code policy
 * (AAP 0.4.5 browser WebSocket authentication, 0.6.4 gap 3, 0.7.3 terminal
 * close semantics).
 *
 * A terminal ticket is single-use and bound to its session (AAP 0.4.5), and
 * `POST /stream/tickets` mints only for `stream`, `logs` and `containers`
 * (AAP 0.7.3), so no endpoint refreshes a ticket for an existing session. The
 * component therefore distinguishes the two sockets a session can lose:
 *
 * - A socket that never opened may still carry an unused ticket: its transient
 *   close is retried with the same ticket under the bounded backoff, and a
 *   retry that opens is the server having consumed the ticket.
 * - A socket that opened has spent the ticket: its later transient drop ends
 *   the session as `connection_lost` at once so the parent opens a new one,
 *   because a retry would present the consumed ticket and be refused `4401`.
 *
 * The documented close codes (`1000`, `1001`, `4401`, `4403`, `4408`) are
 * classified before the spent-ticket rule, so a refusal delivered after an
 * accepted handshake — the shape a server that accepts and then closes with
 * the documented code produces — still resolves its own reason and never
 * `connection_lost`.
 *
 * The real component runs over the hand-written `FakeWebSocket` double in
 * `src/test/render.tsx` (AAP 0.5.4 pins no mocking library), with fake timers
 * advancing the reconnect backoff. The renderer may not mount under jsdom, so
 * nothing here asserts on xterm's DOM: the transport and the state machine are
 * the behaviour under test.
 */
import { act, render } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { installWebSocketFake } from '../../test/render';
import type { WebSocketFakeRegistry } from '../../test/render';
import { Terminal } from './Terminal';
import type { TerminalCloseReason } from './Terminal';

/** A session id in the ULID form `terminal_sessions.id` carries. */
const SESSION_ID = '01JQZX9K3M4N5P6Q7R8S9T0V1W';

/** `ws_url` exactly as the session-creation call returns it. */
const WS_URL = `/api/v1/terminals/${SESSION_ID}`;

/** The single-use ticket the session-creation call handed to the socket. */
const TICKET = 'ticket-1';

/** What `wsUrl(wsUrl, ticket)` builds from jsdom's `http://localhost/` origin. */
const SOCKET_URL = `ws://localhost${WS_URL}?ticket=${TICKET}`;

/** The reconnect delays the bounded backoff schedules, in order. */
const RETRY_DELAYS_MS = [500, 1_000, 2_000] as const;

/** Well past the largest backoff delay (2 s); the 15-minute idle watchdog stays armed. */
const PAST_ALL_RETRIES_MS = 10_000;

/** One documented close code and the end state the catalog assigns it. */
interface CloseCodeCase {
  readonly code: number;
  readonly reason: TerminalCloseReason;
  readonly text: string;
}

/**
 * Every close code of AAP 0.7.3's `/api/v1/terminals/{session_id}` semantics,
 * each delivered after a completed handshake so the spent-ticket flag is set.
 */
const CLOSE_CODE_CASES: readonly CloseCodeCase[] = [
  { code: 1000, reason: 'closed', text: 'Disconnected - connection closed.' },
  { code: 1001, reason: 'host_restarted', text: 'Disconnected - host restarted.' },
  { code: 4401, reason: 'auth_error', text: 'Terminal session unauthorised' },
  { code: 4403, reason: 'auth_error', text: 'Terminal session unauthorised' },
  { code: 4408, reason: 'session_expired', text: 'Session expired.' },
];

let registry: WebSocketFakeRegistry;

/** Mounts the terminal for one session and returns what the test reads back. */
function mount(onClose: (reason: TerminalCloseReason) => void): { container: HTMLElement } {
  const { container } = render(
    <Terminal sessionId={SESSION_ID} wsUrl={WS_URL} ticket={TICKET} onClose={onClose} />,
  );
  return { container };
}

beforeEach(() => {
  vi.useFakeTimers();
  registry = installWebSocketFake();
});

afterEach(() => {
  registry.uninstall();
  vi.useRealTimers();
});

describe('terminal reconnect decision', () => {
  it('resolves a drop after the socket opened as connection_lost without retrying the spent ticket', () => {
    const onClose = vi.fn();
    const { container } = mount(onClose);

    const socket = registry.last();
    expect(registry.instances).toHaveLength(1);
    expect(socket.url).toBe(SOCKET_URL);

    act(() => {
      socket.emitOpen();
    });
    expect(container.textContent).toContain('Connected');

    // A transient drop after the handshake completed: the server consumed the
    // single-use ticket on connect, so no retry can authenticate.
    act(() => {
      socket.emitClose(1006);
    });

    expect(onClose).toHaveBeenCalledTimes(1);
    expect(onClose).toHaveBeenCalledWith('connection_lost');
    expect(container.textContent).toContain('Connection lost - could not reconnect.');
    expect(container.textContent).toContain('Open a new session to continue.');
    expect(container.textContent).not.toContain('reconnecting');
    expect(container.querySelector('[data-session-state="closed"]')).not.toBeNull();
    expect(container.querySelector('[data-accepting-input="false"]')).not.toBeNull();

    // Well past the largest backoff: no retry timer was ever armed.
    act(() => {
      vi.advanceTimersByTime(PAST_ALL_RETRIES_MS);
    });
    expect(registry.instances).toHaveLength(1);
    expect(onClose).toHaveBeenCalledTimes(1);
  });

  it('retries a socket that never opened with the same ticket and reaches open on the retry', () => {
    const onClose = vi.fn();
    const { container } = mount(onClose);
    const first = registry.last();

    act(() => {
      first.emitClose(1006);
    });

    expect(container.textContent).toContain('Connection lost - reconnecting (attempt 1 of 3)');
    expect(registry.instances).toHaveLength(1);

    act(() => {
      vi.advanceTimersByTime(RETRY_DELAYS_MS[0]);
    });

    expect(registry.instances).toHaveLength(2);
    const retry = registry.last();
    expect(retry.url).toBe(first.url);
    expect(retry.url).toContain(`ticket=${TICKET}`);

    act(() => {
      retry.emitOpen();
    });

    expect(container.textContent).toContain('Connected');
    expect(onClose).not.toHaveBeenCalled();
  });

  it('treats a retried socket that opened as spending the ticket, so its later drop does not retry', () => {
    const onClose = vi.fn();
    const { container } = mount(onClose);

    act(() => {
      registry.last().emitClose(1006);
    });
    act(() => {
      vi.advanceTimersByTime(RETRY_DELAYS_MS[0]);
    });
    const retry = registry.last();
    expect(registry.instances).toHaveLength(2);

    act(() => {
      retry.emitOpen();
      retry.emitClose(1006);
    });

    expect(onClose).toHaveBeenCalledTimes(1);
    expect(onClose).toHaveBeenCalledWith('connection_lost');
    expect(container.textContent).toContain('Connection lost - could not reconnect.');

    act(() => {
      vi.advanceTimersByTime(PAST_ALL_RETRIES_MS);
    });
    expect(registry.instances).toHaveLength(2);
  });

  it('ends in connection_lost when every attempt fails without opening', () => {
    const onClose = vi.fn();
    const { container } = mount(onClose);

    act(() => {
      registry.last().emitClose(1006);
    });

    for (const [index, delay] of RETRY_DELAYS_MS.entries()) {
      expect(container.textContent).toContain(
        `Connection lost - reconnecting (attempt ${String(index + 1)} of 3)`,
      );
      act(() => {
        vi.advanceTimersByTime(delay);
      });
      const attempt = registry.last();
      expect(attempt.url).toBe(SOCKET_URL);
      act(() => {
        attempt.emitClose(1006);
      });
    }

    expect(registry.instances).toHaveLength(1 + RETRY_DELAYS_MS.length);
    expect(onClose).toHaveBeenCalledTimes(1);
    expect(onClose).toHaveBeenCalledWith('connection_lost');
    expect(container.textContent).toContain('Connection lost - could not reconnect.');
    expect(container.textContent).not.toContain('reconnecting');

    act(() => {
      vi.advanceTimersByTime(PAST_ALL_RETRIES_MS);
    });
    expect(registry.instances).toHaveLength(1 + RETRY_DELAYS_MS.length);
  });
});

/**
 * The geometry the component puts on the wire, against the range
 * `backend/app/schemas/terminals.py` accepts (20-500 columns, 5-200 rows). A
 * `resize` frame outside that range is dropped by
 * `routes_terminals._pump_browser` while the component records the size as
 * sent, so the clamp is what keeps the PTY and the renderer in step.
 */
describe('terminal geometry', () => {
  /** Mounts one session with a requested initial geometry and returns its socket. */
  function mountSized(cols?: number, rows?: number): ReturnType<WebSocketFakeRegistry['last']> {
    render(
      <Terminal
        sessionId={SESSION_ID}
        wsUrl={WS_URL}
        ticket={TICKET}
        cols={cols}
        rows={rows}
      />,
    );
    return registry.last();
  }

  /** Every frame the component sent, parsed. */
  function sent(socket: ReturnType<WebSocketFakeRegistry['last']>): unknown[] {
    return socket.sentFrames.map((raw) => JSON.parse(raw) as unknown);
  }

  it.each([
    { cols: 1000, rows: 900, expected: { cols: 500, rows: 200 } },
    { cols: 501, rows: 201, expected: { cols: 500, rows: 200 } },
    { cols: 2, rows: 1, expected: { cols: 20, rows: 5 } },
    { cols: 120, rows: 40, expected: { cols: 120, rows: 40 } },
    { cols: undefined, rows: undefined, expected: { cols: 80, rows: 24 } },
  ])(
    'clamps a requested $cols x $rows geometry to $expected.cols x $expected.rows on the resize frame',
    ({ cols, rows, expected }) => {
      const socket = mountSized(cols, rows);

      act(() => {
        socket.emitOpen();
      });

      expect(sent(socket)).toEqual([{ type: 'resize', ...expected }]);
    },
  );

  it('records the clamped geometry as sent, so a fitting panel sends no duplicate frame', () => {
    const socket = mountSized(1000, 900);

    act(() => {
      socket.emitOpen();
    });
    // The stubbed ResizeObserver fires once on observe and the debounce settles
    // well inside this window: the re-measure reports the same clamped size, so
    // the equality guard suppresses a second frame.
    act(() => {
      vi.advanceTimersByTime(PAST_ALL_RETRIES_MS);
    });

    expect(sent(socket)).toEqual([{ type: 'resize', cols: 500, rows: 200 }]);
  });
});

describe('terminal close-code classification', () => {
  it.each(CLOSE_CODE_CASES)(
    'keeps close $code as $reason even when the refusal follows a completed handshake',
    ({ code, reason, text }) => {
      const onClose = vi.fn();
      const { container } = mount(onClose);
      const socket = registry.last();

      // The documented wire shape: the server accepts the socket, then closes
      // it with the code, so the handshake completes before the refusal lands.
      act(() => {
        socket.emitOpen();
        socket.emitClose(code);
      });

      expect(onClose).toHaveBeenCalledTimes(1);
      expect(onClose).toHaveBeenCalledWith(reason);
      expect(container.textContent).toContain(text);

      act(() => {
        vi.advanceTimersByTime(PAST_ALL_RETRIES_MS);
      });
      expect(registry.instances).toHaveLength(1);
    },
  );
});
