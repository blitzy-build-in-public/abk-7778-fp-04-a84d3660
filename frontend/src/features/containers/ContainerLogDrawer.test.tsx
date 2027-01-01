/**
 * Behavioural tests for the container log drawer's flow control and stream
 * handling (`frontend/src/features/containers/ContainerLogDrawer.tsx`; AAP
 * 0.4.5 backpressure and bounded buffering, the container-log socket's
 * `pause`/`resume`/`close` frames, AAP 0.14.2 deterministic component tests).
 *
 * The flow-control water marks are measured on the render backlog — lines
 * received but not yet committed to the DOM — because the retained buffer only
 * grows to `MAX_LINES` and never shrinks. These cases pin that choice as
 * behaviour: a burst crossing the high mark pauses exactly once, React's commit
 * drains the backlog past the low mark and resumes without the operator, a
 * later burst pauses again, and a pause the operator asked for is never lifted
 * by the drain. The pure helper is tested at both marks and along a rising and
 * falling trace, so the thresholds are proven without a 2,000-row render.
 *
 * The remaining cases pin the behaviour around the stream that the flow-control
 * change must not disturb: a line renders, 2,001 lines keep the newest
 * `MAX_LINES` rows and show the "N lines dropped" notice, an `end` frame ends
 * the stream with a `close` frame, and unmounting an open drawer sends `close`.
 * The coalesced-frame cases pin the other half of the same plan sentence: a
 * `log` frame carrying `dropped` adds its count to the same notice — alongside
 * a line, with no line at all, or not at all when it carries no usable line and
 * no positive count — and the notice stays once the stream ends.
 *
 * Determinism (AAP 0.14.2): the ticket mint and the socket are the hand-written
 * doubles in `src/test/render.tsx`, nothing reaches the network, no timer is
 * used, and every case builds its own query cache and socket registry.
 */
import { act, fireEvent, screen, waitFor } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { Mock } from 'vitest';

import { createFetchStub, installWebSocketFake, renderWithProviders } from '../../test/render';
import type { FakeWebSocket, FetchStub, WebSocketFakeRegistry } from '../../test/render';
import {
  ContainerLogDrawer,
  MAX_LINES,
  PAUSE_ABOVE,
  RESUME_BELOW,
  nextFlowCommand,
} from './ContainerLogDrawer';

/* ============================================================================
 * Fixtures and doubles
 * ========================================================================== */

/** A host id in the ULID form `hosts.id` carries. */
const HOST_ID = '01JQZX9K3M4N5P6Q7R8S9T0V1W';

/** The container the drawer streams: `id` addresses the stream, `name` titles it. */
const CONTAINER = { id: '9f2c41d7a6b8', name: 'api-gateway' };

/** The one-use ticket the stubbed `POST /api/v1/stream/tickets` hands back. */
const TICKET = { ticket: 't-1', expires_at: '2026-05-04T10:16:30Z' };

/**
 * One `log` frame as the server sends it: a line, the `dropped` count of a
 * coalesced frame, or both — a coalesced frame that carries only the notice
 * omits or nulls `line` (plan 0.4.5).
 */
interface LogFrame {
  readonly type: 'log';
  readonly line?: string | null;
  readonly dropped?: number | null;
}

/** Any frame a case hands the socket, malformed shapes the parser must reject included. */
type InboundFrame = LogFrame | Record<string, unknown>;

/** One frame as the drawer sends it: `pause`, `resume` or `close` — never log data. */
interface OutboundFrame {
  readonly type: 'pause' | 'resume' | 'close';
}

let stub: FetchStub;
let registry: WebSocketFakeRegistry;
let onClose: Mock<() => void>;

beforeEach(() => {
  onClose = vi.fn<() => void>();
  stub = createFetchStub({
    'POST /api/v1/stream/tickets': () => ({ body: TICKET }),
  });
  stub.install();
  registry = installWebSocketFake();
});

afterEach(() => {
  registry.uninstall();
  stub.uninstall();
});

/** `count` log frames numbered from `first`, so a case can tell rows apart. */
function logBurst(count: number, first = 1): LogFrame[] {
  return Array.from({ length: count }, (_, index) => ({
    type: 'log' as const,
    line: `line ${String(first + index)}`,
  }));
}

/** What one mounted drawer hands back for a case to drive and read. */
interface MountedDrawer {
  socket: FakeWebSocket;
  unmount: () => void;
}

/**
 * Render the drawer open, wait for the stubbed ticket mint to open its socket
 * and fire the socket's `open` event, so every case starts from a live stream.
 */
async function mountOpenDrawer(): Promise<MountedDrawer> {
  const { unmount } = renderWithProviders(
    <ContainerLogDrawer hostId={HOST_ID} container={CONTAINER} open onClose={onClose} />,
  );
  await waitFor(() => {
    expect(registry.instances).toHaveLength(1);
  });
  const socket = registry.last();
  act(() => {
    socket.emitOpen();
  });
  return { socket, unmount };
}

/**
 * Deliver a batch of server frames before React commits any of them, the way a
 * daemon burst arrives between two renders. `act` flushes the commit and the
 * drain effect before it returns.
 */
function deliverBatch(socket: FakeWebSocket, frames: readonly InboundFrame[]): void {
  act(() => {
    for (const frame of frames) {
      socket.emitMessage(frame);
    }
  });
}

/** The frames the drawer sent, parsed, in order. */
function sentFrames(socket: FakeWebSocket): OutboundFrame[] {
  return socket.sent<OutboundFrame>();
}

/** The rows the log viewport currently holds. */
function renderedRows(): number {
  return screen.getByRole('log').children.length;
}

/* ============================================================================
 * Pure water-mark decision
 * ========================================================================== */

describe('nextFlowCommand water marks (plan 0.4.5)', () => {
  it('pauses at the high mark and resumes at the low mark', () => {
    expect([MAX_LINES, PAUSE_ABOVE, RESUME_BELOW]).toEqual([2000, 1500, 500]);

    expect(nextFlowCommand(PAUSE_ABOVE - 1, false)).toBeNull();
    expect(nextFlowCommand(PAUSE_ABOVE, false)).toBe('pause');
    expect(nextFlowCommand(PAUSE_ABOVE + 1, false)).toBe('pause');

    expect(nextFlowCommand(RESUME_BELOW + 1, true)).toBeNull();
    expect(nextFlowCommand(RESUME_BELOW, true)).toBe('resume');
    expect(nextFlowCommand(0, true)).toBe('resume');
  });

  it('strictly alternates pause and resume and never repeats a command', () => {
    // A backlog that rises through the high mark and then drains past the low
    // mark: one pause, one resume, and null everywhere else.
    const trace = [
      0,
      PAUSE_ABOVE - 1,
      PAUSE_ABOVE,
      PAUSE_ABOVE + 900,
      PAUSE_ABOVE,
      RESUME_BELOW + 1,
      RESUME_BELOW,
      0,
    ];
    let paused = false;
    const commands: ('pause' | 'resume' | null)[] = [];
    for (const backlog of trace) {
      const command = nextFlowCommand(backlog, paused);
      commands.push(command);
      if (command === 'pause') {
        paused = true;
      }
      if (command === 'resume') {
        paused = false;
      }
    }

    expect(commands).toEqual([null, null, 'pause', null, null, null, 'resume', null]);
    expect(paused).toBe(false);
  });
});

/* ============================================================================
 * Flow control over a live socket
 * ========================================================================== */

describe('container log drawer flow control (plan 0.4.5)', () => {
  it('pauses once per burst, resumes as React commits it, and pauses again on the next burst', async () => {
    const { socket } = await mountOpenDrawer();

    // Below the high mark a burst sends nothing.
    deliverBatch(socket, logBurst(PAUSE_ABOVE - 1));
    expect(sentFrames(socket)).toEqual([]);

    // At the high mark the drawer pauses, and the rest of the burst arriving
    // while that pause is held does not repeat it. Once React commits the lines
    // the backlog drains past the low mark and the drawer resumes without the
    // operator touching anything.
    deliverBatch(socket, logBurst(PAUSE_ABOVE + 500, PAUSE_ABOVE));
    expect(sentFrames(socket)).toEqual([{ type: 'pause' }, { type: 'resume' }]);

    // The pause re-arms after the resume: a second burst pauses and drains the
    // same way instead of running with flow control spent.
    deliverBatch(socket, logBurst(PAUSE_ABOVE, 3 * PAUSE_ABOVE));
    expect(sentFrames(socket)).toEqual([
      { type: 'pause' },
      { type: 'resume' },
      { type: 'pause' },
      { type: 'resume' },
    ]);
  });

  it('never auto-resumes an operator pause, and re-arms backpressure once the operator resumes', async () => {
    const { socket } = await mountOpenDrawer();

    fireEvent.click(screen.getByRole('button', { name: 'Pause' }));
    expect(sentFrames(socket)).toEqual([{ type: 'pause' }]);

    // A burst that would cross the high mark changes nothing while the operator
    // holds the pause, and the drain that follows does not resume it either.
    deliverBatch(socket, logBurst(PAUSE_ABOVE));
    expect(sentFrames(socket)).toEqual([{ type: 'pause' }]);

    fireEvent.click(screen.getByRole('button', { name: 'Resume' }));
    expect(sentFrames(socket)).toEqual([{ type: 'pause' }, { type: 'resume' }]);

    // With the operator's pause lifted, backpressure controls the stream again.
    deliverBatch(socket, logBurst(PAUSE_ABOVE, PAUSE_ABOVE + 1));
    expect(sentFrames(socket)).toEqual([
      { type: 'pause' },
      { type: 'resume' },
      { type: 'pause' },
      { type: 'resume' },
    ]);
  });
});

/* ============================================================================
 * Stream behaviour the flow control must not disturb
 * ========================================================================== */

describe('container log drawer stream handling', () => {
  it('renders a delivered log line and sends no frame for it', async () => {
    const { socket } = await mountOpenDrawer();

    deliverBatch(socket, [{ type: 'log', line: 'GET /health 200' }]);

    expect(screen.getByText('GET /health 200')).toBeInTheDocument();
    expect(sentFrames(socket)).toEqual([]);
  });

  it('keeps the newest MAX_LINES rows and shows the dropped notice', async () => {
    const { socket } = await mountOpenDrawer();

    deliverBatch(socket, logBurst(MAX_LINES + 1));

    expect(renderedRows()).toBe(MAX_LINES);
    expect(screen.getByText('1 lines dropped')).toBeInTheDocument();
    // The oldest line was trimmed away and the newest one is on screen.
    expect(screen.queryByText('line 1')).not.toBeInTheDocument();
    expect(screen.getByText(`line ${String(MAX_LINES + 1)}`)).toBeInTheDocument();
  });

  it('ends the stream on an end frame and sends close', async () => {
    const { socket } = await mountOpenDrawer();

    act(() => {
      socket.emitMessage({ type: 'end', reason: '' });
    });

    expect(
      screen.getByText(/container stopped or the stream was closed by the server/),
    ).toBeInTheDocument();
    expect(sentFrames(socket)).toEqual([{ type: 'close' }]);
    expect(socket.closeCalls.map((call) => call.code)).toEqual([1000]);
  });

  it('sends close when the drawer unmounts while the socket is open', async () => {
    const { socket, unmount } = await mountOpenDrawer();

    unmount();

    expect(sentFrames(socket)).toEqual([{ type: 'close' }]);
    expect(socket.closeCalls.map((call) => call.code)).toEqual([1000]);
  });
});

/* ============================================================================
 * Server-coalesced dropped counts (plan 0.4.5)
 * ========================================================================== */

/**
 * `log` frames carrying neither a string `line` nor a positive `dropped` count.
 * Each is malformed as far as the drawer is concerned, so it is ignored and
 * leaves the drawer exactly as it was.
 */
const IGNORED_LOG_FRAMES: readonly { readonly name: string; readonly frame: InboundFrame }[] = [
  { name: 'no members at all', frame: { type: 'log' } },
  { name: 'an absent line and a null count', frame: { type: 'log', dropped: null } },
  { name: 'a null line and a zero count', frame: { type: 'log', line: null, dropped: 0 } },
  { name: 'a null line and a negative count', frame: { type: 'log', line: null, dropped: -2 } },
  { name: 'a non-string line and no count', frame: { type: 'log', line: 42 } },
  { name: 'a non-numeric count and no line', frame: { type: 'log', dropped: '3' } },
];

describe('container log drawer coalesced dropped frames (plan 0.4.5)', () => {
  it('renders the coalesced line and shows the server dropped count', async () => {
    const { socket } = await mountOpenDrawer();

    deliverBatch(socket, [{ type: 'log', line: 'after the gap', dropped: 7 }]);

    expect(renderedRows()).toBe(1);
    expect(screen.getByText('after the gap')).toBeInTheDocument();
    const notice = screen.getByRole('status');
    expect(notice).toHaveTextContent('7 lines dropped');
    expect(notice).toHaveAttribute('aria-live', 'polite');
  });

  it('shows the notice for a notice-only frame and adds no row', async () => {
    const { socket } = await mountOpenDrawer();

    deliverBatch(socket, [{ type: 'log', dropped: 12 }]);

    expect(screen.queryByRole('log')).not.toBeInTheDocument();
    const notice = screen.getByRole('status');
    expect(notice).toHaveTextContent('12 lines dropped');
    expect(notice).toHaveAttribute('aria-live', 'polite');
  });

  it('keeps the notice when a notice-only frame is followed by an end frame', async () => {
    const { socket } = await mountOpenDrawer();

    act(() => {
      socket.emitMessage({ type: 'log', dropped: 4 });
      socket.emitMessage({ type: 'end', reason: '' });
    });

    expect(
      screen.getByText(/container stopped or the stream was closed by the server/),
    ).toBeInTheDocument();
    expect(screen.queryByRole('log')).not.toBeInTheDocument();
    // The closed-state summary carries `role="status"` itself, so the notice is
    // addressed by its text rather than by that role.
    const notice = screen.getByText('4 lines dropped');
    expect(notice).toHaveAttribute('role', 'status');
    expect(notice).toHaveAttribute('aria-live', 'polite');
  });

  it('adds the server count to the lines the buffer trim dropped in one notice', async () => {
    const { socket } = await mountOpenDrawer();

    deliverBatch(socket, [...logBurst(MAX_LINES), { type: 'log', line: 'burst tail', dropped: 5 }]);

    expect(renderedRows()).toBe(MAX_LINES);
    expect(screen.getByRole('status')).toHaveTextContent('6 lines dropped');
    expect(screen.queryByText('line 1')).not.toBeInTheDocument();
    expect(screen.getByText('burst tail')).toBeInTheDocument();
  });

  it.each(IGNORED_LOG_FRAMES)('ignores a log frame with $name', async ({ frame }) => {
    const { socket } = await mountOpenDrawer();

    deliverBatch(socket, [frame]);

    expect(screen.queryByRole('log')).not.toBeInTheDocument();
    expect(screen.queryByRole('status')).not.toBeInTheDocument();
    expect(sentFrames(socket)).toEqual([]);
  });
});
