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
 * The dialog cases pin the presentation contract the operator acts on (AAP
 * 0.6.2, 0.6.5): the stream is a `role="dialog"` / `aria-modal="true"` surface
 * named for its container, portalled out of the page so it is never appended
 * below the fold, focus moves into it on open and returns to the opener on
 * close, Escape and a scrim click both dismiss it through the one `close`
 * path, and Close works while the socket is still connecting. The dialog is
 * portalled into `document.body`, outside the render container, so every query
 * goes through Testing Library's `screen`.
 *
 * The follow cases pin the auto-scroll contract (AAP 0.7.5). jsdom has no
 * layout engine, so a browser-faithful double installs the viewport's scroll
 * geometry: a fixed client height, a scrollHeight that grows with every
 * rendered row and with content a commit has laid out, and a `scrollTop`
 * setter that clamps the way a browser clamps `scrollTop = scrollHeight`. With
 * that geometry the races a browser produces are reproducible: the drawer's own
 * scroll event arriving after a newer commit grew the content keeps following
 * on, while the operator scrolling up stops it, reveals "Jump to latest" and
 * clicking that button returns to the newest line and resumes following.
 *
 * Determinism (AAP 0.14.2): the ticket mint and the socket are the hand-written
 * doubles in `src/test/render.tsx`, nothing reaches the network, no timer is
 * used, and every case builds its own query cache and socket registry.
 */
import { act, fireEvent, screen, waitFor } from '@testing-library/react';
import { useState } from 'react';
import type { MouseEvent as ReactMouseEvent, ReactElement } from 'react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { Mock } from 'vitest';

import { Button } from '../../components/ui/Button';
import { createFetchStub, installWebSocketFake, renderWithProviders } from '../../test/render';
import { spacePx, zIndex } from '../../theme';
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

/** The accessible name the dialog takes from its title. */
const DIALOG_TITLE = `Logs — ${CONTAINER.name}`;

/** Label of the trigger the focus-return harness renders, as a container row names its action. */
const OPENER_LABEL = 'Logs';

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
  /** The render container the dialog portals out of, so a case can assert it did. */
  container: HTMLElement;
  unmount: () => void;
}

/**
 * Render the drawer open and wait for its stubbed ticket mint to create the
 * socket, leaving the connection connecting: the state a fast operator meets
 * between clicking Logs and the stream opening.
 */
async function mountDrawer(): Promise<MountedDrawer> {
  const { container, unmount } = renderWithProviders(
    <ContainerLogDrawer hostId={HOST_ID} container={CONTAINER} open onClose={onClose} />,
  );
  await waitFor(() => {
    expect(registry.instances).toHaveLength(1);
  });
  return { socket: registry.last(), container, unmount };
}

/**
 * The same, with the socket's `open` event fired, so the case starts from a
 * live stream.
 */
async function mountOpenDrawer(): Promise<MountedDrawer> {
  const mounted = await mountDrawer();
  act(() => {
    mounted.socket.emitOpen();
  });
  return mounted;
}

/**
 * The opener harness every dialog case that needs a real trigger renders: a
 * button that opens the dialog and an `onClose` that closes it again, exactly
 * as a container row and its screen do.
 *
 * A real click focuses the trigger before the dialog mounts; jsdom's
 * `dispatchEvent` leaves focus where it was, so the opener is focused here and
 * "focus returns to the opener" is assertable rather than accidental. Reporting
 * to the spy before closing is what lets a case assert both the call and the
 * result.
 */
interface OpenerHarnessProps {
  readonly onClose: () => void;
}

function OpenerHarness({ onClose: handleCloseSpy }: OpenerHarnessProps): ReactElement {
  const [open, setOpen] = useState(false);

  const handleOpen = (event: ReactMouseEvent<HTMLButtonElement>): void => {
    event.currentTarget.focus();
    setOpen(true);
  };

  const handleClose = (): void => {
    handleCloseSpy();
    setOpen(false);
  };

  return (
    <>
      <Button onClick={handleOpen}>{OPENER_LABEL}</Button>
      <ContainerLogDrawer
        hostId={HOST_ID}
        container={CONTAINER}
        open={open}
        onClose={handleClose}
      />
    </>
  );
}

/**
 * The scrim of a dialog: the `aria-hidden` layer behind the surface, the one
 * marker `Modal` puts on it. `role="dialog"` sits on the surface itself, so
 * the scrim is a sibling inside the surface's overlay, not a descendant.
 */
function scrimOf(dialog: HTMLElement): HTMLElement {
  const scrim = dialog.parentElement?.querySelector<HTMLElement>('[aria-hidden="true"]') ?? null;
  if (scrim === null) {
    throw new Error('Modal rendered no aria-hidden scrim layer');
  }
  return scrim;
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
 * Layout double for the scroll viewport
 * ========================================================================== */

/**
 * Height of one rendered log row in the layout double. jsdom lays nothing out,
 * so the double picks one constant row height and every geometry claim a follow
 * case makes is against this and `VIEWPORT_CLIENT_HEIGHT`.
 */
const ROW_HEIGHT_PX = 21;

/** The viewport's height ceiling, mirroring `LOG_VIEWPORT_MAX_BLOCK` (spacePx[8] * 6). */
const VIEWPORT_CLIENT_HEIGHT = spacePx[8] * 6;

/**
 * The browser-faithful scroll geometry a follow case installs on the
 * `role="log"` viewport.
 *
 * jsdom has no layout engine: the region reports a `scrollHeight` of 0 and a
 * `scrollTop` that never clamps, so the follow effect's `scrollTop =
 * scrollHeight` moves nothing and no distance from the bottom is observable.
 * The double installs own configurable properties on the element — the shape
 * `LogViewer.test.tsx` uses — that behave the way a browser's do:
 *
 * - `clientHeight` is the viewport's height ceiling, `LOG_VIEWPORT_MAX_BLOCK`.
 * - `scrollHeight` is one row per rendered line plus `laidOut` pixels: content
 *   a commit has grown that the drawer has not scrolled for yet. That is the
 *   state a browser reaches when new lines commit before the pending `scroll`
 *   event from the drawer's own `scrollTop` write is handled.
 * - the `scrollTop` setter clamps a write into `[0, scrollHeight -
 *   clientHeight]`, as a browser clamps `scrollTop = scrollHeight`.
 */
interface LogViewportGeometry {
  /** Grow the laid-out content by `px` without scrolling, as a commit does. */
  grow(px: number): void;
  /** The bottom `scrollTop` a `scrollTop = scrollHeight` write clamps to. */
  bottom(): number;
  /** The viewport's current `scrollHeight`. */
  scrollHeight(): number;
}

/** Install the layout double on `viewport`, starting with no extra laid-out content. */
function installLayout(viewport: HTMLElement): LogViewportGeometry {
  let laidOut = 0;
  let scrollTop = 0;
  const scrollHeight = (): number => viewport.children.length * ROW_HEIGHT_PX + laidOut;
  const bottom = (): number => Math.max(0, scrollHeight() - VIEWPORT_CLIENT_HEIGHT);

  Object.defineProperty(viewport, 'clientHeight', {
    configurable: true,
    get: (): number => VIEWPORT_CLIENT_HEIGHT,
  });
  Object.defineProperty(viewport, 'scrollHeight', {
    configurable: true,
    get: scrollHeight,
  });
  Object.defineProperty(viewport, 'scrollTop', {
    configurable: true,
    get: (): number => scrollTop,
    set: (value: number): void => {
      scrollTop = Math.min(Math.max(0, value), bottom());
    },
  });

  return {
    grow: (px: number): void => {
      laidOut += px;
    },
    bottom,
    scrollHeight,
  };
}

/** The mounted drawer with the viewport's layout double installed and measured. */
interface MountedDrawerWithLayout {
  socket: FakeWebSocket;
  viewport: HTMLElement;
  layout: LogViewportGeometry;
}

/**
 * Mount the drawer open, deliver one line so the `role="log"` region exists,
 * and install the layout double on it. The first row lands before the double is
 * installed, when jsdom reports no geometry to scroll; every line a case
 * delivers from here on is measured the way a browser measures it.
 */
async function mountDrawerWithLayout(): Promise<MountedDrawerWithLayout> {
  const { socket } = await mountOpenDrawer();
  deliverBatch(socket, [{ type: 'log', line: 'line 0' }]);
  const viewport = screen.getByRole('log');
  const layout = installLayout(viewport);
  return { socket, viewport, layout };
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

/* ============================================================================
 * Dialog presentation (plan 0.6.2, 0.6.5)
 * ========================================================================== */

describe('container log dialog presentation (plan 0.6.2, 0.6.5)', () => {
  it('presents the stream as a modal dialog named for its container, portalled out of the page', async () => {
    const { container } = await mountOpenDrawer();

    const dialog = screen.getByRole('dialog');
    expect(dialog).toHaveAttribute('aria-modal', 'true');
    expect(dialog).toHaveAccessibleName(DIALOG_TITLE);
    // A card appended inside the page column is what left the operator looking
    // at nothing below the fold; the dialog lives on `document.body` instead.
    // `Modal` puts the dialog role on the panel and the fixed, dialog-layered
    // positioning on the overlay that centres it.
    expect(container).not.toContainElement(dialog);
    expect(document.body).toContainElement(dialog);
    const overlay = dialog.parentElement;
    if (overlay === null) {
      throw new Error('Modal rendered its dialog panel without an overlay');
    }
    expect(overlay.parentElement).toBe(document.body);
    expect(getComputedStyle(overlay).position).toBe('fixed');
    expect(getComputedStyle(overlay).zIndex).toBe(String(zIndex.dialog));
  });

  it('moves focus inside the dialog when it opens', async () => {
    await mountOpenDrawer();
    const dialog = screen.getByRole('dialog');

    await waitFor(() => {
      expect(dialog.contains(document.activeElement)).toBe(true);
    });
    expect(document.activeElement).not.toBe(document.body);
  });

  it('dismisses on Escape, reporting it once and sending one close frame', async () => {
    const { socket } = await mountOpenDrawer();
    const dialog = screen.getByRole('dialog');

    fireEvent.keyDown(dialog, { key: 'Escape' });

    expect(onClose).toHaveBeenCalledTimes(1);
    expect(sentFrames(socket)).toEqual([{ type: 'close' }]);
  });

  it('dismisses on a click on the scrim, once, and not on a click inside the surface', async () => {
    await mountOpenDrawer();
    const dialog = screen.getByRole('dialog');

    fireEvent.click(screen.getByRole('heading', { name: DIALOG_TITLE }));
    expect(onClose).not.toHaveBeenCalled();

    fireEvent.click(scrimOf(dialog));
    expect(onClose).toHaveBeenCalledTimes(1);
  });

  it('keeps Close usable while the stream is still connecting', async () => {
    const { socket } = await mountDrawer();

    fireEvent.click(screen.getByRole('button', { name: 'Close' }));

    expect(onClose).toHaveBeenCalledTimes(1);
    // `sendFrame` drops a frame aimed at a socket that is not open rather than
    // queueing it, so dismissing before the stream opens sends nothing.
    expect(sentFrames(socket)).toEqual([]);
  });

  it('returns focus to the Logs button that opened it when the dialog closes', async () => {
    renderWithProviders(<OpenerHarness onClose={onClose} />);
    const opener = screen.getByRole('button', { name: OPENER_LABEL });

    fireEvent.click(opener);
    const dialog = screen.getByRole('dialog');
    await waitFor(() => {
      expect(registry.instances).toHaveLength(1);
    });
    await waitFor(() => {
      expect(dialog.contains(document.activeElement)).toBe(true);
    });

    fireEvent.keyDown(dialog, { key: 'Escape' });

    expect(onClose).toHaveBeenCalledTimes(1);
    await waitFor(() => {
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    });
    await waitFor(() => {
      expect(opener).toHaveFocus();
    });
  });
});

/* ============================================================================
 * Auto-follow and Jump to latest (plan 0.7.5)
 * ========================================================================== */

describe('container log drawer auto-follow (plan 0.7.5)', () => {
  it('keeps following when the content grows before the drawer’s own scroll event is handled', async () => {
    const { socket, viewport, layout } = await mountDrawerWithLayout();

    // A burst commits and the follow effect writes the viewport to its newest
    // line; the `scroll` event the browser raises for that write is still
    // pending.
    deliverBatch(socket, logBurst(40));
    const written = layout.bottom();
    expect(viewport.scrollTop).toBe(written);

    // New lines are laid out before that pending event is handled, so the event
    // measures against a `scrollHeight` the drawer's write never saw: the race
    // the finding reports. The distance from the bottom is far above the
    // drawer's follow slack.
    layout.grow(ROW_HEIGHT_PX * 60);
    expect(layout.scrollHeight() - viewport.scrollTop - VIEWPORT_CLIENT_HEIGHT).toBeGreaterThan(
      spacePx[2],
    );

    fireEvent.scroll(viewport);

    // The drawer's own scroll must not have ended auto-follow.
    expect(screen.queryByRole('button', { name: 'Jump to latest' })).not.toBeInTheDocument();

    // Following survived: the next commit moves the viewport to the new bottom.
    deliverBatch(socket, [{ type: 'log', line: 'after the growth' }]);
    expect(viewport.scrollTop).toBe(layout.bottom());
    expect(viewport.scrollTop).toBeGreaterThan(written);
    expect(screen.queryByRole('button', { name: 'Jump to latest' })).not.toBeInTheDocument();
  });

  it('stops following when the operator scrolls up and resumes on Jump to latest', async () => {
    const { socket, viewport, layout } = await mountDrawerWithLayout();

    deliverBatch(socket, logBurst(40));
    const bottom = layout.bottom();
    expect(viewport.scrollTop).toBe(bottom);
    // The drawer's own scroll event settles with the viewport at the bottom.
    fireEvent.scroll(viewport);
    expect(screen.queryByRole('button', { name: 'Jump to latest' })).not.toBeInTheDocument();

    // The operator scrolls up: following stops and the way back is offered.
    viewport.scrollTop = 100;
    fireEvent.scroll(viewport);
    expect(screen.getByRole('button', { name: 'Jump to latest' })).toBeInTheDocument();

    // A commit while the operator is reading above the end leaves the viewport
    // where the operator put it.
    deliverBatch(socket, [{ type: 'log', line: 'while reading back' }]);
    expect(viewport.scrollTop).toBe(100);

    // Jump to latest returns to the newest line and hides the button.
    fireEvent.click(screen.getByRole('button', { name: 'Jump to latest' }));
    expect(viewport.scrollTop).toBe(layout.bottom());
    expect(viewport.scrollTop).toBeGreaterThan(100);
    expect(screen.queryByRole('button', { name: 'Jump to latest' })).not.toBeInTheDocument();

    // The jump's own scroll event is still pending when the next commit grows
    // the content; handling it late must leave following on.
    layout.grow(ROW_HEIGHT_PX * 5);
    fireEvent.scroll(viewport);
    expect(screen.queryByRole('button', { name: 'Jump to latest' })).not.toBeInTheDocument();

    // Following resumed: a later commit moves the viewport to the new bottom.
    deliverBatch(socket, [{ type: 'log', line: 'after the jump' }]);
    expect(viewport.scrollTop).toBe(layout.bottom());
    fireEvent.scroll(viewport);
    expect(viewport.scrollTop).toBe(layout.bottom());
    expect(screen.queryByRole('button', { name: 'Jump to latest' })).not.toBeInTheDocument();
  });
});
