/**
 * ContainerLogDrawer — the bounded, ticket-authenticated container log stream
 * (plan 0.4.3, 0.4.5, 0.7.3).
 *
 * One container's output, read-only, delivered over the dashboard socket
 * `WS /api/v1/hosts/{id}/containers/{cid}/logs`. The drawer has no input field
 * and sends three frames in its whole lifetime — `pause`, `resume` and `close`
 * — so a browser frame can stop, restart or end this stream and can reach
 * nothing else on the host (plan 0.4.3).
 *
 * Three plan rules shape the component:
 *
 * - Bounded buffering (plan 0.4.5). The buffer never holds more than
 *   `MAX_LINES` lines; the oldest are discarded and counted in a visible
 *   "N lines dropped" notice, while the high and low water marks tell the
 *   server to pause and resume the stream so a fast daemon cannot grow browser
 *   memory. The marks are measured on the render backlog — lines received but
 *   not yet committed to the DOM — because that is the quantity that drains:
 *   the retained buffer only grows to the cap, so marks on it could pause once
 *   and never resume. The drawer never queues frames: what does not fit is
 *   dropped and reported. The same notice reports the lines the host stream
 *   coalesced when its own bounded queue overflowed, carried in a `log` frame's
 *   `dropped` count: one tally holds both, so the operator sees a single count
 *   of everything that did not reach the screen.
 * - Single-use tickets (plan 0.4.5). Each connection mints its own 60-second
 *   ticket for `resource: 'containers'` bound to this host and container and
 *   presents it as `?ticket=`. A spent or expired ticket is never reused: a
 *   reconnect mints a new one.
 * - Close codes are states (plan 0.4.5). `1000`, `1001`, `4401` and `4403`
 *   each render their own sentence, and none of them starts a reconnect loop:
 *   an expired ticket reports itself rather than hammering the handshake.
 *
 * The stream is a modal dialog, not a panel in the page flow. `Modal` portals
 * the surface into `document.body`, carries `role="dialog"` with
 * `aria-modal="true"` and the `Logs — <container>` title as its accessible
 * name, dims the page behind a scrim at the dialog z-index layer, moves focus
 * in on open, traps Tab, dismisses on Escape or a scrim click and restores
 * focus to the opener on close (plan 0.6.2, 0.6.5). The operator therefore sees
 * the output the moment they click Logs on a container row instead of a card
 * appended below the fold. The Close button, Escape and the scrim all run the
 * one `handleClose` path, so every dismissal ends the stream the same way
 * (plan 0.4.5). Close stays enabled in every phase because dismissing the
 * dialog must always work; `sendFrame` drops a frame aimed at a socket that is
 * not open rather than queueing it, while Pause and Resume stay disabled until
 * the socket is open because they address a live stream.
 *
 * The lines are a local, bounded view of what the socket delivered and not a
 * cache of server state, so they live in component state rather than in
 * TanStack Query (plan 0.14.1). Every colour, length, radius and font below is
 * a `theme.ts` token and every control is a primitive (plan 0.6.5).
 */
import { useCallback, useEffect, useRef, useState } from 'react';
import type { CSSProperties, ReactElement, UIEvent } from 'react';

import { ApiRequestError, mintTicket, wsUrl } from '../../api/client';
import type { Container, ContainerLogFrame, StreamTicket } from '../../api/types';
import { StatusBadge } from '../../components/ui/Badge';
import type { StatusTone } from '../../components/ui/Badge';
import { Button } from '../../components/ui/Button';
import { Modal } from '../../components/ui/Modal';
import { StateMessage } from '../../components/ui/StateMessage';
import { colors, fonts, fontSizes, lineHeight, radii, space, spacePx } from '../../theme';

/* ============================================================================
 * Buffer and flow-control constants
 * ========================================================================== */

/**
 * Hard cap on the lines the drawer keeps. A container can log hundreds of lines
 * a second and this list renders without a virtualisation library (plan 0.9.2),
 * so the buffer is truncated to the newest lines and the discarded count is
 * shown rather than silently lost (plan 0.4.5). Every line kept is one DOM row,
 * which is what makes this the number a later change must not raise casually.
 */
export const MAX_LINES = 2000;

/**
 * Un-rendered lines at which the drawer sends `pause`. Measured on the render
 * backlog — lines received but not yet committed to the DOM — because the
 * retained buffer never decreases: marks on it could pause once and never
 * resume. Set below `MAX_LINES` so the frames already in flight when the pause
 * takes effect still land inside the buffer instead of being dropped on
 * arrival (plan 0.4.5).
 */
export const PAUSE_ABOVE = 1500;

/**
 * Un-rendered lines below which a backpressure pause is resumed. The distance
 * from `PAUSE_ABOVE` is the hysteresis that keeps a stream hovering at the
 * high mark from pausing and resuming on every frame (plan 0.4.5). An
 * operator's pause is never lifted here.
 */
export const RESUME_BELOW = 500;

/**
 * The flow-control decision for a render backlog: pause at the high-water
 * mark, resume at the low-water mark, strictly alternating and never repeated.
 * Exported so a pure test can prove both marks, which a whole-burst component
 * test can only observe on the far side of the thresholds.
 */
export function nextFlowCommand(pendingLines: number, paused: boolean): 'pause' | 'resume' | null {
  if (!paused && pendingLines >= PAUSE_ABOVE) {
    return 'pause';
  }
  if (paused && pendingLines <= RESUME_BELOW) {
    return 'resume';
  }
  return null;
}

/** Lines of backlog requested when the parent passes no `tailLines`. */
const DEFAULT_TAIL_LINES = 200;

/**
 * How near the bottom, in pixels, the viewport must be for the drawer to count
 * as following the newest line. A step of the spacing scale rather than a
 * literal length (plan 0.6.5).
 */
const FOLLOW_SLACK = spacePx[2];

/** Height ceiling of the scroll viewport: six steps of the largest spacing token. */
const LOG_VIEWPORT_MAX_BLOCK = spacePx[8] * 6;

/* ============================================================================
 * State vocabulary
 * ========================================================================== */

/** The states the drawer can show once it is open (plan 0.7.5). */
type DrawerPhase = 'connecting' | 'open' | 'paused' | 'closed' | 'error';

/** What a close code means to the operator, and whether the drawer offers a reconnect. */
interface CloseOutcome {
  readonly message: string;
  readonly canReconnect: boolean;
}

/** What a failed ticket mint means to the operator, and whether retrying could help. */
interface ErrorOutcome {
  readonly message: string;
  readonly retryable: boolean;
}

/** One buffered line with a stable key, so trimming the tail never remounts a row. */
interface LogLine {
  readonly key: number;
  readonly text: string;
}

/** The one frame shape the drawer ever sends (plan 0.4.5). */
type OutboundFrame = { type: 'pause' | 'resume' | 'close' };

/**
 * Who asked the server to pause this stream: `'backpressure'` is the drawer's
 * own high-water decision and resumes once the render backlog drains,
 * `'operator'` is the Pause button and only the operator lifts it, and `null`
 * means the stream is running.
 */
type PauseOrigin = 'backpressure' | 'operator' | null;

/** Badge shown in the dialog's status row for each phase. */
const PHASE_BADGES: Record<DrawerPhase, { readonly tone: StatusTone; readonly label: string }> = {
  connecting: { tone: 'neutral', label: 'connecting' },
  open: { tone: 'up', label: 'live' },
  paused: { tone: 'warning', label: 'paused' },
  closed: { tone: 'neutral', label: 'closed' },
  error: { tone: 'critical', label: 'error' },
};

/* ============================================================================
 * Frame decoding and outcome sentences
 * ========================================================================== */

/**
 * Decode one inbound frame, or `null` for anything that is not a frame this
 * socket sends.
 *
 * The socket carries text frames; a non-string payload, a body that is not
 * JSON, a JSON value that is not an object, and a `type` this union does not
 * declare all arrive as `null`, so a malformed frame leaves the drawer exactly
 * as it was instead of tearing it down (plan 0.14.1).
 *
 * A `log` frame keeps its `line` only when it is a string and its `dropped`
 * count only when it is a finite number above zero, truncated to an integer; a
 * frame carrying neither — no usable line and no coalesced count — is ignored
 * like any other malformed frame. A frame carrying only the coalesced notice
 * keeps `line: null` so the drawer shows the notice and adds no row
 * (plan 0.4.5).
 */
function parseContainerLogFrame(data: unknown): ContainerLogFrame | null {
  if (typeof data !== 'string') {
    return null;
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(data) as unknown;
  } catch {
    return null;
  }
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
    return null;
  }
  if (!('type' in parsed)) {
    return null;
  }
  if (parsed.type === 'log') {
    const line = 'line' in parsed ? parsed.line : undefined;
    const dropped = 'dropped' in parsed ? parsed.dropped : undefined;
    const text = typeof line === 'string' ? line : null;
    const count =
      typeof dropped === 'number' && Number.isFinite(dropped) && dropped > 0
        ? Math.trunc(dropped)
        : null;
    return text === null && count === null ? null : { type: 'log', line: text, dropped: count };
  }
  if (parsed.type === 'end') {
    const reason = 'reason' in parsed ? parsed.reason : undefined;
    return { type: 'end', reason: typeof reason === 'string' ? reason : '' };
  }
  return null;
}

/**
 * The sentence a close code renders, and whether the drawer offers a reconnect.
 *
 * `1001`, `4401` and `4403` end this connection for good: the host or its agent
 * restarted, the single-use ticket was spent or expired, or the ticket belongs
 * to another session. None of them can be fixed by dialling again with the
 * ticket the drawer already holds, so none offers a reconnect — an automatic
 * retry would loop against the handshake (plan 0.4.5). Any other code is a
 * dropped connection, which a fresh ticket can recover.
 */
function closeOutcomeFor(code: number): CloseOutcome {
  switch (code) {
    case 1000:
      return { message: 'Stream closed.', canReconnect: false };
    case 1001:
      return {
        message: 'The host or its agent restarted — reopen the drawer to reconnect.',
        canReconnect: false,
      };
    case 4401:
      return {
        message:
          'The stream ticket expired or was already used — reopen the drawer to mint a new one.',
        canReconnect: false,
      };
    case 4403:
      return { message: 'This ticket belongs to another session.', canReconnect: false };
    default:
      return { message: `Connection lost (code ${String(code)}).`, canReconnect: true };
  }
}

/**
 * The sentence an `end` frame renders. The server sends it when the container
 * stopped or the daemon's log stream closed, so nothing more will be appended
 * (plan 0.4.5, 0.7.3).
 */
function endOutcomeFor(reason: string): CloseOutcome {
  const trimmed = reason.trim();
  const base = 'The container stopped or the stream was closed by the server.';
  return {
    message:
      trimmed === ''
        ? base
        : `The container stopped or the stream was closed by the server (${trimmed}).`,
    canReconnect: false,
  };
}

/**
 * The sentence a failed ticket mint renders, and whether a retry is offered.
 *
 * The mint is where a `viewer` is refused (`403`: the container-log surface
 * needs operator or above), where a dead session is refused (`401`) and where
 * the ticket rate limit bites (`429`). None of those three is retried: the same
 * call returns the same refusal, so the drawer renders the reason and stops
 * (plan 0.7.3). A transport failure or a `5xx` is worth one manual retry, which
 * mints a fresh ticket.
 */
function ticketErrorOutcome(error: unknown): ErrorOutcome {
  if (error instanceof ApiRequestError) {
    if (error.status === 403) {
      return {
        message: 'Opening container logs needs the operator role or above.',
        retryable: false,
      };
    }
    if (error.status === 401) {
      return {
        message: 'Your session is not authorised to open container logs — sign in again.',
        retryable: false,
      };
    }
    if (error.status === 429) {
      const wait = error.retryAfterSeconds;
      return {
        message:
          wait === null
            ? 'Too many log stream requests — wait a minute and try again.'
            : `Too many log stream requests — try again in ${String(wait)} seconds.`,
        retryable: false,
      };
    }
    if (error.status === 0 || error.status >= 500) {
      return {
        message: `The control plane could not issue a stream ticket: ${error.message}`,
        retryable: true,
      };
    }
    return { message: error.message, retryable: true };
  }
  return { message: 'The container log stream could not be opened.', retryable: true };
}

/* ============================================================================
 * Styles — theme.ts tokens only (plan 0.6.5)
 * ========================================================================== */

const styles = {
  body: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[3],
    minWidth: 0,
  },
  /**
   * The phase badge row above the stream. `Modal` owns the title and the
   * footer actions and has no header-actions slot, so the badge leads the
   * dialog body; the bottom margin is the same spacing step the buffer uses
   * between its own children.
   */
  statusRow: {
    display: 'flex',
    alignItems: 'center',
    gap: space[2],
    marginBottom: space[3],
    minWidth: 0,
  },
  /**
   * The dropped-line notice sits above the viewport. Muted text rather than a
   * status colour: the sentence carries the meaning, and colour stays reserved
   * for status badges (plan 0.7.5).
   */
  dropped: {
    margin: 0,
    color: colors.textMuted,
    fontFamily: fonts.mono,
    fontSize: fontSizes.xs,
    lineHeight: lineHeight.normal,
  },
  /**
   * The scroll viewport. `colors.control` is the fill one step below `surface`
   * so the log well reads as a well inside the dialog surface rather than as
   * more of the panel, and the height ceiling keeps a chatty container from
   * growing the dialog past the viewport.
   */
  viewport: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[1],
    padding: space[3],
    maxBlockSize: LOG_VIEWPORT_MAX_BLOCK,
    overflowY: 'auto',
    backgroundColor: colors.control,
    color: colors.text,
    borderRadius: radii.md,
    fontFamily: fonts.mono,
    fontSize: fontSizes.xs,
    lineHeight: lineHeight.normal,
    minWidth: 0,
  },
  /** One log row: long lines wrap inside the viewport instead of scrolling sideways. */
  line: {
    whiteSpace: 'pre-wrap',
    overflowWrap: 'break-word',
    minWidth: 0,
  },
  /** Shown while the stream is live and has produced nothing yet. */
  waiting: {
    margin: 0,
    color: colors.textMuted,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
  },
  trailingAction: {
    display: 'flex',
    justifyContent: 'flex-start',
    minWidth: 0,
  },
} as const satisfies Record<string, CSSProperties>;

/* ============================================================================
 * ContainerLogDrawer
 * ========================================================================== */

/** Props of {@link ContainerLogDrawer}. */
export interface ContainerLogDrawerProps {
  /** Host the container runs on; part of the socket path and the ticket scope. */
  hostId: string;
  /** The container whose output is shown: `id` addresses the stream, `name` titles the dialog. */
  container: Pick<Container, 'id' | 'name'>;
  /** Whether the dialog is shown. While false the component renders nothing and holds no socket. */
  open: boolean;
  /** Called by the Close button, Escape and a scrim click; the parent clears its selection and the socket is closed. */
  onClose: () => void;
  /** Lines of backlog requested on connect, passed as `?tail=`. Defaults to 200. */
  tailLines?: number;
}

/**
 * One container's live log output: a bounded buffer over a ticket-authenticated
 * WebSocket, with pause/resume flow control, a dropped-line notice and a
 * distinct sentence for every way the stream can end (plan 0.4.5, 0.7.3). The
 * output is presented in a modal dialog, so clicking Logs on a container row
 * puts the stream in front of the operator with dialog semantics and a focus
 * contract rather than appending a card below the fold (plan 0.6.2, 0.6.5).
 */
export function ContainerLogDrawer({
  hostId,
  container,
  open,
  onClose,
  tailLines = DEFAULT_TAIL_LINES,
}: ContainerLogDrawerProps): ReactElement | null {
  const containerId = container.id;

  const [phase, setPhase] = useState<DrawerPhase>('connecting');
  const [lines, setLines] = useState<readonly LogLine[]>([]);
  const [droppedCount, setDroppedCount] = useState(0);
  const [closedOutcome, setClosedOutcome] = useState<CloseOutcome | null>(null);
  const [errorOutcome, setErrorOutcome] = useState<ErrorOutcome | null>(null);
  const [socketOpen, setSocketOpen] = useState(false);
  const [following, setFollowing] = useState(true);
  // Bumped by every reconnect and retry: it re-runs the connection effect so a
  // fresh ticket is minted, because the previous one is consumed.
  const [attempt, setAttempt] = useState(0);

  const socketRef = useRef<WebSocket | null>(null);
  const viewportRef = useRef<HTMLDivElement | null>(null);
  // Mirrors of the buffer count, the drop tally and the key counters, kept
  // beside the state because a burst of frames is handled in one task and the
  // decisions must follow the order the frames arrived in, not the length of
  // the last committed render (plan 0.4.5). `lineKeyRef` counts the lines
  // received and `renderedKeyRef` holds the newest key React has committed, so
  // their difference is the render backlog the water marks measure.
  const lineCountRef = useRef(0);
  const lineKeyRef = useRef(0);
  const renderedKeyRef = useRef(0);
  const droppedRef = useRef(0);
  // Who asked the server to pause this stream, or `null` while it runs: a
  // backpressure pause resumes itself once the backlog drains, an operator
  // pause is lifted only by the operator.
  const pauseOriginRef = useRef<PauseOrigin>(null);
  // True once the stream reached a terminal state, so the socket events that
  // follow a close the drawer itself performed are ignored.
  const endedRef = useRef(false);
  // True once a `close` frame has gone out on this connection, so dismissing
  // the dialog through the Close button, Escape or the scrim does not let the
  // effect cleanup send a second one.
  const closeSentRef = useRef(false);
  // Follow state for the auto-scroll effect, which must not re-subscribe on
  // every scroll event.
  const followingRef = useRef(true);
  // The `scrollTop` the drawer itself last wrote into the viewport, or `null`
  // once that write is accounted for. A browser dispatches the `scroll` event
  // from a programmatic `scrollTop` write asynchronously, and this component's
  // effects run after paint, so lines committed in between grow `scrollHeight`
  // before that event is handled: measured then, the drawer's own scroll would
  // read as the operator having scrolled far up and would end auto-follow with
  // no operator input. Recording the written position lets `handleScroll`
  // recognise the event instead of mistaking it for the operator.
  const programmaticScrollRef = useRef<number | null>(null);

  /**
   * Send one outbound frame, and only to a socket that is open. A frame aimed
   * at a socket that is connecting or closed is dropped rather than queued: the
   * drawer never holds a message for a connection that is not there
   * (plan 0.4.5).
   */
  const sendFrame = useCallback((frame: OutboundFrame): void => {
    const socket = socketRef.current;
    if (socket === null || socket.readyState !== WebSocket.OPEN) {
      return;
    }
    if (frame.type === 'close') {
      closeSentRef.current = true;
    }
    socket.send(JSON.stringify(frame));
  }, []);

  /**
   * Put the drawer back to its resting state: an empty buffer, no outcome and a
   * fresh connection pending. Called when a connection ends and when a new one
   * starts, so a reopened drawer never shows the previous stream's lines or its
   * close reason.
   */
  const resetStream = useCallback((): void => {
    lineCountRef.current = 0;
    lineKeyRef.current = 0;
    renderedKeyRef.current = 0;
    droppedRef.current = 0;
    pauseOriginRef.current = null;
    endedRef.current = false;
    closeSentRef.current = false;
    followingRef.current = true;
    programmaticScrollRef.current = null;
    setPhase('connecting');
    setLines([]);
    setDroppedCount(0);
    setClosedOutcome(null);
    setErrorOutcome(null);
    setSocketOpen(false);
    setFollowing(true);
  }, []);

  /**
   * Run the flow-control water marks against the render backlog: lines received
   * but not yet committed to the DOM, which is the quantity that drains.
   *
   * A pause the drawer itself took resumes once React has rendered enough of
   * the burst to drop the backlog below the low mark, so pause and resume
   * alternate for as long as the drawer is open. A pause the operator asked for
   * is left alone: nothing here may resume a stream the operator stopped by
   * hand (plan 0.4.5).
   */
  const applyFlow = useCallback((): void => {
    const origin = pauseOriginRef.current;
    if (origin === 'operator') {
      return;
    }
    const backlog = Math.max(0, lineKeyRef.current - renderedKeyRef.current);
    const command = nextFlowCommand(backlog, origin !== null);
    if (command === 'pause') {
      pauseOriginRef.current = 'backpressure';
      sendFrame({ type: 'pause' });
      setPhase((current) => (current === 'open' ? 'paused' : current));
      return;
    }
    if (command === 'resume') {
      pauseOriginRef.current = null;
      sendFrame({ type: 'resume' });
      setPhase((current) => (current === 'paused' ? 'open' : current));
    }
  }, [sendFrame]);

  /**
   * Add `count` discarded lines to the one tally the "N lines dropped" notice
   * renders, whether the drawer's own buffer trim dropped them or the host
   * stream coalesced them before they reached the browser (plan 0.4.5). The
   * ref mirrors the state because a burst of frames is handled in one task and
   * every frame must see the total the previous one left.
   */
  const noteDropped = useCallback((count: number): void => {
    if (count <= 0) {
      return;
    }
    droppedRef.current += count;
    setDroppedCount(droppedRef.current);
  }, []);

  /**
   * Append one line, trim the buffer to the cap and run the flow-control water
   * marks.
   *
   * The marks are measured on the render backlog and not on the retained count,
   * which only ever grows to `MAX_LINES`: the pause fires when a burst pushes
   * un-rendered lines past the high-water mark, and the drain effect resumes it
   * below the low-water mark once React has committed those lines, so a second
   * burst can pause the stream again (plan 0.4.5).
   */
  const appendLine = useCallback(
    (text: string): void => {
      const previousCount = lineCountRef.current;
      const uncappedCount = previousCount + 1;
      const nextCount = Math.min(uncappedCount, MAX_LINES);
      const discarded = uncappedCount - nextCount;

      lineCountRef.current = nextCount;
      noteDropped(discarded);

      lineKeyRef.current += 1;
      const entry: LogLine = { key: lineKeyRef.current, text };
      setLines((current) => {
        const appended = [...current, entry];
        return appended.length > MAX_LINES
          ? appended.slice(appended.length - MAX_LINES)
          : appended;
      });

      applyFlow();
    },
    [applyFlow, noteDropped],
  );

  /**
   * End the stream in a terminal state: an `end` frame, or a local failure the
   * drawer cannot recover from. The socket is closed so the server releases the
   * log session and records its duration in `host_actions` (plan 0.4.3).
   */
  const finishStream = useCallback(
    (outcome: CloseOutcome): void => {
      endedRef.current = true;
      setSocketOpen(false);
      setPhase('closed');
      setClosedOutcome(outcome);
      sendFrame({ type: 'close' });
      const socket = socketRef.current;
      socketRef.current = null;
      if (socket !== null) {
        socket.close(1000);
      }
    },
    [sendFrame],
  );

  /**
   * Operator pause: the same server verb the high-water mark uses, recorded as
   * the operator's so the drain never resumes it on its own (plan 0.4.5).
   */
  const handlePause = useCallback((): void => {
    pauseOriginRef.current = 'operator';
    sendFrame({ type: 'pause' });
    setPhase((current) => (current === 'open' ? 'paused' : current));
  }, [sendFrame]);

  /** Operator resume: the stream continues from where the server paused it. */
  const handleResume = useCallback((): void => {
    pauseOriginRef.current = null;
    sendFrame({ type: 'resume' });
    setPhase((current) => (current === 'paused' ? 'open' : current));
  }, [sendFrame]);

  /**
   * Dismiss the dialog: tell the server the session is over, then let the
   * parent clear its selection. The Close button, Escape and a scrim click all
   * arrive here, so every dismissal ends the stream the same way; the socket
   * itself is closed by the effect cleanup that runs when `open` turns false
   * (plan 0.4.5).
   */
  const handleClose = useCallback((): void => {
    sendFrame({ type: 'close' });
    onClose();
  }, [onClose, sendFrame]);

  /** Retry or reconnect: discard the dead connection and mint a brand-new ticket. */
  const reconnect = useCallback((): void => {
    resetStream();
    setAttempt((value) => value + 1);
  }, [resetStream]);

  /**
   * Scroll the viewport to its newest line and record the position the drawer
   * put it at, so the `scroll` event that write raises cannot be mistaken for
   * the operator scrolling away.
   *
   * The browser clamps the write to `scrollHeight - clientHeight` and
   * dispatches the event asynchronously, so the clamped position is read back
   * after the assignment. Content may grow before the event is handled, which
   * is why the record is a lower bound for `handleScroll` rather than an
   * equality check.
   */
  const scrollToNewest = useCallback((viewport: HTMLDivElement): void => {
    viewport.scrollTop = viewport.scrollHeight;
    programmaticScrollRef.current = viewport.scrollTop;
  }, []);

  /**
   * Track whether the operator is reading at the bottom. Scrolling up stops the
   * auto-scroll and reveals "Jump to latest"; the drawer never fights the
   * operator's scroll position (plan 0.7.5).
   *
   * The `scroll` event from the drawer's own `scrollTop` write arrives
   * asynchronously, and lines committed before it is handled have already grown
   * `scrollHeight`: measuring that event would read as the operator having
   * scrolled far up and would end auto-follow the moment the stream starts. A
   * pending record the viewport has not moved above is that event, so it is
   * consumed and following is left alone. Any scroll above the recorded
   * position is the operator scrolling up and falls through to the distance
   * measurement unchanged.
   */
  const handleScroll = useCallback((event: UIEvent<HTMLDivElement>): void => {
    const viewport = event.currentTarget;
    const pendingScrollTop = programmaticScrollRef.current;
    programmaticScrollRef.current = null;
    if (pendingScrollTop !== null && viewport.scrollTop >= pendingScrollTop) {
      return;
    }
    const distanceFromBottom =
      viewport.scrollHeight - viewport.scrollTop - viewport.clientHeight;
    const atBottom = distanceFromBottom <= FOLLOW_SLACK;
    followingRef.current = atBottom;
    setFollowing((current) => (current === atBottom ? current : atBottom));
  }, []);

  /** Return to the newest line, follow again and resume a paused stream. */
  const jumpToLatest = useCallback((): void => {
    followingRef.current = true;
    setFollowing(true);
    const viewport = viewportRef.current;
    if (viewport !== null) {
      scrollToNewest(viewport);
    }
    if (pauseOriginRef.current !== null) {
      handleResume();
    }
  }, [handleResume, scrollToNewest]);

  /**
   * The connection lifecycle: mint a single-use ticket, open the socket and
   * hand every event to the state machine above.
   *
   * `cancelled` belongs to this run of the effect. It makes an attempt that was
   * discarded — React StrictMode's first invocation, a container switch, a
   * closed drawer — incapable of opening a socket or writing state, so one
   * mount opens exactly one socket and a discarded attempt can never deliver a
   * frame (plan 0.4.5).
   */
  useEffect(() => {
    if (!open || containerId === '') {
      return undefined;
    }

    let cancelled = false;
    let opened = false;
    let socket: WebSocket | null = null;

    void mintTicket({
      resource: 'containers',
      params: { host_id: hostId, container_id: containerId },
    })
      .then((ticket: StreamTicket) => {
        if (cancelled) {
          return;
        }
        resetStream();

        // `wsUrl` already carries the single-use ticket, so the tail and follow
        // parameters append to it with `&`. The URL is never hand-built and no
        // access token is ever placed here (plan 0.4.5, 0.4.7).
        const url = `${wsUrl(
          `/hosts/${encodeURIComponent(hostId)}/containers/${encodeURIComponent(containerId)}/logs`,
          ticket.ticket,
        )}&tail=${String(tailLines)}&follow=true`;

        const ws = new WebSocket(url);
        socket = ws;
        socketRef.current = ws;

        ws.onopen = () => {
          if (cancelled) {
            return;
          }
          opened = true;
          setSocketOpen(true);
          setPhase('open');
        };

        ws.onmessage = (event: MessageEvent<unknown>) => {
          if (cancelled || endedRef.current) {
            return;
          }
          const frame = parseContainerLogFrame(event.data);
          if (frame === null) {
            return;
          }
          switch (frame.type) {
            case 'log': {
              // A coalesced frame reports how many log frames the server
              // discarded in its own bounded queue and carries the line that
              // followed the gap, or no line when the notice is all there is
              // (plan 0.4.5): the count joins the drawer's tally and a missing
              // line adds no row.
              const dropped = frame.dropped ?? 0;
              if (dropped > 0) {
                noteDropped(dropped);
              }
              if (frame.line !== null) {
                appendLine(frame.line);
              }
              break;
            }
            case 'end':
              finishStream(endOutcomeFor(frame.reason));
              break;
            default: {
              // `frame` is `never` here: a member added to `ContainerLogFrame`
              // fails the build until it has a case above instead of being
              // dropped silently (plan 0.14.1).
              const exhaustiveCheck: never = frame;
              return exhaustiveCheck;
            }
          }
        };

        ws.onerror = () => {
          if (cancelled || endedRef.current || opened) {
            return;
          }
          // A failed handshake reports itself as an error and then a close.
          // Before the socket has opened there is no stream to keep, so the
          // drawer moves to its error state at once; `endedRef` keeps the close
          // that follows from overwriting that message with a bare code.
          endedRef.current = true;
          setSocketOpen(false);
          setPhase('error');
          setErrorOutcome({
            message: 'The container log stream could not be opened.',
            retryable: true,
          });
          if (socketRef.current === ws) {
            socketRef.current = null;
          }
          ws.close(1000);
        };

        ws.onclose = (event: CloseEvent) => {
          if (cancelled || endedRef.current) {
            return;
          }
          if (socketRef.current === ws) {
            socketRef.current = null;
          }
          setSocketOpen(false);
          setPhase('closed');
          setClosedOutcome(closeOutcomeFor(event.code));
        };
      })
      .catch((error: unknown) => {
        if (cancelled) {
          return;
        }
        setSocketOpen(false);
        setPhase('error');
        setErrorOutcome(ticketErrorOutcome(error));
      });

    return () => {
      cancelled = true;
      if (socket !== null) {
        if (socket.readyState === WebSocket.OPEN && !closeSentRef.current) {
          socket.send(JSON.stringify({ type: 'close' }));
        }
        socket.close(1000);
        if (socketRef.current === socket) {
          socketRef.current = null;
        }
      }
      resetStream();
    };
  }, [
    appendLine,
    attempt,
    containerId,
    finishStream,
    hostId,
    noteDropped,
    open,
    resetStream,
    tailLines,
  ]);

  // The drain half of the flow control: every commit of `lines` takes un-rendered
  // lines off the backlog, so record the newest key that reached the DOM and
  // re-run the water marks, which resumes a backpressure pause below
  // `RESUME_BELOW`. An empty buffer has no key to record, so the reset case is a
  // no-op rather than a phantom drain.
  useEffect(() => {
    const newestKey = lines[lines.length - 1]?.key ?? 0;
    if (newestKey <= renderedKeyRef.current) {
      return;
    }
    renderedKeyRef.current = newestKey;
    applyFlow();
  }, [applyFlow, lines]);

  // Keep the newest line in view while following, and do nothing at all once
  // the operator has scrolled up: the scroll position then belongs to them.
  // `scrollToNewest` records the position so the `scroll` event this write
  // raises cannot be read back as the operator scrolling away.
  useEffect(() => {
    if (!open || !followingRef.current) {
      return;
    }
    const viewport = viewportRef.current;
    if (viewport === null) {
      return;
    }
    scrollToNewest(viewport);
  }, [lines, open, scrollToNewest]);

  if (!open || containerId === '') {
    return null;
  }

  const badge = PHASE_BADGES[phase];

  const droppedNotice =
    droppedCount > 0 ? (
      <p role="status" aria-live="polite" style={styles.dropped}>
        {`${String(droppedCount)} lines dropped`}
      </p>
    ) : null;

  const buffer = (
    <div style={styles.body}>
      {droppedNotice}
      {lines.length === 0 ? (
        // A closed stream that reported dropped lines keeps only the notice:
        // nothing more is coming, so there is nothing to wait for.
        phase === 'closed' ? null : <p style={styles.waiting}>Waiting for log output…</p>
      ) : (
        <div
          ref={viewportRef}
          role="log"
          tabIndex={0}
          aria-label={`Log output for ${container.name}`}
          style={styles.viewport}
          onScroll={handleScroll}
        >
          {lines.map((line) => (
            <div key={line.key} style={styles.line}>
              {line.text}
            </div>
          ))}
        </div>
      )}
      {following || lines.length === 0 ? null : (
        <div style={styles.trailingAction}>
          <Button variant="secondary" size="sm" onClick={jumpToLatest}>
            Jump to latest
          </Button>
        </div>
      )}
    </div>
  );

  let body: ReactElement | null;
  switch (phase) {
    case 'connecting':
      body = <StateMessage kind="loading" message="Connecting to the container log stream…" />;
      break;
    case 'open':
    case 'paused':
      body = buffer;
      break;
    case 'closed': {
      const outcome = closedOutcome ?? { message: 'Stream closed.', canReconnect: false };
      body = (
        <>
          <StateMessage kind="empty" message={outcome.message}>
            {outcome.canReconnect ? (
              <Button variant="secondary" size="sm" onClick={reconnect}>
                Reconnect
              </Button>
            ) : null}
          </StateMessage>
          {lines.length > 0 || droppedCount > 0 ? buffer : null}
        </>
      );
      break;
    }
    case 'error':
      body = (
        <StateMessage
          kind="error"
          message={errorOutcome?.message ?? 'The container log stream could not be opened.'}
          onRetry={errorOutcome?.retryable === true ? reconnect : undefined}
        />
      );
      break;
    default: {
      const exhaustiveCheck: never = phase;
      return exhaustiveCheck;
    }
  }

  return (
    <Modal
      open={open}
      title={`Logs — ${container.name}`}
      onClose={handleClose}
      footer={
        <>
          {phase === 'paused' ? (
            <Button variant="secondary" size="sm" disabled={!socketOpen} onClick={handleResume}>
              Resume
            </Button>
          ) : (
            <Button
              variant="secondary"
              size="sm"
              disabled={!socketOpen || phase !== 'open'}
              onClick={handlePause}
            >
              Pause
            </Button>
          )}
          {/*
            Pause and Resume address the live stream, so they stay disabled
            until the socket is open: no frame is queued at a dead socket
            (plan 0.4.5). Close is enabled in every phase, because dismissing
            the dialog must always work and `sendFrame` already drops a frame
            aimed at a socket that is not open rather than queueing it.
          */}
          <Button variant="ghost" size="sm" onClick={handleClose}>
            Close
          </Button>
        </>
      }
    >
      <div style={styles.statusRow}>
        <StatusBadge tone={badge.tone} label={badge.label} />
      </div>
      {body}
    </Modal>
  );
}

export default ContainerLogDrawer;

