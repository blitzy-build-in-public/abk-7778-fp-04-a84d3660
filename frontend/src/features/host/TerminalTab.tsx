/**
 * TerminalTab — open, hold and end one interactive shell session on this host
 * (plan 0.4.3, 0.4.5, 0.7.3, 0.7.5).
 *
 * The shell runs on the host: the control plane relays typed frames to the
 * agent's PTY and holds no SSH credential, and this screen holds no privilege
 * of its own. It does four things and delegates the rest:
 *
 * - It measures the panel and asks for a session whose geometry is inside the
 *   server's contract (`cols` 20-500, `rows` 5-200, `schemas/terminals.py`),
 *   so a collapsed panel can never put a zero-column PTY on the wire.
 * - It renders the two-concurrent-sessions-per-host cap as a visible refusal
 *   with its reason instead of a dead control, and never retries it
 *   automatically.
 * - Once a session exists it renders `Terminal`, which owns the socket, the
 *   single-use credential it presents, the frame vocabulary and the reconnect
 *   state machine (plan 0.4.5, 0.6.4 gap 3). This file never builds a socket
 *   URL, never mints or reads that single-use credential, never accepts input
 *   and never renders it outside the terminal's own transport (plan 0.4.7).
 * - Ending a session unmounts `Terminal`, whose cleanup sends the `close`
 *   frame and closes the socket, so the backend closes the PTY, the agent
 *   sends SIGHUP and the audit row closes (plan 0.4.3, 0.4.5). Unmounting the
 *   tab does the same, and there is no DELETE endpoint to call: a session the
 *   browser socket never joins is not reaped in 30 s while the backend is
 *   alive — the backend's per-stream keepalive (`AgentRegistry.open_stream`
 *   calls `start_keepalive`, one `stream.keepalive` every
 *   `STREAM_KEEPALIVE_INTERVAL`) holds the stream open until the control
 *   plane's own reaper closes the session and sends `pty.close`, the 15-minute
 *   idle timeout (`actions.PTY_IDLE_TIMEOUT_SECONDS`, run by
 *   `reap_idle_terminals` on the scheduler's housekeeping tick). The agent's
 *   30 s orphan reaper (`channel.DefaultReapAfter`) reaps the PTY only once
 *   those keepalives stop, which is what a backend restart causes (plan 0.4.5).
 * - The panel is keyed on the host id, so moving to another host on the
 *   `/hosts/:id/terminal` route unmounts the old panel — closing its socket and
 *   PTY — instead of keeping one host's live session under another host's
 *   header. Isolation is structural: a session belongs to the host it was
 *   opened on (plan 0.4.5).
 *
 * Every colour, length, radius and font value below is a `theme.ts` token and
 * every control is a `Button` primitive (plan 0.6.5).
 */
import { useEffect, useLayoutEffect, useRef, useState } from 'react';
import type { CSSProperties, ReactElement } from 'react';
import { useParams } from 'react-router';

import { ApiRequestError } from '../../api/client';
import { useCreateTerminalSession } from '../../api/queries';
import type { TerminalSession } from '../../api/types';
import { Terminal } from '../../components/terminal/Terminal';
import type { TerminalCloseReason } from '../../components/terminal/Terminal';
import { Button } from '../../components/ui/Button';
import { Card } from '../../components/ui/Card';
import { StateMessage } from '../../components/ui/StateMessage';
import { RoleGate } from '../auth/RoleGate';
import {
  colors,
  fonts,
  fontSizePx,
  fontSizes,
  lineHeight,
  radii,
  space,
  spacePx,
} from '../../theme';

/* ============================================================================
 * Contract constants
 * ========================================================================== */

/** Server bounds on a PTY's geometry, `TerminalSessionRequest` (plan 0.4.5). */
const MIN_TERMINAL_COLS = 20;
const MAX_TERMINAL_COLS = 500;
const MIN_TERMINAL_ROWS = 5;
const MAX_TERMINAL_ROWS = 200;

/** What a terminal uses before its panel has been measured (the VT default). */
const FALLBACK_TERMINAL_COLS = 80;
const FALLBACK_TERMINAL_ROWS = 24;

/**
 * Character-cell estimate for the seed geometry: width ≈ font size × 0.6,
 * height ≈ font size × 1.35 for the monospace stack. The font size is
 * `fontSizePx.sm`, the token `Terminal` renders xterm with, so the estimate is
 * taken from the type the PTY will actually display.
 */
const CELL_FONT_PX = fontSizePx.sm;
const CELL_WIDTH_PX = CELL_FONT_PX * 0.6;
const CELL_HEIGHT_PX = CELL_FONT_PX * 1.35;

/**
 * The shortest live stage: five steps of the largest spacing token (320 px).
 * Past this the terminal stops shrinking and the page scrolls instead, because
 * a block shorter than this shows too few rows to type in.
 */
const STAGE_MIN_BLOCK_PX = spacePx[8] * 5;

/**
 * What the live stage leaves below it: the Card's own bottom padding, so the
 * card's lower edge lands on the fold instead of hanging past it.
 */
const STAGE_FOLD_GUTTER_PX = spacePx[5];

/** The session-age line ticks once a second: a display refresh, never a request. */
const ELAPSED_TICK_MS = 1_000;

/**
 * The code the browser closes its own socket with when the operator presses
 * "End session": `Terminal`'s unmount cleanup closes the socket at 1000, so the
 * ended state names the code the browser actually used.
 */
const OPERATOR_CLOSE_CODE = 1000;

/* ============================================================================
 * Operator-facing sentences
 * ========================================================================== */

const NO_HOST_MESSAGE = 'No host selected.';

const IDLE_HINT =
  "The shell runs on the host under the agent's privilege. At most two terminal sessions can be open on one host at a time.";

const SESSION_CAP_MESSAGE =
  'This host already has the maximum of two terminal sessions. End one of them and try again.';

const FORBIDDEN_MESSAGE = 'Opening a terminal requires the operator role.';

const AGENT_OFFLINE_MESSAGE =
  "The host's agent is not connected, so a shell cannot be opened right now.";

const RATE_LIMITED_MESSAGE = 'Too many terminal sessions were requested. Wait a moment and try again.';

const UNEXPECTED_FAILURE_MESSAGE = 'The terminal session could not be opened.';

const SESSION_ENDED_MESSAGE = 'Session ended.';

/** What the operator sees after pressing "End session" (close code 1000). */
const OPERATOR_CLOSED_MESSAGE = 'You ended the session.';

const SHELL_EXITED_MESSAGE = 'The shell exited.';

/**
 * The terminal's close reasons in plain language. A record rather than a
 * switch, so a new member of `TerminalCloseReason` is a compile error here
 * instead of a silent fallthrough (plan 0.7.5: every end state is distinct).
 */
const CLOSE_MESSAGES: Record<TerminalCloseReason, string> = {
  exit: SHELL_EXITED_MESSAGE,
  host_restarted: "The host's agent restarted, so the session ended.",
  backend_restarted: 'The backend restarted, so the session ended.',
  session_expired: 'The session reached its idle timeout.',
  auth_error: 'The session could not be authorised — sign in again.',
  connection_lost: 'The connection to the terminal was lost, so the session ended.',
  closed: 'The session closed.',
};

/* ============================================================================
 * Types
 * ========================================================================== */

/** The four lifecycle states of this tab's one session. */
type Phase = 'idle' | 'requesting' | 'live' | 'ended';

/** A PTY geometry as it goes on the wire. */
interface Geometry {
  readonly cols: number;
  readonly rows: number;
}

/** A refused session creation, as the operator is told it. */
interface SessionFailure {
  readonly message: string;
  readonly retryable: boolean;
}

/** Props of the internal panel: the host id the route resolved. */
interface TerminalSessionPanelProps {
  readonly hostId: string;
}

/* ============================================================================
 * Pure helpers
 * ========================================================================== */

/** `value` inside `[min, max]`. */
function clamp(value: number, min: number, max: number): number {
  return Math.min(max, Math.max(min, value));
}

/**
 * The geometry to seed the PTY with, from the stage's measured width and the
 * block size a live stage takes.
 *
 * This estimate only seeds the PTY: `Terminal` fits itself with
 * `@xterm/addon-fit` and sends a `resize` frame immediately after the socket
 * opens, so the real size reaches the agent within a frame, and the clamp
 * guarantees the request is inside the backend's contract. A dimension that is
 * absent, non-finite or unmeasurable — jsdom, a collapsed panel — falls back to
 * 80 × 24 rather than a NaN or zero on the wire.
 */
function measureGeometry(width: number | undefined, height: number | undefined): Geometry {
  if (
    width === undefined ||
    height === undefined ||
    !Number.isFinite(width) ||
    !Number.isFinite(height) ||
    width <= 0 ||
    height <= 0
  ) {
    return { cols: FALLBACK_TERMINAL_COLS, rows: FALLBACK_TERMINAL_ROWS };
  }
  return {
    cols: clamp(Math.floor(width / CELL_WIDTH_PX), MIN_TERMINAL_COLS, MAX_TERMINAL_COLS),
    rows: clamp(Math.floor(height / CELL_HEIGHT_PX), MIN_TERMINAL_ROWS, MAX_TERMINAL_ROWS),
  };
}

/**
 * The block size a live stage takes in a viewport `viewportHeight` px tall when
 * the stage's top sits `documentTop` px down the document: the room left above
 * the fold once the card's bottom padding is kept clear, never below
 * {@link STAGE_MIN_BLOCK_PX}.
 *
 * The top is in document coordinates — `rect.top + window.scrollY` — so
 * scrolling never changes the answer, and it is re-read on every resize because
 * a wrapped header moves the stage down. The block size follows the viewport
 * rather than a fixed height so xterm's fit addon re-fits the rows and sends a
 * `resize` frame when the window changes (plan 0.10.2: resizing the browser
 * window changes `stty size` output).
 */
function deriveStageBlockPx(documentTop: number, viewportHeight: number): number {
  const aboveFold = Math.floor(viewportHeight - documentTop - STAGE_FOLD_GUTTER_PX);
  return Math.max(STAGE_MIN_BLOCK_PX, aboveFold);
}

/**
 * The live stage's block size for the current viewport and scroll offset, from
 * the stage's measured rectangle. jsdom reports a 0 × 0 rectangle at the top of
 * the document, so there the answer is the viewport minus the fold gutter.
 */
function measuredStageBlockPx(rect: DOMRect | undefined): number {
  const documentTop = rect === undefined ? 0 : rect.top + window.scrollY;
  return deriveStageBlockPx(documentTop, window.innerHeight);
}

/**
 * True when the refusal names the per-host cap: two sessions are already open
 * on this host. The backend answers `409 conflict` with the message "terminal
 * session limit reached"; a deployment that words the message differently still
 * names the limit, so the text is checked too.
 */
function isSessionCapFailure(failure: ApiRequestError): boolean {
  if (failure.status === 409 || failure.code === 'conflict') {
    return true;
  }
  if (failure.status === 429 || failure.code === 'rate_limited') {
    return false;
  }
  return /\blimit\b/i.test(failure.message);
}

/** `text` with a sentence-ending full stop, so a wait clause can follow it. */
function ensureFullStop(text: string): string {
  return /[.!?]$/.test(text) ? text : `${text}.`;
}

/**
 * What a refused session creation means to the operator, and whether retrying
 * could help.
 *
 * The refusals are distinct states (plan 0.7.5, 0.14.1): the role refusal, the
 * two-session cap, an absent agent control channel, the per-user creation rate
 * limit and anything else the server said.
 */
function describeFailure(error: unknown): SessionFailure {
  if (!(error instanceof ApiRequestError)) {
    return { message: UNEXPECTED_FAILURE_MESSAGE, retryable: true };
  }
  if (error.status === 403 || error.code === 'forbidden') {
    return { message: FORBIDDEN_MESSAGE, retryable: false };
  }
  if (isSessionCapFailure(error)) {
    return { message: SESSION_CAP_MESSAGE, retryable: false };
  }
  if (
    error.status === 0 ||
    error.code === 'network_error' ||
    error.code === 'agent_offline' ||
    error.code === 'host_offline'
  ) {
    // `agent_offline` is the control plane's code for "no control channel to
    // this host"; `host_offline` is accepted as the older spelling.
    return { message: AGENT_OFFLINE_MESSAGE, retryable: true };
  }
  if (error.status === 429 || error.code === 'rate_limited') {
    // A 429 here is the per-user session-creation rate limit ("rate limit
    // exceeded: 10 requests per 60s"), never the per-host cap — the backend
    // answers 409 for the cap. Reporting it as the two-session cap would tell
    // the operator to end a session that is not open, so it keeps the server's
    // own sentence, the wait the server asked for, and a retry.
    const base = error.message === '' ? RATE_LIMITED_MESSAGE : error.message;
    const wait =
      error.retryAfterSeconds !== null && error.retryAfterSeconds > 0
        ? ` Try again in ${String(error.retryAfterSeconds)}s.`
        : '';
    return { message: `${ensureFullStop(base)}${wait}`, retryable: true };
  }
  const message = error.message === '' ? UNEXPECTED_FAILURE_MESSAGE : error.message;
  return { message, retryable: true };
}

/** `HH:MM:SS` in the operator's local time, for the session-started line. */
function formatClockTime(epochMs: number): string {
  const at = new Date(epochMs);
  return [at.getHours(), at.getMinutes(), at.getSeconds()]
    .map((part) => String(part).padStart(2, '0'))
    .join(':');
}

/** The session's age, compact: `45s`, `3m 12s`, `2h 5m`. */
function formatElapsed(elapsedMs: number): string {
  if (!Number.isFinite(elapsedMs) || elapsedMs <= 0) {
    return '0s';
  }
  const totalSeconds = Math.floor(elapsedMs / 1_000);
  const seconds = totalSeconds % 60;
  const minutes = Math.floor(totalSeconds / 60) % 60;
  const hours = Math.floor(totalSeconds / 3_600);
  if (hours > 0) {
    return `${hours}h ${minutes}m`;
  }
  if (minutes > 0) {
    return `${minutes}m ${seconds}s`;
  }
  return `${seconds}s`;
}

/** "The shell exited with code N." for the PTY exit code. */
function shellExitMessage(code: number): string {
  const printable = Number.isFinite(code) ? Math.trunc(code) : 0;
  return `The shell exited with code ${String(printable)}.`;
}

/* ============================================================================
 * Styles — `theme.ts` tokens only (plan 0.6.5)
 * ========================================================================== */

const LAYOUT_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[3],
  minWidth: 0,
};

const TOOLBAR_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  justifyContent: 'space-between',
  gap: space[3],
  minWidth: 0,
};

const SESSION_LINE_STYLE: CSSProperties = {
  margin: 0,
  color: colors.textMuted,
  fontFamily: fonts.mono,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  overflowWrap: 'break-word',
};

/**
 * The stage. Before a session opens it takes its content height, so the idle
 * and ended placeholders sit in normal flow and reserve no room for a shell
 * that is not running (plan 0.7.5). A live stage adds a definite block size —
 * the viewport-derived height — so the terminal's own `height: 100%` fills it
 * instead of collapsing to its content.
 */
const STAGE_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  minWidth: 0,
};

/** The idle and requesting content: compact, in flow, left-aligned. */
const PLACEHOLDER_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  alignItems: 'flex-start',
  gap: space[4],
  paddingBlock: space[4],
  minWidth: 0,
};

/**
 * A refused session: the failure panel is a surface of its own, so the column
 * stretches it across the stage instead of shrinking it to its sentence.
 */
const FAILURE_STYLE: CSSProperties = {
  ...PLACEHOLDER_STYLE,
  alignItems: 'stretch',
};

/**
 * The ended state: one full-width, centred block in normal flow. A closed
 * session is a status the operator reads across the panel and recovers from in
 * one press, so the sentence sits on a row with its status dot beside it and
 * the reopen action directly beneath (plan 0.7.5).
 */
const ENDED_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  alignItems: 'center',
  gap: space[3],
  width: '100%',
  paddingBlock: space[5],
  textAlign: 'center',
  minWidth: 0,
};

/**
 * The sentence with its dot on one line — the inline pattern the terminal's own
 * status banner uses, so the dot never stacks above the text.
 */
const ENDED_ROW_STYLE: CSSProperties = {
  display: 'flex',
  alignItems: 'center',
  justifyContent: 'center',
  gap: space[2],
  maxWidth: '100%',
  minWidth: 0,
};

/**
 * The decorative dot beside the ended sentence: muted, because a session that
 * ended cleanly is not a fault, and `aria-hidden` because the sentence carries
 * the meaning (plan 0.6.5).
 */
const ENDED_DOT_STYLE: CSSProperties = {
  flex: 'none',
  inlineSize: space[2],
  blockSize: space[2],
  borderRadius: radii.lg,
  backgroundColor: colors.textMuted,
};

const ENDED_TEXT_STYLE: CSSProperties = {
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  overflowWrap: 'break-word',
  minWidth: 0,
};

const HINT_STYLE: CSSProperties = {
  margin: 0,
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  maxWidth: '100%',
  overflowWrap: 'break-word',
};

/**
 * The close code the browser saw, beneath the ended message: a session's end is
 * only diagnosable when the code that ended it is named (plan 0.7.5).
 */
const CLOSE_CODE_STYLE: CSSProperties = {
  margin: 0,
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.normal,
  textAlign: 'inherit',
};

/* ============================================================================
 * Session panel
 * ========================================================================== */

/**
 * One host's terminal session: create it, hold it, end it.
 *
 * Mounted only inside the operator `RoleGate`, so every request this panel can
 * make is one the signed-in role is allowed to request. Its route entry renders
 * it with `key={hostId}`, so a change of host unmounts this instance — state,
 * live session and socket alike — and mounts a fresh idle panel for the new
 * host rather than carrying one host's PTY under another host's header (plan
 * 0.4.5). Unmounting the panel sends no request of its own: `Terminal`'s
 * cleanup closes the socket, and a session whose socket was never joined is
 * not reaped in 30 s while the backend is alive. The backend's per-stream
 * keepalive (`AgentRegistry.open_stream` calls `start_keepalive`) holds the
 * stream open until the control plane's idle/expiry reaper closes it — the
 * 15-minute idle timeout, `actions.PTY_IDLE_TIMEOUT_SECONDS`, run by
 * `reap_idle_terminals` on the scheduler's housekeeping tick — and sends
 * `pty.close`. The agent's 30 s orphan reaper (`channel.DefaultReapAfter`)
 * reaps the PTY only once those keepalives stop, which is what a backend
 * restart causes (plan 0.4.5).
 */
function TerminalSessionPanel({ hostId }: TerminalSessionPanelProps): ReactElement {
  const [phase, setPhase] = useState<Phase>('idle');
  const [session, setSession] = useState<TerminalSession | null>(null);
  const [endedReason, setEndedReason] = useState<string | null>(null);
  const [endedCloseCode, setEndedCloseCode] = useState<number | null>(null);
  const [failure, setFailure] = useState<SessionFailure | null>(null);
  const [geometry, setGeometry] = useState<Geometry>({
    cols: FALLBACK_TERMINAL_COLS,
    rows: FALLBACK_TERMINAL_ROWS,
  });
  const [openedAtMs, setOpenedAtMs] = useState<number | null>(null);
  const [nowMs, setNowMs] = useState(0);
  const [stageBlockPx, setStageBlockPx] = useState<number | null>(null);
  const stageRef = useRef<HTMLDivElement | null>(null);
  const createSession = useCreateTerminalSession();

  const live = phase === 'live' && session !== null;

  // The session-age line refreshes once a second while a session is live. The
  // interval only touches local state — no request — and is cleared when the
  // session ends or the tab unmounts.
  useEffect(() => {
    if (phase !== 'live') {
      return undefined;
    }
    const timer = window.setInterval(() => {
      setNowMs(Date.now());
    }, ELAPSED_TICK_MS);
    return () => {
      window.clearInterval(timer);
    };
  }, [phase]);

  // While a session is live the stage fills the viewport above the fold, so the
  // terminal's rows track the window instead of a fixed height (plan 0.10.2).
  // The effect is keyed on whether a session is live: the listeners exist only
  // while there is a live stage to size and are torn down when the session ends
  // or the panel unmounts. Each measurement re-reads the stage's document top,
  // because anything that changes what sits above the card moves the stage down.
  useLayoutEffect(() => {
    if (!live) {
      return undefined;
    }
    const measure = (): void => {
      const next = measuredStageBlockPx(stageRef.current?.getBoundingClientRect());
      // The same figure is written back when a notification reports no change:
      // the stage's own height change resizes the ancestors observed below, and
      // the stage's document top does not depend on that height, so bailing out
      // on an equal value keeps the observer notification from re-rendering the
      // panel for a measurement that moved nothing.
      setStageBlockPx((previous) => (previous === next ? previous : next));
    };
    measure();
    window.addEventListener('resize', measure);
    // Content that appears above the card — the shell's alert banner, a
    // stale-data notice, a refresh failure — shifts the stage down without
    // resizing the window. The shell box that wraps the card is the element that
    // grows with that content (`body` and `#root` are `height: 100%` in
    // `styles/tokens.css`, so they never grow), therefore every ancestor of the
    // stage is observed: a resize of any of them re-measures the stage.
    const observer = typeof ResizeObserver === 'undefined' ? null : new ResizeObserver(measure);
    if (observer !== null) {
      let ancestor = stageRef.current?.parentElement ?? null;
      while (ancestor !== null && ancestor !== document.documentElement) {
        observer.observe(ancestor);
        ancestor = ancestor.parentElement;
      }
    }
    return () => {
      observer?.disconnect();
      window.removeEventListener('resize', measure);
    };
  }, [live]);

  /**
   * Measure the stage and open a session — the action behind both the idle
   * state's "Open terminal" and the ended state's "Open another session".
   *
   * The block size the live stage will take is measured first and stored, so
   * the first live render already has its height and xterm never opens into a
   * zero-height box, and the same figure seeds the PTY's geometry: `Terminal`
   * fits itself with `@xterm/addon-fit` and sends a `resize` frame as soon as
   * the socket opens, so the real geometry reaches the agent within a frame,
   * and `measureGeometry` clamps the seed to the 20-500 × 5-200 window the
   * backend accepts.
   *
   * The ended sentence and close code are cleared when the request settles, not
   * when it starts: the reopen button keeps showing the state it was pressed in
   * while it spins, and a refusal replaces that sentence with the refusal
   * instead of leaving a stale one behind (plan 0.7.5).
   */
  const openSession = (): void => {
    if (phase === 'requesting' || createSession.isPending) {
      return;
    }
    const rect = stageRef.current?.getBoundingClientRect();
    const blockPx = measuredStageBlockPx(rect);
    const size = measureGeometry(rect?.width, blockPx);
    setStageBlockPx(blockPx);
    setGeometry(size);
    setSession(null);
    setFailure(null);
    setPhase('requesting');
    createSession.mutate(
      { hostId, cols: size.cols, rows: size.rows },
      {
        onSuccess: (created) => {
          const opened = Date.now();
          setSession(created);
          setOpenedAtMs(opened);
          setNowMs(opened);
          setFailure(null);
          setEndedReason(null);
          setEndedCloseCode(null);
          setPhase('live');
        },
        onError: (error) => {
          // The mutation settled, so the button stops spinning: the refusal is
          // shown in the stage with the action that could clear it (plan 0.7.5).
          setSession(null);
          setEndedReason(null);
          setEndedCloseCode(null);
          setFailure(describeFailure(error));
          setPhase('idle');
        },
      },
    );
  };

  /**
   * End the session from this browser. Dropping `phase` to `ended` unmounts
   * `Terminal`, whose cleanup sends the `close` frame and closes the socket, so
   * the backend closes the PTY, the agent sends SIGHUP and the audit row closes
   * (plan 0.4.5). The session object is dropped with it, so the single-use
   * credential is not held in state once the socket it belonged to is gone.
   */
  const endSession = (): void => {
    setEndedReason(OPERATOR_CLOSED_MESSAGE);
    setEndedCloseCode(OPERATOR_CLOSE_CODE);
    setSession(null);
    setOpenedAtMs(null);
    setPhase('ended');
  };

  /**
   * The terminal ended a session on its own. `onExit` runs before `onClose`
   * (`Terminal` calls it from its exit handler), so the shell's exit code wins
   * over the generic `exit` sentence through the updater below. The close code
   * the browser saw is kept beside the sentence so the ended state can name it.
   */
  const handleClose = (reason: TerminalCloseReason, closeCode: number | null): void => {
    setEndedReason((previous) => previous ?? CLOSE_MESSAGES[reason]);
    setEndedCloseCode(closeCode);
    setSession(null);
    setOpenedAtMs(null);
    setPhase('ended');
  };

  /** The PTY process ended with `code`; remembered before `onClose` fires. */
  const handleExit = (code: number): void => {
    setEndedReason(shellExitMessage(code));
  };

  // The ended block stays on screen while a reopen is in flight, so the button
  // the operator pressed is the one that spins until the new session is live or
  // the refusal replaces it.
  const showingEnded = phase === 'ended' || (phase === 'requesting' && endedReason !== null);
  const elapsedMs = openedAtMs === null ? 0 : Math.max(0, nowMs - openedAtMs);
  const openedClock = openedAtMs === null ? '--:--:--' : formatClockTime(openedAtMs);
  const stageStyle: CSSProperties = live
    ? { ...STAGE_STYLE, blockSize: stageBlockPx ?? STAGE_MIN_BLOCK_PX }
    : STAGE_STYLE;

  return (
    <Card title="Terminal">
      <div style={LAYOUT_STYLE}>
        {live ? (
          <div style={TOOLBAR_STYLE}>
            <p style={SESSION_LINE_STYLE}>
              {`Session opened ${openedClock} · ${formatElapsed(elapsedMs)}`}
            </p>
            <Button variant="secondary" size="sm" onClick={endSession}>
              End session
            </Button>
          </div>
        ) : null}
        <div ref={stageRef} data-terminal-stage="" style={stageStyle}>
          {live ? (
            <Terminal
              sessionId={session.session_id}
              wsUrl={session.ws_url}
              ticket={session.ticket}
              cols={geometry.cols}
              rows={geometry.rows}
              onClose={handleClose}
              onExit={handleExit}
            />
          ) : showingEnded ? (
            <div style={ENDED_STYLE}>
              <div style={ENDED_ROW_STYLE}>
                <span aria-hidden="true" style={ENDED_DOT_STYLE} />
                <span style={ENDED_TEXT_STYLE}>{endedReason ?? SESSION_ENDED_MESSAGE}</span>
              </div>
              {endedCloseCode === null ? null : (
                <p style={CLOSE_CODE_STYLE}>{`Close code ${String(endedCloseCode)}.`}</p>
              )}
              <Button variant="primary" loading={phase === 'requesting'} onClick={openSession}>
                Open another session
              </Button>
            </div>
          ) : (
            <div style={failure === null ? PLACEHOLDER_STYLE : FAILURE_STYLE}>
              {failure === null ? (
                <p style={HINT_STYLE}>{IDLE_HINT}</p>
              ) : (
                <StateMessage
                  kind="error"
                  message={failure.message}
                  onRetry={failure.retryable ? openSession : undefined}
                />
              )}
              <Button variant="primary" loading={phase === 'requesting'} onClick={openSession}>
                Open terminal
              </Button>
            </div>
          )}
        </div>
      </div>
    </Card>
  );
}

/* ============================================================================
 * Route entry
 * ========================================================================== */

/**
 * The `terminal` tab of `/hosts/:id`. A route with no host id cannot open a
 * shell anywhere, so it says so; every other visitor is gated on the operator
 * role, which renders the reason a viewer cannot open a shell rather than a
 * control that would fail (plan 0.4.3, 0.7.3).
 *
 * The panel is keyed on the host id: a route-param change re-renders this
 * element with the same type at the same position, so without the key React
 * would keep the previous host's panel and its live session (plan 0.4.5).
 */
export function TerminalTab(): ReactElement {
  const { id } = useParams<{ id: string }>();

  if (id === undefined || id === '') {
    return <StateMessage kind="error" message={NO_HOST_MESSAGE} />;
  }

  return (
    <RoleGate required="operator" title="Terminal">
      <TerminalSessionPanel key={id} hostId={id} />
    </RoleGate>
  );
}

/** Default export alongside the named one, matching the dashboard's modules. */
export default TerminalTab;

