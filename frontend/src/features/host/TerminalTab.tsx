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
 *   tab does the same; an orphan the browser never reached is reaped by the
 *   agent within 30 s, so there is no DELETE endpoint to call.
 * - The panel is keyed on the host id, so moving to another host on the
 *   `/hosts/:id/terminal` route unmounts the old panel — closing its socket and
 *   PTY — instead of keeping one host's live session under another host's
 *   header. Isolation is structural: a session belongs to the host it was
 *   opened on (plan 0.4.5).
 *
 * Every colour, length, radius and font value below is a `theme.ts` token and
 * every control is a `Button` primitive (plan 0.6.5).
 */
import { useEffect, useRef, useState } from 'react';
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
import { colors, fonts, fontSizePx, fontSizes, lineHeight, space, spacePx } from '../../theme';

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

/** The measured stage: eight steps of the largest spacing token. */
const STAGE_BLOCK_PX = spacePx[8] * 8;

/** The session-age line ticks once a second: a display refresh, never a request. */
const ELAPSED_TICK_MS = 1_000;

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
 * The geometry to seed the PTY with, from the measured stage.
 *
 * This estimate only seeds the PTY: `Terminal` fits itself with
 * `@xterm/addon-fit` and sends a `resize` frame immediately after the socket
 * opens, so the real size reaches the agent within a frame, and the clamp
 * guarantees the request is inside the backend's contract. A rectangle of zero,
 * non-finite or unmeasurable size — jsdom, a collapsed panel — falls back to
 * 80 × 24 rather than a NaN or zero dimension on the wire.
 */
function measureGeometry(rect: DOMRect | undefined): Geometry {
  if (
    rect === undefined ||
    !Number.isFinite(rect.width) ||
    !Number.isFinite(rect.height) ||
    rect.width <= 0 ||
    rect.height <= 0
  ) {
    return { cols: FALLBACK_TERMINAL_COLS, rows: FALLBACK_TERMINAL_ROWS };
  }
  return {
    cols: clamp(Math.floor(rect.width / CELL_WIDTH_PX), MIN_TERMINAL_COLS, MAX_TERMINAL_COLS),
    rows: clamp(Math.floor(rect.height / CELL_HEIGHT_PX), MIN_TERMINAL_ROWS, MAX_TERMINAL_ROWS),
  };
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
 * The measured area. It has a definite block size so the terminal's own
 * `height: 100%` fills it instead of collapsing to its content, and so the
 * geometry measured before the session opens is the geometry the renderer gets.
 */
const STAGE_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  blockSize: STAGE_BLOCK_PX,
  minWidth: 0,
};

/** The idle, requesting and ended content, centred in the measured stage. */
const PLACEHOLDER_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  alignItems: 'flex-start',
  justifyContent: 'center',
  gap: space[4],
  flex: '1 1 auto',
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
 * reaped by the agent within 30 s (plan 0.4.5).
 */
function TerminalSessionPanel({ hostId }: TerminalSessionPanelProps): ReactElement {
  const [phase, setPhase] = useState<Phase>('idle');
  const [session, setSession] = useState<TerminalSession | null>(null);
  const [endedReason, setEndedReason] = useState<string | null>(null);
  const [failure, setFailure] = useState<SessionFailure | null>(null);
  const [geometry, setGeometry] = useState<Geometry>({
    cols: FALLBACK_TERMINAL_COLS,
    rows: FALLBACK_TERMINAL_ROWS,
  });
  const [openedAtMs, setOpenedAtMs] = useState<number | null>(null);
  const [nowMs, setNowMs] = useState(0);
  const containerRef = useRef<HTMLDivElement | null>(null);
  const createSession = useCreateTerminalSession();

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

  /**
   * Measure the stage and open a session.
   *
   * The measured size seeds the PTY: `Terminal` fits itself with
   * `@xterm/addon-fit` and sends a `resize` frame as soon as the socket opens,
   * so the real geometry reaches the agent within a frame, and
   * `measureGeometry` clamps the seed to the 20-500 × 5-200 window the backend
   * accepts.
   */
  const openSession = (): void => {
    if (phase === 'requesting' || createSession.isPending) {
      return;
    }
    const size = measureGeometry(containerRef.current?.getBoundingClientRect());
    setGeometry(size);
    setSession(null);
    setFailure(null);
    setEndedReason(null);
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
          setPhase('live');
        },
        onError: (error) => {
          // The mutation settled, so the button stops spinning: the refusal is
          // shown in the stage with the action that could clear it (plan 0.7.5).
          setSession(null);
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
    setSession(null);
    setOpenedAtMs(null);
    setPhase('ended');
  };

  /**
   * The terminal ended a session on its own. `onExit` runs before `onClose`
   * (`Terminal` calls it from its exit handler), so the shell's exit code wins
   * over the generic `exit` sentence through the updater below.
   */
  const handleClose = (reason: TerminalCloseReason): void => {
    setEndedReason((previous) => previous ?? CLOSE_MESSAGES[reason]);
    setSession(null);
    setOpenedAtMs(null);
    setPhase('ended');
  };

  /** The PTY process ended with `code`; remembered before `onClose` fires. */
  const handleExit = (code: number): void => {
    setEndedReason(shellExitMessage(code));
  };

  /** "Open another session" returns the tab to its idle state. */
  const returnToIdle = (): void => {
    setEndedReason(null);
    setFailure(null);
    setPhase('idle');
  };

  const live = phase === 'live' && session !== null;
  const elapsedMs = openedAtMs === null ? 0 : Math.max(0, nowMs - openedAtMs);
  const openedClock = openedAtMs === null ? '--:--:--' : formatClockTime(openedAtMs);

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
        <div ref={containerRef} style={STAGE_STYLE}>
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
          ) : phase === 'ended' ? (
            <div style={PLACEHOLDER_STYLE}>
              <StateMessage kind="empty" message={endedReason ?? SESSION_ENDED_MESSAGE} />
              <Button variant="primary" onClick={returnToIdle}>
                Open another session
              </Button>
            </div>
          ) : (
            <div style={PLACEHOLDER_STYLE}>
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
    <RoleGate required="operator">
      <TerminalSessionPanel key={id} hostId={id} />
    </RoleGate>
  );
}

/** Default export alongside the named one, matching the dashboard's modules. */
export default TerminalTab;

