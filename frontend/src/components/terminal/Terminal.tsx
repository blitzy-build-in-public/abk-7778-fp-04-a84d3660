/**
 * Terminal — the interactive browser shell for a managed host (plan 0.4.5,
 * 0.6.4 gap 3, 0.7.5).
 *
 * One xterm.js terminal (`@xterm/xterm` + `@xterm/addon-fit`) rendered into a
 * sized container and driven by one WebSocket to the terminal endpoint the
 * backend returned with its single-use `?ticket=`, whose frames the control
 * plane relays to the agent's PTY on the host. It owns three contracts:
 *
 * - An explicit state machine `connecting -> open -> reconnecting -> closed`
 *   with a close reason, so a failure is always a distinct visible state and
 *   input is accepted only while the socket is `open` — never silently while
 *   disconnected (plan 0.6.4 gap 3, 0.7.5).
 * - The frame vocabulary of plan 0.4.5 (`input`, `resize`, `pause`, `resume`,
 *   `close` out; `data`, `exit`, `closed` in), the ttyd high/low water-mark
 *   flow control and the close-code policy (`1000`, `1001`, `1011`, `1012`,
 *   `4401`, `4403`, `4408`).
 * - The keyboard contract: xterm sends Tab and Shift+Tab to the PTY, so plain
 *   Tab reaches the shell for completion while Shift+Tab leaves the terminal
 *   for the previous focusable control. The chord is stated in a hint beneath
 *   the surface, referenced by `aria-describedby`, because a shortcut nothing
 *   announces does not free a keyboard user from the terminal (plan 0.6.5).
 * - The session's credential rule: the socket address comes only from
 *   `wsUrl(path, ticket)` in `api/client.ts`. The ticket is single-use, 60 s
 *   and bound to this session and its user, and an access token never appears
 *   on a socket URL.
 *
 * `@xterm/xterm` relies on the production bundle settings in `vite.config.ts`:
 * `build.target: 'es2021'` and `esbuild.minifySyntax: false`. Re-minifying
 * xterm 6.0.0 lowers the `||=` in its DECRQM/DECRPM mode-report path and
 * freezes rendering (plan 0.2.3); those settings and the xterm pins are part of
 * this component's contract.
 *
 * One documented departure from plan 0.6.5's "no second stylesheet": the
 * library's own `@xterm/xterm/css/xterm.css` is imported here once, because
 * xterm's DOM cannot lay itself out without it. Plan 0.6.5 governs authored
 * CSS — `styles/tokens.css` is still the only authored stylesheet and there is
 * no CSS framework — and xterm's file carries layout rules only: every colour
 * comes from `xtermTheme` in `theme.ts`.
 */
import '@xterm/xterm/css/xterm.css';

import { FitAddon } from '@xterm/addon-fit';
import { Terminal as XtermTerminal } from '@xterm/xterm';
import type { IDisposable } from '@xterm/xterm';
import { useEffect, useId, useRef, useState } from 'react';
import type { CSSProperties, ReactElement } from 'react';

import { wsUrl as buildSocketUrl } from '../../api/client';
import {
  clampTerminalCols,
  clampTerminalGeometry,
  clampTerminalRows,
  DEFAULT_TERMINAL_COLS,
  DEFAULT_TERMINAL_ROWS,
} from '../../api/terminalGeometry';
import type { TerminalClientFrame, TerminalServerFrame } from '../../api/types';
import {
  borderWidth,
  colors,
  fonts,
  fontSizes,
  fontSizePx,
  lineHeight,
  radii,
  space,
  xtermTheme,
  zIndex,
} from '../../theme';
import { StateMessage } from '../ui/StateMessage';
import type { StateMessageKind } from '../ui/StateMessage';

/* ============================================================================
 * Public contract
 * ========================================================================== */

/** Lifecycle of the terminal's transport for one session. */
export type TerminalState = 'connecting' | 'open' | 'reconnecting' | 'closed';

/**
 * Why a session ended. Each value maps to one visible end state (plan 0.7.5),
 * and `closed` carries a server reason verbatim in its detail.
 */
export type TerminalCloseReason =
  | 'exit' // the PTY process ended (server `exit` frame)
  | 'host_restarted' // close code 1001, or a server `closed` frame with reason `host_restarted` or `agent_restarted`
  | 'backend_restarted' // close code 1012, or a server `closed` frame with reason `backend_restarted`: the control plane restarted and every session was lost (plan 0.4.5)
  | 'session_expired' // close code 4408, or the local idle watchdog
  | 'auth_error' // close codes 4401 / 4403 - missing, expired, used or foreign ticket
  | 'connection_lost' // transient drop with no way back: spent ticket or exhausted retry budget
  | 'closed'; // any other server `closed` frame reason, rendered verbatim

/**
 * Unrendered output past this many bytes makes the agent pause the PTY. A
 * single `cat` of a large file would otherwise grow the browser's buffer
 * without bound while the network keeps delivering.
 */
export const TERMINAL_HIGH_WATER_BYTES = 131_072;

/**
 * Output must drain below this mark before the agent resumes. Resuming at the
 * high mark would flap pause/resume on every frame; the gap between the two
 * marks is the hysteresis that keeps the stream steady.
 */
export const TERMINAL_LOW_WATER_BYTES = 32_768;

/**
 * Default idle timeout, the plan's 15-minute terminal session limit (0.4.3,
 * 0.4.5). The watchdog ends the session the same way the server's `4408`
 * close does, instead of leaving a socket that has silently stopped answering.
 */
export const DEFAULT_IDLE_TIMEOUT_MS = 900_000;

/**
 * A dragged window fires the observer continuously and every `fit()` costs a
 * layout reflow, so a resize is only acted on once the drag settles.
 */
const RESIZE_DEBOUNCE_MS = 120;

/**
 * Reconnect budget for a socket that never opened: at most three attempts,
 * 500 ms then 1 s then 2 s (capped). Only a socket that never completed its
 * handshake may still hold an unused ticket, so only it is retried; a socket
 * that opened has spent the single-use ticket and its drop closes the session
 * at once, letting the parent open a new session. The budget is what turns a
 * dead socket into a visible closed state.
 */
const MAX_RECONNECT_ATTEMPTS = 3;
const RECONNECT_BASE_MS = 500;
const RECONNECT_MAX_MS = 2_000;

/**
 * Teardown runs on the next task rather than inline: React 19 StrictMode
 * invokes an effect twice in development (setup, cleanup, setup), and an inline
 * teardown would close the first socket and burn the single-use ticket, leaving
 * the terminal on an auth error. The deferred teardown is cancelled when the
 * same session key is set up again, so the existing session is adopted.
 */
const TEARDOWN_DEFER_MS = 0;

/** Bounded per-session memory: an operator leaves this panel open for hours. */
const SCROLLBACK_LINES = 5_000;

/** WebSocket close codes from the plan's terminal transport (0.4.5). */
const WS_CLOSE_NORMAL = 1000;
const WS_CLOSE_GOING_AWAY = 1001;
/**
 * The agent-error code `docs/api.md` gives the terminal socket: the agent
 * failed the stream and the browser can do nothing about it.
 */
const WS_CLOSE_UNEXPECTED = 1011;
/**
 * The dashboard stream's service-restart code (plan 0.7.3), observed on the
 * terminal socket when the backend restarts: every session is lost and only a
 * new one can bring the shell back (plan 0.4.5).
 */
const WS_CLOSE_SERVICE_RESTART = 1012;
const WS_CLOSE_TICKET_INVALID = 4401;
const WS_CLOSE_TICKET_FOREIGN = 4403;
const WS_CLOSE_SESSION_EXPIRED = 4408;

/** Props of {@link Terminal}. */
export interface TerminalProps {
  /** The session id the ticket is bound to. */
  sessionId: string;
  /** `TerminalSession.ws_url` exactly as the backend returned it. */
  wsUrl: string;
  /** Single-use, 60 s, bound to this session and this user. */
  ticket: string;
  /** Initial columns when nothing has been measured yet; default 80, clamped to 20-500. */
  cols?: number;
  /** Initial rows when nothing has been measured yet; default 24, clamped to 5-200. */
  rows?: number;
  /** Idle before the session is closed; default {@link DEFAULT_IDLE_TIMEOUT_MS}. */
  idleTimeoutMs?: number;
  /**
   * Called once per session when it ends with a known reason; never on unmount.
   * The second argument is the WebSocket close code that ended the session —
   * `1000`, `1001`, `1011`, `1012`, `4401`, `4403` or `4408` — and `null` when
   * no code reached the browser, which is the socket address the browser
   * refused to open. A server `closed` frame reports the code the backend pairs
   * with its reason.
   */
  onClose?: (reason: TerminalCloseReason, closeCode: number | null) => void;
  /** Called with the PTY exit code when the server's `exit` frame arrives. */
  onExit?: (code: number) => void;
}

/**
 * The one input gate: keystrokes reach the PTY only while the socket is open.
 * Exported because a renderer-free test can prove it, and the component gates
 * every outbound `input` frame on this same function.
 */
export function canAcceptInput(state: TerminalState): boolean {
  return state === 'open';
}

/**
 * The flow-control decision after a write or a drain: pause at the high mark,
 * resume at the low mark, strictly alternating and never repeated.
 */
export function nextFlowCommand(pendingBytes: number, paused: boolean): 'pause' | 'resume' | null {
  if (!paused && pendingBytes >= TERMINAL_HIGH_WATER_BYTES) {
    return 'pause';
  }
  if (paused && pendingBytes <= TERMINAL_LOW_WATER_BYTES) {
    return 'resume';
  }
  return null;
}

/* ============================================================================
 * Internal helpers
 * ========================================================================== */

/** The three states that render a status banner rather than a close message. */
type BannerState = Exclude<TerminalState, 'closed'>;

/** What a closed session shows: the StateMessage and its follow-up sentence. */
interface ClosedPresentation {
  kind: StateMessageKind;
  message: string;
  detail: string;
}

/** The close reason plus the detail, exit code and close code it carries. */
interface MachineCloseInfo {
  reason: TerminalCloseReason;
  detail?: string;
  exitCode?: number;
  /** The WebSocket close code that ended the session; `null` when none reached the browser. */
  closeCode?: number | null;
}

/** The rendered half of the state machine: one snapshot keyed by session. */
interface Machine {
  key: string;
  state: TerminalState;
  closeInfo: MachineCloseInfo | null;
  droppedFrames: number;
  reconnectAttempt: number;
}

/** A patch to {@link Machine}; the key is always the session's own. */
type MachinePatch = Partial<Omit<Machine, 'key'>>;

/** The PTY's dimensions as they go on the wire. */
interface TerminalSize {
  cols: number;
  rows: number;
}

/**
 * Everything one session owns. A session lives in a ref for the life of its
 * `sessionId`+`ticket` pair, so socket callbacks and timers always address the
 * session that created them rather than whatever renders last.
 */
interface Session {
  readonly key: string;
  /** Set by teardown; no callback may touch state or the DOM after it. */
  disposed: boolean;
  /** A terminal close reason is known; further socket activity is ignored. */
  closed: boolean;
  /** `onClose` has fired for this session. */
  closeNotified: boolean;
  /**
   * The server consumed the single-use ticket because this session's socket
   * completed its handshake. Only a new session can supply a fresh ticket:
   * plan 0.4.5 makes the ticket single-use on connect and plan 0.7.3's
   * `POST /stream/tickets` mints for the dashboard stream, log tail and
   * container log only, never for an existing terminal session.
   */
  ticketSpent: boolean;
  state: TerminalState;
  term: XtermTerminal | null;
  fitAddon: FitAddon | null;
  dataDisposable: IDisposable | null;
  resizeObserver: ResizeObserver | null;
  socket: WebSocket | null;
  paused: boolean;
  pendingBytes: number;
  lastSeq: number | null;
  droppedFrames: number;
  lastSentSize: TerminalSize | null;
  reconnectAttempt: number;
  resizeTimer: ReturnType<typeof setTimeout> | null;
  idleTimer: ReturnType<typeof setTimeout> | null;
  reconnectTimer: ReturnType<typeof setTimeout> | null;
  teardownTimer: ReturnType<typeof setTimeout> | null;
}

/** The rendered half of a session: xterm itself and its fit addon. */
interface MountedRenderer {
  term: XtermTerminal;
  fitAddon: FitAddon;
}

/** True for a positive integer, the only value a PTY dimension may be. */
function isPositiveInteger(value: number | undefined | null): value is number {
  return typeof value === 'number' && Number.isInteger(value) && value > 0;
}

/** A caller's dimension when it is usable, otherwise the documented default. */
function positiveIntegerOr(value: number | undefined, fallback: number): number {
  return isPositiveInteger(value) ? value : fallback;
}

/**
 * xterm's font size from the type-scale token. `fontSizes.sm` is a px string,
 * so it is parsed rather than copied as a literal; a malformed token falls back
 * to the numeric mirror of the same step.
 */
function terminalFontSize(): number {
  const parsed = Number.parseInt(fontSizes.sm, 10);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : fontSizePx.sm;
}

/** One encoder for text length: pendingBytes counts UTF-8 bytes, as the PTY does. */
const textEncoder = new TextEncoder();

function byteLength(value: string): number {
  return textEncoder.encode(value).byteLength;
}

/**
 * The close code the backend's `_stream_end_ending` pairs with a server
 * `closed` frame reason: `agent_restarted` and `host_restarted` close `1001`,
 * `session_expired` closes `4408`, `backend_restarted` closes `1012`,
 * `agent_error` closes `1011`, and every other reason — `idle_timeout`,
 * `closed_by_operator`, `peer_silent`, a reason a newer agent adds verbatim —
 * closes `1000`.
 */
function closeCodeForServerReason(reason: string): number {
  switch (reason) {
    case 'agent_restarted':
    case 'host_restarted':
      return WS_CLOSE_GOING_AWAY;
    case 'session_expired':
      return WS_CLOSE_SESSION_EXPIRED;
    case 'backend_restarted':
      return WS_CLOSE_SERVICE_RESTART;
    case 'agent_error':
      return WS_CLOSE_UNEXPECTED;
    default:
      return WS_CLOSE_NORMAL;
  }
}

/**
 * The one console record of a session close, and the only diagnostic channel
 * the frontend lint config allows: it permits `console.warn` and
 * `console.error` only. The line carries the reason and the close code alone —
 * never the ticket, the session's frames or anything the operator typed.
 */
function logSessionClose(reason: TerminalCloseReason, closeCode: number | null): void {
  console.warn(`terminal session closed: reason=${reason} close_code=${String(closeCode ?? 'none')}`);
}

/**
 * Parses one server frame, returning `null` for anything this bundle does not
 * understand. An unparsable frame, an unknown `type` or a future binary
 * encoding is ignored rather than thrown: the backend may add frame types and
 * an older bundle must keep working.
 */
function parseServerFrame(raw: unknown): TerminalServerFrame | null {
  if (typeof raw !== 'string') {
    return null;
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw) as unknown;
  } catch {
    return null;
  }
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
    return null;
  }
  const frame = parsed as Record<string, unknown>;
  const type = frame['type'];
  if (type === 'data') {
    const seq = frame['seq'];
    const data = frame['data'];
    if (typeof seq === 'number' && Number.isFinite(seq) && typeof data === 'string') {
      return { type: 'data', seq, data };
    }
    return null;
  }
  if (type === 'exit') {
    const exitCode = frame['exit_code'];
    if (typeof exitCode === 'number' && Number.isFinite(exitCode)) {
      return { type: 'exit', exit_code: exitCode };
    }
    return null;
  }
  if (type === 'closed') {
    const reason = frame['reason'];
    if (typeof reason === 'string') {
      return { type: 'closed', reason };
    }
    return null;
  }
  return null;
}

/**
 * Builds the xterm instance and its fit addon, or returns `null` when the
 * environment cannot host a renderer (no canvas, hidden container). The
 * transport does not depend on the renderer, so a failed mount leaves the state
 * machine, the frames and the byte accounting working.
 */
function mountRenderer(container: HTMLDivElement, cols: number, rows: number): MountedRenderer | null {
  let term: XtermTerminal | null = null;
  try {
    const created = new XtermTerminal({
      theme: xtermTheme,
      fontFamily: fonts.mono,
      fontSize: terminalFontSize(),
      cols,
      rows,
      scrollback: SCROLLBACK_LINES,
      // The design layer's motion token is for hover and state transitions
      // only; no data animation on a shell prompt.
      cursorBlink: false,
      convertEol: false,
      allowProposedApi: false,
    });
    term = created;
    // Shift+Tab is the one chord that leaves the terminal: xterm consumes both
    // Tab and Shift+Tab and sends them to the PTY, which would leave a keyboard
    // user with no way back to the controls above the shell. Returning false
    // only makes xterm skip its own handling — it does not call
    // `preventDefault` — so the browser's default Tab navigation moves focus to
    // the previous focusable control. Plain Tab is never intercepted, because
    // the shell needs it for completion, and only keydown is matched so the
    // keypress that follows the same chord is not mistaken for it.
    created.attachCustomKeyEventHandler(
      (event) =>
        !(
          event.type === 'keydown' &&
          event.key === 'Tab' &&
          event.shiftKey &&
          !event.ctrlKey &&
          !event.altKey &&
          !event.metaKey
        ),
    );
    const fitAddon = new FitAddon();
    created.loadAddon(fitAddon);
    created.open(container);
    return { term: created, fitAddon };
  } catch {
    if (term !== null) {
      try {
        term.dispose();
      } catch {
        // A partially constructed terminal has nothing left to release.
      }
    }
    return null;
  }
}
/* ============================================================================
 * Styles — every colour, length, radius and font comes from theme.ts (plan 0.6.5)
 * ========================================================================== */

const ROOT_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[2],
  height: '100%',
  minHeight: 0,
  minWidth: 0,
};

const BANNER_STYLE: CSSProperties = {
  // Sticky at the top of the panel: the connection state stays visible over the
  // terminal surface whenever the screen scrolls, on the contract's sticky layer.
  position: 'sticky',
  insetBlockStart: 0,
  zIndex: zIndex.sticky,
  display: 'flex',
  alignItems: 'center',
  gap: space[2],
  flex: 'none',
  paddingBlock: space[2],
  paddingInline: space[3],
  backgroundColor: colors.surface,
  border: `${borderWidth} solid ${colors.border}`,
  borderRadius: radii.sm,
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
};

/**
 * Decorative marker beside the banner text: the state is always spelled out in
 * words too, so colour is never the sole indicator (plan 0.6.5, 0.7.5).
 */
const STATUS_DOT_STYLE: CSSProperties = {
  flex: 'none',
  inlineSize: space[2],
  blockSize: space[2],
  borderRadius: radii.lg,
};

const STATUS_DOT_COLORS: Record<BannerState, string> = {
  connecting: colors.textMuted,
  open: colors.success,
  reconnecting: colors.warning,
};

/**
 * The terminal surface. It stays mounted for the life of the session: xterm is
 * not disposed on a closed state, so the operator keeps their scrollback. No
 * padding here — the fit addon measures this element as the terminal's parent.
 */
const SURFACE_STYLE: CSSProperties = {
  flex: '1 1 auto',
  minHeight: 0,
  minWidth: 0,
  overflow: 'hidden',
  backgroundColor: colors.bg,
  // Drawn with `outline` rather than `border`: the fit addon measures this
  // element's computed height, and a border would report a box two pixels
  // taller than the area the renderer may occupy, clipping the last row.
  outline: `${borderWidth} solid ${colors.border}`,
  borderRadius: radii.sm,
};

/**
 * The keyboard hint beneath the field, stating the one chord that leaves the
 * terminal. It is rendered in every state, because the surface stays mounted
 * when the session closes.
 */
const KEYBOARD_HINT_STYLE: CSSProperties = {
  margin: 0,
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.normal,
  overflowWrap: 'break-word',
};

/** The follow-up sentence beneath a closed state's message. */
const CLOSE_DETAIL_STYLE: CSSProperties = {
  margin: 0,
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
};

function statusDotStyle(state: BannerState): CSSProperties {
  return { ...STATUS_DOT_STYLE, backgroundColor: STATUS_DOT_COLORS[state] };
}

/**
 * The banner's exact wording. The strings are part of the component's test
 * contract, so they are assembled here and nowhere else.
 */
function bannerText(state: BannerState, droppedFrames: number, reconnectAttempt: number): string {
  switch (state) {
    case 'connecting':
      return 'Connecting to the host...';
    case 'open':
      return droppedFrames > 0
        ? `Connected - ${String(droppedFrames)} frames dropped - output may be incomplete`
        : 'Connected';
    case 'reconnecting':
      return `Connection lost - reconnecting (attempt ${String(reconnectAttempt)} of ${String(MAX_RECONNECT_ATTEMPTS)})`;
  }
}

/**
 * The follow-up sentence of a closed state, prefixed by the close code the
 * browser saw. The code is what makes a disconnected session diagnosable
 * (plan 0.7.5), so it leads the detail line and the case's own sentence
 * follows it.
 */
function closeDetail(closeInfo: MachineCloseInfo | null, followUp: string): string {
  const closeCode = closeInfo?.closeCode;
  return typeof closeCode === 'number' ? `Close code ${String(closeCode)}. ${followUp}` : followUp;
}

/**
 * Maps a close reason to the visible end state the operator sees instead of a
 * dead prompt (plan 0.7.5). Recovery is `onClose` plus a new session, which is
 * why no closed state carries a retry action.
 */
function presentClosed(closeInfo: MachineCloseInfo | null): ClosedPresentation {
  const reason: TerminalCloseReason = closeInfo?.reason ?? 'closed';
  switch (reason) {
    case 'exit':
      return {
        kind: 'empty',
        message: `Shell exited with code ${String(closeInfo?.exitCode ?? 0)}.`,
        detail: closeDetail(closeInfo, 'Open a new session to continue.'),
      };
    case 'host_restarted':
      return {
        kind: 'error',
        message: 'Disconnected - host restarted.',
        detail: closeDetail(closeInfo, 'Open a new session to continue.'),
      };
    case 'backend_restarted':
      return {
        kind: 'error',
        message: 'Disconnected - backend restarted.',
        detail: closeDetail(closeInfo, 'Open a new session to continue.'),
      };
    case 'session_expired':
      return {
        kind: 'empty',
        message: 'Session expired.',
        detail: closeDetail(closeInfo, 'Open a new session to continue.'),
      };
    case 'auth_error':
      return {
        kind: 'error',
        message:
          'Terminal session unauthorised - the ticket was missing, expired, already used or issued for another session.',
        detail: closeDetail(closeInfo, 'Sign in again, then open a new session.'),
      };
    case 'connection_lost':
      return {
        kind: 'error',
        message: 'Connection lost - could not reconnect.',
        detail: closeDetail(closeInfo, 'Open a new session to continue.'),
      };
    case 'closed': {
      const detail = closeInfo?.detail ?? 'connection closed';
      return {
        kind: 'error',
        message: `Disconnected - ${detail}.`,
        detail: closeDetail(closeInfo, 'Open a new session to continue.'),
      };
    }
  }
}

/** The closed-state surface: a StateMessage naming why the session ended. */
function ClosedState({ closeInfo }: { closeInfo: MachineCloseInfo | null }): ReactElement {
  const presentation = presentClosed(closeInfo);
  return (
    <StateMessage kind={presentation.kind} message={presentation.message}>
      <p style={CLOSE_DETAIL_STYLE}>{presentation.detail}</p>
    </StateMessage>
  );
}

/* ============================================================================
 * Component
 * ========================================================================== */

/**
 * The interactive terminal for one session. The parent owns session creation
 * (the terminal-session endpoint), the role gate and the "open a new session"
 * control; this component owns the transport, the frames and the four visible
 * states. Shift+Tab leaves the terminal and reaches the previous focusable
 * control, and the hint beneath the surface states that chord.
 */
export function Terminal({
  sessionId,
  wsUrl,
  ticket,
  cols,
  rows,
  idleTimeoutMs = DEFAULT_IDLE_TIMEOUT_MS,
  onClose,
  onExit,
}: TerminalProps): ReactElement {
  const sessionKey = `${sessionId}:${ticket}`;
  const keyboardHintId = useId();
  const [machine, setMachine] = useState<Machine>(() => ({
    key: sessionKey,
    state: 'connecting',
    closeInfo: null,
    droppedFrames: 0,
    reconnectAttempt: 0,
  }));

  const containerRef = useRef<HTMLDivElement | null>(null);
  const sessionRef = useRef<Session | null>(null);
  // The transport reads the state from this ref: setState is asynchronous, so a
  // keystroke arriving in the same tick as `open` must not be dropped and one
  // arriving in the same tick as a close must not be sent.
  const stateRef = useRef<TerminalState>('connecting');

  // Latest props in refs, so a re-render with a fresh inline callback or a new
  // idle timeout never re-opens the socket. The main effect's dependencies stay
  // exactly the three values that identify a session.
  const onCloseRef = useRef(onClose);
  const onExitRef = useRef(onExit);
  const idleTimeoutRef = useRef(idleTimeoutMs);
  // The requested geometry is clamped as it is taken in, so the renderer, the
  // fallback for an unmeasured panel and the first `resize` frame all start
  // inside the window `schemas/terminals.py` accepts.
  const colsRef = useRef(clampTerminalCols(positiveIntegerOr(cols, DEFAULT_TERMINAL_COLS)));
  const rowsRef = useRef(clampTerminalRows(positiveIntegerOr(rows, DEFAULT_TERMINAL_ROWS)));

  useEffect(() => {
    onCloseRef.current = onClose;
    onExitRef.current = onExit;
    idleTimeoutRef.current = idleTimeoutMs;
    colsRef.current = clampTerminalCols(positiveIntegerOr(cols, DEFAULT_TERMINAL_COLS));
    rowsRef.current = clampTerminalRows(positiveIntegerOr(rows, DEFAULT_TERMINAL_ROWS));
  }, [cols, onClose, onExit, idleTimeoutMs, rows]);

  useEffect(() => {
    const key = `${sessionId}:${ticket}`;

    const updateMachine = (session: Session, patch: MachinePatch): void => {
      if (session.disposed) {
        return;
      }
      setMachine((prev) => {
        const base: Machine =
          prev.key === session.key
            ? prev
            : { key: session.key, state: 'connecting', closeInfo: null, droppedFrames: 0, reconnectAttempt: 0 };
        return { ...base, ...patch };
      });
    };

    const setLifecycle = (session: Session, next: TerminalState, patch: MachinePatch = {}): void => {
      session.state = next;
      if (sessionRef.current === session) {
        stateRef.current = next;
      }
      updateMachine(session, { ...patch, state: next });
    };

    const clearIdle = (session: Session): void => {
      if (session.idleTimer !== null) {
        clearTimeout(session.idleTimer);
        session.idleTimer = null;
      }
    };

    const clearReconnect = (session: Session): void => {
      if (session.reconnectTimer !== null) {
        clearTimeout(session.reconnectTimer);
        session.reconnectTimer = null;
      }
    };

    const clearResize = (session: Session): void => {
      if (session.resizeTimer !== null) {
        clearTimeout(session.resizeTimer);
        session.resizeTimer = null;
      }
    };

    const sendFrame = (session: Session, frame: TerminalClientFrame): boolean => {
      const socket = session.socket;
      if (session.disposed || socket === null || socket.readyState !== WebSocket.OPEN) {
        return false;
      }
      try {
        socket.send(JSON.stringify(frame));
        return true;
      } catch {
        // The socket can close between the readyState check and the send.
        return false;
      }
    };

    /**
     * Fits the renderer (when there is one), then reads the dimensions the PTY
     * will be told. A hidden or unmeasured panel yields the requested fallback —
     * never `NaN` on the wire — and the fit result is clamped to the 20-500 by
     * 5-200 window `schemas/terminals.py` accepts: the relay drops a `resize`
     * frame outside that window while the browser records the size as sent, so
     * the PTY would keep its previous size for the rest of the session.
     */
    const measureSize = (session: Session): TerminalSize => {
      if (session.term !== null && session.fitAddon !== null) {
        try {
          session.fitAddon.fit();
        } catch {
          // A hidden or unmeasured container makes fit throw; the guards below
          // fall back to the requested size.
        }
      }
      const termCols = session.term === null ? undefined : session.term.cols;
      const termRows = session.term === null ? undefined : session.term.rows;
      return clampTerminalGeometry(
        isPositiveInteger(termCols) ? termCols : colsRef.current,
        isPositiveInteger(termRows) ? termRows : rowsRef.current,
      );
    };

    const armIdle = (session: Session): void => {
      clearIdle(session);
      if (session.disposed || session.closed || session.state !== 'open') {
        return;
      }
      const timeout = idleTimeoutRef.current;
      if (!Number.isFinite(timeout) || timeout <= 0) {
        return;
      }
      session.idleTimer = setTimeout(() => {
        session.idleTimer = null;
        if (session.disposed || session.closed || session.state !== 'open') {
          return;
        }
        // The watchdog ends the session exactly as the server's 4408 close would.
        sendFrame(session, { type: 'close' } satisfies TerminalClientFrame);
        resolveClosed(session, 'session_expired', { closeCode: WS_CLOSE_SESSION_EXPIRED });
        closeSocket(session);
      }, timeout);
    };

    const applyFlow = (session: Session): void => {
      const command = nextFlowCommand(session.pendingBytes, session.paused);
      if (command === 'pause') {
        if (sendFrame(session, { type: 'pause' } satisfies TerminalClientFrame)) {
          session.paused = true;
          armIdle(session);
        }
        return;
      }
      if (command === 'resume') {
        if (sendFrame(session, { type: 'resume' } satisfies TerminalClientFrame)) {
          session.paused = false;
          armIdle(session);
        }
      }
    };

    const drain = (session: Session, bytes: number): void => {
      if (session.disposed) {
        return;
      }
      session.pendingBytes = Math.max(0, session.pendingBytes - bytes);
      applyFlow(session);
    };

    const trackSequence = (session: Session, seq: number): void => {
      const previous = session.lastSeq;
      if (previous === null || seq <= previous) {
        // The first frame, or a restarted stream whose sequence went backwards:
        // reseed instead of counting a phantom gap.
        session.lastSeq = seq;
        return;
      }
      if (seq > previous + 1) {
        session.droppedFrames += seq - previous - 1;
        updateMachine(session, { droppedFrames: session.droppedFrames });
      }
      session.lastSeq = seq;
    };

    const handleData = (session: Session, data: string, seq: number): void => {
      armIdle(session);
      trackSequence(session, seq);
      const bytes = byteLength(data);
      session.pendingBytes += bytes;
      if (session.term !== null) {
        session.term.write(data, () => {
          drain(session, bytes);
        });
      } else {
        // Byte accounting must not depend on the renderer, so the drain runs on
        // a microtask when there is no terminal to consume the write.
        queueMicrotask(() => {
          drain(session, bytes);
        });
      }
      // Decide the flow command once the bytes are counted, so a burst the
      // renderer has not drained yet still pauses the agent before the browser
      // buffer grows.
      applyFlow(session);
    };

    const notifyClose = (
      session: Session,
      reason: TerminalCloseReason,
      closeCode: number | null,
    ): void => {
      if (session.closeNotified) {
        return;
      }
      session.closeNotified = true;
      onCloseRef.current?.(reason, closeCode);
    };

    const closeSocket = (session: Session): void => {
      const socket = session.socket;
      if (socket === null) {
        return;
      }
      session.socket = null;
      if (socket.readyState === WebSocket.CONNECTING || socket.readyState === WebSocket.OPEN) {
        try {
          socket.close(WS_CLOSE_NORMAL);
        } catch {
          // The socket is already closing or closed.
        }
      }
    };

    const resolveClosed = (
      session: Session,
      reason: TerminalCloseReason,
      extra: { detail?: string; exitCode?: number; closeCode?: number | null } = {},
    ): void => {
      if (session.disposed || session.closed) {
        return;
      }
      session.closed = true;
      clearIdle(session);
      clearReconnect(session);
      clearResize(session);
      const closeInfo: MachineCloseInfo = { reason, ...extra };
      setLifecycle(session, 'closed', { closeInfo });
      logSessionClose(reason, closeInfo.closeCode ?? null);
      notifyClose(session, reason, closeInfo.closeCode ?? null);
    };

    const handleExit = (session: Session, exitCode: number): void => {
      if (session.disposed || session.closed) {
        return;
      }
      session.closed = true;
      clearIdle(session);
      clearReconnect(session);
      clearResize(session);
      // The server closes the socket 1000 after the exit frame (plan 0.7.3).
      setLifecycle(session, 'closed', {
        closeInfo: { reason: 'exit', exitCode, closeCode: WS_CLOSE_NORMAL },
      });
      logSessionClose('exit', WS_CLOSE_NORMAL);
      onExitRef.current?.(exitCode);
      closeSocket(session);
      notifyClose(session, 'exit', WS_CLOSE_NORMAL);
    };

    const handleClosedFrame = (session: Session, reason: string): void => {
      if (session.disposed || session.closed) {
        return;
      }
      // The server names an agent cancellation `agent_restarted` (plan 0.4.5: a
      // host or agent restart is one end state) and closes with code 1001; it
      // gets the host-restart presentation rather than the raw wire word. An
      // idle timeout is the session expiring, and a backend restart is its own
      // end state because the control plane lost every session (plan 0.4.5).
      const mapped: TerminalCloseReason =
        reason === 'agent_restarted' || reason === 'host_restarted'
          ? 'host_restarted'
          : reason === 'session_expired' || reason === 'idle_timeout'
            ? 'session_expired'
            : reason === 'backend_restarted'
              ? 'backend_restarted'
              : 'closed';
      const extra: { detail?: string; closeCode: number } = {
        closeCode: closeCodeForServerReason(reason),
      };
      if (mapped === 'closed') {
        extra.detail = reason === '' ? 'connection closed' : reason;
      }
      resolveClosed(session, mapped, extra);
      closeSocket(session);
    };

    const handleSocketClose = (session: Session, socket: WebSocket, event: CloseEvent): void => {
      if (session.disposed || session.socket !== socket) {
        return;
      }
      session.socket = null;
      if (session.closed) {
        return;
      }
      clearIdle(session);
      switch (event.code) {
        case WS_CLOSE_NORMAL:
          resolveClosed(session, 'closed', { detail: 'connection closed', closeCode: event.code });
          return;
        case WS_CLOSE_GOING_AWAY:
          // The host or agent restarted: only a new session can bring the shell back.
          resolveClosed(session, 'host_restarted', { closeCode: event.code });
          return;
        case WS_CLOSE_SERVICE_RESTART:
          // The control plane restarted and every session was lost (plan 0.4.5):
          // the dashboard stream's service-restart code reaches this socket too.
          resolveClosed(session, 'backend_restarted', { closeCode: event.code });
          return;
        case WS_CLOSE_TICKET_INVALID:
        case WS_CLOSE_TICKET_FOREIGN:
          // The ticket is single-use; retrying an auth failure is a busy loop
          // against a verdict that cannot change.
          resolveClosed(session, 'auth_error', { closeCode: event.code });
          return;
        case WS_CLOSE_SESSION_EXPIRED:
          resolveClosed(session, 'session_expired', { closeCode: event.code });
          return;
        default:
          break;
      }
      // Anything else is a transient drop. A session whose socket completed its
      // handshake has spent the single-use ticket (plan 0.4.5) and no endpoint
      // mints a fresh one for an existing terminal session (plan 0.7.3), so a
      // retry would only present the consumed ticket and be refused 4401: end
      // the session as `connection_lost` and let the parent open a new one.
      // Only a socket that never opened may still hold an unused ticket, and
      // that one is retried with capped exponential backoff while the budget
      // lasts, then given up visibly.
      if (session.ticketSpent) {
        resolveClosed(session, 'connection_lost', { closeCode: event.code });
        return;
      }
      if (session.reconnectAttempt < MAX_RECONNECT_ATTEMPTS) {
        const attemptNumber = session.reconnectAttempt + 1;
        const delay = Math.min(RECONNECT_BASE_MS * 2 ** session.reconnectAttempt, RECONNECT_MAX_MS);
        session.reconnectAttempt = attemptNumber;
        setLifecycle(session, 'reconnecting', { reconnectAttempt: attemptNumber });
        clearReconnect(session);
        session.reconnectTimer = setTimeout(() => {
          session.reconnectTimer = null;
          if (session.disposed || session.closed) {
            return;
          }
          openSocket(session);
        }, delay);
        return;
      }
      resolveClosed(session, 'connection_lost', { closeCode: event.code });
    };

    const openSocket = (session: Session): void => {
      if (session.disposed || session.closed) {
        return;
      }
      // The address comes only from wsUrl(): its scheme, host and API prefix
      // are the client's, and the single-use ticket is the only credential on
      // the socket (plan 0.4.5). A reconnect reuses the same address and ticket
      // only while the ticket is unspent — a socket that never opened — because
      // the server consumes it on the first completed handshake and no endpoint
      // mints another for this session (plan 0.7.3); a refusal still answers
      // 4401, which the close handler resolves to `auth_error`.
      let socket: WebSocket;
      try {
        socket = new WebSocket(buildSocketUrl(wsUrl, ticket));
      } catch {
        // A browser rejects a malformed socket address synchronously. Retrying
        // the same address cannot succeed, so the session resolves to closed on
        // the next task rather than throwing out of the effect.
        queueMicrotask(() => {
          // The browser refused the address, so no close code ever existed.
          resolveClosed(session, 'closed', { detail: 'could not open connection', closeCode: null });
        });
        return;
      }
      session.socket = socket;

      socket.onopen = () => {
        if (session.disposed || session.socket !== socket) {
          return;
        }
        // A completed handshake is the server having consumed the single-use
        // ticket bound to this session: any later drop has nothing valid left
        // to reconnect with.
        session.ticketSpent = true;
        session.reconnectAttempt = 0;
        // A new socket is a new stream: the agent's per-stream flow state starts
        // unpaused and the PTY starts unsized.
        session.paused = false;
        session.pendingBytes = 0;
        session.lastSentSize = null;
        setLifecycle(session, 'open', { reconnectAttempt: 0 });
        const size = measureSize(session);
        session.lastSentSize = size;
        // Sizing is the first frame on the stream: the shell must know its
        // dimensions before any output or input travels on it.
        sendFrame(session, { type: 'resize', cols: size.cols, rows: size.rows } satisfies TerminalClientFrame);
        armIdle(session);
        if (session.term !== null) {
          try {
            session.term.focus();
          } catch {
            // A renderer that cannot take focus leaves the terminal inert but connected.
          }
        }
      };

      socket.onmessage = (event: MessageEvent<unknown>) => {
        if (session.disposed || session.socket !== socket) {
          return;
        }
        const frame = parseServerFrame(event.data);
        if (frame === null) {
          return;
        }
        switch (frame.type) {
          case 'data':
            if (!session.closed) {
              handleData(session, frame.data, frame.seq);
            }
            break;
          case 'exit':
            handleExit(session, frame.exit_code);
            break;
          case 'closed':
            handleClosedFrame(session, frame.reason);
            break;
        }
      };

      socket.onclose = (event: CloseEvent) => {
        handleSocketClose(session, socket, event);
      };

      socket.onerror = () => {
        // A browser always follows an error with a close event, and the close
        // handler owns the state transition and the reconnect decision.
      };
    };

    const teardownSession = (session: Session): void => {
      if (session.disposed) {
        return;
      }
      session.disposed = true;
      if (session.teardownTimer !== null) {
        clearTimeout(session.teardownTimer);
        session.teardownTimer = null;
      }
      clearIdle(session);
      clearReconnect(session);
      clearResize(session);
      if (session.resizeObserver !== null) {
        session.resizeObserver.disconnect();
        session.resizeObserver = null;
      }
      const socket = session.socket;
      session.socket = null;
      if (socket !== null) {
        if (socket.readyState === WebSocket.OPEN) {
          // Ask the agent to SIGHUP the PTY before the transport goes away.
          try {
            socket.send(JSON.stringify({ type: 'close' } satisfies TerminalClientFrame));
          } catch {
            // The socket closed between the readyState check and the send.
          }
        }
        // Null every handler before closing so no listener outlives the panel.
        socket.onopen = null;
        socket.onmessage = null;
        socket.onclose = null;
        socket.onerror = null;
        if (socket.readyState === WebSocket.CONNECTING || socket.readyState === WebSocket.OPEN) {
          try {
            socket.close(WS_CLOSE_NORMAL);
          } catch {
            // Already closed.
          }
        }
      }
      if (session.dataDisposable !== null) {
        session.dataDisposable.dispose();
        session.dataDisposable = null;
      }
      if (session.fitAddon !== null) {
        try {
          session.fitAddon.dispose();
        } catch {
          // A disposed terminal takes its addons with it.
        }
        session.fitAddon = null;
      }
      if (session.term !== null) {
        try {
          session.term.dispose();
        } catch {
          // Disposing an already disposed terminal is harmless.
        }
        session.term = null;
      }
      if (sessionRef.current === session) {
        sessionRef.current = null;
      }
    };

    const scheduleTeardown = (session: Session): void => {
      if (session.disposed) {
        return;
      }
      if (session.teardownTimer !== null) {
        clearTimeout(session.teardownTimer);
      }
      session.teardownTimer = setTimeout(() => {
        session.teardownTimer = null;
        teardownSession(session);
      }, TEARDOWN_DEFER_MS);
    };

    const createSession = (sessionKeyValue: string): Session => {
      const session: Session = {
        key: sessionKeyValue,
        disposed: false,
        closed: false,
        closeNotified: false,
        ticketSpent: false,
        state: 'connecting',
        term: null,
        fitAddon: null,
        dataDisposable: null,
        resizeObserver: null,
        socket: null,
        paused: false,
        pendingBytes: 0,
        lastSeq: null,
        droppedFrames: 0,
        lastSentSize: null,
        reconnectAttempt: 0,
        resizeTimer: null,
        idleTimer: null,
        reconnectTimer: null,
        teardownTimer: null,
      };

      stateRef.current = 'connecting';
      const container = containerRef.current;

      if (container !== null) {
        const mounted = mountRenderer(container, colsRef.current, rowsRef.current);
        if (mounted !== null) {
          session.term = mounted.term;
          session.fitAddon = mounted.fitAddon;
        }
      }

      if (session.term !== null) {
        // The terminal's own hidden textarea is the keyboard surface, so the
        // keyboard path comes from xterm; this subscription only relays text
        // into the `input` frame and gates it on the open state.
        session.dataDisposable = session.term.onData((data: string) => {
          if (session.disposed || !canAcceptInput(stateRef.current)) {
            return;
          }
          if (sendFrame(session, { type: 'input', data } satisfies TerminalClientFrame)) {
            armIdle(session);
          }
        });
      }

      if (container !== null && typeof ResizeObserver !== 'undefined') {
        const observer = new ResizeObserver(() => {
          if (session.disposed) {
            return;
          }
          clearResize(session);
          session.resizeTimer = setTimeout(() => {
            session.resizeTimer = null;
            if (session.disposed) {
              return;
            }
            if (session.closed) {
              // A closed session still re-fits its renderer: the close message
              // takes part of the panel, and an unfitted terminal would clip its
              // last rows. Nothing is sent, because the stream is over.
              measureSize(session);
              return;
            }
            const socket = session.socket;
            if (socket === null || socket.readyState !== WebSocket.OPEN) {
              return;
            }
            const size = measureSize(session);
            const last = session.lastSentSize;
            if (last !== null && last.cols === size.cols && last.rows === size.rows) {
              return;
            }
            session.lastSentSize = size;
            if (
              sendFrame(
                session,
                { type: 'resize', cols: size.cols, rows: size.rows } satisfies TerminalClientFrame,
              )
            ) {
              armIdle(session);
            }
          }, RESIZE_DEBOUNCE_MS);
        });
        observer.observe(container);
        session.resizeObserver = observer;
      }

      openSocket(session);
      return session;
    };

    const existing = sessionRef.current;

    if (existing !== null && existing.key === key && !existing.disposed) {
      // Adopt the session whose deferred teardown has not run yet. React 19
      // StrictMode invokes this effect twice in development (setup, cleanup,
      // setup): the cleanup only scheduled teardown for a later task, so the
      // second setup finds the same session still alive and keeps it, instead
      // of opening a second socket and burning the single-use ticket.
      if (existing.teardownTimer !== null) {
        clearTimeout(existing.teardownTimer);
        existing.teardownTimer = null;
      }
      return () => {
        scheduleTeardown(existing);
      };
    }

    if (existing !== null) {
      // A different session is live because the props changed: tear it down now
      // so its socket and terminal are gone before the new one opens.
      teardownSession(existing);
    }

    const session = createSession(key);
    sessionRef.current = session;

    return () => {
      scheduleTeardown(session);
    };
  }, [sessionId, ticket, wsUrl]);

  // The machine is keyed by session, so a render with new props shows the new
  // session's initial state before its effect has run — no state reset needed.
  const isCurrent = machine.key === sessionKey;
  const state: TerminalState = isCurrent ? machine.state : 'connecting';
  const closeInfo: MachineCloseInfo | null = isCurrent ? machine.closeInfo : null;
  const droppedFrames = isCurrent ? machine.droppedFrames : 0;
  const reconnectAttempt = isCurrent ? machine.reconnectAttempt : 0;

  return (
    <div style={ROOT_STYLE}>
      {state === 'closed' ? (
        <ClosedState closeInfo={closeInfo} />
      ) : (
        <div role="status" aria-live="polite" style={BANNER_STYLE}>
          <span aria-hidden="true" style={statusDotStyle(state)} />
          <span>{bannerText(state, droppedFrames, reconnectAttempt)}</span>
        </div>
      )}
      <div
        ref={containerRef}
        role="group"
        aria-label="Interactive terminal"
        aria-describedby={keyboardHintId}
        data-session-state={state}
        data-accepting-input={canAcceptInput(state) ? 'true' : 'false'}
        style={SURFACE_STYLE}
      />
      <p id={keyboardHintId} style={KEYBOARD_HINT_STYLE}>
        Tab is sent to the shell. Shift+Tab moves focus out of the terminal.
      </p>
    </div>
  );
}

export default Terminal;
