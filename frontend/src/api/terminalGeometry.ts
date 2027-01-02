/**
 * The browser's half of the terminal geometry contract (`api/types.ts`
 * `TerminalSessionRequest` and `TerminalClientFrame`).
 *
 * `backend/app/schemas/terminals.py` bounds the PTY's geometry to 20-500
 * columns and 5-200 rows on both payloads that carry it: the
 * `POST /hosts/{id}/terminal/sessions` body, which answers 422 outside the
 * range before any socket exists, and every `resize` frame on
 * `WS /api/v1/terminals/{session_id}`, which `routes_terminals._pump_browser`
 * rejects, logs at debug and drops. A dropped resize leaves the PTY at its old
 * size while the browser has already recorded the rejected size as sent and
 * never repeats it, so the renderer and the PTY disagree for the rest of the
 * session. Clamping here, at the one place the client produces geometry, keeps
 * every value that leaves the browser inside the range the server accepts.
 */

/** Server bounds on a PTY's columns (`TerminalSessionRequest`/`TerminalClientFrame` `cols`). */
export const MIN_TERMINAL_COLS = 20;
export const MAX_TERMINAL_COLS = 500;

/** Server bounds on a PTY's rows (`TerminalSessionRequest`/`TerminalClientFrame` `rows`). */
export const MIN_TERMINAL_ROWS = 5;
export const MAX_TERMINAL_ROWS = 200;

/** The geometry a terminal uses before its panel has been measured (the VT default). */
export const DEFAULT_TERMINAL_COLS = 80;
export const DEFAULT_TERMINAL_ROWS = 24;

/** A PTY geometry as it goes on the wire. */
export interface TerminalGeometry {
  cols: number;
  rows: number;
}

/**
 * One dimension inside its server range. A non-finite value (`NaN` from an
 * unmeasured panel, `Infinity`) cannot name a PTY size at all, so it becomes
 * the documented default rather than `NaN` on the wire; anything else is
 * truncated toward zero and clamped to the range.
 */
function boundedDimension(value: number, fallback: number, min: number, max: number): number {
  if (!Number.isFinite(value)) {
    return fallback;
  }
  return Math.min(max, Math.max(min, Math.trunc(value)));
}

/** `cols` clamped to 20-500; a non-finite value becomes {@link DEFAULT_TERMINAL_COLS}. */
export function clampTerminalCols(cols: number): number {
  return boundedDimension(cols, DEFAULT_TERMINAL_COLS, MIN_TERMINAL_COLS, MAX_TERMINAL_COLS);
}

/** `rows` clamped to 5-200; a non-finite value becomes {@link DEFAULT_TERMINAL_ROWS}. */
export function clampTerminalRows(rows: number): number {
  return boundedDimension(rows, DEFAULT_TERMINAL_ROWS, MIN_TERMINAL_ROWS, MAX_TERMINAL_ROWS);
}

/** Both dimensions clamped, for a session-creation body or a `resize` frame. */
export function clampTerminalGeometry(cols: number, rows: number): TerminalGeometry {
  return { cols: clampTerminalCols(cols), rows: clampTerminalRows(rows) };
}
