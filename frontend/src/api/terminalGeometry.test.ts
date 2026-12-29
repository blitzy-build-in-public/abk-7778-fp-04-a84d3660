/**
 * Contract tests for the browser's terminal geometry clamp
 * (`frontend/src/api/terminalGeometry.ts`).
 *
 * `backend/app/schemas/terminals.py` bounds both the `POST
 * /hosts/{id}/terminal/sessions` body and every `resize` frame on
 * `WS /api/v1/terminals/{session_id}` to 20-500 columns and 5-200 rows. A body
 * outside that range is refused with 422, and a `resize` frame outside it is
 * dropped by `routes_terminals._pump_browser` while the browser records the
 * size as sent and never repeats it, so the clamp is what keeps a fitted panel
 * and the PTY able to agree. These cases pin the two bounds, the pass-through
 * of an already-valid size, and the default a non-finite measurement falls to.
 */
import { describe, expect, it } from 'vitest';

import {
  clampTerminalCols,
  clampTerminalGeometry,
  clampTerminalRows,
  DEFAULT_TERMINAL_COLS,
  DEFAULT_TERMINAL_ROWS,
  MAX_TERMINAL_COLS,
  MAX_TERMINAL_ROWS,
  MIN_TERMINAL_COLS,
  MIN_TERMINAL_ROWS,
} from './terminalGeometry';

describe('terminal geometry clamp', () => {
  it('mirrors the server bounds', () => {
    expect(MIN_TERMINAL_COLS).toBe(20);
    expect(MAX_TERMINAL_COLS).toBe(500);
    expect(MIN_TERMINAL_ROWS).toBe(5);
    expect(MAX_TERMINAL_ROWS).toBe(200);
  });

  it.each([
    { cols: 1000, rows: 900, expected: { cols: 500, rows: 200 } },
    { cols: 501, rows: 201, expected: { cols: 500, rows: 200 } },
    { cols: 2, rows: 1, expected: { cols: 20, rows: 5 } },
    { cols: 20, rows: 5, expected: { cols: 20, rows: 5 } },
    { cols: 120, rows: 40, expected: { cols: 120, rows: 40 } },
    { cols: 500, rows: 200, expected: { cols: 500, rows: 200 } },
    { cols: 20.9, rows: 5.9, expected: { cols: 20, rows: 5 } },
    { cols: Number.NaN, rows: Number.POSITIVE_INFINITY, expected: { cols: 80, rows: 24 } },
  ])('clamps $cols x $rows to $expected.cols x $expected.rows', ({ cols, rows, expected }) => {
    expect(clampTerminalGeometry(cols, rows)).toEqual(expected);
  });

  it('clamps each axis on its own, so one valid dimension passes through unchanged', () => {
    expect(clampTerminalCols(120)).toBe(120);
    expect(clampTerminalCols(1000)).toBe(500);
    expect(clampTerminalRows(40)).toBe(40);
    expect(clampTerminalRows(1000)).toBe(200);
  });

  it('falls back to the documented default rather than sending a non-finite size', () => {
    expect(clampTerminalCols(Number.NaN)).toBe(DEFAULT_TERMINAL_COLS);
    expect(clampTerminalRows(Number.NaN)).toBe(DEFAULT_TERMINAL_ROWS);
  });
});
