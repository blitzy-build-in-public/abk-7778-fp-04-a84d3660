/**
 * The dashboard's shared display clock: the browser's `Date.now()`, redrawn
 * once a second for every age label that counts in place (plan 0.7.5).
 *
 * Three rules shape this module:
 *
 * - It is a display tick, not a poll. The hook starts no request and changes no
 *   data path: rows still arrive from each screen's own query and its pushed
 *   invalidations (plan 0.4.5), and the tick only redraws the text between
 *   those reads.
 * - One second is the tick the host header's age label already keeps
 *   (`HostHeader`, `AGE_TICK_MS`), so the fleet table, the alert queue and the
 *   host header state the same age for the same host at the same moment rather
 *   than quantising to each screen's cadence.
 * - The initial value is read once through `useState`'s initialiser, so a
 *   re-render never re-reads the clock and an age never jumps between renders
 *   of the same tick.
 */
import { useEffect, useState } from 'react';

/**
 * How often the display clock redraws: once a second, the resolution the age
 * labels are worded in (`12s ago`, `4m 12s ago`).
 */
export const NOW_TICK_MS = 1_000;

/**
 * The browser's clock, redrawn every `intervalMs` (`NOW_TICK_MS` by default).
 *
 * A display tick, not server state: it exists so an age label keeps counting
 * between two reports and a host becomes visibly stale without a refetch. The
 * interval is re-armed when `intervalMs` changes and cleared on unmount, so a
 * screen that unmounts leaves no timer behind (plan 0.4.5, plan 0.14.2).
 */
export function useNow(intervalMs: number = NOW_TICK_MS): number {
  const [now, setNow] = useState<number>(() => Date.now());

  useEffect(() => {
    const handle = setInterval(() => {
      setNow(Date.now());
    }, intervalMs);
    return () => {
      clearInterval(handle);
    };
  }, [intervalMs]);

  return now;
}
