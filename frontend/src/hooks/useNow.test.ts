/**
 * Unit tests for the dashboard's shared display clock
 * (`frontend/src/hooks/useNow.ts`; AAP 0.7.5 live report ages, 0.4.5 the push
 * and poll cadences the tick must not change, 0.14.2 a pinned clock).
 *
 * The fleet table's age label, the alert queue's AGE column and the host
 * header's report age all read this one hook, so what is pinned here is the
 * tick itself: it starts at the instant of mount, redraws once a second
 * (`NOW_TICK_MS`, the resolution the age labels are worded in) rather than
 * every 15 s, holds its value between ticks, and leaves no interval running
 * once the screen that called it unmounts.
 *
 * Determinism (AAP 0.14.2): the clock is pinned in `beforeEach` and driven by
 * fake timers, so no case waits on the wall clock.
 */
import { act, renderHook } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { NOW_TICK_MS, useNow } from './useNow';

/** The fixed instant every case measures from: the report timestamp of AAP 0.4.2. */
const NOW = Date.parse('2026-05-04T10:15:30.000Z');

beforeEach(() => {
  vi.useFakeTimers();
  vi.setSystemTime(NOW);
});

afterEach(() => {
  vi.useRealTimers();
});

describe('useNow', () => {
  it('starts at the instant of mount and redraws once a second', () => {
    expect(NOW_TICK_MS).toBe(1_000);

    const { result } = renderHook(() => useNow());

    expect(result.current).toBe(NOW);

    // Half a tick in, the age has not been redrawn yet.
    act(() => {
      vi.advanceTimersByTime(500);
    });
    expect(result.current).toBe(NOW);

    // The tick landing at one second reads the clock again.
    act(() => {
      vi.advanceTimersByTime(500);
    });
    expect(result.current).toBe(NOW + 1_000);

    // And it keeps ticking: one more second, one more reading.
    act(() => {
      vi.advanceTimersByTime(1_000);
    });
    expect(result.current).toBe(NOW + 2_000);
  });

  it('leaves no interval running once the caller unmounts', () => {
    const { unmount } = renderHook(() => useNow());

    expect(vi.getTimerCount()).toBe(1);

    unmount();

    expect(vi.getTimerCount()).toBe(0);
  });
});
