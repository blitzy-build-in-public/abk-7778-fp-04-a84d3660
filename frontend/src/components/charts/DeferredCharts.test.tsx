/**
 * Behavioural tests for the deferred chart wrappers (plans 0.6.2, 0.6.5, 0.14.2).
 *
 * `DeferredCharts` keeps Recharts off the fleet route's critical path: the real
 * `FleetBar` and `Sparkline` load through a dynamic import and mount only once
 * the browser is idle, with a placeholder of the component's own footprint in
 * the meantime. The cases below pin that contract:
 *
 * - Before the browser reports idle, the placeholder is what renders: a
 *   `FleetBar` reserves the chart's height around the loading `StateMessage`,
 *   a `Sparkline` reserves its box silently, and no chart is in the tree.
 * - Once the idle callback runs, the wrapped components render with the
 *   caller's props and their own accessible surfaces — `FleetBar`'s
 *   `<figure role="img">` with its comparison name, `Sparkline`'s named image.
 * - Where `requestIdleCallback` does not exist (jsdom, older engines) the
 *   zero-delay timer fallback mounts the chart as soon as timers advance.
 * - Unmounting before the idle callback fires cancels the request and mounts
 *   nothing, so a chart cannot land in a row that has already gone.
 *
 * Time is the fake clock and the idle signal is a stub each case drives, so no
 * case depends on the wall clock or on another case's globals (plan 0.14.2).
 */
import { act, screen } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import type { SeriesPoint } from '../../api/types';
import { renderWithProviders } from '../../test/render';
import { spacePx } from '../../theme';
import { FleetBar, Sparkline } from './DeferredCharts';
import type { FleetBarRow, FleetBarSpec } from './FleetBar';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** Two hosts the fleet overview would chart side by side. */
const TWO_ROWS: FleetBarRow[] = [
  { label: 'web-01', cpu: 42 },
  { label: 'web-02', cpu: 71 },
];

/** One bar keyed `cpu`, the shape the top-consumer panels pass. */
const CPU_BAR: FleetBarSpec = { key: 'cpu', label: 'CPU %' };

/**
 * The accessible name `FleetBar` gives the chart above, spelled out in its own
 * format — `bar chart: <bar labels> (<unit>) across <N> rows` — from the inputs
 * this file passes rather than read back from the component.
 */
const FLEET_BAR_NAME = `bar chart: ${CPU_BAR.label ?? CPU_BAR.key} (%) across ${String(TWO_ROWS.length)} rows`;

/** A usable CPU trend: three samples, which is what `Sparkline` needs to draw a line. */
const CPU_TREND: SeriesPoint[] = [
  ['2026-05-04T10:00:00.000Z', 21.5],
  ['2026-05-04T10:00:30.000Z', 34.25],
  ['2026-05-04T10:01:00.000Z', 28],
];

/** Accessible name the sparkline carries in a host row. */
const SPARKLINE_LABEL = 'CPU last hour for web-01';

/** Height the `FleetBar` placeholder reserves when the caller names none. */
const DEFAULT_BAR_HEIGHT = spacePx[7] * 5;

/* ============================================================================
 * Idle scheduler double
 * ========================================================================== */

/**
 * A controlled `requestIdleCallback` / `cancelIdleCallback` pair: the cases
 * decide when the browser goes idle, and can see what the hook requested and
 * what it cancelled. Both globals go in through `vi.stubGlobal`, so vitest's
 * `unstubGlobals` puts the host's own (absent) ones back after each case.
 */
interface IdleScheduler {
  /** Options each request carried, in request order. */
  readonly options: (IdleRequestOptions | undefined)[];
  /** Handles `cancelIdleCallback` was called with, in call order. */
  readonly cancelled: number[];
  /** Handles whose callback has not run yet. */
  readonly waiting: number[];
  /** Runs every waiting callback, as an idle period would. */
  goIdle(): Promise<void>;
  /** Runs one recorded callback, whether or not the hook cancelled it. */
  fire(handle: number): Promise<void>;
}

function installIdleScheduler(): IdleScheduler {
  const options: (IdleRequestOptions | undefined)[] = [];
  const cancelled: number[] = [];
  const callbacks = new Map<number, IdleRequestCallback>();
  let nextHandle = 1;

  vi.stubGlobal(
    'requestIdleCallback',
    (callback: IdleRequestCallback, requestOptions?: IdleRequestOptions): number => {
      const handle = nextHandle;
      nextHandle += 1;
      callbacks.set(handle, callback);
      options.push(requestOptions);
      return handle;
    },
  );
  vi.stubGlobal('cancelIdleCallback', (handle: number): void => {
    cancelled.push(handle);
  });

  const run = async (handle: number): Promise<void> => {
    const callback = callbacks.get(handle);
    if (callback === undefined) {
      throw new Error(`no idle callback was requested for handle ${String(handle)}`);
    }
    callbacks.delete(handle);
    await act(async () => {
      callback({ didTimeout: false, timeRemaining: () => 0 });
      // The chunk the callback mounts resolves behind a dynamic import, so the
      // microtask queue is drained without moving the clock.
      await vi.advanceTimersByTimeAsync(0);
    });
  };

  return {
    options,
    cancelled,
    get waiting(): number[] {
      return [...callbacks.keys()];
    },
    async goIdle(): Promise<void> {
      for (const handle of [...callbacks.keys()]) {
        await run(handle);
      }
    },
    fire: run,
  };
}

/* ============================================================================
 * Clock helpers
 * ========================================================================== */

/** Let React commit and pending microtasks settle without firing any timer. */
async function flushMicrotasks(): Promise<void> {
  await act(async () => {
    await Promise.resolve();
  });
}

/**
 * Poll `assert` across clock advances until it stops throwing: the chunk behind
 * the lazy import arrives asynchronously, so a case waits for the state it
 * describes rather than for a duration. Each pass advances the faked clock by a
 * millisecond, because a zero-length advance never yields the real event-loop
 * turn a pending dynamic import resolves on. The assertion's own failure is
 * re-thrown once the passes run out.
 */
async function waitUntil(assert: () => void, passes = 200): Promise<void> {
  for (let pass = 0; ; pass += 1) {
    try {
      assert();
      return;
    } catch (error) {
      if (pass >= passes) {
        throw error instanceof Error ? error : new Error(String(error));
      }
    }
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1);
    });
  }
}

beforeEach(() => {
  // Plan 0.14.2: no wall clock. The prepared idle callbacks are driven by the
  // cases themselves and the timer path only fires when a case advances it.
  vi.useFakeTimers();
});

afterEach(() => {
  vi.useRealTimers();
});

/* ============================================================================
 * Placeholders
 * ========================================================================== */

/** One FleetBar placeholder case: the height a caller passes and the box it reserves. */
const FLEET_BAR_PLACEHOLDER_CASES: readonly {
  readonly name: string;
  readonly height: number | undefined;
  readonly reserved: number;
}[] = [
  { name: 'the component default', height: undefined, reserved: DEFAULT_BAR_HEIGHT },
  { name: 'the height the caller named', height: 180, reserved: 180 },
  { name: 'a height that cannot be drawn', height: 0, reserved: DEFAULT_BAR_HEIGHT },
];

describe('DeferredCharts placeholders', () => {
  it.each(FLEET_BAR_PLACEHOLDER_CASES)(
    'holds the FleetBar loading state for $name until the browser goes idle',
    async ({ height, reserved }) => {
      const scheduler = installIdleScheduler();
      const { container } = renderWithProviders(
        <FleetBar data={TWO_ROWS} bars={[CPU_BAR]} unit="%" height={height} />,
      );
      await flushMicrotasks();

      // The request is outstanding and carries a timeout, so a screen that never
      // goes properly idle still gets its chart.
      expect(scheduler.waiting).toHaveLength(1);
      expect(scheduler.options[0]?.timeout).toBeGreaterThan(0);

      // The placeholder stands in: FleetBar's own loading state inside a box of
      // the chart's height, and no chart anywhere in the tree.
      const status = screen.getByRole('status');
      expect(status).toHaveAttribute('aria-busy', 'true');
      expect(status).toHaveTextContent('Loading…');
      expect(status.parentElement?.style.minBlockSize).toBe(`${String(reserved)}px`);
      expect(container.querySelector('figure')).toBeNull();
      expect(screen.queryByRole('img')).toBeNull();
      expect(scheduler.cancelled).toHaveLength(0);
    },
  );

  /** One Sparkline placeholder case: the box the caller asked for. */
  const SPARKLINE_PLACEHOLDER_CASES: readonly {
    readonly name: string;
    readonly width: number | string | undefined;
    readonly height: number | undefined;
    readonly inlineSize: string;
    readonly blockSize: string;
  }[] = [
    {
      name: 'the component defaults',
      width: undefined,
      height: undefined,
      inlineSize: '100%',
      blockSize: `${String(spacePx[5])}px`,
    },
    {
      name: 'the box the caller asked for',
      width: 120,
      height: 32,
      inlineSize: '120px',
      blockSize: '32px',
    },
  ];

  it.each(SPARKLINE_PLACEHOLDER_CASES)(
    'reserves the Sparkline box silently for $name',
    async ({ width, height, inlineSize, blockSize }) => {
      installIdleScheduler();
      const { container } = renderWithProviders(
        <Sparkline data={CPU_TREND} label={SPARKLINE_LABEL} width={width} height={height} />,
      );
      await flushMicrotasks();

      // An empty, hidden box of the row's size: nothing claims a trend before the
      // chart can draw one, and the row keeps its height.
      const box = container.firstElementChild;
      if (!(box instanceof HTMLElement)) {
        throw new Error('the Sparkline placeholder was never rendered');
      }
      expect(box.getAttribute('aria-hidden')).toBe('true');
      expect(box.textContent).toBe('');
      expect(box.style.inlineSize).toBe(inlineSize);
      expect(box.style.blockSize).toBe(blockSize);
      expect(screen.queryByRole('img')).toBeNull();
    },
  );
});

/* ============================================================================
 * Mounting
 * ========================================================================== */

describe('DeferredCharts mounting', () => {
  it('mounts the real FleetBar and Sparkline once the browser goes idle', async () => {
    const scheduler = installIdleScheduler();
    renderWithProviders(
      <>
        <FleetBar data={TWO_ROWS} bars={[CPU_BAR]} unit="%" />
        <Sparkline data={CPU_TREND} label={SPARKLINE_LABEL} />
      </>,
    );
    await flushMicrotasks();

    // One idle request per wrapper, and neither chart is in the tree yet.
    expect(scheduler.waiting).toHaveLength(2);
    expect(screen.queryByRole('img')).toBeNull();

    await scheduler.goIdle();

    await waitUntil(() => {
      const chart = screen.getByRole('img', { name: FLEET_BAR_NAME });
      expect(chart.tagName).toBe('FIGURE');
      expect(chart).toHaveAccessibleName(FLEET_BAR_NAME);
      expect(screen.getByRole('img', { name: SPARKLINE_LABEL })).toBeInTheDocument();
    });
  });

  it('mounts the chart from the zero-delay timer where requestIdleCallback is absent', async () => {
    // jsdom ships no requestIdleCallback, so this is the fallback every render
    // without the API takes.
    expect(typeof globalThis.requestIdleCallback).toBe('undefined');
    renderWithProviders(<FleetBar data={TWO_ROWS} bars={[CPU_BAR]} unit="%" />);
    await flushMicrotasks();

    // Before the timer fires the placeholder is all there is.
    expect(screen.getByRole('status')).toHaveAttribute('aria-busy', 'true');
    expect(screen.queryByRole('img')).toBeNull();

    await act(async () => {
      await vi.advanceTimersByTimeAsync(0);
    });

    await waitUntil(() => {
      expect(screen.getByRole('img', { name: FLEET_BAR_NAME }).tagName).toBe('FIGURE');
    });
  });

  it('cancels the idle request on unmount and mounts nothing when it fires anyway', async () => {
    const scheduler = installIdleScheduler();
    const { container, unmount } = renderWithProviders(
      <FleetBar data={TWO_ROWS} bars={[CPU_BAR]} unit="%" />,
    );
    await flushMicrotasks();
    const [handle] = scheduler.waiting;
    if (handle === undefined) {
      throw new Error('the idle request was never made');
    }

    unmount();
    expect(scheduler.cancelled).toEqual([handle]);

    // A scheduler that ran the callback it was told to cancel still lands on a
    // tree that is gone: no throw, and nothing mounts.
    await scheduler.fire(handle);
    expect(container).toBeEmptyDOMElement();
    expect(screen.queryByRole('img')).toBeNull();
  });
});
