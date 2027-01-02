/**
 * Behavioural tests for `useTableDensity.ts` — the container-width tier the
 * Settings tables pick their columns from.
 *
 * Two seams are pinned here:
 *
 * 1. The pure tier function takes its two boundaries from the spacing scale
 *    (496 px and 1024 px) and answers `narrow` below the first, `medium` at and
 *    above it, and `wide` at and above the second — checked either side of both
 *    thresholds, and the medium floor checked against the region a 768 px
 *    viewport gives the card with or without a classic scrollbar.
 * 2. The hook follows its element with a ResizeObserver, reports the tier from
 *    the observer's content width, reads the element's width once on attach so
 *    the first paint is not the wide layout, re-renders only when the tier
 *    actually changes, disconnects on unmount, and falls back to `clientWidth`
 *    where no ResizeObserver exists.
 *
 * The harness (`src/test/setup.ts`) installs a stub observer reporting 1024 px,
 * which is `wide`, so the existing component tests keep seeing the full column
 * set. Each case that needs another width replaces the global locally and
 * restores it afterwards.
 */
import type { ReactElement } from 'react';

import { act, render, screen } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { spacePx } from '../../theme';
import {
  MEDIUM_MIN_INLINE_SIZE,
  WIDE_MIN_INLINE_SIZE,
  tableDensity,
  useTableDensity,
} from './useTableDensity';

/** The width the harness stub reports: the wide tier. */
const HARNESS_WIDTH = 1024;

/** Reports the tier the hook returns, so a test can read it off the DOM. */
function DensityProbe(): ReactElement {
  const { ref, density } = useTableDensity<HTMLDivElement>();
  return <div ref={ref}>{density}</div>;
}

/** A ResizeObserver the test drives: `emit` delivers a content width on demand. */
interface ControllableObserver {
  readonly callback: ResizeObserverCallback;
  readonly targets: Element[];
  disconnected: boolean;
}

/** Installs a controllable observer and returns the instances plus the emitter. */
function installControllableObserver(): {
  emit: (width: number) => void;
  instances: ControllableObserver[];
} {
  const instances: ControllableObserver[] = [];
  class ControllableResizeObserver implements ResizeObserver {
    private readonly record: ControllableObserver;

    constructor(callback: ResizeObserverCallback) {
      this.record = { callback, targets: [], disconnected: false };
      instances.push(this.record);
    }

    observe(target: Element): void {
      this.record.targets.push(target);
    }

    unobserve(): void {
      // The hook observes one element for its whole life; nothing to release.
    }

    disconnect(): void {
      this.record.disconnected = true;
    }
  }
  globalThis.ResizeObserver = ControllableResizeObserver;
  const emit = (width: number): void => {
    for (const record of instances) {
      if (record.disconnected || record.targets.length === 0) {
        continue;
      }
      const entries = record.targets.map(
        (target) =>
          ({
            target,
            contentRect: {
              width,
              height: 512,
              top: 0,
              left: 0,
              bottom: 512,
              right: width,
              x: 0,
              y: 0,
              toJSON: () => ({}),
            },
          }) as unknown as ResizeObserverEntry,
      );
      record.callback(entries, {} as ResizeObserver);
    }
  };
  return { emit, instances };
}

/** The observer the harness installed before this module loaded. */
const harnessObserver = globalThis.ResizeObserver;

afterEach(() => {
  globalThis.ResizeObserver = harnessObserver;
  vi.unstubAllGlobals();
});

describe('tableDensity — the pure tier function', () => {
  it('composes both thresholds from the spacing scale (plan 0.6.5)', () => {
    expect(MEDIUM_MIN_INLINE_SIZE).toBe(spacePx[8] * 8 - spacePx[4]);
    expect(WIDE_MIN_INLINE_SIZE).toBe(spacePx[8] * 16);
    expect(MEDIUM_MIN_INLINE_SIZE).toBe(496);
    expect(WIDE_MIN_INLINE_SIZE).toBe(1024);
  });

  it.each([
    [0, 'narrow'],
    [279, 'narrow'],
    [448, 'narrow'],
    [495, 'narrow'],
    [496, 'medium'],
    [497, 'medium'],
    [520, 'medium'],
    [895, 'medium'],
    [896, 'medium'],
    [1023, 'medium'],
    [1024, 'wide'],
    [1032, 'wide'],
    [1488, 'wide'],
  ])('reads %i px as the %s tier', (inlineSize, expected) => {
    expect(tableDensity(inlineSize)).toBe(expected);
  });

  it('keeps a 768 px viewport in the medium tier with room to spare', () => {
    // A 768 px viewport gives the card's table region 520 px; a browser that
    // reserves 15 px for a classic vertical scrollbar leaves it 505 px. The
    // medium floor sits below both, so the tablet layout does not fall to the
    // stacked narrow tier over a scrollbar.
    expect(tableDensity(520)).toBe('medium');
    expect(tableDensity(520 - 15)).toBe('medium');
    // The widest medium table needs 472 px, which the floor clears by 24 px and
    // that region by 33 px and 48 px.
    expect(MEDIUM_MIN_INLINE_SIZE - 472).toBeGreaterThanOrEqual(20);
    expect(505 - MEDIUM_MIN_INLINE_SIZE).toBeGreaterThanOrEqual(8);
  });
});

describe('useTableDensity — the hook', () => {
  it('reads the harness observer\u2019s 1024 px as the wide tier', () => {
    render(<DensityProbe />);
    expect(screen.getByText('wide')).toBeInTheDocument();
  });

  it('follows the observer across both thresholds and leaves the DOM alone within a tier', () => {
    const { emit, instances } = installControllableObserver();
    const view = render(<DensityProbe />);

    expect(screen.getByText('wide')).toBeInTheDocument();
    expect(instances).toHaveLength(1);

    // Any DOM write — the tier text changing is the only one this probe makes.
    const mutations: MutationRecord[] = [];
    const watched = new MutationObserver((records) => {
      mutations.push(...records);
    });
    watched.observe(view.container, { childList: true, characterData: true, subtree: true });

    act(() => {
      emit(800);
    });
    expect(screen.getByText('medium')).toBeInTheDocument();

    // Another width inside the same tier changes nothing on screen.
    const afterFirstChange = mutations.length;
    act(() => {
      emit(600);
    });
    expect(mutations).toHaveLength(afterFirstChange);
    expect(screen.getByText('medium')).toBeInTheDocument();

    act(() => {
      emit(320);
    });
    expect(screen.getByText('narrow')).toBeInTheDocument();

    act(() => {
      emit(HARNESS_WIDTH);
    });
    expect(screen.getByText('wide')).toBeInTheDocument();
    watched.disconnect();
  });

  it('reads the element width on attach rather than waiting for the first frame', () => {
    // The observer here never reports on its own: the tier can only come from
    // the width read when the observer is attached.
    const { instances } = installControllableObserver();
    const descriptor = Object.getOwnPropertyDescriptor(HTMLElement.prototype, 'clientWidth');
    Object.defineProperty(HTMLElement.prototype, 'clientWidth', {
      configurable: true,
      get: () => 320,
    });
    try {
      render(<DensityProbe />);
      expect(instances).toHaveLength(1);
      expect(screen.getByText('narrow')).toBeInTheDocument();
    } finally {
      if (descriptor !== undefined) {
        Object.defineProperty(HTMLElement.prototype, 'clientWidth', descriptor);
      }
    }
  });

  it('disconnects its observer when the component unmounts', () => {
    const { instances } = installControllableObserver();
    const view = render(<DensityProbe />);
    expect(instances[0]?.disconnected).toBe(false);
    view.unmount();
    expect(instances[0]?.disconnected).toBe(true);
  });

  it('reads clientWidth once where no ResizeObserver exists', () => {
    vi.stubGlobal('ResizeObserver', undefined);
    const descriptor = Object.getOwnPropertyDescriptor(HTMLElement.prototype, 'clientWidth');
    Object.defineProperty(HTMLElement.prototype, 'clientWidth', {
      configurable: true,
      get: () => 320,
    });
    try {
      render(<DensityProbe />);
      expect(screen.getByText('narrow')).toBeInTheDocument();
    } finally {
      if (descriptor !== undefined) {
        Object.defineProperty(HTMLElement.prototype, 'clientWidth', descriptor);
      }
    }
  });
});
