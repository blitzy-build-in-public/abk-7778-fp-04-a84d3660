/**
 * DeferredCharts — the fleet screen's two Recharts components, mounted off the
 * route's critical path (plan 0.6.2, 0.6.5, 0.14.1).
 *
 * The fleet overview draws three small `FleetBar` comparisons and one
 * `Sparkline` per host row, yet Recharts and the Redux/d3 packages it carries
 * are the largest download the route can pull in — 603 kB decoded, 48% of the
 * route's JavaScript, when this file was written — for charts that hold a few
 * dozen numbers. A static import would put that chunk on the critical path of
 * the first screen an operator opens, so both wrappers here:
 *
 * - reach the real component only through a dynamic `import()`, so the bundler
 *   emits it as its own chunk and the route's own chunk holds no reference to
 *   Recharts at all; and
 * - mount it only once the browser reports it is idle after first paint, so the
 *   download and the chart's first render happen in time the screen was not
 *   using anyway.
 *
 * Until the real component arrives a placeholder keeps the exact footprint the
 * component would have taken, so no panel collapses and no table row changes
 * height when the chunk lands:
 *
 * - `FleetBar` reserves the chart's height and shows the loading state
 *   `FleetBar` itself renders for its `loading` prop, so the wait reads as the
 *   component's own state rather than as an empty axis (plan 0.6.4, 0.7.5).
 * - `Sparkline` reserves its box silently: a row's trend cell keeps its height,
 *   and because the box is `aria-hidden` nothing claims a trend before the
 *   chart can draw one.
 *
 * Every wrapper spreads the caller's props through unchanged, so a screen keeps
 * the documented `FleetBar` and `Sparkline` contracts (plan 0.6.2) and names no
 * chunking detail of its own. Every length below comes from `theme.ts`
 * (plan 0.6.5).
 */
import { Suspense, lazy, useEffect, useState } from 'react';
import type { CSSProperties, ReactElement } from 'react';

import { spacePx } from '../../theme';
import { StateMessage } from '../ui/StateMessage';
import type { FleetBarProps } from './FleetBar';
import type { SparklineProps } from './Sparkline';

/* ============================================================================
 * Lazy component handles — the only references to Recharts in this module
 * ========================================================================== */

/**
 * The real `FleetBar`, loaded on first render. The named export is mapped to a
 * default export because `lazy` resolves whatever the promise resolves as the
 * component itself; the type-only import above leaves no runtime edge behind.
 */
const LazyFleetBar = lazy(() =>
  import('./FleetBar').then((module) => ({ default: module.FleetBar })),
);

/** The real `Sparkline`, loaded on first render, the same way. */
const LazySparkline = lazy(() =>
  import('./Sparkline').then((module) => ({ default: module.Sparkline })),
);

/* ============================================================================
 * Layout constants — every value below is derived from `theme.ts`
 * ========================================================================== */

/**
 * Longest the browser may hold the idle callback before it runs it anyway. An
 * idle window is not guaranteed on a busy screen, and a chart that never
 * mounted would read as a permanent loading state, so the request expires after
 * two seconds and draws regardless of load.
 */
const IDLE_TIMEOUT_MS = 2000;

/**
 * Height of the `FleetBar` placeholder when the caller names none: five times
 * the largest spacing step, the `DEFAULT_BAR_HEIGHT` `FleetBar` itself uses, so
 * the placeholder and the chart it stands in for are the same height.
 */
const DEFAULT_BAR_HEIGHT = spacePx[7] * 5;

/**
 * Height of the `Sparkline` placeholder when the caller names none: one
 * `spacePx[5]` step (24px), the `DEFAULT_SPARKLINE_HEIGHT` `Sparkline` uses to
 * fit a dense table row without stretching it.
 */
const DEFAULT_SPARKLINE_HEIGHT = spacePx[5];

/** Width the `Sparkline` placeholder takes when the caller names none: the whole cell. */
const DEFAULT_SPARKLINE_WIDTH = '100%';

/* ============================================================================
 * Idle mounting
 * ========================================================================== */

/**
 * `false` until the browser has gone idle after first paint, then `true` for the
 * lifetime of the component.
 *
 * `requestIdleCallback` is the browser's own "run this when you have a spare
 * moment" signal, and where it does not exist (jsdom, older engines) a
 * zero-delay timer is the closest equivalent: both run after the browser has
 * painted the first frame, which is what keeps the chunk off the critical path.
 * Whichever was scheduled is cancelled on unmount, so a component that leaves
 * before the callback fires never sets state on a gone tree.
 */
function useIdleMount(): boolean {
  const [ready, setReady] = useState(false);

  useEffect(() => {
    const activate = (): void => {
      setReady(true);
    };
    if (typeof requestIdleCallback === 'function') {
      const handle = requestIdleCallback(activate, { timeout: IDLE_TIMEOUT_MS });
      return () => {
        cancelIdleCallback(handle);
      };
    }
    const timer = setTimeout(activate, 0);
    return () => {
      clearTimeout(timer);
    };
  }, []);

  return ready;
}

/* ============================================================================
 * Placeholders — the component's footprint before its chunk arrives
 * ========================================================================== */

/** Props of {@link FleetBarPlaceholder}: the caller's plot height, if any. */
interface FleetBarPlaceholderProps {
  /** Plot height the caller asked for; resolved the way `FleetBar` resolves it. */
  readonly height?: number;
}

/**
 * The FleetBar footprint: the chart's own height holding the loading state
 * `FleetBar` renders while it has no data yet, so the panel's layout is already
 * settled and the wait is announced by the same primitive the component uses.
 */
function FleetBarPlaceholder({ height }: FleetBarPlaceholderProps): ReactElement {
  const blockSize =
    height !== undefined && Number.isFinite(height) && height > 0 ? height : DEFAULT_BAR_HEIGHT;
  const style: CSSProperties = { minBlockSize: blockSize };
  return (
    <div style={style}>
      <StateMessage kind="loading" />
    </div>
  );
}

/** Props of {@link SparklinePlaceholder}: the caller's box size, if any. */
interface SparklinePlaceholderProps {
  /** Width the caller asked for; `Sparkline`'s own default when omitted. */
  readonly width?: number | string;
  /** Height the caller asked for; `Sparkline`'s own default when omitted. */
  readonly height?: number;
}

/**
 * The Sparkline footprint: an empty box of the row's trend cell size, silent to
 * assistive technology because it holds no trend to announce.
 */
function SparklinePlaceholder({
  width = DEFAULT_SPARKLINE_WIDTH,
  height = DEFAULT_SPARKLINE_HEIGHT,
}: SparklinePlaceholderProps): ReactElement {
  const style: CSSProperties = { minWidth: 0, inlineSize: width, blockSize: height };
  return <div aria-hidden="true" style={style} />;
}

/* ============================================================================
 * Deferred wrappers
 * ========================================================================== */

/**
 * `FleetBar` (plan 0.6.2), mounted once the browser is idle. Props are the
 * component's own and pass through unchanged.
 */
export function FleetBar(props: FleetBarProps): ReactElement {
  const ready = useIdleMount();
  const placeholder = <FleetBarPlaceholder height={props.height} />;

  if (!ready) {
    return placeholder;
  }

  return (
    <Suspense fallback={placeholder}>
      <LazyFleetBar {...props} />
    </Suspense>
  );
}

/**
 * `Sparkline` (plan 0.6.2), mounted once the browser is idle. Props are the
 * component's own and pass through unchanged.
 */
export function Sparkline(props: SparklineProps): ReactElement {
  const ready = useIdleMount();
  const placeholder = <SparklinePlaceholder width={props.width} height={props.height} />;

  if (!ready) {
    return placeholder;
  }

  return (
    <Suspense fallback={placeholder}>
      <LazySparkline {...props} />
    </Suspense>
  );
}
