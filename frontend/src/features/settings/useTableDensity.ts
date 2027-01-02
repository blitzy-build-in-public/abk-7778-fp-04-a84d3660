/**
 * Settings table density — the container-width tier every Settings table picks
 * its columns from.
 *
 * A Settings table sits in a card whose width follows the viewport, so the same
 * seven-column audit trail that fits a desktop cannot fit a tablet or a phone:
 * at 1280 the table region is 1032 px, at 768 it is 520 px and at 375 it is
 * 279 px. Rather than scrolling a fixed layout sideways inside the card (which
 * hides whole columns behind an unsignposted horizontal scroll), each panel
 * measures its own region and takes one of three tiers:
 *
 * - `wide` — every column, with long cells bounded and truncated where they
 *   would otherwise widen the table;
 * - `medium` — a priority subset whose cells fold the dropped values beneath
 *   the ones that remain;
 * - `narrow` — one column whose cell stacks every field as a labelled record.
 *
 * The thresholds are composed from the spacing scale (plan 0.6.5): a literal
 * pixel breakpoint would be a design value written outside `theme.ts`, whereas
 * whole steps of the scale are its own numbers. Each one is the measured width
 * at which its tier actually fits, taken from the rendered tables rather than
 * estimated: the widest `wide` layout (the six-column host-token table, its
 * three one-line action buttons included) needs 1001 px, and the widest
 * `medium` layout (the audit trail's four columns) needs 472 px. Choosing a
 * threshold above each keeps every table inside its region at every width
 * instead of overflowing in the band between a threshold and the width its
 * layout needs — and keeping the threshold clear of both ends leaves it slack:
 * the medium floor sits 24 px above the widest medium table and 24 px below the
 * region a 768 px viewport gives the card, so a tablet keeps the priority
 * columns whether or not its browser reserves room for a vertical scrollbar.
 *
 * The tier is viewport state, never server state (plan 0.14.1): it is derived
 * from the element's measured inline size and holds nothing the API returned.
 */
import { useEffect, useRef, useState } from 'react';
import type { CSSProperties, RefObject } from 'react';

import { spacePx } from '../../theme';

/**
 * How many columns a Settings table shows, decided by the width of the region
 * its card gives it.
 */
export type TableDensity = 'wide' | 'medium' | 'narrow';

/**
 * Inline size at which the full column set fits — sixteen steps of the spacing
 * scale (1024 px), the first step above the 1001 px the widest wide table
 * needs. A 1280 px viewport gives its card's region 1032 px, so the desktop
 * layout still shows every column.
 */
export const WIDE_MIN_INLINE_SIZE: number = spacePx[8] * 16;

/**
 * Inline size at which the priority column set fits — eight steps of the scale
 * less one 16 px step (496 px). The widest medium table needs 472 px, so the
 * floor leaves 24 px above it, and the 520 px a 768 px viewport gives the card
 * leaves 24 px above the floor: a classic scrollbar on that viewport still
 * clears it, which a floor set at the region's own width would not.
 */
export const MEDIUM_MIN_INLINE_SIZE: number = spacePx[8] * 8 - spacePx[4];

/**
 * The tier a region of `inlineSize` pixels takes. Pure so the two boundaries
 * can be pinned without a DOM: `wide` at and above 1024, `medium` at and above
 * 496, `narrow` below it.
 */
export function tableDensity(inlineSize: number): TableDensity {
  if (inlineSize >= WIDE_MIN_INLINE_SIZE) {
    return 'wide';
  }
  if (inlineSize >= MEDIUM_MIN_INLINE_SIZE) {
    return 'medium';
  }
  return 'narrow';
}

/**
 * Style of the measured wrapper a table sits in. `minWidth: 0` lets the wrapper
 * shrink as a flex child of a panel body, so the inline size it measures is the
 * space the card actually gives the table instead of the table's own
 * content width (`0` is exempt from the token rule, plan 0.6.5).
 */
export const MEASURED_REGION_STYLE: CSSProperties = {
  minWidth: 0,
};

/** What {@link useTableDensity} returns: the ref to attach and the current tier. */
export interface TableDensityState<T extends HTMLElement> {
  /** Attach to the wrapper element whose inline size decides the tier. */
  ref: RefObject<T | null>;
  /** The tier for the wrapper's current inline size. */
  density: TableDensity;
}

/**
 * Measures the wrapper `ref` is attached to and reports its density tier.
 *
 * The tier starts at `wide` and only changes when a measurement crosses a
 * threshold: a resize within one tier re-renders nothing, because the columns
 * are the same either way. A ResizeObserver follows the element for its whole
 * lifetime and is disconnected on unmount. Where no ResizeObserver exists the
 * element's `clientWidth` is read once in the effect instead, so the hook still
 * reports a tier rather than throwing. The test harness's stub reports a fixed
 * 1024 px, which is `wide`, so existing component tests keep seeing the full
 * column set deterministically.
 */
export function useTableDensity<T extends HTMLElement>(): TableDensityState<T> {
  const ref = useRef<T>(null);
  const [density, setDensity] = useState<TableDensity>('wide');

  useEffect(() => {
    const node = ref.current;
    if (node === null) {
      return undefined;
    }
    const apply = (inlineSize: number): void => {
      const next = tableDensity(inlineSize);
      setDensity((current) => (current === next ? current : next));
    };
    if (typeof ResizeObserver === 'undefined') {
      apply(node.clientWidth);
      return undefined;
    }
    const observer = new ResizeObserver((entries) => {
      const entry = entries[entries.length - 1];
      if (entry !== undefined) {
        apply(entry.contentRect.width);
      }
    });
    // A ResizeObserver's first report arrives with the next frame, so the
    // element's width is read now as well: the first paint then lands in its
    // real tier instead of showing the wide columns for a frame and collapsing
    // them. Reading before observing keeps a synchronous report authoritative.
    apply(node.clientWidth);
    observer.observe(node);
    return () => {
      observer.disconnect();
    };
  }, []);

  return { ref, density };
}
