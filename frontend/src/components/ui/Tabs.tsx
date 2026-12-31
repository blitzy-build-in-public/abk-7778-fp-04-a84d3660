/**
 * Tabs — the tab list primitive of the dashboard (plan 0.6.2, 0.6.3, 0.6.5).
 *
 * Two consumers shape it, and one contract serves both:
 *
 * - The host detail screen gives each section a real URL by passing `to` per
 *   item (`/hosts/:id/metrics`, `.../containers`, ...). Those items render as
 *   react-router `Link`s, so every section has an href a hard refresh lands on
 *   while `value` stays the selection.
 * - Local-state groups (the alerts page's rules/active/history split, for
 *   example) pass `value` plus `onChange` and no `to`. Those items render as
 *   the `Button` primitive, the tree's only button.
 *
 * `aria-selected` is the list's single state, derived from `value` exactly as
 * every visual difference between a selected and an idle tab is, which keeps
 * the state assistive technology reads and the state on screen from ever
 * disagreeing: the route a tab links to never decides the signal, so a routed
 * list whose `value` does not follow the location still names exactly the tab
 * the caller selected. No tab carries `aria-current`: two spellings of one
 * state give assistive technology a second signal that can disagree with the
 * first.
 *
 * Panel contract (plan 0.6.5): a caller that passes `panelId` renders the
 * region the tabs control as a `role="tabpanel"` element carrying that id and
 * naming its selected tab through `aria-labelledby={tabId(panelId, value)}`.
 * Every tab then carries `aria-controls={panelId}` and the id {@link tabId}
 * derives for it, so the list and the panel point at each other in both
 * directions for assistive technology. Without `panelId` neither `aria-controls`
 * nor a tab id is emitted, so the primitive still stands alone for a list whose
 * panel is not rendered beside it.
 *
 * Keyboard contract (plan 0.6.5): roving tabindex puts exactly one tab in the
 * Tab order, so Tab enters and leaves the list as a single stop. On a focused
 * tab ArrowLeft/ArrowRight move to the previous/next item with wraparound and
 * Home/End jump to the ends; each also activates the tab it names, so focus
 * and selection move together. Enter and Space stay the native activation of
 * the anchor and the button and are never intercepted.
 *
 * Styling contract (plan 0.6.3, 0.6.5): every value comes from `theme.ts`. The
 * active tab's fill is `surface` blended with `--fv-color-primary`, the token
 * plan 0.6.3 assigns to the active tab, so the selection is the brand colour
 * without costing the label its contrast: `colors.text` on a solid `primary`
 * fill measures 4.2:1 and `primary` on `surface` 2.83:1, both below the 4.5:1
 * AA minimum for the 14px label, where the blend measures 9.7:1. The label
 * colour and underline carry the rest of the difference between a selected and
 * an idle tab, so selection is never colour alone, with `aria-selected` as the
 * authoritative signal. The global `*:focus-visible` ring of `styles/tokens.css`
 * is the focus indicator for every stop and is never restated or suppressed.
 *
 * A11Y: the dense `sm` tab stands about 26px tall, below the 44px
 * touch-target guidance. The token scale has no taller tab size and the dense
 * size is the one the design layer names for tabs, so it is rendered as
 * specified for designer review rather than enlarged here.
 */
import { useEffect, useRef, useState } from 'react';
import type { CSSProperties, KeyboardEvent, ReactElement, ReactNode } from 'react';
import { Link } from 'react-router';

import { colors, fonts, fontSizes, lineHeight, radii, space, transition } from '../../theme';
import { Button } from './Button';

/** One tab in the list. */
export interface TabItem {
  /** Stable identifier; matched against `value` and passed to `onChange`. */
  value: string;
  /** Visible label. A node rather than a string so a caller can pass markup. */
  label: ReactNode;
  /**
   * Route for this tab. When present the tab renders as a react-router `Link`
   * and activating it navigates; when absent it renders as a `Button` that
   * calls `onChange`.
   */
  to?: string;
  /** Trailing content inside the tab, e.g. an alert count; rendered as given. */
  badge?: ReactNode;
}

/** Props of {@link Tabs}. */
export interface TabsProps {
  /** Tabs in display order, left to right. */
  items: TabItem[];
  /** Value of the selected tab; the one item in the Tab order. */
  value: string;
  /** Called with the value a click or a keyboard move selected. */
  onChange?: (value: string) => void;
  /** Accessible name of the tab list. Required: an unnamed group is unusable. */
  'aria-label': string;
  /**
   * Id of the `role="tabpanel"` element these tabs control. When present, every
   * tab carries `aria-controls={panelId}` and the id {@link tabId} derives for
   * it, so the panel can name the selected tab with `aria-labelledby`; when
   * absent neither attribute is emitted. Optional so the primitive stays usable
   * on its own, and additive because plan 0.6.2 lists `items`, `value` and
   * `onChange` as the contract.
   */
  panelId?: string;
}

/**
 * The DOM id of one tab inside the panel it controls: the panel's id plus the
 * tab's value. Defined here once so the tab's `id` and the panel's
 * `aria-labelledby` cannot drift apart — the panel names the selected tab by
 * calling this with the same `panelId` and `value` it hands `Tabs`, and a
 * value that names no item would name no tab, which is why callers pass the
 * value they pass as `value`.
 */
export function tabId(panelId: string, value: string): string {
  return `${panelId}-tab-${value}`;
}

/**
 * The list is a `bg`-filled rail, so the strip separates from the content
 * below it by shading rather than by a rule; the selected tab's primary-tinted
 * fill then reads as the raised one.
 */
const TABLIST_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  gap: space[1],
  padding: space[1],
  backgroundColor: colors.bg,
  borderRadius: radii.md,
  fontFamily: fonts.body,
};

/** Geometry and type of one tab, shared by both render paths. */
const TAB_BASE_STYLE: CSSProperties = {
  display: 'inline-flex',
  alignItems: 'center',
  gap: space[2],
  paddingBlock: space[1],
  paddingInline: space[3],
  borderRadius: radii.sm,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.tight,
  textAlign: 'center',
  whiteSpace: 'nowrap',
  transition: `background-color ${transition}, color ${transition}`,
};

/**
 * Share of `--fv-color-primary` in the active tab's fill; the rest is
 * `surface`. Plan 0.6.3 assigns the brand token to the active tab, and blending
 * it keeps `colors.text` on the fill at 9.7:1: a solid `primary` fill measures
 * 4.2:1 against `text`, and `primary` on `surface` measures 2.83:1, both below
 * the 4.5:1 AA minimum for the 14px label. Deriving the fill with `color-mix()`
 * over two tokens is the same route `Button` takes for its hover and pressed
 * shades, so no colour literal is written here.
 */
const SELECTED_PRIMARY_PERCENT = 22;

/** The active tab's fill: `surface` tinted with the brand token (plan 0.6.3). */
const SELECTED_FILL = `color-mix(in srgb, ${colors.primary} ${SELECTED_PRIMARY_PERCENT}%, ${colors.surface})`;

const TAB_SELECTED_STYLE: CSSProperties = {
  backgroundColor: SELECTED_FILL,
  color: colors.text,
};

const TAB_IDLE_STYLE: CSSProperties = {
  backgroundColor: 'transparent',
  color: colors.textMuted,
};

/** Resting and selected fills merged over the shared tab geometry. */
function tabStyle(selected: boolean): CSSProperties {
  return { ...TAB_BASE_STYLE, ...(selected ? TAB_SELECTED_STYLE : TAB_IDLE_STYLE) };
}

/**
 * The label's own colour and underline. Both render paths wrap the label in
 * one of these, which is what lets the Button variant mute an idle tab and
 * underline a selected one: Button paints its own label colour and takes no
 * style override.
 */
function labelStyle(selected: boolean): CSSProperties {
  return {
    color: selected ? colors.text : colors.textMuted,
    textDecoration: selected ? 'underline' : 'none',
  };
}

/*
 * DESIGN_SYSTEM_GAP: Button sets its own inline style after spreading its
 * props, so a caller's background cannot reach it. The button variant
 * therefore puts the selection fill on a role-less wrapper, which shows
 * through the ghost variant's transparent fill while Button keeps its padding,
 * radius and type scale. The wrapper is never focusable and carries no ARIA
 * state: the button inside stays the tab.
 */
function buttonFrameStyle(selected: boolean): CSSProperties {
  return {
    display: 'inline-flex',
    borderRadius: radii.sm,
    backgroundColor: selected ? SELECTED_FILL : 'transparent',
    transition: `background-color ${transition}`,
  };
}

type RovingKey = 'ArrowLeft' | 'ArrowRight' | 'Home' | 'End';

function isRovingKey(key: string): key is RovingKey {
  return key === 'ArrowLeft' || key === 'ArrowRight' || key === 'Home' || key === 'End';
}

/**
 * Index the key moves to, wrapping at both ends for the arrow keys. The caller
 * has already checked `count > 0`, and `noUncheckedIndexedAccess` makes the
 * caller handle an out-of-range lookup, which modulo arithmetic cannot produce.
 */
function nextIndex(key: RovingKey, currentIndex: number, count: number): number {
  switch (key) {
    case 'ArrowLeft':
      return (currentIndex - 1 + count) % count;
    case 'ArrowRight':
      return (currentIndex + 1) % count;
    case 'Home':
      return 0;
    case 'End':
      return count - 1;
  }
}

/** True for a badge worth rendering a slot for; `0` is a badge, `''` is not. */
function hasBadge(badge: ReactNode): boolean {
  return badge !== undefined && badge !== null && badge !== false && badge !== '';
}

/**
 * A roving-focus request is an object so that two consecutive requests for the
 * same tab are still two state changes: a bare string would bail out of the
 * re-render and leave focus where it was.
 */
interface FocusRequest {
  readonly value: string;
}

/**
 * A horizontal tab list whose selection is `value`: react-router `Link`s when
 * items carry `to`, `Button`s otherwise, with roving tabindex and arrow-key
 * focus.
 */
export function Tabs({
  items,
  value,
  onChange,
  'aria-label': ariaLabel,
  panelId,
}: TabsProps): ReactElement {
  // Keyed by `value` rather than held as a list, so focus lookups survive an
  // items array whose length or order changed between renders.
  const tabRefs = useRef(new Map<string, HTMLElement>());
  const [focusRequest, setFocusRequest] = useState<FocusRequest | null>(null);

  // Focus lands here rather than inside the key handler: the request and the
  // selection change commit together, so the effect runs once the render that
  // made the target the selected tab has placed its node in the ref map.
  useEffect(() => {
    if (focusRequest === null) {
      return;
    }
    tabRefs.current.get(focusRequest.value)?.focus();
  }, [focusRequest]);

  const registerTab = (tabValue: string): ((node: HTMLElement | null) => void) => {
    return (node) => {
      if (node === null) {
        tabRefs.current.delete(tabValue);
      } else {
        tabRefs.current.set(tabValue, node);
      }
    };
  };

  const handleKeyDown = (event: KeyboardEvent<HTMLElement>, index: number): void => {
    const { key } = event;
    if (!isRovingKey(key)) {
      // Enter and Space activate the anchor or the button natively; every
      // other key keeps the behaviour it has outside the tab list.
      return;
    }
    event.preventDefault();
    const count = items.length;
    if (count === 0) {
      return;
    }
    const next = items[nextIndex(key, index, count)];
    if (next === undefined) {
      return;
    }
    setFocusRequest({ value: next.value });
    if (next.value === value) {
      // The key names the tab that is already selected: focus moves to it and
      // nothing else changes.
      return;
    }
    if (next.to !== undefined) {
      // Activation goes through the link's own click, so the router stays in
      // charge of the URL and a routed caller's `value` follows it.
      const nextElement = tabRefs.current.get(next.value);
      if (nextElement instanceof HTMLAnchorElement) {
        nextElement.click();
      }
      return;
    }
    onChange?.(next.value);
  };

  // A list whose `value` matches no item would otherwise leave every tab at
  // tabIndex -1 and drop out of the Tab order entirely; the first item keeps
  // the group reachable without claiming to be selected.
  const hasSelection = items.some((item) => item.value === value);
  const fallbackValue = items[0]?.value;

  return (
    <div role="tablist" aria-label={ariaLabel} aria-orientation="horizontal" style={TABLIST_STYLE}>
      {items.map((item, index) => {
        const selected = item.value === value;
        const tabbable = selected || (!hasSelection && item.value === fallbackValue);
        const label = <span style={labelStyle(selected)}>{item.label}</span>;
        const badge = hasBadge(item.badge) ? item.badge : null;
        // With a panel to control, every tab points at it and carries the id
        // the panel's `aria-labelledby` names; with no panel both attributes
        // stay off the element entirely.
        const tabDomId = panelId === undefined ? undefined : tabId(panelId, item.value);

        if (item.to !== undefined) {
          return (
            // `Link`, not `NavLink`: NavLink writes its own `aria-current`
            // from its route match after spreading the props it was given, so
            // the DOM would carry a second state signal that follows the
            // location instead of the selected tab. `aria-selected` is the
            // list's single state, and `Link` passes the attributes through.
            <Link
              key={item.value}
              to={item.to}
              id={tabDomId}
              role="tab"
              aria-selected={selected}
              aria-controls={panelId}
              tabIndex={tabbable ? 0 : -1}
              ref={registerTab(item.value)}
              onKeyDown={(event) => handleKeyDown(event, index)}
              style={tabStyle(selected)}
            >
              {label}
              {badge}
            </Link>
          );
        }

        return (
          <span key={item.value} style={buttonFrameStyle(selected)}>
            <Button
              variant="ghost"
              size="sm"
              id={tabDomId}
              role="tab"
              aria-selected={selected}
              aria-controls={panelId}
              tabIndex={tabbable ? 0 : -1}
              ref={registerTab(item.value)}
              onClick={() => onChange?.(item.value)}
              onKeyDown={(event) => handleKeyDown(event, index)}
            >
              {label}
              {badge}
            </Button>
          </span>
        );
      })}
    </div>
  );
}

/**
 * Default export alongside the named one, so a default import resolves to the
 * same component as a named one.
 */
export default Tabs;
