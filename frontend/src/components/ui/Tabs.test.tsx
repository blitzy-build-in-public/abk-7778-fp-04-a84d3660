/**
 * Behavioural tests for the tab list primitive (AAP 0.6.2, 0.6.3, 0.6.5, 0.14.2).
 *
 * `Tabs` serves two consumers from one contract — the host detail screen routes
 * each section (`to`, rendered as a react-router `Link`) and local-state groups
 * call `onChange` (rendered as the `Button` primitive) — so what is asserted
 * here is the contract both inherit: `aria-selected` and every visual difference
 * between a selected and an idle tab are derived from `value` alone, exactly one
 * tab is in the Tab order (the selected one, or the first when `value` names
 * none), and the roving keys move focus and selection together with wraparound
 * while Enter and Space stay the browser's own.
 *
 * Two consequences of composing other primitives are pinned as they actually
 * behave rather than as they might be assumed to behave:
 *
 * - The button path paints the selection fill on a role-less wrapper `span`,
 *   because `Button` writes its own background after spreading its props; the
 *   `Button` inside stays the tab and keeps its ghost variant's own colour.
 * - The routed path renders react-router's `Link`, not `NavLink`: `NavLink`
 *   rewrites `aria-current` from its own route match after spreading its props,
 *   so it would mark the location-matching tab instead of the selected one.
 *   `aria-selected` is the list's single state and no tab carries
 *   `aria-current`, so the cases where `value` and the location disagree are
 *   pinned here alongside the one where they agree.
 *
 * The panel half of the tabs pattern is pinned here too (finding CR2-F03, plan
 * 0.6.5): with a `panelId` supplied every tab — link and button alike — carries
 * `aria-controls` pointing at the panel and the stable id `tabId(panelId,
 * value)` the panel's `aria-labelledby` names, and without a `panelId` neither
 * attribute is emitted.
 *
 * Inline declarations are read through `element.style` rather than `toHaveStyle`:
 * jsdom's CSSOM normalises what it stores (hex colours become `rgb()`, font
 * family names lose their quotes, `border: none` reads back as `medium`), so the
 * assertions compare the parsed property values with the tokens in `theme.ts`.
 */
import { fireEvent, render, within } from '@testing-library/react';
import { useState } from 'react';
import type { ReactElement, ReactNode } from 'react';
import { MemoryRouter, useLocation } from 'react-router';
import { describe, expect, it, vi } from 'vitest';

import { colors, fonts, fontSizes, lineHeight, radii, space, transition } from '../../theme';
import { Tabs, tabId } from './Tabs';
import type { TabItem } from './Tabs';

/** Accessible name every list in this suite carries unless a case says otherwise. */
const TAB_LIST_LABEL = 'Host sections';

/** A host detail section, typed so its label is also usable as a lookup key. */
interface SectionTab {
  readonly value: string;
  readonly label: string;
}

/** The sections the host detail screen switches between (AAP 0.6.2). */
const SECTION_TABS: SectionTab[] = [
  { value: 'metrics', label: 'Metrics' },
  { value: 'containers', label: 'Containers' },
  { value: 'services', label: 'Services' },
];

/** The same sections with the routes the host detail screen gives them. */
const ROUTED_TABS: TabItem[] = SECTION_TABS.map((tab) => ({
  ...tab,
  to: `/hosts/h1/${tab.value}`,
}));

/**
 * Values a routed list can be given that name a tab other than the one the
 * location `/hosts/h1/containers` matches, so `value` and the route disagree.
 */
const DECOUPLED_ROUTE_VALUES: readonly string[] = ['metrics', 'services'];

/** A single-tab list, for the cases where the only neighbour of a tab is itself. */
const SINGLE_TAB: SectionTab[] = [{ value: 'metrics', label: 'Metrics' }];

/** One roving key press: where focus starts and where the key must land it. */
interface RovingCase {
  readonly name: string;
  readonly key: string;
  readonly from: string;
  readonly to: string;
}

/**
 * Every move the keyboard contract names, on three tabs so both wraparound ends
 * are reached: ArrowLeft/ArrowRight wrap, Home/End jump (lines 161-172).
 */
const ROVING_CASES: readonly RovingCase[] = [
  { name: 'ArrowRight moves to the next tab', key: 'ArrowRight', from: 'metrics', to: 'containers' },
  {
    name: 'ArrowRight moves to the last tab',
    key: 'ArrowRight',
    from: 'containers',
    to: 'services',
  },
  {
    name: 'ArrowRight wraps from the last tab to the first',
    key: 'ArrowRight',
    from: 'services',
    to: 'metrics',
  },
  {
    name: 'ArrowLeft moves to the previous tab',
    key: 'ArrowLeft',
    from: 'services',
    to: 'containers',
  },
  { name: 'ArrowLeft moves to the first tab', key: 'ArrowLeft', from: 'containers', to: 'metrics' },
  {
    name: 'ArrowLeft wraps from the first tab to the last',
    key: 'ArrowLeft',
    from: 'metrics',
    to: 'services',
  },
  { name: 'Home jumps to the first tab', key: 'Home', from: 'services', to: 'metrics' },
  { name: 'End jumps to the last tab', key: 'End', from: 'metrics', to: 'services' },
];

/** A roving key that names the tab already selected, so only focus moves (lines 235-239). */
interface NoOpCase {
  readonly name: string;
  readonly key: string;
  /** The selected tab, whose value the key must land on. */
  readonly selected: string;
  /** Where focus starts, away from the selected tab so the move is observable. */
  readonly focused: string;
}

const NO_OP_CASES: readonly NoOpCase[] = [
  { name: 'Home', key: 'Home', selected: 'metrics', focused: 'containers' },
  { name: 'End', key: 'End', selected: 'services', focused: 'containers' },
  {
    name: 'ArrowRight wrapping onto the already-selected first tab',
    key: 'ArrowRight',
    selected: 'metrics',
    focused: 'services',
  },
];

/** Keys the list must leave alone: Enter and Space are the native activation. */
const PASS_THROUGH_KEYS: readonly { readonly name: string; readonly key: string }[] = [
  { name: 'Enter', key: 'Enter' },
  { name: 'Space', key: ' ' },
  { name: 'Tab', key: 'Tab' },
  { name: 'Escape', key: 'Escape' },
  { name: 'ArrowUp', key: 'ArrowUp' },
  { name: 'ArrowDown', key: 'ArrowDown' },
  { name: 'a letter', key: 'm' },
];

/** The same moves on routed tabs, where activation is the link's own click. */
const ROUTE_ROVING_CASES: readonly RovingCase[] = [
  { name: 'ArrowRight', key: 'ArrowRight', from: 'metrics', to: 'containers' },
  { name: 'ArrowLeft wraps', key: 'ArrowLeft', from: 'metrics', to: 'services' },
  { name: 'End', key: 'End', from: 'metrics', to: 'services' },
  { name: 'Home', key: 'Home', from: 'services', to: 'metrics' },
];

/** What the badge slot must render for a given `badge` prop (lines 175-177). */
interface BadgeCase {
  readonly name: string;
  readonly badge: ReactNode;
  /** The text the tab shows after its label. */
  readonly text: string;
  /** Whether the badge is markup, which must arrive as an element of its own. */
  readonly markup: boolean;
}

const BADGE_CASES: readonly BadgeCase[] = [
  { name: 'a node', badge: <em>3</em>, text: '3', markup: true },
  { name: 'the number zero', badge: 0, text: '0', markup: false },
  { name: 'an empty string', badge: '', text: '', markup: false },
  { name: 'undefined', badge: undefined, text: '', markup: false },
];

/**
 * `fontFamily` as jsdom stores it: the CSSOM drops the quotes around the family
 * names, so comparing against the stripped token keeps the assertion tied to
 * `theme.ts` instead of to a copy of the stack.
 */
const FONT_FAMILY_WITHOUT_QUOTES = fonts.body.replaceAll("'", '');

/**
 * The `rgb(...)` form jsdom's CSSOM stores a hex token as, derived from the
 * token itself so the expectation follows `theme.ts` rather than repeating it.
 */
function rgbOf(hex: string): string {
  const value = hex.replace('#', '');
  const red = Number.parseInt(value.slice(0, 2), 16);
  const green = Number.parseInt(value.slice(2, 4), 16);
  const blue = Number.parseInt(value.slice(4, 6), 16);
  return `rgb(${red}, ${green}, ${blue})`;
}

/** Share of `--fv-color-primary` in the active tab's fill (plan 0.6.3). */
const ACTIVE_TAB_PRIMARY_PERCENT = 22;

/** The remaining share, which the active tab's fill takes from `surface`. */
const ACTIVE_TAB_SURFACE_PERCENT = 100 - ACTIVE_TAB_PRIMARY_PERCENT;

/**
 * The active tab's fill as jsdom's CSSOM stores it: the component writes
 * `color-mix()` over the hex tokens and jsdom serialises each token to `rgb()`,
 * spelling out the complementary percentage the component leaves implicit.
 */
function selectedFill(): string {
  return `color-mix(in srgb, ${rgbOf(colors.primary)} ${ACTIVE_TAB_PRIMARY_PERCENT}%, ${rgbOf(colors.surface)} ${ACTIVE_TAB_SURFACE_PERCENT}%)`;
}

/** The one tab list a rendered tree holds. */
function tablistOf(container: HTMLElement): HTMLElement {
  const list = container.querySelector('[role="tablist"]');
  if (!(list instanceof HTMLElement)) {
    throw new Error('Tabs rendered no [role="tablist"]');
  }
  return list;
}

/** The tabs inside a list, in document order; an empty list holds none. */
function tabsOf(list: HTMLElement): HTMLElement[] {
  return within(list).queryAllByRole('tab');
}

/** The tab at a position in the list, in document order. */
function tabAt(list: HTMLElement, index: number): HTMLElement {
  const tab = tabsOf(list)[index];
  if (tab === undefined) {
    throw new Error(`the tab list rendered no tab at index ${index}`);
  }
  return tab;
}

/** The one tab a single-tab list holds. */
function onlyTab(list: HTMLElement): HTMLElement {
  const tabs = tabsOf(list);
  const [tab] = tabs;
  if (tab === undefined || tabs.length !== 1) {
    throw new Error(`the tab list rendered ${tabs.length} tabs where one was expected`);
  }
  return tab;
}

/** The tab a value names as its accessible label. */
function labelOfValue(value: string): string {
  const tab = SECTION_TABS.find((candidate) => candidate.value === value);
  if (tab === undefined) {
    throw new Error(`no section tab carries the value ${value}`);
  }
  return tab.label;
}

/** The tab a value names, found through the label it renders. */
function tabOfValue(list: HTMLElement, value: string): HTMLElement {
  const label = labelOfValue(value);
  const tab = within(list).queryByRole('tab', { name: label });
  if (tab === null) {
    throw new Error(`the tab list rendered no tab named ${label}`);
  }
  return tab;
}

/** The label span a tab renders before any badge. */
function labelSpanOf(tab: HTMLElement): HTMLElement {
  const span = tab.firstElementChild;
  if (!(span instanceof HTMLElement)) {
    throw new Error('the tab rendered no label span');
  }
  return span;
}

/**
 * The role-less wrapper span the button path paints the selection fill on. The
 * tab list itself is a `div`, so a `span` parent is that wrapper and nothing else.
 */
function frameOf(tab: HTMLElement): HTMLElement {
  const frame = tab.parentElement;
  if (frame === null || frame.tagName !== 'SPAN') {
    throw new Error('the button tab rendered no wrapper <span>');
  }
  return frame;
}

/** A caller that feeds `onChange` back into `value`, the way a screen does. */
interface ControlledTabsProps {
  readonly items: TabItem[];
  readonly initialValue: string;
  readonly onChange: (value: string) => void;
}

function ControlledTabs({ items, initialValue, onChange }: ControlledTabsProps): ReactElement {
  const [value, setValue] = useState(initialValue);
  return (
    <Tabs
      items={items}
      value={value}
      onChange={(next) => {
        onChange(next);
        setValue(next);
      }}
      aria-label={TAB_LIST_LABEL}
    />
  );
}

/** A routed list whose selection is the current location, as the host screen does it. */
interface RouteTabsProps {
  readonly items: TabItem[];
  readonly onChange: (value: string) => void;
}

function RouteTabs({ items, onChange }: RouteTabsProps): ReactElement {
  const location = useLocation();
  const value = items.find((item) => item.to === location.pathname)?.value ?? '';
  return (
    <>
      <Tabs items={items} value={value} onChange={onChange} aria-label={TAB_LIST_LABEL} />
      <output>{location.pathname}</output>
    </>
  );
}

/** The path the router reports, printed by the route harness below the list. */
function currentPath(container: HTMLElement): string {
  const output = container.querySelector('output');
  if (output === null) {
    throw new Error('the route harness rendered no <output> for the current path');
  }
  return output.textContent ?? '';
}

/** Renders the routed host sections at `entry`. */
function renderRouteTabs(
  entry: string,
  onChange: (value: string) => void,
): { container: HTMLElement } {
  const { container } = render(
    <MemoryRouter initialEntries={[entry]}>
      <RouteTabs items={ROUTED_TABS} onChange={onChange} />
    </MemoryRouter>,
  );
  return { container };
}

/**
 * Renders a routed host section list whose `value` the caller fixes, so the
 * selection can be decoupled from the location the router reports.
 */
function renderRoutedTabs(entry: string, value: string): { container: HTMLElement } {
  const { container } = render(
    <MemoryRouter initialEntries={[entry]}>
      <Tabs items={ROUTED_TABS} value={value} aria-label={TAB_LIST_LABEL} />
    </MemoryRouter>,
  );
  return { container };
}

describe('Tabs tab list', () => {
  it('renders one horizontal tab list named by aria-label on the token rail', () => {
    const { container, getByRole } = render(
      <Tabs items={SECTION_TABS} value="metrics" aria-label={TAB_LIST_LABEL} />,
    );

    const list = getByRole('tablist', { name: TAB_LIST_LABEL });
    expect(tablistOf(container)).toBe(list);
    expect(list.tagName).toBe('DIV');
    expect(list).toHaveAttribute('aria-orientation', 'horizontal');

    const { style } = list;
    expect(style.display).toBe('flex');
    expect(style.flexWrap).toBe('wrap');
    expect(style.alignItems).toBe('center');
    expect(style.gap).toBe(space[1]);
    expect(style.padding).toBe(space[1]);
    expect(style.backgroundColor).toBe(rgbOf(colors.bg));
    expect(style.borderRadius).toBe(radii.md);
    expect(style.fontFamily).toBe(FONT_FAMILY_WITHOUT_QUOTES);
  });

  it('renders an item carrying a route as a link and an item without one as a button', () => {
    const items: TabItem[] = [
      { value: 'metrics', label: 'Metrics', to: '/hosts/h1/metrics', badge: <em>2</em> },
      { value: 'alerts', label: 'Alerts' },
    ];
    const { container } = render(
      <MemoryRouter initialEntries={['/hosts/h1/metrics']}>
        <Tabs items={items} value="metrics" aria-label={TAB_LIST_LABEL} />
      </MemoryRouter>,
    );

    const list = tablistOf(container);
    expect(tabsOf(list)).toHaveLength(2);
    expect(list.querySelectorAll('a')).toHaveLength(1);
    expect(list.querySelectorAll('button')).toHaveLength(1);

    const linkTab = tabAt(list, 0);
    const buttonTab = tabAt(list, 1);

    // The routed tab is the link itself: no wrapper, and the badge lands inside it.
    expect(linkTab.tagName).toBe('A');
    expect(linkTab).toHaveAttribute('href', '/hosts/h1/metrics');
    expect(linkTab.parentElement).toBe(list);
    expect(linkTab.querySelector('em')?.textContent).toBe('2');
    expect(linkTab.querySelector('button')).toBeNull();

    // The unrouted tab is the Button primitive inside its selection-fill frame.
    expect(buttonTab.tagName).toBe('BUTTON');
    expect(buttonTab).toHaveAttribute('type', 'button');
    expect(frameOf(buttonTab).parentElement).toBe(list);
  });

  it('renders the named list with no tabs and handles no key when given no items', () => {
    const onChange = vi.fn();
    const { getByRole } = render(
      <Tabs items={[]} value="metrics" onChange={onChange} aria-label={TAB_LIST_LABEL} />,
    );

    const list = getByRole('tablist', { name: TAB_LIST_LABEL });
    expect(tabsOf(list)).toHaveLength(0);
    expect(list.childElementCount).toBe(0);

    for (const key of ['ArrowRight', 'ArrowLeft', 'Home', 'End']) {
      // An empty list owns no tab to route a key to, so it cancels nothing either.
      expect(fireEvent.keyDown(list, { key }), `key ${key} on an empty list`).toBe(true);
    }
    expect(onChange).not.toHaveBeenCalled();
  });
});

describe('Tabs selection', () => {
  it('marks the tab whose value matches as selected, tabbable and raised on the button path', () => {
    const { container } = render(
      <Tabs items={SECTION_TABS} value="containers" aria-label={TAB_LIST_LABEL} />,
    );
    const list = tablistOf(container);

    const selected = tabOfValue(list, 'containers');
    expect(selected).toHaveAttribute('aria-selected', 'true');
    expect(selected.tabIndex).toBe(0);
    expect(frameOf(selected).style.backgroundColor).toBe(selectedFill());
    expect(labelSpanOf(selected).style.color).toBe(rgbOf(colors.text));
    expect(labelSpanOf(selected).style.textDecoration).toBe('underline');

    for (const value of ['metrics', 'services']) {
      const idle = tabOfValue(list, value);
      expect(idle, `aria-selected of ${value}`).toHaveAttribute('aria-selected', 'false');
      expect(idle.tabIndex, `tabIndex of ${value}`).toBe(-1);
      expect(frameOf(idle).style.backgroundColor, `fill of ${value}`).toBe('transparent');
      expect(labelSpanOf(idle).style.color, `label colour of ${value}`).toBe(
        rgbOf(colors.textMuted),
      );
      expect(labelSpanOf(idle).style.textDecoration, `label underline of ${value}`).toBe('none');
    }
  });

  it('dresses every button tab in the ghost variant while its frame carries the fill', () => {
    const { container } = render(
      <Tabs items={SECTION_TABS} value="containers" aria-label={TAB_LIST_LABEL} />,
    );
    const list = tablistOf(container);

    for (const tab of tabsOf(list)) {
      // Button's own declarations, identical on a selected and an idle tab: the
      // ghost variant's transparent fill and full-strength label colour.
      expect(tab.style.display, 'display').toBe('inline-flex');
      expect(tab.style.alignItems, 'alignItems').toBe('center');
      expect(tab.style.justifyContent, 'justifyContent').toBe('center');
      expect(tab.style.gap, 'gap').toBe(space[2]);
      expect(tab.style.borderStyle, 'borderStyle').toBe('none');
      expect(tab.style.backgroundColor, 'button fill').toBe('transparent');
      expect(tab.style.color, 'button colour').toBe(rgbOf(colors.text));
      expect(tab.style.fontFamily, 'fontFamily').toBe(FONT_FAMILY_WITHOUT_QUOTES);
      expect(tab.style.fontSize, 'fontSize').toBe(fontSizes.sm);
      expect(tab.style.lineHeight, 'lineHeight').toBe(String(lineHeight.tight));
      expect(tab.style.borderRadius, 'borderRadius').toBe(radii.sm);
      expect(tab.style.getPropertyValue('padding-block'), 'padding-block').toBe(space[1]);
      expect(tab.style.getPropertyValue('padding-inline'), 'padding-inline').toBe(space[3]);
      expect(tab.style.cursor, 'cursor').toBe('pointer');
      // The global `*:focus-visible` ring of tokens.css is this project's focus
      // indicator, so a tab declares no outline or shadow of its own (AAP 0.6.5).
      expect(tab.style.outlineStyle, 'outlineStyle').toBe('');
      expect(tab.style.boxShadow, 'boxShadow').toBe('');

      const frame = frameOf(tab);
      expect(frame.style.display, 'frame display').toBe('inline-flex');
      expect(frame.style.borderRadius, 'frame borderRadius').toBe(radii.sm);
      expect(frame.style.transition, 'frame transition').toBe(`background-color ${transition}`);
    }
  });

  it('marks the route-selected link tab with aria-selected only, and the raised styling', () => {
    const { container } = renderRouteTabs('/hosts/h1/containers', vi.fn());
    const list = tablistOf(container);

    expect(tabsOf(list)).toHaveLength(3);
    for (const tab of tabsOf(list)) {
      expect(tab.tagName).toBe('A');
    }
    expect(tabsOf(list).map((tab) => tab.getAttribute('href'))).toEqual([
      '/hosts/h1/metrics',
      '/hosts/h1/containers',
      '/hosts/h1/services',
    ]);

    const selected = tabOfValue(list, 'containers');
    expect(selected).toHaveAttribute('aria-selected', 'true');
    // `aria-selected` is the list's single state: no tab carries `aria-current`.
    expect(selected.hasAttribute('aria-current')).toBe(false);
    expect(selected.tabIndex).toBe(0);
    expect(selected.style.backgroundColor).toBe(selectedFill());
    expect(selected.style.color).toBe(rgbOf(colors.text));
    expect(labelSpanOf(selected).style.color).toBe(rgbOf(colors.text));
    expect(labelSpanOf(selected).style.textDecoration).toBe('underline');

    for (const value of ['metrics', 'services']) {
      const idle = tabOfValue(list, value);
      expect(idle, `aria-selected of ${value}`).toHaveAttribute('aria-selected', 'false');
      expect(idle.hasAttribute('aria-current'), `aria-current of ${value}`).toBe(false);
      expect(idle.tabIndex, `tabIndex of ${value}`).toBe(-1);
      expect(idle.style.backgroundColor, `fill of ${value}`).toBe('transparent');
      expect(idle.style.color, `colour of ${value}`).toBe(rgbOf(colors.textMuted));
      expect(labelSpanOf(idle).style.color, `label colour of ${value}`).toBe(
        rgbOf(colors.textMuted),
      );
      expect(labelSpanOf(idle).style.textDecoration, `label underline of ${value}`).toBe('none');
    }
  });

  it.each(DECOUPLED_ROUTE_VALUES)(
    'marks the value-named tab %s selected and leaves the route-matching tab unmarked',
    (value) => {
      const { container } = renderRoutedTabs('/hosts/h1/containers', value);
      const list = tablistOf(container);

      const selected = tabOfValue(list, value);
      expect(selected).toHaveAttribute('aria-selected', 'true');
      expect(selected.hasAttribute('aria-current')).toBe(false);
      expect(selected.tabIndex).toBe(0);
      expect(selected.style.backgroundColor).toBe(selectedFill());
      expect(labelSpanOf(selected).style.color).toBe(rgbOf(colors.text));
      expect(labelSpanOf(selected).style.textDecoration).toBe('underline');

      // The location matches `/hosts/h1/containers` throughout, yet the route
      // decides nothing here: that tab and the remaining idle tab both read
      // idle and carry no `aria-current`.
      for (const idleValue of SECTION_TABS.map((tab) => tab.value).filter((v) => v !== value)) {
        const idle = tabOfValue(list, idleValue);
        expect(idle, `aria-selected of ${idleValue}`).toHaveAttribute('aria-selected', 'false');
        expect(idle.hasAttribute('aria-current'), `aria-current of ${idleValue}`).toBe(false);
        expect(idle.tabIndex, `tabIndex of ${idleValue}`).toBe(-1);
        expect(idle.style.backgroundColor, `fill of ${idleValue}`).toBe('transparent');
      }
    },
  );

  it('leaves every routed tab unmarked when value names no item', () => {
    const { container } = renderRoutedTabs('/hosts/h1/containers', 'deployments');
    const list = tablistOf(container);
    const tabs = tabsOf(list);
    expect(tabs).toHaveLength(3);

    for (const tab of tabs) {
      const name = tab.textContent ?? '';
      expect(tab, `aria-selected of ${name}`).toHaveAttribute('aria-selected', 'false');
      expect(tab.hasAttribute('aria-current'), `aria-current of ${name}`).toBe(false);
      expect(tab.style.backgroundColor, `fill of ${name}`).toBe('transparent');
      expect(labelSpanOf(tab).style.textDecoration, `label underline of ${name}`).toBe('none');
    }

    // The list stays reachable through its first tab without claiming a
    // selection, even though the location matches the `containers` route.
    expect(tabAt(list, 0).tabIndex).toBe(0);
    expect(tabOfValue(list, 'containers').tabIndex).toBe(-1);
    expect(tabOfValue(list, 'services').tabIndex).toBe(-1);
  });

  it('draws the link tab on the shared tab geometry and type scale', () => {
    const { container } = renderRouteTabs('/hosts/h1/metrics', vi.fn());
    const list = tablistOf(container);

    for (const tab of tabsOf(list)) {
      expect(tab.style.display, 'display').toBe('inline-flex');
      expect(tab.style.alignItems, 'alignItems').toBe('center');
      expect(tab.style.gap, 'gap').toBe(space[2]);
      expect(tab.style.getPropertyValue('padding-block'), 'padding-block').toBe(space[1]);
      expect(tab.style.getPropertyValue('padding-inline'), 'padding-inline').toBe(space[3]);
      expect(tab.style.borderRadius, 'borderRadius').toBe(radii.sm);
      expect(tab.style.fontFamily, 'fontFamily').toBe(FONT_FAMILY_WITHOUT_QUOTES);
      expect(tab.style.fontSize, 'fontSize').toBe(fontSizes.sm);
      expect(tab.style.lineHeight, 'lineHeight').toBe(String(lineHeight.tight));
      expect(tab.style.textAlign, 'textAlign').toBe('center');
      expect(tab.style.whiteSpace, 'whiteSpace').toBe('nowrap');
      // The fill and the label colour change together, so both are transitioned.
      expect(tab.style.transition, 'transition').toBe(
        `background-color ${transition}, color ${transition}`,
      );
      // The focus ring stays the global `*:focus-visible` one (AAP 0.6.5).
      expect(tab.style.outlineStyle, 'outlineStyle').toBe('');
      expect(tab.style.boxShadow, 'boxShadow').toBe('');
    }
  });

  it('keeps the first tab tabbable and every tab idle when value matches no item', () => {
    const { container } = render(
      <Tabs items={SECTION_TABS} value="deployments" aria-label={TAB_LIST_LABEL} />,
    );
    const list = tablistOf(container);
    const tabs = tabsOf(list);
    expect(tabs).toHaveLength(3);

    for (const tab of tabs) {
      expect(tab).toHaveAttribute('aria-selected', 'false');
      expect(frameOf(tab).style.backgroundColor).toBe('transparent');
      expect(labelSpanOf(tab).style.textDecoration).toBe('none');
    }

    // The list would otherwise drop out of the Tab order entirely.
    expect(tabAt(list, 0).tabIndex).toBe(0);
    expect(tabOfValue(list, 'containers').tabIndex).toBe(-1);
    expect(tabOfValue(list, 'services').tabIndex).toBe(-1);
  });

  it('moves into the list from the fallback tab when value matches no item', () => {
    const onChange = vi.fn();
    const { container } = render(
      <Tabs
        items={SECTION_TABS}
        value="deployments"
        onChange={onChange}
        aria-label={TAB_LIST_LABEL}
      />,
    );
    const list = tablistOf(container);
    // The fallback tab is the way into a list that has nothing selected.
    const fallbackTab = tabAt(list, 0);
    fallbackTab.focus();

    expect(fireEvent.keyDown(fallbackTab, { key: 'ArrowRight' })).toBe(false);

    expect(onChange).toHaveBeenCalledWith('containers');
    expect(document.activeElement).toBe(tabOfValue(list, 'containers'));
  });
});

/* ============================================================================
 * The panel a tab list controls (finding CR2-F03, plan 0.6.5)
 * ========================================================================== */

/** The id a screen gives the `role="tabpanel"` its tab list controls. */
const PANEL_ID = 'fv-test-panel';

/** The value the panel cases select, so the panel's `aria-labelledby` names it. */
const PANEL_SELECTED = 'containers';

/**
 * One render path of the list beside the panel it controls, as a screen renders
 * them: the caller owns the `role="tabpanel"` element and names its selected tab
 * with the shared `tabId` helper, exactly as HostDetailPage and AlertsPage do.
 */
interface PanelCase {
  readonly name: string;
  readonly render: () => ReturnType<typeof render>;
}

const PANEL_CASES: readonly PanelCase[] = [
  {
    name: 'button path',
    render: () =>
      render(
        <>
          <Tabs
            items={SECTION_TABS}
            value={PANEL_SELECTED}
            onChange={vi.fn()}
            aria-label={TAB_LIST_LABEL}
            panelId={PANEL_ID}
          />
          <div role="tabpanel" id={PANEL_ID} aria-labelledby={tabId(PANEL_ID, PANEL_SELECTED)} />
        </>,
      ),
  },
  {
    name: 'routed link path',
    render: () =>
      render(
        <MemoryRouter initialEntries={[`/hosts/h1/${PANEL_SELECTED}`]}>
          <Tabs
            items={ROUTED_TABS}
            value={PANEL_SELECTED}
            aria-label={TAB_LIST_LABEL}
            panelId={PANEL_ID}
          />
          <div role="tabpanel" id={PANEL_ID} aria-labelledby={tabId(PANEL_ID, PANEL_SELECTED)} />
        </MemoryRouter>,
      ),
  },
];

describe('Tabs panel association', () => {
  it.each(PANEL_CASES)(
    '$name: with panelId every tab points aria-controls at the panel and carries its own id',
    ({ render: renderCase }) => {
      const { container } = renderCase();
      const list = tablistOf(container);
      const tabs = tabsOf(list);
      expect(tabs).toHaveLength(SECTION_TABS.length);

      for (const { value } of SECTION_TABS) {
        const tab = tabOfValue(list, value);
        expect(tab, `aria-controls of ${value}`).toHaveAttribute('aria-controls', PANEL_ID);
        expect(tab, `id of ${value}`).toHaveAttribute('id', tabId(PANEL_ID, value));
        expect(tab.hasAttribute('aria-current'), `aria-current of ${value}`).toBe(false);
      }
      // One id per tab, so the panel's `aria-labelledby` names exactly one of them.
      expect(new Set(tabs.map((tab) => tab.id)).size).toBe(SECTION_TABS.length);

      const panel = within(container).getByRole('tabpanel');
      expect(panel).toHaveAttribute('id', PANEL_ID);
      const selectedTab = tabOfValue(list, PANEL_SELECTED);
      expect(panel).toHaveAttribute('aria-labelledby', selectedTab.id);
      expect(
        document.getElementById(panel.getAttribute('aria-labelledby') ?? ''),
        'the tab the panel is named by',
      ).toBe(selectedTab);
    },
  );

  it('emits no aria-controls and no tab id on either path when no panelId is supplied', () => {
    const { getAllByRole } = render(
      <>
        <MemoryRouter initialEntries={[`/hosts/h1/${PANEL_SELECTED}`]}>
          <Tabs items={ROUTED_TABS} value={PANEL_SELECTED} aria-label={TAB_LIST_LABEL} />
        </MemoryRouter>
        <Tabs items={SECTION_TABS} value={PANEL_SELECTED} aria-label={TAB_LIST_LABEL} />
      </>,
    );

    const lists = getAllByRole('tablist', { name: TAB_LIST_LABEL });
    expect(lists).toHaveLength(2);
    for (const list of lists) {
      const tabs = tabsOf(list);
      expect(tabs).toHaveLength(SECTION_TABS.length);
      for (const tab of tabs) {
        const name = tab.textContent ?? '';
        expect(tab.hasAttribute('aria-controls'), `aria-controls of ${name}`).toBe(false);
        expect(tab.hasAttribute('id'), `id of ${name}`).toBe(false);
      }
    }
  });
});

describe('Tabs activation', () => {
  it.each(SECTION_TABS)('$label: a click calls onChange with $value', ({ label, value }) => {
    const onChange = vi.fn();
    const { container } = render(
      <Tabs items={SECTION_TABS} value="services" onChange={onChange} aria-label={TAB_LIST_LABEL} />,
    );

    fireEvent.click(within(tablistOf(container)).getByRole('tab', { name: label }));

    expect(onChange).toHaveBeenCalledTimes(1);
    expect(onChange).toHaveBeenCalledWith(value);
  });

  it('renders a clickable tab when no onChange is supplied', () => {
    const { container } = render(
      <Tabs items={SECTION_TABS} value="metrics" aria-label={TAB_LIST_LABEL} />,
    );

    expect(() => {
      fireEvent.click(tabOfValue(tablistOf(container), 'containers'));
    }).not.toThrow();
  });

  it.each(ROVING_CASES)('$name', ({ key, from, to }) => {
    const onChange = vi.fn();
    const { container } = render(
      <ControlledTabs items={SECTION_TABS} initialValue={from} onChange={onChange} />,
    );
    const list = tablistOf(container);
    const sourceTab = tabOfValue(list, from);
    sourceTab.focus();
    expect(document.activeElement).toBe(sourceTab);

    // A handled key cancels the browser's own scrolling, so the list owns the move.
    expect(fireEvent.keyDown(sourceTab, { key })).toBe(false);

    expect(onChange).toHaveBeenCalledTimes(1);
    expect(onChange).toHaveBeenCalledWith(to);
    expect(document.activeElement).toBe(tabOfValue(list, to));

    // Selection follows focus, which leaves exactly one tab selected and tabbable.
    const targetTab = tabOfValue(list, to);
    expect(targetTab).toHaveAttribute('aria-selected', 'true');
    expect(targetTab.tabIndex).toBe(0);
    for (const tab of tabsOf(list)) {
      if (tab !== targetTab) {
        expect(tab).toHaveAttribute('aria-selected', 'false');
        expect(tab.tabIndex).toBe(-1);
      }
    }
  });

  it.each(NO_OP_CASES)('$name moves focus without a change', ({ key, selected, focused }) => {
    const onChange = vi.fn();
    const { container } = render(
      <Tabs items={SECTION_TABS} value={selected} onChange={onChange} aria-label={TAB_LIST_LABEL} />,
    );
    const list = tablistOf(container);
    const focusedTab = tabOfValue(list, focused);
    focusedTab.focus();

    expect(fireEvent.keyDown(focusedTab, { key })).toBe(false);

    expect(onChange).not.toHaveBeenCalled();
    expect(document.activeElement).toBe(tabOfValue(list, selected));
    expect(tabOfValue(list, selected)).toHaveAttribute('aria-selected', 'true');
    expect(tabOfValue(list, focused)).toHaveAttribute('aria-selected', 'false');
  });

  it('moves focus without a change when the only tab is its own neighbour', () => {
    const onChange = vi.fn();
    const { container } = render(
      <Tabs items={SINGLE_TAB} value="metrics" onChange={onChange} aria-label={TAB_LIST_LABEL} />,
    );
    const list = tablistOf(container);
    const only = tabOfValue(list, 'metrics');
    only.focus();

    for (const key of ['ArrowLeft', 'ArrowRight', 'Home', 'End']) {
      expect(fireEvent.keyDown(only, { key }), `key ${key}`).toBe(false);
      expect(document.activeElement, `focus after ${key}`).toBe(only);
    }
    expect(onChange).not.toHaveBeenCalled();
    expect(only).toHaveAttribute('aria-selected', 'true');
  });

  it.each(PASS_THROUGH_KEYS)(
    '$name is left to the browser: no preventDefault and no change',
    ({ key }) => {
      const onChange = vi.fn();
      const { container } = render(
        <Tabs
          items={SECTION_TABS}
          value="metrics"
          onChange={onChange}
          aria-label={TAB_LIST_LABEL}
        />,
      );
      const list = tablistOf(container);
      const metricsTab = tabOfValue(list, 'metrics');
      metricsTab.focus();

      // fireEvent returns false only when the handler cancelled the event.
      expect(fireEvent.keyDown(metricsTab, { key })).toBe(true);

      expect(onChange).not.toHaveBeenCalled();
      expect(document.activeElement).toBe(metricsTab);
      expect(metricsTab).toHaveAttribute('aria-selected', 'true');
      expect(frameOf(tabOfValue(list, 'containers')).style.backgroundColor).toBe('transparent');
    },
  );

  it.each(ROUTE_ROVING_CASES)(
    '$name on a routed list activates the link and the selection follows the location',
    ({ key, from, to }) => {
      const onChange = vi.fn();
      const { container } = renderRouteTabs(`/hosts/h1/${from}`, onChange);
      const list = tablistOf(container);
      const sourceTab = tabOfValue(list, from);
      sourceTab.focus();

      expect(fireEvent.keyDown(sourceTab, { key })).toBe(false);

      // Activation goes through the link's own click, so the router drives `value`
      // and `onChange` is never involved.
      expect(currentPath(container)).toBe(`/hosts/h1/${to}`);
      expect(onChange).not.toHaveBeenCalled();
      expect(tabOfValue(list, to)).toHaveAttribute('aria-selected', 'true');
      expect(tabOfValue(list, to).hasAttribute('aria-current'), 'aria-current').toBe(false);
      expect(tabOfValue(list, to).tabIndex).toBe(0);
      expect(tabOfValue(list, from)).toHaveAttribute('aria-selected', 'false');
      expect(document.activeElement).toBe(tabOfValue(list, to));
    },
  );
});

describe('Tabs content', () => {
  it.each(BADGE_CASES)('$name in the badge slot renders as "$text"', ({ badge, text, markup }) => {
    const items: TabItem[] = [{ value: 'metrics', label: 'Metrics', badge }];
    const { container } = render(
      <Tabs items={items} value="metrics" aria-label={TAB_LIST_LABEL} />,
    );
    const tab = onlyTab(tablistOf(container));

    expect(tab.textContent).toBe(`Metrics${text}`);
    expect(tab.querySelectorAll('em')).toHaveLength(markup ? 1 : 0);
    if (markup) {
      expect(tab.querySelector('em')?.textContent).toBe(text);
    }
  });

  it('renders a label node as markup inside the label span on both render paths', () => {
    const items: TabItem[] = [
      { value: 'metrics', label: <strong>CPU load</strong>, to: '/hosts/h1/metrics' },
      { value: 'services', label: <strong>Service health</strong> },
    ];
    const { container } = render(
      <MemoryRouter initialEntries={['/hosts/h1/metrics']}>
        <Tabs items={items} value="metrics" aria-label={TAB_LIST_LABEL} />
      </MemoryRouter>,
    );
    const list = tablistOf(container);

    for (const tab of tabsOf(list)) {
      const labelSpan = labelSpanOf(tab);
      // The label is not stringified: the caller's element is what renders, and it
      // is the label span around it that carries the selected/idle styling.
      expect(labelSpan.tagName).toBe('SPAN');
      expect(labelSpan.querySelectorAll('strong')).toHaveLength(1);
    }

    const selectedLabel = labelSpanOf(tabAt(list, 0));
    const idleLabel = labelSpanOf(tabAt(list, 1));
    expect(selectedLabel.textContent).toBe('CPU load');
    expect(selectedLabel.style.textDecoration).toBe('underline');
    expect(idleLabel.textContent).toBe('Service health');
    expect(idleLabel.style.textDecoration).toBe('none');
  });
});
