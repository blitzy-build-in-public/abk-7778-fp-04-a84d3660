/**
 * AppShell — the dashboard's frame: sidebar, header, fleet alert banner and the
 * routed content (plan 0.6.2, 0.6.5, 0.7.5).
 *
 * `router.tsx` mounts this as the guarded layout element around its `<Outlet/>`
 * and passes the fleet-wide firing banner through `alertBanner`, so the shell
 * owns the one piece of chrome every signed-in screen shares: the primary
 * navigation, the shared host scope selector, the live-updates notice, the
 * session block and the `<main>` landmark.
 *
 * What the shell gets right, and why:
 *
 * - **Settings is admin-only (plan 0.7.5).** The link is left out of the sidebar
 *   for an operator or a viewer rather than rendered as a link to a route the
 *   role cannot open, so no role is offered a control it cannot use. Every other
 *   screen is visible to all three roles, because `viewer+` may read each one.
 * - **The session block never guesses.** `useAuth()` is the single source of
 *   truth: a session still resolving shows a loading `StateMessage` instead of an
 *   empty gap, a signed-out shell shows neither a user nor a logout, and a
 *   refresh fault is surfaced rather than swallowed (plan 0.6.4, 0.14.1).
 * - **The logout control stays in place while the session resolves** and is
 *   disabled through the primitive's own `disabledReason`, so it explains itself
 *   instead of looking dead (plan 0.7.5).
 * - **The host scope comes from the URL, and a pick is a navigation.** The
 *   header's selector is controlled: its value is the host and section the
 *   current pathname names, and choosing a host navigates to that host's route
 *   rather than storing a selection no screen reads. The URL is therefore the
 *   single source of truth for "which host is this screen about" — a refresh or
 *   a shared link reopens the same host, and switching host from
 *   `/hosts/<id>/terminal` keeps the section, landing on the new host's
 *   terminal. Only the Host control renders in the header: the label filter and
 *   the host search are controls the screens that apply them own
 *   (`FleetOverviewPage` sends a label as `GET /hosts?label=` and filters its
 *   own rows by the search term), so a header copy of either would be a field
 *   whose value nothing consumes.
 * - **A route change is announced (plan 0.6.5, 0.9.2).** Navigating moves focus
 *   to the `<main>` landmark the skip link already targets, so the next Tab
 *   press continues inside the screen the operator asked for instead of back at
 *   the sidebar, and the same effect writes `document.title` from the
 *   pathname's first segment ("Alerts — Fleetview", "Hosts — Fleetview"), so
 *   the tab and the screen reader name the view in hand. The first render sets
 *   only the title: focus stays where the browser put it, so an initial deep
 *   link is not hijacked, and a query-string-only change moves nothing because
 *   the pathname is the effect's sole input. A route change the screen itself
 *   made keeps its own focus — a routed tab activated from the keyboard is
 *   still focused, and the landmark would take it off the tab the operator is
 *   arrowing through — so the move happens only when focus is not already
 *   inside `<main>`. The focus ring is left to the global `*:focus-visible`
 *   rule; nothing here suppresses or restates it, and the move uses
 *   `preventScroll` so the header above the landmark is not scrolled out of the
 *   viewport on arrival. That same effect resets the document scroll to the top
 *   on every real navigation, so a route change — a host opened from the fleet
 *   table, a host tab switch — starts at the top of its screen instead of
 *   inheriting the offset of the route before it.
 * - **The shell opens the one shared stream, so every screen can be told live
 *   from stale.** `useStream()` connects while a session is signed in, and this
 *   header renders what it reports — the first connect, a reconnect in
 *   progress, a refused ticket, a refused subscription, or an overflow the
 *   server announced with `stream.lagged` — as one sentence beside the session
 *   block. Screens keep only subscribing topics, and an operator on any route
 *   can tell whether the numbers in front of them are pushed or fallback-polled
 *   (plan 0.4.5, 0.7.5).
 * - **The navigation collapses on a narrow viewport.** Above the breakpoint the
 *   shell is one nowrap flex row: a fixed-width sidebar — its width derived
 *   from the spacing scale, never from its active label — carries the sticky
 *   rail beside the content column, and the row stretches the sidebar to the
 *   full shell height so its shadow never stops at content height. At or below
 *   the breakpoint the sidebar becomes a full-width top bar whose navigation is
 *   collapsed behind one "Menu" button and rendered only while open, so the
 *   header and the screen below it stay above the fold on a phone (see
 *   {@link SHELL_STYLE} and {@link NARROW_VIEWPORT_QUERY}).
 * - **One shared width bounds every screen.** The header, the banner and
 *   `<main>` sit inside the content frame, capped at twenty-four steps of the
 *   spacing scale and centred in the content column. A wide monitor therefore
 *   aligns the screen chrome and the screen body to the same column on every
 *   route, instead of each screen choosing a cap of its own (see
 *   {@link CONTENT_FRAME_STYLE}).
 *
 * Styling is inline `CSSProperties` built from `theme.ts` tokens only (plan
 * 0.6.5): no colour, length, radius, shadow or font literal is written here, and
 * no border width at all — the design layer exports no border-width token for
 * surfaces, so the sidebar and the header are separated from the content by
 * surface shading and a `shadows` token. The global `*:focus-visible` ring in
 * `styles/tokens.css` is never suppressed or restated, which is how the
 * sidebar's keyboard path stays perceivable.
 *
 * `HostScopeSelector` is the one feature module this file imports. It is a
 * deliberate folder-level cycle (features/fleet imports `components/ui`
 * primitives), kept at module scope and used only at render time: the selector is
 * never re-implemented here — the shell supplies its controlled `value` and
 * `onChange` — and `AlertBanner` arrives through the `alertBanner` prop rather
 * than an import so this file's dependency surface stays at the primitives it
 * renders. The host section names are mirrored rather than imported from
 * `HostDetailPage` for the same reason (see {@link HOST_ROUTE_SECTIONS}).
 */
import { useEffect, useRef, useState } from 'react';
import type { CSSProperties, ReactElement, ReactNode } from 'react';
import { Link, useLocation, useNavigate } from 'react-router';

import { HostScopeSelector } from '../../features/fleet/HostScopeSelector';
import type { FleetHostScope } from '../../features/fleet/HostScopeSelector';
import { useAuth } from '../../hooks/useAuth';
import { useStream } from '../../hooks/useStream';
import type { StreamLagState, StreamStatus } from '../../hooks/useStream';
import {
  colors,
  fonts,
  fontSizes,
  fontWeights,
  lineHeight,
  radii,
  shadows,
  space,
  spacePx,
  transition,
  zIndex,
} from '../../theme';
import { StatusBadge } from './Badge';
import { Button } from './Button';
import { StateMessage } from './StateMessage';

/* ============================================================================
 * Public contract
 * ========================================================================== */

/** Props of {@link AppShell}. */
export interface AppShellProps {
  /**
   * Additional navigation content rendered after the default items, inside the
   * sidebar's `<nav>`. It is an extra slot, not a replacement: the default links
   * always render.
   */
  nav?: ReactNode;
  /** The routed screen — `router.tsx` passes its `<Outlet/>`. */
  children: ReactNode;
  /**
   * Fleet-wide banner rendered directly under the header, e.g. the firing-alert
   * banner. Supplied by the router rather than imported.
   */
  alertBanner?: ReactNode;
}

/* ============================================================================
 * Navigation model and wording
 * ========================================================================== */

/** One sidebar link: its route, its label and whether only an admin may see it. */
interface ShellNavItem {
  readonly to: string;
  readonly label: string;
  /** Admin-only screens are hidden from other roles, never shown as dead links. */
  readonly adminOnly?: boolean;
}

/**
 * The dashboard's primary navigation in display order (plan 0.7.5). Settings is
 * the one admin-only screen, so it is the one entry carrying `adminOnly`.
 */
const NAV_ITEMS: readonly ShellNavItem[] = [
  { to: '/', label: 'Fleet' },
  { to: '/logs', label: 'Logs' },
  { to: '/alerts', label: 'Alerts' },
  { to: '/topology', label: 'Topology' },
  { to: '/deployments', label: 'Deployments' },
  { to: '/uptime', label: 'Uptime' },
  { to: '/settings', label: 'Settings', adminOnly: true },
];

/** The product name at the top of the sidebar. */
const BRAND_LABEL = 'Fleetview';

/** Accessible name of the primary navigation landmark. */
const NAV_LABEL = 'Primary';

/** The keyboard route past the sidebar into the content. */
const SKIP_LINK_LABEL = 'Skip to content';

/** Id of the `<main>` element the skip link targets. */
const MAIN_ID = 'fv-main';

/** Id of the primary navigation landmark the narrow-layout toggle controls. */
const NAV_ID = 'fv-primary-nav';

/** Visible label of the narrow-layout navigation toggle. */
const MENU_LABEL = 'Menu';

/** Shown while the session is unresolved — the same sentence the route guard uses. */
const CHECKING_SESSION_MESSAGE = 'Checking your session…';

/** Label of the session's logout action. */
const LOGOUT_LABEL = 'Log out';

/** Why the logout control is disabled while the session has not resolved. */
const LOGOUT_UNAVAILABLE_REASON = 'Waiting for the session to load';

/* ============================================================================
 * Host scope derived from the location
 * ========================================================================== */

/** First segment of every host detail route: `/hosts/<id>[/<section>]`. */
const HOST_ROUTE_ROOT = 'hosts';

/**
 * The six host sections, mirroring `TAB_SEGMENTS` in
 * `features/host/HostDetailPage.tsx`, which is where they are declared. The list
 * is repeated rather than imported because that module is the whole host screen
 * — its queries, its tabs and their panels — and importing it would pull all of
 * it into the shell's dependency surface.
 *
 * Drift is benign by construction: this set only decides whether a section
 * survives a host switch, and a segment it does not know sends the operator to
 * `/hosts/<id>`, which the route table serves as that host's index section — the
 * same fallback `HostDetailPage` applies to a segment it does not recognise.
 */
const HOST_ROUTE_SECTIONS: ReadonlySet<string> = new Set([
  'metrics',
  'containers',
  'services',
  'logs',
  'deployments',
  'terminal',
]);

/** What the current pathname says about the host the operator is looking at. */
interface HostLocationScope {
  /** Decoded host id of `/hosts/<id>[/<section>]`, or `null` off a host route. */
  readonly hostId: string | null;
  /** The validated section segment, or `null` when the path names none. */
  readonly section: string | null;
}

/**
 * Decode one path segment. A hand-edited or truncated URL can carry a malformed
 * escape (`%ZZ`), which `decodeURIComponent` throws on: an exception here would
 * take the whole shell down mid-render, so the raw segment stands in instead —
 * it is still the identity the path names.
 */
function decodePathSegment(segment: string): string {
  try {
    return decodeURIComponent(segment);
  } catch {
    return segment;
  }
}

/**
 * The host scope the current pathname names. The URL is the only input, so a
 * refresh, a shared link and a browser back step all show the host the path
 * names and no component state can drift out of step with the screen below.
 */
function hostLocationScope(pathname: string): HostLocationScope {
  const [root, rawHostId, rawSection] = pathname.split('/').filter((segment) => segment !== '');
  if (root !== HOST_ROUTE_ROOT || rawHostId === undefined) {
    return { hostId: null, section: null };
  }
  const decodedSection = rawSection === undefined ? null : decodePathSegment(rawSection);
  return {
    hostId: decodePathSegment(rawHostId),
    section:
      decodedSection !== null && HOST_ROUTE_SECTIONS.has(decodedSection) ? decodedSection : null,
  };
}

/* ============================================================================
 * Route title and route-change focus
 * ========================================================================== */

/** The screen name of the index route `/`, which names no first segment. */
const FLEET_SCREEN_NAME = 'Fleet';

/** Separator between the screen name and the product name in `document.title`. */
const TITLE_SEPARATOR = ' — ';

/**
 * Screen name per first pathname segment, mirroring the route table in
 * `router.tsx` (plan 0.7.5). The map is keyed on the first segment alone so a
 * deeper path — `/hosts/<id>/metrics`, `/hosts/<id>/terminal` — resolves to the
 * host screen its route family belongs to. `/hosts` with no id names the same
 * segment and so carries the same title, while the catch-all not-found route
 * names a segment this map does not hold and is titled with
 * {@link NOT_FOUND_SCREEN_NAME}.
 *
 * A `Map` rather than an object literal because a segment is the address's own
 * text: `/toString` names an inherited property on an object, which would title
 * the catch-all with a function's source instead of the not-found screen's name.
 */
const ROUTE_SCREEN_NAMES: ReadonlyMap<string, string> = new Map([
  [HOST_ROUTE_ROOT, 'Hosts'],
  ['logs', 'Logs'],
  ['alerts', 'Alerts'],
  ['topology', 'Topology'],
  ['deployments', 'Deployments'],
  ['uptime', 'Uptime'],
  ['settings', 'Settings'],
]);

/**
 * The screen name of the catch-all route: the screen the route table serves for
 * any address it does not name (plan 0.6.5, 0.14.1). Exported because
 * `router.tsx` renders it as that screen's level-1 heading as well as carrying
 * it in the title, so the heading and the tab cannot drift into two spellings of
 * one screen.
 */
export const NOT_FOUND_SCREEN_NAME = 'Page not found';

/**
 * The `document.title` for one pathname: "<Screen> — Fleetview" for a route the
 * map names, and "<not-found screen> — Fleetview" for a path it does not, which
 * is the catch-all route `router.tsx` serves: the tab then names the screen the
 * operator is looking at instead of keeping `index.html`'s bare product name.
 * The index route names no first segment and carries the fleet screen's name.
 * The query string is not part of a pathname, so a filtered view keeps the title
 * of the screen it filters.
 */
function documentTitleForPath(pathname: string): string {
  const [firstSegment] = pathname.split('/').filter((segment) => segment !== '');
  if (firstSegment === undefined) {
    return `${FLEET_SCREEN_NAME}${TITLE_SEPARATOR}${BRAND_LABEL}`;
  }
  const screenName = ROUTE_SCREEN_NAMES.get(firstSegment) ?? NOT_FOUND_SCREEN_NAME;
  return `${screenName}${TITLE_SEPARATOR}${BRAND_LABEL}`;
}

/* ============================================================================
 * Live-updates notice wording
 * ========================================================================== */

/** Shown while the first connection attempt is still minting its ticket. */
const STREAM_CONNECTING_MESSAGE = 'Connecting live updates…';

/** Shown while the socket is down and a backoff timer is pending. */
const STREAM_RECONNECTING_MESSAGE = 'Live updates disconnected — reconnecting…';

/**
 * The floor of the refused-stream wording: the hook explains every stop it
 * causes itself, so this sentence only stands in if a refused stream ever
 * arrives without a reason.
 */
const STREAM_UNAVAILABLE_MESSAGE = 'Live updates are unavailable.';

/** What every overflow sentence opens with: the data on screen may be wrong. */
const STREAM_STALE_PREFIX = 'View may be stale';

/**
 * The sentence for the server's `stream.lagged` report, or `null` while nothing
 * has been dropped.
 *
 * A `stream.lagged` envelope carries the count the server dropped, so the
 * operator sees the size of the gap rather than a generic warning. The hook
 * still records an overflow whose `dropped` count was missing or not a finite
 * number, so the count-less case says that updates were dropped without
 * inventing a number for them.
 */
function lagNoticeMessage(lagged: StreamLagState): string | null {
  if (lagged.count === 0) {
    return null;
  }
  if (lagged.dropped > 0) {
    const unit = lagged.dropped === 1 ? 'update' : 'updates';
    return `${STREAM_STALE_PREFIX} — ${lagged.dropped} ${unit} dropped`;
  }
  return `${STREAM_STALE_PREFIX} — live updates were dropped`;
}

/**
 * The one sentence the header shows about the shared stream, or `null` when the
 * operator has nothing to be told: no session is signed in (idle), or the
 * socket is open and has dropped nothing.
 *
 * The switch is exhaustive over `StreamStatus`, so a status the hook gains
 * later fails to compile here rather than falling through to silence — a state
 * the operator cannot see is exactly the silent failure this notice exists to
 * prevent (plan 0.14.1).
 */
function streamNoticeMessage(
  status: StreamStatus,
  error: string | null,
  lagged: StreamLagState,
): string | null {
  switch (status) {
    case 'idle':
      return null;
    case 'connecting':
      return STREAM_CONNECTING_MESSAGE;
    case 'reconnecting':
      return STREAM_RECONNECTING_MESSAGE;
    case 'open': {
      const lagNotice = lagNoticeMessage(lagged);
      if (lagNotice !== null) {
        return lagNotice;
      }
      // An open socket can still refuse a request: a subscribe past the
      // connection's topic cap is recorded in `lastError` while the link stays
      // up. It is shown rather than swallowed, because the screen that asked
      // would otherwise believe it holds a subscription it never got.
      return error;
    }
    case 'error':
      return error ?? STREAM_UNAVAILABLE_MESSAGE;
    default: {
      // The switch is exhaustive over the union, so a new stream status is a
      // compile error until it has a sentence of its own.
      const exhaustiveCheck: never = status;
      return exhaustiveCheck;
    }
  }
}

/* ============================================================================
 * Narrow-viewport layout
 * ========================================================================== */

/**
 * The narrow-layout breakpoint sits one pixel below twelve 64px spacing steps
 * (768px): the width at which the fixed sidebar plus the content column's
 * eight-step basis no longer fit side by side, so the shell switches to its
 * stacked top-bar layout. Derived from the spacing scale rather than written as
 * a bare length (plan 0.6.3, 0.6.5).
 */
const NARROW_VIEWPORT_MAX_WIDTH_PX = spacePx[8] * 12 - 1;

/** The media query the shell matches to choose its narrow layout. */
const NARROW_VIEWPORT_QUERY = `(max-width: ${String(NARROW_VIEWPORT_MAX_WIDTH_PX)}px)`;

/**
 * Whether the viewport is narrow enough for the collapsed top-bar layout.
 *
 * State starts from `matchMedia`'s synchronous answer so a narrow screen never
 * paints the desktop layout first, and the effect subscribes to `change` so a
 * resize moves the shell between the two layouts without a reload. A host that
 * answers the query false — including the test setup, which pins every viewport
 * query to no match — renders the desktop layout.
 */
function useNarrowViewport(): boolean {
  const [narrow, setNarrow] = useState<boolean>(
    () => window.matchMedia(NARROW_VIEWPORT_QUERY).matches,
  );

  useEffect(() => {
    const media = window.matchMedia(NARROW_VIEWPORT_QUERY);
    const handleChange = (event: MediaQueryListEvent): void => {
      setNarrow(event.matches);
    };
    media.addEventListener('change', handleChange);
    return () => {
      media.removeEventListener('change', handleChange);
    };
  }, []);

  return narrow;
}

/* ============================================================================
 * Styles — token references only (plan 0.6.5)
 * ========================================================================== */

/**
 * The desktop page frame: the fixed sidebar and the content column as one
 * nowrap flex row, used above the narrow breakpoint.
 *
 * The row never wraps: below the breakpoint the layout itself changes to a top
 * bar rather than letting the content fall under an uncollapsed sidebar, so the
 * header and the screen below it stay inside the first viewport.
 *
 * `alignItems: 'stretch'` makes the `<aside>` as tall as the row — which is at
 * least the shell's `minHeight: '100%'` — so on a short page the sidebar and its
 * shadow run the full viewport height instead of stopping at content height and
 * leaving a stray line across the sidebar. It also gives the sticky rail its
 * travel range: the rail sticks to the viewport top while the content column
 * scrolls past it (plan 0.6.3, 0.6.5).
 *
 * `position: relative` is the containing block of the skip link.
 */
const SHELL_STYLE: CSSProperties = {
  position: 'relative',
  display: 'flex',
  flexWrap: 'nowrap',
  alignItems: 'stretch',
  minHeight: '100%',
  backgroundColor: colors.bg,
  color: colors.text,
  fontFamily: fonts.body,
};

/**
 * The narrow page frame (at or below {@link NARROW_VIEWPORT_QUERY}): the top bar
 * and the content column stacked in one full-width column. The shell still
 * fills the viewport height so the top bar and the page share one background,
 * and `alignItems: 'stretch'` keeps the bar full width.
 */
const SHELL_NARROW_STYLE: CSSProperties = {
  position: 'relative',
  display: 'flex',
  flexDirection: 'column',
  alignItems: 'stretch',
  minHeight: '100%',
  backgroundColor: colors.bg,
  color: colors.text,
  fontFamily: fonts.body,
};

/**
 * The skip link sits over the top-left of the shell at zero opacity and takes no
 * pointer events until keyboard focus reveals it; the design layer has no
 * visually-hidden class, and every length here is a spacing token.
 */
const SKIP_LINK_BASE_STYLE: CSSProperties = {
  position: 'absolute',
  insetBlockStart: space[2],
  insetInlineStart: space[2],
  zIndex: zIndex.toast,
  paddingBlock: space[1],
  paddingInline: space[3],
  borderRadius: radii.sm,
  backgroundColor: colors.surface,
  color: colors.link,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.tight,
  boxShadow: shadows[2],
};

/**
 * The desktop sidebar: the fixed-width column, painted the shell background,
 * which holds the sticky rail that carries the brand and the primary
 * navigation.
 *
 * Its inline size is derived from the spacing scale — two 64px steps plus one
 * 24px step (152px) — and written as a fixed size instead of
 * `minWidth: 'max-content'`, so the column is the same width on every route:
 * an auto-sized column widened by the few pixels the active link's semibold
 * weight adds, shifting the content beside it on each navigation. The sticky
 * position, the viewport height and the scroll belong to
 * {@link SIDEBAR_RAIL_STYLE}; this element stretches to the shell row's height
 * through the shell's `alignItems: 'stretch'`, which keeps the shadow running
 * to the viewport bottom on a short page and gives the rail its travel range.
 * Separation from the content column is the `shadows` token — the design layer
 * exports no border-width token for surfaces (plan 0.6.5).
 */
const SIDEBAR_STYLE: CSSProperties = {
  flex: '0 0 auto',
  inlineSize: `calc(${space[8]} * 2 + ${space[5]})`,
  backgroundColor: colors.bg,
  boxShadow: shadows[1],
};

/**
 * The rail inside the desktop sidebar: the brand and the `<nav>`, stuck to the
 * top of the viewport while the sidebar's column has height to travel.
 *
 * `maxHeight: '100vh'` bounds the rail to the viewport — the height is a
 * viewport unit because the spacing scale holds absolute lengths only — and
 * `overflowY: 'auto'` keeps every link reachable when the rail is taller than
 * the viewport. `zIndex.sticky` is the design layer's sticky layer, so the rail
 * stays over the content it scrolls past (plan 0.6.3).
 */
const SIDEBAR_RAIL_STYLE: CSSProperties = {
  position: 'sticky',
  top: 0,
  zIndex: zIndex.sticky,
  display: 'flex',
  flexDirection: 'column',
  gap: space[4],
  paddingBlock: space[4],
  paddingInline: space[3],
  maxHeight: '100vh',
  overflowY: 'auto',
};

/**
 * The narrow-layout sidebar: a full-width top bar painted the shell background,
 * separated from the content below it by the same shadow the desktop sidebar
 * draws at its inline edge. The navigation stacks under the bar row only while
 * the menu toggle holds it open (see {@link SIDEBAR_BAR_STYLE} and
 * {@link NAV_NARROW_STYLE}).
 */
const SIDEBAR_NARROW_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  width: '100%',
  backgroundColor: colors.bg,
  boxShadow: shadows[1],
};

/**
 * The single row at the top of the narrow sidebar: the brand on the inline
 * start and the Menu toggle on the inline end, padded on the spacing scale so
 * the bar sits on the same two-step gutter the header and `<main>` use.
 */
const SIDEBAR_BAR_STYLE: CSSProperties = {
  display: 'flex',
  alignItems: 'center',
  justifyContent: 'space-between',
  gap: space[3],
  paddingBlock: space[3],
  paddingInline: space[5],
};

/** The brand's type treatment, shared by the desktop rail and the narrow bar. */
const BRAND_BASE_STYLE: CSSProperties = {
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.md,
  fontWeight: fontWeights.semibold,
  lineHeight: lineHeight.tight,
  whiteSpace: 'nowrap',
};

/**
 * The brand inside the desktop rail: the rail's own inline padding already
 * indents it, so it takes the same `space[3]` inset the nav links do and its
 * text lines up with theirs.
 */
const BRAND_STYLE: CSSProperties = {
  ...BRAND_BASE_STYLE,
  paddingInline: space[3],
};

const NAV_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[1],
};

/**
 * The expanded navigation under the narrow top bar: the same stacked links,
 * inset to the bar's `space[5]` gutter and ending above the content with a
 * `space[3]` bottom padding so the last link does not touch the shadow edge.
 */
const NAV_NARROW_STYLE: CSSProperties = {
  ...NAV_STYLE,
  paddingInline: space[5],
  paddingBottom: space[3],
};

const NAV_LINK_BASE_STYLE: CSSProperties = {
  display: 'block',
  paddingBlock: space[2],
  paddingInline: space[3],
  borderRadius: radii.sm,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.tight,
  textDecoration: 'none',
  whiteSpace: 'nowrap',
  transition: `background-color ${transition}, color ${transition}`,
};

/**
 * The narrowest comfortable content column, from the spacing scale: eight 64px
 * steps (512). Written as a multiple of the scale rather than a bare length, the
 * same derivation `TopologyPage` uses for its columns (plan 0.6.3, plan 0.6.5).
 * With the fixed sidebar beside it the desktop row holds both down to the
 * narrow breakpoint; at or below it the stacked layout gives the column the
 * full viewport width instead.
 */
const CONTENT_BASIS = `${String(spacePx[8] * 8)}px`;

/**
 * The content column: the shared content frame stacked in one column.
 *
 * The flex basis states the width the column asks for on the desktop row, while
 * `flexGrow` takes whatever is left beside the fixed sidebar and `flexShrink`
 * lets the column fit a viewport narrower than its basis; in the narrow layout
 * the column is the shell's full width. `minWidth: 0` is what keeps a wide table
 * or chart inside `<main>`, where it scrolls, rather than widening the column
 * past the shell.
 */
const CONTENT_STYLE: CSSProperties = {
  flexGrow: 1,
  flexShrink: 1,
  flexBasis: CONTENT_BASIS,
  display: 'flex',
  flexDirection: 'column',
  minWidth: 0,
  backgroundColor: colors.bg,
};

/**
 * The one readable-width frame every screen shares: the header, the banner and
 * `<main>` are laid out inside it, so the shell's chrome and the screen below it
 * align at the same width from screen to screen.
 *
 * Twenty-four 64px steps of the spacing scale is the one readable-width cap the
 * shell applies to every screen, so no screen picks a cap of its own and the
 * header, the banner and the body stay aligned to one column.
 * `marginInline: 'auto'` centres the frame in the content column, so a viewport
 * wider than the frame carries the same gutter on each side instead of stretching
 * the columns inside it; the header and `<main>` keep their `space[5]` padding,
 * so the content sits `space[5]` inside the frame on every screen. `minWidth: 0`
 * lets a wide table or chart scroll inside `<main>` instead of widening the
 * frame.
 */
const CONTENT_FRAME_STYLE: CSSProperties = {
  width: '100%',
  maxInlineSize: `calc(${space[8]} * 24)`,
  marginInline: 'auto',
  display: 'flex',
  flexDirection: 'column',
  flex: '1 1 auto',
  minWidth: 0,
};

const HEADER_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  gap: space[3],
  paddingBlock: space[3],
  paddingInline: space[5],
  minWidth: 0,
  backgroundColor: colors.surface,
  boxShadow: shadows[1],
};

/** Pushes the session block to the inline end of the header. */
const HEADER_SPACER_STYLE: CSSProperties = {
  flex: '1 1 auto',
};

const SESSION_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  gap: space[3],
  minWidth: 0,
};

const EMAIL_STYLE: CSSProperties = {
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.tight,
  maxWidth: '100%',
  overflowWrap: 'break-word',
};

/*
 * The typography every one-line notice in the header shares. The session's own
 * fault and the live-updates notice sit side by side in the same row, so they
 * wrap identically and neither can push the header's flex row past the viewport.
 */
const HEADER_NOTICE_STYLE: CSSProperties = {
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.normal,
  maxWidth: '100%',
  overflowWrap: 'break-word',
};

/*
 * A refresh fault keeps the session signed in and records the sentence in
 * `lastError` (useAuth). It is shown inline here, in `colors.criticalText`: the
 * token file documents that tone as the readable critical tone on the dark
 * surfaces, while `colors.critical` is the status fill and measures 2.76:1 as
 * text. The wording is the session store's own, never a token, a payload or a
 * URL. No retry is offered beside it because the session store's own refresh
 * timer and the API client's transparent refresh are what heal this fault, and a
 * `logout` here would end a session that is still valid.
 */
const SESSION_ERROR_STYLE: CSSProperties = {
  ...HEADER_NOTICE_STYLE,
  color: colors.criticalText,
};

/*
 * The live-updates notice while the stream is degraded — the first connect, a
 * reconnect in flight, or an overflow the server reported. Live data is not
 * arriving, so the tone is the readable warning tone: the token file documents
 * `colors.warningText` as the warning tone for text on these dark surfaces
 * (10.69:1 on `bg`, 8.76:1 on `surface`), where the status fill
 * `colors.warning` measures 3.56:1 as text.
 */
const STREAM_DEGRADED_STYLE: CSSProperties = {
  ...HEADER_NOTICE_STYLE,
  color: colors.warningText,
};

/*
 * The live-updates notice once the stream has stopped on a refusal — a refused
 * ticket, an expired session: nothing more will arrive without the operator, so
 * the tone is critical. `colors.criticalText` is the readable critical tone on
 * these dark surfaces (5.29:1 on `surface`), where the status fill
 * `colors.critical` measures 2.76:1 as text.
 */
const STREAM_STOPPED_STYLE: CSSProperties = {
  ...HEADER_NOTICE_STYLE,
  color: colors.criticalText,
};

/**
 * The routed content. `minWidth: 0` and `overflowX: 'auto'` keep a wide table or
 * chart inside this column — it scrolls here instead of widening the shell's
 * content line past the viewport.
 */
const MAIN_STYLE: CSSProperties = {
  flex: '1 1 auto',
  minWidth: 0,
  padding: space[5],
  overflowX: 'auto',
};

/* ============================================================================
 * Components
 * ========================================================================== */

/**
 * Styles of one sidebar link for its active and hovered states. The current
 * route is filled with `colors.surface` and painted `colors.text`; every other
 * link rests on `colors.textMuted` and is filled the same way under the pointer,
 * so a hover previews the active treatment and weight is the one difference.
 */
function navLinkStyle(isActive: boolean, hovered: boolean): CSSProperties {
  const highlighted = isActive || hovered;
  return {
    ...NAV_LINK_BASE_STYLE,
    backgroundColor: highlighted ? colors.surface : 'transparent',
    color: highlighted ? colors.text : colors.textMuted,
    fontWeight: isActive ? fontWeights.semibold : fontWeights.regular,
  };
}

/**
 * Whether a sidebar destination owns the screen the current pathname names.
 *
 * Fleet (`to === '/'`) owns the host detail routes as well as its own index:
 * `/hosts/<id>` and `/hosts/<id>/<section>` are opened from the fleet table and
 * read as the fleet section of the navigation, so a host screen fills the Fleet
 * link instead of leaving every destination resting. Every other destination
 * owns its own path and the paths beneath it, so a nested screen keeps its
 * section marked.
 *
 * Compared on whole segments rather than with a bare `startsWith`: a path like
 * `/logs-archive` names a different screen and must not light up Logs. This is
 * the shell's own rule, not `NavLink`'s prefix match, which reads `to="/"` as
 * an empty prefix that no path but `/` satisfies.
 */
function navDestinationIsActive(to: string, pathname: string): boolean {
  if (to === '/') {
    return (
      pathname === '/' ||
      pathname === `/${HOST_ROUTE_ROOT}` ||
      pathname.startsWith(`/${HOST_ROUTE_ROOT}/`)
    );
  }
  return pathname === to || pathname.startsWith(`${to}/`);
}

/** Props of {@link SidebarLink}: one destination of the primary navigation. */
interface SidebarLinkProps {
  readonly to: string;
  readonly label: string;
  /** Called when the link is activated, so the narrow menu can close. */
  readonly onNavigate?: () => void;
}

/**
 * One sidebar destination. The active state is derived here from the pathname
 * and published as `aria-current="page"` alongside the active styling, so the
 * visual fill and the state a screen reader announces are the same answer.
 * `Link` rather than `NavLink`: `NavLink` writes its own `aria-current` from its
 * route match after spreading the props it was given, so it would both overwrite
 * the state computed here and refuse to treat `/hosts/<id>` as part of Fleet
 * (the same trap `Tabs` documents for its routed tabs). Hover lives in component
 * state because inline styles cannot express `:hover`, the same technique
 * `Button` uses.
 */
function SidebarLink({ to, label, onNavigate }: SidebarLinkProps): ReactElement {
  const [hovered, setHovered] = useState(false);
  const { pathname } = useLocation();
  const active = navDestinationIsActive(to, pathname);

  return (
    <Link
      to={to}
      aria-current={active ? 'page' : undefined}
      style={navLinkStyle(active, hovered)}
      onMouseEnter={() => {
        setHovered(true);
      }}
      onMouseLeave={() => {
        setHovered(false);
      }}
      onClick={onNavigate}
    >
      {label}
    </Link>
  );
}

/** Props of {@link NarrowSidebar}: the role-filtered links and the extra slot. */
interface NarrowSidebarProps {
  readonly navItems: readonly ShellNavItem[];
  readonly nav?: ReactNode;
}

/**
 * The narrow-layout sidebar: a full-width top bar carrying the brand and one
 * `Menu` toggle, with the primary navigation collapsed until the toggle opens
 * it.
 *
 * Mounted only while the viewport is narrow and keyed by the pathname by its
 * caller, so a route change remounts it collapsed and a switch back from the
 * desktop layout mounts it collapsed too: the open menu is a transient
 * disclosure, never state that outlives the screen or layout it was opened
 * over. While collapsed the `<nav>` is not rendered at all, so its links leave
 * the tab order and the bar takes only the height of its one row, keeping the
 * header's host picker and the screen below inside the first viewport.
 */
function NarrowSidebar({ navItems, nav }: NarrowSidebarProps): ReactElement {
  const [menuOpen, setMenuOpen] = useState(false);

  const closeMenu = (): void => {
    setMenuOpen(false);
  };

  return (
    <aside style={SIDEBAR_NARROW_STYLE}>
      <div style={SIDEBAR_BAR_STYLE}>
        <span style={BRAND_BASE_STYLE}>{BRAND_LABEL}</span>
        <Button
          variant="ghost"
          size="sm"
          aria-expanded={menuOpen}
          aria-controls={NAV_ID}
          onClick={() => {
            setMenuOpen((open) => !open);
          }}
        >
          {MENU_LABEL}
        </Button>
      </div>
      {menuOpen ? (
        <nav id={NAV_ID} aria-label={NAV_LABEL} style={NAV_NARROW_STYLE}>
          {navItems.map((item) => (
            <SidebarLink key={item.to} to={item.to} label={item.label} onNavigate={closeMenu} />
          ))}
          {nav}
        </nav>
      ) : null}
    </aside>
  );
}

/**
 * The frame around every signed-in screen: the primary navigation, the shared
 * host scope selector, the live-updates notice, the session block, the fleet
 * banner and `<main>`.
 */
export function AppShell({ nav, children, alertBanner }: AppShellProps): ReactElement {
  const { status, user, logout, isAdmin, lastError } = useAuth();
  const {
    status: streamStatus,
    lastError: streamError,
    lagged: streamLagged,
  } = useStream();
  const location = useLocation();
  const navigate = useNavigate();
  const narrow = useNarrowViewport();
  const [skipLinkVisible, setSkipLinkVisible] = useState(false);
  const mainRef = useRef<HTMLElement>(null);
  // The pathname the shell last announced, or `null` until the first effect has
  // run: that is how a navigation is told apart from the initial render, whose
  // focus belongs to the browser rather than to the shell.
  const announcedPathnameRef = useRef<string | null>(null);

  // Announce every route change: the tab names the screen in hand and focus
  // moves to the `<main>` landmark the skip link already targets, so the next
  // Tab press continues inside the new screen rather than back at the sidebar.
  // `pathname` is the effect's only input, so a query-string-only change — a
  // link that filters the screen already on view — moves nothing, and the first
  // render sets the title without stealing the focus an initial deep link has.
  // The global `*:focus-visible` ring is left untouched: focusing the landmark
  // relies on `tabIndex={-1}`, not on suppressing a ring.
  //
  // `preventScroll` because `<main>` sits below the header and the alert banner
  // in normal flow: the browser's default scroll-into-view on focus would drag
  // the header's host picker, session block and log-out control out of the
  // viewport by their own height on every navigation. The landmark still takes
  // focus, so the keyboard path and the screen-reader position both move.
  //
  // The document scroll is therefore reset explicitly, below: with the focus
  // move suppressed, nothing else would bring the new route to the top, so a
  // host opened from the fleet table would arrive mid-page with its header and
  // tab bar off-screen, and a host tab switch would inherit the offset of the
  // tab it left. The reset runs on every real navigation — sidebar link, host
  // picker, host tab, browser back/forward — wherever focus landed. The first
  // render and a query-string-only change return before it, so an initial deep
  // link keeps the browser's own scroll restoration and a filtered view keeps
  // its place.
  useEffect(() => {
    document.title = documentTitleForPath(location.pathname);

    if (announcedPathnameRef.current === null) {
      announcedPathnameRef.current = location.pathname;
      return;
    }
    if (announcedPathnameRef.current === location.pathname) {
      return;
    }
    announcedPathnameRef.current = location.pathname;

    window.scrollTo(0, 0);

    // A route change the screen itself caused has already put focus where it
    // belongs: a routed tab activated from the keyboard focuses the tab it
    // selected in its own effect, which runs before this one because children
    // commit before the shell. Taking focus back to the landmark would leave
    // the operator unable to arrow to the next tab, so the landmark only takes
    // focus when focus is not already inside the content. A sidebar link, the
    // header's host picker and the browser's back button all leave focus
    // outside `<main>` — or nowhere, once the focused element unmounts — and
    // are the navigations this announcement is for.
    const main = mainRef.current;
    const focusedElement = document.activeElement;
    if (main === null || focusedElement === null || !main.contains(focusedElement)) {
      main?.focus({ preventScroll: true });
    }
  }, [location.pathname]);

  // Only an authenticated session has an identity to show: `user` can carry the
  // previous session's user for a moment while `status` is not `authenticated`,
  // and the shell must never paint a signed-out visitor as signed in.
  const signedInUser = status === 'authenticated' ? user : null;
  const authenticated = signedInUser !== null;

  // The URL is the single source of truth for the host scope: the selector
  // renders the host this path names and a pick is a navigation, so nothing
  // here holds a selection that could disagree with the screen underneath.
  const hostScope = hostLocationScope(location.pathname);

  const handleHostScopeChange = (next: FleetHostScope): void => {
    if (next.hostId === null) {
      // "All hosts" is the fleet overview: no host route names a fleet-wide
      // scope, so the picker returns to the root.
      void navigate('/');
      return;
    }
    const encodedHostId = encodeURIComponent(next.hostId);
    // The section the operator is on travels with the host, so switching host
    // from one host's Terminal tab lands on the next host's Terminal tab rather
    // than back at its index section. An unknown section resolved to `null`
    // above, and `/hosts/<id>` opens the host's index section.
    void navigate(
      hostScope.section === null
        ? `/hosts/${encodedHostId}`
        : `/hosts/${encodedHostId}/${hostScope.section}`,
    );
  };

  const streamNotice = streamNoticeMessage(streamStatus, streamError, streamLagged);

  // Settings is hidden from a role that cannot open it rather than rendered as a
  // link the route guard would refuse (plan 0.7.5).
  const navItems = NAV_ITEMS.filter((item) => item.adminOnly !== true || isAdmin);

  return (
    <div style={narrow ? SHELL_NARROW_STYLE : SHELL_STYLE}>
      {/*
       * The keyboard route past the sidebar: first in the tab order, invisible
       * and inert until it takes focus, then painted over the shell.
       */}
      <a
        href={`#${MAIN_ID}`}
        style={{
          ...SKIP_LINK_BASE_STYLE,
          opacity: skipLinkVisible ? 1 : 0,
          pointerEvents: skipLinkVisible ? 'auto' : 'none',
        }}
        onFocus={() => {
          setSkipLinkVisible(true);
        }}
        onBlur={() => {
          setSkipLinkVisible(false);
        }}
        onClick={() => {
          setSkipLinkVisible(false);
        }}
      >
        {SKIP_LINK_LABEL}
      </a>

      {narrow ? (
        <NarrowSidebar key={location.pathname} navItems={navItems} nav={nav} />
      ) : (
        <aside style={SIDEBAR_STYLE}>
          <div style={SIDEBAR_RAIL_STYLE}>
            <span style={BRAND_STYLE}>{BRAND_LABEL}</span>
            <nav id={NAV_ID} aria-label={NAV_LABEL} style={NAV_STYLE}>
              {navItems.map((item) => (
                <SidebarLink key={item.to} to={item.to} label={item.label} />
              ))}
              {nav}
            </nav>
          </div>
        </aside>
      )}

      <div style={CONTENT_STYLE}>
        {/*
         * One shared frame bounds the readable column: the header, the
         * fleet-wide banner and the routed screen all sit inside it, so every
         * screen aligns to the same width instead of each choosing its own cap.
         */}
        <div style={CONTENT_FRAME_STYLE}>
          <header style={HEADER_STYLE}>
            {/*
             * Only the Host control renders in the header. The label filter and
             * the host search are applied by the screens that own them
             * (`FleetOverviewPage` sends a label as `GET /hosts?label=` and
             * filters its own rows by the search term), so a header copy of
             * either would be a control whose value nothing consumes. The scope
             * itself is controlled from the location: the picker renders the host
             * the URL names, and a pick navigates.
             */}
            <HostScopeSelector
              compact
              showLabel={false}
              showSearch={false}
              value={{ hostId: hostScope.hostId, label: null, search: '' }}
              onChange={handleHostScopeChange}
            />
            <div style={HEADER_SPACER_STYLE} />
            <div style={SESSION_STYLE}>
              {status === 'unknown' ? (
                <StateMessage kind="loading" message={CHECKING_SESSION_MESSAGE} />
              ) : null}

              {signedInUser === null ? null : (
                <>
                  <span style={EMAIL_STYLE}>{signedInUser.email}</span>
                  {/*
                   * Every role takes the neutral tone. Role is an administrative
                   * fact about the session, never a health signal, and plan 0.7.5
                   * reserves the status fills for status — a red badge always means
                   * something is wrong. An operator is not a warning and an admin is
                   * not "up", so the label carries the role and the fill carries no
                   * state at all.
                   */}
                  <StatusBadge tone="neutral" label={signedInUser.role} />
                </>
              )}

              {lastError === null ? null : (
                <span role="alert" style={SESSION_ERROR_STYLE}>
                  {lastError}
                </span>
              )}

              {/*
               * The shared stream's state, when there is something to say. Only
               * the refused states — a rejected ticket, an expired session — are
               * an alert: they will not recover on their own and the operator has
               * to act. A connect, a reconnect in flight and an overflow the
               * server reported are announced politely, so a notice arriving
               * mid-sentence does not interrupt. The tone follows how far the
               * stream has fallen: critical once it has stopped, the readable
               * warning tone while it is degraded.
               */}
              {streamNotice === null ? null : (
                <span
                  role={streamStatus === 'error' ? 'alert' : 'status'}
                  aria-live={streamStatus === 'error' ? undefined : 'polite'}
                  style={
                    streamStatus === 'error' ? STREAM_STOPPED_STYLE : STREAM_DEGRADED_STYLE
                  }
                >
                  {streamNotice}
                </span>
              )}

              {status === 'anonymous' ? null : (
                <Button
                  variant="ghost"
                  size="sm"
                  disabled={!authenticated}
                  disabledReason={authenticated ? undefined : LOGOUT_UNAVAILABLE_REASON}
                  onClick={() => {
                    void logout();
                  }}
                >
                  {LOGOUT_LABEL}
                </Button>
              )}
            </div>
          </header>

          {alertBanner}

          <main ref={mainRef} id={MAIN_ID} tabIndex={-1} style={MAIN_STYLE}>
            {children}
          </main>
        </div>
      </div>
    </div>
  );
}

/**
 * Default export alongside the named one: the folder's primitives are named
 * exports, and a default import resolves to the same component.
 */
export default AppShell;
