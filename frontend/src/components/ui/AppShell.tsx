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
 *   viewport on arrival.
 * - **The shell opens the one shared stream, so every screen can be told live
 *   from stale.** `useStream()` connects while a session is signed in, and this
 *   header renders what it reports — the first connect, a reconnect in
 *   progress, a refused ticket, a refused subscription, or an overflow the
 *   server announced with `stream.lagged` — as one sentence beside the session
 *   block. Screens keep only subscribing topics, and an operator on any route
 *   can tell whether the numbers in front of them are pushed or fallback-polled
 *   (plan 0.4.5, 0.7.5).
 * - **The sidebar and the content share one line only while the viewport can
 *   hold both.** The shell is a wrapping flex row whose content column asks for
 *   a basis derived from the spacing scale, so a narrow viewport gives the
 *   content a line of its own at full width instead of squeezing it beside the
 *   sidebar, and the sticky rail inside the sidebar keeps travelling the whole
 *   page while the two are side by side (see {@link SHELL_STYLE}).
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
import { NavLink, useLocation, useNavigate } from 'react-router';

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
 * names a segment this map does not hold and carries the bare product name.
 */
const ROUTE_SCREEN_NAMES: Readonly<Record<string, string>> = {
  [HOST_ROUTE_ROOT]: 'Hosts',
  logs: 'Logs',
  alerts: 'Alerts',
  topology: 'Topology',
  deployments: 'Deployments',
  uptime: 'Uptime',
  settings: 'Settings',
};

/**
 * The `document.title` for one pathname: "<Screen> — Fleetview" for a route the
 * map names, and the bare product name for a path it does not — the catch-all
 * not-found screen, which has no screen of its own to name. The query string is
 * not part of a pathname, so a filtered view keeps the title of the screen it
 * filters.
 */
function documentTitleForPath(pathname: string): string {
  const [firstSegment] = pathname.split('/').filter((segment) => segment !== '');
  if (firstSegment === undefined) {
    return `${FLEET_SCREEN_NAME}${TITLE_SEPARATOR}${BRAND_LABEL}`;
  }
  const screenName = ROUTE_SCREEN_NAMES[firstSegment];
  return screenName === undefined ? BRAND_LABEL : `${screenName}${TITLE_SEPARATOR}${BRAND_LABEL}`;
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
 * Styles — token references only (plan 0.6.5)
 * ========================================================================== */

/**
 * The page frame: the sidebar and the content column as one wrapping flex row.
 *
 * Side by side while the viewport can hold both, and wrapped the moment it
 * cannot: the content column's own basis (`CONTENT_BASIS`) plus the sidebar's
 * width no longer fit in one line, so the content takes a full-width line below
 * the sidebar instead of being squeezed into what is left beside it. A fixed
 * two-track grid held the sidebar's 136px track at every viewport and left the
 * content column 254px wide at 390px — narrower than a card — so tables scrolled
 * inside every panel and words broke mid-token. Wrapping derives from the
 * spacing scale, so no media query and no new breakpoint token is introduced
 * (plan 0.6.3, 0.6.5).
 *
 * `alignItems: 'stretch'` is what keeps the sidebar's sticky rail travelling the
 * whole page while the two sit side by side: the single line is as tall as the
 * content column, so the `<aside>` stretches to that height and the rail has
 * somewhere to stick. Once the content has wrapped below it, the sidebar's line
 * is only as tall as the sidebar itself, so sticky has no slack to travel and
 * the stacked sidebar scrolls away with the page instead of covering the
 * content. `alignContent: 'flex-start'` keeps the lines packed to the top rather
 * than spreading whatever spare height the shell has between them.
 *
 * `position: relative` is the containing block of the skip link.
 */
const SHELL_STYLE: CSSProperties = {
  position: 'relative',
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'stretch',
  alignContent: 'flex-start',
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
 * The sidebar: the shell's own-width column, painted the shell background, which
 * holds the sticky rail that carries the brand and the primary navigation.
 *
 * `minWidth: 'max-content'` keeps the column at the width of its longest link
 * and `flex: '0 0 auto'` keeps it there — it neither grows into the space the
 * content column leaves behind nor shrinks below its own labels. The sticky
 * position, the viewport height and the scroll belong to
 * {@link SIDEBAR_RAIL_STYLE} instead of to this element: the `<aside>` has to be
 * free to stretch to the shell row's height while the two columns sit side by
 * side (that height is the rail's travel range) and to be only as tall as the
 * rail once the content has wrapped below it. Separation from the content column
 * is the `shadows` token — the design layer exports no border-width token for
 * surfaces (plan 0.6.5).
 */
const SIDEBAR_STYLE: CSSProperties = {
  flex: '0 0 auto',
  minWidth: 'max-content',
  backgroundColor: colors.bg,
  boxShadow: shadows[1],
};

/**
 * The rail inside the sidebar: the brand and the `<nav>`, stuck to the top of
 * the viewport while the sidebar's column has height to travel.
 *
 * `maxHeight: '100vh'` rather than a fixed block size is deliberate both ways: a
 * rail that filled the viewport would keep the sidebar a viewport tall even on
 * the wrapped layout, where the sidebar sits above the content and must take
 * only its own height — the height is a viewport unit because the spacing scale
 * holds absolute lengths only. `overflowY: 'auto'` keeps every link reachable
 * when the rail is taller than the viewport, and `zIndex.sticky` is the design
 * layer's sticky layer, so the rail stays over the content it scrolls past
 * (plan 0.6.3).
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
  minWidth: 'max-content',
};

const BRAND_STYLE: CSSProperties = {
  paddingInline: space[3],
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.md,
  fontWeight: fontWeights.semibold,
  lineHeight: lineHeight.tight,
  whiteSpace: 'nowrap',
};

const NAV_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[1],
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
 * With the sidebar's own width beside it the shell row can hold both down to
 * about 648px; below that the column wraps onto a line of its own and grows to
 * the full viewport, which is what keeps cards readable at 390px.
 */
const CONTENT_BASIS = `${String(spacePx[8] * 8)}px`;

/**
 * The content column: header, banner and `<main>` stacked vertically.
 *
 * The flex basis states the width the column asks for before it wraps, while
 * `flexGrow` takes whatever is left on the wide layout and `flexShrink` lets the
 * column fit a viewport narrower than its basis. `minWidth: 0` is what keeps a
 * wide table or chart inside `<main>`, where it scrolls, rather than widening
 * the column past the shell.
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

/** Props of {@link SidebarLink}: one destination of the primary navigation. */
interface SidebarLinkProps {
  readonly to: string;
  readonly label: string;
}

/**
 * One sidebar destination. `NavLink` supplies the active state and, through its
 * own default, `aria-current="page"`; this component only maps the active and
 * hovered states onto tokens. Hover lives in component state because inline
 * styles cannot express `:hover`, the same technique `Button` uses.
 */
function SidebarLink({ to, label }: SidebarLinkProps): ReactElement {
  const [hovered, setHovered] = useState(false);

  return (
    <NavLink
      to={to}
      style={({ isActive }) => navLinkStyle(isActive, hovered)}
      onMouseEnter={() => {
        setHovered(true);
      }}
      onMouseLeave={() => {
        setHovered(false);
      }}
    >
      {label}
    </NavLink>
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
  // focus, so the keyboard path and the screen-reader position both move; the
  // viewport stays where the operator left it.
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
    <div style={SHELL_STYLE}>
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

      <aside style={SIDEBAR_STYLE}>
        <div style={SIDEBAR_RAIL_STYLE}>
          <span style={BRAND_STYLE}>{BRAND_LABEL}</span>
          <nav aria-label={NAV_LABEL} style={NAV_STYLE}>
            {navItems.map((item) => (
              <SidebarLink key={item.to} to={item.to} label={item.label} />
            ))}
            {nav}
          </nav>
        </div>
      </aside>

      <div style={CONTENT_STYLE}>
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
  );
}

/**
 * Default export alongside the named one: the folder's primitives are named
 * exports, and a default import resolves to the same component.
 */
export default AppShell;
