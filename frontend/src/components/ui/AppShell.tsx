/**
 * AppShell — the dashboard's frame: sidebar, header, fleet alert banner and the
 * routed content (plan 0.6.2, 0.6.5, 0.7.5).
 *
 * `router.tsx` mounts this as the guarded layout element around its `<Outlet/>`
 * and passes the fleet-wide firing banner through `alertBanner`, so the shell
 * owns the one piece of chrome every signed-in screen shares: the primary
 * navigation, the shared host scope selector, the session block and the `<main>`
 * landmark.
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
 * never re-implemented here, and `AlertBanner` arrives through the `alertBanner`
 * prop rather than an import so this file's dependency surface stays at the
 * primitives it renders.
 */
import { useState } from 'react';
import type { CSSProperties, ReactElement, ReactNode } from 'react';
import { NavLink } from 'react-router';

import { HostScopeSelector } from '../../features/fleet/HostScopeSelector';
import { useAuth } from '../../hooks/useAuth';
import {
  colors,
  fonts,
  fontSizes,
  lineHeight,
  radii,
  shadows,
  space,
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

/*
 * DESIGN_SYSTEM_GAP: theme.ts exports no font-weight token, so the two weights a
 * system UI stack ships are named here. Weight is what separates the active link
 * from a hovered one, since both share the same fill.
 */
const LINK_WEIGHT_RESTING = 400;
const LINK_WEIGHT_ACTIVE = 600;

/** The brand label is the one heavier heading in the sidebar. */
const BRAND_WEIGHT = 600;

/* ============================================================================
 * Styles — token references only (plan 0.6.5)
 * ========================================================================== */

/**
 * The page frame: a two-column grid of the sidebar's natural width and the
 * content column. `minmax(0, 1fr)` is what lets the content column shrink to the
 * viewport so a wide table or chart cannot push the grid past the page edge.
 * `position: relative` is the containing block of the skip link.
 */
const SHELL_STYLE: CSSProperties = {
  position: 'relative',
  display: 'grid',
  gridTemplateColumns: 'max-content minmax(0, 1fr)',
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
 * The sidebar: a sticky rail one viewport tall, painted the shell background.
 *
 * `blockSize: '100vh'` is a viewport unit because the spacing scale holds
 * absolute lengths only, and the rail has to fill whatever viewport the operator
 * has. Separation from the content column is the `shadows` token — the design
 * layer exports no border-width token for surfaces (plan 0.6.5).
 */
const SIDEBAR_STYLE: CSSProperties = {
  position: 'sticky',
  top: 0,
  alignSelf: 'start',
  zIndex: zIndex.sticky,
  display: 'flex',
  flexDirection: 'column',
  gap: space[4],
  paddingBlock: space[4],
  paddingInline: space[3],
  blockSize: '100vh',
  overflowY: 'auto',
  minWidth: 'max-content',
  backgroundColor: colors.bg,
  boxShadow: shadows[1],
};

const BRAND_STYLE: CSSProperties = {
  paddingInline: space[3],
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.md,
  fontWeight: BRAND_WEIGHT,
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

/** The content column: header, banner and `<main>` stacked vertically. */
const CONTENT_STYLE: CSSProperties = {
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
  color: colors.criticalText,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.normal,
  maxWidth: '100%',
  overflowWrap: 'break-word',
};

/**
 * The routed content. `minWidth: 0` and `overflowX: 'auto'` keep a wide table or
 * chart inside this column — it scrolls here instead of widening the shell's
 * grid track.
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
    fontWeight: isActive ? LINK_WEIGHT_ACTIVE : LINK_WEIGHT_RESTING,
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
 * host scope selector, the session block, the fleet banner and `<main>`.
 */
export function AppShell({ nav, children, alertBanner }: AppShellProps): ReactElement {
  const { status, user, logout, isAdmin, lastError } = useAuth();
  const [skipLinkVisible, setSkipLinkVisible] = useState(false);

  // Only an authenticated session has an identity to show: `user` can carry the
  // previous session's user for a moment while `status` is not `authenticated`,
  // and the shell must never paint a signed-out visitor as signed in.
  const signedInUser = status === 'authenticated' ? user : null;
  const authenticated = signedInUser !== null;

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
        <span style={BRAND_STYLE}>{BRAND_LABEL}</span>
        <nav aria-label={NAV_LABEL} style={NAV_STYLE}>
          {navItems.map((item) => (
            <SidebarLink key={item.to} to={item.to} label={item.label} />
          ))}
          {nav}
        </nav>
      </aside>

      <div style={CONTENT_STYLE}>
        <header style={HEADER_STYLE}>
          <HostScopeSelector compact />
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

        <main id={MAIN_ID} tabIndex={-1} style={MAIN_STYLE}>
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
