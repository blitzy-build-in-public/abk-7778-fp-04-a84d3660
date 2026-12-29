/**
 * SettingsPage — the `/settings` screen of the dashboard: the admin-only
 * composition root of the fleet's three administration panels (plan 0.7.5's
 * Settings row "Administer the fleet safely — users and roles, host tokens,
 * channel status", plan 0.7.1's `features/settings/*` module, plan 0.11.1).
 *
 * What this file does is narrow by design. Plan 0.14.1 puts every query and
 * mutation inside the panel that owns it, so the page holds no server state, no
 * form state and no effect: each panel mounts on its own and loads
 * independently, which is what keeps a stalled `GET /api/v1/users` from
 * delaying the token table or the channel status. Composition order is the order
 * an administrator sets a fleet up in — identity first, then credentials, then
 * the outbound integrations alerts are delivered through:
 *
 * 1. `UsersPanel` — accounts, roles and deactivation (`GET`/`POST /api/v1/users`,
 *    `PATCH /users/{id}`, plan 0.7.3).
 * 2. `HostTokensPanel` — registered hosts with their agent token's last four,
 *    created and revoked values, token rotation (`POST /api/v1/hosts/{id}/token`)
 *    and the host's enable/disable action (`PATCH /api/v1/hosts/{id}` with
 *    `disabled`, plan 0.4.2, plan 0.7.3).
 * 3. `ChannelStatusPanel` — read-only status of the email and Slack channels
 *    (`GET /api/v1/settings/channels`, plan 0.4.7).
 *
 * Three rules shape the rest of the file:
 *
 * - **The screen is gated here as well as at the route.** `router.tsx` wraps
 *   `/settings` in `RoleGate role="admin"`, and the gate is repeated around the
 *   whole page — heading and lead sentence included — so mounting this component
 *   anywhere else (a component test, a future route) still keeps the three
 *   panels from mounting and from issuing their admin-only requests. A role that
 *   may not open the screen reads `RoleGate`'s own reason in place of the page,
 *   never an empty settings shell that looks broken (plan 0.7.5). During session
 *   bootstrap the gate renders nothing at all, and the route guard owns the
 *   loading state meanwhile.
 * - **No secret is read, held or passed here** (plan 0.4.7). The page renders
 *   panels and nothing else: it never touches an agent token, a password, an
 *   SMTP value or a webhook URL, and it passes every panel no props at all.
 * - **Every visual value is a `theme.ts` token** (plan 0.6.5). The page writes
 *   no colour, spacing, radius, shadow or font literal, draws no control of its
 *   own — headings are the one raw element the design layer permits outside a
 *   primitive — and each panel renders its own `Card`, so no second heading is
 *   nested inside one.
 */
import { useId } from 'react';
import type { CSSProperties, ReactElement } from 'react';

import { colors, fonts, fontSizes, lineHeight, space } from '../../theme';
import { RoleGate } from '../auth/RoleGate';
import { ChannelStatusPanel } from './ChannelStatusPanel';
import { HostTokensPanel } from './HostTokensPanel';
import { UsersPanel } from './UsersPanel';

/* ============================================================================
 * Wording
 *
 * Copy, not design: every visual value is a `theme.ts` token below.
 * ========================================================================== */

/** The page's single `<h1>`; the route's name in the sidebar is the same word. */
export const PAGE_TITLE = 'Settings';

/**
 * One sentence naming what the screen administers and the role that may open
 * it, so a reader knows the boundary before scrolling to any panel.
 */
export const PAGE_LEAD =
  'Administer dashboard accounts and roles, host agent credentials and host status, and notification channel status. This screen is restricted to the admin role.';

/* ============================================================================
 * Styles — `theme.ts` tokens only (plan 0.6.5)
 * ========================================================================== */

const styles = {
  root: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[6],
    inlineSize: '100%',
    /**
     * DESIGN_SYSTEM_GAP: `theme.ts` exports no layout-width token, so the column
     * is bounded by composing the largest spacing step — twenty-four of it —
     * as `LoginPage` does, rather than writing a length literal here. It keeps
     * the tables readable on a wide monitor and the column full width on a
     * phone.
     */
    maxInlineSize: `calc(${space[8]} * 24)`,
    minInlineSize: 0,
    color: colors.text,
    fontFamily: fonts.body,
    fontSize: fontSizes.md,
    lineHeight: lineHeight.normal,
  },
  header: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[2],
    minInlineSize: 0,
  },
  title: {
    margin: 0,
    color: colors.text,
    fontFamily: fonts.body,
    fontSize: fontSizes.xl,
    lineHeight: lineHeight.tight,
    overflowWrap: 'break-word',
  },
  lead: {
    margin: 0,
    color: colors.textMuted,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
    maxInlineSize: '100%',
    overflowWrap: 'break-word',
  },
} as const satisfies Record<string, CSSProperties>;

/* ============================================================================
 * The page
 * ========================================================================== */

/**
 * The `/settings` route: the admin `RoleGate` around one page heading, its lead
 * sentence and the three administration panels. It renders no control, holds no
 * state and issues no request of its own.
 */
export function SettingsPage(): ReactElement {
  // Names the region from the heading it already renders, so a screen reader
  // announces the section by the same words a sighted reader sees.
  const titleId = useId();

  return (
    <RoleGate required="admin">
      <section aria-labelledby={titleId} style={styles.root}>
        {/*
          The heading and its lead sentence live inside the gate with the
          panels: a non-admin reads `RoleGate`'s reason in place of the whole
          page rather than a title over an empty shell.
        */}
        <header style={styles.header}>
          <h1 id={titleId} style={styles.title}>
            {PAGE_TITLE}
          </h1>
          <p style={styles.lead}>{PAGE_LEAD}</p>
        </header>
        <UsersPanel />
        <HostTokensPanel />
        <ChannelStatusPanel />
      </section>
    </RoleGate>
  );
}

/**
 * Default export alongside the named one, matching the dashboard's component
 * convention, so either import style resolves to the same page.
 */
export default SettingsPage;
