/**
 * SettingsPage — the `/settings` screen of the dashboard: the admin-only
 * composition root of the fleet's administration panels (plan 0.7.5's Settings
 * row "Administer the fleet safely", plan 0.7.1's `features/settings/*` module,
 * plan 0.11.1, plan 0.4.2 host enrolment, plan 0.4.3 centrally managed host
 * configuration).
 *
 * What this file does is narrow by design. Plan 0.14.1 puts every query and
 * mutation inside the panel that owns it, so the page holds no server state, no
 * form state and no effect: each panel mounts on its own and loads
 * independently, which is what keeps a stalled `GET /api/v1/users` from
 * delaying the token table or the channel status. Composition order is the order
 * an administrator sets a fleet up in — identity, enrolment, credentials,
 * per-host configuration, the audit trail and component health, then the
 * outbound integrations alerts are delivered through:
 *
 * 1. `UsersPanel` — accounts, roles and deactivation (`GET`/`POST /api/v1/users`,
 *    `PATCH /users/{id}`, plan 0.7.3).
 * 2. `HostEnrolmentPanel` — host creation and the one-time agent token it returns
 *    (`POST /api/v1/hosts`, plan 0.4.2, plan 0.9.1).
 * 3. `HostTokensPanel` — registered hosts with their agent token's last four,
 *    created and revoked values, token rotation (`POST /api/v1/hosts/{id}/token`),
 *    the host's enable/disable action (`PATCH /api/v1/hosts/{id}` with
 *    `disabled`) and its removal (`DELETE /api/v1/hosts/{id}`, plan 0.4.2,
 *    plan 0.7.3, plan 0.9.1).
 * 4. `HostConfigPanel` — one host's log sources, service checks and deployment
 *    targets (`GET`/`POST`/`PATCH`/`DELETE` on the three host-configuration
 *    collections, plan 0.4.3, plan 0.7.3).
 * 5. `AuditPanel` — the host-action audit trail (`GET /api/v1/host-actions`,
 *    admin only, plan 0.7.3).
 * 6. `SystemHealthPanel` — component health and every background job's last
 *    outcome (`GET /api/v1/system/health`, plan 0.7.3, plan 0.7.4).
 * 7. `ChannelStatusPanel` — read-only status of the email and Slack channels
 *    (`GET /api/v1/settings/channels`, plan 0.4.7).
 *
 * Three rules shape the rest of the file:
 *
 * - **The screen is gated here as well as at the route.** `router.tsx` wraps
 *   `/settings` in `RoleGate role="admin"`, and the gate is repeated around the
 *   whole page — heading and lead sentence included — so mounting this component
 *   anywhere else (a component test, a future route) still keeps the panels
 *   from mounting and from issuing their reads. A role that may not open the
 *   screen reads `RoleGate`'s own reason inside a panel headed by the page's
 *   own heading, never an empty settings shell that looks broken (plan 0.7.5).
 *   During session bootstrap the gate renders nothing at all, and the route
 *   guard owns the loading state meanwhile.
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
import { AuditPanel } from './AuditPanel';
import { ChannelStatusPanel } from './ChannelStatusPanel';
import { HostConfigPanel } from './HostConfigPanel';
import { HostEnrolmentPanel } from './HostEnrolmentPanel';
import { HostTokensPanel } from './HostTokensPanel';
import { SystemHealthPanel } from './SystemHealthPanel';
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
  'Administer dashboard accounts and roles, enrol hosts and manage their agent credentials and status, edit each host\u2019s log sources, service checks and deployment targets, review the audit trail and component health, and read notification channel status. This screen is restricted to the admin role.';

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
     * DESIGN_SYSTEM_GAP: `theme.ts` exports no layout-width token. The
     * readable-width cap belongs to the shell's shared content frame in
     * `AppShell` (twenty-four steps of the largest spacing step, centred in the
     * content column), so every screen — this one included — aligns to the same
     * column on a wide monitor and stays full width on a phone; this screen
     * adds no cap of its own.
     */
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
 * sentence and the administration panels. The heading is also the gate's own
 * panel title, so a role below admin reads the reason inside a panel headed
 * "Settings" rather than a lone grey line. It renders no control, holds no
 * state and issues no request of its own.
 */
export function SettingsPage(): ReactElement {
  // Names the region from the heading it already renders, so a screen reader
  // announces the section by the same words a sighted reader sees.
  const titleId = useId();

  return (
    <RoleGate
      required="admin"
      title={
        <h1 style={styles.title}>
          {PAGE_TITLE}
        </h1>
      }
    >
      <section aria-labelledby={titleId} style={styles.root}>
        {/*
          An admin reads the heading, its lead sentence and the panels; a
          non-admin reads the reason inside the gate's panel under that same
          heading, never a title over an empty shell.
        */}
        <header style={styles.header}>
          <h1 id={titleId} style={styles.title}>
            {PAGE_TITLE}
          </h1>
          <p style={styles.lead}>{PAGE_LEAD}</p>
        </header>
        <UsersPanel />
        <HostEnrolmentPanel />
        <HostTokensPanel />
        <HostConfigPanel />
        <AuditPanel />
        <SystemHealthPanel />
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
