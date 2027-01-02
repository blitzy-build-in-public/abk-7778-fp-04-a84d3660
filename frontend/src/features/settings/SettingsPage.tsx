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
 * delaying the token table or the channel status. The one thing the page does
 * hold is the reveal of an agent token — the single value the enrolment and
 * host-token panels share, so that at most one token is ever on screen.
 * Composition order is the order an administrator sets a fleet up in — identity,
 * enrolment, credentials, per-host configuration, the audit trail and component
 * health, then the outbound integrations alerts are delivered through:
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
 * - **The page owns the one agent-token reveal, and nothing else that is
 *   secret** (plan 0.4.7). Two panels can obtain an agent token — host enrolment
 *   creates a host and the host-token table rotates one — and the page keeps the
 *   single reveal those two share, so at most one "New agent token" block can be
 *   on screen and a freshly issued token replaces the one it superseded. The
 *   token lives in component memory alone: never written to browser storage or a
 *   cookie, never placed in a URL or a query key, never stored in the TanStack
 *   Query cache, never logged and never placed in a `Toast` message or an error
 *   string. The page still touches no password, no SMTP value and no webhook
 *   URL, and the reveal reaches only the two token panels, each of which renders
 *   it only when it produced it.
 * - **Every visual value is a `theme.ts` token** (plan 0.6.5). The page writes
 *   no colour, spacing, radius, shadow or font literal, draws no control of its
 *   own — headings are the one raw element the design layer permits outside a
 *   primitive — and each panel renders its own `Card`, so no second heading is
 *   nested inside one.
 */
import { useId, useState } from 'react';
import type { CSSProperties, ReactElement } from 'react';

import { useHosts } from '../../api/queries';
import { colors, fonts, fontSizes, lineHeight, space } from '../../theme';
import { RoleGate } from '../auth/RoleGate';
import { AuditPanel } from './AuditPanel';
import { ChannelStatusPanel } from './ChannelStatusPanel';
import { HostConfigPanel } from './HostConfigPanel';
import { HostEnrolmentPanel } from './HostEnrolmentPanel';
import { HostTokensPanel } from './HostTokensPanel';
import { SystemHealthPanel } from './SystemHealthPanel';
import { UsersPanel } from './UsersPanel';
import { liveReveal } from './AgentTokenReveal';
import type { RevealedAgentToken } from './AgentTokenReveal';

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
 * "Settings" rather than a lone grey line. It renders no control and issues no
 * request of its own; the one piece of state below the gate is the agent-token
 * reveal the enrolment and host-token panels share.
 */
export function SettingsPage(): ReactElement {
  return (
    <RoleGate
      required="admin"
      title={
        <h1 style={styles.title}>
          {PAGE_TITLE}
        </h1>
      }
    >
      {/*
        The gated body is a component of its own so its hooks — the reveal's
        state and the fleet read that retires a reveal whose host has gone — run
        only for a session the gate admits. Mounting them in the page itself
        would issue an admin-only read for a viewer and still breach plan 0.4.7.
      */}
      <SettingsPanels />
    </RoleGate>
  );
}

/* ============================================================================
 * The gated body
 * ========================================================================== */

/**
 * The heading, its lead sentence and the seven administration panels, plus the
 * one agent-token reveal that `HostEnrolmentPanel` and `HostTokensPanel` share.
 *
 * The reveal is a single value, so the two panels cannot each hold their own:
 *
 * - **One token at a time.** Both panels publish into the same slot and each
 *   renders the reveal only when it is the one that produced it, so a rotation
 *   replaces the enrolment token it superseded instead of standing beside it.
 * - **A token whose host has gone is not shown.** The reveal is retired when its
 *   host no longer exists. A removal made from the host-token table clears it in
 *   that panel's success path, and a removal made anywhere else ends it as soon
 *   as the fleet read settles without the host.
 * - **Dismiss ends it**, through the reveal's own control.
 */
function SettingsPanels(): ReactElement {
  // Names the region from the heading it already renders, so a screen reader
  // announces the section by the same words a sighted reader sees.
  const titleId = useId();
  // The fleet list, read only to notice that a revealed host has left it. The
  // same query key is already read by the host-token and host-configuration
  // panels, so TanStack Query serves one request for all three.
  const hostsQuery = useHosts();
  // The single one-time reveal on this screen: in memory only, never persisted,
  // cached, logged or put in a URL (plan 0.4.7).
  const [revealed, setRevealed] = useState<RevealedAgentToken | null>(null);

  // Derived while rendering, never synced in an effect: the shared
  // `liveReveal` rule retires a reveal whose host has left a settled fleet
  // list, whichever panel obtained it. Its `isFetching` guard keeps the
  // invalidation straight after a successful enrolment or rotation from hiding
  // the token for the length of its own refetch, and an unreadable list (error
  // or no data) leaves the reveal in place because it cannot prove the host is
  // gone.
  const shownReveal = liveReveal(revealed, hostsQuery);

  /** Ends the reveal: the reveal's own Dismiss control and nothing else call it. */
  const dismissReveal = (): void => {
    setRevealed(null);
  };

  /**
   * Ends the reveal when it belongs to the host just removed. A reveal for
   * another host — or none at all — is left alone, so removing one host cannot
   * blank a token the operator is still installing on another.
   */
  const retireRevealForHost = (hostId: string): void => {
    setRevealed((current) =>
      current !== null && current.hostId === hostId ? null : current,
    );
  };

  return (
    <section aria-labelledby={titleId} style={styles.root}>
      {/*
        The heading and its lead sentence live inside the gate with the
        panels: an admin reads them above every panel, and a non-admin reads
        `RoleGate`'s reason inside a panel headed by the same title rather than
        a title over an empty shell.
      */}
      <header style={styles.header}>
        <h1 id={titleId} style={styles.title}>
          {PAGE_TITLE}
        </h1>
        <p style={styles.lead}>{PAGE_LEAD}</p>
      </header>
      <UsersPanel />
      {/*
        Each panel receives the reveal only when it produced it: the enrolment
        panel renders an enrolment token, the host-token panel a rotated one, and
        the reveal's own copy follows the source the page passes through.
      */}
      <HostEnrolmentPanel
        reveal={shownReveal !== null && shownReveal.source === 'enrolment' ? shownReveal : null}
        onReveal={setRevealed}
        onDismissReveal={dismissReveal}
      />
      <HostTokensPanel
        reveal={shownReveal !== null && shownReveal.source === 'rotation' ? shownReveal : null}
        onReveal={setRevealed}
        onDismissReveal={dismissReveal}
        onHostRemoved={retireRevealForHost}
      />
      <HostConfigPanel />
      <AuditPanel />
      <SystemHealthPanel />
      <ChannelStatusPanel />
    </section>
  );
}

/**
 * Default export alongside the named one, matching the dashboard's component
 * convention, so either import style resolves to the same page.
 */
export default SettingsPage;
