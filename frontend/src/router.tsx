/**
 * router.tsx — the dashboard's route table and role guards: the screens plan
 * 0.7.5 describes, mounted at the addresses plan 0.7.3's API surface and the
 * repository layout name (plan 0.7.1, 0.7.3, 0.7.5, 0.8.1, 0.11.1).
 *
 * One component owns the whole URL surface, so the two things that decide what
 * an address may render — the session guard and the role gate — are visible in
 * one place rather than repeated per screen:
 *
 * - `/login` is public and sits outside both the guard and the shell: a visitor
 *   without a session has no sidebar to navigate and no host scope to choose.
 * - Every other address sits behind `RequireAuth` (which redirects an anonymous
 *   visitor to `/login?next=<the address asked for>`) and inside `AppShell`,
 *   whose `alertBanner` slot carries the fleet firing banner for the whole
 *   session. `/settings` is the one admin-only screen, gated here as defence in
 *   depth on top of the gate the page repeats; a role below admin reads which
 *   role it needs rather than facing an empty shell.
 * - `/hosts/:id` is a layout route whose six child segments are exactly
 *   `HostDetailPage.TAB_SEGMENTS`. The page derives the selected tab from the
 *   third path segment, so a segment that differs from that list would leave
 *   the tab list with nothing selected — the two sides read one list.
 * - Every screen and every host section is a real path, never hash state: the
 *   dashboard routes on browser history, and the backend answers any path it
 *   does not own with `index.html`, so a hard refresh or a pasted link on
 *   `/hosts/<id>/containers` reopens that tab instead of a server 404.
 * - Any address the table does not name renders a not-found state inside the
 *   shell rather than a blank document, so a mistyped deep link says what
 *   happened and offers the way back (plan 0.14.1).
 *
 * Four screens load on demand through `React.lazy`: the fleet overview (`/`),
 * the host metrics section (`/hosts/:id` and `/hosts/:id/metrics`), the
 * terminal section (`/hosts/:id/terminal`) and `/topology`. They are the only
 * screens that reach the three heavy vendor chunks `vite.config.ts` splits out
 * — Recharts, xterm.js and react-force-graph-2d — so splitting them is what
 * keeps that weight off the initial request: a visitor who only signs in at
 * `/login` downloads none of it. The guards, the shell, the sign-in form, the
 * host detail layout and the not-found state keep eager imports, so the guard,
 * the role gate and the not-found rule decide what an address may render
 * before any screen does; the shell's suspense boundary only holds the matched
 * child route while its chunk arrives.
 */
import type { CSSProperties, ReactElement } from 'react';
import { Suspense, lazy } from 'react';
import { Link, Outlet, Route, Routes } from 'react-router';

import { AppShell, NOT_FOUND_SCREEN_NAME } from './components/ui/AppShell';
import { StateMessage } from './components/ui/StateMessage';
import { AlertsPage } from './features/alerts/AlertsPage';
import { LoginPage } from './features/auth/LoginPage';
import { RequireAuth } from './features/auth/RequireAuth';
import { RoleGate } from './features/auth/RoleGate';
import { DeploymentsPage } from './features/deployments/DeploymentsPage';
import { AlertBanner } from './features/fleet/AlertBanner';
import { ContainersTab } from './features/host/ContainersTab';
import { DeploymentsTab } from './features/host/DeploymentsTab';
import { HostDetailPage } from './features/host/HostDetailPage';
import { LogsTab } from './features/host/LogsTab';
import { ServicesTab } from './features/host/ServicesTab';
import { LogsPage } from './features/logs/LogsPage';
import { SettingsPage } from './features/settings/SettingsPage';
import { UptimePage } from './features/uptime/UptimePage';
import { colors, fonts, fontSizes, lineHeight, space } from './theme';

/* ============================================================================
 * Lazily loaded screens — the four that own the heavy vendor chunks
 *
 * Each screen below is the only path to a vendor chunk `vite.config.ts` splits
 * out, so each is imported on demand rather than in the entry bundle: the
 * fleet overview and the host metrics section both draw Recharts charts, the
 * terminal section mounts xterm.js and `/topology` mounts react-force-graph-2d.
 * ========================================================================== */

/** The fleet overview (`/`): its host table and distribution bars draw Recharts charts. */
const FleetOverviewPage = lazy(() => import('./features/fleet/FleetOverviewPage'));

/** The host metrics section (`/hosts/:id`, `/hosts/:id/metrics`): four Recharts metric charts. */
const MetricsTab = lazy(() => import('./features/host/MetricsTab'));

/** The host terminal section (`/hosts/:id/terminal`): the xterm.js terminal and its stylesheet. */
const TerminalTab = lazy(() => import('./features/host/TerminalTab'));

/** The topology screen (`/topology`): the react-force-graph-2d force graph. */
const TopologyPage = lazy(() => import('./features/topology/TopologyPage'));

/* ============================================================================
 * Wording and route constants — copy, not design values (plan 0.6.5)
 * ========================================================================== */

/** The public sign-in address; the one path `RequireAuth` refuses to redirect to itself. */
const LOGIN_PATH = '/login';

/** Where the not-found state sends the operator: the fleet overview. */
const FLEET_PATH = '/';

/** Says which address failed to resolve, without echoing the address back into the page. */
const NOT_FOUND_MESSAGE = 'This screen does not exist.';

/** Label of the link back to the dashboard's home screen. */
const NOT_FOUND_LINK_LABEL = 'Back to the fleet';

/**
 * Id of the not-found heading, so the region holding it is named by that
 * heading — the pairing every other screen uses for its page title — and the
 * heading is the accessible name a screen reader announces for the region.
 */
const NOT_FOUND_TITLE_ID = 'fv-not-found-title';

/** The role `/settings` requires: the screen administers accounts and credentials. */
const SETTINGS_ROLE = 'admin';

/* ============================================================================
 * Styles — `theme.ts` tokens only (plan 0.6.5)
 * ========================================================================== */

/**
 * The not-found link. It is the only control that state offers, so it is styled
 * as a link rather than wrapped in `Button`: navigation belongs to an anchor,
 * and the global `*:focus-visible` ring in `styles/tokens.css` supplies its
 * keyboard focus treatment.
 */
const NOT_FOUND_LINK_STYLE: CSSProperties = {
  color: colors.link,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.tight,
  textDecoration: 'underline',
};

/**
 * The not-found page column: the screen's heading above the state message, one
 * `space[5]` step apart, in the same column — flex column, flexible width,
 * body type — every other screen opens with (plan 0.6.3, 0.6.5).
 */
const NOT_FOUND_ROOT_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[5],
  minWidth: 0,
  color: colors.text,
  fontFamily: fonts.body,
};

/**
 * The not-found screen's level-1 heading. It carries the page title's own size
 * from the token scale — the `fontSizes.xl` + `lineHeight.tight` pair every
 * other screen's h1 uses (plan 0.6.3, 0.6.5) — and resets the browser's default
 * heading margin so the column's gap is the only spacing above the message. No
 * weight token is set, matching the other screens' h1s, which keep the browser's
 * heading weight.
 */
const NOT_FOUND_TITLE_STYLE: CSSProperties = {
  margin: 0,
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.xl,
  lineHeight: lineHeight.tight,
  minWidth: 0,
  overflowWrap: 'break-word',
};

/* ============================================================================
 * Route-level components
 * ========================================================================== */

/**
 * The signed-in frame: the shell's sidebar, header and host scope selector
 * around the matched child route.
 *
 * `AppShell` is the layout element of the route table rather than a wrapper in
 * `App.tsx`: it renders the primary navigation links and reads the current
 * location to decide the active item — `aria-current` alongside the fill — and
 * the host scope, which only resolves under a router — and `App.tsx` sits above
 * the router, owning the query cache, the history router and the error boundary.
 *
 * The firing-alert banner is handed to `AppShell`'s `alertBanner` slot here
 * rather than imported inside the shell, so the shell's own dependency surface
 * stays at the primitives it renders.
 *
 * The matched child route sits inside a `Suspense` boundary whose fallback is
 * the loading state: the four lazy screens resolve their chunk through it, so
 * the shell and the banner stay mounted while a chunk arrives and the operator
 * reads the loading sentence in the shell's own content area.
 */
function ShellLayout(): ReactElement {
  return (
    <AppShell alertBanner={<AlertBanner />}>
      <Suspense fallback={<StateMessage kind="loading" />}>
        <Outlet />
      </Suspense>
    </AppShell>
  );
}

/**
 * The fallback for an address no route names. It states that the screen does
 * not exist, names the screen with a level-1 heading and offers the link back to
 * the fleet overview, rather than rendering an empty shell that reads as a
 * broken application (plan 0.6.5, 0.14.1).
 *
 * The heading is the service this screen gives an operator who mistypes an
 * address: `StateMessage` explains the state in a sentence and a marker, which
 * no assistive-technology heading navigation reaches, so the screen names itself
 * through the same h1 every other screen opens with, and the shell's title for
 * this path (`NOT_FOUND_SCREEN_NAME` + " — Fleetview") and the heading read the
 * same words.
 */
function NotFoundScreen(): ReactElement {
  return (
    <section aria-labelledby={NOT_FOUND_TITLE_ID} style={NOT_FOUND_ROOT_STYLE}>
      <h1 id={NOT_FOUND_TITLE_ID} style={NOT_FOUND_TITLE_STYLE}>
        {NOT_FOUND_SCREEN_NAME}
      </h1>
      <StateMessage kind="empty" message={NOT_FOUND_MESSAGE}>
        <Link to={FLEET_PATH} style={NOT_FOUND_LINK_STYLE}>
          {NOT_FOUND_LINK_LABEL}
        </Link>
      </StateMessage>
    </section>
  );
}

/* ============================================================================
 * The route table
 * ========================================================================== */

/**
 * The dashboard's URL surface: the public sign-in screen, then every signed-in
 * screen inside `RequireAuth` and `AppShell`.
 *
 * `App.tsx` mounts this inside the router; a test mounts it inside a
 * `MemoryRouter` with its own query cache, so the table is the one thing that
 * decides which screen an address renders.
 */
export function AppRoutes(): ReactElement {
  return (
    <Routes>
      {/* Public: no session, no shell, so the form owns the whole page. */}
      <Route path={LOGIN_PATH} element={<LoginPage />} />

      {/* Guarded: `RequireAuth` renders the loading state, redirects to sign-in,
          or renders the matched child route through its `<Outlet/>`. */}
      <Route element={<RequireAuth />}>
        <Route element={<ShellLayout />}>
          <Route index element={<FleetOverviewPage />} />

          {/* The host detail layout, with the six sections its tab list names.
              Each section is a child route rather than component state so it
              keeps an address of its own: a shared link, a hard refresh and
              Back/Forward all reopen that section, and the tab list derives
              its selection from the path. The index child is the default
              section, so `/hosts/:id` shows the same Metrics view the Metrics
              tab does. */}
          <Route path="hosts/:id" element={<HostDetailPage />}>
            <Route index element={<MetricsTab />} />
            <Route path="metrics" element={<MetricsTab />} />
            <Route path="containers" element={<ContainersTab />} />
            <Route path="services" element={<ServicesTab />} />
            <Route path="logs" element={<LogsTab />} />
            <Route path="deployments" element={<DeploymentsTab />} />
            <Route path="terminal" element={<TerminalTab />} />
          </Route>

          <Route path="alerts" element={<AlertsPage />} />
          <Route path="logs" element={<LogsPage />} />
          <Route path="topology" element={<TopologyPage />} />
          <Route path="deployments" element={<DeploymentsPage />} />
          <Route path="uptime" element={<UptimePage />} />
          <Route
            path="settings"
            element={
              <RoleGate role={SETTINGS_ROLE} title="Settings">
                <SettingsPage />
              </RoleGate>
            }
          />

          {/* Any address the table does not name resolves inside the shell, so
              the operator keeps the navigation and reads why the page is
              empty. The backend serves `index.html` for every path it does not
              own, so this is the SPA's own not-found screen: an in-app state,
              never a redirect, which is what keeps a mistyped address from
              bouncing between two rules. */}
          <Route path="*" element={<NotFoundScreen />} />
        </Route>
      </Route>
    </Routes>
  );
}

/**
 * Default export alongside the named one, matching the dashboard's component
 * convention, so either import style resolves to the same route table.
 */
export default AppRoutes;
