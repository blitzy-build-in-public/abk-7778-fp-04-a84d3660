/**
 * HostDetailPage — the `/hosts/:id` layout route of the dashboard (plan 0.7.1
 * `features/host/*`, plan 0.7.5 host detail rows).
 *
 * The route element `router.tsx` mounts for one host. It loads the host summary
 * through `useHost(id)`, renders `HostHeader` above the six sections, renders
 * the `Tabs` primitive over those sections, and hands the body of the screen to
 * the active child route through `<Outlet/>`. Five rules shape the file:
 *
 * - **Every section is a real URL.** Each tab item carries `to`
 *   (`/hosts/:id/metrics`, `.../containers`, `.../services`, `.../logs`,
 *   `.../deployments`, `.../terminal`), so a tab is linkable, shareable and
 *   survives a hard refresh. The selection therefore comes from the location,
 *   never from component state: `value` is the third path segment validated
 *   against `TAB_SEGMENTS`, and activating a tab is a navigation the router
 *   performs — this file passes no selection callback to `Tabs`. That is why a
 *   refresh on `/hosts/<id>/terminal` reopens the terminal tab: the URL is the
 *   only input the selection has.
 * - **The index child route belongs to `router.tsx`.** The route table declares
 *   `metrics` as the index child of `/hosts/:id`, so this page renders no
 *   second route element and sends the visitor nowhere; a pathname carrying no
 *   segment, or one naming a section that does not exist, simply selects
 *   `metrics` for the tab highlight while the router decides what the outlet
 *   renders.
 * - **A host that stopped reporting never looks merely quiet.** `HostHeader`
 *   owns the status word, the age of the last report and the message each
 *   non-`up` state earns (requirement N3); this page keeps the header above the
 *   tabs on every section, so a host that goes `degraded` or `down` says so
 *   whichever tab the operator is watching. Nothing here re-derives a status
 *   from timestamps.
 * - **One push subscription, and it only invalidates.** The page holds the
 *   `host:<id>` topic for its lifetime through `useStream`, whose handler
 *   invalidates the query keys the envelopes cover; no payload is stored here
 *   and no poll is added (the 15 s host refresh lives in `useHost`, plan 0.4.5).
 *   The subscription is released through the disposer `subscribe` returns,
 *   which releases exactly the reference that call added — calling
 *   `unsubscribe` as well would release a second reference another screen may
 *   still be holding for the same host.
 * - **The page says how to leave it.** The loaded layout opens with a
 *   `Breadcrumb` navigation holding the link back to the fleet overview, above
 *   `HostHeader`; the breadcrumb lives here because `HostHeader` holds no
 *   interactive control. A host that does not exist earns an `h1` heading
 *   above its state message, so the unknown-host screen is not headingless.
 *
 * The section tabs and the routed outlet are one tab/panel pair (plan 0.6.5,
 * finding CR2-F03): the tab list carries `aria-controls` pointing at the
 * `role="tabpanel"` wrapper around `<Outlet/>`, and the panel names its
 * selected tab through `aria-labelledby` built with the shared `tabId` helper,
 * so assistive technology can move from a selected tab to the section it
 * controls. The wrapper exists for that association alone and changes no
 * styling or layout.
 *
 * Composition follows the design-layer contract (plan 0.6.2, 0.6.5): the
 * header, tab list and state messages are the `HostHeader`, `Tabs`,
 * `StateMessage` and `Button` primitives, the breadcrumb is the router's own
 * `Link`, every colour, space and type value comes from `theme.ts`, and no
 * action on the host lives here — plan 0.9.2 puts every one of them inside a
 * section below the tabs.
 */
import { useEffect } from 'react';
import type { CSSProperties, ReactElement } from 'react';
import { Link, Outlet, useLocation, useNavigate, useParams } from 'react-router';

import type { ApiRequestError } from '../../api/client';
import { useHost } from '../../api/queries';
import { Button } from '../../components/ui/Button';
import { StateMessage } from '../../components/ui/StateMessage';
import { Tabs, tabId } from '../../components/ui/Tabs';
import type { TabItem } from '../../components/ui/Tabs';
import { useStream } from '../../hooks/useStream';
import { colors, fonts, fontSizes, lineHeight, space } from '../../theme';
import { HostHeader } from './HostHeader';

/* ============================================================================
 * Public constants and helpers
 * ========================================================================== */

/**
 * The six host sections in screen order. The values are the child route
 * segments `router.tsx` declares under `/hosts/:id` and the values the `Tabs`
 * primitive matches against `value`, so a mismatch here would silently leave
 * the tab list with nothing selected — they are the one list both sides read.
 */
export const TAB_SEGMENTS = [
  'metrics',
  'containers',
  'services',
  'logs',
  'deployments',
  'terminal',
] as const;

/** One host section; the union of the six route segments. */
export type HostTabSegment = (typeof TAB_SEGMENTS)[number];

/* ============================================================================
 * Wording and fixed values — no design values live here (plan 0.6.5)
 * ========================================================================== */

/** Visible label per section, in the same order as {@link TAB_SEGMENTS}. */
const TAB_LABELS: Record<HostTabSegment, string> = {
  metrics: 'Metrics',
  containers: 'Containers',
  services: 'Services',
  logs: 'Logs',
  deployments: 'Deployments',
  terminal: 'Terminal',
};

/** The section selected when the path names none (`/hosts/:id`). */
const DEFAULT_TAB: HostTabSegment = 'metrics';

/** Index of the section segment in `/hosts/:id/:segment`. */
const TAB_PATH_INDEX = 2;

/** Accessible name of the tab list. */
const TAB_LIST_LABEL = 'Host sections';

/**
 * Id of the panel the section tabs control: the wrapper around `<Outlet/>`
 * carries it, every tab points `aria-controls` at it, and the panel names its
 * selected tab through `tabId(SECTION_PANEL_ID, activeTab)`. One screen renders
 * one host detail, so one constant is unique in the document.
 */
const SECTION_PANEL_ID = 'fv-host-section-panel';

/** Accessible name of the page region while the host is not yet on screen. */
const STATE_REGION_LABEL = 'Host detail';

/** Accessible name of the breadcrumb navigation carrying the fleet link. */
const BREADCRUMB_LABEL = 'Breadcrumb';

/** Heading the screen shows in place of a host that does not exist. */
const NOT_FOUND_HEADING = 'Host not found';

/** Push topic carrying this host's status, service and alert summaries (plan 0.4.5). */
const HOST_TOPIC_PREFIX = 'host:';

/** Where "Back to fleet" lands: the fleet overview at the site root. */
const FLEET_PATH = '/';

const LOADING_MESSAGE = 'Loading host…';
const NOT_FOUND_MESSAGE = 'This host does not exist or was removed.';
const BACK_TO_FLEET_LABEL = 'Back to fleet';
const ERROR_FALLBACK_MESSAGE = 'The host could not be loaded.';

/**
 * Shown above the outlet when a refresh fails while the host is still on
 * screen. The layout keeps rendering the last data the server sent rather than
 * blanking (or falling back to a loading panel) every 15 s, so without this
 * line a control plane that went away would read as a live view of stale
 * numbers (plan 0.14.1).
 */
const REFRESH_FAILED_MESSAGE = 'Could not refresh this host. Showing the last data received.';

/* ============================================================================
 * Route helpers
 * ========================================================================== */

/**
 * Builds the tab items for one host: `value` is the segment, `label` the
 * visible name and `to` the section's URL. The id is percent-encoded so an id
 * carrying a reserved character cannot reshape the path.
 */
export function tabItems(hostId: string): TabItem[] {
  const base = `/hosts/${encodeURIComponent(hostId)}`;
  return TAB_SEGMENTS.map((segment) => ({
    value: segment,
    label: TAB_LABELS[segment],
    to: `${base}/${segment}`,
  }));
}

/**
 * The selected section for a pathname: the third segment of
 * `/hosts/:id/:segment`, or `metrics` when the path carries no segment — the
 * index of a host detail — or one that names no section. Only the third
 * segment is read, so a deeper path (a container's log view, say) still
 * highlights the section it belongs to.
 */
export function activeTabForPath(pathname: string): HostTabSegment {
  const segments = pathname.split('/').filter((segment) => segment !== '');
  const candidate = segments[TAB_PATH_INDEX];
  return isTabSegment(candidate) ? candidate : DEFAULT_TAB;
}

/* ============================================================================
 * Internal helpers
 * ========================================================================== */

/** Whether `value` names one of the six sections. */
function isTabSegment(value: string | undefined): value is HostTabSegment {
  return value !== undefined && (TAB_SEGMENTS as readonly string[]).includes(value);
}

/** A `404` is the server stating the host does not exist, not a failed read. */
function isNotFound(error: ApiRequestError | null): boolean {
  return error !== null && error.status === 404;
}

/**
 * The sentence shown for a failed read: the server's own message when it sent
 * one, and a plain fallback when the error carries none, so the error state
 * never renders an empty box.
 */
function describeError(error: unknown): string {
  if (error instanceof Error && error.message !== '') {
    return error.message;
  }
  return ERROR_FALLBACK_MESSAGE;
}

/* ============================================================================
 * Styles — every value is a theme token (plan 0.6.3, 0.6.5)
 * ========================================================================== */

const styles = {
  root: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[5],
    minWidth: 0,
    color: colors.text,
    fontFamily: fonts.body,
  },
  /*
   * The breadcrumb and the host header travel as one block above the tab list,
   * so the page's own `space[5]` gap before the tabs is unchanged.
   */
  header: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[2],
    minWidth: 0,
  },
  breadcrumb: {
    display: 'flex',
    minWidth: 0,
  },
  /*
   * The way back to the fleet list is a link: navigation belongs to an anchor,
   * and the global `*:focus-visible` ring in `styles/tokens.css` supplies its
   * keyboard focus treatment.
   */
  backLink: {
    color: colors.link,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.tight,
    textDecoration: 'underline',
  },
  state: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[4],
    minWidth: 0,
  },
  /*
   * The unknown-host heading. It stands above the state message rather than in
   * it, so the screen says what happened with a real heading before the
   * sentence explains it.
   */
  notFoundHeading: {
    margin: 0,
    color: colors.text,
    fontFamily: fonts.body,
    fontSize: fontSizes.xl,
    lineHeight: lineHeight.tight,
  },
  /*
   * The routed section's panel. It lays the child out the way the page laid it
   * out before the panel existed — a column flex item, full width, free to
   * shrink inside the page — so adding the `role="tabpanel"` association moves
   * nothing on screen.
   */
  panel: {
    display: 'flex',
    flexDirection: 'column',
    minWidth: 0,
  },
  refreshNotice: {
    margin: 0,
    minWidth: 0,
    color: colors.warningText,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
    overflowWrap: 'break-word',
  },
} as const satisfies Record<string, CSSProperties>;

/* ============================================================================
 * The page
 * ========================================================================== */

/**
 * The `/hosts/:id` layout route: the breadcrumb, the host header, the six
 * section tabs and the outlet the active section renders into. It owns the host
 * read, the push subscription and the three states that stand in place of the
 * whole layout; everything on screen below the tab list belongs to a child
 * route.
 */
export function HostDetailPage(): ReactElement {
  const { id } = useParams<{ id: string }>();
  const hostId = id ?? '';
  const navigate = useNavigate();
  const { pathname } = useLocation();
  const { subscribe } = useStream();

  const host = useHost(hostId);
  const detail = host.data;
  const error = host.error;
  const missing = hostId === '' || isNotFound(error);

  // A host the server said does not exist has no topic to hold: asking the
  // stream for `host:<unknown>` is refused (plan 0.4.5), so the subscription
  // tracks whether there is a host to listen to. A missing id never reaches
  // that call either, which is the empty-id guard.
  const topicId = missing ? null : hostId;
  useEffect(() => {
    if (topicId === null) {
      return;
    }
    return subscribe([`${HOST_TOPIC_PREFIX}${topicId}`]);
  }, [topicId, subscribe]);

  if (missing) {
    return (
      <section aria-label={STATE_REGION_LABEL} style={styles.state}>
        <h1 style={styles.notFoundHeading}>{NOT_FOUND_HEADING}</h1>
        <StateMessage kind="error" message={NOT_FOUND_MESSAGE}>
          <Button
            variant="secondary"
            onClick={() => {
              void navigate(FLEET_PATH);
            }}
          >
            {BACK_TO_FLEET_LABEL}
          </Button>
        </StateMessage>
      </section>
    );
  }

  if (detail === undefined) {
    if (error !== null) {
      return (
        <section aria-label={STATE_REGION_LABEL} style={styles.state}>
          <StateMessage
            kind="error"
            message={describeError(error)}
            onRetry={() => {
              void host.refetch();
            }}
          />
        </section>
      );
    }
    // First load: nothing of the host is known yet, so no empty header and no
    // empty outlet is rendered before it is.
    return (
      <section aria-label={STATE_REGION_LABEL} style={styles.state}>
        <StateMessage kind="loading" message={LOADING_MESSAGE} />
      </section>
    );
  }

  const activeTab = activeTabForPath(pathname);

  return (
    <section aria-label={`Host ${detail.host.name}`} style={styles.root}>
      <div style={styles.header}>
        <nav aria-label={BREADCRUMB_LABEL} style={styles.breadcrumb}>
          <Link to={FLEET_PATH} style={styles.backLink}>
            {BACK_TO_FLEET_LABEL}
          </Link>
        </nav>
        <HostHeader host={detail.host} />
      </div>
      <Tabs
        aria-label={TAB_LIST_LABEL}
        items={tabItems(detail.host.id)}
        value={activeTab}
        panelId={SECTION_PANEL_ID}
      />
      {error === null ? null : (
        <p role="status" style={styles.refreshNotice}>
          {REFRESH_FAILED_MESSAGE}
        </p>
      )}
      {/* The section the selected tab controls: one panel behind the outlet,
          named by whichever tab is selected, so a screen reader can move
          between the tab list and the section it shows. */}
      <div
        role="tabpanel"
        id={SECTION_PANEL_ID}
        aria-labelledby={tabId(SECTION_PANEL_ID, activeTab)}
        style={styles.panel}
      >
        <Outlet />
      </div>
    </section>
  );
}

/**
 * Default export alongside the named one, so `router.tsx` can import the route
 * element either way.
 */
export default HostDetailPage;
