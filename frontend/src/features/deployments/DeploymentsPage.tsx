/**
 * DeploymentsPage — the cross-host `/deployments` screen (plan 0.7.5, 0.7.1,
 * 0.8.1).
 *
 * `router.tsx` mounts this component at `/deployments` inside the
 * `RequireAuth`-guarded `AppShell`, so the sidebar, header and alert banner
 * already surround it and this file renders the page body only. Two panels make
 * it up: a **Deploy** card that starts a deployment on whichever host the
 * operator chose, and a **History** card that lists deployments across every
 * host for one window.
 *
 * Five plan rules shape the file.
 *
 * *The deploy form is gated, and the gate states why.* Plan 0.7.5 gives a
 * viewer the reason instead of a dead control, so `RoleGate required="operator"`
 * wraps `DeployForm` and a viewer reads "Requires the operator role". The form
 * is rendered with no `hostId`, which is what makes it use the shared host
 * scope selector — a deploy started here targets the host the operator picked.
 *
 * *A started deployment is followed, and its row stays server state.* The page
 * remembers only the id `DeployForm` accepts (`onStarted`) — or the rollback row
 * `DeploymentTable` reports (`onRolledBack`) — and mounts `DeploymentProgress`
 * on it. That component owns the `deploy:<id>` stream and resolves its own row
 * from `useDeployments`, so nothing here copies a deployment into component
 * state, subscribes to a socket, or starts a timer (plan 0.4.5, 0.14.1).
 * `DeploymentProgress` renders its own "Deployment output" card, so it is a
 * sibling of the Deploy card rather than nested inside it: one panel, one place.
 * It is not collapsed on completion — a deploy that vanished the moment it ended
 * would hide its own result.
 *
 * *One query for the history, and one fixed window for it.* Host, status and
 * window feed a single memoized filter object, so the query key is stable for
 * fixed filters and the 10-second poll `useDeployments` carries is the only one
 * on the screen: it runs while a row is `running` and stops when none is (plan
 * 0.4.5). The window comes from `useMetricRange`, the one place the
 * range → window mapping lives (plan 0.6.4 gap 2), and only `from`/`to` reach
 * the wire — this endpoint takes a window and never a `step`, `bucket` or
 * `resolution` (plan 0.4.4, 0.7.3). The hook's anchor timer is off
 * (`slideWindow: false`): the window is fixed at mount, this file starts no
 * timer of its own, and a sliding anchor would move `from`/`to`, re-key the
 * query and return the table to its loading state every report interval. It
 * re-anchors only when the operator picks another range or creates a deployment
 * from this screen — a deploy from the form or a confirmed rollback, whose row
 * begins at the present instant — because a window that still ended at page
 * mount would exclude the row the operator just created, leaving the history
 * showing every deployment but that one until the page was reloaded (plan
 * 0.7.5).
 *
 * *Every gap is stated.* A failing fleet read, a failing history read, an empty
 * fleet and an empty window each render a `StateMessage` saying which: an error
 * replaces the table instead of leaving column headers over an empty body, and a
 * window with nothing in it is a valid answer rather than a failure (plan 0.7.5,
 * N3).
 *
 * *Nothing here names a path, unit, service or command.* The form sends a
 * configured target id and a validated revision (plan 0.4.3); no multi-host
 * orchestration, approval gate, health-gated promotion, scheduling or
 * deployment-target editor is offered (plan 0.9.2); and no environment value,
 * token or secret is read, rendered or cached (plan 0.4.7).
 *
 * Every colour, space, font and layout length comes from `theme.ts` (plan 0.6.5);
 * the controls, panels, states and table are the `Field`/`Select`,
 * `TimeRangePicker`, `Card`, `StateMessage` and `DeploymentTable` primitives.
 */
import { useId, useMemo, useState } from 'react';
import type { ChangeEvent, CSSProperties, ReactElement } from 'react';

import { useDeployments, useHosts } from '../../api/queries';
import type {
  DeploymentAccepted,
  DeploymentFilters,
  DeploymentStatus,
  HostSummary,
} from '../../api/types';
import { TimeRangePicker } from '../../components/charts/TimeRangePicker';
import { Card } from '../../components/ui/Card';
import { Field, Select } from '../../components/ui/Field';
import { StateMessage } from '../../components/ui/StateMessage';
import { useMetricRange } from '../../hooks/useMetricRange';
import { colors, fonts, fontSizes, lineHeight, space } from '../../theme';
import { RoleGate } from '../auth/RoleGate';
import { DeployForm } from './DeployForm';
import { DeploymentProgress } from './DeploymentProgress';
import { DeploymentTable } from './DeploymentTable';

/* ============================================================================
 * Wording, fixed values and filter vocabularies — no design values live here
 * ========================================================================== */

/** The page's single `<h1>`; the section around the page is named by it. */
const PAGE_TITLE = 'Deployments';

const DEPLOY_CARD_TITLE = 'Deploy';
const HISTORY_CARD_TITLE = 'History';

/**
 * The window the history opens on. `useMetricRange` defaults to one hour, which
 * suits a live chart; a deployment history is read a day at a time, so this
 * screen opens on the 24-hour window the plan names for it.
 */
const DEFAULT_HISTORY_RANGE = '24h' as const;

/**
 * The `<option>` value that stands for "no filter". A host id is a ULID and a
 * status is one of three words, so the empty string names no real host.
 */
const ANY_OPTION_VALUE = '';

/** Status filter vocabulary: the unfiltered choice plus every deployment status. */
type StatusFilter = typeof STATUS_ANY | DeploymentStatus;

/**
 * The unfiltered status choice. A literal type rather than an annotation of the
 * union, so `statusFilter !== STATUS_ANY` narrows what is left to a real
 * `DeploymentStatus` before it is put on the wire.
 */
const STATUS_ANY = 'all' as const;

const STATUS_OPTIONS: readonly { readonly value: StatusFilter; readonly label: string }[] = [
  { value: STATUS_ANY, label: 'All statuses' },
  { value: 'running', label: 'Running' },
  { value: 'succeeded', label: 'Succeeded' },
  { value: 'failed', label: 'Failed' },
];

const HOST_FILTER_LABEL = 'Filter by host';
const ALL_HOSTS_LABEL = 'All hosts';
const STATUS_FILTER_LABEL = 'Status';
const WINDOW_FILTER_LABEL = 'Window';
const FILTERS_GROUP_LABEL = 'Deployment history filters';

/**
 * Hint on the host filter when the fleet list could not be loaded: the filter
 * has no options to offer but "All hosts", and the table falls back to host ids.
 */
const HOSTS_UNAVAILABLE_HINT = 'The host list is unavailable.';

const EMPTY_FLEET_MESSAGE = 'No hosts are enrolled yet.';
const LOADING_HOSTS_MESSAGE = 'Loading hosts…';
const HOSTS_ERROR_FALLBACK = 'The host list could not be loaded.';

/**
 * The empty history's two sentences: a window that answered with no deployment
 * says so, and a window narrowed by the host or status filter says the filters
 * are why nothing matched (finding F42).
 */
const EMPTY_HISTORY_MESSAGE = 'No deployments in this window.';
const EMPTY_HISTORY_FILTERED_MESSAGE = 'No deployments match these filters in this window.';
const HISTORY_ERROR_FALLBACK = 'The deployment history could not be loaded.';

/**
 * One stable empty fleet while `useHosts` has no data, so the memo that builds
 * host names keeps its identity between renders instead of re-running on a
 * fresh array each time.
 */
const NO_HOSTS: readonly HostSummary[] = [];

/* ============================================================================
 * Helpers
 * ========================================================================== */

/**
 * The sentence a failed read shows: the server's own message when it sent one,
 * and the caller's fallback when it did not, so an error state never renders an
 * empty box (plan 0.7.5).
 */
function failureMessage(error: unknown, fallback: string): string {
  if (error instanceof Error && error.message.trim() !== '') {
    return error.message;
  }
  return fallback;
}

/**
 * The sentence the history table shows when it holds no deployment: the
 * unfiltered window's own sentence, or the filtered one once the operator has
 * narrowed the window by host or status (finding F42). The caller passes the
 * applied filters rather than the raw form state: a host filter naming a host
 * that has left the fleet has already fallen back to "all hosts" and filters
 * nothing.
 */
function historyEmptyMessage(hostFiltered: boolean, statusFiltered: boolean): string {
  return hostFiltered || statusFiltered
    ? EMPTY_HISTORY_FILTERED_MESSAGE
    : EMPTY_HISTORY_MESSAGE;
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
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
  },
  title: {
    margin: 0,
    minWidth: 0,
    fontFamily: fonts.body,
    fontSize: fontSizes.xl,
    lineHeight: lineHeight.tight,
    color: colors.text,
    overflowWrap: 'break-word',
  },
  /** The history panel's body: the filter row and whatever stands where the table would. */
  historyBody: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[4],
    minWidth: 0,
  },
  /**
   * The filter row: the Host and Status fields share the line above and the
   * window control takes a line of its own across the panel. A wrapping flex
   * row is what makes that hold at every width — a three-track grid gave the
   * window cell a third of the panel at 768, far less than the five range
   * buttons need, so they broke into ragged rows. `align-items: end` lines the
   * buttons of the range picker up with the selects' boxes instead of their
   * labels.
   */
  filters: {
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'end',
    gap: space[3],
    minWidth: 0,
  },
  /**
   * One `Field` cell: a flex basis of three `space[8]` steps (192px), which is
   * layout geometry taken from the spacing scale rather than a length written
   * here. Two cells fit on one line with room for a host name at 768 and wider,
   * and below that each cell grows to its own full-width line. `minWidth: 0`
   * lets a cell shrink inside its line instead of widening the panel.
   */
  filterField: {
    flex: `1 1 calc(${space[8]} * 3)`,
    minWidth: 0,
  },
  /**
   * The window control's cell: a full line of its own (`flex-basis: 100%`), so
   * `TimeRangePicker`'s five buttons sit on one line instead of wrapping into
   * ragged rows beside the two selects. The picker is rendered `compact`, which
   * is what keeps all five ranges on one row inside the card's own content box
   * at 768px, with a 15px classic scrollbar included: the compact row measures
   * 425.4px against that box's 520px with overlay scrollbars and 505px with the
   * classic scrollbar, leaving 94.6px and 79.6px of headroom where the `sm`
   * picker needed 536.3px and wrapped. Every length is a spacing-scale token
   * (plan 0.6.5), so the cell ends on the table's own trailing edge and takes no
   * padding from the card to make the fit — a wider pill has room to grow before
   * the last one wraps.
   * `TimeRangePicker` is a group of buttons rather than a labelled form control,
   * so it is not wrapped in `Field` — a `<label>` pointing at no control would
   * be worse than none — and its caption is laid out to match a field's label
   * above its control.
   */
  windowField: {
    flex: '1 1 100%',
    display: 'flex',
    flexDirection: 'column',
    gap: space[1],
    minWidth: 0,
  },
  windowLabel: {
    color: colors.text,
    fontFamily: fonts.body,
    fontSize: fontSizes.xs,
    lineHeight: lineHeight.tight,
  },
} as const satisfies Record<string, CSSProperties>;

/* ============================================================================
 * The page
 * ========================================================================== */

/**
 * The `/deployments` route: a heading, the Deploy panel, the followed
 * deployment's output once a run has been started, and the history panel with
 * its host, status and window filters.
 *
 * The only component state is what the operator chose — the two select filters,
 * the deployment whose output is on screen — and the window `useMetricRange`
 * holds. Rows, hosts and the deployment itself stay in TanStack Query
 * (plan 0.14.1).
 */
export function DeploymentsPage(): ReactElement {
  const titleId = useId();

  /* ---- The fleet: the host filter's options and the Host column's names ---- */
  const hostsQuery = useHosts();
  const hosts: readonly HostSummary[] = hostsQuery.data ?? NO_HOSTS;
  const hostsAnswering = hostsQuery.data !== undefined;
  const hostsFailed = !hostsAnswering && hostsQuery.isError;

  /**
   * host_id → display name for the history table's Host column, built from the
   * one `useHosts` read on this page. While the fleet list has not answered it
   * is empty and the table shows each row's host id, which is what its own
   * fallback is for.
   */
  const hostNames = useMemo<Record<string, string>>(() => {
    const names: Record<string, string> = {};
    for (const host of hosts) {
      names[host.id] = host.name;
    }
    return names;
  }, [hosts]);

  /* ---- The history's filters, and the single query they feed ---- */
  // The window is fixed: `slideWindow: false` leaves the anchor timer off, so
  // `from`/`to` move only when the operator chooses another range or when this
  // page creates a deployment row (the two handlers below re-anchor the window
  // to the present, so the new row falls inside it) — never every report
  // interval (plan 0.4.5).
  const { range, setRange, from, to } = useMetricRange({
    initialRange: DEFAULT_HISTORY_RANGE,
    slideWindow: false,
  });
  const [hostFilter, setHostFilter] = useState<string>(ANY_OPTION_VALUE);
  const [statusFilter, setStatusFilter] = useState<StatusFilter>(STATUS_ANY);

  /**
   * A filter naming a host that has left the fleet falls back to "all hosts":
   * the select would otherwise hold a value with no matching option, and the
   * history would stay narrowed to a host the page can no longer offer. Applied
   * only once the host list has answered, so a filter chosen before it loads is
   * never discarded.
   */
  const hostFilterInFleet =
    !hostsAnswering ||
    hostFilter === ANY_OPTION_VALUE ||
    hosts.some((host) => host.id === hostFilter);
  const activeHostFilter = hostFilterInFleet ? hostFilter : ANY_OPTION_VALUE;

  /**
   * The one filter object the query is keyed on, carrying only defined keys:
   * "all hosts" and "all statuses" send no parameter at all, and two renders with
   * the same three choices produce the same key. `from` and `to` are the window
   * `useMetricRange` computed — no `step`, `bucket` or `resolution` is derived or
   * sent from here (plan 0.4.4, 0.7.3).
   */
  const filters = useMemo<DeploymentFilters>(() => {
    const next: DeploymentFilters = { from, to };
    if (activeHostFilter !== ANY_OPTION_VALUE) {
      next.host_id = activeHostFilter;
    }
    if (statusFilter !== STATUS_ANY) {
      next.status = statusFilter;
    }
    return next;
  }, [activeHostFilter, statusFilter, from, to]);

  const history = useDeployments(filters);
  const rows = history.data ?? [];

  /* ---- The deployment whose output is on screen ---- */
  const [followedId, setFollowedId] = useState<number | null>(null);

  /**
   * Moves the fixed window's anchor to the present without changing the range
   * the operator chose. `useMetricRange`'s setter re-reads `Date.now()` even
   * when it is handed the range already selected, so `from`/`to` advance to
   * now: the filter object and with it the query key change once, the history
   * is read again over a window that covers the row this page just created,
   * and the window holds still again until the next range choice or created row
   * (plan 0.7.5). `slideWindow` stays off, so no timer is started here.
   */
  const reanchorHistoryWindow = (): void => {
    setRange(range);
  };

  /**
   * `DeployForm` reports the deployment it started. Only the id is kept: the
   * row, its status and its output are `DeploymentProgress`'s to read from the
   * query, and the form already announced the start in its own toast. The row
   * begins at the present instant, which the mount-time window's `to` predates,
   * so the window is re-anchored to bring it into the history.
   */
  const handleDeployStarted = (accepted: DeploymentAccepted): void => {
    setFollowedId(accepted.deployment_id);
    reanchorHistoryWindow();
  };

  const handleHostChange = (event: ChangeEvent<HTMLSelectElement>): void => {
    setHostFilter(event.target.value);
  };

  const handleStatusChange = (event: ChangeEvent<HTMLSelectElement>): void => {
    const option = STATUS_OPTIONS.find((candidate) => candidate.value === event.target.value);
    if (option === undefined) {
      return;
    }
    setStatusFilter(option.value);
  };

  const retryHosts = (): void => {
    void hostsQuery.refetch();
  };

  const retryHistory = (): void => {
    void history.refetch();
  };

  /**
   * What the Deploy card holds: the form behind its role gate, or the reason it
   * is not there. An empty fleet offers no form because there is nothing to
   * deploy to, a fleet list that has not answered yet is a loading state rather
   * than a flash of empty, and a failed fleet read says so with a retry instead
   * of claiming the fleet is empty (plan 0.7.5).
   */
  let deployPanel: ReactElement;
  if (hostsFailed) {
    deployPanel = (
      <StateMessage
        kind="error"
        message={failureMessage(hostsQuery.error, HOSTS_ERROR_FALLBACK)}
        onRetry={retryHosts}
      />
    );
  } else if (!hostsAnswering) {
    deployPanel = <StateMessage kind="loading" message={LOADING_HOSTS_MESSAGE} />;
  } else if (hosts.length === 0) {
    deployPanel = <StateMessage kind="empty" message={EMPTY_FLEET_MESSAGE} />;
  } else {
    deployPanel = (
      <RoleGate required="operator">
        <DeployForm onStarted={handleDeployStarted} />
      </RoleGate>
    );
  }

  return (
    <section aria-labelledby={titleId} style={styles.root}>
      <h1 id={titleId} style={styles.title}>
        {PAGE_TITLE}
      </h1>

      <Card title={DEPLOY_CARD_TITLE}>{deployPanel}</Card>

      {/*
        The followed deployment's output. `DeploymentProgress` is mounted as a
        sibling rather than inside the Deploy card because it renders its own
        "Deployment output" card, and mounted with no `initial` because it
        resolves its row from `useDeployments`. It stays on screen once the run
        finishes: vanishing then would hide the result the operator started it
        to see.
      */}
      {followedId === null ? null : <DeploymentProgress deploymentId={String(followedId)} />}

      <Card title={HISTORY_CARD_TITLE}>
        <div style={styles.historyBody}>
          <div role="group" aria-label={FILTERS_GROUP_LABEL} style={styles.filters}>
            <div style={styles.filterField}>
              <Field
                label={HOST_FILTER_LABEL}
                hint={hostsFailed ? HOSTS_UNAVAILABLE_HINT : undefined}
              >
                <Select value={activeHostFilter} onChange={handleHostChange}>
                  <option value={ANY_OPTION_VALUE}>{ALL_HOSTS_LABEL}</option>
                  {hosts.map((host) => (
                    <option key={host.id} value={host.id}>
                      {host.name}
                    </option>
                  ))}
                </Select>
              </Field>
            </div>

            <div style={styles.filterField}>
              <Field label={STATUS_FILTER_LABEL}>
                <Select value={statusFilter} onChange={handleStatusChange}>
                  {STATUS_OPTIONS.map((option) => (
                    <option key={option.value} value={option.value}>
                      {option.label}
                    </option>
                  ))}
                </Select>
              </Field>
            </div>

            <div style={styles.windowField}>
              {/*
                `TimeRangePicker` is a group of buttons, not a labelled form
                control, so it is not wrapped in `Field`. The picker names its own
                group ("Time range"), so this caption is hidden from assistive
                tech rather than giving one control two names.
              */}
              <span aria-hidden="true" style={styles.windowLabel}>
                {WINDOW_FILTER_LABEL}
              </span>
              <TimeRangePicker value={range} onChange={setRange} compact />
            </div>
          </div>

          {/*
            A failed read replaces the table instead of leaving column headers
            over an empty body, and keeps the filters above it so the operator can
            try another window. A window holding no rows is not an error: the
            table's own empty message answers it.
          */}
          {history.isError ? (
            <StateMessage
              kind="error"
              message={failureMessage(history.error, HISTORY_ERROR_FALLBACK)}
              onRetry={retryHistory}
            />
          ) : (
            <DeploymentTable
              deployments={rows}
              loading={history.isLoading}
              emptyMessage={historyEmptyMessage(
                activeHostFilter !== ANY_OPTION_VALUE,
                statusFilter !== STATUS_ANY,
              )}
              hostNames={hostNames}
              onRolledBack={(result) => {
                // The table announced the rollback with its own toast and the
                // mutation invalidated the history, so the page only points the
                // output panel at the row it created — no `refetch()` call and
                // no patched list (plan 0.14.1). The rollback row begins now, so
                // the window is re-anchored to cover it.
                setFollowedId(result.deployment_id);
                reanchorHistoryWindow();
              }}
            />
          )}
        </div>
      </Card>
    </section>
  );
}

/**
 * Default export alongside the named one: `router.tsx` may import the page
 * either way, matching the rest of the dashboard's modules.
 */
export default DeploymentsPage;

