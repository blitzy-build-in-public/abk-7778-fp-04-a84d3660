/**
 * FleetOverviewPage — the fleet overview route `/` of the dashboard (plan 0.7.1
 * `features/fleet/*`, plan 0.7.5 fleet overview row).
 *
 * The one screen that answers "is anything wrong right now?" in one glance. It
 * composes the pieces the fleet folder owns — the summary cards, the host
 * table, the shared host scope selector and the comparison bars — around the
 * four insights no sibling covers: the firing alerts an operator acknowledges
 * or silences here, the hosts that stopped reporting or never reported, the top
 * CPU, memory and disk consumers, and the most recent deployments.
 *
 * Five rules shape the file:
 *
 * - **Push is primary and the polls already exist.** The screen holds the
 *   `fleet` topic for its lifetime through `useStream`, whose handler
 *   invalidates `['hosts']`; the 15-second fleet fallback lives in
 *   `useHostSummaries`, and the 30-second alert poll in `useAlerts` (plan
 *   0.4.5). Nothing here opens a socket, schedules an interval or declares a
 *   cadence of its own, and the `alerts` topic stays with `AlertBanner`: the
 *   shell mounts the banner once for the whole session, so a second
 *   subscription would double-count the same envelopes.
 * - **One aggregate read answers the whole screen.** `GET /hosts/summary`
 *   carries the fleet rows with each host's newest cpu, memory and disk sample
 *   and its CPU trend, so the table, the consumer bars and the row sparklines
 *   all come from one request and the screen issues no per-host request at all.
 *   The server answers it with four fleet-wide Flux queries however many hosts
 *   the fleet holds (plan 0.4.4, 0.7.3), and the response's `total` is the
 *   fleet's size before the label filter, so the header states both numbers
 *   while the cards and the silent-host card count the rows in view.
 * - **Free-text search is the one client-side filter.** `GET /hosts/summary`
 *   accepts `?label=&status=` only (plan 0.7.3) — there is no `q` parameter to
 *   send — so a search term narrows the rows the screen already holds.
 * - **One host picker, and the shell owns it.** `AppShell` mounts the compact
 *   selector in the header of every screen, and its host choice opens
 *   `/hosts/{id}`, so this page's labelled selector renders with
 *   `showHost={false}`: the filter row offers the label filter and the host
 *   search only, and no screen shows the same host choice twice (QA finding
 *   F08). Opening a host from this screen stays the header picker's job, beside
 *   the host table's row click and the host links in the panels below.
 * - **Every panel states its own gap.** A host that stopped reporting — or that
 *   has never reported at all — is listed with the age of its last report, a
 *   chart with no sample says so through `FleetBar`'s empty state, an unreadable
 *   alert or deployment read degrades its own panel with a muted line, and an
 *   empty fleet names the action that enrols a host (plan 0.7.5).
 *
 * The row sparkline's window is the host's last hour (`TREND_WINDOW_FROM`): the
 * server picks the resolution from the window it is handed (plan 0.4.4), so the
 * raw bucket answers it, and the relative look-back slides with the server clock
 * so every poll reads the freshest hour of samples (plan 0.6.4).
 *
 * Styling obeys the design-layer contract (plan 0.6.5): every colour, length and
 * font value below comes from `theme.ts`, the raw controls and tables live only
 * inside the `components/ui` primitives, and every interactive element keeps its
 * native keyboard path and the global `:focus-visible` ring.
 */
import { useEffect, useMemo, useState } from 'react';
import type { CSSProperties, ReactElement } from 'react';
import { Link, useNavigate } from 'react-router';

import { ApiRequestError } from '../../api/client';
import { useAlerts, useDeployments, useHostSummaries } from '../../api/queries';
import type { HostSummaryParams } from '../../api/queries';
import type {
  AlertSeverity,
  AlertWithContext,
  Deployment,
  DeploymentStatus,
  HostLabels,
  HostSummary,
  HostSummaryRow,
  SeriesPoint,
} from '../../api/types';
import { FleetBar } from '../../components/charts/DeferredCharts';
import type { FleetBarRow, FleetBarSpec } from '../../components/charts/FleetBar';
import { StatusBadge, hostStatusTone } from '../../components/ui/Badge';
import type { StatusTone } from '../../components/ui/Badge';
import { Button } from '../../components/ui/Button';
import { Card } from '../../components/ui/Card';
import { StateMessage } from '../../components/ui/StateMessage';
import { Table } from '../../components/ui/Table';
import type { TableColumn } from '../../components/ui/Table';
import { useStream } from '../../hooks/useStream';
import { colors, fonts, fontSizes, lineHeight, space } from '../../theme';
import { AlertActions } from '../alerts/AlertActions';
import { alertSeverityTone, formatAlertAge } from '../alerts/AlertTable';
import { FleetSummaryCards } from './FleetSummaryCards';
import { EMPTY_FLEET_HOST_SCOPE, HostScopeSelector } from './HostScopeSelector';
import type { FleetHostScope } from './HostScopeSelector';
import {
  HostTable,
  clockSkewLabel,
  hasClockSkew,
  isNotReporting,
  reportAgeLabel,
  reportAgeMs,
  useNow,
} from './HostTable';

/* ============================================================================
 * Public constants
 * ========================================================================== */

/**
 * Most firing instances the panel lists before counting the rest. The summary
 * cards and the Alerts page carry the whole set, so the overview stays a
 * glanceable panel however many alerts fire at once.
 */
export const FIRING_ALERTS_LIMIT = 5;

/* ============================================================================
 * Wording, routes and limits — text, not design values (plan 0.6.5)
 * ========================================================================== */

/** Push topic carrying fleet-wide host changes (plan 0.4.5). */
const FLEET_TOPIC = 'fleet';

/**
 * The window the host row's CPU sparkline covers: the host's last hour. The
 * server picks the resolution from the window it is handed (plan 0.4.4), so a
 * one-hour look-back is answered from the raw bucket, and a relative look-back
 * slides with the server clock, so every poll reads the freshest hour of
 * samples rather than a window anchored to the moment the page opened.
 */
const TREND_WINDOW_FROM = '-1h';

const PAGE_TITLE = 'Fleet';
const PAGE_REGION_LABEL = 'Fleet overview';

const LOADING_MESSAGE = 'Loading fleet…';
const LOAD_ERROR_FALLBACK = 'Could not load the fleet.';
const EMPTY_FLEET_MESSAGE =
  'No hosts enrolled yet — create a host in Settings and install its agent.';
const NO_MATCH_MESSAGE = 'No hosts match this filter.';
const CLEAR_FILTERS_LABEL = 'Clear filters';
/**
 * Accessible name of the filter row. It names what the row now holds — the
 * label filter and the host search — rather than the `Host scope` name the
 * shell's header picker carries on the same screen, so the two `role="group"`
 * regions announce distinctly.
 */
const FILTER_GROUP_LABEL = 'Fleet filters';

const ALERTS_UNAVAILABLE_MESSAGE = 'Alert summary unavailable.';
const DEPLOYMENTS_UNAVAILABLE_MESSAGE = 'Deployment history unavailable.';

const FIRING_ALERTS_TITLE = 'Firing alerts';
/**
 * The table's own accessible name. It says how the rows are ordered rather than
 * repeating the card heading printed directly above it.
 */
const FIRING_ALERTS_CAPTION = 'Firing alerts, worst first';
const FIRING_ALERTS_EMPTY_MESSAGE = 'No alerts are firing.';
/** The Alerts page the overflow notice sends the operator to (plan 0.7.5). */
const ALERTS_PATH = '/alerts';
const ALERTS_PAGE_LABEL = 'Alerts page';

const NOT_REPORTING_TITLE = 'Hosts not reporting';
/**
 * The card lists the hosts in view and covers both a host past 1.5 report
 * intervals and one that has never reported, so its empty state names neither
 * the whole fleet nor a schedule every host is on.
 */
const NOT_REPORTING_EMPTY_MESSAGE = 'No hosts in view are overdue for a report.';
/** Most silent hosts the card lists before counting the rest. */
const NOT_REPORTING_LIMIT = 5;
const CLOCK_SKEW_TITLE = 'derived from clock_offset_ms';

const CONSUMERS_EMPTY_MESSAGE = 'No metric reported yet.';
/** Most hosts a consumer chart draws: a longer bar list stops being readable. */
const TOP_CONSUMERS_LIMIT = 10;

const RECENT_DEPLOYMENTS_TITLE = 'Recent deployments';
/**
 * The table's own accessible name. It says how the rows are ordered rather than
 * repeating the card heading printed directly above it.
 */
const RECENT_DEPLOYMENTS_CAPTION = 'Deployments, newest first';
const RECENT_DEPLOYMENTS_EMPTY_MESSAGE = 'No deployments yet.';
/** Most deployments the card lists, newest first. */
const RECENT_DEPLOYMENT_LIMIT = 5;

/** Visible duration label of a deployment that has not finished yet. */
const RUNNING_LABEL = 'running';
/** Stands in for a value the record does not carry. */
const PLACEHOLDER = '—';
const SHORT_SHA_LENGTH = 7;
const MS_PER_SECOND = 1_000;
const SECONDS_PER_MINUTE = 60;
const MINUTES_PER_HOUR = 60;

/**
 * One stable empty list for the loading and error renders, so the memos below
 * do not re-run on every render while a query has no data yet. Never mutated.
 */
const NO_ROWS: HostSummaryRow[] = [];
const NO_ALERTS: AlertWithContext[] = [];
const NO_DEPLOYMENTS: Deployment[] = [];

/* ============================================================================
 * Routes and helpers
 * ========================================================================== */

/** The host detail path of one host; the id is encoded so it cannot reshape the path. */
function hostPath(hostId: string): string {
  return `/hosts/${encodeURIComponent(hostId)}`;
}

/** The deployment history path of one host (plan 0.7.5 host detail → Deployments). */
function hostDeploymentsPath(hostId: string): string {
  return `${hostPath(hostId)}/deployments`;
}

/** `1 host` / `3 hosts`, so a count of one never reads as a plural. */
function hostCountLabel(count: number): string {
  return `${count} ${count === 1 ? 'host' : 'hosts'}`;
}

/**
 * Whether a host matches the free-text search: its name, or any of its
 * `key=value` label pairs (a term matches either a key or a value).
 * Case-insensitive, and a blank term matches every host.
 */
function matchesSearch(host: HostSummary, search: string): boolean {
  const term = search.trim().toLowerCase();
  if (term === '') {
    return true;
  }
  if (host.name.toLowerCase().includes(term)) {
    return true;
  }
  const labels: HostLabels | null | undefined = host.labels;
  if (labels === null || labels === undefined) {
    return false;
  }
  return Object.entries(labels).some(
    ([key, value]) => key.toLowerCase().includes(term) || value.toLowerCase().includes(term),
  );
}

/**
 * Worst first: a host that never reported (no age) leads, then the longest
 * silence. Equal ages keep the order the fleet query returned them in.
 */
function compareReportAge(left: HostSummary, right: HostSummary, now: number): number {
  const leftAge = reportAgeMs(left, now);
  const rightAge = reportAgeMs(right, now);
  if (leftAge === null && rightAge === null) {
    return 0;
  }
  if (leftAge === null) {
    return -1;
  }
  if (rightAge === null) {
    return 1;
  }
  return rightAge - leftAge;
}

/** Severity rank of the firing list: critical before warning, worst first (plan 0.7.5). */
const SEVERITY_RANK: Record<AlertSeverity, number> = { critical: 0, warning: 1 };

/**
 * Worst first for the firing list: `critical` before `warning`, then the
 * instance that has been firing longest (earliest `started_at`) first. An
 * unparseable start instant sorts after a readable one, and equal rows keep
 * the order the alert read returned them in.
 */
function compareFiringAlerts(left: AlertWithContext, right: AlertWithContext): number {
  const rank = SEVERITY_RANK[left.instance.severity] - SEVERITY_RANK[right.instance.severity];
  if (rank !== 0) {
    return rank;
  }
  const leftStarted = parseTimestamp(left.instance.started_at);
  const rightStarted = parseTimestamp(right.instance.started_at);
  if (leftStarted === null && rightStarted === null) {
    return 0;
  }
  if (leftStarted === null) {
    return 1;
  }
  if (rightStarted === null) {
    return -1;
  }
  return leftStarted - rightStarted;
}

/**
 * The sentence shown for a failed fleet read: the server's own message when it
 * sent one, and a plain fallback otherwise, so the error state never renders an
 * empty box.
 */
function describeLoadError(error: unknown): string {
  if (error instanceof ApiRequestError && error.message.trim() !== '') {
    return error.message;
  }
  return LOAD_ERROR_FALLBACK;
}

/** A finite metric value, or `null` when the record carries none. */
function finitePercent(value: number | null | undefined): number | null {
  return typeof value === 'number' && Number.isFinite(value) ? value : null;
}

/** Badge tone of a deployment status: `succeeded` is up, `failed` critical, `running` neutral. */
function deploymentStatusTone(status: DeploymentStatus): StatusTone {
  switch (status) {
    case 'succeeded':
      return 'up';
    case 'failed':
      return 'critical';
    case 'running':
      // `neutral`, matching `DeploymentTable` and `DeploymentProgress`: warning
      // is the degraded-host tone, and one status must read the same on every
      // screen.
      return 'neutral';
    default: {
      // The switch is exhaustive over the union, so a new status is a compile
      // error until it has a tone.
      const exhaustiveCheck: never = status;
      return exhaustiveCheck;
    }
  }
}

/** Epoch milliseconds of an ISO-8601 timestamp, or `null` when it cannot be parsed. */
function parseTimestamp(value: string | null): number | null {
  if (value === null || value === '') {
    return null;
  }
  const parsed = Date.parse(value);
  return Number.isFinite(parsed) ? parsed : null;
}

/** A deployment's start in epoch milliseconds; an unparseable value sorts last. */
function startedAtMs(deployment: Deployment): number {
  return parseTimestamp(deployment.started_at) ?? 0;
}

/** First seven characters of a commit sha, or a placeholder when there is none. */
function abbreviate(sha: string | null): string {
  if (sha === null || sha === '') {
    return PLACEHOLDER;
  }
  return sha.slice(0, SHORT_SHA_LENGTH);
}

/** `from → to` in abbreviated shas, e.g. `1a2b3c4 → 5d6e7f8`. */
function revisionLabel(deployment: Deployment): string {
  return `${abbreviate(deployment.from_sha)} → ${abbreviate(deployment.to_sha)}`;
}

/** `42s`, `3m 12s`, `1h 04m` — the same shapes the deployment history uses. */
function formatDuration(elapsedMs: number): string {
  const totalSeconds = Math.floor(elapsedMs / MS_PER_SECOND);
  if (totalSeconds < SECONDS_PER_MINUTE) {
    return `${totalSeconds}s`;
  }
  const totalMinutes = Math.floor(totalSeconds / SECONDS_PER_MINUTE);
  if (totalMinutes < MINUTES_PER_HOUR) {
    return `${totalMinutes}m ${totalSeconds % SECONDS_PER_MINUTE}s`;
  }
  const hours = Math.floor(totalMinutes / MINUTES_PER_HOUR);
  const minutes = totalMinutes % MINUTES_PER_HOUR;
  return `${hours}h ${String(minutes).padStart(2, '0')}m`;
}

/**
 * The recorded duration of a deployment, or `running` while `finished_at` is
 * absent. A negative span — a clock corrected mid-run — is clamped to zero
 * rather than shown as negative.
 */
function deploymentDurationLabel(deployment: Deployment): string {
  if (deployment.finished_at === null || deployment.finished_at === '') {
    return RUNNING_LABEL;
  }
  const startedAt = parseTimestamp(deployment.started_at);
  const finishedAt = parseTimestamp(deployment.finished_at);
  if (startedAt === null || finishedAt === null) {
    return PLACEHOLDER;
  }
  return formatDuration(Math.max(0, finishedAt - startedAt));
}

/** One host's newest sample per consumer family, as the panels read them. */
interface ConsumerPoint {
  readonly hostName: string;
  readonly cpu: number | null;
  readonly mem: number | null;
  readonly disk: number | null;
}

/** The metric families the consumer panels draw, one `FleetBar` each. */
type ConsumerMetric = 'cpu' | 'mem' | 'disk';

/**
 * Pairs each summary row with the three percentages its `metrics` carry. A host
 * with no report yet carries nulls, which `fleetBarRows` leaves out rather than
 * charting as an idle host.
 */
function consumerPoints(rows: readonly HostSummaryRow[]): ConsumerPoint[] {
  return rows.map((row) => ({
    hostName: row.host.name,
    cpu: finitePercent(row.metrics.cpu_percent),
    mem: finitePercent(row.metrics.mem_percent),
    disk: finitePercent(row.metrics.disk_percent),
  }));
}

/**
 * The rows of one consumer chart: the hosts that reported a value for the
 * family, largest first, at most `TOP_CONSUMERS_LIMIT` of them. `FleetBar`
 * reads one field per row, named by the bar's `key`.
 */
function fleetBarRows(points: readonly ConsumerPoint[], metric: ConsumerMetric): FleetBarRow[] {
  const ranked: { name: string; value: number }[] = [];
  for (const point of points) {
    const value = point[metric];
    if (value !== null) {
      ranked.push({ name: point.hostName, value });
    }
  }
  ranked.sort((left, right) => right.value - left.value);
  return ranked.slice(0, TOP_CONSUMERS_LIMIT).map(({ name, value }): FleetBarRow => {
    const row: FleetBarRow = { label: name };
    row[metric] = value;
    return row;
  });
}

/**
 * Host id → the CPU trend its row's sparkline draws, taken from each summary
 * row's `cpu_trend` (the server's whole-host `100 - usage_idle` over the trend
 * window, in time order). Every row in view has an entry, so a host with no
 * sample in the window yields the empty list, which `Sparkline` reports as
 * `no data` (plan 0.7.5).
 */
function hostTrends(rows: readonly HostSummaryRow[]): ReadonlyMap<string, SeriesPoint[]> {
  const trends = new Map<string, SeriesPoint[]>();
  for (const row of rows) {
    trends.set(row.host.id, row.metrics.cpu_trend);
  }
  return trends;
}

/* ============================================================================
 * Styles — theme.ts tokens only (plan 0.6.5)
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
  header: {
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'flex-end',
    justifyContent: 'space-between',
    gap: space[4],
    minWidth: 0,
  },
  heading: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[1],
    minWidth: 0,
  },
  title: {
    margin: 0,
    color: colors.text,
    fontFamily: fonts.body,
    fontSize: fontSizes.xl,
    lineHeight: lineHeight.tight,
  },
  subtitle: {
    margin: 0,
    color: colors.textMuted,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
    fontVariantNumeric: 'tabular-nums',
  },
  /**
   * The controlled scope selector: it takes the room the heading leaves, up to
   * twelve base steps, so the label filter and the host search stay a readable
   * width on a wide screen and wrap under the heading on a narrow one.
   */
  scope: {
    flex: '1 1 auto',
    minWidth: 0,
    maxWidth: `calc(${space[8]} * 12)`,
  },
  /** Muted panel-level notice: a degraded read or the count of the hosts not listed. */
  notice: {
    margin: 0,
    color: colors.textMuted,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
    overflowWrap: 'break-word',
  },
  /** Stacks the silent-host list above its trailing count line. */
  stack: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[3],
    minWidth: 0,
  },
  notReportingList: {
    margin: 0,
    padding: 0,
    listStyle: 'none',
    display: 'flex',
    flexDirection: 'column',
    gap: space[2],
    minWidth: 0,
  },
  notReportingRow: {
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'center',
    gap: space[2],
    minWidth: 0,
  },
  /**
   * The host link keeps the permanent underline `AlertBanner` gives its link and
   * the anchor tone of the global `a` rule (`colors.link`), so the one
   * actionable element of each row does not rely on colour alone. The focus ring
   * is the global `:focus-visible` ring and is never restated here.
   */
  hostLink: {
    color: colors.link,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
    textDecoration: 'underline',
    overflowWrap: 'break-word',
  },
  /** Monospace age: digits that do not shift the row as the seconds tick. */
  age: {
    color: colors.textMuted,
    fontFamily: fonts.mono,
    fontSize: fontSizes.xs,
    lineHeight: lineHeight.normal,
    whiteSpace: 'nowrap',
  },
  /**
   * The consumer cards sit in a wrapping flex row. Each card asks for a
   * `5.5 × space[8]` (352px) basis: the narrowest card that still leaves its
   * `FleetBar` SVG about 288px wide once the card's own 2 × `space[5]` padding
   * is taken off, and below that SVG width Recharts thins the x axis and drops
   * the middle host label. A basis rather than a fixed width lets the row hold
   * one card per line on a narrow viewport and lets a card that would
   * otherwise be an orphan wrap to its own full-width line.
   */
  consumerGrid: {
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'stretch',
    gap: space[4],
    minWidth: 0,
  },
  /** One consumer cell: a grid so its `Card` fills the flex item's whole box. */
  consumerCard: {
    flex: `1 1 calc(${space[8]} * 5.5)`,
    display: 'grid',
    minWidth: 0,
  },
  /** Abbreviated shas: monospace so the arrow and the digits line up per row. */
  revision: {
    fontFamily: fonts.mono,
    fontSize: fontSizes.xs,
    lineHeight: lineHeight.normal,
    whiteSpace: 'nowrap',
  },
  duration: {
    fontFamily: fonts.mono,
    fontSize: fontSizes.xs,
    lineHeight: lineHeight.normal,
    whiteSpace: 'nowrap',
  },
} as const satisfies Record<string, CSSProperties>;

/* ============================================================================
 * Hosts not reporting
 * ========================================================================== */

/** Props of {@link NotReportingCard}. */
interface NotReportingCardProps {
  /** The hosts in view — the caller's filtered rows, as the summary cards take them. */
  hosts: HostSummary[];
  /** The client clock `useNow` produced, passed in so the page runs one tick. */
  now: number;
}

/**
 * Whether the card lists a host: one `isNotReporting` marks as silent, or a
 * `pending` host that has never reported at all.
 *
 * `isNotReporting` excludes `pending` by design — the table's stale badge names
 * a silence, and the backend has already named a pending host's state — but a
 * host that has never had a report accepted is not reporting on schedule
 * either, and a card saying every host is would contradict the `never reported`
 * row the table below paints for it. `auth_failed` and `disabled` stay out:
 * those are administrative states, not a silence the operator has to read
 * about here.
 */
function isOverdueForReport(host: HostSummary, now: number): boolean {
  if (isNotReporting(host, now)) {
    return true;
  }
  return host.status === 'pending' && reportAgeMs(host, now) === null;
}

/**
 * The silent-host panel: the five worst by the age of their last report, each a
 * link to the host. Its population is the hosts in view that are overdue for a
 * report — `isNotReporting`'s silent hosts plus a `pending` host that has never
 * reported — so the card never claims every host is on schedule while the
 * table below shows a row reading `never reported`. `reportAgeMs`,
 * `reportAgeLabel`, `hasClockSkew` and `clockSkewLabel` are the table's own
 * helpers, so a host's age and clock skew read the same here and in the table
 * below.
 */
function NotReportingCard({ hosts, now }: NotReportingCardProps): ReactElement {
  const notReporting = useMemo(
    () => hosts.filter((host) => isOverdueForReport(host, now)),
    [hosts, now],
  );
  const worst = useMemo(
    () =>
      [...notReporting]
        .sort((left, right) => compareReportAge(left, right, now))
        .slice(0, NOT_REPORTING_LIMIT),
    [notReporting, now],
  );
  const hidden = notReporting.length - worst.length;

  return (
    <Card title={NOT_REPORTING_TITLE}>
      {notReporting.length === 0 ? (
        <StateMessage kind="empty" message={NOT_REPORTING_EMPTY_MESSAGE} />
      ) : (
        <div style={styles.stack}>
          <ul style={styles.notReportingList}>
            {worst.map((host) => (
              <li key={host.id} style={styles.notReportingRow}>
                <Link to={hostPath(host.id)} style={styles.hostLink}>
                  {host.name}
                </Link>
                <StatusBadge tone={hostStatusTone(host.status)} label={host.status} />
                <span style={styles.age}>{reportAgeLabel(host, now)}</span>
                {hasClockSkew(host) ? (
                  <StatusBadge
                    tone="warning"
                    label={clockSkewLabel(host)}
                    title={CLOCK_SKEW_TITLE}
                  />
                ) : null}
              </li>
            ))}
          </ul>
          {hidden > 0 ? (
            <p style={styles.notice}>
              {`and ${hidden} more — see the host table below.`}
            </p>
          ) : null}
        </div>
      )}
    </Card>
  );
}

/* ============================================================================
 * Firing alerts
 * ========================================================================== */

/** Column widths as percentages of the table; they sum to the full width. */
const FIRING_ALERT_WIDTHS = {
  host: '18%',
  rule: '28%',
  severity: '12%',
  age: '14%',
  actions: '28%',
} as const;

/** Props of {@link FiringAlertsCard}. */
interface FiringAlertsCardProps {
  /** The firing instances the page's alert read returned, in the API's order. */
  alerts: AlertWithContext[];
  /** True while the firing read is in flight and has no rows cached yet. */
  loading: boolean;
  /** True when an alert read failed; the card says so instead of "none firing". */
  unavailable: boolean;
  /** The client clock `useNow` produced, passed in so the page runs one tick. */
  now: number;
}

/**
 * The firing-alert panel: the worst `FIRING_ALERTS_LIMIT` instances, worst
 * first, each row a host link, its rule, its severity, how long it has fired
 * and the operator-gated acknowledge / resolve / silence controls of
 * `AlertActions` — which is how plan 0.7.5's "acknowledge or silence an alert"
 * is reachable from the overview. `alertSeverityTone` and `formatAlertAge` are
 * `AlertTable`'s own helpers, so the panel and the queue can never disagree
 * about a row's tone or its age; the role gate is `AlertActions`' own.
 *
 * An unreadable alert read is never "no alerts are firing" (plan 0.14.1): the
 * card states that with a muted line in place of the empty message, and still
 * lists any firing rows the cache holds.
 */
function FiringAlertsCard({
  alerts,
  loading,
  unavailable,
  now,
}: FiringAlertsCardProps): ReactElement {
  const worst = useMemo(
    () => [...alerts].sort(compareFiringAlerts).slice(0, FIRING_ALERTS_LIMIT),
    [alerts],
  );
  const hidden = alerts.length - worst.length;

  const columns: TableColumn<AlertWithContext>[] = [
    {
      key: 'host',
      header: 'Host',
      width: FIRING_ALERT_WIDTHS.host,
      render: (alert) => (
        <Link to={hostPath(alert.host.id)} style={styles.hostLink}>
          {alert.host.name}
        </Link>
      ),
    },
    {
      key: 'rule',
      header: 'Rule',
      width: FIRING_ALERT_WIDTHS.rule,
      render: (alert) => alert.rule.name,
    },
    {
      key: 'severity',
      header: 'Severity',
      width: FIRING_ALERT_WIDTHS.severity,
      render: (alert) => (
        <StatusBadge
          tone={alertSeverityTone(alert.instance.severity)}
          label={alert.instance.severity}
        />
      ),
    },
    {
      key: 'age',
      header: 'Firing for',
      width: FIRING_ALERT_WIDTHS.age,
      render: (alert) => (
        <span style={styles.age}>{formatAlertAge(alert.instance.started_at, now)}</span>
      ),
    },
    {
      key: 'actions',
      header: 'Actions',
      width: FIRING_ALERT_WIDTHS.actions,
      render: (alert) => <AlertActions alert={alert} />,
    },
  ];

  const showTable = !(unavailable && alerts.length === 0);

  return (
    <Card title={FIRING_ALERTS_TITLE}>
      {unavailable ? (
        <p role="status" style={styles.notice}>
          {ALERTS_UNAVAILABLE_MESSAGE}
        </p>
      ) : null}
      {showTable ? (
        <Table
          columns={columns}
          rows={worst}
          rowKey={(alert) => String(alert.instance.id)}
          empty={FIRING_ALERTS_EMPTY_MESSAGE}
          loading={loading}
          caption={FIRING_ALERTS_CAPTION}
        />
      ) : null}
      {hidden > 0 ? (
        <p style={styles.notice}>
          {`and ${hidden} more — see the `}
          <Link to={ALERTS_PATH} style={styles.hostLink}>
            {ALERTS_PAGE_LABEL}
          </Link>
        </p>
      ) : null}
    </Card>
  );
}

/* ============================================================================
 * Top consumers
 * ========================================================================== */

/** One consumer panel: the card heading, the metric it reads and its bar spec. */
interface ConsumerPanelSpec {
  readonly metric: ConsumerMetric;
  readonly title: string;
  readonly bar: FleetBarSpec;
}

/**
 * The consumer panels in screen order. The bar keys are the `chartColors` keys
 * (`cpu`, `mem`, `disk`), so `FleetBar` resolves each colour from the theme and
 * this file passes none.
 */
const CONSUMER_PANELS: readonly ConsumerPanelSpec[] = [
  { metric: 'cpu', title: 'Top CPU consumers', bar: { key: 'cpu', label: 'CPU %' } },
  { metric: 'mem', title: 'Top memory consumers', bar: { key: 'mem', label: 'Memory %' } },
  { metric: 'disk', title: 'Top disk consumers', bar: { key: 'disk', label: 'Disk %' } },
];

/** Props of {@link TopConsumers}. */
interface TopConsumersProps {
  /** Every host in view, with its three percentages as the summary read reported them. */
  points: readonly ConsumerPoint[];
  /** How many hosts the current filter leaves visible: every caption's `in view` count. */
  hostCount: number;
  /** True while the summary read (or the filtered host list) is still in flight. */
  loading: boolean;
}

/**
 * The three comparison panels. Each card's footer is accurate for the family
 * above it: a panel plots every host in view that reported a value for the
 * family, so a host with no sample for it is counted in "in view" but not in
 * "plotted" — and a panel held to `TOP_CONSUMERS_LIMIT` bars says how many of
 * the hosts in view those bars are. A family nothing reported yet gets
 * `FleetBar`'s own empty message instead of an empty axis.
 */
function TopConsumers({ points, hostCount, loading }: TopConsumersProps): ReactElement {
  return (
    <div style={styles.consumerGrid}>
      {CONSUMER_PANELS.map((panel) => {
        // The rows are built once and both plotted and counted, so the caption
        // can never disagree with the bars it sits under (QA finding F71).
        const rows = fleetBarRows(points, panel.metric);
        const caption =
          rows.length === hostCount
            ? `${hostCountLabel(hostCount)} in view`
            : `${hostCountLabel(rows.length)} plotted · ${hostCountLabel(hostCount)} in view`;

        return (
          // The flex item is the cell, so the card fills the whole basis the
          // grid gives it: a narrow screen wraps the three panels one per row
          // instead of squeezing two charts until a host label drops
          // (QA finding F61).
          <div key={panel.metric} style={styles.consumerCard}>
            <Card title={panel.title} footer={caption}>
              <FleetBar
                data={rows}
                bars={[panel.bar]}
                unit="%"
                loading={loading}
                emptyMessage={CONSUMERS_EMPTY_MESSAGE}
              />
            </Card>
          </div>
        );
      })}
    </div>
  );
}

/* ============================================================================
 * Recent deployments
 * ========================================================================== */

/** Column widths as percentages of the table; they sum to the full width. */
const DEPLOYMENT_WIDTHS = {
  host: '24%',
  kind: '12%',
  status: '18%',
  revision: '30%',
  duration: '16%',
} as const;

/** Props of {@link RecentDeployments}. */
interface RecentDeploymentsProps {
  /** The newest deployments, already sorted and capped by the page. */
  deployments: Deployment[];
  /** Fleet host id → display name, so a row names its host. */
  hostNames: ReadonlyMap<string, string>;
  /** True while the deployment history is still loading. */
  loading: boolean;
  /** True when the deployment read failed; the card says so instead of "none". */
  unavailable: boolean;
}

/**
 * The five most recent deployments, newest first. A row opens that host's
 * Deployments tab. The status badge tone comes from an explicit switch over
 * `DeploymentStatus` — the same mapping the deployment table and progress
 * panel use — never a literal colour.
 */
function RecentDeployments({
  deployments,
  hostNames,
  loading,
  unavailable,
}: RecentDeploymentsProps): ReactElement {
  const navigate = useNavigate();

  const columns: TableColumn<Deployment>[] = [
    {
      key: 'host',
      header: 'Host',
      width: DEPLOYMENT_WIDTHS.host,
      // An id the fleet list no longer carries is shown as itself rather than
      // hidden: a deployment of a removed host is still a real record.
      render: (deployment) => hostNames.get(deployment.host_id) ?? deployment.host_id,
    },
    {
      key: 'kind',
      header: 'Kind',
      width: DEPLOYMENT_WIDTHS.kind,
      render: (deployment) => deployment.kind,
    },
    {
      key: 'status',
      header: 'Status',
      width: DEPLOYMENT_WIDTHS.status,
      render: (deployment) => (
        <StatusBadge
          tone={deploymentStatusTone(deployment.status)}
          label={deployment.status}
        />
      ),
    },
    {
      key: 'revision',
      header: 'Revision',
      width: DEPLOYMENT_WIDTHS.revision,
      render: (deployment) => (
        <span style={styles.revision}>{revisionLabel(deployment)}</span>
      ),
    },
    {
      key: 'duration',
      header: 'Duration',
      align: 'right',
      width: DEPLOYMENT_WIDTHS.duration,
      render: (deployment) => (
        <span style={styles.duration}>{deploymentDurationLabel(deployment)}</span>
      ),
    },
  ];

  const showTable = !(unavailable && deployments.length === 0);

  return (
    <Card title={RECENT_DEPLOYMENTS_TITLE}>
      {unavailable ? (
        <p role="status" style={styles.notice}>
          {DEPLOYMENTS_UNAVAILABLE_MESSAGE}
        </p>
      ) : null}
      {showTable ? (
        <Table
          columns={columns}
          rows={deployments}
          rowKey={(deployment) => String(deployment.id)}
          empty={RECENT_DEPLOYMENTS_EMPTY_MESSAGE}
          loading={loading}
          caption={RECENT_DEPLOYMENTS_CAPTION}
          onRowClick={(deployment) => {
            // A row click has no result to await, so the navigation promise is
            // deliberately discarded rather than left floating.
            void navigate(hostDeploymentsPath(deployment.host_id));
          }}
        />
      ) : null}
    </Card>
  );
}


/* ============================================================================
 * The page
 * ========================================================================== */

/**
 * The `/` route: the fleet overview. It owns the client-only host scope, the
 * four reads the screen composes, the push subscription that refreshes them and
 * the page-level states that stand in for the body when the fleet is loading,
 * unreadable or empty.
 */
export function FleetOverviewPage(): ReactElement {
  const now = useNow();
  const { subscribe } = useStream();
  const [scope, setScope] = useState<FleetHostScope>(EMPTY_FLEET_HOST_SCOPE);

  // `fleet` is the one topic this screen holds. `useStream` only invalidates the
  // query keys the envelopes cover, so nothing is stored here and no poll is
  // added: `subscribe` returns the disposer that releases exactly the reference
  // this effect added, and running it on unmount unsubscribes.
  useEffect(() => subscribe([FLEET_TOPIC]), [subscribe]);

  // The one aggregate read behind the whole screen. `GET /hosts/summary`
  // filters by label on the server, so the label is a query parameter, and the
  // fixed one-hour look-back lets the server pick the resolution for the row
  // sparklines (plan 0.4.4, plan 0.6.4). Every panel below reads this response.
  const summaryParams = useMemo<HostSummaryParams>(
    () =>
      scope.label === null
        ? { from: TREND_WINDOW_FROM }
        : { label: scope.label, from: TREND_WINDOW_FROM },
    [scope.label],
  );
  const summaryQuery = useHostSummaries(summaryParams);

  // Firing and acknowledged instances both feed the summary cards, which count
  // each state itself, and the firing read also feeds the firing-alert panel
  // below. Resolved instances are history and are not requested.
  const firingAlertsQuery = useAlerts({ state: 'firing' });
  const acknowledgedAlertsQuery = useAlerts({ state: 'acknowledged' });
  const deploymentsQuery = useDeployments();

  const rows = summaryQuery.data?.hosts ?? NO_ROWS;
  // The fleet's size before the label filter, so the header can state both the
  // rows in view and the fleet they were drawn from.
  const fleetHostCount = summaryQuery.data?.total ?? 0;

  // Free-text search is the one client-side filter: `GET /hosts/summary`
  // accepts `?label=&status=&from=&to=` only (plan 0.7.3), so there is no term
  // to send.
  const filteredRows = useMemo(
    () => rows.filter((row) => matchesSearch(row.host, scope.search)),
    [rows, scope.search],
  );
  const filteredHosts = useMemo(
    () => filteredRows.map((row) => row.host),
    [filteredRows],
  );

  const firingAlerts = firingAlertsQuery.data;
  const acknowledgedAlerts = acknowledgedAlertsQuery.data;
  const alerts = useMemo<AlertWithContext[]>(() => {
    if (firingAlerts === undefined && acknowledgedAlerts === undefined) {
      return NO_ALERTS;
    }
    return [...(firingAlerts ?? NO_ALERTS), ...(acknowledgedAlerts ?? NO_ALERTS)];
  }, [firingAlerts, acknowledgedAlerts]);
  const alertsUnavailable = firingAlertsQuery.isError || acknowledgedAlertsQuery.isError;

  // `GET /deployments` takes no sort parameter, so the newest five are picked
  // here.
  const deployments = deploymentsQuery.data;
  const recentDeployments = useMemo<Deployment[]>(() => {
    if (deployments === undefined) {
      return NO_DEPLOYMENTS;
    }
    return [...deployments]
      .sort((left, right) => startedAtMs(right) - startedAtMs(left))
      .slice(0, RECENT_DEPLOYMENT_LIMIT);
  }, [deployments]);

  // Every host the summary read returned, so a deployment row still names its
  // host after the search has hidden that host from the table.
  const hostNames = useMemo(() => {
    const names = new Map<string, string>();
    for (const row of rows) {
      names.set(row.host.id, row.host.name);
    }
    return names;
  }, [rows]);

  // The consumer bars and the row sparklines both come from the summary rows in
  // view — no per-host read, so the request count stays flat as the fleet grows.
  const points = useMemo(() => consumerPoints(filteredRows), [filteredRows]);
  const trends = useMemo(() => hostTrends(filteredRows), [filteredRows]);

  const activeFilter = scope.label !== null || scope.search.trim() !== '';
  // A failed read replaces the body: an empty table on failure would read as an
  // empty fleet (plan 0.7.5, plan 0.14.1).
  const loadError = summaryQuery.error;

  const clearFilters = (): void => {
    setScope(EMPTY_FLEET_HOST_SCOPE);
  };

  const handleScopeChange = (next: FleetHostScope): void => {
    setScope(next);
  };

  const retry = (): void => {
    void summaryQuery.refetch();
  };

  const hasFleetData = summaryQuery.data !== undefined;
  const subtitle = hasFleetData
    ? `${filteredHosts.length} of ${hostCountLabel(fleetHostCount)}`
    : null;

  let body: ReactElement;
  if (loadError !== null) {
    body = (
      <StateMessage kind="error" message={describeLoadError(loadError)} onRetry={retry} />
    );
  } else if (summaryQuery.isPending) {
    // Cold start: nothing about the fleet is known yet, so one message stands
    // in for six empty panels.
    body = <StateMessage kind="loading" message={LOADING_MESSAGE} />;
  } else if (fleetHostCount === 0 && !activeFilter) {
    body = <StateMessage kind="empty" message={EMPTY_FLEET_MESSAGE} />;
  } else {
    // Only when the filtered list has landed and is empty is the fleet
    // genuinely filterless: a list still in flight must not be reported as
    // "no hosts match".
    const noMatches = !summaryQuery.isPending && filteredHosts.length === 0;
    body = (
      <>
        {/* The hosts in view, so the six status cards count the rows the table
            below lists rather than the whole fleet. */}
        <FleetSummaryCards
          hosts={filteredHosts}
          alerts={alerts}
          loading={summaryQuery.isPending}
        />

        {/* The firing list carries the operator-gated acknowledge / resolve /
            silence controls, so plan 0.7.5's alert actions are reachable from
            the overview itself. One failed alert read yields one notice: the
            card states it rather than a second page-level line. */}
        <FiringAlertsCard
          alerts={firingAlertsQuery.data ?? NO_ALERTS}
          loading={firingAlertsQuery.isPending}
          unavailable={alertsUnavailable}
          now={now}
        />

        <NotReportingCard hosts={filteredHosts} now={now} />

        {noMatches ? (
          <StateMessage kind="empty" message={NO_MATCH_MESSAGE}>
            <Button variant="secondary" onClick={clearFilters}>
              {CLEAR_FILTERS_LABEL}
            </Button>
          </StateMessage>
        ) : (
          <>
            <HostTable
              hosts={filteredHosts}
              loading={summaryQuery.isPending}
              trends={trends}
            />
            <TopConsumers
              points={points}
              hostCount={filteredHosts.length}
              loading={summaryQuery.isPending}
            />
          </>
        )}

        <RecentDeployments
          deployments={recentDeployments}
          hostNames={hostNames}
          loading={deploymentsQuery.isPending}
          unavailable={deploymentsQuery.isError}
        />
      </>
    );
  }

  return (
    <section aria-label={PAGE_REGION_LABEL} style={styles.root}>
      <header style={styles.header}>
        <div style={styles.heading}>
          <h1 style={styles.title}>{PAGE_TITLE}</h1>
          {subtitle === null ? null : <p style={styles.subtitle}>{subtitle}</p>}
        </div>
        {hasFleetData ? (
          <div style={styles.scope}>
            {/* Label filter and host search only: the shell's header already
                mounts the one host picker on screen (QA finding F08). */}
            <HostScopeSelector
              value={scope}
              onChange={handleScopeChange}
              showHost={false}
              ariaLabel={FILTER_GROUP_LABEL}
            />
          </div>
        ) : null}
      </header>
      {body}
    </section>
  );
}

/**
 * Default export alongside the named one, so `router.tsx` can import the route
 * element either way.
 */
export default FleetOverviewPage;

