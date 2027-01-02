/**
 * Fleetview dashboard data access: every read hook and every mutation the SPA
 * uses, over TanStack Query (`@tanstack/react-query` 5.x, plan 0.5.4).
 *
 * Screens never call `request` themselves, never keep server data in component
 * state and never pick a poll cadence of their own: endpoint paths come from
 * the API table in plan 0.7.3, cadences from the per-surface delivery table in
 * plan 0.4.5, and server state is owned by TanStack Query alone (plan 0.14.1).
 * `hooks/useStream.ts` invalidates query keys on push; every mutation here
 * invalidates the keys its write affects; nothing writes a server row into the
 * cache by hand.
 *
 * Conventions this module keeps:
 * - One hook per endpoint, no composite hooks: a screen that needs two reads
 *   calls two hooks.
 * - Paths are `/api/v1`-relative (`/hosts`), because `client.ts` adds the
 *   prefix. Every path segment interpolated from a variable passes through
 *   `seg()`, which URL-encodes it.
 * - Hook arguments are camelCase; the wire is snake_case. The API's parameter
 *   names (`host_id`, `source_id`, `user_id`, `host_ids`, `include_external`,
 *   `all`, `level`, `q`, `limit`, `cursor`, `from`, `to`, `target`, `family`)
 *   are written as literals at each call site — a camelCase parameter name
 *   reaching the wire is the one silent bug this file can have.
 * - Reads return `UseQueryResult<T, ApiRequestError>` and mutations
 *   `UseMutationResult<T, ApiRequestError, TVariables>`. `ApiRequestError`
 *   already carries `status`, `code`, `details` and `retryAfterSeconds`, so
 *   nothing here wraps or re-shapes it.
 * - Nothing here imports `react`, `hooks/*`, `components/*` or `features/*`:
 *   this module sits below all of them, and importing upward would invert the
 *   `api` -> `hooks` -> `features` generation order.
 * - No secret enters a query key or a cache entry: a key holds ids and filters
 *   only, and the two one-time agent tokens live in mutation results the
 *   caller shows once.
 */
import {
  keepPreviousData,
  useMutation,
  useQuery,
  useQueryClient,
} from '@tanstack/react-query';
import type {
  QueryClient,
  UseMutationResult,
  UseQueryResult,
} from '@tanstack/react-query';

import { request, streamNdjson } from './client';
import type { ApiRequestError } from './client';
import { clampTerminalGeometry } from './terminalGeometry';
import type {
  AgentTokenResponse,
  AlertAckRequest,
  AlertInstance,
  AlertResolveRequest,
  AlertRule,
  AlertRuleCreateRequest,
  AlertRuleOverride,
  AlertRuleOverridePutRequest,
  AlertRuleUpdateRequest,
  AlertRuleWithOverrides,
  AlertSilenceRequest,
  AlertState,
  AlertWithContext,
  AuditFilters,
  ChannelStatus,
  Container,
  ContainerAction,
  ContainerActionResponse,
  Deployment,
  DeploymentAccepted,
  DeploymentCreateRequest,
  DeploymentFilters,
  DeploymentTarget,
  DeploymentTargetCreateRequest,
  HealthReport,
  HostAction,
  HostCreateRequest,
  HostCreated,
  HostDetailResponse,
  HostStatus,
  HostSummary,
  HostSummaryList,
  HostUpdateRequest,
  ImagePullFrame,
  Incident,
  LogSearchParams,
  LogSearchResponse,
  LogSource,
  LogSourceCreateRequest,
  LogSourceUpdateRequest,
  MetricFamily,
  MetricResponse,
  MetricSeries,
  ProbeResponse,
  RollbackRequest,
  RollbackResponse,
  ServiceCheck,
  ServiceCheckCreateRequest,
  ServiceCheckUpdateRequest,
  ServiceHealthResponse,
  ServiceQueryParams,
  ServiceWithStatus,
  SeriesPoint,
  SlaReportResponse,
  TerminalSession,
  TopologySnapshot,
  UptimeResponse,
  User,
  UserCreateRequest,
  UserUpdateRequest,
} from './types';

/* ============================================================================
 * Hook argument types
 * ========================================================================== */

/** Filters of `GET /api/v1/hosts` (plan 0.7.3); the wire names are the same. */
export interface HostFilters {
  label?: string;
  status?: HostStatus;
}

/**
 * Parameters of `useHostSummaries` (`GET /api/v1/hosts/summary`): the fleet
 * list's own filters plus the window the per-host CPU trend covers. `from`
 * takes a relative look-back (`-1h`) or an ISO-8601 timestamp and `to` an
 * ISO-8601 timestamp; the server picks the resolution from that window
 * (plan 0.4.4), so no step or bucket parameter exists to send.
 */
export interface HostSummaryParams extends HostFilters {
  from?: string;
  to?: string;
}

/**
 * Filters of `GET /api/v1/alerts`. `host_id` and the window bounds keep the
 * API's own names because they are sent verbatim as the query string.
 */
export interface AlertFilters {
  state?: AlertState;
  host_id?: string;
  from?: string;
  to?: string;
}

/** An ISO-8601 `from`/`to` window, as every range-scoped read takes it. */
export interface TimeWindow {
  from: string;
  to: string;
}

/**
 * Caller-side suppression for any read hook: `enabled: false` holds the
 * request back on top of the hook's own id guard, for a tab or panel that is
 * mounted while hidden. Omit it and the hook's own guard decides.
 */
export interface QueryOptions {
  enabled?: boolean;
}

/**
 * Options of `useSlaReport`. `keepPrevious` is the one query-option override
 * the report hooks accept: with it the report already on screen stays in
 * `data` while a newly keyed report loads (`isFetching` is true and
 * `isPlaceholderData` marks the rows as previous), so the SLA table can flag
 * itself as updating instead of blanking on a window or host-scope change.
 */
export interface SlaReportOptions extends QueryOptions {
  keepPrevious?: boolean;
}

/**
 * Options of `useLogSearch`. `keepPrevious` holds the page already on screen in
 * `data` while a page keyed by another cursor loads (`isFetching` is true and
 * `isPlaceholderData` marks the rows as the previous page), so a paged results
 * table keeps its rows under a loading line instead of emptying on every page
 * request. It is opt-in because the same hook feeds the host log tab, which
 * appends each page to the pages already read: a placeholder there would repeat
 * the page it keeps.
 */
export interface LogSearchOptions extends QueryOptions {
  keepPrevious?: boolean;
}

/**
 * Options of `useContainers`. `all` defaults to true, because an operator has
 * to see a stopped container — it is the state they are usually looking for.
 */
export interface ContainersOptions extends QueryOptions {
  all?: boolean;
}

/**
 * Parameters of `useHostMetrics`. `rangeKey` identifies the selected range
 * (`hooks/useMetricRange.ts` supplies its `range`) and is the only part of the
 * window that enters the query key, so advancing `to` with the report interval
 * refetches the same cache entry instead of creating a new one.
 */
export interface HostMetricParams {
  family: MetricFamily;
  from: string;
  to: string;
  rangeKey: string;
}

/**
 * Options of {@link hostMetricsQueryOptions}. `incrementalPolls` defaults to
 * `false`, which keeps the plain full-window poll every caller had before
 * (the fleet overview's sparkline fan-out spreads these options straight into
 * `useQueries`).
 */
export interface HostMetricsPollOptions {
  /**
   * Poll only the trailing slice of a raw window and merge it into the
   * response already cached for the window, instead of re-reading the whole
   * window every report interval. The cadence stays 30 s either way; only the
   * bytes each poll reads change. A first read, a rolled-up window (5m or 1h)
   * and a cache older than the tail span still read the full window.
   */
  incrementalPolls?: boolean;
}

/**
 * Response of `POST /api/v1/alerts/{id}/ack`, `/resolve` and `/silence`: the
 * alert instance after the transition (plan 0.7.3).
 */
export interface AlertInstanceResponse {
  instance: AlertInstance;
}

/** Response of `POST /api/v1/alert-rules` and `PATCH /api/v1/alert-rules/{id}`. */
export interface AlertRuleResponse {
  rule: AlertRule;
}

/** Response of `PUT /api/v1/alert-rules/{id}/overrides/{host_id}`. */
export interface AlertRuleOverrideResponse {
  override: AlertRuleOverride;
}

/** Response of `POST /api/v1/users` and `PATCH /api/v1/users/{id}`. */
export interface UserResponse {
  user: User;
}

/** Response of `PATCH /api/v1/hosts/{id}`. */
export interface HostResponse {
  host: HostSummary;
}

/** Response of `POST` and `PATCH` on `/api/v1/hosts/{id}/log-sources`. */
export interface LogSourceResponse {
  source: LogSource;
}

/** Response of `POST` and `PATCH` on `/api/v1/hosts/{id}/service-checks`. */
export interface ServiceCheckResponse {
  check: ServiceCheck;
}

/**
 * Response of `POST /api/v1/hosts/{id}/deployment-targets`: the stored target
 * under `target`, the `{target}` wrapper plan 0.7.3 publishes for the create.
 * It is the same `DeploymentTarget` shape `GET .../deployment-targets` lists.
 */
export interface DeploymentTargetResponse {
  target: DeploymentTarget;
}

/* ============================================================================
 * Query keys
 * ========================================================================== */

/**
 * Every query key in the dashboard, produced in one place.
 *
 * Two properties this object guarantees, because `hooks/useStream.ts` and the
 * mutations below rely on them:
 *
 * 1. `['host', hostId]` is a prefix of the metrics, containers, log-source,
 *    service-check and deployment-target keys, and `['hosts']` is the root of
 *    the fleet list. Invalidating `queryKeys.host(id)` therefore refreshes a
 *    host's whole subtree, which is what the `host.status` and `action.result`
 *    stream envelopes need, and invalidating `['hosts']` reaches every
 *    filtered fleet list.
 *    The container list has one key per `all` flag, so `hostContainersRoot(id)`
 *    is the prefix that covers both and is what the container mutations
 *    invalidate.
 * 2. `['deployments']` is the root the deployment list is keyed under, and it
 *    is what a `deployment.status` envelope invalidates: the progress panel
 *    reads the unfiltered list through `useDeployments`, and plan 0.7.3
 *    defines no single-deployment read to key on an id of its own.
 *
 * The prefixes `['hosts']`, `['host', id]`, `['alerts']`, `['services']` and
 * `['deployments']` are the literals the stream hook invalidates by; no key
 * here may start with anything else for those surfaces.
 */
export const queryKeys = {
  hosts: (filters?: HostFilters) => ['hosts', filters ?? null] as const,
  // The fleet overview's aggregate read. It stays under the `['hosts']` prefix
  // so a `host.status` or `host.metric_summary` envelope and every host
  // mutation reach it with the fleet list.
  hostSummaries: (params?: HostSummaryParams) => ['hosts', 'summary', params ?? null] as const,
  host: (hostId: string) => ['host', hostId] as const,
  hostMetrics: (hostId: string, family: MetricFamily, rangeKey: string) =>
    ['host', hostId, 'metrics', family, rangeKey] as const,
  hostContainers: (hostId: string, all: boolean) => ['host', hostId, 'containers', all] as const,
  // Root prefix of the container list: covers both the `all=true` and the
  // `all=false` keys, which the leaf `hostContainers(id, all)` cannot.
  hostContainersRoot: (hostId: string) => ['host', hostId, 'containers'] as const,
  hostLogSources: (hostId: string) => ['host', hostId, 'log-sources'] as const,
  hostServiceChecks: (hostId: string) => ['host', hostId, 'service-checks'] as const,
  hostDeploymentTargets: (hostId: string) => ['host', hostId, 'deployment-targets'] as const,
  services: (params?: ServiceQueryParams) => ['services', params ?? null] as const,
  // `Service.id` is a numeric row id on the wire (types.ts), so the id segment
  // accepts either form: a number from a loaded service, a string from a URL.
  serviceHealth: (serviceId: number | string, window: TimeWindow) =>
    ['services', serviceId, 'health', window] as const,
  alertRules: () => ['alertRules'] as const,
  alerts: (filters?: AlertFilters) => ['alerts', filters ?? null] as const,
  topology: (includeExternal: boolean) => ['topology', includeExternal] as const,
  deployments: (filters?: DeploymentFilters) => ['deployments', filters ?? null] as const,
  logs: (params: LogSearchParams) => ['logs', params] as const,
  uptime: (params: TimeWindow & { host_id?: string }) => ['uptime', params] as const,
  sla: (params: TimeWindow & { host_ids?: string[]; target: number }) => ['sla', params] as const,
  incidents: (params: TimeWindow & { host_id?: string }) => ['incidents', params] as const,
  audit: (filters?: AuditFilters) => ['audit', filters ?? null] as const,
  users: () => ['users'] as const,
  systemHealth: () => ['system', 'health'] as const,
  channelStatus: () => ['settings', 'channels'] as const,
} as const;

/**
 * Prefix roots used when a mutation invalidates a whole surface. Each equals
 * the first segment of its `queryKeys` entry, so TanStack Query's default
 * prefix matching reaches every filtered key beneath it.
 */
const HOSTS_ROOT = ['hosts'] as const;
const ALERTS_ROOT = ['alerts'] as const;
const ALERT_RULES_ROOT = ['alertRules'] as const;
const DEPLOYMENTS_ROOT = ['deployments'] as const;
const SERVICES_ROOT = ['services'] as const;
const USERS_ROOT = ['users'] as const;

/* ============================================================================
 * Request helpers
 * ========================================================================== */

/* ============================================================================
 * Poll cadences (plan 0.4.5)
 *
 * One constant per surface the delivery table names: a cadence written at two
 * call sites is two chances to drift from the table. A surface the plan pushes
 * at carries its interval commented as a fallback, so it is not "optimised"
 * away.
 * ========================================================================== */

/** Fleet rows: push is primary, this is the fallback poll (plan 0.4.5). */
const FLEET_FALLBACK_POLL_MS = 15_000;
/**
 * Host detail: a 15 s poll, refreshed early when an `action.result` envelope
 * on `host:<id>` invalidates `['host', id]`. Plan 0.4.5 pushes no host row, so
 * the poll is the refresh.
 */
const HOST_DETAIL_POLL_MS = 15_000;
/** Charts: one report interval, so data is at most 30 s old (plan 0.4.5). */
const CHART_POLL_MS = 30_000;
/**
 * How much of a raw chart window an incremental poll re-reads: three report
 * intervals. The poll runs once per interval, so a delayed poll, or one skipped
 * while the tab was busy, is still inside the tail and the window stays
 * gapless; a longer gap (a hidden tab, a poll that failed twice) falls back to
 * a full-window read, which heals whatever the tail did not cover.
 */
const RAW_TAIL_POLL_SPAN_MS = 3 * CHART_POLL_MS;
/**
 * Container list: 15 s while the read is live, plus immediate invalidation
 * after an action (plan 0.4.5). A read that has settled in a visible failure is
 * polled no further: the surface states the cause and offers Retry, a push
 * invalidation of `['host', id]` or the operator's Retry/Refresh refetches it,
 * and the first success restores the 15 s poll.
 */
const CONTAINER_POLL_MS = 15_000;
/** Services: push on `host:<id>` plus a 30 s poll (plan 0.4.5). */
const SERVICES_POLL_MS = 30_000;
/** Alerts: push on topic `alerts` plus a 30 s poll (plan 0.4.5). */
const ALERTS_POLL_MS = 30_000;
/** Topology: 30 s server-side snapshot poll (plan 0.4.5). */
const TOPOLOGY_POLL_MS = 30_000;
/** Deployment progress: 10 s only while a row is running (plan 0.4.5). */
const ACTIVE_DEPLOYMENT_POLL_MS = 10_000;

/** A value a query string may carry; arrays repeat the key once per item. */
type QueryParamValue = string | number | boolean | undefined | null | string[];

/**
 * Encode one interpolated path segment. Every id that reaches a path — host,
 * container, service, alert, rule, user, deployment, log source, check — goes
 * through here, so no value can add a path segment or a query parameter.
 */
function seg(value: string | number): string {
  return encodeURIComponent(String(value));
}

/**
 * Build the query string of a request from the API's own (snake_case)
 * parameter names.
 *
 * `undefined`, `null` and the empty string are omitted, arrays repeat the key
 * once per non-empty item (`host_ids=a&host_ids=b`), and both keys and values
 * are URL-encoded. The result is `''` when nothing is left, otherwise it
 * starts with `?`, so a call site appends it directly to a path.
 */
function toQueryString(params: Record<string, QueryParamValue>): string {
  const pairs: string[] = [];
  for (const [key, value] of Object.entries(params)) {
    if (value === undefined || value === null) {
      continue;
    }
    if (Array.isArray(value)) {
      for (const item of value) {
        if (item === '') {
          continue;
        }
        pairs.push(`${encodeURIComponent(key)}=${encodeURIComponent(item)}`);
      }
      continue;
    }
    const text = typeof value === 'string' ? value : String(value);
    if (text === '') {
      continue;
    }
    pairs.push(`${encodeURIComponent(key)}=${encodeURIComponent(text)}`);
  }
  return pairs.length === 0 ? '' : `?${pairs.join('&')}`;
}

/**
 * Whether an id-scoped read may run: the id must be present, because a route
 * transition can render a screen once before its parameter exists, and the
 * caller must not have suppressed the hook.
 */
function isReadEnabled(id: string | number, options?: QueryOptions): boolean {
  const idPresent = typeof id === 'number' ? Number.isFinite(id) : id !== '';
  return idPresent && options?.enabled !== false;
}

/**
 * Invalidate every listed key prefix and resolve once the refetches the
 * invalidation triggered have settled. Most mutations return this from
 * `onSuccess`, so a caller awaiting `mutateAsync` observes the affected reads
 * refreshed rather than merely marked stale.
 *
 * A hook whose callers must act on the write's own success — `useUpdateHost`,
 * `useRotateHostToken` and `useDeleteHost` — starts the invalidation with
 * `void invalidate(...)` instead of returning it: TanStack Query awaits the
 * hook-level `onSuccess` before dispatching success to the per-call
 * `mutate(vars, { onSuccess })` callbacks, so a returned promise would hold
 * those callbacks until the fleet refetch settled. The invalidation still runs
 * synchronously inside `onSuccess`, and `refetchQueries` catches per-query
 * failures by default, so the non-awaited promise cannot reject.
 */
function invalidate(
  queryClient: QueryClient,
  keys: readonly (readonly unknown[])[],
): Promise<void> {
  return Promise.all(keys.map((queryKey) => queryClient.invalidateQueries({ queryKey }))).then(
    () => undefined,
  );
}

/* ============================================================================
 * Read hooks — fleet and hosts
 * ========================================================================== */

/**
 * The fleet list (`GET /api/v1/hosts`).
 *
 * Push on topic `fleet` is the primary update path; the 15 s poll is the
 * fallback for a dropped stream (plan 0.4.5), so it stays even though the
 * stream refreshes the list immediately.
 */
export function useHosts(
  filters?: HostFilters,
  options?: QueryOptions,
): UseQueryResult<HostSummary[], ApiRequestError> {
  return useQuery<HostSummary[], ApiRequestError>({
    queryKey: queryKeys.hosts(filters),
    queryFn: ({ signal }) =>
      request<HostSummary[]>(
        `/hosts${toQueryString({ label: filters?.label, status: filters?.status })}`,
        { signal },
      ),
    enabled: options?.enabled !== false,
    refetchInterval: FLEET_FALLBACK_POLL_MS,
  });
}

/**
 * The fleet overview's one aggregate read (`GET /api/v1/hosts/summary`): the
 * fleet rows with each host's newest cpu, memory and disk sample and its CPU
 * trend, answered by four fleet-wide store reads whatever the size of the
 * fleet.
 *
 * The 15 s interval is the fleet fallback poll of plan 0.4.5: push on topic
 * `fleet` is the primary update path and `useStream` invalidates `['hosts']`,
 * which reaches this key, so the poll only covers a dropped stream. `from` is
 * the trend window and nothing else: the server chooses the resolution from it
 * (plan 0.4.4), so this hook can never ask for a step or a bucket.
 */
export function useHostSummaries(
  params?: HostSummaryParams,
  options?: QueryOptions,
): UseQueryResult<HostSummaryList, ApiRequestError> {
  return useQuery<HostSummaryList, ApiRequestError>({
    queryKey: queryKeys.hostSummaries(params),
    queryFn: ({ signal }) =>
      request<HostSummaryList>(
        `/hosts/summary${toQueryString({
          label: params?.label,
          status: params?.status,
          from: params?.from,
          to: params?.to,
        })}`,
        { signal },
      ),
    enabled: options?.enabled !== false,
    refetchInterval: FLEET_FALLBACK_POLL_MS,
  });
}

/**
 * The one definition of the host detail read (`GET /api/v1/hosts/{id}`): key,
 * path encoding, fetcher and cadence in a single place, so `useHost` and any
 * other observer of `['host', id]` read the same cache entry and cannot drift
 * apart (plan 0.7.1).
 *
 * The 15 s interval is the host-detail poll of plan 0.4.5: the read is polled,
 * and refreshed early when an `action.result` envelope on `host:<id>`
 * invalidates this same `['host', id]` entry. 15 s is tighter than the
 * one-report-interval staleness bound of N5, so the host screen stays within it.
 *
 * A `404` ends the poll. The server has stated the host does not exist, and
 * the unknown-host screen states exactly that with a way back to the fleet
 * (plan 0.7.5), so re-reading every 15 s could only return the same definitive
 * answer and log it to the console again. Every other failure — an unreachable
 * backend, a storage outage — is transient and keeps the cadence. The interval
 * is a function of the query so query-core recomputes it on each state change:
 * that is what lets the settled 404 clear the timer the live poll armed.
 */
export function hostDetailQueryOptions(hostId: string) {
  return {
    queryKey: queryKeys.host(hostId),
    queryFn: ({ signal }: { signal: AbortSignal }): Promise<HostDetailResponse> =>
      request<HostDetailResponse>(`/hosts/${seg(hostId)}`, { signal }),
    refetchInterval: (query: { state: { error: ApiRequestError | null } }): number | false =>
      query.state.error?.status === 404 ? false : HOST_DETAIL_POLL_MS,
  };
}

/**
 * One host's detail summary (`GET /api/v1/hosts/{id}`): the host row, its
 * counts and its newest sample per metric family. A 15 s poll, refreshed early
 * when an `action.result` envelope on `host:<id>` invalidates `['host', id]`
 * (plan 0.4.5 pushes no host row), and stopped once the server answers `404`:
 * the host does not exist. The read itself is `hostDetailQueryOptions`.
 */
export function useHost(
  hostId: string,
  options?: QueryOptions,
): UseQueryResult<HostDetailResponse, ApiRequestError> {
  return useQuery<HostDetailResponse, ApiRequestError>({
    ...hostDetailQueryOptions(hostId),
    enabled: isReadEnabled(hostId, options),
  });
}

/** Path of one host's chart-series read for a window; only `family`, `from` and `to` reach the wire. */
function hostMetricsPath(hostId: string, family: MetricFamily, from: string, to: string): string {
  return `/hosts/${seg(hostId)}/metrics${toQueryString({ family, from, to })}`;
}

/**
 * The identity of one series inside a metrics response: its field together
 * with its tag map. The server groups records by the field and the family's
 * tag columns (plan 0.7.3), so two series are the same series only when both
 * agree — `cpu` carries several fields under one tag tuple and `disk` carries
 * one field per filesystem. Tag keys are sorted, so two maps that differ only
 * in insertion order are still one identity.
 */
function seriesIdentity(entry: MetricSeries): string {
  const tags = Object.entries(entry.tag).sort(([left], [right]) =>
    left < right ? -1 : left > right ? 1 : 0,
  );
  return JSON.stringify([entry.field, tags]);
}

/**
 * Merges a trailing raw read into the response cached for the chart's window.
 *
 * Invariants:
 * - Series are matched by identity — field plus tag map — so one filesystem's
 *   `used_percent` never absorbs another's, and a series only the tail carries
 *   is kept in its own right, after the series the window already had.
 * - Points are keyed by their instant: a timestamp present in both reads keeps
 *   the tail's value, because the tail is the later read of that instant. A
 *   point whose timestamp cannot be read cannot be placed in the window and is
 *   dropped.
 * - Only points inside `[from, to]` survive, so a window that has slid forward
 *   loses its left edge rather than growing without bound, and the points come
 *   back in ascending time order, the order the server sends them in.
 * - A series left with no point in the window is dropped, which is what the
 *   server answers once a filesystem or an interface has not reported inside
 *   the window at all: keeping it would add a row of em dashes to the disk
 *   breakdown for a mount no window sample mentions.
 * - The merged response keeps `previous.resolution`: the tail's echo describes
 *   the narrow tail window, not the chart's window, and the resolution caption
 *   beside the chart must not change because a poll happened.
 */
export function mergeMetricWindows(
  previous: MetricResponse,
  tail: MetricResponse,
  from: string,
  to: string,
): MetricResponse {
  const fromMs = Date.parse(from);
  const toMs = Date.parse(to);
  const inWindow = (ms: number): boolean =>
    Number.isFinite(ms) &&
    (!Number.isFinite(fromMs) || ms >= fromMs) &&
    (!Number.isFinite(toMs) || ms <= toMs);

  interface MergedSeries {
    readonly field: string;
    readonly tag: Record<string, string>;
    readonly points: Map<number, SeriesPoint>;
  }

  const merged = new Map<string, MergedSeries>();
  // `previous` first, `tail` second: a later write for the same instant is the
  // tail's, which is what makes the tail win a shared timestamp.
  for (const response of [previous, tail]) {
    for (const entry of response.series) {
      const identity = seriesIdentity(entry);
      let target = merged.get(identity);
      if (target === undefined) {
        target = { field: entry.field, tag: entry.tag, points: new Map<number, SeriesPoint>() };
        merged.set(identity, target);
      }
      for (const point of entry.points) {
        const ms = Date.parse(point[0]);
        if (inWindow(ms)) {
          target.points.set(ms, point);
        }
      }
    }
  }

  const series = [...merged.values()].flatMap((entry) => {
    if (entry.points.size === 0) {
      return [];
    }
    return [
      {
        field: entry.field,
        tag: entry.tag,
        points: [...entry.points.entries()]
          .sort((left, right) => left[0] - right[0])
          .map(([, point]) => point),
      },
    ];
  });

  return { resolution: previous.resolution, series };
}

/**
 * The one definition of a host's chart-series read
 * (`GET /api/v1/hosts/{id}/metrics`): key, path encoding, fetcher and cadence
 * in a single place, so every observer of
 * `['host', id, 'metrics', family, rangeKey]` reads the same cache entry and
 * cannot drift apart (plan 0.7.3).
 *
 * Only `family`, `from` and `to` reach the wire: the server picks the
 * resolution from the window (raw <= 6h, 5m <= 30d, 1h beyond, plan 0.4.4), so
 * no `step`, `bucket` or `resolution` parameter may ever be sent from here. The
 * 30 s interval is one report interval (plan 0.4.5, N5) and is never lengthened
 * to save bytes: chart data stays at most one report interval old whatever the
 * selected range is.
 *
 * With `options.incrementalPolls` a raw window keeps that 30 s cadence but
 * stops re-reading itself: a 6 h raw chart holds 720 samples per series, and
 * polling all of them every report interval is some 200 KiB per poll for the
 * 720 samples the previous poll already returned. The poll therefore re-reads
 * only the trailing `RAW_TAIL_POLL_SPAN_MS` of the window and merges it into
 * the cached response (`mergeMetricWindows`). The tail read happens only when
 * there is a cached response, the server answered that response at `raw`, and
 * it was updated within the tail span — a first read, a rolled-up window, a
 * tab that went hidden or a poll that failed beyond the span reads the full
 * window instead, which heals any hole the tail did not cover.
 */
export function hostMetricsQueryOptions(
  hostId: string,
  params: HostMetricParams,
  options?: HostMetricsPollOptions,
) {
  const queryKey = queryKeys.hostMetrics(hostId, params.family, params.rangeKey);
  return {
    queryKey,
    queryFn: async ({
      signal,
      client,
      queryKey: contextKey,
    }: {
      signal: AbortSignal;
      client: QueryClient;
      queryKey: readonly unknown[];
    }): Promise<MetricResponse> => {
      const fullWindow = (): Promise<MetricResponse> =>
        request<MetricResponse>(hostMetricsPath(hostId, params.family, params.from, params.to), {
          signal,
        });
      if (options?.incrementalPolls !== true) {
        return fullWindow();
      }

      const previous = client.getQueryData<MetricResponse>(contextKey);
      const updatedAt = client.getQueryState(contextKey)?.dataUpdatedAt ?? 0;
      const toMs = Date.parse(params.to);
      if (
        previous === undefined ||
        previous.resolution !== 'raw' ||
        updatedAt === 0 ||
        !Number.isFinite(toMs) ||
        Date.now() - updatedAt > RAW_TAIL_POLL_SPAN_MS
      ) {
        return fullWindow();
      }

      // The tail never reaches back past the chart's own window, so a window
      // shorter than the span still asks for exactly what it shows.
      const fromMs = Date.parse(params.from);
      const spanStartMs = toMs - RAW_TAIL_POLL_SPAN_MS;
      const tailFromMs = Number.isFinite(fromMs) ? Math.max(fromMs, spanStartMs) : spanStartMs;
      if (tailFromMs >= toMs) {
        return fullWindow();
      }

      const tail = await request<MetricResponse>(
        hostMetricsPath(hostId, params.family, new Date(tailFromMs).toISOString(), params.to),
        { signal },
      );
      // A tail the server did not answer from the raw bucket describes a
      // different resolution than the cached window, and merging the two would
      // mix 5-minute means into raw samples: re-read the window instead.
      if (tail.resolution !== previous.resolution) {
        return fullWindow();
      }
      return mergeMetricWindows(previous, tail, params.from, params.to);
    },
    refetchInterval: CHART_POLL_MS,
  };
}

/**
 * Chart series for one host and metric family (`GET /api/v1/hosts/{id}/metrics`),
 * spread from `hostMetricsQueryOptions` — the one definition of that read — so
 * the key, path encoding, wire parameters and the 30 s poll are shared rather
 * than copied.
 *
 * The poll is incremental (`incrementalPolls`): every host-detail chart surface
 * through this hook reads a raw window at most of 6 h, so the 30 s poll re-reads
 * only the trailing tail of the window and merges it into the cached response
 * instead of re-fetching the whole window. The cadence and the freshness bound
 * are unchanged: data is still at most one report interval old (plan 0.4.5, N5).
 *
 * `keepPreviousData` keeps the current chart on screen while a newly chosen
 * range loads — a chart that blanks reads as an outage while a table of another
 * host's rows would be misleading. Two other surfaces opt in: `useSlaReport({
 * keepPrevious: true })`, whose report labels itself as updating while the
 * previous rows stay on screen, and `useLogSearch(params, { keepPrevious: true
 * })`, whose paged table keeps the page it holds under a loading line while
 * the next cursor's page loads.
 */
export function useHostMetrics(
  hostId: string,
  params: HostMetricParams,
  options?: QueryOptions,
): UseQueryResult<MetricResponse, ApiRequestError> {
  return useQuery<MetricResponse, ApiRequestError>({
    ...hostMetricsQueryOptions(hostId, params, { incrementalPolls: true }),
    enabled: isReadEnabled(hostId, options),
    placeholderData: keepPreviousData,
  });
}

/**
 * Container inventory for one host (`GET /api/v1/hosts/{id}/containers`).
 *
 * `all` defaults to true so stopped containers are listed alongside running
 * ones (plan 0.4.5). The read polls every 15 s while it is live — the poll
 * covers drift — and every container action invalidates the key immediately.
 * A read that has settled in a visible failure is polled no further, because
 * the surface states the cause and offers Retry: a push invalidation of
 * `['host', id]` or the operator's Retry/Refresh refetches it, and the first
 * success restores the 15 s poll.
 */
export function useContainers(
  hostId: string,
  options?: ContainersOptions,
): UseQueryResult<Container[], ApiRequestError> {
  const all = options?.all ?? true;
  return useQuery<Container[], ApiRequestError>({
    queryKey: queryKeys.hostContainers(hostId, all),
    queryFn: ({ signal }) =>
      request<Container[]>(`/hosts/${seg(hostId)}/containers${toQueryString({ all })}`, {
        signal,
      }),
    enabled: isReadEnabled(hostId, options),
    // Suspended once the read has settled in error: the surface is already
    // stating the failure and offering Retry. A fetch in flight reports
    // `pending`, and query-core recomputes the interval on every state change,
    // so the failure that lands clears it and the first success restores it.
    refetchInterval: (query) => (query.state.status === 'error' ? false : CONTAINER_POLL_MS),
  });
}

/* ============================================================================
 * Read hooks — host configuration (no polling: edited by an admin)
 * ========================================================================== */

/** Configured log sources of a host (`GET /api/v1/hosts/{id}/log-sources`). */
export function useLogSources(
  hostId: string,
  options?: QueryOptions,
): UseQueryResult<LogSource[], ApiRequestError> {
  return useQuery<LogSource[], ApiRequestError>({
    queryKey: queryKeys.hostLogSources(hostId),
    queryFn: ({ signal }) =>
      request<LogSource[]>(`/hosts/${seg(hostId)}/log-sources`, { signal }),
    enabled: isReadEnabled(hostId, options),
  });
}

/** Administrator-defined health checks of a host (`GET .../service-checks`). */
export function useServiceChecks(
  hostId: string,
  options?: QueryOptions,
): UseQueryResult<ServiceCheck[], ApiRequestError> {
  return useQuery<ServiceCheck[], ApiRequestError>({
    queryKey: queryKeys.hostServiceChecks(hostId),
    queryFn: ({ signal }) =>
      request<ServiceCheck[]>(`/hosts/${seg(hostId)}/service-checks`, { signal }),
    enabled: isReadEnabled(hostId, options),
  });
}

/** Deployment targets of a host (`GET .../deployment-targets`). */
export function useDeploymentTargets(
  hostId: string,
  options?: QueryOptions,
): UseQueryResult<DeploymentTarget[], ApiRequestError> {
  return useQuery<DeploymentTarget[], ApiRequestError>({
    queryKey: queryKeys.hostDeploymentTargets(hostId),
    queryFn: ({ signal }) =>
      request<DeploymentTarget[]>(`/hosts/${seg(hostId)}/deployment-targets`, { signal }),
    enabled: isReadEnabled(hostId, options),
  });
}

/* ============================================================================
 * Read hooks — services, alerts, topology
 * ========================================================================== */

/**
 * Discovered services (`GET /api/v1/services`), optionally scoped to a host or
 * a signature. Push on `host:<id>` carries health changes; the 30 s poll is
 * the cadence plan 0.4.5 pairs it with.
 */
export function useServices(
  params?: ServiceQueryParams,
  options?: QueryOptions,
): UseQueryResult<ServiceWithStatus[], ApiRequestError> {
  return useQuery<ServiceWithStatus[], ApiRequestError>({
    queryKey: queryKeys.services(params),
    queryFn: ({ signal }) =>
      request<ServiceWithStatus[]>(
        `/services${toQueryString({
          host_id: params?.host_id,
          signature: params?.signature,
        })}`,
        { signal },
      ),
    enabled: options?.enabled !== false,
    refetchInterval: SERVICES_POLL_MS,
  });
}

/**
 * One service's health history (`GET /api/v1/services/{id}/health`). On
 * demand: the history panel opens with a chosen window, so there is no poll.
 */
export function useServiceHealth(
  serviceId: number | string,
  window: TimeWindow,
  options?: QueryOptions,
): UseQueryResult<ServiceHealthResponse, ApiRequestError> {
  return useQuery<ServiceHealthResponse, ApiRequestError>({
    queryKey: queryKeys.serviceHealth(serviceId, window),
    queryFn: ({ signal }) =>
      request<ServiceHealthResponse>(
        `/services/${seg(serviceId)}/health${toQueryString({ from: window.from, to: window.to })}`,
        { signal },
      ),
    enabled: isReadEnabled(serviceId, options),
  });
}

/** Alert rules with their per-host overrides (`GET /api/v1/alert-rules`). */
export function useAlertRules(
  options?: QueryOptions,
): UseQueryResult<AlertRuleWithOverrides[], ApiRequestError> {
  return useQuery<AlertRuleWithOverrides[], ApiRequestError>({
    queryKey: queryKeys.alertRules(),
    queryFn: ({ signal }) =>
      request<AlertRuleWithOverrides[]>('/alert-rules', { signal }),
    enabled: options?.enabled !== false,
  });
}

/**
 * Alert instances with their rule and host (`GET /api/v1/alerts`).
 *
 * Push on topic `alerts` is primary; the 30 s poll is the fallback plan 0.4.5
 * pairs with it, so an alert transition reaches the page either way.
 */
export function useAlerts(
  filters?: AlertFilters,
  options?: QueryOptions,
): UseQueryResult<AlertWithContext[], ApiRequestError> {
  return useQuery<AlertWithContext[], ApiRequestError>({
    queryKey: queryKeys.alerts(filters),
    queryFn: ({ signal }) =>
      request<AlertWithContext[]>(
        `/alerts${toQueryString({
          state: filters?.state,
          host_id: filters?.host_id,
          from: filters?.from,
          to: filters?.to,
        })}`,
        { signal },
      ),
    enabled: options?.enabled !== false,
    refetchInterval: ALERTS_POLL_MS,
  });
}

/**
 * The topology snapshot (`GET /api/v1/topology`): hosts, established
 * connections and open ports, rebuilt server-side every 30 s (plan 0.4.5).
 */
export function useTopology(
  includeExternal = false,
  options?: QueryOptions,
): UseQueryResult<TopologySnapshot, ApiRequestError> {
  return useQuery<TopologySnapshot, ApiRequestError>({
    queryKey: queryKeys.topology(includeExternal),
    queryFn: ({ signal }) =>
      request<TopologySnapshot>(
        `/topology${toQueryString({ include_external: includeExternal })}`,
        { signal },
      ),
    enabled: options?.enabled !== false,
    refetchInterval: TOPOLOGY_POLL_MS,
  });
}


/* ============================================================================
 * Read hooks — deployments
 * ========================================================================== */

/**
 * Deployment history (`GET /api/v1/deployments`).
 *
 * Plan 0.4.5 polls an active deployment every 10 s and pushes its progress on
 * topic `deploy:<deployment_id>`; a finished history must not poll at all, so
 * the interval is conditional on a row still being `running`.
 */
export function useDeployments(
  filters?: DeploymentFilters,
  options?: QueryOptions,
): UseQueryResult<Deployment[], ApiRequestError> {
  return useQuery<Deployment[], ApiRequestError>({
    queryKey: queryKeys.deployments(filters),
    queryFn: ({ signal }) =>
      request<Deployment[]>(
        `/deployments${toQueryString({
          host_id: filters?.host_id,
          status: filters?.status,
          from: filters?.from,
          to: filters?.to,
        })}`,
        { signal },
      ),
    enabled: options?.enabled !== false,
    refetchInterval: (query) =>
      query.state.data?.some((deployment) => deployment.status === 'running')
        ? ACTIVE_DEPLOYMENT_POLL_MS
        : false,
  });
}

/* ============================================================================
 * Read hooks — logs
 * ========================================================================== */

/**
 * Log search (`GET /api/v1/logs`), ordered `ts DESC, id DESC` by the backend.
 *
 * On demand only: `params === null` holds the query back until the operator
 * submits a search. `cursor` is opaque — the previous page's `next_cursor`
 * passed back verbatim — and is never built or parsed here.
 *
 * Pass `{ keepPrevious: true }` for a paged table that replaces its rows per
 * page: every page is its own key, so without it `data` is absent for the whole
 * of each page request and the table blanks. It is opt-in rather than always
 * on because the host log tab appends each page to the ones it has already
 * read — a placeholder there would repeat the page it keeps.
 *
 * One limit is TanStack Query's rather than this option's: version 5 applies
 * `placeholderData` only while a request is pending, so a page that fails leaves
 * `data` absent for the key it asked for, and a screen that promises the rows
 * already read beside the error keeps them itself (`LogsPage`).
 */
export function useLogSearch(
  params: LogSearchParams | null,
  options?: LogSearchOptions,
): UseQueryResult<LogSearchResponse, ApiRequestError> {
  const path =
    params === null
      ? '/logs'
      : `/logs${toQueryString({
          host_id: params.host_id,
          source_id: params.source_id,
          q: params.q,
          level: params.level,
          from: params.from,
          to: params.to,
          limit: params.limit,
          cursor: params.cursor,
        })}`;
  return useQuery<LogSearchResponse, ApiRequestError>({
    // A suppressed search still needs a key; `{}` is the unfiltered search and
    // sits under the `logs` prefix like every other one.
    queryKey: queryKeys.logs(params ?? {}),
    queryFn: ({ signal }) => request<LogSearchResponse>(path, { signal }),
    enabled: params !== null && options?.enabled !== false,
    placeholderData: options?.keepPrevious === true ? keepPreviousData : undefined,
  });
}

/* ============================================================================
 * Read hooks — uptime, SLA reports and incidents
 * ========================================================================== */

/** Availability intervals and window totals (`GET /api/v1/uptime`). On demand. */
export function useUptime(
  params: TimeWindow & { host_id?: string },
  options?: QueryOptions,
): UseQueryResult<UptimeResponse, ApiRequestError> {
  return useQuery<UptimeResponse, ApiRequestError>({
    queryKey: queryKeys.uptime(params),
    queryFn: ({ signal }) =>
      request<UptimeResponse>(
        `/uptime${toQueryString({
          host_id: params.host_id,
          from: params.from,
          to: params.to,
        })}`,
        { signal },
      ),
    enabled: options?.enabled !== false,
  });
}

/**
 * The SLA report (`GET /api/v1/reports/sla`) for a window, a host selection
 * and a target percentage. On demand: reports are computed per request and
 * never snapshotted (plan 0.4.6). `target` has no default here — the caller
 * chooses it. Pass `{ keepPrevious: true }` to hold the report already on
 * screen in `data` while a newly keyed report loads.
 */
export function useSlaReport(
  params: TimeWindow & { host_ids?: string[]; target: number },
  options?: SlaReportOptions,
): UseQueryResult<SlaReportResponse, ApiRequestError> {
  return useQuery<SlaReportResponse, ApiRequestError>({
    queryKey: queryKeys.sla(params),
    queryFn: ({ signal }) =>
      request<SlaReportResponse>(
        `/reports/sla${toQueryString({
          from: params.from,
          to: params.to,
          host_ids: params.host_ids,
          target: params.target,
        })}`,
        { signal },
      ),
    enabled: options?.enabled !== false,
    // Opt-in only: the SLA table renders the previous window's rows behind an
    // `Updating…` note and `aria-busy` rather than blanking while the next
    // window loads (plan 0.4.6 — reports are computed per request).
    placeholderData: options?.keepPrevious === true ? keepPreviousData : undefined,
  });
}

/** The incident timeline (`GET /api/v1/incidents`). On demand. */
export function useIncidents(
  params: TimeWindow & { host_id?: string },
  options?: QueryOptions,
): UseQueryResult<Incident[], ApiRequestError> {
  return useQuery<Incident[], ApiRequestError>({
    queryKey: queryKeys.incidents(params),
    queryFn: ({ signal }) =>
      request<Incident[]>(
        `/incidents${toQueryString({
          host_id: params.host_id,
          from: params.from,
          to: params.to,
        })}`,
        { signal },
      ),
    enabled: options?.enabled !== false,
  });
}

/* ============================================================================
 * Read hooks — audit, users, system and channel status
 * ========================================================================== */

/**
 * The host-action audit trail (`GET /api/v1/host-actions`), admin only behind
 * `RoleGate`. Never polled: an audit row is read when an administrator asks
 * for it.
 */
export function useAudit(
  filters?: AuditFilters,
  options?: QueryOptions,
): UseQueryResult<HostAction[], ApiRequestError> {
  return useQuery<HostAction[], ApiRequestError>({
    queryKey: queryKeys.audit(filters),
    queryFn: ({ signal }) =>
      request<HostAction[]>(
        `/host-actions${toQueryString({
          host_id: filters?.host_id,
          user_id: filters?.user_id,
          action: filters?.action,
          from: filters?.from,
          to: filters?.to,
        })}`,
        { signal },
      ),
    enabled: options?.enabled !== false,
  });
}

/** Dashboard users (`GET /api/v1/users`), admin only. Not polled. */
export function useUsers(options?: QueryOptions): UseQueryResult<User[], ApiRequestError> {
  return useQuery<User[], ApiRequestError>({
    queryKey: queryKeys.users(),
    queryFn: ({ signal }) => request<User[]>('/users', { signal }),
    enabled: options?.enabled !== false,
  });
}

/**
 * Component health (`GET /api/v1/system/health`). This is the on-demand
 * health read, not a monitoring loop, so it never polls.
 */
export function useSystemHealth(
  options?: QueryOptions,
): UseQueryResult<HealthReport, ApiRequestError> {
  return useQuery<HealthReport, ApiRequestError>({
    queryKey: queryKeys.systemHealth(),
    queryFn: ({ signal }) => request<HealthReport>('/system/health', { signal }),
    enabled: options?.enabled !== false,
  });
}

/**
 * Notification channel status (`GET /api/v1/settings/channels`): enabled flags
 * and the email bounce address only — the response carries no webhook URL and
 * no SMTP credential (plan 0.4.7), so nothing here can leak one.
 */
export function useChannelStatus(
  options?: QueryOptions,
): UseQueryResult<ChannelStatus, ApiRequestError> {
  return useQuery<ChannelStatus, ApiRequestError>({
    queryKey: queryKeys.channelStatus(),
    queryFn: ({ signal }) => request<ChannelStatus>('/settings/channels', { signal }),
    enabled: options?.enabled !== false,
  });
}


/* ============================================================================
 * Mutations
 *
 * Every mutation invalidates the keys its write affects instead of writing a
 * server row into the cache: the backend validates container ids, revisions
 * and thresholds, and the screens render the authoritative result after the
 * refetch. No mutation performs an optimistic update (plan 0.14.1).
 * ========================================================================== */

/** Variables of `useContainerAction`. */
export interface ContainerActionVariables {
  hostId: string;
  containerId: string;
  /** One of the three allowlisted lifecycle verbs (plan 0.4.3). */
  action: ContainerAction;
}

/**
 * Start, stop or restart a container (`POST /hosts/{id}/containers/{cid}/actions`).
 * Audited server-side as a `host_actions` row; the returned `audit_id` is the
 * row that recorded it.
 */
export function useContainerAction(): UseMutationResult<
  ContainerActionResponse,
  ApiRequestError,
  ContainerActionVariables
> {
  const queryClient = useQueryClient();
  return useMutation<ContainerActionResponse, ApiRequestError, ContainerActionVariables>({
    mutationFn: ({ hostId, containerId, action }) =>
      request<ContainerActionResponse>(
        `/hosts/${seg(hostId)}/containers/${seg(containerId)}/actions`,
        { method: 'POST', body: { action } },
      ),
    onSuccess: (_data, { hostId }) =>
      invalidate(queryClient, [queryKeys.hostContainersRoot(hostId), queryKeys.host(hostId)]),
  });
}

/** Variables of `usePullImage`. */
export interface PullImageVariables {
  hostId: string;
  /** Image reference; the agent's allowlist validates registry and pattern. */
  reference: string;
  /** Receives each progress frame as it arrives on the NDJSON body. */
  onFrame: (frame: ImagePullFrame) => void;
  /** Caller-owned cancellation, aborted when the operator closes the panel. */
  signal?: AbortSignal;
}

/**
 * Pull an image (`POST /hosts/{id}/images/pull`).
 *
 * The endpoint streams newline-delimited JSON frames rather than opening a
 * socket, so the read goes through `streamNdjson` and each frame reaches
 * `onFrame`. The mutation resolves when the stream ends, which is when the
 * container list and host detail are invalidated.
 */
export function usePullImage(): UseMutationResult<void, ApiRequestError, PullImageVariables> {
  const queryClient = useQueryClient();
  return useMutation<void, ApiRequestError, PullImageVariables>({
    mutationFn: ({ hostId, reference, onFrame, signal }) =>
      streamNdjson<ImagePullFrame>(
        `/hosts/${seg(hostId)}/images/pull`,
        { method: 'POST', body: { reference }, signal },
        onFrame,
      ),
    onSuccess: (_data, { hostId }) =>
      invalidate(queryClient, [queryKeys.hostContainersRoot(hostId), queryKeys.host(hostId)]),
  });
}

/** Variables of `useCreateTerminalSession`. */
export interface CreateTerminalSessionVariables {
  hostId: string;
  /** Columns; clamped to the server's 20-500 range before the body is built. */
  cols: number;
  /** Rows; clamped to the server's 5-200 range before the body is built. */
  rows: number;
}

/**
 * Open a terminal session (`POST /hosts/{id}/terminal/sessions`).
 *
 * The geometry is clamped where the body is built: `TerminalSessionRequest`
 * bounds `cols` to 20-500 and `rows` to 5-200 and answers 422 outside it, so a
 * caller's unclamped measurement must not decide whether a session can open.
 *
 * Nothing is invalidated and nothing is cached: the response carries a
 * single-use ticket valid for 60 seconds and bound to the session (plan
 * 0.4.5), so it is handed straight to the terminal component. `gcTime: 0`
 * drops the mutation from the cache as soon as its observer unmounts, so the
 * ticket cannot outlive the panel that opened it.
 */
export function useCreateTerminalSession(): UseMutationResult<
  TerminalSession,
  ApiRequestError,
  CreateTerminalSessionVariables
> {
  return useMutation<TerminalSession, ApiRequestError, CreateTerminalSessionVariables>({
    mutationFn: ({ hostId, cols, rows }) => {
      const geometry = clampTerminalGeometry(cols, rows);
      return request<TerminalSession>(`/hosts/${seg(hostId)}/terminal/sessions`, {
        method: 'POST',
        body: { cols: geometry.cols, rows: geometry.rows },
      });
    },
    gcTime: 0,
  });
}

/** Variables of `useRunProbe`: the host whose configured checks are probed. */
export interface ProbeVariables {
  hostId: string;
}

/**
 * Run an on-demand health probe on a host (`POST /hosts/{id}/probe`).
 *
 * The request sends no body, which the endpoint defines as "every check the
 * host has configured". Results come back keyed by check `name`, not by a
 * `services.id`, so a caller cannot line one up with a discovered-service row.
 * A probe writes no `host_actions` row (plan 0.4.3), so no audit id is returned
 * or shown.
 *
 * The discovered-services list and any mounted health-history query both sit
 * under the `['services']` prefix, so one invalidation refreshes the list and
 * the history of the service the operator has selected.
 */
export function useRunProbe(): UseMutationResult<ProbeResponse, ApiRequestError, ProbeVariables> {
  const queryClient = useQueryClient();
  return useMutation<ProbeResponse, ApiRequestError, ProbeVariables>({
    mutationFn: ({ hostId }) =>
      request<ProbeResponse>(`/hosts/${seg(hostId)}/probe`, { method: 'POST' }),
    onSuccess: () => invalidate(queryClient, [SERVICES_ROOT]),
  });
}

/** Variables of `useAckAlert` and `useResolveAlert`. */
export interface AlertNoteVariables {
  alertId: number;
  note?: string;
}

/**
 * Acknowledge a firing alert (`POST /alerts/{id}/ack`). The alert list is
 * invalidated so the instance leaves the firing view through a refetch, never
 * through a local edit of cached rows.
 */
export function useAckAlert(): UseMutationResult<
  AlertInstanceResponse,
  ApiRequestError,
  AlertNoteVariables
> {
  const queryClient = useQueryClient();
  return useMutation<AlertInstanceResponse, ApiRequestError, AlertNoteVariables>({
    mutationFn: ({ alertId, note }) => {
      const body: AlertAckRequest = note === undefined ? {} : { note };
      return request<AlertInstanceResponse>(`/alerts/${seg(alertId)}/ack`, {
        method: 'POST',
        body,
      });
    },
    onSuccess: () => invalidate(queryClient, [ALERTS_ROOT]),
  });
}

/** Resolve an alert manually (`POST /alerts/{id}/resolve`). */
export function useResolveAlert(): UseMutationResult<
  AlertInstanceResponse,
  ApiRequestError,
  AlertNoteVariables
> {
  const queryClient = useQueryClient();
  return useMutation<AlertInstanceResponse, ApiRequestError, AlertNoteVariables>({
    mutationFn: ({ alertId, note }) => {
      const body: AlertResolveRequest = note === undefined ? {} : { note };
      return request<AlertInstanceResponse>(`/alerts/${seg(alertId)}/resolve`, {
        method: 'POST',
        body,
      });
    },
    onSuccess: () => invalidate(queryClient, [ALERTS_ROOT]),
  });
}

/** Variables of `useSilenceAlert`. */
export interface SilenceAlertVariables {
  alertId: number;
  /** ISO-8601 instant the silence ends; the backend rejects a past value. */
  until: string;
  reason: string;
}

/**
 * Silence an alert until a timestamp (`POST /alerts/{id}/silence`). A silenced
 * instance stays visible and sends nothing (plan 0.4.6).
 */
export function useSilenceAlert(): UseMutationResult<
  AlertInstanceResponse,
  ApiRequestError,
  SilenceAlertVariables
> {
  const queryClient = useQueryClient();
  return useMutation<AlertInstanceResponse, ApiRequestError, SilenceAlertVariables>({
    mutationFn: ({ alertId, until, reason }) => {
      const body: AlertSilenceRequest = { until, reason };
      return request<AlertInstanceResponse>(`/alerts/${seg(alertId)}/silence`, {
        method: 'POST',
        body,
      });
    },
    onSuccess: () => invalidate(queryClient, [ALERTS_ROOT]),
  });
}

/**
 * Create an alert rule (`POST /alert-rules`). Both the rules and the alert
 * list are invalidated: a new rule changes what the evaluator produces.
 */
export function useCreateAlertRule(): UseMutationResult<
  AlertRuleResponse,
  ApiRequestError,
  AlertRuleCreateRequest
> {
  const queryClient = useQueryClient();
  return useMutation<AlertRuleResponse, ApiRequestError, AlertRuleCreateRequest>({
    mutationFn: (body) => request<AlertRuleResponse>('/alert-rules', { method: 'POST', body }),
    onSuccess: () => invalidate(queryClient, [ALERT_RULES_ROOT, ALERTS_ROOT]),
  });
}

/** Variables of `useUpdateAlertRule`. */
export interface UpdateAlertRuleVariables {
  ruleId: number;
  patch: AlertRuleUpdateRequest;
}

/** Edit an alert rule (`PATCH /alert-rules/{id}`). */
export function useUpdateAlertRule(): UseMutationResult<
  AlertRuleResponse,
  ApiRequestError,
  UpdateAlertRuleVariables
> {
  const queryClient = useQueryClient();
  return useMutation<AlertRuleResponse, ApiRequestError, UpdateAlertRuleVariables>({
    mutationFn: ({ ruleId, patch }) =>
      request<AlertRuleResponse>(`/alert-rules/${seg(ruleId)}`, { method: 'PATCH', body: patch }),
    onSuccess: () => invalidate(queryClient, [ALERT_RULES_ROOT, ALERTS_ROOT]),
  });
}

/** Variables of `useUpsertAlertRuleOverride`. */
export interface UpsertAlertRuleOverrideVariables {
  ruleId: number;
  hostId: string;
  override: AlertRuleOverridePutRequest;
}

/**
 * Set a rule's per-host override (`PUT /alert-rules/{id}/overrides/{host_id}`).
 * A null field in the override means "inherit the rule value" (plan 0.7.2).
 */
export function useUpsertAlertRuleOverride(): UseMutationResult<
  AlertRuleOverrideResponse,
  ApiRequestError,
  UpsertAlertRuleOverrideVariables
> {
  const queryClient = useQueryClient();
  return useMutation<
    AlertRuleOverrideResponse,
    ApiRequestError,
    UpsertAlertRuleOverrideVariables
  >({
    mutationFn: ({ ruleId, hostId, override }) =>
      request<AlertRuleOverrideResponse>(
        `/alert-rules/${seg(ruleId)}/overrides/${seg(hostId)}`,
        { method: 'PUT', body: override },
      ),
    onSuccess: () => invalidate(queryClient, [ALERT_RULES_ROOT, ALERTS_ROOT]),
  });
}

/** Variables of `useStartDeployment`. */
export interface StartDeploymentVariables {
  hostId: string;
  targetId: number;
  /** Commit sha, tag or branch; omitted means the target's branch head. */
  ref?: string;
  /**
   * Idempotency key, mandatory on the wire. The caller generates it once per
   * submit (`crypto.randomUUID()`) and reuses it on every retry, so a retried
   * request cannot restart the service twice.
   */
  requestId: string;
}

/**
 * Start a deployment (`POST /deployments`). A rollback is a separate mutation;
 * this one only ever records a forward deploy.
 */
export function useStartDeployment(): UseMutationResult<
  DeploymentAccepted,
  ApiRequestError,
  StartDeploymentVariables
> {
  const queryClient = useQueryClient();
  return useMutation<DeploymentAccepted, ApiRequestError, StartDeploymentVariables>({
    mutationFn: ({ hostId, targetId, ref, requestId }) => {
      const body: DeploymentCreateRequest = {
        host_id: hostId,
        target_id: targetId,
        request_id: requestId,
      };
      if (ref !== undefined && ref !== '') {
        body.ref = ref;
      }
      return request<DeploymentAccepted>('/deployments', { method: 'POST', body });
    },
    onSuccess: () => invalidate(queryClient, [DEPLOYMENTS_ROOT]),
  });
}

/** Variables of `useRollbackDeployment`. */
export interface RollbackDeploymentVariables {
  deploymentId: number;
  /**
   * Optional idempotency key. The backend derives `rollback:<id>` when the
   * body is empty, so a caller that needs to retry with its own key may pass
   * one.
   */
  requestId?: string;
}

/**
 * Roll a deployment back (`POST /deployments/{id}/rollback`). The rollback is
 * recorded as its own deployment row (`kind: 'rollback'`) and the deployment
 * it reverses is left untouched (plan 0.7.2).
 */
export function useRollbackDeployment(): UseMutationResult<
  RollbackResponse,
  ApiRequestError,
  RollbackDeploymentVariables
> {
  const queryClient = useQueryClient();
  return useMutation<RollbackResponse, ApiRequestError, RollbackDeploymentVariables>({
    mutationFn: ({ deploymentId, requestId }) => {
      const body: RollbackRequest = requestId === undefined ? {} : { request_id: requestId };
      return request<RollbackResponse>(`/deployments/${seg(deploymentId)}/rollback`, {
        method: 'POST',
        body,
      });
    },
    onSuccess: () => invalidate(queryClient, [DEPLOYMENTS_ROOT]),
  });
}


/* ============================================================================
 * Mutations — users, hosts and host configuration
 * ========================================================================== */

/** Create a dashboard user (`POST /users`), admin only. */
export function useCreateUser(): UseMutationResult<
  UserResponse,
  ApiRequestError,
  UserCreateRequest
> {
  const queryClient = useQueryClient();
  return useMutation<UserResponse, ApiRequestError, UserCreateRequest>({
    mutationFn: (body) => request<UserResponse>('/users', { method: 'POST', body }),
    onSuccess: () => invalidate(queryClient, [USERS_ROOT]),
  });
}

/** Variables of `useUpdateUser`. */
export interface UpdateUserVariables {
  userId: number;
  patch: UserUpdateRequest;
}

/**
 * Change a user's role, active flag or password (`PATCH /users/{id}`),
 * admin only.
 */
export function useUpdateUser(): UseMutationResult<
  UserResponse,
  ApiRequestError,
  UpdateUserVariables
> {
  const queryClient = useQueryClient();
  return useMutation<UserResponse, ApiRequestError, UpdateUserVariables>({
    mutationFn: ({ userId, patch }) =>
      request<UserResponse>(`/users/${seg(userId)}`, { method: 'PATCH', body: patch }),
    onSuccess: () => invalidate(queryClient, [USERS_ROOT]),
  });
}

/**
 * Create a host (`POST /hosts`), admin only.
 *
 * Only the fleet list is invalidated: the one-time `agent_token` in the
 * response is handed back to the caller to display once and must never reach
 * the query cache (plan 0.4.2). `gcTime: 0` drops the mutation from the
 * mutation cache as soon as its observer unmounts.
 */
export function useCreateHost(): UseMutationResult<
  HostCreated,
  ApiRequestError,
  HostCreateRequest
> {
  const queryClient = useQueryClient();
  return useMutation<HostCreated, ApiRequestError, HostCreateRequest>({
    mutationFn: (body) => request<HostCreated>('/hosts', { method: 'POST', body }),
    onSuccess: () => invalidate(queryClient, [HOSTS_ROOT]),
    gcTime: 0,
  });
}

/** Variables of `useUpdateHost`. */
export interface UpdateHostVariables {
  hostId: string;
  patch: HostUpdateRequest;
}

/**
 * Rename, relabel or disable a host (`PATCH /hosts/{id}`), admin only. This is
 * the write behind the Settings screen's "disable host" action (plan 0.7.5)
 * and the `PATCH /hosts/{id}` row of plan 0.7.3.
 */
export function useUpdateHost(): UseMutationResult<
  HostResponse,
  ApiRequestError,
  UpdateHostVariables
> {
  const queryClient = useQueryClient();
  return useMutation<HostResponse, ApiRequestError, UpdateHostVariables>({
    mutationFn: ({ hostId, patch }) =>
      request<HostResponse>(`/hosts/${seg(hostId)}`, { method: 'PATCH', body: patch }),
    onSuccess: (_data, { hostId }) => {
      // Not returned: the caller reports the new host state on the write's own
      // success, which TanStack Query dispatches only once this returns, and
      // only after the fleet refetch has settled.
      void invalidate(queryClient, [HOSTS_ROOT, queryKeys.host(hostId)]);
    },
  });
}

/** Variables of `useRotateHostToken`. */
export interface RotateHostTokenVariables {
  hostId: string;
}

/**
 * Rotate a host's agent token (`POST /hosts/{id}/token`), admin only.
 *
 * The new token is returned once and the old one is invalidated at the host's
 * next request (plan 0.4.2), so it is returned to the caller only — the fleet
 * list holds no token field to refresh, and `gcTime: 0` drops the response
 * from the mutation cache on unmount.
 */
export function useRotateHostToken(): UseMutationResult<
  AgentTokenResponse,
  ApiRequestError,
  RotateHostTokenVariables
> {
  const queryClient = useQueryClient();
  return useMutation<AgentTokenResponse, ApiRequestError, RotateHostTokenVariables>({
    mutationFn: ({ hostId }) =>
      request<AgentTokenResponse>(`/hosts/${seg(hostId)}/token`, { method: 'POST' }),
    onSuccess: () => {
      // Not returned: the reveal hands the new token over in the caller's own
      // onSuccess, which TanStack Query dispatches only once this returns, and
      // only after the fleet refetch has settled.
      void invalidate(queryClient, [HOSTS_ROOT]);
    },
    gcTime: 0,
  });
}

/** Variables of `useDeleteHost`. */
export interface DeleteHostVariables {
  hostId: string;
}

/**
 * Delete a host (`DELETE /hosts/{id}`), admin only; the deletion half of host
 * enrolment (plan 0.9.1, 0.7.3).
 *
 * The backend cascades the host's host-scoped configuration, revokes its agent
 * token and drops its live control channel, so its agent's next request is a
 * `401`. The host's metric series stay in InfluxDB until retention expires and
 * are unreachable from the API because no host row references them any more
 * (plan 0.7.2).
 *
 * The deleted host's cached subtree (`['host', id]` and every child key under
 * it) is removed rather than invalidated: a refetch of a row that no longer
 * exists could only answer `404`. The fleet list is invalidated so every
 * filtered screen drops the row.
 */
export function useDeleteHost(): UseMutationResult<
  void,
  ApiRequestError,
  DeleteHostVariables
> {
  const queryClient = useQueryClient();
  return useMutation<void, ApiRequestError, DeleteHostVariables>({
    mutationFn: ({ hostId }) =>
      request<void>(`/hosts/${seg(hostId)}`, { method: 'DELETE' }),
    onSuccess: (_data, { hostId }) => {
      queryClient.removeQueries({ queryKey: queryKeys.host(hostId) });
      // Not returned: the caller drops the deleted host's selection on the
      // write's own success, which TanStack Query dispatches only once this
      // returns, and only after the fleet refetch has settled.
      void invalidate(queryClient, [HOSTS_ROOT]);
    },
  });
}

/** Variables of `useCreateLogSource`. */
export interface CreateLogSourceVariables {
  hostId: string;
  body: LogSourceCreateRequest;
}

/**
 * Add a log source (`POST /hosts/{id}/log-sources`), admin only. The backend
 * pushes the new source to the agent with a `config.sync` frame, which
 * re-validates the path against its local `allowed_roots` (plan 0.4.3).
 */
export function useCreateLogSource(): UseMutationResult<
  LogSourceResponse,
  ApiRequestError,
  CreateLogSourceVariables
> {
  const queryClient = useQueryClient();
  return useMutation<LogSourceResponse, ApiRequestError, CreateLogSourceVariables>({
    mutationFn: ({ hostId, body }) =>
      request<LogSourceResponse>(`/hosts/${seg(hostId)}/log-sources`, {
        method: 'POST',
        body,
      }),
    onSuccess: (_data, { hostId }) =>
      invalidate(queryClient, [queryKeys.hostLogSources(hostId), queryKeys.host(hostId)]),
  });
}

/** Variables of `useUpdateLogSource`. */
export interface UpdateLogSourceVariables {
  hostId: string;
  sourceId: number;
  patch: LogSourceUpdateRequest;
}

/** Enable, disable or repath a log source (`PATCH /hosts/{id}/log-sources/{sid}`). */
export function useUpdateLogSource(): UseMutationResult<
  LogSourceResponse,
  ApiRequestError,
  UpdateLogSourceVariables
> {
  const queryClient = useQueryClient();
  return useMutation<LogSourceResponse, ApiRequestError, UpdateLogSourceVariables>({
    mutationFn: ({ hostId, sourceId, patch }) =>
      request<LogSourceResponse>(`/hosts/${seg(hostId)}/log-sources/${seg(sourceId)}`, {
        method: 'PATCH',
        body: patch,
      }),
    onSuccess: (_data, { hostId }) =>
      invalidate(queryClient, [queryKeys.hostLogSources(hostId), queryKeys.host(hostId)]),
  });
}

/** Variables of `useCreateServiceCheck`. */
export interface CreateServiceCheckVariables {
  hostId: string;
  body: ServiceCheckCreateRequest;
}

/**
 * Add an administrator-defined health check (`POST /hosts/{id}/service-checks`).
 * The discovered service list is invalidated with the host's check list
 * because a new check can change a service's reported status.
 */
export function useCreateServiceCheck(): UseMutationResult<
  ServiceCheckResponse,
  ApiRequestError,
  CreateServiceCheckVariables
> {
  const queryClient = useQueryClient();
  return useMutation<ServiceCheckResponse, ApiRequestError, CreateServiceCheckVariables>({
    mutationFn: ({ hostId, body }) =>
      request<ServiceCheckResponse>(`/hosts/${seg(hostId)}/service-checks`, {
        method: 'POST',
        body,
      }),
    onSuccess: (_data, { hostId }) =>
      invalidate(queryClient, [queryKeys.hostServiceChecks(hostId), SERVICES_ROOT]),
  });
}

/** Variables of `useUpdateServiceCheck`. */
export interface UpdateServiceCheckVariables {
  hostId: string;
  checkId: number;
  patch: ServiceCheckUpdateRequest;
}

/** Edit a service check (`PATCH /hosts/{id}/service-checks/{cid}`). */
export function useUpdateServiceCheck(): UseMutationResult<
  ServiceCheckResponse,
  ApiRequestError,
  UpdateServiceCheckVariables
> {
  const queryClient = useQueryClient();
  return useMutation<ServiceCheckResponse, ApiRequestError, UpdateServiceCheckVariables>({
    mutationFn: ({ hostId, checkId, patch }) =>
      request<ServiceCheckResponse>(`/hosts/${seg(hostId)}/service-checks/${seg(checkId)}`, {
        method: 'PATCH',
        body: patch,
      }),
    onSuccess: (_data, { hostId }) =>
      invalidate(queryClient, [queryKeys.hostServiceChecks(hostId), SERVICES_ROOT]),
  });
}

/** Variables of `useDeleteServiceCheck`. */
export interface DeleteServiceCheckVariables {
  hostId: string;
  checkId: number;
}

/** Remove a service check (`DELETE /hosts/{id}/service-checks/{cid}`). */
export function useDeleteServiceCheck(): UseMutationResult<
  void,
  ApiRequestError,
  DeleteServiceCheckVariables
> {
  const queryClient = useQueryClient();
  return useMutation<void, ApiRequestError, DeleteServiceCheckVariables>({
    mutationFn: ({ hostId, checkId }) =>
      request<void>(`/hosts/${seg(hostId)}/service-checks/${seg(checkId)}`, {
        method: 'DELETE',
      }),
    onSuccess: (_data, { hostId }) =>
      invalidate(queryClient, [queryKeys.hostServiceChecks(hostId), SERVICES_ROOT]),
  });
}

/** Variables of `useCreateDeploymentTarget`. */
export interface CreateDeploymentTargetVariables {
  hostId: string;
  body: DeploymentTargetCreateRequest;
}

/**
 * Add a deployment target (`POST /hosts/{id}/deployment-targets`), admin only.
 *
 * A deployment target is the per-host git checkout and service restart the
 * deploy and rollback actions run against, edited in the dashboard like log
 * sources and service checks (plan 0.4.3, 0.7.3). The backend pushes the new
 * target to the agent as a `config.sync` frame; that push is best effort, so an
 * offline or refusing agent cannot fail the write that already committed the
 * row.
 */
export function useCreateDeploymentTarget(): UseMutationResult<
  DeploymentTargetResponse,
  ApiRequestError,
  CreateDeploymentTargetVariables
> {
  const queryClient = useQueryClient();
  return useMutation<
    DeploymentTargetResponse,
    ApiRequestError,
    CreateDeploymentTargetVariables
  >({
    mutationFn: ({ hostId, body }) =>
      request<DeploymentTargetResponse>(`/hosts/${seg(hostId)}/deployment-targets`, {
        method: 'POST',
        body,
      }),
    onSuccess: (_data, { hostId }) =>
      invalidate(queryClient, [
        queryKeys.hostDeploymentTargets(hostId),
        queryKeys.host(hostId),
      ]),
  });
}

