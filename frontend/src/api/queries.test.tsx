/**
 * Unit tests for the dashboard's TanStack Query layer
 * (`frontend/src/api/queries.ts`) — the one module every screen reads server
 * state through (AAP 0.7.3 endpoint table, AAP 0.4.5 delivery cadences, AAP
 * 0.14.2 frontend testing).
 *
 * Four properties are pinned here, because each one is a promise the module's
 * own docstring makes and nothing else checks:
 *
 * 1. Query keys. `hooks/useStream.ts` invalidates literal prefixes on push
 *    (`['hosts']`, `['host', id]`, `['alerts']`, `['deployments']`), so a
 *    key that drifted by one segment leaves a screen silently stale. The exact
 *    arrays and the prefix relationships are asserted, and no key may carry a
 *    secret.
 * 2. Wire requests. Every read hook is driven through the fetch stub from
 *    `src/test/render.tsx`, so what is asserted is the request the backend
 *    really receives: method, path and query string — including `seg()`
 *    encoding of every id and the parameters the plan forbids (no
 *    client-chosen resolution on the metrics read, AAP 0.4.4 and 0.7.3).
 * 3. Poll cadences (AAP 0.4.5). 15 s for the fleet, host detail and container
 *    list; 30 s for charts, services, alerts and topology; 10 s for an active
 *    deployment only; and no poll at all for the on-demand reads. Each is
 *    asserted as behaviour — mount the hook, let the first fetch settle,
 *    advance fake timers and count requests — never by reading the constants,
 *    so a hook that quietly gained or lost a `refetchInterval` fails here.
 * 4. Mutations. All 23 assert their wire shape and the exact key prefixes they
 *    invalidate on success, that a failed mutation invalidates nothing, and
 *    that none of them writes a server row into the cache: the screens render
 *    the authoritative refetch (AAP 0.14.1).
 *
 * Determinism (AAP 0.14.2): every case builds its own QueryClient, the fetch
 * stub never reaches the network, the cadence cases pin the clock to one fixed
 * instant, and no case depends on another's order.
 */
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import type { UseMutationResult, UseQueryResult } from '@tanstack/react-query';
import { act, renderHook, waitFor } from '@testing-library/react';
import type { ReactElement, ReactNode } from 'react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { createFetchStub } from '../test/render';
import type { FetchCall, FetchStub, StubMethod, StubResponse } from '../test/render';
import { ApiRequestError } from './client';
import {
  hostDetailQueryOptions,
  hostMetricsQueryOptions,
  mergeMetricWindows,
  queryKeys,
  useAckAlert,
  useAlertRules,
  useAlerts,
  useAudit,
  useChannelStatus,
  useContainerAction,
  useContainers,
  useCreateAlertRule,
  useCreateDeploymentTarget,
  useCreateHost,
  useCreateLogSource,
  useCreateServiceCheck,
  useCreateTerminalSession,
  useCreateUser,
  useDeleteHost,
  useDeleteServiceCheck,
  useDeploymentTargets,
  useDeployments,
  useHost,
  useHostMetrics,
  useHostSummaries,
  useHosts,
  useIncidents,
  useLogSearch,
  useLogSources,
  usePullImage,
  useResolveAlert,
  useRollbackDeployment,
  useRotateHostToken,
  useServiceChecks,
  useServiceHealth,
  useServices,
  useSilenceAlert,
  useSlaReport,
  useStartDeployment,
  useSystemHealth,
  useTopology,
  useUpdateAlertRule,
  useUpdateHost,
  useUpdateLogSource,
  useUpdateServiceCheck,
  useUpdateUser,
  useUpsertAlertRuleOverride,
  useUptime,
  useUsers,
} from './queries';
import type {
  AlertInstanceResponse,
  AlertRuleOverrideResponse,
  AlertRuleResponse,
  DeploymentTargetResponse,
  HostResponse,
  LogSourceResponse,
  ServiceCheckResponse,
  UserResponse,
} from './queries';
import type {
  AgentTokenResponse,
  AlertInstance,
  AlertRule,
  AlertRuleCreateRequest,
  AlertRuleOverride,
  AlertRuleOverridePutRequest,
  AlertRuleUpdateRequest,
  Container,
  ContainerActionResponse,
  Deployment,
  DeploymentAccepted,
  DeploymentStatus,
  DeploymentTarget,
  DeploymentTargetCreateRequest,
  HostCreated,
  HostSummary,
  HostUpdateRequest,
  ImagePullFrame,
  LogSearchParams,
  LogSearchResponse,
  LogSource,
  LogSourceCreateRequest,
  LogSourceUpdateRequest,
  MetricResponse,
  RollbackResponse,
  ServiceCheck,
  ServiceCheckCreateRequest,
  ServiceCheckUpdateRequest,
  TerminalSession,
  User,
} from './types';

/* ============================================================================
 * Fixtures and constants
 * ========================================================================== */

/** The fixed instant the cadence cases pin the clock to (AAP 0.4.2's report time). */
const NOW = Date.parse('2026-05-04T10:15:30.000Z');

/** An hour-wide window, the shape every range-scoped read takes. */
const FROM = '2026-05-04T09:15:30.000Z';
const TO = '2026-05-04T10:15:30.000Z';
const WINDOW = { from: FROM, to: TO };

/**
 * The two window bounds as `toQueryString` writes them on the wire. `:` is
 * percent-encoded and `.` is not, so these strings also pin the encoding.
 */
const FROM_QS = 'from=2026-05-04T09%3A15%3A30.000Z';
const TO_QS = 'to=2026-05-04T10%3A15%3A30.000Z';

/** The host id every case scopes to. */
const HOST_ID = 'h1';

/**
 * An opaque pagination cursor in the shape the backend produces (`(ts, id)` of
 * the previous page's last row). It is passed back verbatim, so it carries
 * characters that would break if anything parsed or rebuilt it.
 */
const CURSOR = '2026-05-04T10:15:30.000Z|9001';

/**
 * A one-time agent token, assembled at run time from parts: it stands for a
 * credential in the assertions that no cache entry may hold one, so no literal
 * credential-shaped value is written into the repository.
 */
const AGENT_TOKEN = ['fv', 'agt', 'FIXTURE', 'TOKEN', '0150'].join('_');

/** A single-use terminal ticket, assembled the same way for the same reason. */
const TERMINAL_TICKET = ['fvt', 'SINGLE', 'USE', '9670'].join('_');

/** The series a raw-resolution read answers with. */
const RAW_SERIES: MetricResponse = {
  resolution: 'raw',
  series: [
    {
      field: 'usage_idle',
      tag: { cpu: 'cpu-total' },
      points: [
        ['2026-05-04T10:15:00.000Z', 12.5],
        ['2026-05-04T10:15:30.000Z', 42.5],
      ],
    },
  ],
};

/** A second series, so a range change is visible in the assertion. */
const ROLLED_SERIES: MetricResponse = {
  resolution: '5m',
  series: [
    {
      field: 'usage_idle',
      tag: { cpu: 'cpu-total' },
      points: [['2026-05-04T10:15:00.000Z', 61]],
    },
  ],
};

/** The stub answer of a metric read. */
const METRIC_RESPONSE: StubResponse = { body: RAW_SERIES };

/** A fixture password-shaped value, assembled at run time so it reads as data, not a credential. */
const FIXTURE_PASSWORD = ['fixture', 'password', '0001'].join('-');

/** The value seeded into the cache so a mutation's own writes are detectable. */
const SEEDED: readonly unknown[] = ['seeded-before-the-mutation'];

/** The uniform error envelope a refused request carries (AAP 0.7.3). */
const ERROR_ENVELOPE: StubResponse = {
  status: 500,
  body: { error: { code: 'internal_error', message: 'the backend failed', details: {} } },
};

/** The fleet row every host-shaped response in this file reports. */
const HOST_SUMMARY: HostSummary = {
  id: HOST_ID,
  name: 'web-1',
  status: 'up',
  last_report_at: TO,
  report_interval_seconds: 30,
  clock_offset_ms: 0,
  agent_version: '1.0.0',
  token_last_four: null,
  token_created_at: null,
  token_revoked_at: null,
  open_alerts: 0,
  labels: { env: 'prod' },
};

/** One container row and its action response. */
const CONTAINER: Container = {
  id: 'c1',
  name: 'nginx',
  image: 'nginx:1.27',
  state: 'running',
  status: 'Up 3 minutes',
  ports: [{ private_port: 80, public_port: 8080, type: 'tcp', ip: '0.0.0.0' }],
  labels: { app: 'nginx' },
};

/** One alert instance and the rule it belongs to. */
const ALERT_INSTANCE: AlertInstance = {
  id: 7,
  host_id: HOST_ID,
  rule_id: 3,
  target: '',
  state: 'firing',
  severity: 'critical',
  started_at: FROM,
  acknowledged_at: null,
  acknowledged_by: null,
  resolved_at: null,
  silenced_until: null,
  silence_reason: null,
  value: 97.4,
  breach_count: 2,
};

const ALERT_RULE: AlertRule = {
  id: 3,
  name: 'cpu-spike',
  metric: 'cpu.usage_total',
  comparison: 'gt',
  threshold: 90,
  unit: '%',
  target: '',
  consecutive_breaches: 2,
  severity: 'critical',
  channels: ['email'],
  channel_config: { recipients: ['ops@example.com'] },
  repeat_interval_seconds: 3600,
  enabled: true,
};

const ALERT_RULE_OVERRIDE: AlertRuleOverride = {
  rule_id: 3,
  host_id: HOST_ID,
  threshold: 80,
  consecutive_breaches: null,
  target: null,
  enabled: null,
};

/** The create, patch and override bodies the alert-rule mutations send. */
const ALERT_RULE_CREATE: AlertRuleCreateRequest = {
  name: 'disk-fill',
  metric: 'disk.used_percent',
  comparison: 'gt',
  threshold: 85,
  unit: '%',
  consecutive_breaches: 2,
  severity: 'critical',
  channels: ['email'],
  channel_config: { recipients: ['ops@example.com'] },
};

const ALERT_RULE_PATCH: AlertRuleUpdateRequest = { threshold: 95, target: 'nginx.service' };

const ALERT_RULE_OVERRIDE_PUT: AlertRuleOverridePutRequest = {
  threshold: 80,
  consecutive_breaches: null,
  target: null,
  enabled: null,
};

/** One dashboard user. */
const USER: User = {
  id: 4,
  email: 'ops@example.com',
  role: 'operator',
  is_active: true,
  created_at: FROM,
  last_login_at: null,
};

const HOST_UPDATE: HostUpdateRequest = { name: 'web-1b', labels: { env: 'prod' }, disabled: false };

/** One log source and one administrator-defined service check, with their bodies. */
const LOG_SOURCE: LogSource = {
  id: 3,
  name: 'nginx-access',
  path: '/var/log/nginx/access.log',
  allowed_root: '/var/log',
  enabled: true,
  last_seen_size: 1024,
};

const LOG_SOURCE_CREATE: LogSourceCreateRequest = {
  name: 'nginx-error',
  path: '/var/log/nginx/error.log',
  allowed_root: '/var/log',
};

const LOG_SOURCE_UPDATE: LogSourceUpdateRequest = { enabled: false };

const SERVICE_CHECK: ServiceCheck = {
  id: 5,
  kind: 'tcp',
  target: '127.0.0.1',
  port: 80,
  path: null,
  interval_seconds: 30,
};

const SERVICE_CHECK_CREATE: ServiceCheckCreateRequest = {
  kind: 'tcp',
  target: '127.0.0.1',
  port: 80,
  path: null,
  interval_seconds: 30,
};

const SERVICE_CHECK_UPDATE: ServiceCheckUpdateRequest = { interval_seconds: 60 };

/** One deployment target and the snake_case create body the mutation sends. */
const DEPLOYMENT_TARGET: DeploymentTarget = {
  id: 8,
  repo_path: '/srv/app',
  remote: 'origin',
  branch: 'main',
  service_kind: 'compose',
  service_name: 'demo',
  compose_file: '/srv/app/docker-compose.yml',
};

const DEPLOYMENT_TARGET_CREATE: DeploymentTargetCreateRequest = {
  repo_path: '/srv/app',
  remote: 'origin',
  branch: 'main',
  service_kind: 'compose',
  service_name: 'demo',
  compose_file: '/srv/app/docker-compose.yml',
};

/** One deployment row, in the status a case needs. */
function deploymentRow(id: number, status: DeploymentStatus): Deployment {
  return {
    id,
    host_id: HOST_ID,
    target_id: 1,
    requested_by: 4,
    kind: 'deploy',
    from_sha: 'a'.repeat(40),
    to_sha: 'b'.repeat(40),
    status,
    started_at: FROM,
    finished_at: status === 'running' ? null : TO,
    output_excerpt: null,
  };
}

/* ============================================================================
 * Harness
 * ========================================================================== */

/**
 * A fresh QueryClient for one test, mirroring `src/test/render.tsx`: `retry`
 * off so a failing query fails the test instead of retrying, `gcTime: 0` so no
 * cache entry outlives its render, `staleTime: 0` so a mount always refetches,
 * and no focus or reconnect refetch that could race an assertion.
 *
 * `gcTime` is the one field a suite may override. A query seeded with
 * `setQueryData` has no observer, and `gcTime: 0` would collect it on the next
 * timer tick — before a mutation's invalidation could be observed. Each test
 * builds its own client either way, so nothing outlives the test that made it.
 */
function createTestQueryClient(options?: { gcTime?: number }): QueryClient {
  return new QueryClient({
    defaultOptions: {
      queries: {
        retry: false,
        gcTime: options?.gcTime ?? 0,
        staleTime: 0,
        refetchOnWindowFocus: false,
        refetchOnReconnect: false,
      },
      mutations: {
        retry: false,
      },
    },
  });
}

/** The provider wrapper for one client, so no cache is shared between tests. */
function providerFor(queryClient: QueryClient): (props: { children: ReactNode }) => ReactElement {
  return function Provider({ children }: { children: ReactNode }): ReactElement {
    return <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>;
  };
}

/** What a mounted hook hands back: its result, its cache and its unmount. */
interface MountedHook<Result> {
  result: { current: Result };
  queryClient: QueryClient;
  unmount: () => void;
  rerender: () => void;
}

/** Renders `hook` inside a provider holding a fresh (or the given) QueryClient. */
function renderQueryHook<Result>(
  hook: () => Result,
  queryClient: QueryClient = createTestQueryClient(),
): MountedHook<Result> {
  const { result, unmount, rerender } = renderHook(hook, { wrapper: providerFor(queryClient) });
  return { result, queryClient, unmount, rerender };
}

/** The path and query string of a recorded request, as the backend receives it. */
function requestTarget(call: FetchCall): string {
  const url = new URL(call.url);
  return `${url.pathname}${url.search}`;
}

/** Waits for the first request a hook makes and hands it back. */
async function firstCall(stub: FetchStub): Promise<FetchCall> {
  await waitFor(() => {
    expect(stub.calls.length).toBeGreaterThanOrEqual(1);
  });
  const call = stub.calls[0];
  if (call === undefined) {
    throw new Error('no request was recorded by the fetch stub');
  }
  return call;
}

/** A promise a case settles explicitly, so it can hold a request open. */
function deferred(): { promise: Promise<void>; resolve: () => void } {
  let settle: () => void = () => {
    throw new Error('deferred() settled before its executor ran');
  };
  const promise = new Promise<void>((resolve) => {
    settle = resolve;
  });
  return {
    promise,
    resolve: () => {
      settle();
    },
  };
}

/* ============================================================================
 * Query keys
 * ========================================================================== */

describe('queryKeys', () => {
  it('keys the fleet list on its filters, null when none are given', () => {
    expect(queryKeys.hosts()).toEqual(['hosts', null]);
    expect(queryKeys.hosts({ label: 'env=prod', status: 'up' })).toEqual([
      'hosts',
      { label: 'env=prod', status: 'up' },
    ]);
  });

  it('keeps every fleet list key under the [\'hosts\'] root the stream hook invalidates', () => {
    const unfiltered = queryKeys.hosts();
    const filtered = queryKeys.hosts({ label: 'env=prod', status: 'up' });

    expect(unfiltered[0]).toBe('hosts');
    expect(filtered[0]).toBe('hosts');
    expect(['hosts']).toEqual(unfiltered.slice(0, 1));
    expect(['hosts']).toEqual(filtered.slice(0, 1));
  });

  it('keys the fleet summary under [\'hosts\'] so the stream invalidation reaches it', () => {
    expect(queryKeys.hostSummaries()).toEqual(['hosts', 'summary', null]);
    expect(queryKeys.hostSummaries({ label: 'env=prod', from: '-1h' })).toEqual([
      'hosts',
      'summary',
      { label: 'env=prod', from: '-1h' },
    ]);
    // The stream hook invalidates `['hosts']` on `host.status` and
    // `host.metric_summary`, and every host mutation invalidates the same root:
    // the summary sits under it rather than in a tree of its own.
    expect(['hosts']).toEqual(queryKeys.hostSummaries().slice(0, 1));
    expect(['hosts']).toEqual(queryKeys.hostSummaries({ label: 'env=prod' }).slice(0, 1));
  });

  it.each([
    ['hostMetrics', queryKeys.hostMetrics(HOST_ID, 'cpu', '1h')],
    ['hostContainers', queryKeys.hostContainers(HOST_ID, true)],
    ['hostContainersRoot', queryKeys.hostContainersRoot(HOST_ID)],
    ['hostLogSources', queryKeys.hostLogSources(HOST_ID)],
    ['hostServiceChecks', queryKeys.hostServiceChecks(HOST_ID)],
    ['hostDeploymentTargets', queryKeys.hostDeploymentTargets(HOST_ID)],
  ])('scopes the %s key under [\'host\', id] so invalidating the host reaches it', (_name, key) => {
    expect(key.slice(0, 2)).toEqual(['host', HOST_ID]);
  });

  it('produces the host subtree keys exactly', () => {
    expect(queryKeys.host('h1')).toEqual(['host', 'h1']);
    expect(queryKeys.hostMetrics('h1', 'cpu', '1h')).toEqual(['host', 'h1', 'metrics', 'cpu', '1h']);
    expect(queryKeys.hostContainers('h1', true)).toEqual(['host', 'h1', 'containers', true]);
    expect(queryKeys.hostContainersRoot('h1')).toEqual(['host', 'h1', 'containers']);
    expect(queryKeys.hostLogSources('h1')).toEqual(['host', 'h1', 'log-sources']);
    expect(queryKeys.hostServiceChecks('h1')).toEqual(['host', 'h1', 'service-checks']);
    expect(queryKeys.hostDeploymentTargets('h1')).toEqual([
      'host',
      'h1',
      'deployment-targets',
    ]);
  });

  it('produces the service, alert, topology and deployment list keys exactly', () => {
    expect(queryKeys.services()).toEqual(['services', null]);
    expect(queryKeys.services({ host_id: 'h1', signature: 'nginx' })).toEqual([
      'services',
      { host_id: 'h1', signature: 'nginx' },
    ]);
    expect(queryKeys.alertRules()).toEqual(['alertRules']);
    expect(queryKeys.alerts()).toEqual(['alerts', null]);
    expect(queryKeys.alerts({ state: 'firing', host_id: 'h1' })).toEqual([
      'alerts',
      { state: 'firing', host_id: 'h1' },
    ]);
    expect(queryKeys.topology(false)).toEqual(['topology', false]);
    expect(queryKeys.deployments()).toEqual(['deployments', null]);
    expect(queryKeys.deployments({ host_id: 'h1', status: 'running' })).toEqual([
      'deployments',
      { host_id: 'h1', status: 'running' },
    ]);
  });

  it('keys service health under the [\'services\'] root for both id forms', () => {
    expect(queryKeys.serviceHealth(7, WINDOW)).toEqual(['services', 7, 'health', WINDOW]);
    expect(queryKeys.serviceHealth('7', WINDOW)).toEqual(['services', '7', 'health', WINDOW]);
    expect(queryKeys.serviceHealth(7, WINDOW)[0]).toBe('services');
    expect(queryKeys.serviceHealth('7', WINDOW)[0]).toBe('services');
  });

  it('produces the log, report, audit and system keys exactly', () => {
    expect(queryKeys.logs({ q: 'nginx' })).toEqual(['logs', { q: 'nginx' }]);
    expect(queryKeys.uptime(WINDOW)).toEqual(['uptime', WINDOW]);
    expect(queryKeys.uptime({ ...WINDOW, host_id: 'h1' })).toEqual([
      'uptime',
      { ...WINDOW, host_id: 'h1' },
    ]);
    expect(queryKeys.sla({ ...WINDOW, host_ids: ['h1', 'h2'], target: 99.9 })).toEqual([
      'sla',
      { ...WINDOW, host_ids: ['h1', 'h2'], target: 99.9 },
    ]);
    expect(queryKeys.incidents(WINDOW)).toEqual(['incidents', WINDOW]);
    expect(queryKeys.incidents({ ...WINDOW, host_id: 'h1' })).toEqual([
      'incidents',
      { ...WINDOW, host_id: 'h1' },
    ]);
    expect(queryKeys.audit()).toEqual(['audit', null]);
    expect(queryKeys.audit({ host_id: 'h1', action: 'container.restart' })).toEqual([
      'audit',
      { host_id: 'h1', action: 'container.restart' },
    ]);
    expect(queryKeys.users()).toEqual(['users']);
    expect(queryKeys.systemHealth()).toEqual(['system', 'health']);
    expect(queryKeys.channelStatus()).toEqual(['settings', 'channels']);
  });

  it('carries ids and filters only: no key holds a token or a credential field', () => {
    // The module's own invariant: "a key holds ids and filters only". A key is
    // serialised into the cache hash and read by devtools, so a bearer token,
    // an agent token or an `access_token` field reaching one would leak a
    // secret to everything that inspects the cache (AAP N7, 0.4.7).
    const keys: readonly (readonly unknown[])[] = [
      queryKeys.hosts({ label: 'env=prod', status: 'up' }),
      queryKeys.host(HOST_ID),
      queryKeys.hostMetrics(HOST_ID, 'cpu', '1h'),
      queryKeys.services({ host_id: HOST_ID, signature: 'nginx' }),
      queryKeys.alerts({ state: 'firing', host_id: HOST_ID, from: FROM, to: TO }),
      queryKeys.deployments({ host_id: HOST_ID, status: 'running' }),
      queryKeys.logs({ host_id: HOST_ID, q: 'nginx', limit: 200, cursor: CURSOR }),
      queryKeys.audit({ host_id: HOST_ID, user_id: 4 }),
      queryKeys.sla({ ...WINDOW, host_ids: [HOST_ID], target: 99.9 }),
    ];

    for (const key of keys) {
      const serialised = JSON.stringify(key);
      expect(serialised).not.toMatch(/token/i);
      expect(serialised).not.toMatch(/bearer/i);
      expect(serialised).not.toContain(AGENT_TOKEN);
      expect(serialised).not.toContain(TERMINAL_TICKET);
      // Every segment is an id, a filter value or a literal key name: nothing
      // in a key is a credential-bearing object.
      for (const segment of key) {
        if (typeof segment === 'object' && segment !== null) {
          expect(Object.keys(segment)).not.toContain('access_token');
          expect(Object.keys(segment)).not.toContain('token');
        }
      }
    }
  });
});

/* ============================================================================
 * The shared host-detail query options
 * ========================================================================== */

describe('hostDetailQueryOptions', () => {
  it('defines the one host-detail read: the shared key, the encoded path and useHost\'s 15 s poll', async () => {
    const stub = createFetchStub({ '*': () => ({ body: {} }) });
    stub.install();
    const hostId = 'h1/../admin?x=1';

    const options = hostDetailQueryOptions(hostId);

    // `useHost` spreads these options and so does `ContainerList`, so both must
    // land on the one `['host', id]` cache entry the stream hook invalidates
    // (AAP 0.7.1).
    expect(options.queryKey).toEqual(queryKeys.host(hostId));
    expect(options.queryKey).toEqual(['host', hostId]);

    // The fetcher is the one `useHost` sends: the id goes through `seg()`, so
    // no id can add a path segment or a query parameter (AAP 0.7.3).
    await options.queryFn({ signal: new AbortController().signal });
    const call = await firstCall(stub);
    expect(call.method).toBe('GET');
    expect(requestTarget(call)).toBe('/api/v1/hosts/h1%2F..%2Fadmin%3Fx%3D1');

    // One cache key has one cadence: the 15 s host-detail poll `useHost` runs.
    // AAP 0.4.5 pushes no host row, so this poll is the refresh — an
    // `action.result` invalidation of `['host', id]` only brings it forward —
    // and 15 s is tighter than the one-report-interval (30 s) staleness bound
    // N5 sets for chart data. It is a function of the query so a `404` — the
    // server stating the host does not exist — stops the poll instead of
    // repeating the same definitive answer every 15 s; any other failure is
    // transient and keeps the cadence.
    const interval = options.refetchInterval;
    expect(interval).toBeTypeOf('function');
    const transient = new ApiRequestError('the backend failed', {
      status: 500,
      code: 'internal_error',
    });
    const missing = new ApiRequestError('host not found', { status: 404, code: 'not_found' });
    expect(interval({ state: { error: null } })).toBe(15_000);
    expect(interval({ state: { error: transient } })).toBe(15_000);
    expect(interval({ state: { error: missing } })).toBe(false);
  });
});

/* ============================================================================
 * The shared host-metrics query options
 * ========================================================================== */

describe('hostMetricsQueryOptions', () => {
  it('defines the one metrics read: the shared key, the encoded path, no resolution parameter and the charts\' 30 s poll', async () => {
    const stub = createFetchStub({ '*': () => METRIC_RESPONSE });
    stub.install();
    const hostId = 'h1/../admin?x=1';

    const options = hostMetricsQueryOptions(hostId, {
      family: 'cpu',
      from: FROM,
      to: TO,
      rangeKey: '1h',
    });

    // `useHostMetrics` spreads these options, so every chart screen lands on
    // the one `['host', id, 'metrics', family, rangeKey]` entry under the
    // `['host', id]` prefix the stream hook invalidates (AAP 0.7.1).
    expect(options.queryKey).toEqual(queryKeys.hostMetrics(hostId, 'cpu', '1h'));
    expect(options.queryKey).toEqual(['host', hostId, 'metrics', 'cpu', '1h']);

    // Only `family`, `from` and `to` reach the wire: the server picks the
    // resolution from the window and accepts no client-supplied step, bucket or
    // resolution (AAP 0.6.4, 0.7.3).
    await options.queryFn({
      signal: new AbortController().signal,
      client: createTestQueryClient(),
      queryKey: options.queryKey,
    });
    const call = await firstCall(stub);
    expect(call.method).toBe('GET');
    expect(requestTarget(call)).toBe(
      `/api/v1/hosts/h1%2F..%2Fadmin%3Fx%3D1/metrics?family=cpu&${FROM_QS}&${TO_QS}`,
    );
    expect([...new URL(call.url).searchParams.keys()].sort()).toEqual(['family', 'from', 'to']);

    // One report interval: the 30 s chart poll of AAP 0.4.5, the cadence
    // `useHostMetrics` has always run at.
    expect(options.refetchInterval).toBe(30_000);
  });

  it('leaves incremental polling off unless a caller asks for it', async () => {
    const stub = createFetchStub({ '*': () => METRIC_RESPONSE });
    stub.install();

    // The fleet overview's sparkline fan-out spreads these options straight
    // into `useQueries` and passes no options object, so its read stays the
    // plain full-window fetch it was: no cache lookup, no tail request.
    const options = hostMetricsQueryOptions(HOST_ID, {
      family: 'cpu',
      from: FROM,
      to: TO,
      rangeKey: '1h',
    });
    const client = createTestQueryClient();
    client.setQueryData(queryKeys.hostMetrics(HOST_ID, 'cpu', '1h'), RAW_SERIES);

    await options.queryFn({
      signal: new AbortController().signal,
      client,
      queryKey: options.queryKey,
    });
    const call = await firstCall(stub);
    expect(requestTarget(call)).toBe(
      `/api/v1/hosts/${HOST_ID}/metrics?family=cpu&${FROM_QS}&${TO_QS}`,
    );
  });
});

/* ============================================================================
 * Merging an incremental raw-tail read into the cached window
 * ========================================================================== */

describe('mergeMetricWindows', () => {
  /** One raw response holding a single series with the given points. */
  function response(
    points: ReadonlyArray<[string, number]>,
    options: { field?: string; tag?: Record<string, string>; resolution?: MetricResponse['resolution'] } = {},
  ): MetricResponse {
    return {
      resolution: options.resolution ?? 'raw',
      series: [
        {
          field: options.field ?? 'usage_idle',
          tag: options.tag ?? { cpu: 'cpu-total' },
          points: points.map(([timestamp, value]): [string, number] => [timestamp, value]),
        },
      ],
    };
  }

  it('sorts the merged window, lets the tail win a shared instant and prunes both edges', () => {
    const previous = response([
      ['2026-05-04T09:14:00.000Z', 1],
      ['2026-05-04T09:45:00.000Z', 2],
      ['2026-05-04T10:15:00.000Z', 3],
    ]);
    const tail = response([
      ['2026-05-04T10:15:00.000Z', 9],
      ['2026-05-04T10:15:30.000Z', 4],
      ['2026-05-04T10:16:00.000Z', 5],
    ]);

    const merged = mergeMetricWindows(previous, tail, FROM, TO);

    expect(merged.resolution).toBe('raw');
    expect(merged.series).toHaveLength(1);
    // 09:14 is older than `from` and 10:16 is later than `to`, so the sliding
    // window keeps neither; 10:15 appears in both reads and the tail's value
    // wins; the points come back ascending.
    expect(merged.series[0]?.points).toEqual([
      ['2026-05-04T09:45:00.000Z', 2],
      ['2026-05-04T10:15:00.000Z', 9],
      ['2026-05-04T10:15:30.000Z', 4],
    ]);
    // Neither input is mutated: the cache entry the merge reads stays as the
    // server sent it.
    expect(previous.series[0]?.points).toHaveLength(3);
    expect(tail.series[0]?.points).toHaveLength(3);
  });

  it('matches series by field and tag map, appends a tail-only series and keeps the window resolution', () => {
    const mountA = { device: '/dev/vda1', path: '/', fstype: 'ext4' };
    const mountB = { device: '/dev/vdb1', path: '/data', fstype: 'ext4' };
    const mountC = { device: '/dev/vdc1', path: '/srv', fstype: 'xfs' };
    const previous: MetricResponse = {
      resolution: 'raw',
      series: [
        {
          field: 'used_percent',
          tag: mountA,
          points: [['2026-05-04T10:14:00.000Z', 40]],
        },
        {
          field: 'used_percent',
          tag: mountB,
          points: [['2026-05-04T10:14:00.000Z', 60]],
        },
      ],
    };
    // The tail echoes a coarser resolution — the echo describes the narrow tail
    // window, not the chart's window — and writes mount A's tags in another key
    // order, which is still the same series.
    const tail: MetricResponse = {
      resolution: '5m',
      series: [
        {
          field: 'used_percent',
          tag: { fstype: 'ext4', path: '/', device: '/dev/vda1' },
          points: [
            ['2026-05-04T10:14:00.000Z', 41],
            ['2026-05-04T10:15:30.000Z', 42],
          ],
        },
        {
          field: 'used_percent',
          tag: mountC,
          points: [['2026-05-04T10:15:30.000Z', 10]],
        },
      ],
    };

    const merged = mergeMetricWindows(previous, tail, FROM, TO);

    expect(merged.resolution).toBe('raw');
    expect(merged.series.map((entry) => entry.tag.path)).toEqual(['/', '/data', '/srv']);
    expect(merged.series[0]?.points).toEqual([
      ['2026-05-04T10:14:00.000Z', 41],
      ['2026-05-04T10:15:30.000Z', 42],
    ]);
    expect(merged.series[1]?.points).toEqual([['2026-05-04T10:14:00.000Z', 60]]);
    expect(merged.series[2]?.points).toEqual([['2026-05-04T10:15:30.000Z', 10]]);
  });

  it('drops a point whose timestamp cannot be read', () => {
    const previous = response([
      ['not-a-timestamp', 1],
      ['2026-05-04T10:15:00.000Z', 2],
    ]);
    const tail = response([['2026-05-04T10:15:30.000Z', 3]]);

    const merged = mergeMetricWindows(previous, tail, FROM, TO);

    expect(merged.series[0]?.points).toEqual([
      ['2026-05-04T10:15:00.000Z', 2],
      ['2026-05-04T10:15:30.000Z', 3],
    ]);
  });

  it('drops a series left with no point inside the window', () => {
    // A filesystem that stopped reporting: its samples age out of the sliding
    // window while the tail still writes another mount. The server answers no
    // series at all for a mount the window never mentions, so the merge drops
    // it rather than leaving an empty series that reads as a row of em dashes.
    const mounted: MetricResponse['series'][number] = {
      field: 'used_percent',
      tag: { device: '/dev/vda1', path: '/', fstype: 'ext4' },
      points: [['2026-05-04T10:15:00.000Z', 40]],
    };
    const removed: MetricResponse['series'][number] = {
      field: 'used_percent',
      tag: { device: '/dev/vdb1', path: '/old', fstype: 'ext4' },
      points: [['2026-05-04T09:00:00.000Z', 70]],
    };
    const previous: MetricResponse = { resolution: 'raw', series: [mounted, removed] };
    const tail: MetricResponse = {
      resolution: 'raw',
      series: [
        {
          field: 'used_percent',
          tag: { device: '/dev/vda1', path: '/', fstype: 'ext4' },
          points: [['2026-05-04T10:15:30.000Z', 41]],
        },
      ],
    };

    const merged = mergeMetricWindows(previous, tail, FROM, TO);

    expect(merged.series.map((entry) => entry.tag.path)).toEqual(['/']);
    expect(merged.series[0]?.points).toEqual([
      ['2026-05-04T10:15:00.000Z', 40],
      ['2026-05-04T10:15:30.000Z', 41],
    ]);
  });
});

/* ============================================================================
 * Read hooks: the request each one sends
 * ========================================================================== */

/** One read hook and the exact request it must put on the wire. */
interface WireCase {
  /** The hook and arguments, as a test name and as a call. */
  name: string;
  useHook: () => unknown;
  /** Path and query string the backend must receive, `/api/v1` prefix included. */
  target: string;
  /** The body the stub answers with, when the shape matters to the hook. */
  response?: StubResponse;
}

const WIRE_CASES: ReadonlyArray<WireCase> = [
  {
    name: 'useHosts()',
    useHook: () => useHosts(),
    target: '/api/v1/hosts',
  },
  {
    name: 'useHosts({label, status})',
    useHook: () => useHosts({ label: 'env=prod', status: 'up' }),
    target: '/api/v1/hosts?label=env%3Dprod&status=up',
  },
  {
    name: 'useHosts({label: \'\', status: undefined})',
    useHook: () => useHosts({ label: '', status: undefined }),
    target: '/api/v1/hosts',
  },
  {
    name: 'useHostSummaries()',
    useHook: () => useHostSummaries(),
    target: '/api/v1/hosts/summary',
  },
  {
    name: 'useHostSummaries({label, from})',
    useHook: () => useHostSummaries({ label: 'env=prod', from: '-1h' }),
    target: '/api/v1/hosts/summary?label=env%3Dprod&from=-1h',
  },
  {
    name: 'useHost(\'h 1\')',
    useHook: () => useHost('h 1'),
    target: '/api/v1/hosts/h%201',
  },
  {
    name: 'useHost(\'h1/../admin?x=1\')',
    useHook: () => useHost('h1/../admin?x=1'),
    target: '/api/v1/hosts/h1%2F..%2Fadmin%3Fx%3D1',
  },
  {
    name: 'useHostMetrics(id, {family, from, to})',
    useHook: () => useHostMetrics(HOST_ID, { ...WINDOW, family: 'cpu', rangeKey: '1h' }),
    target: `/api/v1/hosts/${HOST_ID}/metrics?family=cpu&${FROM_QS}&${TO_QS}`,
    response: METRIC_RESPONSE,
  },
  {
    name: 'useContainers(id) — `all` defaults to true',
    useHook: () => useContainers(HOST_ID),
    target: `/api/v1/hosts/${HOST_ID}/containers?all=true`,
  },
  {
    name: 'useContainers(id, {all: false})',
    useHook: () => useContainers(HOST_ID, { all: false }),
    target: `/api/v1/hosts/${HOST_ID}/containers?all=false`,
  },
  {
    name: 'useLogSources(id)',
    useHook: () => useLogSources(HOST_ID),
    target: `/api/v1/hosts/${HOST_ID}/log-sources`,
  },
  {
    name: 'useServiceChecks(id)',
    useHook: () => useServiceChecks(HOST_ID),
    target: `/api/v1/hosts/${HOST_ID}/service-checks`,
  },
  {
    name: 'useDeploymentTargets(id)',
    useHook: () => useDeploymentTargets(HOST_ID),
    target: `/api/v1/hosts/${HOST_ID}/deployment-targets`,
  },
  {
    name: 'useServices()',
    useHook: () => useServices(),
    target: '/api/v1/services',
  },
  {
    name: 'useServices({host_id, signature})',
    useHook: () => useServices({ host_id: HOST_ID, signature: 'nginx' }),
    target: `/api/v1/services?host_id=${HOST_ID}&signature=nginx`,
  },
  {
    name: 'useServiceHealth(7, window)',
    useHook: () => useServiceHealth(7, WINDOW),
    target: `/api/v1/services/7/health?${FROM_QS}&${TO_QS}`,
  },
  {
    name: 'useServiceHealth(\'7\', window) — the string id form',
    useHook: () => useServiceHealth('7', WINDOW),
    target: `/api/v1/services/7/health?${FROM_QS}&${TO_QS}`,
  },
  {
    name: 'useAlertRules()',
    useHook: () => useAlertRules(),
    target: '/api/v1/alert-rules',
  },
  {
    name: 'useAlerts()',
    useHook: () => useAlerts(),
    target: '/api/v1/alerts',
  },
  {
    name: 'useAlerts({state, host_id, from, to})',
    useHook: () =>
      useAlerts({ state: 'firing', host_id: HOST_ID, from: FROM, to: TO }),
    target: `/api/v1/alerts?state=firing&host_id=${HOST_ID}&${FROM_QS}&${TO_QS}`,
  },
  {
    name: 'useTopology() — external endpoints excluded by default',
    useHook: () => useTopology(),
    target: '/api/v1/topology?include_external=false',
  },
  {
    name: 'useTopology(true)',
    useHook: () => useTopology(true),
    target: '/api/v1/topology?include_external=true',
  },
  {
    name: 'useDeployments()',
    useHook: () => useDeployments(),
    target: '/api/v1/deployments',
  },
  {
    name: 'useDeployments({host_id, status, from, to})',
    useHook: () =>
      useDeployments({ host_id: HOST_ID, status: 'running', from: FROM, to: TO }),
    target: `/api/v1/deployments?host_id=${HOST_ID}&status=running&${FROM_QS}&${TO_QS}`,
  },
  {
    name: 'useLogSearch({q}) — every omitted field stays off the wire',
    useHook: () => useLogSearch({ q: 'nginx error' }),
    target: '/api/v1/logs?q=nginx%20error',
  },
  {
    name: 'useLogSearch(all eight params)',
    useHook: () =>
      useLogSearch({
        host_id: HOST_ID,
        source_id: 7,
        q: 'timeout',
        level: 'error',
        from: FROM,
        to: TO,
        limit: 200,
        cursor: CURSOR,
      }),
    target:
      `/api/v1/logs?host_id=${HOST_ID}&source_id=7&q=timeout&level=error&${FROM_QS}&${TO_QS}` +
      '&limit=200&cursor=2026-05-04T10%3A15%3A30.000Z%7C9001',
  },
  {
    name: 'useUptime({host_id, from, to})',
    useHook: () => useUptime({ host_id: HOST_ID, from: FROM, to: TO }),
    target: `/api/v1/uptime?host_id=${HOST_ID}&${FROM_QS}&${TO_QS}`,
  },
  {
    name: 'useSlaReport({from, to, host_ids, target}) — host_ids repeats the key',
    useHook: () =>
      useSlaReport({ from: FROM, to: TO, host_ids: ['h1', 'h2'], target: 99.9 }),
    target: `/api/v1/reports/sla?${FROM_QS}&${TO_QS}&host_ids=h1&host_ids=h2&target=99.9`,
  },
  {
    name: 'useIncidents({host_id, from, to})',
    useHook: () => useIncidents({ host_id: HOST_ID, from: FROM, to: TO }),
    target: `/api/v1/incidents?host_id=${HOST_ID}&${FROM_QS}&${TO_QS}`,
  },
  {
    name: 'useAudit({host_id, user_id, action, from, to})',
    useHook: () =>
      useAudit({
        host_id: HOST_ID,
        user_id: 4,
        action: 'container.restart',
        from: FROM,
        to: TO,
      }),
    target:
      `/api/v1/host-actions?host_id=${HOST_ID}&user_id=4&action=container.restart` +
      `&${FROM_QS}&${TO_QS}`,
  },
  {
    name: 'useUsers()',
    useHook: () => useUsers(),
    target: '/api/v1/users',
  },
  {
    name: 'useSystemHealth()',
    useHook: () => useSystemHealth(),
    target: '/api/v1/system/health',
  },
  {
    name: 'useChannelStatus()',
    useHook: () => useChannelStatus(),
    target: '/api/v1/settings/channels',
  },
];

describe('read hooks: the request each one sends', () => {
  it.each(WIRE_CASES)('$name requests GET $target', async (spec) => {
    const stub = createFetchStub({ '*': () => spec.response ?? { body: [] } });
    stub.install();

    const { unmount } = renderQueryHook(spec.useHook);
    const call = await firstCall(stub);

    expect(call.method).toBe('GET');
    expect(requestTarget(call)).toBe(spec.target);

    unmount();
  });

  it('sends no resolution parameter on the metrics read: the server chooses the bucket', async () => {
    const stub = createFetchStub({ '*': () => METRIC_RESPONSE });
    stub.install();

    const { unmount } = renderQueryHook(() =>
      useHostMetrics(HOST_ID, { family: 'cpu', from: FROM, to: TO, rangeKey: '1h' }),
    );
    const call = await firstCall(stub);
    const url = new URL(call.url);

    // AAP 0.4.4: the resolution is a function of the window the caller asked
    // for; AAP 0.7.3: `GET /hosts/{id}/metrics` accepts no client-supplied
    // `step`. `family`, `from` and `to` are the whole parameter set.
    expect([...url.searchParams.keys()]).toEqual(['family', 'from', 'to']);
    for (const forbidden of ['step', 'bucket', 'resolution', 'interval']) {
      expect(url.searchParams.has(forbidden)).toBe(false);
    }

    unmount();
  });

  it('holds the log search back while params are null, then sends them on submit', async () => {
    const stub = createFetchStub({ '*': () => ({ body: { items: [], next_cursor: null } }) });
    stub.install();
    const queryClient = createTestQueryClient();

    // The two type arguments are explicit so `rerender` takes a nullable search
    // rather than the literal `null` `initialProps` would otherwise infer.
    const { result, rerender } = renderHook<
      UseQueryResult<LogSearchResponse, ApiRequestError>,
      LogSearchParams | null
    >((params) => useLogSearch(params), {
      wrapper: providerFor(queryClient),
      initialProps: null,
    });

    // A mounted search screen with no submitted query sends nothing at all.
    await act(async () => {
      await Promise.resolve();
    });
    expect(stub.calls).toEqual([]);
    expect(result.current.fetchStatus).toBe('idle');
    // The suppressed search still owns a key under the `logs` root.
    expect(queryKeys.logs({})).toEqual(['logs', {}]);

    rerender({ q: 'nginx' });

    const call = await firstCall(stub);
    expect(requestTarget(call)).toBe('/api/v1/logs?q=nginx');
  });

  it('never parses or rebuilds the pagination cursor it is given', async () => {
    const stub = createFetchStub({
      '*': () => ({ body: { items: [], next_cursor: CURSOR } }),
    });
    stub.install();

    const { unmount } = renderQueryHook(() => useLogSearch({ cursor: CURSOR }));
    const call = await firstCall(stub);

    expect(new URL(call.url).searchParams.get('cursor')).toBe(CURSOR);

    unmount();
  });

  /**
   * Two pages of one search: the first names the cursor of the second, and the
   * second has no successor. Each page is its own query key (the cursor is part
   * of `params`), so these cases pin what `data` holds for the key that has no
   * answer yet.
   */
  const FIRST_PAGE: LogSearchResponse = {
    items: [
      {
        id: 2,
        ts: '2026-05-04T10:15:30.000Z',
        host_id: HOST_ID,
        source: 'app',
        level: 'error',
        message: 'payment-gateway timeout',
      },
    ],
    next_cursor: CURSOR,
  };
  const SECOND_PAGE: LogSearchResponse = {
    items: [
      {
        id: 1,
        ts: '2026-05-04T10:14:00.000Z',
        host_id: HOST_ID,
        source: 'app',
        level: 'info',
        message: 'payment-gateway retry',
      },
    ],
    next_cursor: null,
  };

  /** A stub whose second page request is held open until the case settles it. */
  function pagedSearchStub(): { stub: FetchStub; gate: ReturnType<typeof deferred>; calls: () => number } {
    const gate = deferred();
    let searchCalls = 0;
    const stub = createFetchStub({
      'GET /api/v1/logs': async () => {
        searchCalls += 1;
        if (searchCalls === 1) {
          return { body: FIRST_PAGE };
        }
        await gate.promise;
        return { body: SECOND_PAGE };
      },
    });
    stub.install();
    return { stub, gate, calls: () => searchCalls };
  }

  it('keeps the previous log page in data while the next page loads when the caller opts in', async () => {
    const { gate, calls } = pagedSearchStub();

    const queryClient = createTestQueryClient();
    const { result, rerender, unmount } = renderHook<
      UseQueryResult<LogSearchResponse, ApiRequestError>,
      { cursor: string | null }
    >(({ cursor }) => useLogSearch({ q: 'payment-gateway', cursor }, { keepPrevious: true }), {
      wrapper: providerFor(queryClient),
      initialProps: { cursor: null },
    });
    await waitFor(() => {
      expect(result.current.data).toEqual(FIRST_PAGE);
    });

    rerender({ cursor: CURSOR });

    await waitFor(() => {
      expect(calls()).toBe(2);
    });
    // The page on screen stays in `data` for the whole of the next page's
    // request, so a paged table keeps its rows under a loading line instead of
    // emptying on every press of the pager (queries.ts: useLogSearch keepPrevious).
    expect(result.current.data).toEqual(FIRST_PAGE);
    expect(result.current.isPlaceholderData).toBe(true);
    expect(result.current.isFetching).toBe(true);

    gate.resolve();
    await waitFor(() => {
      expect(result.current.data).toEqual(SECOND_PAGE);
    });
    expect(result.current.isPlaceholderData).toBe(false);

    unmount();
  });

  it('leaves data absent for a new page when keepPrevious is not asked for', async () => {
    const { gate, calls } = pagedSearchStub();

    const queryClient = createTestQueryClient();
    const { result, rerender, unmount } = renderHook<
      UseQueryResult<LogSearchResponse, ApiRequestError>,
      { cursor: string | null }
    >(({ cursor }) => useLogSearch({ q: 'payment-gateway', cursor }), {
      wrapper: providerFor(queryClient),
      initialProps: { cursor: null },
    });
    await waitFor(() => {
      expect(result.current.data).toEqual(FIRST_PAGE);
    });

    rerender({ cursor: CURSOR });

    await waitFor(() => {
      expect(calls()).toBe(2);
    });
    // The opt-in is deliberate: the host log tab appends each page to the ones
    // it already read, so a placeholder there would repeat the page it keeps.
    expect(result.current.data).toBeUndefined();
    expect(result.current.isFetching).toBe(true);

    gate.resolve();
    await waitFor(() => {
      expect(result.current.data).toEqual(SECOND_PAGE);
    });

    unmount();
  });
});

/* ============================================================================
 * Read hooks: enabled guards
 * ========================================================================== */

describe('read hooks: the enabled guards', () => {
  /** An id-scoped read mounted before its route parameter exists. */
  const MISSING_ID_CASES: ReadonlyArray<{ name: string; useHook: () => unknown }> = [
    { name: 'useHost(\'\')', useHook: () => useHost('') },
    {
      name: 'useHostMetrics(\'\', params)',
      useHook: () => useHostMetrics('', { ...WINDOW, family: 'cpu', rangeKey: '1h' }),
    },
    { name: 'useContainers(\'\')', useHook: () => useContainers('') },
    { name: 'useLogSources(\'\')', useHook: () => useLogSources('') },
    { name: 'useServiceChecks(\'\')', useHook: () => useServiceChecks('') },
    { name: 'useDeploymentTargets(\'\')', useHook: () => useDeploymentTargets('') },
    { name: 'useServiceHealth(\'\', window)', useHook: () => useServiceHealth('', WINDOW) },
  ];

  it.each(MISSING_ID_CASES)('sends no request while $name has no id yet', async (spec) => {
    const stub = createFetchStub({ '*': () => ({ body: [] }) });
    stub.install();

    const { unmount } = renderQueryHook(spec.useHook);
    await act(async () => {
      await Promise.resolve();
    });

    expect(stub.calls).toEqual([]);
    unmount();
  });

  it('sends no request for a non-finite numeric service id', async () => {
    const stub = createFetchStub({ '*': () => ({ body: { events: [] } }) });
    stub.install();

    const { unmount } = renderQueryHook(() => useServiceHealth(Number.NaN, WINDOW));
    await act(async () => {
      await Promise.resolve();
    });

    expect(stub.calls).toEqual([]);
    unmount();
  });

  it('treats a service id of 0 as a present id', async () => {
    const stub = createFetchStub({ '*': () => ({ body: { events: [] } }) });
    stub.install();

    const { unmount } = renderQueryHook(() => useServiceHealth(0, WINDOW));
    const call = await firstCall(stub);

    expect(requestTarget(call)).toBe(`/api/v1/services/0/health?${FROM_QS}&${TO_QS}`);
    unmount();
  });

  /** Every read hook in the module, suppressed by a caller that hides its panel. */
  const CALLER_DISABLED_CASES: ReadonlyArray<{
    name: string;
    useHook: () => UseQueryResult<unknown, ApiRequestError>;
  }> = [
    { name: 'useHosts', useHook: () => useHosts(undefined, { enabled: false }) },
    {
    name: 'useHostSummaries',
    useHook: () => useHostSummaries(undefined, { enabled: false }),
    },
    { name: 'useHost', useHook: () => useHost(HOST_ID, { enabled: false }) },
    {
    name: 'useHostMetrics',
    useHook: () =>
      useHostMetrics(HOST_ID, { ...WINDOW, family: 'cpu', rangeKey: '1h' }, { enabled: false }),
    },
    { name: 'useContainers', useHook: () => useContainers(HOST_ID, { enabled: false }) },
    { name: 'useLogSources', useHook: () => useLogSources(HOST_ID, { enabled: false }) },
    { name: 'useServiceChecks', useHook: () => useServiceChecks(HOST_ID, { enabled: false }) },
    {
    name: 'useDeploymentTargets',
    useHook: () => useDeploymentTargets(HOST_ID, { enabled: false }),
    },
    { name: 'useServices', useHook: () => useServices(undefined, { enabled: false }) },
    { name: 'useServiceHealth', useHook: () => useServiceHealth(7, WINDOW, { enabled: false }) },
    { name: 'useAlertRules', useHook: () => useAlertRules({ enabled: false }) },
    { name: 'useAlerts', useHook: () => useAlerts(undefined, { enabled: false }) },
    { name: 'useTopology', useHook: () => useTopology(false, { enabled: false }) },
    { name: 'useDeployments', useHook: () => useDeployments(undefined, { enabled: false }) },
    { name: 'useLogSearch', useHook: () => useLogSearch({ q: 'nginx' }, { enabled: false }) },
    { name: 'useUptime', useHook: () => useUptime(WINDOW, { enabled: false }) },
    {
    name: 'useSlaReport',
    useHook: () => useSlaReport({ ...WINDOW, target: 99.9 }, { enabled: false }),
    },
    { name: 'useIncidents', useHook: () => useIncidents(WINDOW, { enabled: false }) },
    { name: 'useAudit', useHook: () => useAudit(undefined, { enabled: false }) },
    { name: 'useUsers', useHook: () => useUsers({ enabled: false }) },
    { name: 'useSystemHealth', useHook: () => useSystemHealth({ enabled: false }) },
    { name: 'useChannelStatus', useHook: () => useChannelStatus({ enabled: false }) },
  ];

  it.each(CALLER_DISABLED_CASES)(
    'sends no request when $name is given {enabled: false}',
    async (spec) => {
    const stub = createFetchStub({ '*': () => ({ body: [] }) });
    stub.install();

    const { result, unmount } = renderQueryHook(spec.useHook);
    await act(async () => {
      await Promise.resolve();
    });

    expect(stub.calls).toEqual([]);
    expect(result.current.fetchStatus).toBe('idle');
    unmount();
    },
  );
});

/* ============================================================================
 * Read hooks: poll cadences (AAP 0.4.5)
 *
 * Each case mounts one hook, lets its first fetch settle, then advances the
 * fake clock and counts requests: the cadence is asserted as behaviour, so a
 * hook that gained or lost a `refetchInterval` fails here whatever the
 * constant it reads is called.
 * ========================================================================== */

describe('read hooks: poll cadences (AAP 0.4.5)', () => {
  beforeEach(() => {
    // setup.ts resets to real timers in its own beforeEach, which runs first;
    // this one installs the fake clock the cadence cases measure against.
    vi.useFakeTimers();
    vi.setSystemTime(NOW);
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  /** Flushes the fetch, its resolve and TanStack Query's zero-delay notify timer. */
  async function settle(): Promise<void> {
    await act(async () => {
    await vi.advanceTimersByTimeAsync(0);
    });
  }

  /** Moves the fake clock forward and lets everything it triggers settle. */
  async function advance(ms: number): Promise<void> {
    await act(async () => {
    await vi.advanceTimersByTimeAsync(ms);
    });
  }

  /** A hook AAP 0.4.5 gives a poll cadence, with the interval the table names. */
  interface PollCase {
    name: string;
    useHook: () => unknown;
    response: StubResponse;
    intervalMs: number;
  }

  const POLL_CASES: ReadonlyArray<PollCase> = [
    {
    // Fleet overview: push is primary, 15 s is the fallback poll.
    name: 'useHosts',
    useHook: () => useHosts(),
    response: { body: [] },
    intervalMs: 15_000,
    },
    {
    // Fleet overview's aggregate read: push invalidates ['hosts'], 15 s is the
    // fallback poll, the same cadence the fleet list runs at.
    name: 'useHostSummaries',
    useHook: () => useHostSummaries(),
    response: { body: { total: 0, hosts: [] } },
    intervalMs: 15_000,
    },
    {
    // Host detail: a 15 s poll of its own, refreshed early on an action result.
    name: 'useHost',
    useHook: () => useHost(HOST_ID),
    response: { body: {} },
    intervalMs: 15_000,
    },
    {
    // Container list and state: 15 s, plus immediate push on an action.
    name: 'useContainers',
    useHook: () => useContainers(HOST_ID),
    response: { body: [] },
    intervalMs: 15_000,
    },
    {
    // Host detail charts: one report interval, so data is at most 30 s old.
    name: 'useHostMetrics',
    useHook: () => useHostMetrics(HOST_ID, { ...WINDOW, family: 'cpu', rangeKey: '1h' }),
    response: METRIC_RESPONSE,
    intervalMs: 30_000,
    },
    {
    // Services and health: push on `host:<id>` plus a 30 s poll.
    name: 'useServices',
    useHook: () => useServices(),
    response: { body: [] },
    intervalMs: 30_000,
    },
    {
    // Alerts page and banner: push on topic `alerts` plus a 30 s poll.
    name: 'useAlerts',
    useHook: () => useAlerts(),
    response: { body: [] },
    intervalMs: 30_000,
    },
    {
    // Topology: 30 s server-side snapshot.
    name: 'useTopology',
    useHook: () => useTopology(),
    response: { body: { nodes: [], links: [], generated_at: TO, stale: false } },
    intervalMs: 30_000,
    },
  ];

  it.each(POLL_CASES)('$name refetches every $intervalMs ms', async (spec) => {
    const stub = createFetchStub({ '*': () => spec.response });
    stub.install();

    const { unmount } = renderQueryHook(spec.useHook);
    await settle();
    expect(stub.calls).toHaveLength(1);

    // One millisecond short of the cadence: still nothing new.
    await advance(spec.intervalMs - 1);
    expect(stub.calls).toHaveLength(1);

    await advance(1);
    expect(stub.calls).toHaveLength(2);

    unmount();
  });

  /* --------------------------------------------------------------------------
   * The 30 s poll of a raw chart window: `useHostMetrics` keeps the cadence
   * AAP 0.4.5 sets and re-reads only the trailing slice of the window, merging
   * it into the cached response (perf finding F11 on the 6 h raw range).
   * ------------------------------------------------------------------------ */

  describe('useHostMetrics: an incremental poll of a raw window', () => {
    /** The window one report interval after [FROM, TO], the slide `useMetricRange` makes. */
    const SLID_FROM = '2026-05-04T09:16:00.000Z';
    const SLID_TO = '2026-05-04T10:16:00.000Z';

    /** The raw window's first answer: four samples, the oldest at the old left edge. */
    const WINDOW_RESPONSE: MetricResponse = {
      resolution: 'raw',
      series: [
        {
          field: 'usage_idle',
          tag: { cpu: 'cpu-total' },
          points: [
            ['2026-05-04T09:15:30.000Z', 10],
            ['2026-05-04T10:14:00.000Z', 20],
            ['2026-05-04T10:15:00.000Z', 30],
            ['2026-05-04T10:15:30.000Z', 40],
          ],
        },
      ],
    };

    /** The 90 s tail answering one report interval later. */
    const TAIL_RESPONSE: MetricResponse = {
      resolution: 'raw',
      series: [
        {
          field: 'usage_idle',
          tag: { cpu: 'cpu-total' },
          points: [
            ['2026-05-04T10:15:30.000Z', 45],
            ['2026-05-04T10:16:00.000Z', 50],
          ],
        },
      ],
    };

    /**
     * Fires the 30 s poll timer and flushes everything it sets off: the fetch,
     * its resolve, the query's zero-delay notify timer and the render that
     * follows, so a case can assert on what the hook handed back.
     */
    async function pollOnce(): Promise<void> {
      await advance(30_000);
      await settle();
      await advance(1);
      await settle();
    }

    it('asks only for the trailing 90 s and merges it into the cached window', async () => {
      let requests = 0;
      const stub = createFetchStub({
        'GET /api/v1/hosts/:id/metrics': () => {
          requests += 1;
          return { body: requests === 1 ? WINDOW_RESPONSE : TAIL_RESPONSE };
        },
      });
      stub.install();

      const queryClient = createTestQueryClient();
      const { result, rerender, unmount } = renderHook(
        ({ from, to }: { from: string; to: string }) =>
          useHostMetrics(HOST_ID, { family: 'cpu', from, to, rangeKey: '6h' }),
        { wrapper: providerFor(queryClient), initialProps: { from: FROM, to: TO } },
      );
      await settle();
      expect(stub.calls).toHaveLength(1);
      expect(result.current.data).toEqual(WINDOW_RESPONSE);

      // The window slides one report interval forward and the poll timer fires:
      // the request covers the trailing 90 s of the slid window, not its 6 h.
      rerender({ from: SLID_FROM, to: SLID_TO });
      await pollOnce();

      expect(stub.calls).toHaveLength(2);
      const tailCall = stub.calls[1];
      if (tailCall === undefined) {
        throw new Error('the 30 s poll made no request');
      }
      expect(requestTarget(tailCall)).toBe(
        `/api/v1/hosts/${HOST_ID}/metrics?family=cpu&from=2026-05-04T10%3A14%3A30.000Z&to=2026-05-04T10%3A16%3A00.000Z`,
      );

      // The cached data is the whole slid window: the older samples are kept,
      // the sample older than the new `from` is pruned, the shared instant
      // carries the tail's value and the newest sample is the tail's.
      const expected: MetricResponse = {
        resolution: 'raw',
        series: [
          {
            field: 'usage_idle',
            tag: { cpu: 'cpu-total' },
            points: [
              ['2026-05-04T10:14:00.000Z', 20],
              ['2026-05-04T10:15:00.000Z', 30],
              ['2026-05-04T10:15:30.000Z', 45],
              ['2026-05-04T10:16:00.000Z', 50],
            ],
          },
        ],
      };
      expect(result.current.data).toEqual(expected);
      expect(queryClient.getQueryData(queryKeys.hostMetrics(HOST_ID, 'cpu', '6h'))).toEqual(
        expected,
      );
      unmount();
    });

    it('polls the whole window of a rolled-up range', async () => {
      const stub = createFetchStub({ '*': () => ({ body: ROLLED_SERIES }) });
      stub.install();

      const { unmount } = renderQueryHook(() =>
        useHostMetrics(HOST_ID, { family: 'cpu', from: FROM, to: TO, rangeKey: '24h' }),
      );
      await settle();
      await pollOnce();

      // A 5m window is a tenth of the raw one and its samples are already
      // averages, so there is nothing to shave: the poll is the full window.
      expect(stub.calls).toHaveLength(2);
      const pollCall = stub.calls[1];
      if (pollCall === undefined) {
        throw new Error('the 30 s poll made no request');
      }
      expect(requestTarget(pollCall)).toBe(
        `/api/v1/hosts/${HOST_ID}/metrics?family=cpu&${FROM_QS}&${TO_QS}`,
      );
      unmount();
    });

    it('reads the whole window again when the cached response is older than the tail span', async () => {
      const stub = createFetchStub({ '*': () => ({ body: RAW_SERIES }) });
      stub.install();

      // A raw response cached two minutes ago — a hidden tab, or a poll that
      // failed past the 90 s tail. A 90 s tail could not close that gap, so the
      // read covers the whole window and the chart heals.
      const queryClient = createTestQueryClient({ gcTime: 5 * 60_000 });
      vi.setSystemTime(NOW - 2 * 60_000);
      queryClient.setQueryData(queryKeys.hostMetrics(HOST_ID, 'cpu', '6h'), RAW_SERIES);
      vi.setSystemTime(NOW);

      const { unmount } = renderQueryHook(
        () => useHostMetrics(HOST_ID, { family: 'cpu', from: FROM, to: TO, rangeKey: '6h' }),
        queryClient,
      );
      await settle();

      expect(stub.calls).toHaveLength(1);
      const call = stub.calls[0];
      if (call === undefined) {
        throw new Error('the mount made no request');
      }
      expect(requestTarget(call)).toBe(
        `/api/v1/hosts/${HOST_ID}/metrics?family=cpu&${FROM_QS}&${TO_QS}`,
      );
      unmount();
    });

    it('re-reads the whole window when the server answered the tail from a coarser bucket', async () => {
      let requests = 0;
      const stub = createFetchStub({
        'GET /api/v1/hosts/:id/metrics': () => {
          requests += 1;
          return { body: requests === 2 ? ROLLED_SERIES : RAW_SERIES };
        },
      });
      stub.install();

      const { result, unmount } = renderQueryHook(() =>
        useHostMetrics(HOST_ID, { family: 'cpu', from: FROM, to: TO, rangeKey: '6h' }),
      );
      await settle();
      await pollOnce();

      // The tail asked for the trailing 90 s, was answered at 5m, and was
      // discarded: merging 5-minute means into raw samples would be wrong, so
      // the window is read again in full and that answer is what is cached.
      expect(stub.calls).toHaveLength(3);
      const tailCall = stub.calls[1];
      const fullCall = stub.calls[2];
      if (tailCall === undefined || fullCall === undefined) {
        throw new Error(`expected a tail and a full request, saw ${String(stub.calls.length)}`);
      }
      expect(requestTarget(tailCall)).toBe(
        `/api/v1/hosts/${HOST_ID}/metrics?family=cpu&from=2026-05-04T10%3A14%3A00.000Z&${TO_QS}`,
      );
      expect(requestTarget(fullCall)).toBe(
        `/api/v1/hosts/${HOST_ID}/metrics?family=cpu&${FROM_QS}&${TO_QS}`,
      );
      expect(result.current.data).toEqual(RAW_SERIES);
      unmount();
    });
  });

  it('keeps the previous series on screen while a newly chosen range loads', async () => {
    const gate = deferred();
    let metricCalls = 0;
    const stub = createFetchStub({
    'GET /api/v1/hosts/:id/metrics': async () => {
      metricCalls += 1;
      if (metricCalls === 1) {
        return { body: RAW_SERIES };
      }
      await gate.promise;
      return { body: ROLLED_SERIES };
    },
    });
    stub.install();

    const queryClient = createTestQueryClient();
    const { result, rerender, unmount } = renderHook(
    ({ rangeKey }: { rangeKey: string }) =>
      useHostMetrics(HOST_ID, { family: 'cpu', from: FROM, to: TO, rangeKey }),
    { wrapper: providerFor(queryClient), initialProps: { rangeKey: '1h' } },
    );
    await settle();
    expect(result.current.data).toEqual(RAW_SERIES);

    // A new rangeKey is a new cache entry; its request is held open here.
    rerender({ rangeKey: '24h' });
    await settle();

    expect(metricCalls).toBe(2);
    // The chart keeps the series it already had instead of blanking, which
    // would read as an outage (queries.ts: placeholderData keepPreviousData).
    expect(result.current.data).toEqual(RAW_SERIES);
    expect(result.current.isPlaceholderData).toBe(true);
    expect(result.current.isFetching).toBe(true);

    gate.resolve();
    await settle();

    expect(result.current.data).toEqual(ROLLED_SERIES);
    expect(result.current.isPlaceholderData).toBe(false);

    unmount();
  });

  it('polls a deployment every 10 s while a row is still running', async () => {
    const stub = createFetchStub({ '*': () => ({ body: [deploymentRow(1, 'running')] }) });
    stub.install();

    const { unmount } = renderQueryHook(() => useDeployments());
    await settle();
    expect(stub.calls).toHaveLength(1);

    await advance(9_999);
    expect(stub.calls).toHaveLength(1);

    await advance(1);
    expect(stub.calls).toHaveLength(2);

    unmount();
  });

  it('stops polling once the running deployment finishes', async () => {
    let calls = 0;
    const stub = createFetchStub({
    'GET /api/v1/deployments': () => {
      calls += 1;
      return { body: [deploymentRow(1, calls === 1 ? 'running' : 'succeeded')] };
    },
    });
    stub.install();

    const { unmount } = renderQueryHook(() => useDeployments());
    await settle();
    expect(stub.calls).toHaveLength(1);

    await advance(10_000);
    expect(stub.calls).toHaveLength(2);

    // The row is finished now, so the poll stops: another minute changes nothing.
    await advance(60_000);
    expect(stub.calls).toHaveLength(2);

    unmount();
  });

  it('never polls a history whose rows are already finished', async () => {
    const stub = createFetchStub({
    '*': () => ({ body: [deploymentRow(1, 'succeeded'), deploymentRow(2, 'failed')] }),
    });
    stub.install();

    const { unmount } = renderQueryHook(() => useDeployments());
    await settle();
    expect(stub.calls).toHaveLength(1);

    await advance(60_000);
    expect(stub.calls).toHaveLength(1);

    unmount();
  });

  it('suspends the containers poll on a failure and resumes after a refetch', async () => {
    let calls = 0;
    const stub = createFetchStub({
    'GET /api/v1/hosts/:id/containers': () => {
      calls += 1;
      if (calls === 1) {
        return {
          status: 503,
          body: {
            error: {
              code: 'agent_offline',
              message: 'The host has no agent channel.',
              details: {},
            },
          },
        };
      }
      return { body: [] };
    },
    });
    stub.install();

    const { result, unmount } = renderQueryHook(() => useContainers(HOST_ID));
    await settle();
    expect(stub.calls).toHaveLength(1);
    expect(result.current.isError).toBe(true);

    // The read settled in the designed `agent_offline` failure: the screen
    // states the cause and offers Retry, so the 15 s cadence is suspended.
    await advance(60_000);
    expect(stub.calls).toHaveLength(1);

    // The operator's Retry (or a push invalidation) refetches, and this one
    // answers: the first success restores the cadence at full length.
    await act(async () => {
      await result.current.refetch();
    });
    await settle();
    expect(stub.calls).toHaveLength(2);
    expect(result.current.isError).toBe(false);

    await advance(14_999);
    expect(stub.calls).toHaveLength(2);

    await advance(1);
    expect(stub.calls).toHaveLength(3);

    unmount();
  });

  /**
   * The host detail poll against a failing read. A `404` is the server stating
   * the host does not exist, so the poll stops; every other failure is
   * transient — the host may still be there — and the 15 s cadence carries on.
   */
  const HOST_FAILURE_CASES: ReadonlyArray<{
    name: string;
    failure: StubResponse;
    polls: boolean;
  }> = [
    {
      name: 'a 404 stops the poll',
      failure: {
        status: 404,
        body: {
          error: { code: 'not_found', message: 'host not found', details: { host_id: HOST_ID } },
        },
      },
      polls: false,
    },
    {
      name: 'a 503 keeps the 15 s poll',
      failure: {
        status: 503,
        body: {
          error: {
            code: 'storage_unavailable',
            message: 'the store did not answer',
            details: {},
          },
        },
      },
      polls: true,
    },
  ];

  it.each(HOST_FAILURE_CASES)('host detail: $name', async (spec) => {
    const stub = createFetchStub({ 'GET /api/v1/hosts/:id': () => spec.failure });
    stub.install();

    const { result, unmount } = renderQueryHook(() => useHost(HOST_ID));
    await settle();
    expect(stub.calls).toHaveLength(1);
    expect(result.current.isError).toBe(true);

    // Four cadences pass: a stopped poll leaves the count at its one request,
    // a running poll issues one more every 15 s.
    await advance(60_000);
    expect(stub.calls).toHaveLength(spec.polls ? 1 + 60_000 / 15_000 : 1);

    unmount();
  });

  /** Every read AAP 0.4.5 puts on demand: log search, reports and configuration. */
  const ON_DEMAND_CASES: ReadonlyArray<{
    name: string;
    useHook: () => unknown;
    response: StubResponse;
  }> = [
    {
      name: 'useLogSearch',
      useHook: () => useLogSearch({ q: 'nginx' }),
      response: { body: { items: [], next_cursor: null } },
    },
    {
      name: 'useUptime',
      useHook: () => useUptime(WINDOW),
      response: { body: { intervals: [], totals: {} } },
    },
    {
      name: 'useSlaReport',
      useHook: () => useSlaReport({ ...WINDOW, target: 99.9 }),
      response: { body: { per_host: [], fleet: {}, incidents: [], window: WINDOW, target: 99.9 } },
    },
    { name: 'useIncidents', useHook: () => useIncidents(WINDOW), response: { body: [] } },
    { name: 'useAudit', useHook: () => useAudit(), response: { body: [] } },
    { name: 'useUsers', useHook: () => useUsers(), response: { body: [] } },
    {
      name: 'useSystemHealth',
      useHook: () => useSystemHealth(),
      response: { body: {} },
    },
    {
      name: 'useChannelStatus',
      useHook: () => useChannelStatus(),
      response: { body: { email: { enabled: false, from: null }, slack: { enabled: false } } },
    },
    { name: 'useAlertRules', useHook: () => useAlertRules(), response: { body: [] } },
    { name: 'useLogSources', useHook: () => useLogSources(HOST_ID), response: { body: [] } },
    { name: 'useServiceChecks', useHook: () => useServiceChecks(HOST_ID), response: { body: [] } },
    {
      name: 'useDeploymentTargets',
      useHook: () => useDeploymentTargets(HOST_ID),
      response: { body: [] },
    },
    {
      name: 'useServiceHealth',
      useHook: () => useServiceHealth(7, WINDOW),
      response: { body: { events: [] } },
    },
  ];

  it.each(ON_DEMAND_CASES)('$name never polls', async (spec) => {
    const stub = createFetchStub({ '*': () => spec.response });
    stub.install();

    const { unmount } = renderQueryHook(spec.useHook);
    await settle();
    expect(stub.calls).toHaveLength(1);

    await advance(60_000);
    expect(stub.calls).toHaveLength(1);

    unmount();
  });
});

/* ============================================================================
 * Mutations: wire shape, invalidation and cache hygiene
 *
 * Every mutation in the module is pinned three ways: the request it puts on
 * the wire, the exact key prefixes its `onSuccess` invalidates, and the fact
 * that it writes nothing into the cache — the screens render the authoritative
 * refetch (queries.ts module docstring, AAP 0.14.1). A fourth case per
 * mutation checks the failure path: a refused write invalidates nothing.
 * ========================================================================== */

describe('mutations', () => {
  /** One mutation, the request it must send, its answer and the keys it invalidates. */
  interface MutationCase {
    name: string;
    method: StubMethod;
    /** Path and query string the backend must receive. */
    target: string;
    /** The JSON body recorded on the wire: `null` when the request carries none. */
    body: unknown;
    /** The answer the stub gives on success. */
    response: StubResponse;
    /** The key prefixes `onSuccess` must invalidate, in the order it passes them. */
    invalidated: readonly (readonly unknown[])[];
    /** Renders the hook and starts its mutation; concrete types stay inside the factory. */
    start: (queryClient: QueryClient) => { promise: Promise<unknown>; unmount: () => void };
  }

  /**
   * Builds one table entry from a fully typed hook. The generics live here and
   * nowhere else, so the table below carries no cast and every `variables`
   * literal is checked against its hook's own variable type.
   */
  function defineMutation<TData, TVariables>(spec: {
    name: string;
    useHook: () => UseMutationResult<TData, ApiRequestError, TVariables>;
    variables: NoInfer<TVariables>;
    method: StubMethod;
    target: string;
    body: unknown;
    response: StubResponse;
    invalidated: readonly (readonly unknown[])[];
  }): MutationCase {
    return {
      name: spec.name,
      method: spec.method,
      target: spec.target,
      body: spec.body,
      response: spec.response,
      invalidated: spec.invalidated,
      start: (queryClient) => {
        const { result, unmount } = renderQueryHook(spec.useHook, queryClient);
        return { promise: result.current.mutateAsync(spec.variables), unmount };
      },
    };
  }

  const HOST_TARGETS = [
    // The container list root, not one `all` leaf: the prefix is what reaches
    // both `all=true` and `all=false` screens.
    ['host', HOST_ID, 'containers'],
    ['host', HOST_ID],
  ];

  const SERVICE_CHECK_TARGETS = [['host', HOST_ID, 'service-checks'], ['services']];

  const MUTATION_CASES: ReadonlyArray<MutationCase> = [
    defineMutation({
      name: 'useContainerAction',
      useHook: () => useContainerAction(),
      variables: { hostId: HOST_ID, containerId: 'c1', action: 'restart' },
      method: 'POST',
      target: `/api/v1/hosts/${HOST_ID}/containers/c1/actions`,
      body: { action: 'restart' },
      response: {
        body: { container: CONTAINER, audit_id: 42 } satisfies ContainerActionResponse,
      },
      invalidated: HOST_TARGETS,
    }),
    defineMutation({
      name: 'useCreateTerminalSession',
      useHook: () => useCreateTerminalSession(),
      variables: { hostId: HOST_ID, cols: 120, rows: 40 },
      method: 'POST',
      target: `/api/v1/hosts/${HOST_ID}/terminal/sessions`,
      body: { cols: 120, rows: 40 },
      response: {
        body: {
          session_id: '01ARZ3NDEKTSV4RRFFQ69G5FAV',
          ws_url: 'ws://localhost/api/v1/terminals/01ARZ3NDEKTSV4RRFFQ69G5FAV',
          ticket: TERMINAL_TICKET,
          expires_at: TO,
        } satisfies TerminalSession,
      },
      // Nothing is invalidated: the session id and its single-use ticket belong
      // to the panel that opened them, not to the query cache.
      invalidated: [],
    }),
    defineMutation({
      name: 'useAckAlert without a note',
      useHook: () => useAckAlert(),
      variables: { alertId: 7 },
      method: 'POST',
      target: '/api/v1/alerts/7/ack',
      body: {},
      response: { body: { instance: ALERT_INSTANCE } satisfies AlertInstanceResponse },
      invalidated: [['alerts']],
    }),
    defineMutation({
      name: 'useAckAlert with a note',
      useHook: () => useAckAlert(),
      variables: { alertId: 7, note: 'investigating' },
      method: 'POST',
      target: '/api/v1/alerts/7/ack',
      body: { note: 'investigating' },
      response: { body: { instance: ALERT_INSTANCE } satisfies AlertInstanceResponse },
      invalidated: [['alerts']],
    }),
    defineMutation({
      name: 'useResolveAlert without a note',
      useHook: () => useResolveAlert(),
      variables: { alertId: 7 },
      method: 'POST',
      target: '/api/v1/alerts/7/resolve',
      body: {},
      response: { body: { instance: ALERT_INSTANCE } satisfies AlertInstanceResponse },
      invalidated: [['alerts']],
    }),
    defineMutation({
      name: 'useResolveAlert with a note',
      useHook: () => useResolveAlert(),
      variables: { alertId: 7, note: 'cleared' },
      method: 'POST',
      target: '/api/v1/alerts/7/resolve',
      body: { note: 'cleared' },
      response: { body: { instance: ALERT_INSTANCE } satisfies AlertInstanceResponse },
      invalidated: [['alerts']],
    }),
    defineMutation({
      name: 'useSilenceAlert',
      useHook: () => useSilenceAlert(),
      variables: { alertId: 7, until: TO, reason: 'maintenance window' },
      method: 'POST',
      target: '/api/v1/alerts/7/silence',
      body: { until: TO, reason: 'maintenance window' },
      response: { body: { instance: ALERT_INSTANCE } satisfies AlertInstanceResponse },
      invalidated: [['alerts']],
    }),
    defineMutation({
      name: 'useCreateAlertRule',
      useHook: () => useCreateAlertRule(),
      variables: ALERT_RULE_CREATE,
      method: 'POST',
      target: '/api/v1/alert-rules',
      body: ALERT_RULE_CREATE,
      response: { body: { rule: ALERT_RULE } satisfies AlertRuleResponse },
      invalidated: [['alertRules'], ['alerts']],
    }),
    defineMutation({
      name: 'useUpdateAlertRule',
      useHook: () => useUpdateAlertRule(),
      variables: { ruleId: 3, patch: ALERT_RULE_PATCH },
      method: 'PATCH',
      target: '/api/v1/alert-rules/3',
      body: ALERT_RULE_PATCH,
      response: { body: { rule: ALERT_RULE } satisfies AlertRuleResponse },
      invalidated: [['alertRules'], ['alerts']],
    }),
    defineMutation({
      name: 'useUpsertAlertRuleOverride',
      useHook: () => useUpsertAlertRuleOverride(),
      variables: { ruleId: 3, hostId: HOST_ID, override: ALERT_RULE_OVERRIDE_PUT },
      method: 'PUT',
      target: `/api/v1/alert-rules/3/overrides/${HOST_ID}`,
      body: ALERT_RULE_OVERRIDE_PUT,
      response: { body: { override: ALERT_RULE_OVERRIDE } satisfies AlertRuleOverrideResponse },
      invalidated: [['alertRules'], ['alerts']],
    }),
    defineMutation({
      name: 'useStartDeployment without a ref',
      useHook: () => useStartDeployment(),
      variables: { hostId: HOST_ID, targetId: 1, requestId: 'req-1' },
      method: 'POST',
      target: '/api/v1/deployments',
      body: { host_id: HOST_ID, target_id: 1, request_id: 'req-1' },
      response: { body: { deployment_id: 9, status: 'running' } satisfies DeploymentAccepted },
      invalidated: [['deployments']],
    }),
    defineMutation({
      name: 'useStartDeployment with a ref',
      useHook: () => useStartDeployment(),
      variables: { hostId: HOST_ID, targetId: 1, requestId: 'req-1', ref: 'main' },
      method: 'POST',
      target: '/api/v1/deployments',
      body: { host_id: HOST_ID, target_id: 1, request_id: 'req-1', ref: 'main' },
      response: { body: { deployment_id: 9, status: 'running' } satisfies DeploymentAccepted },
      invalidated: [['deployments']],
    }),
    defineMutation({
      name: 'useStartDeployment with an empty ref',
      useHook: () => useStartDeployment(),
      variables: { hostId: HOST_ID, targetId: 1, requestId: 'req-1', ref: '' },
      method: 'POST',
      target: '/api/v1/deployments',
      body: { host_id: HOST_ID, target_id: 1, request_id: 'req-1' },
      response: { body: { deployment_id: 9, status: 'running' } satisfies DeploymentAccepted },
      invalidated: [['deployments']],
    }),
    defineMutation({
      name: 'useRollbackDeployment without a request id',
      useHook: () => useRollbackDeployment(),
      variables: { deploymentId: 12 },
      method: 'POST',
      target: '/api/v1/deployments/12/rollback',
      body: {},
      response: { body: { deployment_id: 13 } satisfies RollbackResponse },
      invalidated: [['deployments']],
    }),
    defineMutation({
      name: 'useRollbackDeployment with a request id',
      useHook: () => useRollbackDeployment(),
      variables: { deploymentId: 12, requestId: 'req-2' },
      method: 'POST',
      target: '/api/v1/deployments/12/rollback',
      body: { request_id: 'req-2' },
      response: { body: { deployment_id: 13 } satisfies RollbackResponse },
      invalidated: [['deployments']],
    }),
    defineMutation({
      name: 'useCreateUser',
      useHook: () => useCreateUser(),
      variables: { email: 'new@example.com', role: 'viewer', password: FIXTURE_PASSWORD },
      method: 'POST',
      target: '/api/v1/users',
      body: { email: 'new@example.com', role: 'viewer', password: FIXTURE_PASSWORD },
      response: { body: { user: USER } satisfies UserResponse },
      invalidated: [['users']],
    }),
    defineMutation({
      name: 'useUpdateUser',
      useHook: () => useUpdateUser(),
      variables: { userId: 4, patch: { role: 'viewer', is_active: false } },
      method: 'PATCH',
      target: '/api/v1/users/4',
      body: { role: 'viewer', is_active: false },
      response: { body: { user: USER } satisfies UserResponse },
      invalidated: [['users']],
    }),
    defineMutation({
      name: 'useCreateHost',
      useHook: () => useCreateHost(),
      variables: { name: 'web-2', labels: { env: 'prod' } },
      method: 'POST',
      target: '/api/v1/hosts',
      body: { name: 'web-2', labels: { env: 'prod' } },
      response: {
        body: { host: HOST_SUMMARY, agent_token: AGENT_TOKEN } satisfies HostCreated,
      },
      invalidated: [['hosts']],
    }),
    defineMutation({
      name: 'useUpdateHost',
      useHook: () => useUpdateHost(),
      variables: { hostId: HOST_ID, patch: HOST_UPDATE },
      method: 'PATCH',
      target: `/api/v1/hosts/${HOST_ID}`,
      body: HOST_UPDATE,
      response: { body: { host: HOST_SUMMARY } satisfies HostResponse },
      invalidated: [['hosts'], ['host', HOST_ID]],
    }),
    defineMutation({
      name: 'useRotateHostToken',
      useHook: () => useRotateHostToken(),
      variables: { hostId: HOST_ID },
      method: 'POST',
      target: `/api/v1/hosts/${HOST_ID}/token`,
      body: null,
      response: { body: { agent_token: AGENT_TOKEN } satisfies AgentTokenResponse },
      invalidated: [['hosts']],
    }),
    defineMutation({
      name: 'useDeleteHost',
      useHook: () => useDeleteHost(),
      variables: { hostId: HOST_ID },
      method: 'DELETE',
      target: `/api/v1/hosts/${HOST_ID}`,
      body: null,
      response: { status: 204 },
      // The removed host subtree is dropped with removeQueries, not
      // invalidated; the fleet list is the key this case invalidates, and the
      // subtree removal has its own case below.
      invalidated: [['hosts']],
    }),
    defineMutation({
      name: 'useCreateLogSource',
      useHook: () => useCreateLogSource(),
      variables: { hostId: HOST_ID, body: LOG_SOURCE_CREATE },
      method: 'POST',
      target: `/api/v1/hosts/${HOST_ID}/log-sources`,
      body: LOG_SOURCE_CREATE,
      response: { body: { source: LOG_SOURCE } satisfies LogSourceResponse },
      invalidated: [['host', HOST_ID, 'log-sources'], ['host', HOST_ID]],
    }),
    defineMutation({
      name: 'useUpdateLogSource',
      useHook: () => useUpdateLogSource(),
      variables: { hostId: HOST_ID, sourceId: 3, patch: LOG_SOURCE_UPDATE },
      method: 'PATCH',
      target: `/api/v1/hosts/${HOST_ID}/log-sources/3`,
      body: LOG_SOURCE_UPDATE,
      response: { body: { source: LOG_SOURCE } satisfies LogSourceResponse },
      invalidated: [['host', HOST_ID, 'log-sources'], ['host', HOST_ID]],
    }),
    defineMutation({
      name: 'useCreateServiceCheck',
      useHook: () => useCreateServiceCheck(),
      variables: { hostId: HOST_ID, body: SERVICE_CHECK_CREATE },
      method: 'POST',
      target: `/api/v1/hosts/${HOST_ID}/service-checks`,
      body: SERVICE_CHECK_CREATE,
      response: { body: { check: SERVICE_CHECK } satisfies ServiceCheckResponse },
      invalidated: SERVICE_CHECK_TARGETS,
    }),
    defineMutation({
      name: 'useUpdateServiceCheck',
      useHook: () => useUpdateServiceCheck(),
      variables: { hostId: HOST_ID, checkId: 5, patch: SERVICE_CHECK_UPDATE },
      method: 'PATCH',
      target: `/api/v1/hosts/${HOST_ID}/service-checks/5`,
      body: SERVICE_CHECK_UPDATE,
      response: { body: { check: SERVICE_CHECK } satisfies ServiceCheckResponse },
      invalidated: SERVICE_CHECK_TARGETS,
    }),
    defineMutation({
      name: 'useDeleteServiceCheck',
      useHook: () => useDeleteServiceCheck(),
      variables: { hostId: HOST_ID, checkId: 5 },
      method: 'DELETE',
      target: `/api/v1/hosts/${HOST_ID}/service-checks/5`,
      body: null,
      response: { status: 204 },
      invalidated: SERVICE_CHECK_TARGETS,
    }),
    defineMutation({
      name: 'useCreateDeploymentTarget',
      useHook: () => useCreateDeploymentTarget(),
      variables: { hostId: HOST_ID, body: DEPLOYMENT_TARGET_CREATE },
      method: 'POST',
      target: `/api/v1/hosts/${HOST_ID}/deployment-targets`,
      // The camelCase `{hostId, body}` variables are not the wire body: the
      // request carries the snake_case target fields and no wrapper.
      body: DEPLOYMENT_TARGET_CREATE,
      response: { body: { target: DEPLOYMENT_TARGET } satisfies DeploymentTargetResponse },
      invalidated: [['host', HOST_ID, 'deployment-targets'], ['host', HOST_ID]],
    }),
  ];

  /** Seeds every key a case invalidates, so the cache holds something to observe. */
  function seedKeys(queryClient: QueryClient, keys: readonly (readonly unknown[])[]): void {
    for (const key of keys) {
      queryClient.setQueryData(key, SEEDED);
    }
  }

  /** Every query cache entry's data as text, so a credential anywhere in it is visible. */
  function queryCacheText(queryClient: QueryClient): string {
    const entries = queryClient.getQueryCache().getAll().map((query) => query.state.data);
    return JSON.stringify(entries);
  }

  it.each(MUTATION_CASES)(
    '$name sends $method $target and invalidates exactly its keys',
    async (spec) => {
      const stub = createFetchStub({ '*': () => spec.response });
      stub.install();
      // gcTime: Infinity so the seeded, observer-less entries are still in the
      // cache when the invalidation is read (see createTestQueryClient).
      const queryClient = createTestQueryClient({ gcTime: Infinity });
      seedKeys(queryClient, spec.invalidated);
      const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries');

      const { promise, unmount } = spec.start(queryClient);
      await act(async () => {
        await promise;
      });

      expect(stub.calls).toHaveLength(1);
      const call = await firstCall(stub);
      expect(call.method).toBe(spec.method);
      expect(requestTarget(call)).toBe(spec.target);
      expect(call.body).toEqual(spec.body);

      expect(
        invalidateSpy.mock.calls.map(([filters]) => filters?.queryKey),
      ).toEqual(spec.invalidated);
      for (const key of spec.invalidated) {
        expect(queryClient.getQueryState(key)?.isInvalidated).toBe(true);
        // No mutation writes the server row into the cache: the seeded value is
        // untouched and the screen renders whatever the refetch returns.
        expect(queryClient.getQueryData(key)).toEqual(SEEDED);
      }

      unmount();
    },
  );

  it.each(MUTATION_CASES)(
    '$name invalidates nothing when the request is refused',
    async (spec) => {
      const stub = createFetchStub({ '*': () => ERROR_ENVELOPE });
      stub.install();
      const queryClient = createTestQueryClient({ gcTime: Infinity });
      seedKeys(queryClient, spec.invalidated);
      const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries');

      const { promise, unmount } = spec.start(queryClient);
      let thrown: unknown;
      await act(async () => {
        thrown = await promise.then(
          () => null,
          (error: unknown) => error,
        );
      });

      expect(thrown).toBeInstanceOf(ApiRequestError);
      expect(thrown).toMatchObject({ status: 500, code: 'internal_error' });
      expect(invalidateSpy).not.toHaveBeenCalled();
      for (const key of spec.invalidated) {
        expect(queryClient.getQueryState(key)?.isInvalidated).toBe(false);
        expect(queryClient.getQueryData(key)).toEqual(SEEDED);
      }

      unmount();
    },
  );

  /* ------------------------------------------------------------------------
   * Terminal session geometry
   * ---------------------------------------------------------------------- */

  it.each([
    { cols: 1000, rows: 900, expected: { cols: 500, rows: 200 } },
    { cols: 2, rows: 1, expected: { cols: 20, rows: 5 } },
  ])(
    'clamps a $cols x $rows terminal session request to $expected.cols x $expected.rows',
    async ({ cols, rows, expected }) => {
      // `TerminalSessionRequest` bounds cols to 20-500 and rows to 5-200 and
      // answers 422 outside that range, so the body itself has to carry the
      // clamped geometry whatever the caller measured.
      const stub = createFetchStub({
        '*': () => ({
          body: {
            session_id: '01ARZ3NDEKTSV4RRFFQ69G5FAV',
            ws_url: 'ws://localhost/api/v1/terminals/01ARZ3NDEKTSV4RRFFQ69G5FAV',
            ticket: TERMINAL_TICKET,
            expires_at: TO,
          } satisfies TerminalSession,
        }),
      });
      stub.install();
      const queryClient = createTestQueryClient({ gcTime: Infinity });
      const { result, unmount } = renderQueryHook(() => useCreateTerminalSession(), queryClient);

      await act(async () => {
        await result.current.mutateAsync({ hostId: HOST_ID, cols, rows });
      });

      const call = await firstCall(stub);
      expect(call.method).toBe('POST');
      expect(requestTarget(call)).toBe(`/api/v1/hosts/${HOST_ID}/terminal/sessions`);
      expect(call.body).toEqual(expected);

      unmount();
    },
  );

  /* ------------------------------------------------------------------------
   * The streamed mutation
   * ---------------------------------------------------------------------- */

  it('streams the image pull frames to onFrame in order and invalidates when the stream ends', async () => {
    const frames: readonly ImagePullFrame[] = [
      { type: 'progress', status: 'Pulling fs layer', progress: '10%' },
      { type: 'progress', status: 'Downloading', progress: '80%' },
      { type: 'done', digest: 'sha256:6f1c2b9a4e7d8c0f3b5a6172de04c8a9f7e2d1b0c3a465879a0b1c2d3e4f5a6b' },
    ];
    const stub = createFetchStub({ '*': () => ({ ndjson: frames }) });
    stub.install();
    const queryClient = createTestQueryClient({ gcTime: Infinity });
    seedKeys(queryClient, HOST_TARGETS);
    const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries');
    const received: ImagePullFrame[] = [];
    const { result, unmount } = renderQueryHook(() => usePullImage(), queryClient);

    await act(async () => {
      await result.current.mutateAsync({
        hostId: HOST_ID,
        reference: 'nginx:1.27',
        onFrame: (frame) => {
          received.push(frame);
        },
      });
    });

    const call = await firstCall(stub);
    expect(call.method).toBe('POST');
    expect(requestTarget(call)).toBe(`/api/v1/hosts/${HOST_ID}/images/pull`);
    expect(call.body).toEqual({ reference: 'nginx:1.27' });

    // Every frame reached onFrame, in the order the server wrote them, and the
    // mutation resolved only once the stream had ended.
    expect(received).toEqual(frames);

    expect(invalidateSpy.mock.calls.map(([filters]) => filters?.queryKey)).toEqual(HOST_TARGETS);
    for (const key of HOST_TARGETS) {
      expect(queryClient.getQueryState(key)?.isInvalidated).toBe(true);
      expect(queryClient.getQueryData(key)).toEqual(SEEDED);
    }

    unmount();
  });

  it('invalidates nothing when the image pull is refused', async () => {
    const stub = createFetchStub({ '*': () => ERROR_ENVELOPE });
    stub.install();
    const queryClient = createTestQueryClient({ gcTime: Infinity });
    seedKeys(queryClient, HOST_TARGETS);
    const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries');
    const received: ImagePullFrame[] = [];
    const { result, unmount } = renderQueryHook(() => usePullImage(), queryClient);

    await act(async () => {
      await expect(
        result.current.mutateAsync({
          hostId: HOST_ID,
          reference: 'nginx:1.27',
          onFrame: (frame) => {
            received.push(frame);
          },
        }),
      ).rejects.toBeInstanceOf(ApiRequestError);
    });

    expect(received).toEqual([]);
    expect(invalidateSpy).not.toHaveBeenCalled();
    for (const key of HOST_TARGETS) {
      expect(queryClient.getQueryState(key)?.isInvalidated).toBe(false);
    }

    unmount();
  });

  /* ------------------------------------------------------------------------
   * The container list root covers both `all` variants
   *
   * The container list key is ['host', hostId, 'containers', all], so a
   * mutation that invalidated the all=true leaf alone would refresh the
   * default screen and leave a caller passing all: false stale. Both container
   * mutations invalidate the root prefix, which reaches either variant.
   * ---------------------------------------------------------------------- */

  const CONTAINER_LIST_CASES: ReadonlyArray<{
    name: string;
    response: StubResponse;
    start: (queryClient: QueryClient) => { promise: Promise<unknown>; unmount: () => void };
  }> = [
    {
      name: 'useContainerAction',
      response: { body: { container: CONTAINER, audit_id: 42 } },
      start: (queryClient) => {
        const { result, unmount } = renderQueryHook(() => useContainerAction(), queryClient);
        return {
          promise: result.current.mutateAsync({
            hostId: HOST_ID,
            containerId: 'c1',
            action: 'restart',
          }),
          unmount,
        };
      },
    },
    {
      name: 'usePullImage',
      response: {
        ndjson: [
          {
            type: 'done',
            digest: 'sha256:6f1c2b9a4e7d8c0f3b5a6172de04c8a9f7e2d1b0c3a465879a0b1c2d3e4f5a6b',
          },
        ],
      },
      start: (queryClient) => {
        const { result, unmount } = renderQueryHook(() => usePullImage(), queryClient);
        return {
          promise: result.current.mutateAsync({
            hostId: HOST_ID,
            reference: 'nginx:1.27',
            onFrame: () => undefined,
          }),
          unmount,
        };
      },
    },
  ];

  it.each(CONTAINER_LIST_CASES)(
    '$name invalidates the container list root, reaching the all=false entry too',
    async (spec) => {
      const stub = createFetchStub({ '*': () => spec.response });
      stub.install();
      const queryClient = createTestQueryClient({ gcTime: Infinity });
      const everyContainer = queryKeys.hostContainers(HOST_ID, true);
      const runningOnly = queryKeys.hostContainers(HOST_ID, false);
      queryClient.setQueryData(everyContainer, SEEDED);
      queryClient.setQueryData(runningOnly, SEEDED);
      const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries');

      const { promise, unmount } = spec.start(queryClient);
      await act(async () => {
        await promise;
      });

      // The invalidation names the containers root prefix, never one `all` leaf.
      expect(invalidateSpy.mock.calls.map(([filters]) => filters?.queryKey)).toEqual([
        queryKeys.hostContainersRoot(HOST_ID),
        queryKeys.host(HOST_ID),
      ]);
      // Both variants a screen can hold are marked stale by that prefix.
      expect(queryClient.getQueryState(everyContainer)?.isInvalidated).toBe(true);
      expect(queryClient.getQueryState(runningOnly)?.isInvalidated).toBe(true);

      unmount();
    },
  );

  /* ------------------------------------------------------------------------
   * The created deployment target and the deleted host
   * ---------------------------------------------------------------------- */

  it('returns the created target under target and leaves the cached list to the refetch', async () => {
    const stub = createFetchStub({
      '*': () => ({ status: 201, body: { target: DEPLOYMENT_TARGET } }),
    });
    stub.install();
    const queryClient = createTestQueryClient({ gcTime: Infinity });
    const listKey = queryKeys.hostDeploymentTargets(HOST_ID);
    const existing: DeploymentTarget[] = [DEPLOYMENT_TARGET];
    queryClient.setQueryData(listKey, existing);
    const { result, unmount } = renderQueryHook(() => useCreateDeploymentTarget(), queryClient);

    let created: DeploymentTargetResponse | undefined;
    await act(async () => {
      created = await result.current.mutateAsync({
        hostId: HOST_ID,
        body: DEPLOYMENT_TARGET_CREATE,
      });
    });

    const call = await firstCall(stub);
    expect(call.method).toBe('POST');
    expect(requestTarget(call)).toBe(`/api/v1/hosts/${HOST_ID}/deployment-targets`);
    // The camelCase variables are not sent verbatim: the wire carries the
    // snake_case target fields under no `hostId`/`body` wrapper.
    expect(call.body).toEqual(DEPLOYMENT_TARGET_CREATE);
    expect(call.body).not.toHaveProperty('hostId');
    expect(call.body).not.toHaveProperty('body');

    // The caller gets the plan 0.7.3 `{target}` wrapper; the cached list is
    // invalidated for a refetch, never edited by hand (AAP 0.14.1).
    expect(created).toEqual({ target: DEPLOYMENT_TARGET });
    expect(queryClient.getQueryState(listKey)?.isInvalidated).toBe(true);
    expect(queryClient.getQueryData(listKey)).toEqual(existing);

    unmount();
  });

  it("removes the deleted host's cached subtree and invalidates the fleet list", async () => {
    const stub = createFetchStub({ '*': () => ({ status: 204 }) });
    stub.install();
    const queryClient = createTestQueryClient({ gcTime: Infinity });
    const hostKey = queryKeys.host(HOST_ID);
    const childKeys = [
      queryKeys.hostDeploymentTargets(HOST_ID),
      queryKeys.hostLogSources(HOST_ID),
      queryKeys.hostMetrics(HOST_ID, 'cpu', '1h'),
    ];
    queryClient.setQueryData(hostKey, SEEDED);
    for (const key of childKeys) {
      queryClient.setQueryData(key, SEEDED);
    }
    // Another host and the fleet list must survive the removal.
    const otherHostKey = queryKeys.host('h2');
    queryClient.setQueryData(otherHostKey, SEEDED);
    const fleetKey = queryKeys.hosts();
    queryClient.setQueryData(fleetKey, SEEDED);
    const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries');
    const removeSpy = vi.spyOn(queryClient, 'removeQueries');
    const { result, unmount } = renderQueryHook(() => useDeleteHost(), queryClient);

    await act(async () => {
      await result.current.mutateAsync({ hostId: HOST_ID });
    });

    const call = await firstCall(stub);
    expect(call.method).toBe('DELETE');
    expect(requestTarget(call)).toBe(`/api/v1/hosts/${HOST_ID}`);
    expect(call.body).toBeNull();

    // The whole ['host', id] subtree — the detail row and every child key — is
    // dropped, because refetching a deleted host could only answer 404.
    expect(removeSpy).toHaveBeenCalledWith({ queryKey: hostKey });
    expect(queryClient.getQueryCache().find({ queryKey: hostKey })).toBeUndefined();
    for (const key of childKeys) {
      expect(queryClient.getQueryCache().find({ queryKey: key })).toBeUndefined();
    }
    expect(queryClient.getQueryData(hostKey)).toBeUndefined();

    // The fleet list is invalidated (not removed) so every filtered screen
    // refetches without the row, and no other host's subtree is touched.
    expect(invalidateSpy.mock.calls.map(([filters]) => filters?.queryKey)).toEqual([['hosts']]);
    expect(queryClient.getQueryState(fleetKey)?.isInvalidated).toBe(true);
    expect(queryClient.getQueryData(fleetKey)).toEqual(SEEDED);
    expect(queryClient.getQueryData(otherHostKey)).toEqual(SEEDED);

    unmount();
  });

  /* ------------------------------------------------------------------------
   * One-time credentials and the cache
   * ---------------------------------------------------------------------- */

  /** The case named `name`, carrying the one-time credential its response returns. */
  function secretCase(name: string, secret: string): MutationCase & { secret: string } {
    const spec = MUTATION_CASES.find((candidate) => candidate.name === name);
    if (spec === undefined) {
      throw new Error(`no mutation case named ${name}`);
    }
    return { ...spec, secret };
  }

  const SECRET_CARRYING_CASES: ReadonlyArray<MutationCase & { secret: string }> = [
    secretCase('useCreateHost', AGENT_TOKEN),
    secretCase('useRotateHostToken', AGENT_TOKEN),
    secretCase('useCreateTerminalSession', TERMINAL_TICKET),
  ];

  it.each(SECRET_CARRYING_CASES)(
    '$name returns its one-time credential to the caller and never to the query cache',
    async (spec) => {
      const stub = createFetchStub({ '*': () => spec.response });
      stub.install();
      const queryClient = createTestQueryClient({ gcTime: Infinity });
      seedKeys(queryClient, spec.invalidated);
      const { promise, unmount } = spec.start(queryClient);

      let data: unknown;
      await act(async () => {
        data = await promise;
      });

      // The caller has it — so the assertion below is not vacuous — and no
      // cache entry does (AAP N7, 0.4.2, 0.4.7).
      expect(JSON.stringify(data)).toContain(spec.secret);
      expect(queryCacheText(queryClient)).not.toContain(spec.secret);

      unmount();
    },
  );

  /* ------------------------------------------------------------------------
   * The awaited invalidation
   * ---------------------------------------------------------------------- */

  it('resolves mutateAsync only after the refetch its invalidation triggered settles', async () => {
    const gate = deferred();
    let hostReads = 0;
    const stub = createFetchStub({
      'GET /api/v1/hosts': async () => {
        hostReads += 1;
        if (hostReads > 1) {
          await gate.promise;
        }
        return { body: [HOST_SUMMARY] };
      },
      'POST /api/v1/hosts': () => ({
        body: { host: HOST_SUMMARY, agent_token: AGENT_TOKEN } satisfies HostCreated,
      }),
    });
    stub.install();
    const queryClient = createTestQueryClient();
    const wrapper = providerFor(queryClient);

    // An active fleet list is what the invalidation refetches.
    const fleet = renderHook(() => useHosts(), { wrapper });
    await waitFor(() => {
      expect(hostReads).toBe(1);
    });

    const create = renderHook(() => useCreateHost(), { wrapper });
    let settled = false;
    const pending = create.result.current.mutateAsync({ name: 'web-2', labels: {} }).then(() => {
      settled = true;
    });

    // The refetch the invalidation started is in flight and held open here.
    await waitFor(() => {
      expect(hostReads).toBe(2);
    });
    expect(settled).toBe(false);

    gate.resolve();
    await act(async () => {
      await pending;
    });

    expect(settled).toBe(true);
    expect(hostReads).toBe(2);

    fleet.unmount();
    create.unmount();
  });

  /* ------------------------------------------------------------------------
   * The write's own success before the invalidated refetch
   *
   * A caller that must act on the write itself — the reveal handing over a
   * rotated token, the panel dropping a deleted host's selection — cannot wait
   * for the fleet list the write invalidated. TanStack Query awaits a
   * hook-level `onSuccess` before dispatching success to the per-call
   * `mutate(vars, { onSuccess })` callbacks, so these three hooks start the
   * invalidation without returning its promise.
   * ---------------------------------------------------------------------- */

  const HOST_WRITE_CASES: ReadonlyArray<{
    name: string;
    method: StubMethod;
    target: string;
    response: StubResponse;
    start: (queryClient: QueryClient) => {
      mutate: (onSuccess: () => void) => void;
      unmount: () => void;
    };
  }> = [
    {
      name: 'useUpdateHost',
      method: 'PATCH',
      target: `/api/v1/hosts/${HOST_ID}`,
      response: { body: { host: HOST_SUMMARY } satisfies HostResponse },
      start: (queryClient) => {
        const { result, unmount } = renderQueryHook(() => useUpdateHost(), queryClient);
        return {
          mutate: (onSuccess) => {
            result.current.mutate({ hostId: HOST_ID, patch: HOST_UPDATE }, { onSuccess });
          },
          unmount,
        };
      },
    },
    {
      name: 'useRotateHostToken',
      method: 'POST',
      target: `/api/v1/hosts/${HOST_ID}/token`,
      response: { body: { agent_token: AGENT_TOKEN } satisfies AgentTokenResponse },
      start: (queryClient) => {
        const { result, unmount } = renderQueryHook(() => useRotateHostToken(), queryClient);
        return {
          mutate: (onSuccess) => {
            result.current.mutate({ hostId: HOST_ID }, { onSuccess });
          },
          unmount,
        };
      },
    },
    {
      name: 'useDeleteHost',
      method: 'DELETE',
      target: `/api/v1/hosts/${HOST_ID}`,
      response: { status: 204 },
      start: (queryClient) => {
        const { result, unmount } = renderQueryHook(() => useDeleteHost(), queryClient);
        return {
          mutate: (onSuccess) => {
            result.current.mutate({ hostId: HOST_ID }, { onSuccess });
          },
          unmount,
        };
      },
    },
  ];

  it.each(HOST_WRITE_CASES)(
    '$name runs the per-call onSuccess while the invalidated fleet refetch is held open',
    async (spec) => {
      const gate = deferred();
      let hostReads = 0;
      const stub = createFetchStub({
        'GET /api/v1/hosts': async () => {
          hostReads += 1;
          if (hostReads > 1) {
            await gate.promise;
          }
          return { body: [HOST_SUMMARY] };
        },
        [`${spec.method} ${spec.target}`]: () => spec.response,
      });
      stub.install();
      const queryClient = createTestQueryClient();
      const wrapper = providerFor(queryClient);
      const fleetKey = queryKeys.hosts();

      // An active fleet list is the observer whose refetch the invalidation
      // starts.
      const fleet = renderHook(() => useHosts(), { wrapper });
      await waitFor(() => {
        expect(hostReads).toBe(1);
      });

      const { mutate, unmount } = spec.start(queryClient);
      const onSuccess = vi.fn();
      mutate(onSuccess);

      // The refetch the invalidation started is in flight and held open here.
      await waitFor(() => {
        expect(hostReads).toBe(2);
      });
      expect(queryClient.getQueryState(fleetKey)?.isInvalidated).toBe(true);
      // The caller's own success callback has already run: it does not wait for
      // that refetch to settle.
      await waitFor(() => {
        expect(onSuccess).toHaveBeenCalledTimes(1);
      });

      gate.resolve();
      await waitFor(() => {
        expect(queryClient.getQueryState(fleetKey)?.isInvalidated).toBe(false);
      });
      expect(hostReads).toBe(2);

      fleet.unmount();
      unmount();
    },
  );
});
