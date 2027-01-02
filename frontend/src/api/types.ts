/**
 * Fleetview dashboard wire contract.
 *
 * Every declaration here mirrors the FastAPI control plane's request and
 * response models one for one (plan 0.7.3, plan 0.14.1): field names are the
 * server's snake_case names verbatim, timestamps are ISO-8601 strings, and
 * every closed value set is a string-literal union so a new backend value
 * becomes a compile error instead of a silent fallthrough.
 *
 * Rules this file keeps:
 * - Declarations only: no runtime values, no functions, no imports.
 * - No secret-bearing field except the one-time agent tokens on `HostCreated`
 *   and `AgentTokenResponse` (plan 0.4.7).
 * - Integer row ids serialise as JSON numbers (plan 0.7.2): every BIGINT
 *   identity primary key and every foreign key referencing one is a `number`
 *   here, while a ULID id, a container id and a client-generated request id
 *   stay a `string`.
 * - Sections follow the endpoint table in plan 0.7.3.
 */

/* ============================================================================
 * Errors
 * ========================================================================== */

/**
 * Inner body of the uniform API error envelope, `{"error": {...}}`, from
 * `backend/app/schemas/common.py`. `client.ts` unwraps the envelope and
 * re-throws this object, so callers read `code`, `message` and `details`.
 * `details` is always present as an object on the wire — the backend's
 * `ErrorDetail` defaults it to `{}` and the envelope never sends it as null
 * (plan 0.7.3) — so the type carries no null.
 */
export interface ApiErrorBody {
  code: string;
  message: string;
  details: Record<string, unknown>;
}

/** Outer wire shape of every non-2xx response: `{"error": ApiErrorBody}`. */
export interface ApiErrorEnvelope {
  error: ApiErrorBody;
}

/* ============================================================================
 * Identity and authentication
 * ========================================================================== */

/** Dashboard role, enforced per route (plan 0.7.3): host and rule admin is admin-only. */
export type Role = 'admin' | 'operator' | 'viewer';

/** Identity returned by `GET /api/v1/auth/me`. */
export interface AuthUser {
  id: number;
  email: string;
  role: Role;
}

/** Body of `POST /api/v1/auth/login` (rate limited to 5/min per IP). */
export interface LoginRequest {
  email: string;
  password: string;
}

/**
 * Body of both `POST /api/v1/auth/login` and `POST /api/v1/auth/refresh`
 * (the backend's `TokenResponse`). The refresh token travels in an HttpOnly
 * cookie the SPA never sees, so it is deliberately absent here.
 */
export interface LoginResponse {
  access_token: string;
  expires_in: number;
}

/** A dashboard user as listed by `GET /api/v1/users` (admin only). */
export interface User {
  id: number;
  email: string;
  role: Role;
  is_active: boolean;
  created_at: string;
  last_login_at: string | null;
}

/** Body of `POST /api/v1/users`. */
export interface UserCreateRequest {
  email: string;
  role: Role;
  password: string;
}

/** Partial body of `PATCH /api/v1/users/{id}`; omitted fields stay unchanged. */
export interface UserUpdateRequest {
  role?: Role;
  is_active?: boolean;
  password?: string;
}

/* ============================================================================
 * Tickets and the dashboard stream
 * ========================================================================== */

/** WebSocket surface a single-use ticket authorises (`POST /api/v1/stream/tickets`). */
export type TicketResource = 'stream' | 'logs' | 'containers';

/**
 * Resource-scoping parameters of a ticket request: `logs` requires `host_id`
 * and `source_id`, `containers` requires `host_id` and `container_id`
 * (plan 0.7.3).
 */
export interface TicketParams {
  host_id?: string;
  source_id?: number;
  container_id?: string;
}

/**
 * Response of `POST /api/v1/stream/tickets`: a single-use, 60-second ticket
 * presented as `?ticket=` on the socket handshake (plan 0.4.5).
 */
export interface StreamTicket {
  ticket: string;
  expires_at: string;
}

/** Every envelope `type` pushed on `/api/v1/stream` (plan 0.4.5). */
export type StreamEnvelopeType =
  | 'host.status'
  | 'host.metric_summary'
  | 'alert.state'
  | 'alert.event'
  | 'service.health'
  | 'deployment.status'
  | 'action.result'
  | 'stream.lagged';

/**
 * Fields common to every `/api/v1/stream` envelope: `v` is the envelope
 * version (1) and `seq` is per-connection and monotonic.
 *
 * `topic` is the literal `fleet`, the literal `alerts`, `host:<host_id>` or
 * `deploy:<deployment_id>` (plan 0.4.5). It stays `string` so an unknown topic
 * cannot crash a switch; a connection may subscribe to at most 50 topics.
 */
export interface StreamEnvelopeBase {
  v: 1;
  topic: string;
  ts: string;
  seq: number;
}

/**
 * `host.status` payload: a host's liveness or lifecycle state changed. The
 * envelope carries `host_id`, the host's new `status` and `since` — the
 * instant the new state began — and nothing else: no `name`, no metric, no
 * `last_report_at` (plan 0.4.5).
 */
export interface HostStatusPayload {
  host_id: string;
  status: HostStatus;
  since: string;
}

/**
 * `host.metric_summary` payload: the four families' headline values for one
 * host. `disk_percent` is the fullest filesystem's `used_percent`, and the
 * backend publishes `max(..., default=None)` — a JSON `null` — for a report
 * whose host carried no filesystem, matching `HostLatestMetrics`. `cpu_percent`
 * is `null` for a report whose cycle carried no CPU measurement — an agent start
 * or restart, a backwards counter, an unreadable `/proc/stat` — because the
 * agent omits the family rather than publishing a zero idle share that would
 * read as 100% busy. The remaining four members are never `null`.
 */
export interface HostMetricSummaryPayload {
  host_id: string;
  cpu_percent: number | null;
  mem_percent: number;
  disk_percent: number | null;
  net_recv_bps: number;
  net_sent_bps: number;
}

/** `alert.state` payload: an alert instance changed state. */
export interface AlertStatePayload {
  instance_id: number;
  host_id: string;
  rule_id: number;
  state: AlertState;
  severity: AlertSeverity;
}

/** `alert.event` payload: one transition was appended to the incident timeline. */
export interface AlertEventPayload {
  instance_id: number;
  host_id: string;
  event_type: string;
  at: string;
}

/**
 * `service.health` payload: a discovered service's health changed. The envelope
 * carries the service's `service_id`, the catalogue `signature` it was matched
 * to, the new `status` and the probe `latency_ms` (`null` on the paths that
 * probe no latency) — and nothing else: no `host_id` and no timestamp, because
 * the changed host is the envelope topic `host:<host_id>` and the instant is
 * the envelope's `ts` (plan 0.4.5).
 */
export interface ServiceHealthPayload {
  service_id: number;
  signature: string;
  status: ServiceStatus;
  latency_ms: number | null;
}

/**
 * `deployment.status` payload: a deployment or rollback changed status. The
 * envelope carries the `deployment_id`, the `host_id`, the new `status` and
 * `to_sha`, which the producer always publishes and sends as `null` when no
 * commit was resolved, so a consumer reads `null` rather than `undefined`. The
 * member is declared optional because it is the same optional member the
 * `status` frame of `WS /api/v1/deployments/{id}/stream` declares for that
 * event (`DeploymentStreamFrame`, plan 0.7.3), and an envelope that omits it
 * still has to validate.
 *
 * `rollback_of` is the `deployments.id` a rollback reverses. The rollback-start
 * envelope alone carries it, where it is always an integer and never `null`;
 * the deploy-start and status-transition envelopes omit the member entirely,
 * which is why it is optional.
 */
export interface DeploymentStatusPayload {
  deployment_id: number;
  host_id: string;
  status: DeploymentStatus;
  to_sha?: string | null;
  rollback_of?: number;
}

/** `action.result` payload: an operator action against a host finished. */
export interface ActionResultPayload {
  host_id: string;
  action: string;
  audit_id: number | null;
  result: ActionResult;
}

/**
 * `stream.lagged` payload: this subscriber's bounded queue overflowed and
 * `dropped` envelopes were discarded, so the client must refetch what the
 * listed `topics` cover (plan 0.4.5).
 */
export interface StreamLaggedPayload {
  dropped: number;
  topics: string[];
}

/**
 * Discriminated union of every `/api/v1/stream` envelope, keyed on `type`;
 * `hooks/useStream.ts` switches on it and invalidates query keys by topic.
 */
export type StreamEnvelope =
  | (StreamEnvelopeBase & { type: 'host.status'; data: HostStatusPayload })
  | (StreamEnvelopeBase & { type: 'host.metric_summary'; data: HostMetricSummaryPayload })
  | (StreamEnvelopeBase & { type: 'alert.state'; data: AlertStatePayload })
  | (StreamEnvelopeBase & { type: 'alert.event'; data: AlertEventPayload })
  | (StreamEnvelopeBase & { type: 'service.health'; data: ServiceHealthPayload })
  | (StreamEnvelopeBase & { type: 'deployment.status'; data: DeploymentStatusPayload })
  | (StreamEnvelopeBase & { type: 'action.result'; data: ActionResultPayload })
  | (StreamEnvelopeBase & { type: 'stream.lagged'; data: StreamLaggedPayload });

/** Client-to-server message on `/api/v1/stream`: topic subscription or keepalive ping. */
export type StreamClientMessage =
  | { action: 'subscribe' | 'unsubscribe'; topics: string[] }
  | { action: 'ping' };

/* ============================================================================
 * Hosts and host-scoped configuration
 * ========================================================================== */

/**
 * Lifecycle and liveness state of a host (`hosts.status`). `degraded` is a host
 * state only: it never reaches SLA arithmetic (see `UptimeStatus`).
 */
export type HostStatus =
  | 'pending'
  | 'up'
  | 'degraded'
  | 'down'
  | 'auth_failed'
  | 'disabled';

/** Free-form host labels, stored one row per key in `host_labels`. */
export type HostLabels = Record<string, string>;

/**
 * One row of `GET /api/v1/hosts`. `last_report_at` is the backend receipt
 * time; `clock_offset_ms` is the host's reported clock offset (>60000 drives
 * the `clock_skew` warning at read time, plan 0.4.2) and stays nullable
 * rather than defaulted. `token_last_four`, `token_created_at` and
 * `token_revoked_at` are the additive host-token metadata the Settings token
 * panel shows (plan 0.7.5): the stored last four characters and the two
 * timestamps only, never a digest or a plaintext token, and `null` when the
 * host has no token row.
 */
export interface HostSummary {
  id: string;
  name: string;
  status: HostStatus;
  last_report_at: string | null;
  report_interval_seconds: number;
  clock_offset_ms: number | null;
  agent_version: string | null;
  token_last_four: string | null;
  token_created_at: string | null;
  token_revoked_at: string | null;
  open_alerts: number;
  labels: HostLabels;
}

/** Counts shown beside a host's detail header (`GET /api/v1/hosts/{id}`). */
export interface HostCounts {
  open_alerts: number;
  services: number;
  deployments: number;
  log_sources: number;
}

/** Newest sample per metric family for one host, null before the first report. */
export interface HostLatestMetrics {
  collected_at: string | null;
  cpu_percent: number | null;
  mem_percent: number | null;
  disk_percent: number | null;
  net_recv_bps: number | null;
  net_sent_bps: number | null;
}

/**
 * Outcome of the host's last `config.sync` push: `applied` when the agent
 * admitted every pushed entry, `partial` when it admitted the push and refused
 * at least one entry, or `failed` when the push got no accepted answer.
 */
export type ConfigSyncState = 'applied' | 'partial' | 'failed';

/**
 * One pushed configuration entry the host's agent refused: `list` is one of
 * `log_sources`, `deployment_targets` or `service_checks`, `index` its position
 * in the pushed list, `id` the entry's own id as the push named it, and
 * `reason` the agent's refusal text.
 */
export interface ConfigSyncRejection {
  list: string;
  index: number | null;
  id: string;
  reason: string;
}

/**
 * The outcome of the host's last `config.sync` push as its agent answered it
 * (`GET /api/v1/hosts/{id}`, additive to plan 0.7.3's host detail). `null` on
 * the response before any push outcome was recorded in this backend process;
 * `error` carries the bounded failure line of a `failed` push.
 */
export interface ConfigSyncStatus {
  status: ConfigSyncState;
  at: string;
  rejected: ConfigSyncRejection[];
  error: string | null;
}

/** Response of `GET /api/v1/hosts/{id}`. */
export interface HostDetailResponse {
  host: HostSummary;
  counts: HostCounts;
  latest_metrics: HostLatestMetrics;
  /** The last `config.sync` outcome the agent answered; null before any push. */
  config_sync?: ConfigSyncStatus | null;
}

/**
 * The newest samples and the CPU trend `GET /api/v1/hosts/summary` reports for
 * one host. `cpu_percent` is the newest raw `100 - usage_idle` over the last ten
 * minutes (the derivation `HostLatestMetrics` applies), `mem_percent` the newest
 * `used_percent`, `disk_percent` the fullest filesystem's newest
 * `used_percent`, and `collected_at` the newest of those sample times.
 * `cpu_trend` is the whole-host CPU utilisation `100 - usage_idle` over the
 * window the request asked for, ordered by time. A host with no sample carries
 * nulls and an empty trend rather than zeros.
 */
export interface HostSummaryMetrics {
  collected_at: string | null;
  cpu_percent: number | null;
  mem_percent: number | null;
  disk_percent: number | null;
  cpu_trend: SeriesPoint[];
}

/** One row of `GET /api/v1/hosts/summary`: the host and the metric summary beside it. */
export interface HostSummaryRow {
  host: HostSummary;
  metrics: HostSummaryMetrics;
}

/**
 * Response of `GET /api/v1/hosts/summary`. `hosts` are the rows the label and
 * status filters matched, in the fleet list's order; `total` is the size of the
 * fleet before those filters, so a screen states both numbers from one response.
 */
export interface HostSummaryList {
  total: number;
  hosts: HostSummaryRow[];
}

/**
 * Response of `POST /api/v1/hosts`. `agent_token` is returned exactly once and
 * is never re-readable (plan 0.4.2), so the Settings screen shows it once and
 * keeps it out of the query cache.
 */
export interface HostCreated {
  host: HostSummary;
  agent_token: string;
}

/** Body of `POST /api/v1/hosts`; `name` is 1-64 chars of `[a-z0-9-]`. */
export interface HostCreateRequest {
  name: string;
  labels: HostLabels;
}

/** Partial body of `PATCH /api/v1/hosts/{id}`. */
export interface HostUpdateRequest {
  name?: string;
  labels?: HostLabels;
  disabled?: boolean;
}

/**
 * Response of `POST /api/v1/hosts/{id}/token`: the rotated agent token is
 * returned once, and the backend keeps only its argon2id hash (plan 0.4.2).
 */
export interface AgentTokenResponse {
  agent_token: string;
}

/** A configured log source (`GET /api/v1/hosts/{id}/log-sources`). */
export interface LogSource {
  id: number;
  name: string;
  path: string;
  allowed_root: string;
  enabled: boolean;
  last_seen_size: number | null;
  /**
   * The agent's refusal text when the host's last `config.sync` push refused
   * this source, null when it refused nothing; it tells a refused source from
   * one that has simply not been read yet.
   */
  rejection_reason?: string | null;
}

/**
 * Body of `POST /api/v1/hosts/{id}/log-sources`. `path` is absolute and inside
 * `allowed_root`, which the agent re-checks before opening it.
 */
export interface LogSourceCreateRequest {
  name: string;
  path: string;
  allowed_root: string;
}

/**
 * Partial body of `PATCH /api/v1/hosts/{id}/log-sources/{sid}`: enable, disable
 * or repath a source (plan 0.7.3). The body is closed to these two members —
 * the backend rejects any other — so `name` and `allowed_root` exist only on
 * `LogSourceCreateRequest`; a repath is re-validated against the source's
 * stored `allowed_root` (plan 0.7.2).
 */
export interface LogSourceUpdateRequest {
  enabled?: boolean;
  path?: string;
}

/** Kind of administrator-defined health check (`service_checks.kind`). */
export type ServiceCheckKind = 'tcp' | 'http' | 'process';

/** One health check as listed by `GET /api/v1/hosts/{id}/service-checks`. */
export interface ServiceCheck {
  id: number;
  kind: ServiceCheckKind;
  target: string;
  port: number | null;
  path: string | null;
  interval_seconds: number;
}

/** Body of `POST /api/v1/hosts/{id}/service-checks`. */
export interface ServiceCheckCreateRequest {
  kind: ServiceCheckKind;
  target: string;
  port?: number | null;
  path?: string | null;
  interval_seconds: number;
}

/** Partial body of `PATCH /api/v1/hosts/{id}/service-checks/{cid}`. */
export interface ServiceCheckUpdateRequest {
  kind?: ServiceCheckKind;
  target?: string;
  port?: number | null;
  path?: string | null;
  interval_seconds?: number;
}

/* ============================================================================
 * Metrics
 * ========================================================================== */

/** The four metric families reported every 30 seconds (plan 0.4.2). */
export type MetricFamily = 'cpu' | 'mem' | 'disk' | 'net';

/** Bucket a chart read was served from; chosen server-side (plan 0.4.4). */
export type MetricResolution = 'raw' | '5m' | '1h';

/**
 * A metric sample: `[timestamp, value]`. The first element is the host's
 * `collected_at` as an ISO-8601 UTC string (the backend's `UtcDatetime`); the
 * second is the family's value in its own unit (percent, bytes or bytes/s).
 */
export type SeriesPoint = [string, number];

/**
 * One time series of `GET /api/v1/hosts/{id}/metrics`. `field` is the InfluxDB
 * field name of the series' samples (for example `usage_idle` of cpu or
 * `used_percent` of mem), additive to the plan's `{tag, points}` shape
 * (plan 0.7.3): records are grouped per field, so a cpu read answers one series
 * per field under the single `cpu=cpu-total` tag, and `field` is what tells
 * them apart. `tag` echoes only the family's tag columns (plan 0.4.2):
 * `{"cpu": "cpu-total"}` for cpu, `device`/`path`/`fstype` per filesystem for
 * disk, `interface` per interface for net, and `{}` for mem, the whole-host
 * series. `host_id` is absent because the read is already scoped to one host.
 */
export interface MetricSeries {
  field: string;
  tag: Record<string, string>;
  points: SeriesPoint[];
}

/**
 * Response of `GET /api/v1/hosts/{id}/metrics`. `resolution` is chosen
 * server-side and echoed back — ≤6h reads `raw`, ≤30d reads `5m`, longer reads
 * `1h` (plan 0.4.4) — and neither this type nor its query carries a `step` or
 * `bucket` parameter.
 */
export interface MetricResponse {
  resolution: MetricResolution;
  series: MetricSeries[];
}

/** Query parameters of `GET /api/v1/hosts/{id}/metrics`. */
export interface MetricQueryParams {
  family: MetricFamily;
  from: string;
  to: string;
}

/* ============================================================================
 * Containers
 * ========================================================================== */

/**
 * One published or exposed port of a container. `type` is a plain string on
 * purpose — the backend types it as `str` so the daemon's protocol set (today
 * `tcp`, `udp` and `sctp`) can grow without failing the whole read, and an
 * unknown protocol renders as text.
 */
export interface ContainerPort {
  private_port: number;
  public_port: number | null;
  type: string;
  ip: string | null;
}

/**
 * One container of `GET /api/v1/hosts/{id}/containers`. `state` is a plain
 * string on purpose — the backend types it as `str` so an unknown daemon state
 * cannot break a read, and the UI renders an unknown state as neutral. The
 * image digest arrives inside `image` as `repo:tag@sha256:...`.
 */
export interface Container {
  id: string;
  name: string;
  image: string;
  state: string;
  status: string;
  ports: ContainerPort[];
  labels: Record<string, string>;
}

/** The three allowlisted container lifecycle verbs (plan 0.4.3). */
export type ContainerAction = 'start' | 'stop' | 'restart';

/**
 * Response of `POST /api/v1/hosts/{id}/containers/{cid}/actions`. `audit_id`
 * is the `host_actions` row that records who acted on which container and how
 * long the action took (plan 0.4.3).
 */
export interface ContainerActionResponse {
  container: Container;
  audit_id: number;
}

/**
 * One frame of the progress stream `POST /api/v1/hosts/{id}/images/pull`
 * answers with (plan 0.7.3), transcribed from the control plane's own frame
 * model `backend/app/schemas/containers.py::ImagePullFrame`. `type` is the
 * discriminant and admits no value beyond `progress`, `done` and `error`.
 *
 * A `progress` frame carries the daemon's layer `id`, its phase `status` and
 * the daemon's own `progress` text for the layer being pulled. Exactly one
 * terminal `done` frame ends a completed pull and carries the resolved `digest`
 * (`sha256:...`), or `null` when none was reported (plan 0.10.2 row 3). Exactly
 * one terminal `error` frame ends a failed pull and carries the daemon's own
 * message in `error` (plan 0.3.3). There is no other terminal frame.
 *
 * Every member but `type` defaults to `None` on the model, so each may arrive
 * omitted from the frame or present as `null`.
 */
export type ImagePullFrame = {
  type: 'progress' | 'done' | 'error';
  id?: string | null;
  status?: string | null;
  progress?: string | null;
  digest?: string | null;
  error?: string | null;
};

/**
 * Frame of `WS /api/v1/hosts/{id}/containers/{cid}/logs` (plan 0.7.3).
 *
 * A `log` frame carries one line of the container's output as the daemon
 * emitted it, never interpreted. `line` is `null` when the frame carries only
 * the coalesced notice: the control plane's `ContainerLogFrame` defaults `line`
 * to `None` and its relay serialises frames with `exclude_none`, so a frame
 * with no line omits or nulls it.
 *
 * `dropped` is the number of log frames discarded when the host stream's
 * bounded queue overflowed — the excess is coalesced under an "N lines dropped"
 * notice rather than queued (plan 0.4.5) — and is absent or `null` when nothing
 * was dropped, mirroring `LogTailFrame.dropped` in `backend/app/schemas/logs.py`.
 * It is additive to the frame shape plan 0.7.3 prints (`{type:"log", line}`).
 * It counts only the lines the server coalesced: the lines the drawer's own
 * buffer trim discards are tallied separately and the one notice renders the
 * sum of the two.
 *
 * An `end` frame carries the `reason` the container stopped or the server
 * closed the stream. There is no other frame.
 */
export type ContainerLogFrame =
  | { type: 'log'; line: string | null; dropped?: number | null }
  | { type: 'end'; reason: string };

/* ============================================================================
 * Logs
 * ========================================================================== */

/**
 * Log level parsed by the backend's format heuristics; an unrecognised format
 * falls back to `info`.
 */
export type LogLevel = 'debug' | 'info' | 'warn' | 'error';

/**
 * One stored log line from `GET /api/v1/logs`. `id` is the bigint identity
 * column serialised as a JSON number; `source` is the source name (not id);
 * `message` is capped at 64 KiB by the backend.
 */
export interface LogEntry {
  id: number;
  ts: string;
  host_id: string;
  source: string;
  level: LogLevel;
  message: string;
}

/** Query parameters of `GET /api/v1/logs`. */
export interface LogSearchParams {
  host_id?: string;
  source_id?: number;
  q?: string;
  level?: LogLevel;
  from?: string;
  to?: string;
  limit?: number;
  cursor?: string | null;
}

/**
 * Response of `GET /api/v1/logs`. `next_cursor` is opaque — the `(ts, id)` of
 * the last row (plan 0.7.2) — and must be passed back verbatim, never parsed
 * or reconstructed by the client.
 */
export interface LogSearchResponse {
  items: LogEntry[];
  next_cursor: string | null;
}

/**
 * Frame of `WS /api/v1/logs/tail`. `dropped` is the "N lines dropped" notice
 * for coalesced frames; `end` with reason `source removed` ends the stream.
 */
export type LogTailFrame =
  | { type: 'log'; lines: LogEntry[]; dropped?: number }
  | { type: 'end'; reason: string };

/* ============================================================================
 * Alerts
 * ========================================================================== */

/**
 * Metric an operator rule evaluates, mirroring `backend/app/schemas/alerts.py`:
 * the four checks of plan 0.4.6 — `cpu.usage_total` (100 − usage_idle),
 * `disk.used_percent` per mount, `mem.used_percent` and `process.present`. No
 * request body can carry any other value.
 */
export type AlertMetric =
  | 'cpu.usage_total'
  | 'mem.used_percent'
  | 'disk.used_percent'
  | 'process.present';

/**
 * Metric a rule can hold as read back, mirroring the backend's
 * `AlertRuleMetric` (`backend/app/schemas/alerts.py`): the four operator
 * metrics plus `host.alive`, the liveness metric of the system-owned "Host
 * down" rule that opens the synthetic host-down alert (plan 0.4.6). That rule
 * is filtered out of `GET /alert-rules` by `alerting.list_rules` and no
 * request may create or edit it, so it appears only as the `rule` of a
 * host-down alert row in `GET /alerts`.
 */
export type AlertRuleMetric = AlertMetric | 'host.alive';

/** Comparison a rule applies between the observed value and its threshold. */
export type AlertComparison = 'gt' | 'lt' | 'absent';

/** Rule severity, driving badge tone and the fleet banner. */
export type AlertSeverity = 'warning' | 'critical';

/** Notification channels a rule can deliver to. */
export type AlertChannel = 'email' | 'slack';

/**
 * Alert instance state machine: `pending` while breaching under the rule's
 * breach count, then `firing`, `acknowledged` and `resolved`. A silence
 * (`silenced_until`) is an orthogonal overlay beside the state, not a state of
 * its own.
 */
export type AlertState = 'pending' | 'firing' | 'acknowledged' | 'resolved';

/**
 * Email recipients for a rule. Recipients only: no SMTP host, credential or
 * webhook URL can appear here (plan 0.4.7).
 *
 * This is the request shape of `POST`/`PATCH /api/v1/alert-rules` and the shape
 * an admin receives back: only the role that edits the list is given the
 * addresses.
 */
export interface ChannelConfig {
  recipients: string[];
}

/**
 * The channel configuration a caller below admin receives: the number of
 * recipients and no address. `channel_config.recipients` is personal data, and
 * the rules table renders only its count, so `GET /api/v1/alert-rules` and the
 * `rule` of each `GET /api/v1/alerts` row answer a viewer or an operator with
 * this shape in place of `ChannelConfig`.
 */
export interface ChannelConfigSummary {
  recipient_count: number;
}

/**
 * What a rule carries in `channel_config`: the recipient addresses to an admin,
 * their count to a caller below admin.
 */
export type AlertChannelConfig = ChannelConfig | ChannelConfigSummary;

/**
 * One alert rule (`GET /api/v1/alert-rules`). `target` is `''` for host-level
 * rules and the process name or systemd unit for `process.present` rules;
 * `channel_config` is nullable, holds recipients only, and is a recipient count
 * rather than the addresses when the caller is below admin.
 */
export interface AlertRule {
  id: number;
  name: string;
  metric: AlertMetric;
  comparison: AlertComparison;
  threshold: number | null;
  unit: string;
  target: string;
  consecutive_breaches: number;
  severity: AlertSeverity;
  channels: AlertChannel[];
  channel_config: AlertChannelConfig | null;
  repeat_interval_seconds: number;
  enabled: boolean;
}

/**
 * The rule `GET /api/v1/alerts` returns on an alert row: the same shape as
 * `AlertRule` except its metric also admits the system-owned `host.alive` of
 * the "Host down" rule (plan 0.4.6), which only ever travels as an alert row's
 * `rule` and never through the operator rule endpoints
 * (`backend/app/schemas/alerts.py`).
 */
export type AlertContextRule = Omit<AlertRule, 'metric'> & { metric: AlertRuleMetric };

/**
 * Per-host override of a rule (`PUT /api/v1/alert-rules/{id}/overrides/{host_id}`).
 * A null field means "inherit the rule value", which is a real choice (plan 0.7.2).
 */
export interface AlertRuleOverride {
  rule_id: number;
  host_id: string;
  threshold: number | null;
  consecutive_breaches: number | null;
  target: string | null;
  enabled: boolean | null;
}

/** One entry of `GET /api/v1/alert-rules`: the rule plus its per-host overrides. */
export interface AlertRuleWithOverrides {
  rule: AlertRule;
  overrides: AlertRuleOverride[];
}

/**
 * One alert instance (`GET /api/v1/alerts`). `silenced_until` is orthogonal to
 * `state`: a silenced instance stays visible and sends nothing (plan 0.4.6).
 *
 * `value` is the observed value the firing alert shows (plan 0.10.2 row 4) —
 * the sample that mattered, the breaching value while the alert is open. It is
 * not an `alert_instances` column: the control plane fills it from
 * `alert_rule_state.last_value`, and it is `null` when the instance was
 * resolved and that state row has since moved on to a later evaluation, because
 * a copied number would present a stale reading as this instance's own.
 *
 * `breach_count` is the count of consecutive breaching evaluations the
 * evaluator recorded for this instance while it is open (plan 0.4.6). It is not
 * an `alert_instances` column either: the control plane fills it from
 * `alert_rule_state.breach_count`, and it is `null` once the instance is
 * resolved — the recovery that closed it reset the count to 0 — or when no
 * state row exists, which is a count nobody recorded rather than a count of 0.
 * The response model always serialises the key, so the member is required here
 * and `null` is how the API says there is none.
 */
export interface AlertInstance {
  id: number;
  host_id: string;
  rule_id: number;
  target: string;
  state: AlertState;
  severity: AlertSeverity;
  started_at: string;
  acknowledged_at: string | null;
  acknowledged_by: number | null;
  resolved_at: string | null;
  silenced_until: string | null;
  silence_reason: string | null;
  value: number | null;
  breach_count: number | null;
}

/**
 * An alert instance with the rule and host it belongs to — the shape
 * `GET /api/v1/alerts` returns per row. `rule` is an `AlertContextRule`
 * because a host-down alert carries the system-owned "Host down" rule, whose
 * metric is `host.alive` (plan 0.4.6).
 */
export interface AlertWithContext {
  instance: AlertInstance;
  rule: AlertContextRule;
  host: HostSummary;
}

/**
 * Body of `POST /api/v1/alert-rules`. `target` is required when `comparison`
 * is `absent`, and `channel_config.recipients` is required when `channels`
 * contains `email` (plan 0.7.2).
 */
export interface AlertRuleCreateRequest {
  name: string;
  metric: AlertMetric;
  comparison: AlertComparison;
  threshold: number | null;
  unit: string;
  target?: string;
  consecutive_breaches: number;
  severity: AlertSeverity;
  channels: AlertChannel[];
  channel_config?: ChannelConfig | null;
  repeat_interval_seconds?: number;
  enabled?: boolean;
}

/** Partial body of `PATCH /api/v1/alert-rules/{id}`: the create shape, every field optional. */
export interface AlertRuleUpdateRequest {
  name?: string;
  metric?: AlertMetric;
  comparison?: AlertComparison;
  threshold?: number | null;
  unit?: string;
  target?: string;
  consecutive_breaches?: number;
  severity?: AlertSeverity;
  channels?: AlertChannel[];
  channel_config?: ChannelConfig | null;
  repeat_interval_seconds?: number;
  enabled?: boolean;
}

/** Body of `PUT /api/v1/alert-rules/{id}/overrides/{host_id}`; null clears an override field. */
export interface AlertRuleOverridePutRequest {
  threshold?: number | null;
  consecutive_breaches?: number | null;
  target?: string | null;
  enabled?: boolean | null;
}

/** Body of `POST /api/v1/alerts/{id}/ack`. */
export interface AlertAckRequest {
  note?: string;
}

/** Body of `POST /api/v1/alerts/{id}/resolve`. */
export interface AlertResolveRequest {
  note?: string;
}

/** Body of `POST /api/v1/alerts/{id}/silence`; `until` must be in the future. */
export interface AlertSilenceRequest {
  until: string;
  reason: string;
}

/* ============================================================================
 * Services
 * ========================================================================== */

/** Health status of a discovered service. */
export type ServiceStatus = 'ok' | 'degraded' | 'down' | 'unknown';

/**
 * A discovered service (`GET /api/v1/services`). `unit` is null on a host
 * without systemd — the simulated hosts (plan 0.10.1) — where discovery falls
 * back to process and listening-port signatures, so the UI renders `process`
 * instead of a unit name. `status` is `unknown` until the service's first
 * health check reports; `ports` comes from the agent's listening-socket
 * inventory on each report.
 */
export interface Service {
  id: number;
  signature: string;
  display_name: string;
  unit: string | null;
  /**
   * The process name discovery resolved for the service — the report's process
   * table first, else the listening-socket owner — or `null` when the host
   * named neither. Backend `ServiceRead.process`; the Services tab's Unit /
   * process cell renders it on a systemd-less host.
   */
  process: string | null;
  first_seen_at: string;
  last_seen_at: string;
  status: ServiceStatus;
  ports: number[];
}

/**
 * One row of `GET /api/v1/services`: the service, its current status and the
 * timestamp of its last health check. `last_check` is null for a service that
 * has never been probed.
 */
export interface ServiceWithStatus {
  service: Service;
  status: ServiceStatus;
  last_check: string | null;
}

/**
 * One health transition (`GET /api/v1/services/{id}/health`). A transition has
 * no id of its own: the list is a transition history rather than a per-probe
 * log.
 */
export interface ServiceHealthEvent {
  status: ServiceStatus;
  latency_ms: number | null;
  detail: string | null;
  created_at: string;
}

/** Response of `GET /api/v1/services/{id}/health`. */
export interface ServiceHealthResponse {
  events: ServiceHealthEvent[];
}

/**
 * One check an on-demand probe answered (the backend's `ServiceProbeResult`,
 * the result contract of the `probe.run` control-channel operation). `name`
 * is the check's name falling back to its id, so a result is never anonymous
 * in the dashboard; `status` is what the probe found; `latency_ms` is whole
 * milliseconds from the start of the attempt to its answer or its failure, 0
 * for a sub-millisecond attempt and null only where the agent sent none;
 * `detail` is the probe's short text, held to the same rule as a health
 * event's: it never carries a credential or a URL that embeds one, because the
 * dashboard renders it verbatim.
 */
export interface ServiceProbeResult {
  name: string;
  status: ServiceStatus;
  latency_ms: number | null;
  detail: string | null;
}

/**
 * Response of `POST /api/v1/hosts/{host_id}/probe` — the dashboard's on-demand
 * probe (plan 0.7.5 "Host detail → Services", plan 0.4.3 `probe.run`).
 *
 * A wrapper rather than a bare list: `host_id` names the host the agent
 * answered for, so a response can never be read against another host, and
 * `results` holds one entry per check the agent ran, keyed by the check's
 * `name` rather than by a `services.id`. No audit id rides along: a probe
 * writes no `host_actions` row (plan 0.4.3).
 */
export interface ProbeResponse {
  host_id: string;
  results: ServiceProbeResult[];
}

/** Query parameters of `GET /api/v1/services`. */
export interface ServiceQueryParams {
  host_id?: string;
  signature?: string;
}

/* ============================================================================
 * Topology
 * ========================================================================== */

/** Kind of node in the topology snapshot: a managed host or an external endpoint. */
export type TopologyNodeKind = 'host' | 'external';

/**
 * One node of `GET /api/v1/topology`. `status` is null for an external leaf,
 * which has no host status; `stale` marks a host that stopped reporting and
 * keeps its last known ports with a staleness marker rather than vanishing
 * from the graph (plan 0.10.2).
 */
export interface TopologyNode {
  id: string;
  kind: TopologyNodeKind;
  label: string;
  status: HostStatus | null;
  ports: number[];
  stale: boolean;
}

/** An established connection between two topology nodes. */
export interface TopologyLink {
  source: string;
  target: string;
  ports: number[];
  established_count: number;
}

/**
 * Response of `GET /api/v1/topology`; `stale` is true when the last refresh
 * failed and the previous in-memory snapshot is being served.
 */
export interface TopologySnapshot {
  nodes: TopologyNode[];
  links: TopologyLink[];
  generated_at: string;
  stale: boolean;
}

/* ============================================================================
 * Deployments
 * ========================================================================== */

/** How a deployment restarts its service on the host (plan 0.4.3). */
export type ServiceKind = 'systemd' | 'compose';

/** Whether a deployment row records a forward deploy or a rollback. */
export type DeploymentKind = 'deploy' | 'rollback';

/** Lifecycle status of a deployment. */
export type DeploymentStatus = 'running' | 'succeeded' | 'failed';

/** A deployment target fixed per host (`GET /api/v1/hosts/{id}/deployment-targets`). */
export interface DeploymentTarget {
  id: number;
  repo_path: string;
  remote: string;
  branch: string;
  service_kind: ServiceKind;
  service_name: string;
  compose_file: string | null;
  /**
   * The agent's refusal text when the host's last `config.sync` push refused
   * this target — its `repo_path` or `compose_file` lies outside what the
   * host's local `agent.yaml` grants — and null when it refused nothing.
   */
  rejection_reason?: string | null;
}

/** Body of `POST /api/v1/hosts/{id}/deployment-targets`. */
export interface DeploymentTargetCreateRequest {
  repo_path: string;
  remote: string;
  branch: string;
  service_kind: ServiceKind;
  service_name: string;
  compose_file?: string | null;
}

/**
 * One deployment record (`GET /api/v1/deployments`). `from_sha` and `to_sha`
 * are 40-hex commit shas or null; a rollback is its own row with
 * `kind: 'rollback'`, never a rewrite of the deployment it reverses.
 */
export interface Deployment {
  id: number;
  host_id: string;
  target_id: number;
  requested_by: number | null;
  kind: DeploymentKind;
  from_sha: string | null;
  to_sha: string | null;
  status: DeploymentStatus;
  started_at: string;
  finished_at: string | null;
  output_excerpt: string | null;
}

/**
 * Body of `POST /api/v1/deployments`. `request_id` is mandatory: it is the
 * idempotency key that stops a retried request restarting a service twice, so
 * the caller generates it once per submit and reuses it on retry.
 */
export interface DeploymentCreateRequest {
  host_id: string;
  target_id: number;
  ref?: string;
  request_id: string;
}

/** Response of `POST /api/v1/deployments`. */
export interface DeploymentAccepted {
  deployment_id: number;
  status: DeploymentStatus;
}

/**
 * Body of `POST /api/v1/deployments/{id}/rollback`. The idempotency key is
 * optional on the wire: the backend derives `rollback:<id>` when the body is
 * absent, so the client may send an empty object.
 */
export interface RollbackRequest {
  request_id?: string;
}

/** Response of `POST /api/v1/deployments/{id}/rollback`: the new rollback deployment id. */
export interface RollbackResponse {
  deployment_id: number;
}

/** Frame of `WS /api/v1/deployments/{id}/stream`. */
export type DeploymentStreamFrame =
  | { type: 'output'; line: string; stream: 'stdout' | 'stderr' }
  | { type: 'status'; status: DeploymentStatus; to_sha?: string | null };

/** Query parameters of `GET /api/v1/deployments`. */
export interface DeploymentFilters {
  host_id?: string;
  status?: DeploymentStatus;
  from?: string;
  to?: string;
}

/* ============================================================================
 * Uptime, SLA reports and incidents
 * ========================================================================== */

/**
 * Availability state recorded in `host_status_events`: `up` or `down` only.
 * `degraded` is a `hosts.status` value and never reaches SLA arithmetic
 * (plan 0.4.6).
 */
export type UptimeStatus = 'up' | 'down';

/** One availability interval from `GET /api/v1/uptime`; `ended_at` is null while open. */
export interface AvailabilityInterval {
  id: number;
  host_id: string;
  status: UptimeStatus;
  started_at: string;
  ended_at: string | null;
  reason: string | null;
}

/**
 * Window totals computed from the availability intervals, never from sample
 * counts. `total_seconds` is the judged host-time denominator: the requested
 * window clipped per host to its `registered_at` and to the present instant,
 * summed over the hosts the read covers. `availability_percent` is
 * `up_seconds / total_seconds * 100` (100 when that denominator is zero).
 */
export interface UptimeTotals {
  total_seconds: number;
  up_seconds: number;
  down_seconds: number;
  availability_percent: number;
}

/** Response of `GET /api/v1/uptime`. */
export interface UptimeResponse {
  intervals: AvailabilityInterval[];
  totals: UptimeTotals;
}

/** The window an SLA report covers. */
export interface SlaWindow {
  from: string;
  to: string;
}

/**
 * One host's SLA row. `available_seconds`, `downtime_seconds`,
 * `availability_percent` and `incident_count` are the contractual,
 * interval-derived numbers; `reconciled_sample_count` is the InfluxDB
 * availability count shown beside them as a reconciliation figure only
 * (plan 0.4.4) and must never replace them. `mtta_seconds` and `mttr_seconds`
 * are null while the incidents are unacknowledged or unresolved.
 */
export interface SlaHostReport {
  host_id: string;
  host_name: string;
  available_seconds: number;
  total_seconds: number;
  downtime_seconds: number;
  availability_percent: number;
  incident_count: number;
  mtta_seconds: number | null;
  mttr_seconds: number | null;
  reconciled_sample_count: number | null;
  meets_target: boolean;
}

/**
 * Fleet-wide roll-up of the SLA report. `mtta_seconds` and `mttr_seconds` are
 * the fleet's mean times to acknowledge and to resolve, null while no incident
 * in the window was acknowledged or resolved.
 */
export interface SlaFleetReport {
  available_seconds: number;
  total_seconds: number;
  downtime_seconds: number;
  availability_percent: number;
  incident_count: number;
  host_count: number;
  hosts_below_target: number;
  mtta_seconds: number | null;
  mttr_seconds: number | null;
}

/** Response of `GET /api/v1/reports/sla`: per-host rows, fleet roll-up and the timeline entries. */
export interface SlaReportResponse {
  per_host: SlaHostReport[];
  fleet: SlaFleetReport;
  incidents: Incident[];
  window: SlaWindow;
  target: number;
}

/**
 * One entry of the incident timeline (`GET /api/v1/incidents`). `kind` stays a
 * plain string so an unknown kind renders neutrally; today's kinds are a
 * status change, an alert firing, an acknowledgement and a resolution.
 * `host_id` is null for an event that names no single host, and the display
 * name is null with it. The backend sends that display name twice: `host_name`
 * is the field the incident model holds and `host` is its computed mirror
 * under the spelling plan 0.7.3 documents for `GET /api/v1/incidents`, so both
 * carry the same value or are null together. `alert_id` is the numeric alert
 * instance id the row links to, null for rows that did not come from an alert.
 */
export interface Incident {
  at: string;
  kind: string;
  host_id: string | null;
  host_name: string | null;
  host: string | null;
  summary: string;
  alert_id: number | null;
}

/* ============================================================================
 * Audit and system
 * ========================================================================== */

/** Outcome recorded for a host action. */
export type ActionResult = 'ok' | 'error' | 'denied';

/**
 * One audit row (`GET /api/v1/host-actions`). It carries the argument digest
 * and a bounded `args_summary` and deliberately no raw argument field: no
 * payload, command line or keystroke content is stored or returned (plan 0.4.3).
 *
 * `args_summary` and `args_digest` are NOT NULL in `host_actions`, so both are
 * always present as strings. `host_name` is joined by the backend for display
 * and `duration_ms` is null while the action is still running — a terminal
 * session row is opened before it ends and closed with its duration — so both
 * are nullable on the wire.
 */
export interface HostAction {
  id: number;
  host_id: string;
  host_name: string | null;
  user_id: number | null;
  user_email: string | null;
  action: string;
  args_summary: string;
  args_digest: string;
  result: ActionResult;
  error: string | null;
  started_at: string;
  duration_ms: number | null;
}

/** Query parameters of `GET /api/v1/host-actions`. */
export interface AuditFilters {
  host_id?: string;
  user_id?: number;
  action?: string;
  from?: string;
  to?: string;
}

/** Reachability of one backend dependency (`GET /api/v1/system/health`). */
export interface HealthComponent {
  ok: boolean;
  detail: string | null;
}

/** Last outcome of one background worker. */
export interface WorkerStatus {
  job: string;
  last_run_at: string | null;
  last_error: string | null;
}

/** Worker subsystem health: the component flag plus each job's last outcome. */
export type WorkersHealth = HealthComponent & { jobs: WorkerStatus[] };

/** Response of `GET /api/v1/system/health`. */
export interface HealthReport {
  database: HealthComponent;
  influx: HealthComponent;
  agent_channels: HealthComponent;
  workers: WorkersHealth;
  static_bundle: HealthComponent;
}

/** Email channel status: enabled or not, its bounce address, and no SMTP credentials. */
export interface EmailChannelStatus {
  enabled: boolean;
  from: string | null;
}

/** Slack channel status: enabled or not, never the webhook URL. */
export interface SlackChannelStatus {
  enabled: boolean;
}

/**
 * Response of `GET /api/v1/settings/channels`: status only — never a webhook
 * URL, SMTP password or token (plan 0.4.7).
 */
export interface ChannelStatus {
  email: EmailChannelStatus;
  slack: SlackChannelStatus;
}

/* ============================================================================
 * Terminal
 * ========================================================================== */

/**
 * Body of `POST /api/v1/hosts/{id}/terminal/sessions`: `cols` is bounded to
 * 20-500 and `rows` to 5-200 by the backend.
 */
export interface TerminalSessionRequest {
  cols: number;
  rows: number;
}

/**
 * Response of `POST /api/v1/hosts/{id}/terminal/sessions`. `ticket` is
 * single-use, valid for 60 seconds and bound to this `session_id`, so no other
 * user can join the session with a ticket of their own (plan 0.4.5).
 */
export interface TerminalSession {
  session_id: string;
  ws_url: string;
  ticket: string;
  expires_at: string;
}

/**
 * Client-to-server frame on `WS /api/v1/terminals/{session_id}`. `input`
 * reaches only the PTY's stdin — the session is never logged keystroke by
 * keystroke (plan 0.4.3).
 */
export type TerminalClientFrame =
  | { type: 'input'; data: string }
  | { type: 'resize'; cols: number; rows: number }
  | { type: 'pause' }
  | { type: 'resume' }
  | { type: 'close' };

/** Server-to-client frame on `WS /api/v1/terminals/{session_id}`. */
export type TerminalServerFrame =
  | { type: 'data'; seq: number; data: string }
  | { type: 'exit'; exit_code: number }
  | { type: 'closed'; reason: string };
