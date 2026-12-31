# Fleetview API Reference

The endpoint reference for the Fleetview control plane: every dashboard endpoint, every
streaming surface, the agent ingest and control-channel endpoints, and the request and
response shape of each.

**Sources this reference states.** The daemon serves what the pydantic contracts in
`backend/app/schemas/` serialise — those models are the only serialisation path, so no
response body can carry a field they do not declare. The dashboard consumes them through
the typed contract in `frontend/src/api/types.ts`, and the persistence layer is
`backend/app/db/models.py`. Where the three agree, this document states the shape once;
where the plan's literal response list names fewer members than the implementation
carries, the member is kept and recorded in
[Additive contract members](#additive-contract-members), so the specification, the
pydantic contract and the dashboard type state the same shape.

**Request shapes** are stated as fixed: a dashboard request model is closed
(`extra="forbid"`), so a field this document does not name is rejected rather than
ignored. The two additive request members (`request_id` on deploy and rollback) are
recorded in the same section. Agent ingest models are the exception: they ignore unknown
keys so a newer agent cannot break an older control plane.

## Conventions

### Base paths, authentication and roles

| Surface | Path | Authentication |
|---|---|---|
| Dashboard API | `/api/v1/...` | `Authorization: Bearer <access token>` — HS256 JWT, 15-minute TTL, `sub` the user id and `role` the granted role |
| Dashboard WebSockets | `/api/v1/stream`, `/api/v1/terminals/{session_id}`, `/api/v1/hosts/{id}/containers/{cid}/logs`, `/api/v1/logs/tail`, `/api/v1/deployments/{id}/stream` | Single-use `?ticket=` minted by `POST /api/v1/stream/tickets`, or — for a terminal — by the session-creation call as a `stream`-resource ticket carrying that `session_id`; 60-second TTL. The ticket `resource` enum is closed to `stream`, `logs` and `containers` |
| Agent ingest and control channel | `/api/v1/agent/reports`, `/api/v1/agent/logs`, `/api/v1/agent/channel` | `Authorization: Bearer <agent token>` plus `X-Fleetview-Host-Id: <host_id>` |
| Readiness probe | `GET /healthz` | None |

- **The refresh token never reaches the SPA.** `POST /api/v1/auth/login` and
  `POST /api/v1/auth/refresh` set it in the HttpOnly cookie `fleetview_refresh` (7-day
  TTL, value `<session_id>.<secret>`), and it is rotated by inserting a new session row
  and revoking the presented one. No response body carries a refresh token.
- **Agent and dashboard authentication are separate schemes.** Agent routes accept only
  agent tokens and never a dashboard JWT; dashboard routes never accept an agent token.
  An agent token cannot read another host's data, and agent routes can only submit
  reports and logs and hold the control channel.
- **Roles.** `admin` administers hosts, users, alert rules, deployment targets, log
  sources and service checks; `operator` additionally performs host actions, terminals,
  deploys, rollbacks and alert acknowledgement, resolution and silencing; `viewer` is
  read-only. The `Role` column of each endpoint below is the minimum role enforced by the
  route's dependency, not by the handler: `viewer+` means any authenticated role.

### Error envelope and codes

Every failing HTTP response and every refused WebSocket upgrade answers with one shape
(`ErrorEnvelope` in `backend/app/schemas/common.py`):

```json
{"error": {"code": "validation_error", "message": "…", "details": {}}}
```

`details` is always present as an object (never null); `message` is written for an
operator and never carries a credential, a token or a URL with credentials embedded. The
`code` vocabulary is closed:

| Group | Codes |
|---|---|
| Authentication and authorisation | `unauthorized`, `forbidden` |
| Request validity | `not_found`, `validation_error`, `rate_limited`, `conflict`, `invalid_range`, `invalid_host_id`, `invalid_cursor` |
| Store or host-side surface unavailable | `storage_unavailable`, `agent_offline`, `agent_error`, `runtime_unavailable`, `systemd_unavailable` |
| Invariant failure | `internal_error` |

A rate-limited request answers `429` with a `Retry-After` header. A missing, expired or
already-used WebSocket ticket closes the socket with `4401`; a ticket minted for another
user or another resource closes it with `4403`.

### Identifiers, timestamps and closed models

- **Host ids are ULIDs**: 26 uppercase Crockford base32 characters matching
  `^[0-9A-HJKMNP-TV-Z]{26}$`, time-ordered (48-bit millisecond timestamp then 80 random
  bits). `hosts.id` and every `host_id` in a payload use this spelling.
- **Timestamps are UTC**: ISO-8601 with an explicit offset (`UtcDatetime`). A naive value
  is rejected on input; any other offset is normalised to UTC, which is how instants are
  stored and emitted.
- **Dashboard models are closed**: a response or request model with `extra="forbid"`
  rejects an unknown key rather than dropping it. Health components, paged pages, channel
  status and every other dashboard schema in `backend/app/schemas/` are closed on that
  rule; the agent ingest models below are the exception.
- **Agent ingest models are open to the future**: `AgentReport`, `AgentLogLine`,
  `AgentLogBatch`, `ReportAck` and `AgentFrameEnvelope` set `extra="ignore"`, so a field a
  newer agent adds cannot fail an older backend. `AgentFrameEnvelope.type` is a plain
  string for the same reason: an unknown frame type must still deserialise so the
  protocol layer can answer it with an error frame.

### Paged listings and health components

Two shapes recur.

`Paginated[T]` (`backend/app/schemas/common.py`) is the body of every paged listing —
currently `GET /api/v1/logs`:

```json
{"items": [], "next_cursor": "…"}
```

`next_cursor` is opaque (the `(ts, id)` of the last row returned), is `null` on the last
page, and must be passed back verbatim.

`HealthComponent` is one dependency's reachability, reported separately by
`GET /api/v1/system/health` and by `GET /healthz`:

```json
{"ok": true, "detail": null}
```

`detail` is a short operator-facing text (`"connection refused"`, `"storage_unavailable"`,
`"3 connected"`) and never a DSN, URL or credential.

### Rate limits

Limits are enforced by an in-process token bucket keyed on the authenticated principal,
and a rejection answers `429` with `Retry-After`. The six published limits are fixed in
`backend/app/security/ratelimit.py`:

| Limit | Principal | Budget |
|---|---|---|
| Login | Client IP | 5 per minute |
| Agent reports | Host | 10 per minute |
| Agent log batches | Host | 60 per minute |
| Host actions | Authenticated user | 30 per minute |
| Terminal session creation | Authenticated user | 10 per minute |
| Log search | Authenticated user | 60 per minute |

## Dashboard endpoint reference

Every path is relative to `/api/v1`. `{id}` is a host's ULID unless the path names
another entity. Request bodies are JSON; `—` means the endpoint takes no body. Role
`session` means an authenticated session — the refresh cookie for `/auth/refresh` and
`/auth/logout`, an access token elsewhere — and `session owner` means the user who opened
the terminal session.

| Method and path | Purpose | Request | Response | Role |
|---|---|---|---|---|
| `POST /api/v1/auth/login` | Authenticate | `{email, password}` | `{access_token, expires_in}` + `fleetview_refresh` cookie | public (5/min per IP) |
| `POST /api/v1/auth/refresh` | Rotate the access token | `fleetview_refresh` cookie | `{access_token, expires_in}` | session |
| `POST /api/v1/auth/logout` | Revoke the refresh session | — | `204` | session |
| `GET /api/v1/auth/me` | Current identity | — | `{id, email, role}` | any |
| `GET /api/v1/users` | List users | — | `[{id, email, role, is_active, created_at, last_login_at}]` | admin |
| `POST /api/v1/users` | Create a user | `{email, role, password}` | `{user}` | admin |
| `PATCH /api/v1/users/{id}` | Change role, active flag or password | `{role?, is_active?, password?}` | `{user}` | admin |
| `GET /api/v1/hosts` | Fleet list with status, last report age, open alert count | `?label=&status=` | `[{id, name, status, last_report_at, report_interval_seconds, clock_offset_ms, agent_version, token_last_four, token_created_at, token_revoked_at, open_alerts, labels}]` | viewer+ |
| `POST /api/v1/hosts` | Create a host and return its one-time agent token | `{name, labels}` | `{host, agent_token}` | admin |
| `GET /api/v1/hosts/{id}` | Host detail summary | — | `{host, counts, latest_metrics}` | viewer+ |
| `PATCH /api/v1/hosts/{id}` | Rename, relabel or disable | `{name?, labels?, disabled?}` | `{host}` | admin |
| `DELETE /api/v1/hosts/{id}` | Remove the host and cascade its configuration | — | `204` | admin |
| `POST /api/v1/hosts/{id}/token` | Rotate the agent token | — | `{agent_token}` | admin |
| `GET /api/v1/hosts/{id}/metrics` | Chart series; the server picks the resolution and accepts no client `step` | `?family=cpu\|mem\|disk\|net&from=&to=` | `{resolution, series: [{tag, points: [[ts, value]]}]}` | viewer+ |
| `GET /api/v1/hosts/{id}/containers` | Container inventory | `?all=true` | `[{id, name, image, state, status, ports, labels}]` | viewer+ |
| `POST /api/v1/hosts/{id}/containers/{cid}/actions` | Lifecycle action | `{action: start\|stop\|restart}` | `{container, audit_id}` | operator+ |
| `POST /api/v1/hosts/{id}/images/pull` | Pull an image | `{reference}` | `200` `application/x-ndjson` body: one `ImagePullFrame` JSON object per line, ending with exactly one terminal frame | operator+ |
| `WS /api/v1/hosts/{id}/containers/{cid}/logs` | Container log stream; ticket from `POST /api/v1/stream/tickets` with `resource=containers` | `?tail=200&follow=true&ticket=` | `{type:"log", line}` frames, a `{type:"log", dropped}` notice carrying no `line`, and `{type:"end", line: null, reason}` | operator+ |
| `POST /api/v1/hosts/{id}/terminal/sessions` | Open a shell session — at most two concurrent per host, a third refused `409 conflict` — and mint the ticket its socket presents | `{cols, rows}` | `201` `{session_id, ws_url, ticket, expires_at}` | operator+ |
| `WS /api/v1/terminals/{session_id}` | Terminal transport; ticket from the session-creation call, bound to that session | `?ticket=` then `{type:"input"\|"resize"\|"pause"\|"resume"\|"close"}` | `{type:"data"\|"exit"\|"closed", …}` | session owner |
| `GET /api/v1/logs` | Search stored lines, ordered `ts DESC, id DESC`; `cursor` is the opaque `(ts, id)` of the previous page's last row | `?host_id=&source_id=&q=&level=&from=&to=&limit=&cursor=` | `{items: [{id, ts, host_id, source, level, message}], next_cursor}` | viewer+ |
| `GET /api/v1/hosts/{id}/log-sources` | List configured log sources | — | `[{id, name, path, allowed_root, enabled, last_seen_size}]` | viewer+ |
| `POST /api/v1/hosts/{id}/log-sources` | Add a log source (pushed to the agent) | `{name, path, allowed_root}` | `{source}` | admin |
| `PATCH /api/v1/hosts/{id}/log-sources/{sid}` | Enable, disable or repath a source | `{enabled?, path?}` | `{source}` | admin |
| `GET /api/v1/hosts/{id}/service-checks` | List administrator-defined health checks | — | `[{id, kind, target, port, path, interval_seconds}]` | viewer+ |
| `POST /api/v1/hosts/{id}/service-checks` | Add a check (pushed to the agent) | `{kind, target, port?, path?, interval_seconds}` | `{check}` | admin |
| `PATCH /api/v1/hosts/{id}/service-checks/{cid}` | Edit a check | partial of the create shape | `{check}` | admin |
| `DELETE /api/v1/hosts/{id}/service-checks/{cid}` | Remove a check | — | `204` | admin |
| `WS /api/v1/logs/tail` | Live log tail; ticket from `POST /api/v1/stream/tickets` with `resource=logs` | `?host_id=&source_id=&ticket=` | `{type:"log", lines: []}` batches | operator+ |
| `GET /api/v1/alert-rules` | Rules with their per-host overrides | — | `[{rule, overrides}]` | viewer+ |
| `POST /api/v1/alert-rules` | Create a rule | `{name, metric, comparison, threshold, unit, target?, consecutive_breaches, severity, channels, channel_config?: {recipients: []}, repeat_interval_seconds?}` — `target` is required when `comparison=absent`, and `channel_config.recipients` when `channels` contains `email` | `{rule}` | admin |
| `PATCH /api/v1/alert-rules/{id}` | Edit a rule, including `target`, `channel_config` and `repeat_interval_seconds` | partial of the create shape | `{rule}` | admin |
| `PUT /api/v1/alert-rules/{id}/overrides/{host_id}` | Per-host override, including the process or unit an `absent` rule watches | `{threshold?, consecutive_breaches?, target?, enabled?}` | `{override}` | admin |
| `GET /api/v1/alerts` | Alert instances with filters | `?state=&host_id=&from=&to=` | `[{instance, rule, host}]` | viewer+ |
| `POST /api/v1/alerts/{id}/ack` | Acknowledge an instance | `{note?}` | `{instance}` | operator+ |
| `POST /api/v1/alerts/{id}/resolve` | Resolve an instance manually | `{note?}` | `{instance}` | operator+ |
| `POST /api/v1/alerts/{id}/silence` | Silence an instance until a timestamp | `{until, reason}` | `{instance}` | operator+ |
| `GET /api/v1/services` | Discovered services | `?host_id=&signature=` | `[{service, status, last_check}]` | viewer+ |
| `GET /api/v1/services/{id}/health` | A service's health-transition history | `?from=&to=` | `{events: []}` | viewer+ |
| `GET /api/v1/topology` | Topology snapshot | `?include_external=` | `{nodes: [], links: [], generated_at, stale}` | viewer+ |
| `GET /api/v1/hosts/{id}/deployment-targets` | Deployment targets | — | `[{id, repo_path, remote, branch, service_kind, service_name, compose_file}]` | viewer+ |
| `POST /api/v1/hosts/{id}/deployment-targets` | Add a deployment target | target fields (`repo_path`, `remote`, `branch`, `service_kind`, `service_name`, `compose_file?`) | `{target}` | admin |
| `POST /api/v1/deployments` | Deploy a target | `{host_id, target_id, ref?, request_id}` | `{deployment_id, status}` | operator+ |
| `GET /api/v1/deployments` | Deployment history | `?host_id=&status=&from=&to=` | `[{deployment}]` | viewer+ |
| `WS /api/v1/deployments/{id}/stream` | Deployment progress output | — | `{type:"output"\|"status", …}` | operator+ |
| `POST /api/v1/deployments/{id}/rollback` | Roll back to the previously recorded commit | `{request_id?}` (a body may be omitted) | `{deployment_id}` | operator+ |
| `GET /api/v1/uptime` | Availability intervals and their totals | `?host_id=&from=&to=` | `{intervals: [], totals}` | viewer+ |
| `GET /api/v1/reports/sla` | SLA report over a window | `?from=&to=&host_ids=&target=99.9` | `{per_host: [], fleet: {}, incidents: [], window: {from, to}, target}` | viewer+ |
| `GET /api/v1/incidents` | Incident timeline | `?from=&to=&host_id=` | `[{at, kind, host_id, host, summary, alert_id}]` | viewer+ |
| `GET /api/v1/host-actions` | Host-action audit trail | `?host_id=&user_id=&action=&from=&to=` | `[{action_row}]` | admin |
| `GET /api/v1/settings/channels` | Notification-channel status (no secrets) | — | `{email: {enabled, from}, slack: {enabled}}` | admin |
| `POST /api/v1/stream/tickets` | Mint a single-use 60-second WebSocket ticket for the dashboard stream, a log tail or a container log. `resource` is `stream` \| `logs` \| `containers`; `logs` requires `host_id` and `source_id`, `containers` requires `host_id` and `container_id`. The mint checks the role of the surface the ticket is for — `viewer+` for `stream`, `operator+` for `logs` and `containers` — so a ticket can never reach a surface the caller could not open directly | `{resource, params}` | `{ticket, expires_at}` | role of the target surface |
| `GET /api/v1/system/health` | Component health | — | `{database, influx, agent_channels, workers, static_bundle}` | viewer+ |

## Contract shapes

Each shape below names the pydantic model that serialises it (`backend/app/schemas/`) and
the dashboard type that consumes it (`frontend/src/api/types.ts`). `UtcDatetime` is an
ISO-8601 UTC timestamp string and `ULID` a 26-character host id; `T | null` is a member
the server may send as `null`.

### Auth and users

`GET /api/v1/users`, `POST /api/v1/users` and `PATCH /api/v1/users/{id}` answer with
`UserRead` (`frontend/src/api/types.ts`: `User`):

| Field | Type | Notes |
|---|---|---|
| `id` | integer | `users.id` |
| `email` | string | Validated account address, echoed verbatim (trimmed, never case-normalised); a reserved-domain address such as `admin@fleetview.local` is accepted because the seed writes the configured bootstrap address into the row |
| `role` | `admin` \| `operator` \| `viewer` | The single role vocabulary (`app.schemas.users.Role`) |
| `is_active` | boolean | A deactivated account cannot authenticate |
| `created_at` | `UtcDatetime` | Additive to the plan's literal user list — see [Additive contract members](#additive-contract-members) |
| `last_login_at` | `UtcDatetime \| null` | `null` until the account's first successful login |

`UserCreate` is `{email, role, password}` with `password` 12–256 characters;
`UserUpdate` is the partial `{role?, is_active?, password?}` where `null` means "leave
the column alone". The plaintext password is excluded from the model's `repr` and no
response model declares a field that could carry a password hash. `MeResponse`
(`GET /api/v1/auth/me`) is `{id, email, role}`.

`GET /api/v1/users` returns at most 500 accounts: the list is a flat array with no
pagination, so the ceiling bounds what one request reads.

### Hosts

`HostSummary` (`frontend/src/api/types.ts`: `HostSummary`) is one row of
`GET /api/v1/hosts` and the `host` member of the host endpoints:

| Field | Type | Notes |
|---|---|---|
| `id` | `ULID` | `hosts.id` |
| `name` | string | 1–64 characters of `[a-z0-9-]`, unique |
| `status` | `pending` \| `up` \| `degraded` \| `down` \| `auth_failed` \| `disabled` | `hosts.status`; `degraded` is past 1.5 report intervals, `down` at three |
| `last_report_at` | `UtcDatetime \| null` | Backend **receipt** time of the latest accepted report |
| `report_interval_seconds` | integer | The interval the agent reported it actually used; default 30 |
| `clock_offset_ms` | integer \| null | Host clock offset; an offset beyond 60 s drives the `clock_skew` warning at read time |
| `agent_version` | string \| null | Additive to the plan's literal fleet-list shape — see [Additive contract members](#additive-contract-members) |
| `token_last_four` | string \| null | Additive to the plan's literal fleet-list shape: the stored `host_tokens.last_four`, never the digest — see [Additive contract members](#additive-contract-members) |
| `token_created_at` | `UtcDatetime \| null` | Additive to the plan's literal fleet-list shape: `host_tokens.created_at`, `null` when the host has no token row — see [Additive contract members](#additive-contract-members) |
| `token_revoked_at` | `UtcDatetime \| null` | Additive to the plan's literal fleet-list shape: `host_tokens.revoked_at`, `null` while the token is live — see [Additive contract members](#additive-contract-members) |
| `open_alerts` | integer | Alert instances for the host in a state other than `resolved` |
| `labels` | `Record<string, string>` | Additive to the plan's literal fleet-list shape, read from `host_labels` — see [Additive contract members](#additive-contract-members) |

`GET /api/v1/hosts?label=` filters on `host_labels` and `?status=` on `hosts.status`, so
the list, the filter and the host scope selector read one value.

`GET /api/v1/hosts` returns at most 1000 hosts, and a host's `log-sources` and
`service-checks` lists at most 200 each: all three are flat arrays with no pagination, so
the ceilings bound what one request reads.

`GET /api/v1/hosts/{id}` answers `{host, counts, latest_metrics}`:
`counts` is `{open_alerts, services, deployments, log_sources}` and `latest_metrics` is
`{collected_at, cpu_percent, mem_percent, disk_percent, net_recv_bps, net_sent_bps}`, each
metric `number | null` before the first report.

`POST /api/v1/hosts` answers `{host, agent_token}` and `POST /api/v1/hosts/{id}/token`
answers `{agent_token}`. The token is 32 random bytes and is returned exactly once: the
backend stores its argon2id hash and last four characters only. Rotation clears the
revocation: a host left `auth_failed` returns to `pending`, while a `disabled` host stays
`disabled`, which only `PATCH /api/v1/hosts/{id}` with `disabled: false` reverses.
`PATCH /api/v1/hosts/{id}` with `disabled: true` moves the host to `disabled` and leaves
that token row intact: the host's agent is refused `401` at authentication on every
request and every channel handshake while the status stands, and the same token is
accepted again once the host is re-enabled.

### System health and channels

`GET /api/v1/system/health` answers `HealthReport` (`app.schemas.system.HealthReport`;
`frontend/src/api/types.ts`: `HealthReport`). All five members are required:

| Field | Type | Notes |
|---|---|---|
| `database` | `HealthComponent` | PostgreSQL reachability (`app.db.session.check_database`) |
| `influx` | `HealthComponent` | Time-series reachability; `ok=false` with `detail="storage_unavailable"` when the store is unreachable or a bucket or rollup task could not be ensured |
| `agent_channels` | `HealthComponent` | Control-channel registry; `detail` may carry a count such as `"3 connected"` |
| `workers` | `WorkersHealth` | The background jobs — see below |
| `static_bundle` | `HealthComponent` | Additive to the plan's literal health shape — see [Additive contract members](#additive-contract-members) |

`WorkersHealth` (`app.schemas.system.WorkersHealth`; TS
`HealthComponent & { jobs: WorkerStatus[] }`) is a `HealthComponent` whose `ok` is `false`
whenever any job's `last_error` is set, plus `jobs: WorkerStatus[]` — additive to the
plan's literal shape, see [Additive contract members](#additive-contract-members). Each
`WorkerStatus` is `{job, last_run_at, last_error}`: `job` is the job name — the eight
scheduled loops `liveness`, `evaluation`, `topology`, `log_partitions`, `retention`,
`influx_tasks`, `agent_channels`, `housekeeping`, the two ingest stages
`ingest_evaluation` and `ingest_discovery` that run inside each accepted report rather
than on a tick, and `notifications` for the continuous notification dispatcher that
`app.workers.scheduler.status()` publishes beside them from
`app.services.notifications.health()`. For a loop, `last_run_at` is its last successful
tick and `last_error` its last failure text with credentials already redacted. For an
ingest stage, `last_run_at` is the last report that stage completed and `last_error` is
the redacted, 300-character-bounded text of its last savepoint failure, published for
three minutes after that failure and `null` once that window has passed — a failure
inside either savepoint is swallowed so the report is still accepted (§0.4.6), so this
entry beside the `ingest_<stage>` `job_runs` row and the log's `ERROR` record is how the
failure becomes visible (§0.14.2). For `notifications`, which is a queue consumer with no
tick, `last_run_at` is the dispatcher's most recent failure time (`null` until the first
failure) and `last_error` is the report's `detail` sentence whenever the report is not
`ok` — it names an enabled channel with no running worker, an open circuit breaker and a
failed delivery — so a dispatcher failure turns `workers.ok` `false` with
`failing jobs: notifications` in `detail` (§0.14.2). `name` is accepted as a validation
alias for `job`; the wire always carries `job`.

`GET /api/v1/settings/channels` answers `ChannelStatus`
(`app.schemas.system.ChannelStatus`; TS `ChannelStatus`):
`{email: {enabled, from}, slack: {enabled}}`. `from` is the envelope sender or `null`.
The model carries no SMTP host, port, username or password and no webhook URL: the Slack
webhook is itself the credential and is never returned, logged or put in an alert
payload.

### Metrics

`GET /api/v1/hosts/{id}/metrics` answers `MetricResponse` (`app.schemas.metrics`;
TS `MetricResponse`):

```json
{"resolution": "5m", "series": [{"field": "usage_idle", "tag": {"cpu": "cpu-total"}, "points": [["2026-05-04T10:15:30Z", 41.2]]}]}
```

- `resolution` is `raw`, `5m` or `1h`, chosen by the server from the window's width by
  the rule `docs/architecture.md` states once (its "Read path: charts and the resolution
  rule" section) and echoed here so a chart can label the density it was given. The query
  carries `family`, `from` and `to` and nothing else: there is no `step`, `bucket`,
  `interval` or `resolution` parameter, and one supplied anyway is discarded rather than
  honoured, so a caller cannot pull a wider window at a finer density than the rule
  allows.
- `series[].field` is the InfluxDB `_field` the series carries (`usage_idle` of cpu,
  `used_percent` of mem, …). Records are grouped per field as well as per tag tuple, so
  this is the member that tells one cpu field from another under the one `cpu=cpu-total`
  tag: a cpu read answers up to five series, one per field. It is additive to the plan's
  literal `{tag, points}` series shape — see
  [Additive contract members](#additive-contract-members).
- `series[].tag` holds only the family's own InfluxDB tag columns: `cpu=cpu-total` on
  cpu, `device`/`path`/`fstype` on disk, `interface` on net; memory is one whole-host
  series with `{}`. `host_id` is left out because the read is already scoped to one host
  by the path parameter and the Flux filter, and `_field` is carried on `field` instead
  of inside the tag map.
- `series[].points` is `[UtcDatetime, number]` pairs. A null or non-finite store value is
  dropped rather than emitted: a point is always a timestamp and a JSON number.
- Series are ordered by `field` and then by tag value, and the points within a series by
  time, so the same window answers deterministically.
- `series == []` means the host reported nothing in the window. An unreachable store is
  not this shape: it is an error envelope with code `storage_unavailable`.

### Containers and terminal

A container (`GET /api/v1/hosts/{id}/containers`) is
`{id, name, image, state, status, ports, labels}`: `state` is a plain string carrying the
daemon's state (`running`, `exited`, …) so an unknown daemon state cannot break a read,
and `ports` is `[{private_port, public_port, type, ip}]`.
`POST /api/v1/hosts/{id}/containers/{cid}/actions` answers `{container, audit_id}`, where
`audit_id` is the `host_actions` row recording who acted and for how long.
`POST /api/v1/hosts/{id}/images/pull` answers `200` with an `application/x-ndjson` body:
one `ImagePullFrame` JSON object per line, a member the frame did not set left out of its
line, and the body ending after the single terminal frame
(`app.schemas.containers`; TS `ImagePullFrame`). `type` is one of three values:
`{type: "progress", id?, status?, progress?}` for each layer step the daemon reports, with
`id` the daemon's layer id, `status` its phase and `progress` its own progress text for
the layer being pulled, then exactly one terminal frame — `{type: "done", digest?}`
carrying the resolved `sha256:…` digest (`null` when the daemon reported none), or
`{type: "error", error?}` carrying the failure text (the daemon's message for a daemon
failure). There is no `status` frame type and no `message` member: a failure's text is
its `error`. Every member but `type` may arrive omitted or `null`.

The pull's validation boundary is split between the two processes. Its `reference` must
match the grammar of §0.4.3: a malformed reference is refused with `validation_error`
and the action is audited `denied` before any frame is sent. The registry allowlist is
not a control-plane setting: it is the host's `docker.registry_allowlist` in the agent's
own configuration (§0.4.2), default `docker.io` and widened per host by an
administrator, so the agent enforces it before any daemon call. A refusal there reaches
the browser as the stream's terminal `{type: "error", error}` frame carrying the agent's
stable code (for example `invalid_reference`), and the pull's `host_actions` row is
completed with result `error`.

`TerminalSessionRequest` (`app.schemas.terminals`; TS `TerminalSessionRequest`) is
`{cols, rows}` with `cols` 20–500 and `rows` 5–200. `TerminalSessionResponse`, answered
`201`, is `{session_id, ws_url, ticket, expires_at}`: `session_id` is a ULID bound to the
creating user, the host and an expiry, and `ticket` is a `stream`-resource ticket, single
use, valid 60 seconds, carrying that `session_id` — so a generic `stream` ticket minted by
`POST /api/v1/stream/tickets` cannot join the shell and is refused `4403`. A host already
holding two live sessions refuses a third with `409 conflict` and
`details: {"max_sessions": 2}`.

`TerminalClientFrame` is one browser frame: `{type, data?, cols?, rows?}` where `type` is
`input` (requires `data`, carries no `cols`/`rows`), `resize` (requires both `cols` and
`rows`, carries no `data`), or `pause`/`resume`/`close` (carry no payload). A frame whose
payload does not match its type is rejected. `TerminalServerFrame` is
`{type, seq?, data?, exit_code?, reason?}`: `data` frames carry PTY output with a
monotonic per-stream `seq`, `exit` carries `exit_code`, and `closed` carries a `reason`
(`host_restarted`, `agent_restarted`, `idle_timeout`, `session_expired`,
`closed_by_operator`, `backend_restarted`). Keystrokes go only into the PTY's stdin and
are never logged.

### Logs, log sources and service checks

`GET /api/v1/logs` answers a `Paginated[LogEntryRead]` page — `{items, next_cursor}`. A
row is `{id, ts, host_id, source, level, message}`: `id` is the bigint identity column as
a JSON number, `source` the source **name**, `level` one of `debug`, `info`, `warn`,
`error`, and `message` capped at 64 KiB. Rows are ordered `ts DESC, id DESC`; `limit`
bounds the page and `cursor` is the opaque `(ts, id)` of the previous page's last row.

A log source (`GET /api/v1/hosts/{id}/log-sources`, `{source}` on the two write
endpoints) is `{id, name, path, allowed_root, enabled, last_seen_size}`: `allowed_root` is
the `log_sources.allowed_root` column the agent re-checks before opening `path`;
`last_seen_size` is the size the agent last reported, `null` before it has. A source's
`id` is the integer `log_sources.id` the agent sends as a log batch's `source_id`.

An administrator-defined check (`GET /api/v1/hosts/{id}/service-checks`, `{check}` on the
write endpoints) is `{id, kind, target, port, path, interval_seconds}` with `kind` one of
`tcp`, `http`, `process`.

`WS /api/v1/logs/tail` pushes `{type: "log", lines: LogEntry[], dropped?}` batches and
`{type: "end", reason}` when the source is removed or the client closes. `dropped` is the
"N lines dropped" notice for frames coalesced under backpressure.
`WS /api/v1/hosts/{id}/containers/{cid}/logs` pushes `{type: "log", line}` frames, a
`{type: "log", dropped}` notice carrying no `line` when the stream's bounded queue
discarded lines under backpressure — the same "N lines dropped" count the log tail
reports — and `{type: "end", line: null, reason}` when the container stopped or the
daemon's log stream closed; the socket closes with code `1000` after the `end` frame, and
`reason` is what the drawer words its close sentence from (see
[Additive contract members](#additive-contract-members)).

### Alerts

An alert rule (`GET /api/v1/alert-rules`, `{rule}`) is `AlertRule`: `{id, name, metric,
comparison, threshold, unit, target, consecutive_breaches, severity, channels,
channel_config, repeat_interval_seconds, enabled}`. `metric` is `cpu.usage_total`,
`mem.used_percent`, `disk.used_percent` or `process.present` — the four a request body
may name, `AlertMetric` in `POST /api/v1/alert-rules` and
`PATCH /api/v1/alert-rules/{id}`, where any other value is a `422 validation_error`; a
rule returned in `AlertInstance.rule` may also carry `host.alive`, read-only vocabulary
of the system-owned rule below, which is why the read model types `metric` as the wider
`AlertRuleMetric`; `comparison` is `gt`, `lt`
or `absent`; `threshold` is the numeric bound the comparison applies — percent 0–100 or
bytes ≥ 0 — and `null` exactly for an `absent` rule, which compares presence (the column's
CHECK requires a number for every other comparison); `target` is `''` for
a host-level rule, the mount path for a disk rule, and the process name or systemd unit
for an `absent` rule; `severity` is `warning` or `critical`; `channels` is a subset of
`email`, `slack`; `channel_config` is `{recipients: string[]}` or `null` and carries
recipients only — never a host, credential or webhook URL. `repeat_interval_seconds` is
60–86400 (default 3600) and `consecutive_breaches` is 1–10 (default 2).

The system-owned `Host down` rule (`metric: "host.alive"`, `comparison: "absent"`,
`threshold: null`, `target: ""`, `consecutive_breaches: 1`, `severity: "critical"`,
`channels: ["email", "slack"]`, `channel_config: {"recipients": ["ops@fleetview.local"]}`,
`repeat_interval_seconds: 3600`, `enabled: true` — the values it is created with) backs the
synthetic `host_down` alert the control plane opens when a host has been silent for three
report intervals or its control channel drops with its reports already that old, and
resolves when an accepted report or a control-channel connect brings the host back to
`up`. No report observes `host.alive`, so it is never evaluated against a report and a
per-host override never applies to it; the rule is hidden from `GET /api/v1/alert-rules`
(which answers the four operator rules) and cannot be created or deleted through the API —
`POST /api/v1/alert-rules` with the reserved name `Host down` answers `409 conflict`, and an
override addressed to its id answers `404 not_found` unless its body carries a `threshold`:
`routes_alerts.put_alert_rule_override` bounds a supplied threshold against the rule's
metric before `alerting.put_override` reaches that guard, and `host.alive` is not a metric
this control plane evaluates, so a threshold-bearing override answers `422 validation_error`
with `details.fields.threshold` stating exactly that, while only a body with no threshold
(absent or `null`) reaches the `404`. It is readable as the `rule` of each host-down alert
in `GET /api/v1/alerts`. An administrator retargets the host-silence
notification through `PATCH /api/v1/alert-rules/{id}`: the patch may carry `channels` and
`channel_config` only — the stored row is authoritative from then on, and `email` still
needs recipients because the merged rule is validated — while any other member (`name`,
`metric`, `comparison`, `threshold`, `unit`, `target`, `consecutive_breaches`, `severity`,
`repeat_interval_seconds`, `enabled`) answers `422 validation_error` with the field named
in `details.fields` and stores nothing. Its instances are silenced and resolved through
the ordinary `POST /api/v1/alerts/{id}/silence` and `POST /api/v1/alerts/{id}/resolve`
actions.

`GET /api/v1/alert-rules` answers `[{rule, overrides}]`. An override
(`PUT /api/v1/alert-rules/{id}/overrides/{host_id}`, `{override}`) is
`{rule_id, host_id, threshold, consecutive_breaches, target, enabled}` where a `null`
member inherits the rule's value.

An alert instance (`GET /api/v1/alerts`, `{instance}`) is `AlertInstance`
(`frontend/src/api/types.ts`: `AlertInstance`):

| Field | Type | Notes |
|---|---|---|
| `id` | integer | Alert instance id, the `alert_id` an incident row links to |
| `host_id` | `ULID` | Owning host |
| `rule_id` | integer | Rule that opened the instance |
| `target` | string | Mount path, process name/unit or `''`; part of the instance key |
| `state` | `pending` \| `firing` \| `acknowledged` \| `resolved` | At most one non-resolved instance per `(host_id, rule_id, target)` |
| `severity` | `warning` \| `critical` | Copied from the rule when the instance opens |
| `started_at` | `UtcDatetime` | First breach |
| `acknowledged_at` | `UtcDatetime \| null` | Set by `POST /alerts/{id}/ack` |
| `acknowledged_by` | integer \| null | Acting user |
| `resolved_at` | `UtcDatetime \| null` | Recovery or manual resolve |
| `silenced_until` | `UtcDatetime \| null` | Orthogonal to `state`: a silenced instance stays visible and sends nothing |
| `silence_reason` | string \| null | Recorded from the `reason` that `POST /api/v1/alerts/{id}/silence` accepts; an `alert_instances` column of the column contract (§0.7.2) that the entity summary omits — see [Additive contract members](#additive-contract-members) |
| `value` | number \| null | The observed value: filled by the service from `alert_rule_state.last_value`, the breaching value while the instance is open, and `null` when the instance is resolved and the state row has moved on; not an `alert_instances` column — see [Additive contract members](#additive-contract-members) |
| `breach_count` | integer \| null | The count of consecutive breaching evaluations the evaluator recorded for this instance's `(host_id, rule_id, target)` triple: filled by the service from `alert_rule_state.breach_count` while the instance is open (plan 0.4.6), and `null` when the instance is resolved — the recovery that closed it reset the count to 0 — or when no state row exists; not an `alert_instances` column — see [Additive contract members](#additive-contract-members) |

`GET /api/v1/alerts` answers `[{instance, rule, host}]` where `host` is a `HostSummary`.
The list is a flat array with no pagination: at most 2,000 instances are returned, newest
first (`app.services.alerting.MAX_ALERTS`), so the ceiling bounds what one request reads.
`POST /alerts/{id}/silence` takes `{until, reason}`: `until` must be in the future and
`reason` is stored in `silence_reason`. `ack` and `resolve` take an optional `{note?}`.

Every alert transition appends an `alert_events` row — `alert_firing`,
`alert_acknowledged`, `alert_resolved` or `alert_silenced`, carrying its type, value, actor
and timestamp — and those rows plus `host_status_events` are the incident timeline
(plan 0.4.6). The one stated exemption is the opening of a `pending` instance on the first
breaching evaluation: it writes no `alert_events` row and is announced on the `alerts` topic
by the `alert.state` envelope alone, because the incident vocabulary `IncidentKind`
(`app.schemas.reports.IncidentKind`, the `kind` values listed under [Uptime, SLA reports and
incidents](#uptime-sla-reports-and-incidents)) has no `pending` member, and a pending row
would put a value outside that vocabulary into the timeline for a single-sample spike that
never fired. The instance is visible on `GET /api/v1/alerts` from its opening, with `state`
`pending`, and its `alert_firing` row is written when the breach count promotes it to
`firing`; a pending instance closed by recovery or by a manual resolve records its
`alert_resolved` row like any other open instance.

### Services

`GET /api/v1/services` answers `[{service, status, last_check}]`
(`app.schemas.services.ServiceWithStatus`; TS `ServiceWithStatus`). `service` is a
`ServiceRead` (TS `Service`):

| Field | Type | Notes |
|---|---|---|
| `id` | integer | `services.id` |
| `signature` | string | Fixed catalogue: `nginx`, `postgres`, `redis`, `mysql`, `docker`, `generic` |
| `display_name` | string | Human name of the discovered service |
| `unit` | string \| null | Systemd unit, `null` on a host without systemd; the table's `UNIQUE NULLS NOT DISTINCT (host_id, signature, unit)` keeps one row per service there |
| `first_seen_at` | `UtcDatetime` | First discovery |
| `last_seen_at` | `UtcDatetime` | Latest report that still saw the service |
| `status` | `ok` \| `degraded` \| `down` \| `unknown` | Additive to the plan's literal services row — see [Additive contract members](#additive-contract-members) |
| `ports` | integer[] | Additive to the plan's literal services row — see [Additive contract members](#additive-contract-members) |

`status` is repeated at the `ServiceWithStatus` level from the service's latest health
event, and `last_check` is that event's `created_at` (`null` before the first probe).
`GET /api/v1/services/{id}/health` answers `ServiceHealthResponse` `{events}` where each
event (`ServiceHealthEventRead`, TS `ServiceHealthEvent`) is `{status, latency_ms, detail,
created_at}` — one row per status transition, so a service that stayed `ok` for a week has
one event. `latency_ms` is whole milliseconds (`integer | null`, `null` when the check
could not complete), the unit the agent's probe publishes and
`services_health_events.latency_ms` stores; `detail` is the probe's short text and never
carries a credential or a URL.

### Topology

`GET /api/v1/topology` answers `TopologyResponse` (`app.schemas.topology.TopologyResponse`;
TS `TopologySnapshot`) — `{nodes, links, generated_at, stale}`:

- `nodes` is a list of `TopologyNode` `{id, kind, label, status, ports, stale}`: `id` is
  the host's ULID for a host node and a stable synthetic id (`external:93.184.216.34:443`)
  for an external endpoint; `kind` is `host` or `external`; `label` is the host name or
  `<address>:<port>`; `status` is the host's `HostStatus` spelling for a host node and
  `null` for an external leaf; `ports` is the numeric listening ports the node exposes; a
  node's `stale` marks a host that stopped reporting, whose last known ports are kept and
  drawn with a staleness marker.
- `links` is a list of `TopologyLink` `{source, target, ports, established_count}` — node
  ids from the same snapshot, the remote ports observed, and how many established
  connections collapsed into the edge.
- `generated_at` is when the in-memory snapshot was last rebuilt (the refresh worker runs
  every 30 s) and `stale` is additive to the plan's literal snapshot shape — see
  [Additive contract members](#additive-contract-members). An empty `nodes` list with
  `stale=false` is the legitimate answer for a fleet that has not reported yet.

### Deployments

A deployment target (`GET /api/v1/hosts/{id}/deployment-targets`, `{target}`) is
`DeploymentTarget`:

| Field | Type | Notes |
|---|---|---|
| `id` | integer | `deployment_targets.id` |
| `repo_path` | string | Absolute, normalised path of the checkout on the host (no `..` segment, no NUL byte). Only this shape is validated at save time; the agent's deploy runner checks that the checkout exists on the host before any `git` invocation, because the control plane never operates on a host (plan §0.7.2, §0.4.3) |
| `remote` | string | Git remote name the agent fetches |
| `branch` | string | Branch the target tracks |
| `service_kind` | `systemd` \| `compose` | Which restart argv the agent uses |
| `service_name` | string | Unit name or compose service name |
| `compose_file` | string \| null | Additive to the plan's literal target list — see [Additive contract members](#additive-contract-members) |

A deployment row (`GET /api/v1/deployments`, `{deployment}`) is `Deployment`:
`{id, host_id, target_id, requested_by, kind, from_sha, to_sha, status, started_at,
finished_at, output_excerpt}` — `kind` is `deploy` or `rollback`, `from_sha`/`to_sha` are
40-hex or `null`, `status` is `running`, `succeeded` or `failed`, and `requested_by` is
`null` when the requesting user has since been deleted. A rollback is a new row with
`kind=rollback`; the deployment it reverses is never rewritten.

`POST /api/v1/deployments` takes `DeploymentCreateRequest` `{host_id, target_id, ref?,
request_id}` and answers `{deployment_id, status}`. `request_id` is required — see
[Additive contract members](#additive-contract-members): it is the idempotency key.
`POST /api/v1/deployments/{id}/rollback` takes `RollbackRequest` `{request_id?}` (the body
may be omitted or empty) and answers `{deployment_id}`; when `request_id` is absent the
backend derives one deterministically from `rollback:<id>`
(`app.services.deployments.rollback_request_id`), so two bodyless clicks on one deployment
produce one rollback. Idempotency is recorded in `job_runs` with
`job='deployment'` and `run_key=<request_id>` — a retried request with the same key cannot
restart a service twice, and no request id is stored on the `deployments` row.

`WS /api/v1/deployments/{id}/stream` pushes `{type: "output", line, stream:
"stdout"|"stderr"}` and `{type: "status", status, to_sha?}` frames.

### Uptime, SLA reports and incidents

`GET /api/v1/uptime` answers `UptimeResponse` (`app.schemas.uptime.UptimeResponse`; TS
`UptimeResponse`) — `{intervals, totals}`:

- `intervals` is a list of `AvailabilityIntervalRead` (TS `AvailabilityInterval`)
  `{id, host_id, status, started_at, ended_at, reason}`: `status` is `up` or `down` only
  (`degraded` is a host display state and never reaches SLA arithmetic), `ended_at` is
  `null` while the interval is open, and `reason` is a short recorded cause
  (`agent_silent`, `agent_restarted`, `backend_restart`, `recovered`) or `null`.
- `totals` is the required closed `UptimeTotals` (`app.schemas.uptime.UptimeTotals`; TS
  `UptimeTotals`) carrying `up_seconds`, `down_seconds`, `total_seconds` and
  `availability_percent` — always all four keys; `availability_percent` is
  `up_seconds / total_seconds * 100`, and `100.0` when `total_seconds` is zero.
  `total_seconds` is the host-time the two duration figures are measured against, not the
  nominal width of the requested window: a host's share of the window begins no earlier
  than its `registered_at` and ends no later than `now`, the rule the SLA report's
  `total_seconds` uses (`app.services.sla.overlap_seconds`). A single-host read (`?host_id=`)
  contributes that host's clipped width and a fleet read the sum of every host's clipped
  width, so a host enrolled inside the window is charged only for the time it existed.
  Time inside a host's share that no interval covers — the span before its first report,
  say — is neither `up` nor `down` and still counts in the denominator, so a host that was
  up for half of its share reads 50 %.

The interval list is a flat array with no pagination, so one answer carries at most
`app.services.uptime.MAX_INTERVALS` (5,000) intervals: a window holding more — a fleet
whose hosts flapped across the whole retention window (`docs/operations.md`) — is refused
`422 invalid_range` with
`details: {"max_intervals": 5000}` rather than truncated, because a shortened list would
understate availability while the totals summed from it agreed with the shortened list. An
accepted answer therefore always carries every interval of its window and the totals beside
them describe the same rows.

`GET /api/v1/reports/sla` answers `SlaReportResponse`
(`app.schemas.reports.SlaReportResponse`; TS `SlaReportResponse`) — `{per_host, fleet,
incidents, window, target}`. `window` is the required closed `SlaWindow`
(`app.schemas.reports.SlaWindow`) carrying the resolved `from` and `to`; `window` and
`target` are additive to the plan's literal report shape — see
[Additive contract members](#additive-contract-members).

A `SlaHostReport` row is `{host_id, host_name, available_seconds, total_seconds,
downtime_seconds, availability_percent, incident_count, incident_downtime_seconds,
mtta_seconds, mttr_seconds, reconciled_sample_count, meets_target}`: availability is
interval-derived from `host_status_events`; `total_seconds` is the window clipped to the
host's `registered_at`; `downtime_seconds` is the rest of the window (the contractual
figure, §0.4.4) and `incident_downtime_seconds` is the alert-instance-derived downtime
published beside it (§0.4.6) — the seconds each counted `alert_instances` row overlapping
the window covers inside it; `incident_count` is the number of those counted instances,
the synthetic `host_down` instance the liveness sweep opens for a `down` interval
included, so one silence is one incident and carries its incident downtime. Only an
instance that has fired is counted: its firing `alert_events` row exists (`alert_firing`,
or the bare `firing` earlier rows carry) and its state is not `pending`, so an instance
the evaluator is still breaching toward a rule's `consecutive_breaches` — or one the next
healthy evaluation resolved without ever firing — is neither an incident nor incident
downtime (§0.10.2 #4). An instance that fired stays counted once acknowledged, silenced
or resolved (§0.4.8, §0.10.2 #9); `mtta_seconds` and
`mttr_seconds` are `null` when nothing was acknowledged or resolved in the window (never
`0`); `reconciled_sample_count` is the optional InfluxDB `count()` of `cpu` points at 1 h
resolution, `null` when the store is unavailable, shown beside the contractual figure and
never in its place; `meets_target` compares `availability_percent` with the report's
`target`. `SlaFleetReport` is `{available_seconds, total_seconds, downtime_seconds,
availability_percent, incident_count, incident_downtime_seconds, host_count,
hosts_below_target, mtta_seconds, mttr_seconds}`, its availability time-weighted rather
than a mean of percentages and both of its downtime figures sums of the per-host rows.

A request naming neither `from` nor `to` reports the last seven days — the report's own
default, held in `app.api.routes_reports.REPORT_DEFAULT_LOOKBACK`, because the six-hour
width `parse_window` gives a chart read answers too little of the question a report is read
for — while naming either end leaves the window to `parse_window`, whose width anchored at
a named `to` is the six hours every other ranged read gets.

The report's window is capped at 400 days: a wider one is `422 invalid_range` with
`details: {"max_days": 400}`, and an empty or inverted one is the same code — the
availability and incident figures are read from `host_status_events` and the alert tables,
whose retention is the window `docs/operations.md` states, so a wider report could only be
answered from rows that no longer exist. Its `incidents` array is the same merge the
timeline endpoint publishes — one projection in `app.services.sla` answers both — and it
is bounded by that timeline's own ceiling: for a report window at most 180 days wide the
array is exactly what `GET /api/v1/incidents` answers for the same window, and a wider
report carries the timeline of its newest 180 days only — the span every timeline source
is retained for (`docs/operations.md`) — while `per_host` and `fleet` availability,
`incident_count` and `incident_downtime_seconds` cover the whole 400-day window.

An incident row (`GET /api/v1/incidents` and `SlaReportResponse.incidents`) is
`IncidentRead` (`app.schemas.reports.IncidentRead`; TS `Incident`):

| Field | Type | Notes |
|---|---|---|
| `at` | `UtcDatetime` | When the event happened |
| `kind` | string | Emitted today: `host_down`, `host_up`, `alert_firing`, `alert_acknowledged`, `alert_resolved`, `alert_silenced`, `deployment_failed`; a plain string so a new kind cannot break an older client |
| `host_id` | `ULID \| null` | Additive to the plan's literal incident row — see [Additive contract members](#additive-contract-members) |
| `host_name` | string \| null | Additive to the plan's literal incident row — see [Additive contract members](#additive-contract-members) |
| `host` | string \| null | The computed mirror of `host_name`: the spelling the plan's incident shape and the dashboard `Incident` type use |
| `summary` | string | One human sentence assembled server-side; carries no credential or raw alert payload |
| `alert_id` | integer \| null | The alert instance the row links to, `null` for rows that did not come from an alert |

The timeline merges three sources: host availability boundaries (`host_status_events` —
every `down` interval, and an `up` interval only when it recovers from a `down` one), alert
transitions (`alert_events`) and failed deployments (`deployments` rows whose `finished_at`,
falling back to `started_at`, falls in the window). Each source has its own retention
window, stated in `docs/operations.md`, and deployments are kept for the shortest of the
three: `GET /api/v1/incidents` therefore refuses a window wider than **180 days** — a wider
one could only be answered with a timeline silently missing its failed deployments, which
reads as a complete one — with `422 invalid_range` and `details: {"max_days": 180}`. A
window of exactly 180 days is accepted.

The timeline is also bounded in rows: both `GET /api/v1/incidents` and
`SlaReportResponse.incidents` answer at most `app.services.sla.MAX_INCIDENTS` (1,000) rows
of the window — the newest rows. Each of the three sources is read newest-first up to that
bound and the merged list is cut to its newest 1,000, so a busier window is answered with
its recent end rather than refused — unlike the interval list above, which is refused
rather than shortened when a window holds too many — and the same window always answers the
same rows. A caller reading a returned timeline against the 180-day ceiling therefore
should not take it for every event of the window: an event older than the newest 1,000 rows
is not in the answer.

`deployment_failed` is the one kind whose reach is shorter than the rest: it comes from
`deployments`, kept for the shortest window (`docs/operations.md`), so such a row exists
only for an event inside the 180-day ceiling, while the host and alert kinds come from the
longer-retained tables.

### Host-action audit trail

`GET /api/v1/host-actions` answers a plain list of `HostActionRead` (`app.schemas.audit`;
TS `HostAction`): `{id, host_id, host_name, user_id, user_email, action, args_summary,
args_digest, result, error, started_at, duration_ms}`. `action` is the verb the service
wrote — `container.start`, `container.stop`, `container.restart`, `image.pull`,
`container.logs`, `terminal.session`, `logs.read`, `deploy.run`, `deploy.rollback` — and
stays a plain string so a new verb does not invalidate an older client. `args_summary` and `args_digest` are always present — both columns are NOT NULL and the
audit service is their only writer: the summary is a human-readable rendering capped at
500 characters by the column's CHECK constraint, and the digest the SHA-256 of the
canonical JSON of the arguments. No raw payload, command line or keystroke content is
stored or returned.
`host_name` is joined for display and may be `null` on the wire; `user_id` and
`user_email` are `null` for an action the platform originated; `duration_ms` is `null`
while the action is still running. `result` is `ok`, `error` or
`denied`, where `denied` records a refusal by the host-side allowlist — the proof the
control held rather than a failure of it.

## Additive contract members

The endpoint table in the plan fixes each response's literal members, and the persistence
contract fixes each table's columns. The implementation carries a number of members that
are additive to those literal lists. They are **kept**, not trimmed, because the
dashboard contract consumes them or because an endpoint cannot honour its own request
body without them — the silence reason, the deploy and rollback idempotency keys. This
section is their record: each row names the pydantic model or ORM column and the
dashboard type (`frontend/src/api/types.ts`) that carry the member, so the plan's shape,
the pydantic contract and the dashboard type state the same member under the same name
and type.

No additive member replaces or renames a member the plan names. Where the plan and the
implementation use two spellings of one value, both are emitted from the one stored value
and the relation is stated below (`IncidentRead.host_name` with its computed `host`
mirror).

| # | Additive member | Wire type | Declared in | Provenance and why it is kept |
|---|---|---|---|---|
| 1 | `HealthReport.static_bundle` | required `HealthComponent` `{ok, detail}` | `app.schemas.system.HealthReport` · TS `HealthReport` | Additive to the plan's four-component health shape. Reports whether the built dashboard bundle was found at the path the backend serves it from, so an operator reads an API that answers while the SPA is missing. The backend serves the SPA's production build (plan §0.3.1, §0.5.5) without the plan naming it as a health component |
| 2 | `UserRead.created_at` | required `UtcDatetime` | `app.schemas.users.UserRead` · TS `User` | `users.created_at` in the column contract; omitted from the plan's literal user row. Shown as the account's creation time in user administration |
| 3 | `IncidentRead.host_id` | `ULID \| null` | `app.schemas.reports.IncidentRead` · TS `Incident` | Additive to the plan's `{at, kind, host, summary, alert_id}`. Ties a timeline row to `hosts.id` so the timeline can be filtered per host |
| 4 | `IncidentRead.host_name` | `string \| null` | `app.schemas.reports.IncidentRead` · TS `Incident` | Additive to the plan's incident row; the stored `hosts.name` the incident names. The model also emits the computed `host` mirror — the spelling the plan's shape uses — from this one value, so the two spellings cannot drift; the dashboard type declares both |
| 5 | `ServiceRead.status` | `ok` \| `degraded` \| `down` \| `unknown`, default `unknown` | `app.schemas.services.ServiceRead` · TS `Service` | Additive inside the nested service object; the plan's services row places `status` at the outer level only, and the service table renders the nested object alone. Read from the service's latest `services_health_events` row; `ServiceWithStatus.status` repeats the same value from the same read |
| 6 | `ServiceRead.ports` | `integer[]` (each a listening port, 0–65535, as the report's `ListeningPort.port` validates it), default `[]` | `app.schemas.services.ServiceRead` · TS `Service` | Additive to the plan's literal service shape. The listening sockets the agent reported for the service, taken from the report's `listening_ports` inventory (§0.4.2); not a stored column, because a stored copy would outlive the process that held the socket |
| 7 | `SlaReportResponse.window` | required closed `SlaWindow` `{from, to}` of `UtcDatetime` | `app.schemas.reports.SlaWindow` · TS `SlaWindow` | Additive to the plan's `{per_host, fleet, incidents}`. Echoes the window exactly as the server resolved it, so a relative request is answered with concrete instants the client can display and re-request; a report that named no window is rejected rather than serialised as an empty object |
| 8 | `SlaReportResponse.target` | number, default `99.9` | `app.schemas.reports.SlaReportResponse` · TS `SlaReportResponse` | Additive to the plan's report shape. Echoes the `target` the request named (the endpoint's own query parameter); `hosts_below_target` and each host row's `meets_target` are judged against it |
| 9 | `TopologyResponse.stale` | boolean, default `false` | `app.schemas.topology.TopologyResponse` · TS `TopologySnapshot` | Additive to the plan's `{nodes, links, generated_at}`. True when the 30-second refresh failed and the previous in-memory snapshot is being served, so the screen says so instead of showing an empty fleet (§0.7.4). Distinct from `TopologyNode.stale`, which marks one host that stopped reporting |
| 10 | `WorkersHealth.jobs` | `WorkerStatus[]`, default `[]`; each `{job, last_run_at, last_error}` | `app.schemas.system.WorkersHealth` · TS `WorkersHealth` | Additive to the plan's `workers` component. Every background job's last outcome — the eight scheduled loops, the two ingest stages (`ingest_evaluation`, `ingest_discovery`) and the `notifications` dispatcher job — so every job's failure is visible in `GET /api/v1/system/health` (§0.7.4, §0.14.2). `workers.ok` is `false` whenever any job's `last_error` is set. For `notifications`, `last_error` is the dispatcher's detail sentence when its report is not `ok` and `last_run_at` is its most recent failure time; for an ingest stage it is the redacted text of its last savepoint failure, published for three minutes after that failure. The field is `job` on the wire; `name` is accepted as a validation alias |
| 11 | `HostSummary.labels` | `Record<string, string>` | TS `HostSummary` · `models.py` `HostLabel` (`host_labels`) | The column contract's only home for host labels; omitted from the plan's literal fleet-list row. The host scope selector, the label chips and the `?label=` filter all read this one table |
| 12 | `HostSummary.agent_version` | `string \| null` | TS `HostSummary` · `models.py` `Host.agent_version` | `hosts.agent_version` in the column contract, reported in every agent report (§0.4.2); omitted from the plan's literal fleet-list row. Shows the agent build each host runs |
| 13 | `DeploymentTarget.compose_file` | `string \| null` | TS `DeploymentTarget` · `models.py` `DeploymentTarget.compose_file` | `deployment_targets.compose_file` in the column contract; omitted from the plan's literal target list. The file the compose restart argv names: `docker compose -f <compose_file> up -d --no-deps <service>` (§0.4.3). `DeploymentTargetCreateRequest.compose_file` is optional |
| 14 | `AlertInstance.silence_reason` | `string \| null` | TS `AlertInstance` · `models.py` `AlertInstance.silence_reason` | `alert_instances.silence_reason` in the column contract (§0.7.2); the entity summary in §0.4.4 omits it. Without it `POST /api/v1/alerts/{id}/silence` could not persist the `reason` its own request body carries, and the instance could not return it |
| 15 | `job_runs.id` | bigint identity primary key — persistence only, no endpoint exposes it | `models.py` `JobRun.id` | Additive to the plan's `job_runs (job, run_key unique, started_at, finished_at, result)`. Gives the retention worker a single-column key for its bounded `DELETE … WHERE id IN (SELECT id … LIMIT 10000)` batches; `(job, run_key)` stays unique as the idempotency key |
| 16 | `DeploymentCreateRequest.request_id` | required string | TS `DeploymentCreateRequest` | Additive to the plan's `{host_id, target_id, ref?}`. The idempotency key deploy is required to have (§0.1.1): a caller generates it once per submit and reuses it on retry, so a retried request cannot restart a service twice. Recorded in `job_runs` (`job='deployment'`, `run_key=<request_id>`) |
| 17 | `RollbackRequest.request_id` | optional string | TS `RollbackRequest` | Additive to the plan's empty rollback request. The same idempotency key for a rollback; when the field or the whole body is omitted the backend derives `rollback:<id>` from the deployment being rolled back, so the endpoint still accepts an empty body |
| 18 | `MetricSeries.field` | required `string` | `app.schemas.metrics.MetricSeries` · TS `MetricSeries` | Additive to the plan's literal `{tag, points}` series shape (§0.7.3). The InfluxDB `_field` the series was grouped by, echoed on the wire: one tag tuple answers one series per field, so the five fields of a cpu read (`usage_user`, `usage_system`, `usage_idle`, `usage_iowait`, `usage_steal`) would otherwise share the identical `{"cpu": "cpu-total"}` tag with nothing to tell them apart. `tag` keeps only the family's tag columns, `host_id` stays out, and the series ordering (field, then tag values) is unchanged |
| 19 | `ContainerLogFrame.reason` | `string \| null`, default `null` | `app.schemas.containers.ContainerLogFrame` · TS `ContainerLogFrame` | Additive to the plan's `{type: "log", line}` frame shape (§0.7.3). Says why an `end` frame closed the stream, mirroring `LogTailFrame.reason` on `WS /api/v1/logs/tail`; the dashboard's end variant declares `reason: string` and `ContainerLogDrawer` words its close sentence from it, falling back to the generic sentence when it is absent |
| 20 | `AlertInstance.value` | `number \| null` | `app.schemas.alerts.AlertInstanceRead` · TS `AlertInstance` | `alert_rule_state.last_value` is the only stored copy — `alert_instances` has no `value` column — and the service fills the instance's `value` from it: the breaching value while the alert is open, `null` when the instance was resolved and the state row has moved on to a later evaluation. Kept because the plan's alert shape and the dashboard type carry the observed value (§0.4.6, §0.10.2) |
| 21 | `ContainerLogFrame.dropped` | `integer \| null`, default `null` | `app.schemas.containers.ContainerLogFrame` · TS `ContainerLogFrame` | Additive to the plan's `{type: "log", line}` frame shape (§0.7.3). The "N lines dropped" notice the plan's backpressure rule requires (§0.4.5): a `log` frame carrying `dropped` and no `line`, emitted ahead of the next line — or of the `end` frame — for the lines the host stream's bounded queue discarded while the browser was paused, mirroring `LogTailFrame.dropped` on `WS /api/v1/logs/tail`. `ContainerLogDrawer` adds the count to the tally its notice renders for the lines its own buffer trim discarded, so one notice accounts for both; an `end` frame excludes the member |
| 22 | `AlertInstance.breach_count` | `integer \| null` | `app.schemas.alerts.AlertInstanceRead` · TS `AlertInstance` | `alert_rule_state.breach_count` is the only stored copy — `alert_instances` has no `breach_count` column — and the service fills the instance's `breach_count` from it: the consecutive breaching evaluations the evaluator counted for the instance's `(host_id, rule_id, target)` triple while the alert is open (§0.4.6, §0.7.2), `null` when the instance was resolved — recovery resets the count to 0 — or when no state row exists, never a fabricated `0`. Kept because the alert queue shows a per-instance breach count and the dashboard type carries the member beside `value` |
| 23 | `HostSummary.token_last_four` | `string \| null` | `app.schemas.hosts.HostRead` · TS `HostSummary` | `host_tokens.last_four` in the column contract (§0.7.2); omitted from the plan's literal fleet-list row (§0.7.3). The last four characters of the host's agent token, which the Settings screen shows as "host tokens (last four, created, revoked)" (§0.7.5). Never the argon2id digest and never the plaintext token; `null` when the host has no `host_tokens` row or the response's projection does not read the table |
| 24 | `HostSummary.token_created_at` | `UtcDatetime \| null` | `app.schemas.hosts.HostRead` · TS `HostSummary` | `host_tokens.created_at` in the column contract (§0.7.2); omitted from the plan's literal fleet-list row (§0.7.3). When the host's current token was created — rotation rewrites the row and its creation time (§0.4.2) — so the Settings screen can show the token's "created" value (§0.7.5); `null` when the host has no `host_tokens` row or the response's projection does not read the table |
| 25 | `HostSummary.token_revoked_at` | `UtcDatetime \| null` | `app.schemas.hosts.HostRead` · TS `HostSummary` | `host_tokens.revoked_at` in the column contract (§0.7.2); omitted from the plan's literal fleet-list row (§0.7.3). The instant the host's token was revoked, `null` while it is live — creation and rotation both leave it `null` (§0.4.2) — so the Settings screen can show the token's "revoked" value (§0.7.5); `null` when the host has no `host_tokens` row or the response's projection does not read the table |
| 26 | `SlaHostReport.incident_downtime_seconds` and `SlaFleetReport.incident_downtime_seconds` | number, default `0.0` | `app.schemas.reports.SlaHostReport`, `app.schemas.reports.SlaFleetReport` · backend-only: no dashboard type carries it | Additive to the plan's SLA report shape. §0.4.6 derives the report's downtime "from `alert_instances` overlapping the window", while the contractual `downtime_seconds` stays interval-derived (§0.4.4: contractual uptime is computed from `host_status_events`, and a host down with a silenced or absent alert still counts its downtime). This carries the alert-instance-derived figure beside it: per host, the seconds each counted, overlapping instance covers inside the window (`started_at` to `resolved_at` or the window end, clipped at both ends); on the fleet row, the sum of the per-host figures. Backend-only — the dashboard type is not changed and the screen keeps rendering `downtime_seconds` |
| 27 | `LogSourceRead.allowed_root` | required `string` | `app.schemas.hosts.LogSourceRead` · TS `LogSource` | `log_sources.allowed_root` in the column contract (§0.7.2); omitted from the plan's literal log-source row (§0.7.3, which lists `{id, name, path, enabled, last_seen_size}`). The root `app.security.allowlist.validate_log_path` confines `path` to and the agent re-checks before opening a file; echoed on the wire because the dashboard's edit form shows the root a source is saved against. Not a secret — the create request body carries the same value — and no response member is derived from it |

### Notes on individual members

- **`IncidentRead.host_name` and `host`.** The plan's incident row spells the display name
  `host`; the pydantic model names the stored value `host_name` for symmetry with
  `SlaHostReport.host_name` and emits `host` as a computed mirror of it. A client reading
  either spelling gets the same value, and the two cannot disagree because one value is
  stored. The dashboard's `Incident` type declares `host_id`, `host_name` and `host`.
- **`ServiceRead.status` and `ServiceWithStatus.status`.** Both are filled from one read
  of the service's latest health event, so the nested and outer values cannot disagree.
- **`WorkersHealth.jobs`.** `GET /api/v1/system/health` must build `workers` as a
  `WorkersHealth` — a bare `HealthComponent` is rejected by `HealthReport`, which is how
  the jobs list is kept from being dropped. `WorkerStatus.last_error` is the last failure
  text after the settings redaction filter, so a worker that failed against a
  credential-bearing URL shows the reason and never the credential. The `notifications`
  job is composed in `app.workers.scheduler.status()` from
  `app.services.notifications.health()`, so `GET /healthz` and
  `GET /api/v1/system/health` publish the dispatcher's state from one call: the
  dispatcher has no tick, so its `last_run_at` is the most recent failure time and its
  `last_error` is the report's detail sentence when the report is not `ok`. The two
  ingest stages are composed there the same way from `app.services.ingest.failure_report()`,
  so a stage that failed inside its savepoint within the last 180 seconds is published
  with its job name and redacted error, turning `workers.ok` false with
  `failing jobs: ingest_evaluation` or `failing jobs: ingest_discovery` in `detail`.
- **`DeploymentCreateRequest.request_id` / `RollbackRequest.request_id`.** Idempotency
  rows live in `job_runs`; no request id is stored on the `deployments` row, and a
  rollback is its own `deployments` row with `kind='rollback'`.
- **`job_runs.id`.** Persistence-only: it is not a field of any response body, and no
  endpoint accepts or returns it.
- **`MetricSeries.field`.** Always present on a series a metrics read emits: the route
  groups query records by `_field` together with the family's tag columns, so the member
  echoes the grouping key rather than a value a caller supplied. It is never inside `tag`,
  which stays the family's InfluxDB tag set.
- **`ContainerLogFrame.reason`.** Present as a string on an `end` frame the container-log
  socket sends; `null` when a frame carries no reason (any `log` frame, and an `end` frame
  whose emitter named none). The model declares no cross-field rule, so the emitter's
  contract — `line` is `null` on `end` — is not enforced by an extra validator.
- **`ContainerLogFrame.dropped`.** Carried on a coalesced `log` frame only and counted as
  the growth of `StreamHandle.dropped` since the previous notice, never the cumulative
  total, so no line is reported twice: the relay keeps its own reported baseline and sends
  one `{"type": "log", "dropped": N}` frame ahead of the line that follows the gap, or
  ahead of the `end` frame when drops are outstanding as the stream ends. The frame omits
  `line` (`exclude_none`), which is why the dashboard's `log` variant declares
  `line: string | null` and its parser reads an absent line as `null`; the `end` frame
  excludes the member so its published `{type, line: null, reason}` shape is unchanged.
- **`HostSummary.token_last_four`, `token_created_at` and `token_revoked_at`.** The three
  are read as correlated scalar subqueries over the host's one `host_tokens` row
  (`host_id` is unique, §0.7.2), so `GET /api/v1/hosts`, `GET /api/v1/hosts/{id}` and
  `PATCH /api/v1/hosts/{id}` each stay a single statement with no N+1, and `POST
  /api/v1/hosts` answers the values it wrote on the row — the minted token's last four,
  the instant written to `created_at`, and a `null` revocation. They carry the stored last
  four characters and the two timestamps only: the argon2id digest is never selected, so
  no response member can carry it. A host with no `host_tokens` row reads `null` for all
  three, and the `HostRead` embedded in an alert response is built from the host row alone
  and leaves them `null`.

### Pydantic contract to dashboard type

The mapping from each pydantic model to the dashboard type that consumes it. Types named
`…Response` without a module in the right-hand column — `UserResponse`, `HostResponse`,
`LogSourceResponse`, `ServiceCheckResponse`, `AlertRuleResponse`,
`AlertRuleOverrideResponse`, `AlertInstanceResponse` — are the single-object wrappers the
dashboard declares in `frontend/src/api/queries.ts`; every other dashboard type lives in
`frontend/src/api/types.ts`.

| Pydantic model (`backend/app/schemas/`) | Dashboard type (`frontend/src/api/types.ts`, wrappers in `queries.ts`) |
|---|---|
| `auth.LoginRequest`, `auth.TokenResponse`, `auth.MeResponse` | `LoginRequest`, `LoginResponse`, `AuthUser` |
| `auth.TicketResource`, `auth.TicketRequest`, `auth.TicketResponse` | `TicketResource`, the `{resource, params}` body (`params: TicketParams`), `StreamTicket` |
| `auth.StreamEnvelope`, `auth.SubscribeMessage` | `StreamEnvelope`, `StreamClientMessage` |
| `users.UserRead`, `users.UserCreate`, `users.UserUpdate`, `users.UserResponse` | `User`, `UserCreateRequest`, `UserUpdateRequest`, `UserResponse` |
| `hosts.HostRead`, `hosts.HostCreate`, `hosts.HostUpdate`, `hosts.HostResponse` | `HostSummary`, `HostCreateRequest`, `HostUpdateRequest`, `HostResponse` |
| `hosts.HostDetail`, `hosts.HostLatestMetrics`, `hosts.HostCreated`, `hosts.AgentTokenResponse` | `HostDetailResponse`, `HostLatestMetrics`, `HostCreated`, `AgentTokenResponse` |
| `hosts.LogSourceRead`, `hosts.LogSourceCreate`, `hosts.LogSourceUpdate`, `hosts.LogSourceResponse` | `LogSource`, `LogSourceCreateRequest`, `LogSourceUpdateRequest`, `LogSourceResponse` |
| `hosts.ServiceCheckRead`, `hosts.ServiceCheckCreate`, `hosts.ServiceCheckUpdate`, `hosts.ServiceCheckResponse` | `ServiceCheck`, `ServiceCheckCreateRequest`, `ServiceCheckUpdateRequest`, `ServiceCheckResponse` |
| `metrics.MetricResponse`, `metrics.MetricSeries` | `MetricResponse`, `MetricSeries` |
| `containers.ContainerPort`, `containers.ContainerRead`, `containers.ContainerActionRequest`, `containers.ContainerActionResponse` | `ContainerPort`, `Container`, `ContainerAction`, `ContainerActionResponse` |
| `containers.ImagePullRequest`, `containers.ImagePullFrame`, `containers.ContainerLogFrame` | the `{reference}` pull body (`queries.ts`), `ImagePullFrame`, `ContainerLogFrame` |
| `logs.LogEntryRead`, `logs.LogSearchResponse`, `logs.LogTailFrame` | `LogEntry`, `LogSearchResponse`, `LogTailFrame` |
| `alerts.ChannelConfig`, `alerts.AlertRuleCreate`, `alerts.AlertRuleUpdate`, `alerts.AlertRuleRead` | `ChannelConfig`, `AlertRuleCreateRequest`, `AlertRuleUpdateRequest`, `AlertRule` |
| `alerts.AlertRuleResponse`, `alerts.AlertRuleWithOverrides` | `AlertRuleResponse`, `AlertRuleWithOverrides` |
| `alerts.AlertRuleOverridePut`, `alerts.AlertRuleOverrideRead`, `alerts.AlertRuleOverrideResponse` | `AlertRuleOverridePutRequest`, `AlertRuleOverride`, `AlertRuleOverrideResponse` |
| `alerts.AlertInstanceRead`, `alerts.AlertInstanceResponse`, `alerts.AlertWithContext` | `AlertInstance`, `AlertInstanceResponse`, `AlertWithContext` |
| `alerts.AlertAckRequest`, `alerts.AlertResolveRequest`, `alerts.AlertSilenceRequest` | `AlertAckRequest`, `AlertResolveRequest`, `AlertSilenceRequest` |
| `services.ServiceRead`, `services.ServiceWithStatus`, `services.ServiceHealthResponse` | `Service`, `ServiceWithStatus`, `ServiceHealthResponse` |
| `services.ServiceHealthEventRead`, `services.ServiceProbeResult` | `ServiceHealthEvent`, `ServiceProbeResult` |
| `topology.TopologyResponse`, `topology.TopologyNode`, `topology.TopologyLink` | `TopologySnapshot`, `TopologyNode`, `TopologyLink` |
| `deployments.DeploymentTargetCreate`, `deployments.DeploymentTargetRead` | `DeploymentTargetCreateRequest`, `DeploymentTarget` |
| `deployments.DeploymentCreate`, `deployments.DeploymentRead`, `deployments.DeploymentAccepted` | `DeploymentCreateRequest`, `Deployment`, `DeploymentAccepted` |
| `deployments.RollbackRequest`, `deployments.RollbackResponse`, `deployments.DeploymentStreamFrame` | `RollbackRequest`, `RollbackResponse`, `DeploymentStreamFrame` |
| `uptime.UptimeResponse`, `uptime.UptimeTotals`, `uptime.AvailabilityIntervalRead` | `UptimeResponse`, `UptimeTotals`, `AvailabilityInterval` |
| `reports.IncidentRead` | `Incident` |
| `reports.SlaReportResponse`, `reports.SlaHostReport`, `reports.SlaFleetReport`, `reports.SlaWindow` | `SlaReportResponse`, `SlaHostReport`, `SlaFleetReport`, `SlaWindow` |
| `system.HealthReport`, `system.WorkersHealth`, `system.WorkerStatus` | `HealthReport`, `WorkersHealth`, `WorkerStatus` |
| `system.ChannelStatus`, `system.EmailChannelStatus`, `system.SlackChannelStatus` | `ChannelStatus`, `EmailChannelStatus`, `SlackChannelStatus` |
| `audit.HostActionRead` | `HostAction` |
| `terminals.TerminalSessionRequest`, `terminals.TerminalSessionResponse` | `TerminalSessionRequest`, `TerminalSession` |
| `terminals.TerminalClientFrame`, `terminals.TerminalServerFrame` | `TerminalClientFrame`, `TerminalServerFrame` |
| `common.ErrorEnvelope`, `common.ErrorDetail` | `ApiErrorEnvelope`, `ApiErrorBody` |
| `common.HealthComponent` | `HealthComponent` |
| `common.Paginated` | the `{items, next_cursor}` page body the dashboard types as `LogSearchResponse` |
| `deployments.DeploymentTargetResponse` | none: the dashboard reads targets and never creates one, so no dashboard type consumes the wrapper |
| `agent.*` (report, log batch, frame envelope and inventory models) | none: the agent's own contract, read by the Go agent (`agent/internal/collector`, `agent/internal/channel/frames.go`) |

## Streaming endpoints

The routers publish six WebSocket routes in all: the agent control channel, the four
dashboard sockets tabulated here, and the deployment progress socket described after the
table. (Plan §0.3.3 counts "four browser WebSocket endpoints (0.7.3 lists five …)" while
§0.7.3's own endpoint table also lists `/api/v1/deployments/{id}/stream`; this section
documents every WebSocket route the routers implement — six — so the count is settled
here.) The dashboard sockets authenticate with a single-use `?ticket=` (a browser cannot
set a request header); the agent control channel authenticates with its agent token.
Heartbeats and close codes are fixed per surface:

| Endpoint | Transport | Inbound messages | Outbound messages | Heartbeat | Close semantics |
|---|---|---|---|---|---|
| `/api/v1/agent/channel` | WSS, agent-initiated, `Authorization: Bearer <agent_token>` + `X-Fleetview-Host-Id` | `hello`, `ping`, `response`, `stream.data`, `stream.end`, `stream.error` | `request`, `stream.open`, `stream.ack`, `config.sync`, `pong` | Server pings at the WebSocket protocol level every 20 s and closes the socket when the agent has not answered within 10 s; at the application layer the agent's `ping` is answered with `pong` | `1001` on backend shutdown (agent reconnects with backoff), `1008` on auth failure (agent stops and logs, no retry storm), `1011` on protocol error |
| `/api/v1/stream` | WSS, dashboard, `?ticket=` | `subscribe`, `unsubscribe`, `ping` | Envelope below | Server ping 25 s (the ASGI server's protocol-level ping; the writer's 25 s wait is a wake-up cadence and sends no frame of its own) | `1000` on user logout, `1012` on backend restart (client reconnects and resubscribes), `4401` on a missing, expired or already-used ticket, `4403` when the ticket was minted for another user |
| `/api/v1/terminals/{session_id}` | WSS, dashboard | `input`, `resize`, `pause`, `resume`, `close` | `data`, `exit`, `closed` | uvicorn's protocol-level ping every 20 s; the agent reaps a PTY after 30 s without frames | `1000` on normal exit, `1001` when the host or agent restarts, `4408` on session expiry, `4401` on an invalid or used ticket, `4403` when the ticket or session belongs to another user, `1011` on an agent error the browser can do nothing about |
| `/api/v1/hosts/{id}/containers/{cid}/logs` | WSS, dashboard | `pause`, `resume`, `close` | `log` frames, `end` | uvicorn's protocol-level ping every 20 s | `1000` on stream end, container stop or client close, `1001` when the agent goes away, `1011` on an unexpected failure |
| `/api/v1/logs/tail` | WSS, dashboard | `pause`, `resume` | `log` batches | uvicorn's protocol-level ping every 20 s | `1000` on client close or source removal, `1011` on an unexpected failure |

The deployment progress socket, `WS /api/v1/deployments/{id}/stream` (`operator+`, in the
endpoint table above), carries `{type: "output", line, stream: "stdout"|"stderr"}` and
`{type: "status", status, to_sha?}` frames. The plan fixes no ticket `resource` for it, so
it authenticates with a ticket minted for `resource: "stream"` and re-checks the `operator`
role at the handshake — a viewer's ticket is refused `4403`. A missing, spent or expired
ticket is refused `4401`; an id that names no deployment closes the accepted socket with
`4404`; the socket closes `1000` after the terminal `status` frame. Its heartbeat is the
server's protocol-level WebSocket ping every 20 s, so no frame beyond the two above is
ever sent.

### `/api/v1/stream` envelopes

One envelope shape on the dashboard stream:

```json
{"v": 1, "type": "host.status", "topic": "fleet", "ts": "2026-05-04T10:15:30Z", "seq": 42, "data": {}}
```

`v` is the envelope version (1), `seq` is per-connection and monotonic, and `topic` is
one of `fleet`, `alerts`, `host:<host_id>` or `deploy:<deployment_id>`. A subscriber
sends `{"action": "subscribe", "topics": [...]}`,
`{"action": "unsubscribe", "topics": [...]}` or `{"action": "ping"}`; the server rejects
an unknown host id, caps a connection at 50 topics and drops topics the session's role
cannot see.

| `type` | `data` members | Emitted when |
|---|---|---|
| `host.status` | `host_id`, `status`, `since` | A host's liveness or lifecycle state changed; `since` is the instant the new state began |
| `host.metric_summary` | `host_id`, `cpu_percent`, `mem_percent`, `disk_percent`, `net_recv_bps`, `net_sent_bps` | A report's headline values landed; `cpu_percent` is `null` for a report whose cycle carried no CPU measurement |
| `alert.state` | `instance_id`, `host_id`, `rule_id`, `state`, `severity` | An alert instance changed state |
| `alert.event` | `instance_id`, `host_id`, `event_type`, `at` | A transition was appended to the incident timeline |
| `service.health` | `service_id`, `signature`, `status`, `latency_ms` | A discovered service's health changed; the host is the envelope topic `host:<host_id>` and the instant is the envelope `ts`, and `latency_ms` is `null` when the probed path measured none |
| `deployment.status` | `deployment_id`, `host_id`, `status`, `to_sha`, `rollback_of` (optional, rollback-start only) | A deployment or rollback changed status; `to_sha` is always published and is `null` until a commit lands, and `rollback_of` is present on the rollback-start envelope alone |
| `action.result` | `host_id`, `action`, `audit_id`, `result` | An operator action against a host finished |
| `stream.lagged` | `dropped`, `topics` | A subscriber's bounded queue overflowed; the client must refetch the named topics |

A `service.health` payload carries neither `host_id` nor a timestamp: the changed host is
the envelope's `topic` (`host:<host_id>`) and the instant is the envelope's `ts`, and
`latency_ms` is `null` on the paths that probe no latency. A `deployment.status` payload
adds `rollback_of` on the rollback-start envelope alone — the `deployments.id` of the
deployment the rollback reverses, never `null` — and omits the member on the deploy-start
and status-transition envelopes; `to_sha` is published on every `deployment.status`
envelope, `null` until a commit lands.

Every subscriber has a bounded queue of 1,000 messages; on overflow the oldest are dropped
and a `stream.lagged` envelope tells the client to refetch, so a slow browser cannot grow
server memory.

## Agent endpoints and the control channel

Agent routes live under `/api/v1/agent/*`, accept only an agent token plus
`X-Fleetview-Host-Id`, and can only submit reports and logs and hold the control channel.
A mismatched or revoked token is `401`, is counted, and five failures revoke the token
and mark the host `auth_failed`. A host an administrator has disabled is refused the same
`401` — and the channel handshake the same `1008` close — before the token is verified;
that refusal is not counted, and the token row is left intact so `disabled: false`
resumes the same token.

### `POST /api/v1/agent/reports`

Answers `202 Accepted` with `{"accepted": true, "duplicate": false}` (`ReportAck`).
Reports are idempotent on `(host_id, sequence)`: a duplicate report skips **evaluation**
only — it cannot advance a breach count twice — while its samples are still written at
their original `collected_at`, because after a storage outage the retry is the only chance
that window has of reaching the store. Limited to 10 reports per minute per host.

The request is refused in the closed error vocabulary above: `401` for a refused agent
credential, `403` for a report naming a host other than the one the agent token
authenticates, `422 validation_error` for a body that fails validation, `429` with
`Retry-After` once the limit above is spent, and `503 storage_unavailable` when a store
cannot take the work — PostgreSQL unreachable for the credential lookup, the claim, the
evaluation, the host row or the commit, or InfluxDB unable to take the report's samples.
On a `503` the agent keeps the report and retries it, and the retried samples are still
written at their original `collected_at`. A sample the store rejects permanently is `422
validation_error` instead, which the agent does not retry.

The body is `AgentReport` (`app.schemas.agent`), open to unknown fields (`extra="ignore"`):

| Field | Type | Notes |
|---|---|---|
| `schema_version` | integer | Must be `1`; any other value is rejected |
| `host_id` | `ULID` | The host the agent token authenticates (`X-Fleetview-Host-Id`); a report naming another host is refused |
| `sequence` | integer ≥ 0 | Monotonic per host; the idempotency key with `host_id` |
| `collected_at` | `UtcDatetime` | Host-side sample time; stored shifted by `clock_offset_ms` |
| `interval_seconds` | integer 1–3600, default 30 | The interval the agent actually used |
| `clock_offset_ms` | integer −2147483648 to 2147483647, default 0 | Host clock offset, bounded to the int32 range of the `hosts.clock_offset_ms` column that stores it whole, so a value past that range is refused `422`; beyond 60 s it drives the `clock_skew` warning |
| `agent_version` | string, max 64 | Stored on the host |
| `metrics` | `MetricsBlock` | `cpu`, `mem`, `disk[]`, `net[]` |
| `inventory` | `InventoryBlock` | Host facts below |
| `services` | `ServiceSignalIn[]` | Discovered services with the ports they hold and their check results |
| `spool_dropped` | integer ≥ 0, default 0 | Reports the agent dropped from its bounded spool since the previous accepted report |

`MetricsBlock`: `cpu` is `CpuMetrics` `{usage_user, usage_system, usage_idle, usage_iowait,
usage_steal}` (percent 0–100; `usage_total` is deliberately absent — it is derived as
`100 − usage_idle` at evaluation, never stored twice) and is absent on a report whose cycle
carried no CPU measurement — an agent start or restart, backwards counters, an unreadable
`/proc/stat` — rather than published as a zero idle share that would derive into 100% busy;
`mem` is `MemMetrics`
`{used_percent, used_bytes, available_bytes, total_bytes, cached_bytes, swap_used_percent}`;
`disk` is `DiskMetrics[]` `{device, path, fstype, used_percent, used_bytes, free_bytes,
total_bytes, inodes_free}`; `net` is `NetMetrics[]` `{interface, recv_bps, sent_bps,
recv_errors, sent_errors}`.

`InventoryBlock`: `hostname`, `fqdn`, `os`, `kernel`, `arch`, `boot_time`,
`uptime_seconds`, `load1`, `load5`, `load15` (the host's load averages, defaulting to
`0.0` when the agent omits them), `interfaces[]` (`InterfaceInfo`), `listening_ports[]`
(`ListeningPort` `{protocol, address, port, pid?, process?}`), `connections[]`
(`ConnectionInfo` `{protocol, local_address, local_port, remote_address, remote_port,
state, pid?, process?}`), `processes[]` (`ProcessInfo`), `units[]` (`SystemdUnit`),
`containers[]` (`ContainerInfo`), `log_sources[]` (`LogSourceInfo`), `systemd` (false
on a host without systemd, whose unit list is then empty), and `container_runtime_error`
(the stable code `runtime_unavailable` when the agent could not reach the host's Docker
daemon, `null` or absent otherwise — including a host with no containers — so a reader
can tell an unreachable daemon from an empty host; plan 0.3.3).

`ServiceSignalIn` is `{signature, unit?, state, ports[], checks[]}` where each check is a
`ServiceCheckResult` `{name, status?, latency_ms?, detail?}`: `status` is `ok`,
`degraded`, `down` or `unknown`, defaulting to `unknown` so a check that did not run is
never read as `ok`; `latency_ms` is whole milliseconds (`integer | null`, `null` when no
attempt produced a measurement), the unit the agent's probe publishes and
`services_health_events.latency_ms` stores, so a fractional value is refused.

### `POST /api/v1/agent/logs`

The body is `AgentLogBatch` (`app.schemas.agent`):
`{schema_version, host_id, source_id, sent_at, dropped, lines}`. `source_id` is the integer
`log_sources.id` the batch belongs to — a JSON number, not the source name and not a
string; the agent's `log_sources[].id` configuration value carries the same id as a decimal
string and the batch ships it as an integer. `schema_version` must be a version the backend
supports (1), `host_id` is a ULID, `sent_at` is the agent's send instant, and `dropped`
counts the lines the agent's bounded ring discarded since the last accepted batch. Each
line is an `AgentLogLine` `{ts, level, message}` with `message` capped at 65,536
characters, matching the store-side cap. Limited to 60 batches per minute per host.

The answer is `202 Accepted` with no body. A `source_id` this host does not have, or one
that is disabled, is `404 not_found` — an agent writes only for a source its own host has
configured — a batch naming another host is `403`, a body that fails validation is `422
validation_error`, and the limit above answers `429` with `Retry-After`. A store that
cannot take the batch answers `503 storage_unavailable`: a missing day partition around
`log_entries` surfaces from the log store that way rather than as a silently dropped
batch, and a PostgreSQL outage anywhere in the source lookup, the insert or the commit
answers the same code. The agent keeps the batch and retries it on a `503`.

### `WS /api/v1/agent/channel`

The control channel carries one envelope shape with six fields (`AgentFrameEnvelope` in
`app.schemas.agent`; the executable side is `backend/app/agent_hub/protocol.py`, key-for-key
identical to `agent/internal/channel/frames.go`):

```json
{"id": "01JQ…", "type": "request", "payload": {}}
```

`type` and `payload` are always present; `id`, `stream_id`, `seq` and `error` are present
only when they carry a value — an unset field is omitted, never sent as `null`, so an
absent key reads as "not applicable to this frame". `error`, when present, is the stable
error code string on both sides (the agent's frame error marshals its code alone); the
decoder also accepts the `{"code", "message"}` object an earlier agent build sent and
normalises it to its code. `type` is a plain string on the model so an unknown frame type
still deserialises and can be answered, while the protocol layer's own vocabulary is
closed: inbound `hello`, `ping`, `response`, `stream.data`, `stream.end`, `stream.error`;
outbound `request`, `stream.open`, `stream.ack`, `config.sync`, `pong`. The largest frame
the backend decodes is 256 KB.

A `request` or `stream.open` frame names its operation in `payload.op`, drawn from a
closed allowlist — the API-side counterpart of the agent's verb allowlist, widened only
by a reviewed change on both sides. A `stream` operation opens a stream on a `stream.open`
frame carrying a `stream_id`; a `stream control` operation acts on that open stream and
travels on a `request` frame bound to its `stream_id`; a `request` operation is answered
once with a `response` frame:

| Operation | Group | What the host does |
|---|---|---|
| `docker.list`, `docker.inspect`, `docker.start`, `docker.stop`, `docker.restart` | request | One of the five single-response Docker calls |
| `docker.logs`, `docker.pull` | stream | Container logs and image-pull progress as a frame stream |
| `pty.open` | stream | Spawn the host PTY for a terminal session; its output streams back on `stream.data` frames, tagged with the `stream_id` and a per-stream `seq` |
| `pty.input`, `pty.resize`, `pty.close` | stream control | Keystrokes, window geometry and close for the open `stream_id` |
| `deploy.run`, `deploy.rollback` | stream | Git work and the configured service restart, with streamed output |
| `logs.read` | stream | Operator-initiated log backfill from a configured source |
| `probe.run` | request | On-demand health probe of a service |
| `stream.close` | stream control | End an open stream early; the agent's 30-second orphan reaper closes any stream whose pings have stopped, so an agent that does not know the op degrades safely |

A `config.sync` frame — its own frame type, not an operation — pushes host configuration
(log sources, deployment targets, service checks) to the agent, which persists it and
applies it on the next cycle without a restart. The frame's payload is the configuration
object itself, with top-level `log_sources`, `deployment_targets` and `service_checks`
keys — the object the agent applies and persists — never a wrapper object around it.

The agent validates every pushed path against its local `allowed_roots` and refuses
anything outside them, so a compromised control plane cannot turn the agent into a file
reader for arbitrary paths.

## Readiness probe

`GET /healthz` is unauthenticated, outside the versioned prefix, and answers with the same
per-component health shape so the container healthcheck reports database and storage
reachability separately. It answers `503` only when the database is unreachable, and never
carries a DSN, credential or token in its `detail`.

