/**
 * Contract tests for the dashboard wire contract in `src/api/types.ts`,
 * guarding fourteen field sets against the backend models and payloads they
 * mirror (AAP §0.7.2/§0.7.3): `ApiErrorBody.details` is always an object,
 * `Incident` carries both spellings of the display host, `HostAction` keeps the
 * two NOT NULL argument columns non-null while `host_name` and `duration_ms`
 * may be null, `ServiceProbeResult` keeps `name` and `status` required while
 * `latency_ms` and `detail` may be null, `LogSourceUpdateRequest` carries
 * exactly the two members the closed PATCH body accepts, `ImagePullFrame`
 * states the pull stream's `progress`, `done` and `error` frames with the
 * resolved digest on `done` (`backend/app/schemas/containers.py`),
 * `AlertInstance` carries the observed `value` the control plane fills from
 * `alert_rule_state.last_value` and the `breach_count` it fills from
 * `alert_rule_state.breach_count`, both nullable because a resolved instance
 * carries neither (`backend/app/schemas/alerts.py`),
 * `HostStatusPayload` carries only the `host_id`, `status` and `since` the
 * `host.status` producer publishes (`backend/app/services/uptime.py`),
 * `ServiceHealthPayload` carries only the `service_id`, `signature`, `status`
 * and `latency_ms` the `service.health` producer publishes on topic
 * `host:<host_id>` (`backend/app/services/discovery.py`), and
 * `DeploymentStatusPayload` carries `to_sha` optional-nullable: its producer
 * always publishes the key and sends `null` when no commit was resolved
 * (`backend/app/services/deployments.py`), while an envelope that omits it
 * still validates, and carries `rollback_of` as the optional integer the
 * rollback-start envelope alone publishes (the `deployments.id` it reverses,
 * never null; the deploy-start and status-transition envelopes omit it),
 * `HostMetricSummaryPayload.disk_percent` is nullable because
 * `_metric_summary` publishes `max(..., default=None)` for a report whose host
 * carried no filesystem, and its `cpu_percent` is nullable because
 * `_metric_summary` publishes `null` for a report whose cycle carried no CPU
 * measurement (`backend/app/services/ingest.py`), and
 * `ContainerLogFrame` carries `dropped` optional-nullable beside a nullable
 * `line` for the coalesced-frame notice of AAP 0.4.5
 * (`backend/app/schemas/containers.py`), and `ContainerPort['type']` is the
 * open `string` the backend declares rather than a `tcp`/`udp` union, because
 * the daemon's protocol set can grow (`backend/app/schemas/containers.py`),
 * and `AlertWithContext['rule']['metric']` admits the system-owned `host.alive`
 * of the host-down rule while `AlertRule`, `AlertRuleCreateRequest` and
 * `AlertRuleUpdateRequest` stay on the four operator metrics
 * (`backend/app/schemas/alerts.py`).
 *
 * The assertions are type-level only, so `npm run typecheck` (`tsc --noEmit`)
 * is what checks them; the test runner executes each as a no-op.
 */
import { describe, expectTypeOf, it } from 'vitest';

import type {
  AlertInstance,
  AlertMetric,
  AlertRule,
  AlertRuleCreateRequest,
  AlertRuleMetric,
  AlertRuleUpdateRequest,
  AlertWithContext,
  ApiErrorBody,
  ContainerLogFrame,
  ContainerPort,
  DeploymentStatusPayload,
  HostAction,
  HostMetricSummaryPayload,
  HostStatus,
  HostStatusPayload,
  ImagePullFrame,
  Incident,
  LogSourceUpdateRequest,
  ServiceHealthPayload,
  ServiceProbeResult,
  ServiceStatus,
} from './types';

describe('dashboard wire contract', () => {
  it('types ApiErrorBody.details as an object that is never null', () => {
    expectTypeOf<ApiErrorBody['details']>().toEqualTypeOf<Record<string, unknown>>();
  });

  it('names both spellings of the Incident display host', () => {
    expectTypeOf<Incident['host_name']>().toEqualTypeOf<string | null>();
    expectTypeOf<Incident['host']>().toEqualTypeOf<string | null>();
  });

  it('types HostAction nullability to match the host_actions columns', () => {
    expectTypeOf<HostAction['host_name']>().toEqualTypeOf<string | null>();
    expectTypeOf<HostAction['args_summary']>().toEqualTypeOf<string>();
    expectTypeOf<HostAction['args_digest']>().toEqualTypeOf<string>();
    expectTypeOf<HostAction['duration_ms']>().toEqualTypeOf<number | null>();
  });

  it('mirrors the probe result contract field for field', () => {
    expectTypeOf<ServiceProbeResult['name']>().toEqualTypeOf<string>();
    expectTypeOf<ServiceProbeResult['status']>().toEqualTypeOf<ServiceStatus>();
    expectTypeOf<ServiceProbeResult['latency_ms']>().toEqualTypeOf<number | null>();
    expectTypeOf<ServiceProbeResult['detail']>().toEqualTypeOf<string | null>();
  });

  it('closes the log-source update body to enable, disable or repath', () => {
    expectTypeOf<keyof LogSourceUpdateRequest>().toEqualTypeOf<'enabled' | 'path'>();
  });

  it('carries the observed value and the breach count on an alert instance', () => {
    expectTypeOf<AlertInstance['value']>().toEqualTypeOf<number | null>();
    expectTypeOf<AlertInstance['breach_count']>().toEqualTypeOf<number | null>();
  });

  it('states the pull stream frame set the control plane streams', () => {
    expectTypeOf<ImagePullFrame['type']>().toEqualTypeOf<'progress' | 'done' | 'error'>();
    expectTypeOf<keyof ImagePullFrame>().toEqualTypeOf<
      'type' | 'id' | 'status' | 'progress' | 'digest' | 'error'
    >();
    expectTypeOf<ImagePullFrame['digest']>().toEqualTypeOf<string | null | undefined>();
    expectTypeOf<ImagePullFrame['error']>().toEqualTypeOf<string | null | undefined>();
  });

  it('pins the host.status payload to host_id, status and since', () => {
    expectTypeOf<keyof HostStatusPayload>().toEqualTypeOf<'host_id' | 'status' | 'since'>();
    expectTypeOf<HostStatusPayload['status']>().toEqualTypeOf<HostStatus>();
    expectTypeOf<HostStatusPayload['since']>().toEqualTypeOf<string>();
  });

  it('pins the service.health payload to service_id, signature, status and latency_ms', () => {
    expectTypeOf<keyof ServiceHealthPayload>().toEqualTypeOf<
      'service_id' | 'signature' | 'status' | 'latency_ms'
    >();
    expectTypeOf<ServiceHealthPayload['status']>().toEqualTypeOf<ServiceStatus>();
    expectTypeOf<ServiceHealthPayload['latency_ms']>().toEqualTypeOf<number | null>();
  });

  it('keeps deployment.status to_sha optional-nullable and its rollback-start rollback_of optional', () => {
    expectTypeOf<keyof DeploymentStatusPayload>().toEqualTypeOf<
      'deployment_id' | 'host_id' | 'status' | 'to_sha' | 'rollback_of'
    >();
    expectTypeOf<DeploymentStatusPayload['to_sha']>().toEqualTypeOf<string | null | undefined>();
    expectTypeOf<DeploymentStatusPayload['rollback_of']>().toEqualTypeOf<number | undefined>();
  });

  it('admits a null disk_percent and cpu_percent on the metric summary payload', () => {
    expectTypeOf<HostMetricSummaryPayload['disk_percent']>().toEqualTypeOf<number | null>();
    expectTypeOf<HostMetricSummaryPayload['cpu_percent']>().toEqualTypeOf<number | null>();
  });

  it('states the container log frames, including the coalesced dropped count', () => {
    expectTypeOf<ContainerLogFrame['type']>().toEqualTypeOf<'log' | 'end'>();
    expectTypeOf<Extract<ContainerLogFrame, { type: 'log' }>['line']>().toEqualTypeOf<string | null>();
    expectTypeOf<Extract<ContainerLogFrame, { type: 'log' }>['dropped']>().toEqualTypeOf<
      number | null | undefined
    >();
  });

  it('types ContainerPort.type as the open string the backend declares', () => {
    expectTypeOf<ContainerPort['type']>().toEqualTypeOf<string>();
  });

  it('admits host.alive only on an alert row rule, keeping operator rules on the four metrics', () => {
    expectTypeOf<AlertRuleMetric>().toEqualTypeOf<
      | 'cpu.usage_total'
      | 'mem.used_percent'
      | 'disk.used_percent'
      | 'process.present'
      | 'host.alive'
    >();
    expectTypeOf<AlertWithContext['rule']['metric']>().toEqualTypeOf<AlertRuleMetric>();
    expectTypeOf<AlertRule['metric']>().toEqualTypeOf<AlertMetric>();
    expectTypeOf<AlertRuleCreateRequest['metric']>().toEqualTypeOf<AlertMetric>();
    expectTypeOf<AlertRuleUpdateRequest['metric']>().toEqualTypeOf<AlertMetric | undefined>();
  });
});
