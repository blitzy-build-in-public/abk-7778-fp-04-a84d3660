/**
 * Contract tests for the dashboard wire contract in `src/api/types.ts`,
 * guarding seven field sets against the backend schemas they mirror (AAP
 * §0.7.2/§0.7.3): `ApiErrorBody.details` is always an object, `Incident`
 * carries both spellings of the display host, `HostAction` keeps the two
 * NOT NULL argument columns non-null while `host_name` and `duration_ms` may be
 * null, `ServiceProbeResult` keeps `name` and `status` required while
 * `latency_ms` and `detail` may be null, `LogSourceUpdateRequest` carries
 * exactly the two members the closed PATCH body accepts, `ImagePullFrame`
 * states the pull stream's `progress`, `done` and `error` frames with the
 * resolved digest on `done` (`backend/app/schemas/containers.py`), and
 * `AlertInstance` carries the observed `value` the control plane fills from
 * `alert_rule_state.last_value` (`backend/app/schemas/alerts.py`).
 *
 * The assertions are type-level only, so `npm run typecheck` (`tsc --noEmit`)
 * is what checks them; the test runner executes each as a no-op.
 */
import { describe, expectTypeOf, it } from 'vitest';

import type {
  AlertInstance,
  ApiErrorBody,
  HostAction,
  ImagePullFrame,
  Incident,
  LogSourceUpdateRequest,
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

  it('carries the observed value on an alert instance', () => {
    expectTypeOf<AlertInstance['value']>().toEqualTypeOf<number | null>();
  });

  it('states the pull stream frame set the control plane streams', () => {
    expectTypeOf<ImagePullFrame['type']>().toEqualTypeOf<'progress' | 'done' | 'error'>();
    expectTypeOf<keyof ImagePullFrame>().toEqualTypeOf<
      'type' | 'id' | 'status' | 'progress' | 'digest' | 'error'
    >();
    expectTypeOf<ImagePullFrame['digest']>().toEqualTypeOf<string | null | undefined>();
    expectTypeOf<ImagePullFrame['error']>().toEqualTypeOf<string | null | undefined>();
  });
});
