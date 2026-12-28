/**
 * Contract tests for the dashboard wire contract in `src/api/types.ts`,
 * guarding five field sets against the backend schemas they mirror (AAP
 * §0.7.2/§0.7.3): `ApiErrorBody.details` is always an object, `Incident`
 * carries both spellings of the display host, `HostAction` keeps the two
 * NOT NULL argument columns non-null while `host_name` and `duration_ms` may be
 * null, `ServiceProbeResult` keeps `name` and `status` required while
 * `latency_ms` and `detail` may be null, and `LogSourceUpdateRequest` carries
 * exactly the two members the closed PATCH body accepts.
 *
 * The assertions are type-level only, so `npm run typecheck` (`tsc --noEmit`)
 * is what checks them; the test runner executes each as a no-op.
 */
import { describe, expectTypeOf, it } from 'vitest';

import type {
  ApiErrorBody,
  HostAction,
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
});
