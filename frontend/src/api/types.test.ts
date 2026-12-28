/**
 * Contract tests for the dashboard wire contract in `src/api/types.ts`,
 * guarding three field types against the backend schemas they mirror (AAP
 * §0.7.2/§0.7.3): `ApiErrorBody.details` is always an object, `Incident`
 * carries both spellings of the display host, and `HostAction` keeps the two
 * NOT NULL argument columns non-null while `host_name` and `duration_ms` may be
 * null.
 *
 * The assertions are type-level only, so `npm run typecheck` (`tsc --noEmit`)
 * is what checks them; the test runner executes each as a no-op.
 */
import { describe, expectTypeOf, it } from 'vitest';

import type { ApiErrorBody, HostAction, Incident } from './types';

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
});
