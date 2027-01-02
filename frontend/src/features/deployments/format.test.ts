/**
 * Contract tests for the shared deployment time formatters
 * (`frontend/src/features/deployments/format.ts`; AAP 0.7.5, 0.14.2).
 *
 * The progress panel, the history table and the host tab's current-commit card
 * all describe the same deployment record, so both values they print — how long
 * the run took and when it started — come from this one module. The cases below
 * pin its policy:
 *
 * 1. Duration: a span under one second is `"<1s"` rather than `"0s"`; whole
 *    seconds are truncated and never rounded (`1.999 s` is `"1s"`), which is what
 *    keeps a run from being reported as longer than it was; the shapes are
 *    `42s`, `3m 12s` and `1h 04m`; a negative span is clamped to zero; and a
 *    missing or unparsable timestamp is `null` so the caller renders its own
 *    placeholder.
 * 2. Timestamp: one explicit `en-GB` short-date, medium-time layout in the
 *    viewer's own zone, identical on every call, and `null` for a missing or
 *    unparsable value. The fixed-instant case builds its date from local
 *    calendar parts, so the expected `31/12/2026, 20:30:59` holds in any zone
 *    the suite runs in while still failing any other locale's field order,
 *    separators or clock.
 */
import { describe, expect, it } from 'vitest';

import { formatDeploymentDuration, formatDeploymentTimestamp } from './format';

/** The start instant every duration case measures from. */
const STARTED_AT = '2026-05-04T10:15:00.000Z';

/** One duration case: a span from `STARTED_AT` (or explicit inputs) and its label. */
interface DurationCase {
  /** How the case reads in the test title. */
  readonly label: string;
  readonly startedAt: string;
  readonly finishedAt: string | null;
  readonly expected: string | null;
}

/** A case whose finish sits `elapsedMs` after `STARTED_AT`. */
function span(label: string, elapsedMs: number, expected: string | null): DurationCase {
  return {
    label,
    startedAt: STARTED_AT,
    finishedAt: new Date(Date.parse(STARTED_AT) + elapsedMs).toISOString(),
    expected,
  };
}

/**
 * Every shape the duration policy promises, including the sub-second run both
 * reviews reported as `"1s"` in one place and `"0s"` in another.
 */
const DURATION_CASES: readonly DurationCase[] = [
  span('a span under one second is "<1s"', 533, '<1s'),
  span('exactly one second is "1s"', 1_000, '1s'),
  span('42 seconds stays in seconds', 42_000, '42s'),
  span('a minute exactly keeps its zero seconds', 60_000, '1m 0s'),
  span('192 seconds reads minutes and seconds', 192_000, '3m 12s'),
  span('3 840 seconds reads hours and padded minutes', 3_840_000, '1h 04m'),
  span('a fractional second is truncated, not rounded', 1_999, '1s'),
  span('a fractional second under a minute is truncated, not rounded', 59_999, '59s'),
  span('a fractional second past a minute is truncated, not rounded', 60_900, '1m 0s'),
  span('a fractional minute past an hour is truncated, not rounded', 3_659_999, '1h 00m'),
  span('an 86 400-second run keeps counting hours', 86_400_000, '24h 00m'),
  {
    label: 'a negative span is clamped to zero',
    startedAt: STARTED_AT,
    finishedAt: '2026-05-04T10:14:59.000Z',
    expected: '<1s',
  },
  {
    label: 'timestamps with an explicit offset still yield their span',
    startedAt: '2026-05-04T12:15:00+02:00',
    finishedAt: '2026-05-04T12:15:42+02:00',
    expected: '42s',
  },
  {
    label: 'a run with no finish timestamp has no duration',
    startedAt: STARTED_AT,
    finishedAt: null,
    expected: null,
  },
  {
    label: 'an unparsable start timestamp has no duration',
    startedAt: 'not-a-timestamp',
    finishedAt: '2026-05-04T10:15:42.000Z',
    expected: null,
  },
  {
    label: 'an unparsable finish timestamp has no duration',
    startedAt: STARTED_AT,
    finishedAt: 'not-a-timestamp',
    expected: null,
  },
];

describe('formatDeploymentDuration', () => {
  it.each(DURATION_CASES)('$label', ({ startedAt, finishedAt, expected }) => {
    expect(formatDeploymentDuration(startedAt, finishedAt)).toBe(expected);
  });

  it('gives one answer for one record however often it is asked', () => {
    const finishedAt = '2026-05-04T10:15:00.533Z';
    expect(formatDeploymentDuration(STARTED_AT, finishedAt)).toBe(
      formatDeploymentDuration(STARTED_AT, finishedAt),
    );
  });
});

/** Values the timestamp formatter must refuse rather than mis-render. */
const UNPARSABLE_TIMESTAMPS: readonly { readonly label: string; readonly value: string | null }[] =
  [
    { label: 'a null value', value: null },
    { label: 'an empty string', value: '' },
    { label: 'an unparsable string', value: 'not-a-timestamp' },
  ];

describe('formatDeploymentTimestamp', () => {
  it.each(UNPARSABLE_TIMESTAMPS)('returns null for $label', ({ value }) => {
    expect(formatDeploymentTimestamp(value)).toBeNull();
  });

  it('renders a fixed instant in the en-GB short-date, medium-time layout', () => {
    // Built from local calendar parts so the expectation holds in any zone: the
    // formatter leaves the zone to the viewer and only the layout is fixed.
    const local = new Date(2026, 11, 31, 20, 30, 59);
    expect(formatDeploymentTimestamp(local.toISOString())).toBe('31/12/2026, 20:30:59');
  });

  it('keeps the dd/mm/yyyy 24-hour shape for an instant given in UTC', () => {
    const rendered = formatDeploymentTimestamp('2026-12-31T20:30:59Z');
    expect(rendered).not.toBeNull();
    expect(rendered).toMatch(/^\d{2}\/\d{2}\/\d{4}, \d{2}:\d{2}:\d{2}$/);
    expect(rendered).not.toMatch(/\b(?:am|pm)\b/i);
  });

  it('lays one instant out identically on every call', () => {
    const instant = '2026-05-04T10:15:00.000Z';
    expect(formatDeploymentTimestamp(instant)).toBe(formatDeploymentTimestamp(instant));
  });
});
