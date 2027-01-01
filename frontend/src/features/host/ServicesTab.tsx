/**
 * Services tab — what one host serves, how it was discovered and whether it is
 * healthy (plan 0.7.1 `features/host/*`, 0.7.3 services endpoints, 0.7.5
 * "Host detail → Services", 0.10.2 feature 5).
 *
 * It reads `GET /api/v1/services?host_id=` — the 30 s cadence plan 0.4.5 pairs
 * with the pushed `host:<id>` invalidation — and, once a service is selected,
 * that service's transition history from `GET /api/v1/services/{id}/health`.
 * Two rules shape everything below:
 *
 * - An empty service list is an empty state, never an error (plan 0.7.5): a
 *   host with no recognised service says so and names why a service appears.
 * - A host without systemd reports `unit: null` (plan 0.4.3, 0.10.1). Every
 *   simulated host is one, so the Unit / process column names the process the
 *   API reports in `service.process`, falling back to `display_name` when the
 *   host named no process, alongside its listening ports instead of leaving the
 *   cell blank, and the table says once that the host has no units.
 * - A failed read keeps its error through the 30 s poll. TanStack Query's
 *   query-core clears `error` and reports `status: 'pending'` while it fetches
 *   a query that holds no `data` (`fetchState`), so the poll that follows a
 *   failed, rowless read would swap the failure for the loading table for the
 *   length of the request; the last failure is retained here while the cache
 *   holds no rows for this host, and a successful read clears it on the render
 *   it sets data (plan 0.4.5, 0.7.5, 0.14.1).
 *
 * The one host action on this screen is the on-demand probe (plan 0.7.5 "Host
 * detail → Services"): "Run probe" posts `POST /api/v1/hosts/{id}/probe` — no
 * body, which the endpoint defines as every check the host has configured —
 * behind `<RoleGate required="operator">`, and the per-check answer is listed
 * beneath it. Results are keyed by check `name` rather than by a `services.id`,
 * so they are listed as returned and never lined up with a table row, and a
 * probe writes no audit row (plan 0.4.3), so no audit id is rendered. Signatures
 * are code rather than rows (plan 0.4.4), so the tab has no form and no edit
 * affordance.
 *
 * Every colour, length, radius, shadow and font comes from `theme.ts` (plan
 * 0.6.5), and colour reaches the screen only through `StatusBadge` tones, so a
 * red badge still means something is wrong (plan 0.7.5).
 */
import { useEffect, useMemo, useRef, useState } from 'react';
import type { CSSProperties, ReactElement, RefObject } from 'react';
import { useParams } from 'react-router';

import type { ApiRequestError } from '../../api/client';
import { useRunProbe, useServiceHealth, useServices } from '../../api/queries';
import type { TimeWindow } from '../../api/queries';
import type {
  Service,
  ServiceHealthEvent,
  ServiceProbeResult,
  ServiceStatus,
  ServiceWithStatus,
} from '../../api/types';
import { StatusBadge } from '../../components/ui/Badge';
import type { StatusTone } from '../../components/ui/Badge';
import { Button } from '../../components/ui/Button';
import { Card } from '../../components/ui/Card';
import { StateMessage } from '../../components/ui/StateMessage';
import { Table } from '../../components/ui/Table';
import type { TableColumn } from '../../components/ui/Table';
import { RoleGate } from '../auth/RoleGate';
import { colors, fonts, fontSizes, lineHeight, space } from '../../theme';

/* ============================================================================
 * Wording — copy, not design: every visual value is a `theme.ts` token below.
 * ========================================================================== */

/** Panel headings; `Card` renders each as the section's `<h2>`. */
const SERVICES_TITLE = 'Discovered services';
const HEALTH_TITLE = 'Health history';

/** Accessible name of the services table when no row is selected. */
const SERVICES_CAPTION = 'Discovered services';

/** Column headers of the two tables. */
const SERVICE_HEADERS = {
  service: 'Service',
  unit: 'Unit / process',
  ports: 'Ports',
  health: 'Health',
  lastCheck: 'Last check',
} as const;

const HEALTH_HEADERS = {
  time: 'Time',
  status: 'Status',
  latency: 'Latency',
  detail: 'Detail',
} as const;

/** Shown in place of the tab when the route carries no host id. */
const NO_HOST_MESSAGE = 'No host selected.';

/**
 * Empty-state sentence of the services table (plan 0.7.5): it names why the
 * list is empty rather than restating that it is, so a host with no recognised
 * service reads as unmonitored rather than broken.
 */
const EMPTY_MESSAGE =
  'No services detected on this host yet. Discovery runs with every agent report; ' +
  'a service appears once its process, unit or listening port is recognised.';

/** Empty-state sentence of the health history: a service that never changed status has no transitions. */
const HEALTH_EMPTY_MESSAGE = 'No health events yet.';

/** Calm fallbacks for a failed request that carried no message of its own. */
const SERVICES_ERROR_FALLBACK = 'Could not load services for this host.';
const HEALTH_ERROR_FALLBACK = "Could not load this service's health history.";
const PROBE_ERROR_FALLBACK = 'Could not run a probe on this host.';

/** Label of the on-demand probe action and the accessible name of its results. */
const PROBE_RUN_LABEL = 'Run probe';
const PROBE_RESULTS_LABEL = 'Probe results';

/**
 * The empty answer of a probe: the host has no configured check to run, which
 * is an answer rather than an error (plan 0.7.5).
 */
const PROBE_EMPTY_MESSAGE = 'The host answered the probe with no configured checks.';

/** Said once under the table when every row reports no systemd unit (plan 0.10.1). */
const NO_SYSTEMD_NOTICE =
  'This host reports no systemd units; services are matched from running processes and listening ports.';

/** Second line of the Unit / process cell on a systemd-less host. */
const NO_SYSTEMD_UNIT_LABEL = 'no systemd unit';

/** Separates the unit/process name from its ports in the compact Service cell. */
const CELL_VALUE_SEPARATOR = ' · ';

/** The word before the listening ports on the compact Service cell's third line. */
const PORTS_LABEL = 'ports ';

/** Said instead of `ports …` when the compact Service cell's service listens on none. */
const NO_PORTS_LABEL = 'no listening ports';

/** Marks the selected row in the services table's caption. */
const SELECTED_LABEL = 'selected';

/** Placeholder for an absent value: never a blank cell, never the word "null". */
const PLACEHOLDER = '—';

/** Unit suffix of a probe latency, which the backend publishes as whole milliseconds. */
const LATENCY_UNIT = 'ms';

/** Separates the absolute time from its age in the Last check cell. */
const TIME_AGE_SEPARATOR = ' · ';

/* ============================================================================
 * Constants — units, cadence and geometry, none of them a design value
 * ========================================================================== */

/** Milliseconds in a second: a unit conversion, not a design token. */
const MS_PER_SECOND = 1_000;

/** Unit conversions for the age label. */
const SECONDS_PER_MINUTE = 60;
const SECONDS_PER_HOUR = 3_600;
const SECONDS_PER_DAY = 86_400;
const HOURS_PER_DAY = 24;

/**
 * The health history spans the retention window of `services_health_events`
 * (30 days, plan 0.4.4), so the panel shows every transition the store still
 * holds.
 *
 * `from` is the relative look-back the route documents (`GET
 * /api/v1/services/{id}/health`, plan 0.7.3), resolved by the backend against
 * its own clock — no browser clock enters the request, and the window stays one
 * stable cache entry for the life of the selection.
 *
 * `to` is left empty on purpose: `toQueryString` omits an empty value, so the
 * backend anchors the window at its own `now` on each read. A `to` fixed in the
 * browser would exclude the very transition that triggered the refetch below.
 */
const HEALTH_HISTORY_DAYS = 30;
const HEALTH_HISTORY_WINDOW: TimeWindow = { from: `-${HEALTH_HISTORY_DAYS}d`, to: '' };

/**
 * How often the age labels are redrawn. A display tick, not a poll: the rows
 * come from the 30 s services query and its pushed invalidations (plan 0.4.5),
 * and this tick starts no request — the same pattern `HostHeader` uses for the
 * last-report age.
 */
const DISPLAY_TICK_MS = 1_000;

/**
 * Column widths, as percentages of the table: the caller's own geometry,
 * forwarded verbatim by `Table` to the header and body cells. Widths are layout
 * rather than design values.
 *
 * `lastCheck` carries the largest share because the single-line timestamp
 * (`14:02:11 · 12 s ago`) needs ~193 px: at the wide layout's 1049 px region
 * (1280 viewport) 26% leaves ~249 px of content beside the cell padding. A
 * region below {@link COMPACT_LAYOUT_WIDTH_PX} uses the compact widths instead.
 */
const SERVICE_COLUMN_WIDTHS = {
  service: '22%',
  unit: '24%',
  ports: '12%',
  health: '16%',
  lastCheck: '26%',
} as const;

/**
 * Width, in CSS pixels, of the services card body below which the table drops
 * from the five-column layout to the compact three-column one (vis-F86).
 *
 * Measured in Chrome: the five-column table's min-content is ~565 px for the
 * simulated host's statuses and ~595 px with a `degraded` badge, so no region
 * at or above this threshold scrolls sideways. The 537 px region at 768 and the
 * 279 px region at 375 are both below it; the compact set's min-content is its
 * three nowrap headers plus the widest badge (~279 px with `degraded`, ~249 px
 * for the simulated host's `ok` rows), so it fits the 279 px region.
 */
const COMPACT_LAYOUT_WIDTH_PX = 640;

/** Column widths of the compact layout, as percentages of the table. */
const SERVICE_COMPACT_COLUMN_WIDTHS = {
  service: '30%',
  health: '20%',
  lastCheck: '50%',
} as const;

const HEALTH_COLUMN_WIDTHS = {
  time: '24%',
  status: '14%',
  latency: '14%',
  detail: '48%',
} as const;

/**
 * One `Intl.DateTimeFormat` per shape, with an explicit locale: the browser's
 * default locale changes field order and separators, so leaving it unset would
 * let one machine lay a time out differently from the next. Times stay in the
 * viewer's own zone, which is what an operator comparing a check against a log
 * expects, and use a 24-hour clock to match `14:02:11` in the plan's example.
 */
const CLOCK_FORMATTER = new Intl.DateTimeFormat('en-GB', {
  hour: '2-digit',
  minute: '2-digit',
  second: '2-digit',
  hour12: false,
});

/**
 * Transition timestamps span up to the 30-day window, so the history names the
 * day as well as the second.
 */
const EVENT_TIME_FORMATTER = new Intl.DateTimeFormat('en-GB', {
  day: '2-digit',
  month: 'short',
  hour: '2-digit',
  minute: '2-digit',
  second: '2-digit',
  hour12: false,
});

/** One shared empty array, so a loading render does not hand `Table` a new identity. */
const EMPTY_SERVICES: ServiceWithStatus[] = [];
const EMPTY_HEALTH_ROWS: HealthRow[] = [];

/* ============================================================================
 * Styles — `theme.ts` tokens only (plan 0.6.5)
 * ========================================================================== */

const styles = {
  /** The tab stacks its two panels; `Card` carries its own padding. */
  root: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[4],
    minWidth: 0,
  },
  /** A card body that holds a table and the sentence beneath it. */
  body: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[3],
    minWidth: 0,
  },
  /** Two stacked lines in one cell: the value, then what it means. */
  stacked: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[1],
    minWidth: 0,
  },
  /** Secondary text in the cell's own size: signatures, placeholders, detail prose. */
  muted: {
    color: colors.textMuted,
    fontFamily: fonts.body,
    overflowWrap: 'break-word',
  },
  /** The smaller muted line: the signature under a name, the "no systemd unit" note. */
  secondary: {
    color: colors.textMuted,
    fontFamily: fonts.body,
    fontSize: fontSizes.xs,
    lineHeight: lineHeight.tight,
    overflowWrap: 'break-word',
  },
  /**
   * The compact layout's third Service line: the unit or process name and the
   * listening ports, set like `secondary` but breakable anywhere so a long
   * monospace name still fits the 279 px region at 375 (vis-F86).
   */
  secondaryWrapped: {
    color: colors.textMuted,
    fontFamily: fonts.body,
    fontSize: fontSizes.xs,
    lineHeight: lineHeight.tight,
    overflowWrap: 'anywhere',
  },
  /** Identifiers, port lists, unit names and timestamps: the monospace stack. */
  mono: {
    color: colors.text,
    fontFamily: fonts.mono,
    overflowWrap: 'break-word',
  },
  /**
   * The wide layout's timestamp: the monospace stack held to one line, so the
   * check time and its age never split across two or three lines. The compact
   * layout keeps `mono` so the timestamp can wrap inside a narrow column.
   */
  time: {
    color: colors.text,
    fontFamily: fonts.mono,
    overflowWrap: 'break-word',
    whiteSpace: 'nowrap',
  },
  /** A sentence beneath the table, set apart from the rows without a rule. */
  notice: {
    margin: 0,
    color: colors.textMuted,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
    overflowWrap: 'break-word',
    minWidth: 0,
  },
  /** The action bar holding the probe control above the services table. */
  probeBar: {
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'center',
    gap: space[3],
    minWidth: 0,
  },
  /** The probe's answer: its summary line and one entry per check. */
  probeResults: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[2],
    minWidth: 0,
  },
  /** The probe results as a plain list: no bullets, no indent, one row per check. */
  probeList: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[2],
    margin: 0,
    padding: 0,
    listStyle: 'none',
    minWidth: 0,
  },
  /** One check's answer: name, status and latency on one line, detail beneath. */
  probeItem: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[1],
    minWidth: 0,
  },
  /** A probe result's first line: check name, health badge and latency. */
  probeHead: {
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'center',
    gap: space[2],
    minWidth: 0,
  },
} as const satisfies Record<string, CSSProperties>;

/* ============================================================================
 * Formatting helpers
 * ========================================================================== */

/**
 * Epoch milliseconds of a timestamp the API sent, or `null` when the string is
 * not a date. Every formatter below falls back to the placeholder on `null`
 * rather than printing `Invalid Date` or `NaN s`.
 */
function parseTimestamp(value: string): number | null {
  const parsed = Date.parse(value);
  return Number.isFinite(parsed) ? parsed : null;
}

/**
 * A compact age: the two largest units that apply, so `12 s`, `4 m 12 s`,
 * `2 h 5 m` or `3 d 2 h`. No date library is installed and no locale may change
 * what a cell reads, so the arithmetic and the wording are inline.
 */
function formatAge(ms: number): string {
  const totalSeconds = Math.floor(ms / MS_PER_SECOND);
  if (totalSeconds < SECONDS_PER_MINUTE) {
    return `${totalSeconds} s`;
  }
  const totalMinutes = Math.floor(totalSeconds / SECONDS_PER_MINUTE);
  if (totalMinutes < SECONDS_PER_MINUTE) {
    return `${totalMinutes} m ${totalSeconds % SECONDS_PER_MINUTE} s`;
  }
  const totalHours = Math.floor(totalSeconds / SECONDS_PER_HOUR);
  if (totalHours < HOURS_PER_DAY) {
    return `${totalHours} h ${totalMinutes % SECONDS_PER_MINUTE} m`;
  }
  const totalDays = Math.floor(totalSeconds / SECONDS_PER_DAY);
  return `${totalDays} d ${totalHours % HOURS_PER_DAY} h`;
}

/**
 * Listening ports as one cell: the numbers joined with a comma, or the
 * placeholder when the service is listening on none — a service that stopped
 * listening reads `[]` (plan 0.7.3), which is a fact rather than a blank.
 */
function portsText(ports: readonly number[]): string {
  return ports.length === 0 ? PLACEHOLDER : ports.join(', ');
}

/**
 * The unit or process a row is named by in the compact layout: the systemd unit
 * when the host reported one, else the process the API resolved for the
 * service, else the display name — the same precedence the wide layout's Unit /
 * process cell and Service cell carry across their two columns.
 */
function unitOrProcessText(service: Service): string {
  return service.unit ?? service.process ?? service.display_name;
}

/**
 * The listening ports as the compact Service cell's third line reads them, e.g.
 * `ports 6379`, or the words a service listening on none reads instead of the
 * wide cell's placeholder: `[]` is a fact (plan 0.7.3) and the narrow layout
 * has room to say it.
 */
function compactPortsText(ports: readonly number[]): string {
  return ports.length === 0 ? NO_PORTS_LABEL : `${PORTS_LABEL}${ports.join(', ')}`;
}

/** Whole milliseconds as the Latency cell reads them; absent stays a placeholder. */
function latencyText(latencyMs: number | null): string {
  if (latencyMs === null || !Number.isFinite(latencyMs)) {
    return PLACEHOLDER;
  }
  return `${latencyMs} ${LATENCY_UNIT}`;
}

/**
 * The sentence the error state shows: the failed request's own message when it
 * carries one, so the operator reads what happened (a `503`, a `404` for a
 * service that no longer exists, the client's "Network request failed" when the
 * backend is stopped) rather than a generic line; the calm fallback otherwise.
 */
function errorMessage(error: ApiRequestError | null, fallback: string): string {
  const message = error?.message.trim() ?? '';
  return message === '' ? fallback : message;
}

/**
 * The summary line above a probe's results: the count of checks the agent
 * answered for, in whole words so one answer does not read as a plural.
 */
function probeSummary(count: number): string {
  return count === 1
    ? 'The host answered the probe for 1 check.'
    : `The host answered the probe for ${count} checks.`;
}

/* ============================================================================
 * Status tone
 * ========================================================================== */

/**
 * The badge tone a discovered service's health is drawn in (plan 0.7.5):
 * `ok` is up, `degraded` is a warning, `down` is critical and `unknown` — a
 * service seen in the inventory but not yet probed (plan 0.7.2) — is neutral.
 *
 * The mapping lives here so the services table and its health history show one
 * status in one colour. The `switch` is exhaustive over `ServiceStatus`: a
 * status added to the union fails the build until it is given a tone. A value
 * outside the union can only arrive at runtime, from a backend newer than this
 * bundle, and is drawn neutral rather than borrowing a health colour it has not
 * earned — the same rule `hostStatusTone` keeps in `Badge.tsx`.
 */
function serviceStatusTone(status: ServiceStatus): StatusTone {
  switch (status) {
    case 'ok':
      return 'up';
    case 'degraded':
      return 'warning';
    case 'down':
      return 'critical';
    case 'unknown':
      return 'neutral';
    default: {
      // `status` is `never` here, so a `ServiceStatus` member with no case
      // above cannot compile. The explicit read keeps the exhaustiveness check
      // load-bearing, and `neutral` keeps an unrecognised runtime value off the
      // status fills (`plan 0.7.5`: colour always means status).
      const exhaustiveCheck: never = status;
      void exhaustiveCheck;
      return 'neutral';
    }
  }
}

/* ============================================================================
 * Client clock
 * ========================================================================== */

/**
 * The browser's clock, redrawn every second so the age beside a last check
 * keeps counting between two 30 s reads. It is a display tick and not server
 * state: it starts no request and holds nothing `TanStack Query` owns (plan
 * 0.14.1). The interval is cleared on unmount, and the first value is read once
 * through `useState`'s initialiser so a re-render never re-reads the clock.
 */
function useDisplayClock(): number {
  const [now, setNow] = useState<number>(() => Date.now());

  useEffect(() => {
    const handle = setInterval(() => {
      setNow(Date.now());
    }, DISPLAY_TICK_MS);
    return () => {
      clearInterval(handle);
    };
  }, []);

  return now;
}

/* ============================================================================
 * Layout width
 * ========================================================================== */

/**
 * True while the services card's body is narrower than
 * {@link COMPACT_LAYOUT_WIDTH_PX}, so the table can drop to its compact column
 * set (vis-F86).
 *
 * The width is read from the body's own box rather than from a viewport media
 * query: the card's width follows the shell's sidebar and the host header as
 * well as the window, so only the box the table lives in says whether the five
 * columns fit. `clientWidth` gives the first value, then a `ResizeObserver`
 * reports every change — a window resize, or the sidebar collapsing — and is
 * disconnected on unmount. A zero width (the first paint before layout, or a
 * hidden tab) says nothing about the region and leaves the choice as it was; a
 * host without `ResizeObserver` keeps the wide layout. `active` is the state of
 * the body's mount: when an error swaps the body out and a successful retry
 * brings it back, the observer reattaches to the new element.
 */
function useCompactTable(ref: RefObject<HTMLDivElement | null>, active: boolean): boolean {
  const [compact, setCompact] = useState(false);

  useEffect(() => {
    const container = ref.current;
    if (!active || container === null) {
      return undefined;
    }
    const apply = (width: number): void => {
      if (width > 0) {
        setCompact(width < COMPACT_LAYOUT_WIDTH_PX);
      }
    };
    apply(container.clientWidth);
    if (typeof ResizeObserver === 'undefined') {
      return undefined;
    }
    const observer = new ResizeObserver((entries) => {
      const entry = entries[0];
      if (entry !== undefined) {
        apply(entry.contentRect.width);
      }
    });
    observer.observe(container);
    return () => {
      observer.disconnect();
    };
  }, [ref, active]);

  return compact;
}

/* ============================================================================
 * Cells
 * ========================================================================== */

/** Props of {@link LastCheckCell}: the raw timestamp and the display clock. */
interface LastCheckCellProps {
  lastCheck: string | null;
  now: number;
  /**
   * True in the wide layout, where the column holds the whole timestamp on one
   * line. False in the compact layout, where the timestamp wraps instead of
   * widening the table past its region.
   */
  nowrap: boolean;
}

/**
 * The Last check cell: the absolute local time of the service's latest check
 * followed by its age, e.g. `14:02:11 · 12 s ago` (plan 0.7.5). The API answers
 * `last_check` as the instant discovery last evaluated the service — the host's
 * latest report receipt — and a service that has never been probed carries
 * `last_check: null` (plan 0.7.3) and reads the placeholder. A check time ahead
 * of the browser's clock — skew, not silence — is clamped to an age of zero
 * rather than printed negative.
 *
 * The wide layout draws the timestamp on one line (`styles.time`): the column
 * is wide enough for the whole string, so a split line would only cost row
 * height. The compact layout lets it wrap inside the column.
 */
function LastCheckCell({ lastCheck, now, nowrap }: LastCheckCellProps): ReactElement {
  const at = lastCheck === null ? null : parseTimestamp(lastCheck);
  if (at === null) {
    return <span style={styles.muted}>{PLACEHOLDER}</span>;
  }
  const age = Math.max(0, now - at);
  return (
    <time dateTime={lastCheck ?? undefined} style={nowrap ? styles.time : styles.mono}>
      {`${CLOCK_FORMATTER.format(new Date(at))}${TIME_AGE_SEPARATOR}${formatAge(age)} ago`}
    </time>
  );
}

/* ============================================================================
 * On-demand probe
 * ========================================================================== */

/** Props of {@link ProbeResults}: the checks the agent answered with. */
interface ProbeResultsProps {
  results: readonly ServiceProbeResult[];
}

/**
 * The answer of an on-demand probe, listed as the agent returned it.
 *
 * Results are keyed by check `name` rather than by a `services.id`, so they are
 * never lined up with a row of the table above. Each entry shows the check's
 * name, its health in the one status colour mapping this file owns, its latency
 * and the probe's own detail when there is one; a probe that ran no check says
 * so instead of rendering an empty list (plan 0.7.5, 0.14.1).
 *
 * The block is a labelled region so the answer is reachable by landmark as well
 * as by reading, and its colour comes only from `StatusBadge` tones (plan
 * 0.6.5).
 */
function ProbeResults({ results }: ProbeResultsProps): ReactElement {
  return (
    <section aria-label={PROBE_RESULTS_LABEL} style={styles.probeResults}>
      <p style={styles.notice}>
        {results.length === 0 ? PROBE_EMPTY_MESSAGE : probeSummary(results.length)}
      </p>
      {results.length === 0 ? null : (
        <ul style={styles.probeList}>
          {results.map((result, index) => (
            <li key={`${result.name}#${index}`} style={styles.probeItem}>
              <span style={styles.probeHead}>
                <span style={styles.mono}>{result.name}</span>
                <StatusBadge tone={serviceStatusTone(result.status)} label={result.status} />
                <span style={styles.mono}>{latencyText(result.latency_ms)}</span>
              </span>
              {result.detail === null || result.detail.trim() === '' ? null : (
                <span style={styles.muted}>{result.detail}</span>
              )}
            </li>
          ))}
        </ul>
      )}
    </section>
  );
}

/* ============================================================================
 * Health history
 * ========================================================================== */

/**
 * One row of the health history table. A transition carries no id of its own
 * (`ServiceHealthEvent`), so the row wraps the event with the key `Table` needs.
 */
interface HealthRow {
  key: string;
  event: ServiceHealthEvent;
}

/**
 * The transitions as the panel reads them: newest first, the reverse of the
 * oldest-first order the API answers in. The list is reversed before a stable
 * sort so two transitions sharing a timestamp keep the reverse of the order the
 * backend wrote them in, which is the newest one first. An unparseable
 * timestamp sorts to the bottom instead of poisoning the comparison with `NaN`.
 */
function healthRows(events: readonly ServiceHealthEvent[]): HealthRow[] {
  const sorted = [...events]
    .reverse()
    .sort(
      (left, right) =>
        (parseTimestamp(right.created_at) ?? 0) - (parseTimestamp(left.created_at) ?? 0),
    );
  return sorted.map((event, index) => ({ key: `${event.created_at}#${index}`, event }));
}

/** Props of {@link ServiceHealthHistory}: the selected service and its latest check. */
interface ServiceHealthHistoryProps {
  serviceId: number;
  serviceName: string;
  /**
   * `last_check` of the selected row as the services list reported it: the
   * instant discovery last evaluated the service, so it moves on every report
   * from a reporting host. A changed value is what triggers the history refetch
   * below; the history is still a transition log, so a refetch that finds no new
   * transition answers the events already shown.
   */
  lastCheck: string | null;
}

/**
 * One service's transition history, rendered in the second card of the tab.
 *
 * It is mounted only for the selected service, so exactly one health query runs
 * at a time. The list is a transition history rather than a sample series (plan
 * 0.4.4, 0.4.6): it is rendered as a table of events and never charted or
 * interpolated.
 *
 * The read is on demand (plan 0.4.5): there is no poll of its own. It refreshes
 * on the services list's own 30 s poll above — a new `last_check` — rather than
 * by a second timer, and when a pushed `host:<id>` envelope invalidates the
 * `['services']` prefix the stream hook invalidates.
 */
function ServiceHealthHistory({
  serviceId,
  serviceName,
  lastCheck,
}: ServiceHealthHistoryProps): ReactElement {
  const health = useServiceHealth(serviceId, HEALTH_HISTORY_WINDOW);
  const events = health.data?.events;
  const rows = useMemo(
    () => (events === undefined ? EMPTY_HEALTH_ROWS : healthRows(events)),
    [events],
  );

  // Refetch when the list's `last_check` moves on — every poll for a host that
  // is reporting, so a transition recorded since the last read is picked up.
  // The ref starts at the value it mounted with, so the first effect run does
  // not re-issue the request the query has already started.
  const { refetch } = health;
  const observedLastCheck = useRef<string | null>(lastCheck);
  useEffect(() => {
    if (observedLastCheck.current === lastCheck) {
      return;
    }
    observedLastCheck.current = lastCheck;
    void refetch();
  }, [lastCheck, refetch]);

  const columns: TableColumn<HealthRow>[] = [
    {
      key: 'time',
      header: HEALTH_HEADERS.time,
      width: HEALTH_COLUMN_WIDTHS.time,
      render: (row) => {
        const at = parseTimestamp(row.event.created_at);
        if (at === null) {
          return <span style={styles.muted}>{PLACEHOLDER}</span>;
        }
        return (
          <time dateTime={row.event.created_at} style={styles.mono}>
            {EVENT_TIME_FORMATTER.format(new Date(at))}
          </time>
        );
      },
    },
    {
      key: 'status',
      header: HEALTH_HEADERS.status,
      width: HEALTH_COLUMN_WIDTHS.status,
      render: (row) => (
        <StatusBadge tone={serviceStatusTone(row.event.status)} label={row.event.status} />
      ),
    },
    {
      key: 'latency',
      header: HEALTH_HEADERS.latency,
      width: HEALTH_COLUMN_WIDTHS.latency,
      align: 'right',
      render: (row) => <span style={styles.mono}>{latencyText(row.event.latency_ms)}</span>,
    },
    {
      key: 'detail',
      header: HEALTH_HEADERS.detail,
      width: HEALTH_COLUMN_WIDTHS.detail,
      render: (row) => {
        const detail = row.event.detail;
        if (detail === null || detail.trim() === '') {
          return <span style={styles.muted}>{PLACEHOLDER}</span>;
        }
        return <span style={styles.muted}>{detail}</span>;
      },
    },
  ];

  return (
    <Card title={HEALTH_TITLE}>
      <div style={styles.body}>
        <p style={styles.notice}>
          {`Health transitions recorded for ${serviceName} over the last ${HEALTH_HISTORY_DAYS} days.`}
        </p>
        {health.isError ? (
          // `isError` first: a failed read is shown as a failure with a retry,
          // never as a service that simply had no transitions (plan 0.7.5).
          <StateMessage
            kind="error"
            message={errorMessage(health.error, HEALTH_ERROR_FALLBACK)}
            onRetry={() => {
              void health.refetch();
            }}
          />
        ) : (
          <Table<HealthRow>
            columns={columns}
            rows={rows}
            rowKey={(row) => row.key}
            empty={HEALTH_EMPTY_MESSAGE}
            loading={health.isLoading}
            caption={`Health history for ${serviceName}`}
          />
        )}
      </div>
    </Card>
  );
}

/* ============================================================================
 * Column sets
 * ========================================================================== */

/**
 * The five-column services table: service, unit or process, ports, health and
 * last check. It is the layout for every card body at least
 * {@link COMPACT_LAYOUT_WIDTH_PX} wide, where its min-content fits, and it
 * holds the Last check timestamp to one line.
 */
function wideServiceColumns(now: number): TableColumn<ServiceWithStatus>[] {
  return [
    {
      key: 'service',
      header: SERVICE_HEADERS.service,
      width: SERVICE_COLUMN_WIDTHS.service,
      render: (row) => (
        <span style={styles.stacked}>
          <span>{row.service.display_name}</span>
          <span style={styles.secondary}>{row.service.signature}</span>
        </span>
      ),
    },
    {
      key: 'unit',
      header: SERVICE_HEADERS.unit,
      width: SERVICE_COLUMN_WIDTHS.unit,
      render: (row) =>
        row.service.unit === null ? (
          // Plan 0.4.3/0.10.1: no systemd unit to name, so the cell names the
          // process the API reports for the service — falling back to
          // `display_name` when the host named none — and says why there is no
          // unit. Plan 0.10.2 row 5 lists the process name beside signature,
          // ports and health.
          <span style={styles.stacked}>
            <span style={styles.mono}>{row.service.process ?? row.service.display_name}</span>
            <span style={styles.secondary}>{NO_SYSTEMD_UNIT_LABEL}</span>
          </span>
        ) : (
          <span style={styles.mono}>{row.service.unit}</span>
        ),
    },
    {
      key: 'ports',
      header: SERVICE_HEADERS.ports,
      width: SERVICE_COLUMN_WIDTHS.ports,
      render: (row) => <span style={styles.mono}>{portsText(row.service.ports)}</span>,
    },
    {
      key: 'health',
      header: SERVICE_HEADERS.health,
      width: SERVICE_COLUMN_WIDTHS.health,
      render: (row) => <StatusBadge tone={serviceStatusTone(row.status)} label={row.status} />,
    },
    {
      key: 'last-check',
      header: SERVICE_HEADERS.lastCheck,
      width: SERVICE_COLUMN_WIDTHS.lastCheck,
      render: (row) => <LastCheckCell lastCheck={row.last_check} now={now} nowrap />,
    },
  ];
}

/**
 * The compact three-column services table used below
 * {@link COMPACT_LAYOUT_WIDTH_PX} (vis-F86): service, health and last check.
 *
 * The unit or process name and the listening ports move into the Service cell's
 * third line so no value the wide table shows is lost, and the Last check
 * timestamp wraps inside its column instead of widening the table past the
 * region. The headers are the wide table's own words.
 */
function compactServiceColumns(now: number): TableColumn<ServiceWithStatus>[] {
  return [
    {
      key: 'service',
      header: SERVICE_HEADERS.service,
      width: SERVICE_COMPACT_COLUMN_WIDTHS.service,
      render: (row) => (
        <span style={styles.stacked}>
          <span>{row.service.display_name}</span>
          <span style={styles.secondary}>{row.service.signature}</span>
          <span style={styles.secondaryWrapped}>
            {`${unitOrProcessText(row.service)}${CELL_VALUE_SEPARATOR}${compactPortsText(row.service.ports)}`}
          </span>
        </span>
      ),
    },
    {
      key: 'health',
      header: SERVICE_HEADERS.health,
      width: SERVICE_COMPACT_COLUMN_WIDTHS.health,
      render: (row) => <StatusBadge tone={serviceStatusTone(row.status)} label={row.status} />,
    },
    {
      key: 'last-check',
      header: SERVICE_HEADERS.lastCheck,
      width: SERVICE_COMPACT_COLUMN_WIDTHS.lastCheck,
      render: (row) => <LastCheckCell lastCheck={row.last_check} now={now} nowrap={false} />,
    },
  ];
}

/* ============================================================================
 * Services tab
 * ========================================================================== */

/**
 * The last failed services read, remembered for the host it belongs to.
 *
 * The query cache cannot hand the failure back during a poll: query-core's
 * `fetchState` (5.108.9) replaces the state with `{ error: null, status:
 * 'pending' }` whenever it fetches a query that holds no `data`, so the error
 * an operator is reading disappears for the length of the request and the card
 * falls back to the loading table. This component remembers the error instead
 * and shows it only while the cache still holds no rows for the same host
 * (plan 0.4.5, 0.7.5, 0.14.1).
 */
interface RetainedFailure {
  readonly hostId: string;
  readonly error: ApiRequestError;
}

/**
 * The `services` child route of `/hosts/:id`.
 *
 * It reads the host id from the route and the services from
 * `GET /api/v1/services?host_id=`; the tab holds no server state of its own
 * (plan 0.14.1) — the only local state is which row is selected, the display
 * clock, the measured card width that picks the column set, and the last read
 * failure, held only while the cache holds no rows for this host so a poll
 * cannot blank the error state. The on-demand probe's
 * outcome is the mutation's own state (`useRunProbe`) and is shown only for the
 * host it ran against; the table it refreshes reaches the new health through
 * the `['services']` invalidation, never through a local copy of the result.
 *
 * The states are mutually exclusive and each is visible (plan 0.7.5): a failed
 * read is an error with a retry that stays on screen across the 30 s poll, the
 * first load is the table's loading state, an empty list is an explanation of
 * why no service has been recognised, and a populated list is the table plus
 * the selected service's history beneath it. A probe's own answer or failure
 * sits inside the services card without displacing the table, so an operator
 * still reads the services the probe ran against.
 */
export function ServicesTab(): ReactElement {
  const { id } = useParams<{ id: string }>();
  const hostId = typeof id === 'string' ? id : '';
  // Held back until the route has an id, so the request never asks for every
  // host's services.
  const services = useServices({ host_id: hostId }, { enabled: hostId !== '' });
  // Declared before any early return so every render runs the same hooks; no
  // request is sent until an operator presses "Run probe".
  const probe = useRunProbe();
  const [selectedServiceId, setSelectedServiceId] = useState<number | null>(null);
  const [lastFailure, setLastFailure] = useState<RetainedFailure | null>(null);
  const now = useDisplayClock();
  // The card body whose width picks the column set (vis-F86).
  const bodyRef = useRef<HTMLDivElement | null>(null);

  // query-core's `fetchState` clears `error` and sets `status: 'pending'` on
  // every fetch of a query that holds no `data`
  // (`...data === void 0 && { error: null, status: 'pending' }`), so the 30 s
  // poll of a failed, rowless read would drop the failure for the length of
  // the request and flash the loading table. Remember the error for the host
  // it came from and keep showing it while the cache still holds no rows; a
  // successful read sets `data` on the same render the failure clears, so a
  // stale sentence can never sit above fresh rows (plan 0.4.5, 0.7.5, 0.14.1).
  if (services.error !== null) {
    if (
      lastFailure === null ||
      lastFailure.hostId !== hostId ||
      lastFailure.error !== services.error
    ) {
      setLastFailure({ hostId, error: services.error });
    }
  } else if (!services.isFetching && lastFailure !== null) {
    setLastFailure(null);
  }

  const retained =
    lastFailure !== null && lastFailure.hostId === hostId ? lastFailure.error : null;
  const shownError = services.error ?? (services.data === undefined ? retained : null);
  const compactLayout = useCompactTable(bodyRef, shownError === null);
  const rows = services.data ?? EMPTY_SERVICES;
  const selectedService =
    selectedServiceId === null
      ? null
      : (rows.find((row) => row.service.id === selectedServiceId) ?? null);
  // Plan 0.10.1: a host without systemd reports every `unit` as null. Saying so
  // once keeps each Unit / process cell from reading like a missing value.
  const hasNoSystemd = rows.length > 0 && rows.every((row) => row.service.unit === null);
  // The outcome belongs to the host it was run against: one mutation instance
  // outlives a route change, so a result from the host the operator just left
  // is never shown against this one (plan 0.14.1).
  const probeOutcome = probe.variables?.hostId === hostId ? probe : null;
  const probeResults =
    probeOutcome !== null && probeOutcome.status === 'success' ? probeOutcome.data.results : null;
  const probeError =
    probeOutcome !== null && probeOutcome.status === 'error' ? probeOutcome.error : null;

  if (hostId === '') {
    return <StateMessage kind="error" message={NO_HOST_MESSAGE} />;
  }

  const caption =
    selectedService === null
      ? SERVICES_CAPTION
      : `${SERVICES_CAPTION} — ${selectedService.service.display_name} ${SELECTED_LABEL}`;

  const columns: TableColumn<ServiceWithStatus>[] = compactLayout
    ? compactServiceColumns(now)
    : wideServiceColumns(now);

  return (
    <div style={styles.root}>
      <Card title={SERVICES_TITLE}>
        {shownError !== null ? (
          // `shownError` first: a background refetch that fails leaves the
          // previous rows in `data`, and a failed rowless read keeps its
          // failure through the poll that follows it, so an operator always
          // sees the failure instead of stale rows or a loading table.
          <StateMessage
            kind="error"
            message={errorMessage(shownError, SERVICES_ERROR_FALLBACK)}
            onRetry={() => {
              void services.refetch();
            }}
          />
        ) : (
          <div style={styles.body} ref={bodyRef}>
            <div style={styles.probeBar}>
              {/* Plan 0.7.5: the probe is an operator action, so a viewer reads
                  why it is unavailable instead of facing a dead control. */}
              <RoleGate required="operator">
                <Button
                  variant="secondary"
                  size="sm"
                  loading={probe.isPending}
                  onClick={() => {
                    probe.mutate({ hostId });
                  }}
                >
                  {PROBE_RUN_LABEL}
                </Button>
              </RoleGate>
            </div>
            {probeError === null ? null : (
              // A failed probe is shown as a failure inside the card; the
              // services table stays on screen beside it so the operator still
              // sees the services the probe could not answer for (plan 0.7.5,
              // 0.14.1).
              <StateMessage
                kind="error"
                message={errorMessage(probeError, PROBE_ERROR_FALLBACK)}
              />
            )}
            {probeResults === null ? null : <ProbeResults results={probeResults} />}
            <Table<ServiceWithStatus>
              columns={columns}
              rows={rows}
              rowKey={(row) => String(row.service.id)}
              empty={EMPTY_MESSAGE}
              loading={services.isLoading}
              onRowClick={(row) => {
                setSelectedServiceId(row.service.id);
              }}
              selectedRowKey={
                selectedService === null ? null : String(selectedService.service.id)
              }
              caption={caption}
              /* The card heading names the base table; the selected suffix adds information. */
              showCaption={selectedService !== null}
            />
            {hasNoSystemd ? <p style={styles.notice}>{NO_SYSTEMD_NOTICE}</p> : null}
          </div>
        )}
      </Card>
      {selectedService === null || shownError !== null ? null : (
        <ServiceHealthHistory
          // One mounted history per selected service: the query belongs to the
          // row, so selecting another row starts that row's history rather than
          // patching the previous one's.
          key={selectedService.service.id}
          serviceId={selectedService.service.id}
          serviceName={selectedService.service.display_name}
          lastCheck={selectedService.last_check}
        />
      )}
    </div>
  );
}

/**
 * Default export alongside the named one: the folder's modules are named
 * exports, and a default import resolves to the same component.
 */
export default ServicesTab;
