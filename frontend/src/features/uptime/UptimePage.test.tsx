/**
 * Component tests for `UptimePage.tsx` — the Uptime & SLA screen at `/uptime`
 * (AAP 0.7.5 Uptime & SLA row, AAP 0.14.2 component tests for every screen that
 * performs an action).
 *
 * The screen's actions are all driven through the real component and the real
 * query layer over the fetch stub in `src/test/render.tsx`:
 *
 * - Choose the window (the `TimeRangePicker` buttons) — both reports re-issue
 *   over the new `from`/`to`.
 * - Choose the host scope (`HostScopeSelector`) — both reports carry the host
 *   (`host_id` on `/uptime`, `host_ids` as a one-element array on
 *   `/reports/sla`) and the summary names it.
 * - Set the availability target (`Field` + `TextInput`, committed on Enter or
 *   blur) — only the SLA report re-issues, with the new `target`; an invalid
 *   draft shows the field message and requests nothing.
 * - Retry a failed report from its panel, and retry both from the page-level
 *   error state when both reports failed.
 * - Export the SLA table (`Export CSV`) — the report already on screen is
 *   serialised to CSV in the browser and named from the report's window,
 *   issuing no request; the control states why it is disabled while the report
 *   failed, is still loading, or carries no host in scope.
 *
 * Four rules the cases pin beyond the actions themselves:
 *
 * - The reports are per-query (AAP 0.4.5): the page passes `slideWindow: false`
 *   to `useMetricRange`, so the 30-second report interval never re-anchors the
 *   window and never re-issues `/uptime` or `/reports/sla`.
 * - The page issues no third report request: the incident timeline renders the
 *   SLA report's own `incidents`, the rows `_collect_incidents` builds for the
 *   same window and host selection that `GET /api/v1/incidents` answers with,
 *   so a page load issues one `/uptime`, one `/reports/sla` and no `/incidents`
 *   request at all.
 * - The summary's Downtime figure and the SLA table's fleet roll-up state one
 *   number for one window: the judged window's unavailable time (its total
 *   minus its up seconds), the rule the report's `downtime_seconds` uses. A
 *   window whose judged host-time holds time no interval covers therefore
 *   reads the same in both, rather than `0s` in the summary beside an
 *   availability below 100 %.
 * - The target is printed with one decimal everywhere it appears: the context
 *   line, the summary's note and the SLA table's header note (`Target 99.9%`).
 *
 * Every case installs its own fetch stub, renders inside a fresh query cache
 * and pins the clock to one fixed instant, so no cache entry, request or timer
 * outlives it (AAP 0.14.2). The export cases additionally stub the two object
 * URL functions and the anchor's `click` — jsdom implements none of them — and
 * restore them in their own `afterEach`.
 */
import { act, fireEvent, screen, waitFor, within } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import type {
  AvailabilityInterval,
  HostSummary,
  Incident,
  SlaFleetReport,
  SlaHostReport,
  SlaReportResponse,
  UptimeResponse,
} from '../../api/types';
import { REPORT_INTERVAL_MS } from '../../hooks/useMetricRange';
import { createFetchStub, renderWithProviders } from '../../test/render';
import type { FetchCall, FetchStub, FetchStubHandlers, StubResponse } from '../../test/render';
import { UptimePage } from './UptimePage';

/* ============================================================================
 * Fixed clock and the windows derived from it
 * ========================================================================== */

/** The instant every case pins "now" to: the report timestamp of AAP 0.4.2. */
const NOW = Date.parse('2026-05-04T10:15:30.000Z');
const HOUR_MS = 3_600_000;

/** ISO-8601 forms, so a wrong instant reads plainly in a failure. */
const NOW_ISO = new Date(NOW).toISOString();
const FROM_ONE_HOUR = new Date(NOW - HOUR_MS).toISOString();
const FROM_SIX_HOURS = new Date(NOW - 6 * HOUR_MS).toISOString();

/* ============================================================================
 * Wording the screen renders — assertions name it, never restate it in prose
 * ========================================================================== */

/** The availability target the SLA report is asked for first: `99.9`, a percentage. */
const DEFAULT_TARGET = 99.9;

/** The inline message a draft outside `(0, 100]` produces. */
const TARGET_ERROR = 'Enter a percentage greater than 0 and at most 100';

/**
 * The page-level sentence when both reports failed: it names the three panels,
 * which all lose their data when the two reports fail at once.
 */
const ALL_FAILED_MESSAGE =
  'The availability summary, SLA report and the incident timeline could not be loaded.';

/** The incident timeline's empty sentence. */
const EMPTY_TIMELINE = 'No incidents in this window.';

/** The SLA table's empty sentence (the `Table` primitive's `empty` prop). */
const EMPTY_SLA = 'No hosts in scope for this window';

/** The export action's visible text, and the label of the group it sits in. */
const EXPORT_ACTION = 'Export CSV';
const EXPORT_LABEL = 'Export';

/**
 * The three reasons the export states when it is unavailable, in the
 * precedence the page applies: a failed report, a report in flight, then a
 * report with no host in scope — the last the same sentence the table's empty
 * surface prints.
 */
const EXPORT_FAILED_REASON = 'The SLA report could not be loaded';
const EXPORT_LOADING_REASON = 'Waiting for the SLA report to load';
const EXPORT_EMPTY_REASON = 'No hosts in scope for this window';

/** The export's header row: the table's ten columns, in the table's own order. */
const CSV_HEADER_LINE =
  'Host,Available (duration),Total (duration),Downtime (duration),Availability (intervals),' +
  'Incidents,MTTA (duration),MTTR (duration),Target,Reconciliation (samples)';

/**
 * The file the default fixtures export: the header, the fleet roll-up, then the
 * hosts worst availability first, each record terminated with CRLF — the same
 * order, figures and units the table renders.
 */
const EXPECTED_CSV =
  `${CSV_HEADER_LINE}\r\n` +
  'Fleet — time-weighted,1h 59m,2h,9s,99.88%,1,2m,10m,below target,not totalled\r\n' +
  'web-1,59m 51s,1h,9s,99.75%,1,2m,10m,below target,120\r\n' +
  'db-1,1h,1h,0s,100.00%,0,not measured,not measured,meets target,120\r\n';

/** The filename those fixtures produce: both window bounds with punctuation dropped. */
const EXPECTED_FILENAME = 'fleetview-sla-20260504T091530000Z-20260504T101530000Z.csv';

/** A host name carrying both characters RFC 4180 quoting exists for. */
const QUOTED_HOST_NAME = 'web, "edge" 1';

/* ============================================================================
 * Display helpers — what the context line must read for a window and target
 * ========================================================================== */

/**
 * The window-bound format the page and the summary share (AAP: UTC bounds,
 * pinned locale). Built here from the same options so the expected string is
 * the exact rendered text, including the UTC suffix the page appends.
 */
const BOUND_FORMAT = new Intl.DateTimeFormat('en-US', {
  dateStyle: 'medium',
  timeStyle: 'short',
  timeZone: 'UTC',
});

/** The context line the page renders for a scope, window and target. */
function expectedContext(scope: string, from: string, to: string, target: string): string {
  const fromText = `${BOUND_FORMAT.format(new Date(from))} UTC`;
  const toText = `${BOUND_FORMAT.format(new Date(to))} UTC`;
  return `Scope: ${scope} · Window: ${fromText} → ${toText} · Target in use: ${target}`;
}

/* ============================================================================
 * Request helpers
 * ========================================================================== */

/** The decoded query string of one recorded request. */
function paramsOf(call: FetchCall): URLSearchParams {
  return new URL(call.url).searchParams;
}

/** The `index`-th recorded call, throwing rather than reading past the end. */
function callAt(calls: readonly FetchCall[], index: number): FetchCall {
  const call = calls[index];
  if (call === undefined) {
    throw new Error(
      `expected a recorded call at index ${String(index)}, saw ${String(calls.length)}`,
    );
  }
  return call;
}

/** The sorted, de-duplicated query-parameter names a request carried. */
function paramNamesOf(call: FetchCall): string[] {
  return [...new Set(paramsOf(call).keys())].sort();
}

/** A uniform API error envelope (AAP 0.7.3) as the stub answers with it. */
function errorEnvelope(
  status: number,
  code: string,
  message: string,
  details: Record<string, unknown> = {},
): StubResponse {
  return { status, body: { error: { code, message, details } } };
}

/* ============================================================================
 * Fixtures — typed from src/api/types.ts, no cast
 * ========================================================================== */

const WEB_HOST: HostSummary = {
  id: 'h1',
  name: 'web-1',
  status: 'up',
  last_report_at: NOW_ISO,
  report_interval_seconds: 30,
  clock_offset_ms: 0,
  agent_version: '1.0.0',
  token_last_four: null,
  token_created_at: null,
  token_revoked_at: null,
  open_alerts: 0,
  labels: {},
};

const DB_HOST: HostSummary = {
  id: 'h2',
  name: 'db-1',
  status: 'up',
  last_report_at: NOW_ISO,
  report_interval_seconds: 30,
  clock_offset_ms: 0,
  agent_version: '1.0.0',
  token_last_four: null,
  token_created_at: null,
  token_revoked_at: null,
  open_alerts: 0,
  labels: {},
};

const HOSTS: HostSummary[] = [WEB_HOST, DB_HOST];

/**
 * The availability intervals of the default hour: 2,190 s up, 9 s down and
 * 1,401 s up again, which is 3,591 s of 3,600 s — 99.75 %, just below the
 * 99.9 default target.
 */
const UPTIME_INTERVALS: AvailabilityInterval[] = [
  {
    id: 1,
    host_id: WEB_HOST.id,
    status: 'up',
    started_at: FROM_ONE_HOUR,
    ended_at: '2026-05-04T09:52:00.000Z',
    reason: null,
  },
  {
    id: 2,
    host_id: WEB_HOST.id,
    status: 'down',
    started_at: '2026-05-04T09:52:00.000Z',
    ended_at: '2026-05-04T09:52:09.000Z',
    reason: 'agent stopped reporting',
  },
  {
    id: 3,
    host_id: WEB_HOST.id,
    status: 'up',
    started_at: '2026-05-04T09:52:09.000Z',
    ended_at: NOW_ISO,
    reason: null,
  },
];

const UPTIME_RESPONSE: UptimeResponse = {
  intervals: UPTIME_INTERVALS,
  totals: {
    total_seconds: 3600,
    up_seconds: 3591,
    down_seconds: 9,
    availability_percent: 99.75,
  },
};

const WEB_ROW: SlaHostReport = {
  host_id: WEB_HOST.id,
  host_name: WEB_HOST.name,
  available_seconds: 3591,
  total_seconds: 3600,
  downtime_seconds: 9,
  availability_percent: 99.75,
  incident_count: 1,
  mtta_seconds: 120,
  mttr_seconds: 600,
  reconciled_sample_count: 120,
  meets_target: false,
};

const DB_ROW: SlaHostReport = {
  host_id: DB_HOST.id,
  host_name: DB_HOST.name,
  available_seconds: 3600,
  total_seconds: 3600,
  downtime_seconds: 0,
  availability_percent: 100,
  incident_count: 0,
  mtta_seconds: null,
  mttr_seconds: null,
  reconciled_sample_count: 120,
  meets_target: true,
};

const SLA_HOST_ROWS: readonly SlaHostReport[] = [WEB_ROW, DB_ROW];

/** The incident timeline, oldest entry first, so the sort is exercised too. */
const INCIDENTS: Incident[] = [
  {
    at: '2026-05-04T09:52:00.000Z',
    kind: 'host_down',
    host_id: WEB_HOST.id,
    host_name: WEB_HOST.name,
    host: WEB_HOST.name,
    summary: 'Host web-1 stopped reporting',
    alert_id: null,
  },
  {
    at: '2026-05-04T09:53:00.000Z',
    kind: 'alert_firing',
    host_id: WEB_HOST.id,
    host_name: WEB_HOST.name,
    host: WEB_HOST.name,
    summary: 'CPU above 90% is firing for web-1',
    alert_id: 42,
  },
];

/* ============================================================================
 * The stub's SLA report — computed from the request it answers
 * ========================================================================== */

function sumBy(rows: readonly SlaHostReport[], pick: (row: SlaHostReport) => number): number {
  return rows.reduce((total, row) => total + pick(row), 0);
}

function meanOrNull(values: readonly number[]): number | null {
  if (values.length === 0) {
    return null;
  }
  const total = values.reduce((sum, value) => sum + value, 0);
  return Math.round(total / values.length);
}

function measured(values: readonly (number | null)[]): number[] {
  return values.filter((value): value is number => value !== null);
}

/** The fleet roll-up of a set of host rows, as `backend/app/services/sla.py` computes it. */
function fleetRollup(rows: readonly SlaHostReport[]): SlaFleetReport {
  const totalSeconds = sumBy(rows, (row) => row.total_seconds);
  const availableSeconds = sumBy(rows, (row) => row.available_seconds);
  return {
    available_seconds: availableSeconds,
    total_seconds: totalSeconds,
    downtime_seconds: sumBy(rows, (row) => row.downtime_seconds),
    availability_percent: totalSeconds === 0 ? 100 : (availableSeconds / totalSeconds) * 100,
    incident_count: sumBy(rows, (row) => row.incident_count),
    host_count: rows.length,
    hosts_below_target: rows.filter((row) => !row.meets_target).length,
    mtta_seconds: meanOrNull(measured(rows.map((row) => row.mtta_seconds))),
    mttr_seconds: meanOrNull(measured(rows.map((row) => row.mttr_seconds))),
  };
}

/**
 * The SLA report the backend would answer for one request: it honours
 * `host_ids` and echoes the `target` and the `window` it was asked for, so the
 * report on screen is the report that was requested.
 */
function slaReportFor(call: FetchCall): SlaReportResponse {
  const query = paramsOf(call);
  const targetText = query.get('target');
  const target = targetText === null ? DEFAULT_TARGET : Number(targetText);
  const scopedIds = query.getAll('host_ids');
  const rows = (
    scopedIds.length === 0
      ? SLA_HOST_ROWS
      : SLA_HOST_ROWS.filter((row) => scopedIds.includes(row.host_id))
  ).map((row) => ({ ...row, meets_target: row.availability_percent >= target }));

  return {
    per_host: rows,
    fleet: fleetRollup(rows),
    incidents: INCIDENTS,
    window: {
      from: query.get('from') ?? FROM_ONE_HOUR,
      to: query.get('to') ?? NOW_ISO,
    },
    target,
  };
}

/* ============================================================================
 * Stub installation and panel lookups
 * ========================================================================== */

/**
 * The handlers every case starts from: the fleet list the scope selector reads
 * and the two reports the page requests. A case overrides a key to fail or
 * narrow one endpoint; a later key in `handlers` replaces the default's value.
 * No handler answers `GET /api/v1/incidents`: the page must not ask for it.
 */
const DEFAULT_HANDLERS: FetchStubHandlers = {
  'GET /api/v1/hosts': () => ({ body: HOSTS }),
  'GET /api/v1/uptime': () => ({ body: UPTIME_RESPONSE }),
  'GET /api/v1/reports/sla': (call) => ({ body: slaReportFor(call) }),
};

/** Installs a fetch stub for one case; `unstubGlobals` restores it afterwards. */
function installStub(overrides: FetchStubHandlers = {}): FetchStub {
  const stub = createFetchStub({ ...DEFAULT_HANDLERS, ...overrides });
  stub.install();
  return stub;
}

/** The context line: the muted `<p>` naming scope, window and target. */
function contextLine(): HTMLElement {
  return screen.getByText(/^Scope: /);
}

/** The availability summary panel, named by its own card title. */
function summaryPanel(): HTMLElement {
  return screen.getByRole('region', { name: /^Availability, last / });
}

/** The SLA report panel. */
function slaPanel(): HTMLElement {
  return screen.getByRole('region', { name: 'SLA report' });
}

/** The incident timeline panel. */
function timelinePanel(): HTMLElement {
  return screen.getByRole('region', { name: 'Incident timeline' });
}

/* ============================================================================
 * The download path — APIs jsdom does not implement
 * ========================================================================== */

/**
 * `URL.createObjectURL` and `URL.revokeObjectURL` do not exist in jsdom, and a
 * real anchor click would ask jsdom to navigate, which it refuses. The export
 * cases install both statics and a `click` spy, and restore them afterwards.
 */
const ORIGINAL_CREATE_OBJECT_URL = Object.getOwnPropertyDescriptor(URL, 'createObjectURL');
const ORIGINAL_REVOKE_OBJECT_URL = Object.getOwnPropertyDescriptor(URL, 'revokeObjectURL');

/** What one case's download handed the browser. */
interface DownloadCapture {
  readonly blobs: Blob[];
  readonly createdUrls: string[];
  readonly revokedUrls: string[];
  readonly anchorDownloads: string[];
}

/** Installs the download APIs for one case and returns what they capture. */
function installDownloadCapture(): DownloadCapture {
  const capture: DownloadCapture = {
    blobs: [],
    createdUrls: [],
    revokedUrls: [],
    anchorDownloads: [],
  };
  URL.createObjectURL = (blob: Blob): string => {
    capture.blobs.push(blob);
    const url = `blob:http://localhost/sla-export-${String(capture.blobs.length)}`;
    capture.createdUrls.push(url);
    return url;
  };
  URL.revokeObjectURL = (url: string): void => {
    capture.revokedUrls.push(url);
  };
  vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(function (
    this: HTMLAnchorElement,
  ): void {
    capture.anchorDownloads.push(this.download);
  });
  return capture;
}

/** Puts `URL` and the anchor prototype back exactly as jsdom had them. */
function uninstallDownloadCapture(): void {
  if (ORIGINAL_CREATE_OBJECT_URL === undefined) {
    Reflect.deleteProperty(URL, 'createObjectURL');
  } else {
    Object.defineProperty(URL, 'createObjectURL', ORIGINAL_CREATE_OBJECT_URL);
  }
  if (ORIGINAL_REVOKE_OBJECT_URL === undefined) {
    Reflect.deleteProperty(URL, 'revokeObjectURL');
  } else {
    Object.defineProperty(URL, 'revokeObjectURL', ORIGINAL_REVOKE_OBJECT_URL);
  }
  vi.restoreAllMocks();
}

/** The one Blob the export created, throwing when it created none. */
function exportedBlob(capture: DownloadCapture): Blob {
  const blob = capture.blobs[0];
  if (blob === undefined) {
    throw new Error('expected the export action to create a Blob, saw none');
  }
  return blob;
}

/** The `download` name of the anchor the export clicked, throwing when it clicked none. */
function exportedFilename(capture: DownloadCapture): string {
  const download = capture.anchorDownloads[0];
  if (download === undefined) {
    throw new Error('expected the export action to click an anchor, saw none');
  }
  return download;
}

/* ============================================================================
 * Cases
 * ========================================================================== */

beforeEach(() => {
  // `setSystemTime` without `useFakeTimers` mocks only the Date constructor, so
  // the page reads a fixed instant while `waitFor` keeps polling on real timers.
  vi.setSystemTime(NOW);
});

afterEach(() => {
  vi.useRealTimers();
});

describe('UptimePage — the default view', () => {
  it('renders both reports over the default one-hour window and the 99.9 target', async () => {
    const stub = installStub();
    renderWithProviders(<UptimePage />);

    // The heading, its region and the one-line context are in place on mount.
    expect(screen.getByRole('heading', { level: 1, name: 'Uptime & SLA' })).toBeInTheDocument();
    expect(contextLine().textContent).toBe(
      expectedContext('Fleet', FROM_ONE_HOUR, NOW_ISO, '99.9%'),
    );

    // Availability summary: the figures from /uptime, the incident count from
    // the SLA report's fleet roll-up, judged against the 99.9 target.
    const summary = summaryPanel();
    expect(summary).toHaveAccessibleName('Availability, last 1h');
    await within(summary).findByText('99.75%');
    expect(within(summary).getByText('Below target')).toBeInTheDocument();
    expect(within(summary).getByText('9s')).toBeInTheDocument();
    expect(within(summary).getByText('1')).toBeInTheDocument();
    expect(within(summary).getByText('Fleet')).toBeInTheDocument();

    // SLA report: the fleet roll-up first, then the two hosts worst first, and
    // the one-decimal target note in the card header.
    const sla = slaPanel();
    const table = await within(sla).findByRole('table', { name: /SLA report by host/ });
    expect(within(sla).getByText('Target 99.9%')).toBeInTheDocument();
    expect(screen.queryByText('Target 99.90%')).toBeNull();
    expect(within(table).getByText('Fleet — time-weighted')).toBeInTheDocument();
    expect(within(table).getByText('web-1')).toBeInTheDocument();
    expect(within(table).getByText('db-1')).toBeInTheDocument();
    expect(within(table).getByText('99.75%')).toBeInTheDocument();
    expect(within(table).getByText('100.00%')).toBeInTheDocument();
    expect(within(table).getAllByText('below target')).toHaveLength(2);
    expect(within(table).getAllByText('meets target')).toHaveLength(1);

    // Incident timeline: newest first, with the alert link only on the row
    // that came from an alert.
    const timeline = timelinePanel();
    await within(timeline).findByText('Host down');
    expect(within(timeline).getByText('Alert firing')).toBeInTheDocument();
    expect(within(timeline).getByText('Host web-1 stopped reporting')).toBeInTheDocument();
    expect(within(timeline).getByText('CPU above 90% is firing for web-1')).toBeInTheDocument();
    expect(within(timeline).getByRole('link', { name: 'View alert #42' })).toBeInTheDocument();
    // The alert link's contract: the row links to the alert itself, which the
    // Alerts page reads from its `alert` search parameter.
    expect(within(timeline).getByRole('link', { name: 'View alert #42' })).toHaveAttribute(
      'href',
      '/alerts?alert=42',
    );
    const timelineRows = within(timeline).getAllByRole('listitem');
    expect(timelineRows).toHaveLength(2);
    expect(timelineRows[0]).toHaveTextContent('Alert firing');
    expect(timelineRows[1]).toHaveTextContent('Host down');

    // Exactly one request per report, carrying the default one-hour window;
    // the target rides on the SLA report alone, and the timeline's rows came
    // from that report, so `/incidents` is never asked for.
    expect(stub.callsFor('GET', '/api/v1/uptime')).toHaveLength(1);
    expect(stub.callsFor('GET', '/api/v1/reports/sla')).toHaveLength(1);
    expect(stub.callsFor('GET', '/api/v1/incidents')).toHaveLength(0);
    expect(stub.callsFor('GET', '/api/v1/hosts')).toHaveLength(1);

    const uptimeCall = callAt(stub.callsFor('GET', '/api/v1/uptime'), 0);
    expect(paramNamesOf(uptimeCall)).toEqual(['from', 'to']);
    expect(paramsOf(uptimeCall).get('from')).toBe(FROM_ONE_HOUR);
    expect(paramsOf(uptimeCall).get('to')).toBe(NOW_ISO);

    const slaCall = callAt(stub.callsFor('GET', '/api/v1/reports/sla'), 0);
    expect(paramNamesOf(slaCall)).toEqual(['from', 'target', 'to']);
    expect(paramsOf(slaCall).get('from')).toBe(FROM_ONE_HOUR);
    expect(paramsOf(slaCall).get('to')).toBe(NOW_ISO);
    expect(paramsOf(slaCall).get('target')).toBe('99.9');
  });
});

describe('UptimePage — the reports stay per-query (AAP 0.4.5)', () => {
  beforeEach(() => {
    // setup.ts resets to real timers in its own beforeEach, which runs first;
    // this one installs the fake clock the report-interval cases advance.
    vi.useFakeTimers();
    vi.setSystemTime(NOW);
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

  it('keeps its window and issues no further report requests across report intervals', async () => {
    const stub = installStub();
    renderWithProviders(<UptimePage />);
    await settle();
    await settle();

    // Both reports have rendered over the default window.
    expect(within(summaryPanel()).getByText('99.75%')).toBeInTheDocument();
    expect(within(slaPanel()).getByText('Target 99.9%')).toBeInTheDocument();
    expect(within(timelinePanel()).getByText('Host down')).toBeInTheDocument();
    const contextBefore = contextLine().textContent;

    // Three report intervals later: the window has not slid, so no report was
    // re-requested for a new cache key. The clock itself moved, so a re-anchor
    // would have read a new instant and produced a new window.
    await advance(REPORT_INTERVAL_MS * 3);
    await settle();

    expect(Date.now()).toBe(NOW + REPORT_INTERVAL_MS * 3);
    expect(stub.callsFor('GET', '/api/v1/uptime')).toHaveLength(1);
    expect(stub.callsFor('GET', '/api/v1/reports/sla')).toHaveLength(1);
    expect(stub.callsFor('GET', '/api/v1/incidents')).toHaveLength(0);

    // The clock really advanced: the host selector's 15 s fallback poll ran.
    expect(stub.callsFor('GET', '/api/v1/hosts').length).toBeGreaterThan(1);

    // Neither the window named on screen nor the panels moved.
    expect(contextLine().textContent).toBe(contextBefore);
    expect(contextLine().textContent).toBe(
      expectedContext('Fleet', FROM_ONE_HOUR, NOW_ISO, '99.9%'),
    );
    expect(summaryPanel()).toHaveAccessibleName('Availability, last 1h');
    expect(within(summaryPanel()).getByText('99.75%')).toBeInTheDocument();
  });
});

describe('UptimePage — the report parameters', () => {
  it('re-issues both reports over the new window when a range is chosen', async () => {
    const stub = installStub();
    renderWithProviders(<UptimePage />);
    await within(summaryPanel()).findByText('99.75%');
    expect(stub.callsFor('GET', '/api/v1/uptime')).toHaveLength(1);

    fireEvent.click(screen.getByRole('button', { name: 'Last 6 hours' }));

    await waitFor(() => expect(stub.callsFor('GET', '/api/v1/uptime')).toHaveLength(2));
    await waitFor(() => expect(stub.callsFor('GET', '/api/v1/reports/sla')).toHaveLength(2));
    // The timeline came along with the SLA report it renders, in one request.
    expect(stub.callsFor('GET', '/api/v1/incidents')).toHaveLength(0);
    expect(stub.callsFor('GET', '/api/v1/hosts')).toHaveLength(1);

    const uptimeCall = callAt(stub.callsFor('GET', '/api/v1/uptime'), 1);
    expect(paramNamesOf(uptimeCall)).toEqual(['from', 'to']);
    expect(paramsOf(uptimeCall).get('from')).toBe(FROM_SIX_HOURS);
    expect(paramsOf(uptimeCall).get('to')).toBe(NOW_ISO);

    const slaCall = callAt(stub.callsFor('GET', '/api/v1/reports/sla'), 1);
    expect(paramNamesOf(slaCall)).toEqual(['from', 'target', 'to']);
    expect(paramsOf(slaCall).get('from')).toBe(FROM_SIX_HOURS);
    expect(paramsOf(slaCall).get('to')).toBe(NOW_ISO);
    expect(paramsOf(slaCall).get('target')).toBe('99.9');

    expect(screen.getByRole('button', { name: 'Last 6 hours' })).toHaveAttribute(
      'aria-pressed',
      'true',
    );
    expect(screen.getByRole('button', { name: 'Last hour' })).toHaveAttribute(
      'aria-pressed',
      'false',
    );
    expect(contextLine().textContent).toBe(
      expectedContext('Fleet', FROM_SIX_HOURS, NOW_ISO, '99.9%'),
    );
    expect(summaryPanel()).toHaveAccessibleName('Availability, last 6h');
  });

  it('re-issues only the SLA report for a target committed on Enter', async () => {
    const stub = installStub();
    renderWithProviders(<UptimePage />);
    await within(slaPanel()).findByRole('table', { name: /SLA report by host/ });

    const input = screen.getByLabelText('Availability target');
    expect(input).toHaveValue(DEFAULT_TARGET);

    // A keystroke is a draft, not a commit: typing on the way to 99.5 asks the
    // server for nothing.
    fireEvent.change(input, { target: { value: '9' } });
    fireEvent.change(input, { target: { value: '99.5' } });
    expect(stub.callsFor('GET', '/api/v1/reports/sla')).toHaveLength(1);

    fireEvent.keyDown(input, { key: 'Enter' });

    await within(slaPanel()).findByText('Target 99.5%');
    expect(stub.callsFor('GET', '/api/v1/reports/sla')).toHaveLength(2);
    expect(stub.callsFor('GET', '/api/v1/uptime')).toHaveLength(1);
    expect(stub.callsFor('GET', '/api/v1/incidents')).toHaveLength(0);

    const slaCall = callAt(stub.callsFor('GET', '/api/v1/reports/sla'), 1);
    expect(paramsOf(slaCall).get('target')).toBe('99.5');
    expect(paramsOf(slaCall).get('from')).toBe(FROM_ONE_HOUR);
    expect(paramsOf(slaCall).get('to')).toBe(NOW_ISO);

    // The target is printed with one decimal in every place it appears, and
    // the summary's verdict follows the committed target: 99.75 meets 99.5.
    expect(contextLine().textContent).toBe(
      expectedContext('Fleet', FROM_ONE_HOUR, NOW_ISO, '99.5%'),
    );
    const summary = summaryPanel();
    expect(
      within(summary).getByText(/Availability target 99\.5% — a report parameter/),
    ).toBeInTheDocument();
    expect(within(summary).getByText('Meets target')).toBeInTheDocument();
    expect(screen.queryByText('Target 99.50%')).toBeNull();
    expect(screen.queryByText('Target 99.9%')).toBeNull();
  });

  it('commits the target when the field loses focus and accepts 100 as the upper bound', async () => {
    const stub = installStub();
    renderWithProviders(<UptimePage />);
    await within(slaPanel()).findByRole('table', { name: /SLA report by host/ });

    const input = screen.getByLabelText('Availability target');
    fireEvent.change(input, { target: { value: '100' } });
    expect(stub.callsFor('GET', '/api/v1/reports/sla')).toHaveLength(1);

    // React's `onBlur` listens for the bubbling `focusout` event.
    fireEvent.focusOut(input);

    await within(slaPanel()).findByText('Target 100.0%');
    expect(stub.callsFor('GET', '/api/v1/reports/sla')).toHaveLength(2);
    const slaCall = callAt(stub.callsFor('GET', '/api/v1/reports/sla'), 1);
    expect(paramsOf(slaCall).get('target')).toBe('100');
    expect(contextLine().textContent).toBe(
      expectedContext('Fleet', FROM_ONE_HOUR, NOW_ISO, '100.0%'),
    );
    // 99.75 does not meet a 100 % target.
    expect(within(summaryPanel()).getByText('Below target')).toBeInTheDocument();
  });

  it.each(['0', '100.5', '', 'abc'])(
    'refuses %j as a target: a field message and no request',
    async (draft) => {
      const stub = installStub();
      renderWithProviders(<UptimePage />);
      await within(slaPanel()).findByRole('table', { name: /SLA report by host/ });

      const input = screen.getByLabelText('Availability target');
      fireEvent.change(input, { target: { value: draft } });
      fireEvent.keyDown(input, { key: 'Enter' });

      const message = await screen.findByRole('alert');
      expect(message).toHaveTextContent(TARGET_ERROR);
      expect(input).toHaveAttribute('aria-invalid', 'true');

      // The previously committed target stays in use and nothing is requested.
      expect(stub.callsFor('GET', '/api/v1/reports/sla')).toHaveLength(1);
      expect(stub.callsFor('GET', '/api/v1/uptime')).toHaveLength(1);
      expect(stub.callsFor('GET', '/api/v1/incidents')).toHaveLength(0);
      expect(contextLine().textContent).toBe(
        expectedContext('Fleet', FROM_ONE_HOUR, NOW_ISO, '99.9%'),
      );

      // The message clears as soon as the draft changes.
      fireEvent.change(input, { target: { value: '99.5' } });
      expect(screen.queryByRole('alert')).toBeNull();
    },
  );

  it('scopes both reports to the chosen host and names it on the summary', async () => {
    const stub = installStub();
    renderWithProviders(<UptimePage />);
    await within(slaPanel()).findByRole('table', { name: /SLA report by host/ });

    const scopeGroup = screen.getByRole('group', { name: 'Report host scope' });
    const hostSelect = within(scopeGroup).getByLabelText('Host');
    await within(scopeGroup).findByRole('option', { name: 'web-1 (up)' });

    fireEvent.change(hostSelect, { target: { value: WEB_HOST.id } });

    await waitFor(() => expect(stub.callsFor('GET', '/api/v1/uptime')).toHaveLength(2));
    await waitFor(() => expect(stub.callsFor('GET', '/api/v1/reports/sla')).toHaveLength(2));
    // The timeline is scoped through the report it renders, with no request of
    // its own.
    expect(stub.callsFor('GET', '/api/v1/incidents')).toHaveLength(0);

    const uptimeCall = callAt(stub.callsFor('GET', '/api/v1/uptime'), 1);
    expect(paramNamesOf(uptimeCall)).toEqual(['from', 'host_id', 'to']);
    expect(paramsOf(uptimeCall).get('host_id')).toBe(WEB_HOST.id);
    expect(paramsOf(uptimeCall).get('from')).toBe(FROM_ONE_HOUR);
    expect(paramsOf(uptimeCall).get('to')).toBe(NOW_ISO);

    const slaCall = callAt(stub.callsFor('GET', '/api/v1/reports/sla'), 1);
    expect(paramNamesOf(slaCall)).toEqual(['from', 'host_ids', 'target', 'to']);
    expect(paramsOf(slaCall).getAll('host_ids')).toEqual([WEB_HOST.id]);
    expect(paramsOf(slaCall).get('target')).toBe('99.9');
    expect(paramsOf(slaCall).get('from')).toBe(FROM_ONE_HOUR);
    expect(paramsOf(slaCall).get('to')).toBe(NOW_ISO);

    await waitFor(() =>
      expect(contextLine().textContent).toBe(
        expectedContext('web-1', FROM_ONE_HOUR, NOW_ISO, '99.9%'),
      ),
    );
    expect(within(summaryPanel()).getByText('web-1')).toBeInTheDocument();
    expect(hostSelect).toHaveValue(WEB_HOST.id);
  });
});

describe('UptimePage — failure and retry', () => {
  it('shows an SLA failure on every panel; the timeline Retry re-issues it alone', async () => {
    let slaAttempts = 0;
    const stub = installStub({
      'GET /api/v1/reports/sla': (call) => {
        slaAttempts += 1;
        return slaAttempts === 1
          ? errorEnvelope(500, 'internal_error', 'The SLA report is unavailable.')
          : { body: slaReportFor(call) };
      },
    });
    renderWithProviders(<UptimePage />);

    // The timeline renders the report's own `incidents`, so the report's
    // failure is the timeline's failure too — as it is the summary's, which
    // reads its incident count from the same report.
    const timeline = timelinePanel();
    const timelineAlert = await within(timeline).findByRole('alert');
    expect(timelineAlert).toHaveTextContent('The SLA report is unavailable.');
    await within(slaPanel()).findByRole('alert');
    await within(summaryPanel()).findByRole('alert');
    // One report failed, not both: the panels stay and no page-level error
    // replaces them.
    expect(screen.queryByText(ALL_FAILED_MESSAGE)).toBeNull();

    fireEvent.click(within(timeline).getByRole('button', { name: 'Retry' }));

    // The timeline panel's Retry re-issues the SLA report alone: the uptime
    // summary's request is not repeated and no incidents request is ever made.
    await within(timeline).findByText('Host down');
    expect(within(timeline).queryByRole('alert')).toBeNull();
    await within(slaPanel()).findByRole('table', { name: /SLA report by host/ });
    await within(summaryPanel()).findByText('99.75%');
    expect(stub.callsFor('GET', '/api/v1/reports/sla')).toHaveLength(2);
    expect(stub.callsFor('GET', '/api/v1/uptime')).toHaveLength(1);
    expect(stub.callsFor('GET', '/api/v1/incidents')).toHaveLength(0);
  });

  it('fails the table and timeline on an SLA error; the table Retry recovers both', async () => {
    let slaAttempts = 0;
    const stub = installStub({
      'GET /api/v1/reports/sla': (call) => {
        slaAttempts += 1;
        return slaAttempts === 1
          ? errorEnvelope(500, 'internal_error', 'The SLA report is unavailable.')
          : { body: slaReportFor(call) };
      },
    });
    renderWithProviders(<UptimePage />);

    const sla = slaPanel();
    const alert = await within(sla).findByRole('alert');
    expect(alert).toHaveTextContent('The SLA report is unavailable.');
    // The timeline is not unaffected: it renders the report's own `incidents`,
    // so the same failure is its failure. The summary carries it too because
    // it reads its incident count from the SLA report.
    await within(timelinePanel()).findByRole('alert');
    await within(summaryPanel()).findByRole('alert');
    expect(screen.queryByText(ALL_FAILED_MESSAGE)).toBeNull();

    fireEvent.click(within(sla).getByRole('button', { name: 'Retry' }));

    await within(sla).findByRole('table', { name: /SLA report by host/ });
    await within(timelinePanel()).findByText('Host down');
    await within(summaryPanel()).findByText('99.75%');
    expect(within(sla).queryByRole('alert')).toBeNull();
    expect(within(timelinePanel()).queryByRole('alert')).toBeNull();
    expect(stub.callsFor('GET', '/api/v1/reports/sla')).toHaveLength(2);
    expect(stub.callsFor('GET', '/api/v1/uptime')).toHaveLength(1);
    expect(stub.callsFor('GET', '/api/v1/incidents')).toHaveLength(0);
  });

  it('degrades only the summary when /uptime fails, and its Retry re-runs the SLA report too', async () => {
    let uptimeAttempts = 0;
    const stub = installStub({
      'GET /api/v1/uptime': () => {
        uptimeAttempts += 1;
        return uptimeAttempts === 1
          ? errorEnvelope(503, 'unavailable', 'The uptime store is unavailable.')
          : { body: UPTIME_RESPONSE };
      },
    });
    renderWithProviders(<UptimePage />);

    const summary = summaryPanel();
    const alert = await within(summary).findByRole('alert');
    expect(alert).toHaveTextContent('The uptime store is unavailable.');
    // The table and the timeline are unaffected by the failed summary.
    await within(slaPanel()).findByRole('table', { name: /SLA report by host/ });
    await within(timelinePanel()).findByText('Host down');

    // The summary carries the incident count from the SLA report, so its retry
    // re-runs both queries.
    fireEvent.click(within(summary).getByRole('button', { name: 'Retry' }));

    await within(summary).findByText('99.75%');
    expect(within(summary).queryByRole('alert')).toBeNull();
    expect(stub.callsFor('GET', '/api/v1/uptime')).toHaveLength(2);
    expect(stub.callsFor('GET', '/api/v1/reports/sla')).toHaveLength(2);
    expect(stub.callsFor('GET', '/api/v1/incidents')).toHaveLength(0);
  });

  it('shows one page-level error when both reports fail and retries both', async () => {
    const attempts = { uptime: 0, sla: 0 };
    const stub = installStub({
      'GET /api/v1/uptime': () => {
        attempts.uptime += 1;
        return attempts.uptime === 1
          ? errorEnvelope(503, 'unavailable', 'Uptime is unavailable.')
          : { body: UPTIME_RESPONSE };
      },
      'GET /api/v1/reports/sla': (call) => {
        attempts.sla += 1;
        return attempts.sla === 1
          ? errorEnvelope(503, 'unavailable', 'The SLA report is unavailable.')
          : { body: slaReportFor(call) };
      },
    });
    renderWithProviders(<UptimePage />);

    await screen.findByText(ALL_FAILED_MESSAGE);
    const pageAlert = screen.getByRole('alert');
    expect(pageAlert).toHaveTextContent(ALL_FAILED_MESSAGE);
    expect(pageAlert).toHaveTextContent('Uptime is unavailable.');
    // No panel is left to degrade to.
    expect(screen.queryByRole('region', { name: /^Availability, last / })).toBeNull();
    expect(screen.queryByRole('region', { name: 'SLA report' })).toBeNull();
    expect(screen.queryByRole('region', { name: 'Incident timeline' })).toBeNull();

    fireEvent.click(screen.getByRole('button', { name: 'Retry' }));

    // The panels return as soon as the retried reports succeed.
    await screen.findByRole('region', { name: /^Availability, last / });
    await within(summaryPanel()).findByText('99.75%');
    await within(slaPanel()).findByRole('table', { name: /SLA report by host/ });
    await within(timelinePanel()).findByText('Host down');
    expect(screen.queryByText(ALL_FAILED_MESSAGE)).toBeNull();
    expect(stub.callsFor('GET', '/api/v1/uptime')).toHaveLength(2);
    expect(stub.callsFor('GET', '/api/v1/reports/sla')).toHaveLength(2);
    expect(stub.callsFor('GET', '/api/v1/incidents')).toHaveLength(0);
  });

  it('shows a server 422 that names the target on the field', async () => {
    const stub = installStub({
      'GET /api/v1/reports/sla': () =>
        errorEnvelope(422, 'validation_error', 'The SLA report request is invalid.', {
          fields: { target: 'target must be at most 100' },
        }),
    });
    renderWithProviders(<UptimePage />);

    expect(await screen.findByText('target must be at most 100')).toBeInTheDocument();
    expect(screen.getByLabelText('Availability target')).toHaveAttribute('aria-invalid', 'true');

    const sla = slaPanel();
    const alert = await within(sla).findByRole('alert');
    expect(alert).toHaveTextContent('The SLA report request is invalid.');
    expect(stub.callsFor('GET', '/api/v1/reports/sla')).toHaveLength(1);
  });
});

describe('UptimePage — an empty window', () => {
  it('states the empty result in each panel instead of drawing an empty table', async () => {
    const stub = installStub({
      'GET /api/v1/uptime': () => ({
        body: {
          intervals: [
            {
              id: 1,
              host_id: WEB_HOST.id,
              status: 'up',
              started_at: FROM_ONE_HOUR,
              ended_at: NOW_ISO,
              reason: null,
            },
            {
              id: 2,
              host_id: DB_HOST.id,
              status: 'up',
              started_at: FROM_ONE_HOUR,
              ended_at: NOW_ISO,
              reason: null,
            },
          ],
          totals: {
            total_seconds: 3600,
            up_seconds: 3600,
            down_seconds: 0,
            availability_percent: 100,
          },
        } satisfies UptimeResponse,
      }),
      'GET /api/v1/reports/sla': (call) => ({
        // No host in scope and no incidents in the window: an empty per-host
        // list, the roll-up it implies and an empty timeline the report carries.
        body: {
          ...slaReportFor(call),
          per_host: [],
          fleet: fleetRollup([]),
          incidents: [],
        },
      }),
    });
    renderWithProviders(<UptimePage />);

    // A fully available hour: 100.00 %, no downtime, and the incident count is
    // the SLA report's fleet roll-up (0) rather than the two intervals /uptime
    // carried.
    const summary = summaryPanel();
    await within(summary).findByText('100.00%');
    expect(within(summary).getByText('Meets target')).toBeInTheDocument();
    expect(within(summary).getByText('0s')).toBeInTheDocument();
    expect(within(summary).getByText('0')).toBeInTheDocument();

    // No host in scope: the table states it and still carries its target note.
    const sla = slaPanel();
    expect(await within(sla).findByText(EMPTY_SLA)).toBeInTheDocument();
    expect(within(sla).getByText('Target 99.9%')).toBeInTheDocument();

    // No incidents: the timeline states it rather than rendering an empty list,
    // and the empty rows came from the report, with no incidents request made.
    const timeline = timelinePanel();
    expect(await within(timeline).findByText(EMPTY_TIMELINE)).toBeInTheDocument();
    expect(within(timeline).queryByRole('list')).toBeNull();
    expect(stub.callsFor('GET', '/api/v1/incidents')).toHaveLength(0);
  });
});

describe('UptimePage — the summary downtime and the SLA table agree', () => {
  it('reports the uncovered time of the judged window as downtime, not 0s', async () => {
    // A host enrolled 695 s before "now": its share of the hour runs from
    // 10:03:55, its first up interval starts 7 s later at 10:04:02, so 688 s
    // are covered by an interval and the remaining 7 s by none. `/uptime`
    // therefore answers `down_seconds: 0` beside an availability of 688 / 695
    // while the SLA report carries that 7 s as the window's downtime.
    const uncoveredRow: SlaHostReport = {
      ...WEB_ROW,
      available_seconds: 688,
      total_seconds: 695,
      downtime_seconds: 7,
      availability_percent: (688 / 695) * 100,
      meets_target: false,
    };
    installStub({
      'GET /api/v1/uptime': () => ({
        body: {
          intervals: [
            {
              id: 1,
              host_id: WEB_HOST.id,
              status: 'up',
              started_at: '2026-05-04T10:04:02.000Z',
              ended_at: NOW_ISO,
              reason: null,
            },
          ],
          totals: {
            total_seconds: 695,
            up_seconds: 688,
            down_seconds: 0,
            availability_percent: (688 / 695) * 100,
          },
        } satisfies UptimeResponse,
      }),
      'GET /api/v1/reports/sla': (call) => ({
        body: {
          ...slaReportFor(call),
          per_host: [uncoveredRow],
          fleet: fleetRollup([uncoveredRow]),
        },
      }),
    });
    renderWithProviders(<UptimePage />);

    // The summary reads its downtime as the window's unavailable time (695 s
    // minus 688 s), never as the recorded-down figure, which would read `0s`
    // beside an availability below 100 %.
    const summary = summaryPanel();
    await within(summary).findByText('98.99%');
    const summaryDowntime = within(summary).getByText('7s');
    expect(within(summary).queryByText('0s')).toBeNull();

    // The SLA table's fleet roll-up carries that same 7 s for the same window.
    const table = await within(slaPanel()).findByRole('table', { name: /SLA report by host/ });
    const fleetRow = within(table)
      .getAllByRole('row')
      .find((row) => within(row).queryByText('Fleet — time-weighted') !== null);
    if (fleetRow === undefined) {
      throw new Error('expected the SLA table to render its fleet roll-up row');
    }
    // The downtime column is located from the rendered headers, so the case
    // compares the two figures rather than restating a column index.
    const downtimeColumn = within(table)
      .getAllByRole('columnheader')
      .findIndex((header) => header.textContent?.startsWith('Downtime') === true);
    expect(downtimeColumn).toBeGreaterThan(-1);
    const fleetDowntime = within(fleetRow).getAllByRole('cell')[downtimeColumn];
    expect(fleetDowntime?.textContent).toBe('7s');
    expect(summaryDowntime.textContent).toBe(fleetDowntime?.textContent);
  });
});

/* ============================================================================
 * The export action (plan 0.7.5: "export the table")
 * ========================================================================== */

describe('UptimePage — the SLA table export', () => {
  let capture: DownloadCapture;

  beforeEach(() => {
    capture = installDownloadCapture();
  });

  afterEach(() => {
    uninstallDownloadCapture();
  });

  /** The export slot's group: the visible "Export" label and the button beneath it. */
  function exportSlot(): HTMLElement {
    return screen.getByRole('group', { name: EXPORT_LABEL });
  }

  /** The export action itself. */
  function exportButton(): HTMLElement {
    return within(exportSlot()).getByRole('button', { name: EXPORT_ACTION });
  }

  /**
   * Runs the object-URL revoke the export defers to the next tick, so no timer
   * outlives the case and no callback runs after the stubs are restored.
   */
  async function runRevokeTimer(): Promise<void> {
    await act(async () => {
      await new Promise<void>((resolve) => {
        window.setTimeout(resolve, 0);
      });
    });
  }

  it('downloads the table on screen as CSV named from the report window', async () => {
    const stub = installStub();
    renderWithProviders(<UptimePage />);
    const table = await within(slaPanel()).findByRole('table', { name: /SLA report by host/ });

    const button = exportButton();
    expect(button).toBeEnabled();

    fireEvent.click(button);

    // The file is the table: the header row, the fleet roll-up, then the hosts
    // worst availability first, every record terminated with CRLF.
    const blob = exportedBlob(capture);
    expect(blob.type).toBe('text/csv;charset=utf-8');
    expect(await blob.text()).toBe(EXPECTED_CSV);

    // The header row is the rendered table's own column headers, in order, so
    // the file and the screen cannot state different columns.
    const headerCells = within(table)
      .getAllByRole('columnheader')
      .map((cell) => cell.textContent);
    expect(headerCells.join(',')).toBe(CSV_HEADER_LINE);

    // The download is named from the report's window, and the object URL the
    // click used is released on the tick after the click.
    expect(exportedFilename(capture)).toBe(EXPECTED_FILENAME);
    expect(capture.createdUrls).toHaveLength(1);
    await runRevokeTimer();
    expect(capture.revokedUrls).toEqual(capture.createdUrls);

    // The rows were already on screen: the export asked the server for nothing.
    expect(stub.callsFor('GET', '/api/v1/reports/sla')).toHaveLength(1);
    expect(stub.callsFor('GET', '/api/v1/uptime')).toHaveLength(1);
    expect(stub.callsFor('GET', '/api/v1/incidents')).toHaveLength(0);
  });

  it('is disabled with its reason while the SLA report is still loading', () => {
    installStub({
      'GET /api/v1/reports/sla': () => new Promise<StubResponse>(() => undefined),
    });
    renderWithProviders(<UptimePage />);

    const button = exportButton();
    expect(button).toBeDisabled();
    expect(button).toHaveAccessibleDescription(EXPORT_LOADING_REASON);
    expect(within(exportSlot()).getByText(EXPORT_LOADING_REASON)).toBeInTheDocument();
    expect(capture.blobs).toHaveLength(0);
  });

  it('is disabled with its reason when the report carries no host in scope', async () => {
    installStub({
      'GET /api/v1/reports/sla': (call) => ({
        body: { ...slaReportFor(call), per_host: [], fleet: fleetRollup([]) },
      }),
    });
    renderWithProviders(<UptimePage />);

    // The table states the empty scope itself, and the export states why it has
    // nothing to write.
    await within(slaPanel()).findByText(EMPTY_SLA);
    const button = exportButton();
    expect(button).toBeDisabled();
    expect(button).toHaveAccessibleDescription(EXPORT_EMPTY_REASON);
  });

  it('is disabled with its reason when the SLA report failed to load', async () => {
    installStub({
      'GET /api/v1/reports/sla': () =>
        errorEnvelope(500, 'internal_error', 'The SLA report is unavailable.'),
    });
    renderWithProviders(<UptimePage />);

    await within(slaPanel()).findByRole('alert');
    const button = exportButton();
    expect(button).toBeDisabled();
    expect(button).toHaveAccessibleDescription(EXPORT_FAILED_REASON);

    // A disabled export writes nothing, even when it is clicked.
    fireEvent.click(button);
    expect(capture.blobs).toHaveLength(0);
  });

  it('quotes a host name carrying a comma and a double quote per RFC 4180', async () => {
    const quotedRow: SlaHostReport = { ...WEB_ROW, host_name: QUOTED_HOST_NAME };
    installStub({
      'GET /api/v1/reports/sla': (call) => ({
        body: {
          ...slaReportFor(call),
          per_host: [quotedRow],
          fleet: fleetRollup([quotedRow]),
        },
      }),
    });
    renderWithProviders(<UptimePage />);
    await within(slaPanel()).findByRole('table', { name: /SLA report by host/ });

    fireEvent.click(exportButton());

    expect(await exportedBlob(capture).text()).toBe(
      `${CSV_HEADER_LINE}\r\n` +
        'Fleet — time-weighted,59m 51s,1h,9s,99.75%,1,2m,10m,below target,not totalled\r\n' +
        `"web, ""edge"" 1",59m 51s,1h,9s,99.75%,1,2m,10m,below target,120\r\n`,
    );
    await runRevokeTimer();
  });
});
