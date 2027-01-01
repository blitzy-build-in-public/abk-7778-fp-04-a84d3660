/**
 * UptimePage — the Uptime & SLA screen at `/uptime` (plan 0.7.5, 0.7.1, 0.11.1).
 *
 * The route element `router.tsx` mounts inside `AppShell` and `RequireAuth`. It
 * owns the three report parameters — the window, the host scope and the
 * availability target — the export action that serialises the SLA table, and
 * the two on-demand report queries; the panels it composes (`UptimeSummary`,
 * `SlaReportTable`, `IncidentTimeline`) are presentational and receive
 * everything as props. Every dashboard role may read this screen (`viewer+`,
 * plan 0.7.3), so no role gate is rendered here, and the page renders no shell,
 * sidebar or header of its own.
 *
 * The rules the screen keeps:
 *
 * - **Reports are per-query (plan 0.4.5).** `useUptime` and `useSlaReport` are
 *   called with their own parameter objects and no interval is configured: this
 *   file adds no `refetchInterval`, no `useStream` subscription, no timer and no
 *   refresh control. A parameter change is what re-runs a report. Both queries
 *   keep their previous rows on screen while the next report loads: the SLA
 *   table marks itself `Updating…` and `aria-busy` instead of blanking, and the
 *   timeline keeps its rows under `aria-busy` the same way, because both read
 *   the one SLA report that holds its previous report (`keepPrevious`).
 * - **The incident timeline is read from the SLA report.** The report's
 *   `incidents` come from the same `_collect_incidents` builder, over the same
 *   window and host selection, that `GET /api/v1/incidents` answers with, and
 *   this screen's widest range is 30 days (`RANGE_OPTIONS`), inside the
 *   report's 180-day timeline span. The page therefore issues no separate
 *   `/incidents` request — one `_collect_incidents` read per page load — and
 *   the timeline renders the report's own rows. `GET /api/v1/incidents` stays
 *   for consumers that need the timeline alone.
 * - **The window comes from the dashboard's one range control (plan 0.6.4 gap
 *   2).** `useMetricRange` turns the selected range into the `from`/`to` pair
 *   the reports are requested over. No `step`, `bucket`, `resolution` or
 *   `interval` parameter is ever produced here: resolution is the server's
 *   decision (plan 0.4.4), and this screen displays no resolution label.
 *   `pollIntervalMs` is deliberately ignored and the window is fixed: the
 *   hook's anchor timer is off (`slideWindow: false`), so `from`/`to` change
 *   only when a range is chosen — the reports are per-query (plan 0.4.5).
 * - **A parameter only re-runs what depends on it.** `target` enters the SLA
 *   query alone; the host filter enters both and is omitted entirely when no
 *   host is selected (`host_id` on `/uptime`, `host_ids` as a one-element array
 *   on `/reports/sla`). Changing the target therefore cannot re-issue the
 *   availability summary.
 * - **The incident count has one source.** `GET /api/v1/uptime`'s `totals`
 *   carries only `total_seconds`, `up_seconds`, `down_seconds` and
 *   `availability_percent`, so the summary's incident count is read from the
 *   SLA report's `fleet.incident_count` — the same interval-derived source
 *   (plan 0.4.6). No field is fabricated to fill the gap.
 * - **The SLA table exports to CSV in the browser (plan 0.7.5).** The export
 *   action beside the three parameters serialises the report already on screen
 *   with `SlaReportTable.slaReportCsv` — the table's own rows, figures and
 *   units — into a `Blob` downloaded through an object URL, named by
 *   `slaCsvFilename` from the report's window. No endpoint is involved and the
 *   server is asked for nothing: the rows are already client-side, and plan
 *   0.9.2 excludes no such capability. The browser's own download affordance is
 *   invisible to the page, so the action confirms itself with the shared `Toast`
 *   primitive (plan 0.6.2, 0.14.1) naming what was exported and the file it was
 *   named — the screen owns that toast because `Toast` has no provider. The
 *   control is disabled, with the reason stated beside it, while the SLA report
 *   failed to load, while it is still in flight, and while it carries no host
 *   in scope. Maintenance windows, escalation policies and notification
 *   preferences are excluded; silencing an alert lives on the Alerts page, and
 *   this screen only reports.
 *
 * Every colour, spacing, radius, shadow, font size and line height comes from
 * `theme.ts` (plan 0.6.5), and no raw `<button>`, `<input>`, `<select>` or
 * `<table>` appears here: the window is the `TimeRangePicker`, the host scope is
 * the shared `HostScopeSelector`, the target is a `Field` + `TextInput`, the
 * export is a `Button`, and the three panels own their `Card`s — this page wraps
 * none of them in a second one.
 */
import { useId, useState } from 'react';
import type { ChangeEvent, CSSProperties, KeyboardEvent, ReactElement } from 'react';

import { ApiRequestError } from '../../api/client';
import { useSlaReport, useUptime } from '../../api/queries';
import type { TimeWindow } from '../../api/queries';
import type { Incident, SlaReportResponse } from '../../api/types';
import { TimeRangePicker } from '../../components/charts/TimeRangePicker';
import { Button } from '../../components/ui/Button';
import { Field, TextInput } from '../../components/ui/Field';
import { StateMessage } from '../../components/ui/StateMessage';
import { Toast } from '../../components/ui/Toast';
import { RANGE_OPTIONS, useMetricRange } from '../../hooks/useMetricRange';
import { colors, fonts, fontSizes, lineHeight, space } from '../../theme';
import { EMPTY_FLEET_HOST_SCOPE, HostScopeSelector } from '../fleet/HostScopeSelector';
import type { FleetHostScope } from '../fleet/HostScopeSelector';
import { IncidentTimeline } from './IncidentTimeline';
import { SlaReportTable, slaCsvFilename, slaReportCsv } from './SlaReportTable';
import { UptimeSummary, formatTargetPercent } from './UptimeSummary';

/* ============================================================================
 * Wording and fixed values — no design values live here (plan 0.6.5)
 * ========================================================================== */

/** The page's one top-level heading; the three panels title themselves `<h2>`. */
const PAGE_TITLE = 'Uptime & SLA';

/** Accessible name of the page region, which holds the heading and the panels. */
const PAGE_LABEL = 'Uptime and SLA';

/** Accessible name of the group holding the report parameters and the export action. */
const PARAMETERS_LABEL = 'Report parameters';

/** Visible label of the window control's group, and its accessible name. */
const WINDOW_LABEL = 'Window';

/** Accessible name of the host selector, distinct from the shell header's own. */
const HOST_SCOPE_LABEL = 'Report host scope';

/** Visible label of the availability target field, and its accessible name. */
const TARGET_LABEL = 'Availability target';

/**
 * States when the target is applied — the field commits on Enter or blur, never
 * on a keystroke, so typing `9` on the way to `99.9` issues no request.
 */
const TARGET_HINT = 'Applied on Enter or when the field loses focus.';

/** The inline message for a draft that is not a percentage in `(0, 100]`. */
const TARGET_ERROR = 'Enter a percentage greater than 0 and at most 100';

/** Plan 0.7.3's `target=99.9` default, which is what the report is asked for first. */
const DEFAULT_TARGET = 99.9;

/** The bounds the server enforces with `Query(gt=0, le=100)`; mirrored on the input. */
const TARGET_MIN = 0;
const TARGET_MAX = 100;
const TARGET_STEP = 0.1;

/** Visible label of the export slot's group, which names the action beside it. */
const EXPORT_LABEL = 'Export';

/** The export action's own text: what it writes is the SLA table (plan 0.7.5). */
const EXPORT_ACTION = 'Export CSV';

/** Leads the export's success toast, which names the file the download was given. */
const EXPORT_CONFIRMATION_PREFIX = 'Exported SLA report as ';

/**
 * Why the export is unavailable, in the order an operator meets the three
 * cases: a report that failed cannot be written, a report still in flight has
 * no rows yet, and a report with no host in scope has nothing to write.
 */
const EXPORT_FAILED_REASON = 'The SLA report could not be loaded';
const EXPORT_LOADING_REASON = 'Waiting for the SLA report to load';
const EXPORT_EMPTY_REASON = 'No hosts in scope for this window';

/** MIME type of the downloaded file: UTF-8 CSV, so a host name outside ASCII survives. */
const CSV_MIME_TYPE = 'text/csv;charset=utf-8';

/** The scope name the summary panel falls back to when no host is selected. */
const FLEET_LABEL = 'Fleet';

/** Said in place of a failure sentence the error carried none for. */
const REPORT_ERROR_FALLBACK = 'The report could not be loaded.';

/**
 * The page-level sentence for the one case the panels cannot state themselves:
 * every report failed, so there is nothing for any of them to degrade to.
 */
const ALL_FAILED_MESSAGE =
  'The availability summary, SLA report and the incident timeline could not be loaded.';

/**
 * UTC bounds of the resolved window, formatted exactly as the summary panel
 * formats it, so the two readings of one window cannot disagree. The locale is
 * pinned because the dashboard is single-locale (plan 0.9.2 excludes
 * internationalisation).
 *
 * `dateStyle` and `timeStyle` cannot be combined with a `timeZoneName`
 * component option, so the zone is appended as text where a bound is rendered.
 */
const WINDOW_BOUND_FORMAT = new Intl.DateTimeFormat('en-US', {
  dateStyle: 'medium',
  timeStyle: 'short',
  timeZone: 'UTC',
});

/* ============================================================================
 * Display helpers
 * ========================================================================== */

/**
 * Hand a text file to the browser as a download.
 *
 * The file never leaves the page: the CSV is built from the report already on
 * screen, wrapped in a `Blob`, and reached through one object URL that an
 * anchor's `download` attribute names. The anchor is inserted, clicked and
 * removed in the same turn, and the URL is revoked on the next tick rather than
 * immediately, so the download the click started still finds the blob. No
 * endpoint is asked for anything and nothing is added to the page's state.
 */
function downloadCsv(csv: string, filename: string): void {
  const url = URL.createObjectURL(new Blob([csv], { type: CSV_MIME_TYPE }));
  const anchor = document.createElement('a');
  anchor.href = url;
  anchor.download = filename;
  document.body.append(anchor);
  anchor.click();
  anchor.remove();
  window.setTimeout(() => {
    URL.revokeObjectURL(url);
  }, 0);
}

/** One window bound in UTC; a bound that cannot be parsed is shown as given. */
function formatWindowBound(value: string): string {
  const ms = Date.parse(value);
  if (Number.isNaN(ms)) {
    return value;
  }
  return `${WINDOW_BOUND_FORMAT.format(new Date(ms))} UTC`;
}

/** The resolved window as `from → to`, for the context line and the panels. */
function formatWindow(window: TimeWindow): string {
  return `${formatWindowBound(window.from)} → ${formatWindowBound(window.to)}`;
}

/**
 * Normalises a failed query into a sentence, or `null` when there is no failure.
 *
 * `ApiRequestError` carries the server's own message and a stable code; an
 * empty message falls back to the code so a failure is never rendered as an
 * empty box. Anything else keeps its message when it is an `Error` with one and
 * otherwise gets the generic sentence — never `String(error)` on an arbitrary
 * object, which would print `[object Object]`.
 */
function errorText(error: unknown): string | null {
  if (error === null || error === undefined) {
    return null;
  }
  if (error instanceof ApiRequestError) {
    return error.message !== ''
      ? error.message
      : `${REPORT_ERROR_FALLBACK} (${error.code})`;
  }
  if (error instanceof Error && error.message !== '') {
    return error.message;
  }
  return REPORT_ERROR_FALLBACK;
}

/** The first non-empty string of a `details` value: a string or a list of strings. */
function firstMessage(value: unknown): string | null {
  if (typeof value === 'string') {
    const trimmed = value.trim();
    return trimmed === '' ? null : trimmed;
  }
  if (Array.isArray(value)) {
    // `Array.isArray` narrows to `any[]`; the element type is restored before a read.
    const entries: readonly unknown[] = value;
    for (const entry of entries) {
      const message = firstMessage(entry);
      if (message !== null) {
        return message;
      }
    }
  }
  return null;
}

/**
 * The server's field-scoped complaint about `target`, when a `422` named it.
 *
 * The backend's validation envelope is `details = {fields: {<name>: message}}`
 * (`app/main.py`), and a bare `{<name>: message}` record is accepted too. The
 * server stays authoritative: a target it rejects is shown on the field rather
 * than dropped, and any rejection naming no field is left to the panel errors.
 */
function serverTargetMessage(error: unknown): string | null {
  if (!(error instanceof ApiRequestError)) {
    return null;
  }
  const details = error.details;
  if (details === null) {
    return null;
  }
  const fields: unknown = details['fields'];
  const scope: unknown = fields !== undefined && fields !== null ? fields : details;
  if (scope === null || typeof scope !== 'object' || Array.isArray(scope)) {
    return null;
  }
  return firstMessage((scope as Record<string, unknown>)['target']);
}

/**
 * Parses the target draft into the percentage the SLA report is asked for, or
 * `null` when it is not a finite number in `(0, 100]`. A blank field, `0`, a
 * negative number, anything above 100 and a non-numeric entry all fail here and
 * leave the previously committed target in use.
 */
function parseTargetPercent(raw: string): number | null {
  const trimmed = raw.trim();
  if (trimmed === '') {
    return null;
  }
  const value = Number(trimmed);
  if (!Number.isFinite(value) || value <= TARGET_MIN || value > TARGET_MAX) {
    return null;
  }
  return value;
}

/**
 * The display name of the selected host, or `undefined` for the whole fleet.
 *
 * The SLA report is asked for this one host and names it in its per-host row
 * and in the timeline rows it carries, so the name is read from the report
 * already on screen rather than from a second `useHosts` call — the selector
 * beside the reports already holds the fleet list. Until the report answers,
 * the selector itself labels an unresolved host option with its id, and this
 * line does the same rather than claiming the whole fleet.
 */
function selectedHostLabel(
  hostId: string | null,
  slaReport: SlaReportResponse | undefined,
  incidents: readonly Incident[] | undefined,
): string | undefined {
  if (hostId === null) {
    return undefined;
  }
  const row = slaReport?.per_host.find((candidate) => candidate.host_id === hostId);
  if (row !== undefined && row.host_name !== '') {
    return row.host_name;
  }
  const entry = incidents?.find((candidate) => candidate.host_id === hostId);
  const incidentName = entry === undefined ? null : (entry.host_name ?? entry.host);
  if (incidentName !== null && incidentName !== '') {
    return incidentName;
  }
  return hostId;
}

/* ============================================================================
 * Styles — every value is a `theme.ts` token (plan 0.6.5)
 * ========================================================================== */

const PAGE_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[5],
  minWidth: 0,
  color: colors.text,
  fontFamily: fonts.body,
};

const HEADER_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[2],
  minWidth: 0,
};

const TITLE_STYLE: CSSProperties = {
  margin: 0,
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.xl,
  lineHeight: lineHeight.tight,
  minWidth: 0,
  overflowWrap: 'break-word',
};

/**
 * The muted line naming the scope, the resolved window and the target in use.
 * Wraps rather than clipping: the two window bounds plus the scope and the
 * target are longer than a narrow viewport.
 */
const CONTEXT_STYLE: CSSProperties = {
  margin: 0,
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  minWidth: 0,
  overflowWrap: 'break-word',
};

/** One wrapping row of parameters, each slot keeping its own label above it. */
const PARAMETERS_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'flex-start',
  gap: space[4],
  minWidth: 0,
};

/**
 * The window slot: a visible label over the range picker, built like a `Field`
 * so its label and its control line up with the host selector and the target
 * field beside it. `flex: 0 1 auto` keeps the picker at its natural width while
 * letting the row shrink inside a narrow viewport.
 */
const WINDOW_SLOT_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[1],
  flex: '0 1 auto',
  minWidth: 0,
};

/** Matches `Field`'s own label typography, which the other two slots use. */
const SLOT_LABEL_STYLE: CSSProperties = {
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.tight,
};

/**
 * The export slot: the same label-over-control column the window slot uses, so
 * the two controls sit on one baseline inside the parameters row.
 */
const EXPORT_SLOT_STYLE: CSSProperties = WINDOW_SLOT_STYLE;

/** The host scope grows into the space the window and the target leave. */
const HOST_SLOT_STYLE: CSSProperties = {
  flex: '1 1 auto',
  minWidth: 0,
};

/**
 * The target field's slot: one width for the field whatever its hint or error
 * says, and one height reserved for the error the field may need to show.
 *
 * A `flex: 0 1 auto` basis sized the slot to the max-content of the `Field`'s
 * children, so the wider error paragraph pushed it from the 260.94 px the hint
 * needed to 285.14 px and shifted the sibling Export slot along the wrapping
 * parameters row. The basis is fixed instead at four of the largest spacing
 * step plus one small step — `4 × 64 + 8 = 264 px`, within a few pixels of the
 * hint's own width, so the one-line hint still fits — while `flexShrink: 1`
 * with `minWidth: 0` still lets the slot shrink inside a row narrower than it
 * (the 279 px card body at 375 px holds 264 px without shrinking).
 *
 * The reserved height keeps the rows and cards below from jumping when the
 * error appears: label 12 px × 1.25 = 15 px; control 14 px × 1.5 = 21 px plus
 * `space[2]` padding above and below (16 px) plus a 1 px border each side
 * (2 px) = 39 px; hint 12 px × 1.5 = 18 px; the error wrapped over two lines at
 * the 264 px basis 2 × 12 px × 1.5 = 36 px; and the three `space[1]` gaps
 * between label, control, hint and error 3 × 4 px = 12 px — 120 px in all,
 * inside `2 × 64 = 128 px`.
 */
const TARGET_SLOT_STYLE: CSSProperties = {
  flexGrow: 0,
  flexShrink: 1,
  flexBasis: `calc(${space[8]} * 4 + ${space[2]})`,
  minWidth: 0,
  minHeight: `calc(${space[8]} * 2)`,
};

/** The failure sentence beneath the page-level error state's own message. */
const ERROR_DETAIL_STYLE: CSSProperties = {
  margin: 0,
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  overflowWrap: 'break-word',
};

/* ============================================================================
 * The page
 * ========================================================================== */

/**
 * The export's confirmation: the message the success toast shows once the CSV
 * has been handed to the browser, or `null` while no export has run or the
 * operator has dismissed the last one. `Toast` has no provider (plan 0.6.2), so
 * this page owns the one outcome it reports.
 */
interface ExportToastState {
  readonly message: string;
}

/**
 * The Uptime & SLA screen: three report parameters above three panels that each
 * state their own loading, empty and failed surfaces.
 *
 * The page holds the committed parameters, the target draft and the export
 * confirmation toast in local state and nothing else — every figure on screen
 * comes straight from a query result (plan 0.14.1). Its one page-level state is
 * the failure of both reports at once, which leaves every panel without data;
 * otherwise a failed report degrades the panels that read it and the rest stay
 * usable.
 *
 * The export toast reports the outcome of an action the screen ran, in the
 * shape `Toast` is built for (plan 0.6.2): the primitive deliberately has no
 * provider or queue, so the screen that owns the action owns its toast, clears
 * it on dismissal and renders nothing when no action has run.
 */
export function UptimePage(): ReactElement {
  const windowLabelId = useId();
  const exportLabelId = useId();

  // The window: the dashboard's one range control, with no `initialRange` so
  // the one-hour default the acceptance walkthrough uses stays the default.
  // The window is fixed — `slideWindow: false` leaves the anchor timer off, so
  // `from`/`to` re-anchor only when a range is chosen and the two per-query
  // reports re-run only on a parameter change (plan 0.4.5).
  const { range, setRange, from, to } = useMetricRange({ slideWindow: false });
  const requestedWindow: TimeWindow = { from, to };

  // The host scope: controlled, so this page owns the one value both reports
  // and the header line are read against.
  const [scope, setScope] = useState<FleetHostScope>(EMPTY_FLEET_HOST_SCOPE);
  const hostId = scope.hostId;

  // The target: `draft` is what the field shows, `target` is the committed
  // percentage the SLA report is requested with. Only a commit moves `target`,
  // which is what keeps a half-typed value from firing a request per keystroke.
  const [draft, setDraft] = useState<string>(String(DEFAULT_TARGET));
  const [target, setTarget] = useState<number>(DEFAULT_TARGET);
  const [draftError, setDraftError] = useState<string | null>(null);
  const [exportToast, setExportToast] = useState<ExportToastState | null>(null);

  const uptimeQuery = useUptime(
    hostId === null ? requestedWindow : { ...requestedWindow, host_id: hostId },
  );
  const slaQuery = useSlaReport(
    hostId === null
      ? { ...requestedWindow, target }
      : { ...requestedWindow, host_ids: [hostId], target },
    { keepPrevious: true },
  );

  const commitDraft = (): void => {
    const parsed = parseTargetPercent(draft);
    if (parsed === null) {
      setDraftError(TARGET_ERROR);
      return;
    }
    setDraftError(null);
    setTarget(parsed);
  };

  const handleDraftChange = (event: ChangeEvent<HTMLInputElement>): void => {
    setDraft(event.target.value);
    if (draftError !== null) {
      setDraftError(null);
    }
  };

  const handleDraftKeyDown = (event: KeyboardEvent<HTMLInputElement>): void => {
    if (event.key === 'Enter') {
      event.preventDefault();
      commitDraft();
    }
  };

  // The summary carries the incident count from the SLA report, so its retry
  // re-runs both queries; the table and the timeline both render the SLA report,
  // so they share its retry.
  const retrySummary = (): void => {
    void uptimeQuery.refetch();
    void slaQuery.refetch();
  };

  const retrySla = (): void => {
    void slaQuery.refetch();
  };

  // The export writes the report on screen and asks the server for nothing: the
  // rows are already here. The browser's download affordance is invisible to
  // the page, so the outcome is reported in a toast naming the file the download
  // was given — and no toast is raised on the paths that return early.
  const handleExport = (): void => {
    const report = slaQuery.data;
    if (report === undefined) {
      return;
    }
    const filename = slaCsvFilename(report);
    downloadCsv(slaReportCsv(report), filename);
    setExportToast({ message: `${EXPORT_CONFIRMATION_PREFIX}${filename}` });
  };

  const targetError = draftError ?? serverTargetMessage(slaQuery.error);
  const hostLabel = selectedHostLabel(hostId, slaQuery.data, slaQuery.data?.incidents);
  const scopeLabel = hostLabel ?? FLEET_LABEL;
  const windowText = formatWindow(requestedWindow);
  const contextText =
    `Scope: ${scopeLabel}` +
    ` · Window: ${windowText}` +
    ` · Target in use: ${formatTargetPercent(target)}`;

  const uptimeError = errorText(uptimeQuery.error);
  const slaError = errorText(slaQuery.error);
  const firstError = uptimeError ?? slaError;
  const allFailed = uptimeQuery.isError && slaQuery.isError;

  // What blocks the export, in precedence order: a failed report, a report
  // still in flight (a refetch over visible rows included — the window may have
  // moved under them), then a report with no host in scope. `undefined` leaves
  // the control enabled.
  let exportBlockedReason: string | undefined;
  if (slaError !== null) {
    exportBlockedReason = EXPORT_FAILED_REASON;
  } else if (slaQuery.isFetching) {
    exportBlockedReason = EXPORT_LOADING_REASON;
  } else if (slaQuery.data === undefined || slaQuery.data.per_host.length === 0) {
    exportBlockedReason = EXPORT_EMPTY_REASON;
  }

  return (
    <section aria-label={PAGE_LABEL} style={PAGE_STYLE}>
      <header style={HEADER_STYLE}>
        <h1 style={TITLE_STYLE}>{PAGE_TITLE}</h1>
        <p style={CONTEXT_STYLE}>{contextText}</p>
      </header>

      <div role="group" aria-label={PARAMETERS_LABEL} style={PARAMETERS_STYLE}>
        <div role="group" aria-labelledby={windowLabelId} style={WINDOW_SLOT_STYLE}>
          <span id={windowLabelId} style={SLOT_LABEL_STYLE}>
            {WINDOW_LABEL}
          </span>
          <TimeRangePicker value={range} onChange={setRange} options={RANGE_OPTIONS} />
        </div>

        <div style={HOST_SLOT_STYLE}>
          <HostScopeSelector
            value={scope}
            onChange={setScope}
            showHost
            showSearch
            showLabel={false}
            hostLabel={HOST_SCOPE_LABEL}
            ariaLabel={HOST_SCOPE_LABEL}
          />
        </div>

        <div style={TARGET_SLOT_STYLE}>
          <Field label={TARGET_LABEL} hint={TARGET_HINT} error={targetError ?? undefined}>
            <TextInput
              type="number"
              inputMode="decimal"
              step={TARGET_STEP}
              min={TARGET_MIN}
              max={TARGET_MAX}
              value={draft}
              onChange={handleDraftChange}
              onBlur={commitDraft}
              onKeyDown={handleDraftKeyDown}
            />
          </Field>
        </div>

        <div role="group" aria-labelledby={exportLabelId} style={EXPORT_SLOT_STYLE}>
          <span id={exportLabelId} style={SLOT_LABEL_STYLE}>
            {EXPORT_LABEL}
          </span>
          <Button
            variant="secondary"
            size="sm"
            type="button"
            disabledReason={exportBlockedReason}
            onClick={handleExport}
          >
            {EXPORT_ACTION}
          </Button>
        </div>
      </div>

      {allFailed ? (
        // Both reports failed, so there is no working panel to degrade to: one
        // page-level surface states it and retries both. A single failed report
        // is left to the panels that read it below.
        <StateMessage kind="error" message={ALL_FAILED_MESSAGE} onRetry={retrySummary}>
          {firstError === null ? null : <p style={ERROR_DETAIL_STYLE}>{firstError}</p>}
        </StateMessage>
      ) : (
        <>
          <UptimeSummary
            totals={uptimeQuery.data?.totals}
            incidentCount={slaQuery.data?.fleet.incident_count}
            target={target}
            window={requestedWindow}
            hostLabel={hostLabel}
            loading={uptimeQuery.isPending || slaQuery.isPending}
            error={uptimeError ?? slaError}
            onRetry={retrySummary}
          />

          <SlaReportTable
            report={slaQuery.data}
            loading={slaQuery.isFetching}
            error={slaError}
            onRetry={retrySla}
          />

          <IncidentTimeline
            // The timeline's rows are the SLA report's own `incidents`: the same
            // `_collect_incidents` builder and the same window that
            // `GET /api/v1/incidents` answers with, so this page issues no
            // separate incidents request.
            incidents={slaQuery.data?.incidents}
            loading={slaQuery.isFetching}
            error={slaError}
            onRetry={retrySla}
            // The report's own resolved window names the rows on screen. The SLA
            // query keeps its previous report while a new window loads
            // (`keepPrevious: true`), so its `window` is the previous window
            // until the new report arrives — which is exactly the window the
            // rows still on screen cover. The requested window is the fallback
            // until the first report answers.
            window={slaQuery.data?.window ?? requestedWindow}
          />
        </>
      )}

      {exportToast === null ? null : (
        <Toast
          tone="success"
          message={exportToast.message}
          onDismiss={() => {
            setExportToast(null);
          }}
        />
      )}
    </section>
  );
}

/**
 * Default export alongside the named one: `router.tsx` may import the route
 * element either way.
 */
export default UptimePage;
