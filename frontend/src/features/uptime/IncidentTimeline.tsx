/**
 * Incident timeline — the merged, day-grouped event list of the Uptime & SLA
 * screen (AAP 0.7.3, 0.7.5, 0.4.6).
 *
 * The rows are the flat array the control plane builds for the window — host
 * status changes interleaved with alert transitions, acknowledgements,
 * resolutions and failed deployments — which `GET /api/v1/incidents` answers
 * with and which `GET /api/v1/reports/sla` carries as its `incidents`; the
 * Uptime & SLA page reads the report's own rows so one window costs one
 * timeline query, not two. This component is presentational: the page owns the
 * query and passes the rows, the loading flag, the failure message and the
 * resolved window down, so nothing here polls, subscribes or re-derives the
 * range (AAP 0.4.5 — uptime, SLA and incidents are per-query by design).
 *
 * The rules the rendering keeps:
 *
 * - Newest first, from a sorted copy. The prop is never mutated, and equal
 *   instants fall back to kind, then host, then summary, then alert id so the
 *   list cannot reshuffle between renders (AAP 0.14.2 — deterministic tests).
 * - Grouped by local calendar day. One module-level `Intl.DateTimeFormat`
 *   renders the day heading and one renders the row time; the timeline is
 *   absolute time, never "3 minutes ago".
 * - A row is the time, the host, a kind badge, the summary and — only when
 *   the row came from an alert — a link to it. The host name links to
 *   `/hosts/{host_id}`, the route that exists. The alert link carries
 *   `?alert=<id>` from `Incident['alert_id']`: `AlertsPage` reads that
 *   parameter and lands on the instance it names, so the destination detail
 *   the link promises is delivered rather than left to the operator to find.
 *   A row with no `alert_id` shows no link rather than a dead one (AAP 0.7.5 —
 *   the panel states its own gaps).
 * - The kind is a `StatusBadge` filled with the tone its meaning earns, so a
 *   status colour says the same thing here as everywhere else (AAP 0.7.5 — a
 *   red badge always means something is wrong): a host going down takes the
 *   `down` tone and an alert firing or a deployment failing `critical`, which
 *   are the same critical fill, while a host coming back and an alert
 *   resolving are `up`, an acknowledgement is `warning` and a silenced alert is
 *   `neutral`. `Incident['kind']` is a plain string on the wire so a new
 *   backend event cannot break an older bundle (see
 *   `frontend/src/api/types.ts`), which is why the label and tone maps cover
 *   today's kinds and `kindLabel`/`kindTone` carry anything else through
 *   humanised and neutral rather than failing.
 * - A summary is the backend's sentence, shown as it came. The one machine-
 *   readable token a row may still carry — a host-down interval's cause, a
 *   controlled snake_case token from `app.services.uptime.OPEN_REASONS` — is
 *   humanised when it arrives raw as `"{host} went down ({reason})"`, so
 *   `(silence)` reads `(stopped reporting)`. `app.services.sla` now words that
 *   cause itself, so a current row already reads `(stopped reporting)` and is
 *   left exactly as it came, as is every other summary, an alert's
 *   parenthesised target included.
 * - `undefined` rows is the loading surface, `[]` is the complete answer "no
 *   incidents in this window", and a non-empty error replaces the list. Rows
 *   already on screen stay while a new window loads.
 *
 * Every colour, spacing, radius, shadow, font size and line height comes from
 * `frontend/src/theme.ts` (AAP 0.6.5); this file writes no literal for any of
 * them. The card title renders as the card's `<h2>` and each day heading is an
 * `<h3>`, so the panel stays navigable by heading.
 */
import type { CSSProperties, ReactElement } from 'react';
import { Link } from 'react-router';

import type { Incident, SlaWindow } from '../../api/types';
import { StatusBadge } from '../../components/ui/Badge';
import type { StatusTone } from '../../components/ui/Badge';
import { Card } from '../../components/ui/Card';
import { StateMessage } from '../../components/ui/StateMessage';
import {
  borderWidth,
  colors,
  fonts,
  fontSizes,
  lineHeight,
  space,
} from '../../theme';

/** Props of {@link IncidentTimeline}. */
export interface IncidentTimelineProps {
  /** Timeline rows as the page's query returned them; `undefined` until a response arrives. */
  incidents: Incident[] | undefined;
  /** True while the page's query is in flight, including a refetch of the visible rows. */
  loading?: boolean;
  /** Failure sentence from the page's query; an empty string counts as no failure. */
  error?: string | null;
  /** Re-runs the page's query from the error surface's retry action. */
  onRetry?: () => void;
  /**
   * The window the rows cover, exactly as the server resolved it. The page owns
   * the range control, so the component only names the window in its header
   * line and never recomputes a range of its own.
   */
  window?: SlaWindow | null;
}

/**
 * Full-date formatter for the day headings. Module-level because constructing
 * an `Intl.DateTimeFormat` is the expensive part of formatting a timestamp.
 */
const DAY_FORMATTER = new Intl.DateTimeFormat(undefined, {
  weekday: 'long',
  year: 'numeric',
  month: 'long',
  day: 'numeric',
});

/** Time-of-day formatter for each entry, in 24-hour form so rows align. */
const TIME_FORMATTER = new Intl.DateTimeFormat(undefined, {
  hour: '2-digit',
  minute: '2-digit',
  second: '2-digit',
  hourCycle: 'h23',
});

/** Compact date-and-time formatter for the muted resolved-window line. */
const WINDOW_FORMATTER = new Intl.DateTimeFormat(undefined, {
  year: 'numeric',
  month: 'short',
  day: 'numeric',
  hour: '2-digit',
  minute: '2-digit',
  hourCycle: 'h23',
});

/**
 * Human labels for the kinds the backend emits today (`IncidentKind` in
 * `backend/app/schemas/reports.py`). `Incident['kind']` is deliberately a plain
 * string on the wire, so this map is not a closed `Record<Incident['kind'], …>`
 * — a kind added later must render, not fail to compile.
 */
const KIND_LABELS: Readonly<Record<string, string>> = {
  host_down: 'Host down',
  host_up: 'Host up',
  alert_firing: 'Alert firing',
  alert_acknowledged: 'Alert acknowledged',
  alert_resolved: 'Alert resolved',
  alert_silenced: 'Alert silenced',
  deployment_failed: 'Deployment failed',
};

/**
 * The label for a kind: the known wording when there is one, otherwise the raw
 * value humanised (`some_new_kind` → `Some new kind`) so an unrecognised event
 * still reads sensibly.
 */
function kindLabel(kind: string): string {
  const known = KIND_LABELS[kind];
  if (known !== undefined) {
    return known;
  }
  const words = kind.replaceAll('_', ' ').trim();
  if (words === '') {
    return 'Event';
  }
  return `${words.charAt(0).toUpperCase()}${words.slice(1)}`;
}

/**
 * The tone each kind is drawn in, from the same vocabulary every other status
 * surface uses (`StatusTone` in `components/ui/Badge.tsx`): a fault is
 * `critical`, a recovery is `up`, an acknowledgement is `warning` and a
 * silenced alert is `neutral` because silencing is an administrative act, not a
 * change in the alert's state (AAP 0.4.6, 0.7.5).
 *
 * `host_down` takes `down` rather than `critical` for the reason the badge
 * documents: `down` is the fill for a host that has gone silent and is the same
 * critical colour, so a host-down entry and a firing alert read alike while the
 * tone names what happened. A kind outside this map — one a newer backend sends
 * — is drawn `neutral` instead of borrowing a colour it has not earned.
 */
const KIND_TONES: Readonly<Record<string, StatusTone>> = {
  host_down: 'down',
  host_up: 'up',
  alert_firing: 'critical',
  alert_acknowledged: 'warning',
  alert_resolved: 'up',
  alert_silenced: 'neutral',
  deployment_failed: 'critical',
};

/**
 * The tone for a kind: the mapped one when there is one, `neutral` otherwise,
 * so an unrecognised event still renders with a label and no false alarm.
 */
function kindTone(kind: string): StatusTone {
  return KIND_TONES[kind] ?? 'neutral';
}

/**
 * The wording each controlled reason token becomes on screen when a host-down
 * summary still carries the raw token. The tokens are the vocabulary the
 * backend records in `host_status_events.reason` —
 * `app.services.uptime.OPEN_REASONS` — and the codes the liveness sweep,
 * channel presence and the interval closer actually record (`silence`,
 * `agent_disconnected`, `host_down`, `closed`, `auth_failed`).
 * `backend/app/services/sla.py` words the same tokens identically, so this
 * table is the fallback for a row that arrives with a raw token.
 */
const REASON_LABELS: Readonly<Record<string, string>> = {
  silence: 'stopped reporting',
  agent_disconnected: 'agent disconnected',
  host_down: 'host down',
  closed: 'interval closed',
  auth_failed: 'authentication failed',
};

/**
 * The shape a reason token has: lower-case snake_case, the pattern
 * `app.services.uptime._REASON_PATTERN` enforces on the backend
 * (`^[a-z][a-z0-9_]{0,63}$`, bound omitted here because a token of any length
 * is still a token to humanise).
 */
const REASON_TOKEN = /^[a-z][a-z0-9_]*$/;

/**
 * The marker a host-down summary carries ahead of its reason. The backend
 * builds that row as `"{host} went down ({wording})"`
 * (`backend/app/services/sla.py`, which words the recorded reason itself; a
 * row written before that still carries the raw token in the same shape), and
 * no other timeline kind uses the shape: an alert summary reads
 * `"{rule} {verb} on {host}"` with its target appended as a second
 * parenthetical.
 */
const DOWN_SUMMARY_MARKER = ' went down (';

/**
 * A timeline summary with a raw reason token humanised.
 *
 * Only one shape is rewritten: a summary in the host-down sentence form
 * `"{host} went down ({reason})"` whose **trailing** parenthetical holds a
 * controlled reason token. `silence` becomes `stopped reporting` and the rest
 * of the known vocabulary is in {@link REASON_LABELS}; any other snake_case
 * token has its underscores turned into spaces (`custom_reason` → `custom
 * reason`). `app.services.sla` words the cause itself, so a current row is
 * returned unchanged — its wording carries no snake_case token — and this
 * rewrite is what keeps a row that still arrives with the raw token readable.
 * Everything else is returned verbatim: a trailing parenthetical that is not
 * a token — an alert's target such as `(/)`, `(nginx.service)` or
 * `(CPU above 90%)`, or a plain word like `(disk)` that names no known reason
 * — and any summary that is not a host-down sentence at all. Nothing before
 * the reason is touched, so the host name and the sentence around it stay the
 * backend's own words.
 */
function humaniseSummary(summary: string): string {
  if (!summary.endsWith(')')) {
    return summary;
  }
  const markerAt = summary.lastIndexOf(DOWN_SUMMARY_MARKER);
  if (markerAt === -1) {
    return summary;
  }
  // The parenthetical the marker opens must be the one that closes the string:
  // an earlier ')' means the trailing text belongs to some other clause.
  const open = markerAt + DOWN_SUMMARY_MARKER.length - 1;
  const close = summary.length - 1;
  if (summary.indexOf(')', open) !== close) {
    return summary;
  }

  const token = summary.slice(open + 1, close);
  if (!REASON_TOKEN.test(token)) {
    return summary;
  }
  const known = REASON_LABELS[token];
  // A snake_case token is a controlled code whatever its spelling; a plain
  // lower-case word with no underscore and no mapping is ordinary prose.
  const wording = known ?? (token.includes('_') ? token.replaceAll('_', ' ') : null);
  if (wording === null) {
    return summary;
  }
  return `${summary.slice(0, open + 1)}${wording})`;
}

/** Milliseconds for an ISO-8601 timestamp, or `null` when it names no instant. */
function parseInstant(value: string): number | null {
  const ms = Date.parse(value);
  return Number.isNaN(ms) ? null : ms;
}

/**
 * The host name a row names. The backend stores one value and sends it as both
 * `host_name` and its computed `host` mirror, so either spelling carries it.
 */
function hostNameOf(incident: Incident): string | null {
  return incident.host_name ?? incident.host;
}

/** Local calendar day of an instant, as a key that groups a sorted list. */
function dayKeyOf(ms: number): string {
  const date = new Date(ms);
  const month = String(date.getMonth() + 1).padStart(2, '0');
  const day = String(date.getDate()).padStart(2, '0');
  return `${String(date.getFullYear()).padStart(4, '0')}-${month}-${day}`;
}

/** Locale-independent ordering of two strings, so the sort never varies with the host. */
function compareText(a: string, b: string): number {
  if (a === b) {
    return 0;
  }
  return a < b ? -1 : 1;
}

/** Ascending order of alert ids, with a missing id ranked after a present one. */
function compareAlertIds(a: number | null, b: number | null): number {
  if (a === b) {
    return 0;
  }
  if (a === null) {
    return 1;
  }
  if (b === null) {
    return -1;
  }
  return a - b;
}

/**
 * Total order for the timeline: newest instant first, then kind, host, summary
 * and alert id, so rows sharing an instant keep one fixed order. An unreadable
 * timestamp sorts last instead of jumping around.
 */
function compareIncidents(a: Incident, b: Incident): number {
  const aMs = parseInstant(a.at);
  const bMs = parseInstant(b.at);
  if (aMs !== null && bMs !== null) {
    if (aMs !== bMs) {
      return bMs - aMs;
    }
  } else if (aMs !== bMs) {
    return aMs === null ? 1 : -1;
  }

  const byKind = compareText(a.kind, b.kind);
  if (byKind !== 0) {
    return byKind;
  }
  const byHost = compareText(hostNameOf(a) ?? '', hostNameOf(b) ?? '');
  if (byHost !== 0) {
    return byHost;
  }
  const bySummary = compareText(a.summary, b.summary);
  if (bySummary !== 0) {
    return bySummary;
  }
  const byAlert = compareAlertIds(a.alert_id, b.alert_id);
  if (byAlert !== 0) {
    return byAlert;
  }
  return compareText(a.host_id ?? '', b.host_id ?? '');
}

/** One day's entries: the key that identifies the group, its heading and its rows. */
interface DayGroup {
  readonly key: string;
  readonly heading: string;
  readonly items: Incident[];
}

/**
 * Sorts a copy of `incidents` newest first and folds it into day groups. The
 * input array is never mutated.
 */
function groupByDay(incidents: readonly Incident[]): DayGroup[] {
  const sorted = [...incidents].sort(compareIncidents);
  const groups: DayGroup[] = [];

  for (const incident of sorted) {
    const ms = parseInstant(incident.at);
    const key = ms === null ? 'unknown' : dayKeyOf(ms);
    const heading = ms === null ? 'Unknown date' : DAY_FORMATTER.format(new Date(ms));
    const last = groups[groups.length - 1];
    if (last !== undefined && last.key === key) {
      last.items.push(incident);
    } else {
      groups.push({ key, heading, items: [incident] });
    }
  }

  return groups;
}

/**
 * The muted `from → to` line naming the resolved window. Falls back to the raw
 * timestamps when a value is not a readable instant, so the line never renders
 * an invalid date or throws.
 */
function formatWindow(window: SlaWindow): string {
  const fromMs = parseInstant(window.from);
  const toMs = parseInstant(window.to);
  if (fromMs === null || toMs === null) {
    return `${window.from} → ${window.to}`;
  }
  return `${WINDOW_FORMATTER.format(new Date(fromMs))} → ${WINDOW_FORMATTER.format(new Date(toMs))}`;
}

/* ============================================================================
 * Styles — every value from theme.ts (AAP 0.6.5)
 * ========================================================================== */

/** All day groups in one column, separated by the largest panel gap. */
const BODY_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[5],
  minWidth: 0,
};

const GROUP_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[2],
  minWidth: 0,
};

const DAY_HEADING_STYLE: CSSProperties = {
  margin: 0,
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.tight,
  overflowWrap: 'break-word',
};

const LIST_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[2],
  margin: 0,
  padding: 0,
  listStyleType: 'none',
  minWidth: 0,
};

/**
 * One entry. The inline rule marks the timeline; the time and host stay muted
 * so the eye runs down the summaries. Values wrap rather than truncate — a
 * clipped summary would hide the reason for the incident.
 */
const ROW_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'baseline',
  columnGap: space[3],
  rowGap: space[1],
  borderInlineStart: `${borderWidth} solid ${colors.border}`,
  paddingInlineStart: space[3],
  minWidth: 0,
};

const TIME_STYLE: CSSProperties = {
  flex: 'none',
  color: colors.textMuted,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.normal,
  fontVariantNumeric: 'tabular-nums',
  whiteSpace: 'nowrap',
};

/**
 * Shared by the host link and its plain-text fallback, so both read the same:
 * the time and the host stay muted beside each other so the summaries carry
 * the vertical scan.
 */
const HOST_STYLE: CSSProperties = {
  flex: 'none',
  color: colors.textMuted,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  overflowWrap: 'break-word',
};

/**
 * The host link stays muted rather than taking the anchor colour the `a` rule
 * in `tokens.css` paints with `--fv-color-link` (`colors.link`): HOST_STYLE
 * sets `color: colors.textMuted` inline, which overrides that rule. Because
 * the time beside it carries the same muted tone, the link keeps a resting
 * underline so it stays distinguishable from the time while it remains muted
 * for the vertical scan.
 */
const HOST_LINK_STYLE: CSSProperties = {
  ...HOST_STYLE,
  textDecoration: 'underline',
};

/** The widest element of the row: it grows into whatever space the row leaves. */
const SUMMARY_STYLE: CSSProperties = {
  flex: '1 1 auto',
  minWidth: 0,
  color: colors.text,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  overflowWrap: 'break-word',
};

/*
 * The alert link keeps the global anchor tone — it is an action, not a status.
 *
 * Its destination is `/alerts?alert=<id>`, the parameters `AlertsPage` reads to
 * land on that instance: the `alert` parameter is a live contract between the
 * two screens, not decoration, so a change to either side's spelling would
 * break the link.
 *
 * The `a` rule in `tokens.css` paints anchors with `--fv-color-link`
 * (`colors.link`), the brand hue lightened until it clears the WCAG AA 4.5:1
 * minimum for normal-size text: it measures 5.75:1 on `colors.surface`, where
 * `colors.primary` stayed at 2.83:1 and remains the brand fill. The link
 * inherits that colour rather than restating one here.
 */
const ALERT_LINK_STYLE: CSSProperties = {
  flex: 'none',
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.normal,
};

const WINDOW_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.normal,
  fontVariantNumeric: 'tabular-nums',
};

/* ============================================================================
 * Rendering
 * ========================================================================== */

/** Props of the private row component. */
interface IncidentRowProps {
  readonly incident: Incident;
}

/** One timeline entry: time, host, kind badge, summary and its alert link. */
function IncidentRow({ incident }: IncidentRowProps): ReactElement {
  const ms = parseInstant(incident.at);
  // A timestamp the browser cannot parse still shows the value the server sent
  // instead of "Invalid Date".
  const timeText = ms === null ? incident.at : TIME_FORMATTER.format(new Date(ms));
  const hostName = hostNameOf(incident);
  const hostId = incident.host_id;
  const hostLabel = hostName !== null && hostName !== '' ? hostName : hostId;

  return (
    <li style={ROW_STYLE}>
      <time dateTime={incident.at} style={TIME_STYLE}>
        {timeText}
      </time>
      {hostId !== null && hostId !== '' ? (
        <Link to={`/hosts/${encodeURIComponent(hostId)}`} style={HOST_LINK_STYLE}>
          {hostLabel}
        </Link>
      ) : hostLabel !== null && hostLabel !== '' ? (
        <span style={HOST_STYLE}>{hostLabel}</span>
      ) : null}
      <StatusBadge tone={kindTone(incident.kind)} label={kindLabel(incident.kind)} />
      <span style={SUMMARY_STYLE}>{humaniseSummary(incident.summary)}</span>
      {incident.alert_id === null ? null : (
        <Link
          to={`/alerts?alert=${encodeURIComponent(String(incident.alert_id))}`}
          style={ALERT_LINK_STYLE}
        >
          {`View alert #${incident.alert_id}`}
        </Link>
      )}
    </li>
  );
}

/** Props of the private grouping component. */
interface TimelineProps {
  readonly groups: readonly DayGroup[];
  readonly windowLabel: string | null;
  /** True while a newer window is loading over the rows already on screen. */
  readonly busy: boolean;
}

/**
 * The day-grouped list itself: an `<h3>` per day and one `<ol>` of entries
 * under it. Each list's accessible name carries the day and the resolved
 * window, so a screen reader hears the scope of every group.
 */
function Timeline({ groups, windowLabel, busy }: TimelineProps): ReactElement {
  const windowSuffix = windowLabel === null ? '' : `, ${windowLabel}`;

  return (
    <div aria-busy={busy ? true : undefined} style={BODY_STYLE}>
      {groups.map((group) => (
        <div key={group.key} style={GROUP_STYLE}>
          <h3 style={DAY_HEADING_STYLE}>{group.heading}</h3>
          <ol
            aria-label={`Incident timeline — ${group.heading}${windowSuffix}`}
            style={LIST_STYLE}
          >
            {group.items.map((incident, index) => (
              <IncidentRow
                key={`${incident.at}|${incident.kind}|${incident.host_id ?? ''}|${index}`}
                incident={incident}
              />
            ))}
          </ol>
        </div>
      ))}
    </div>
  );
}

/**
 * The incident timeline panel: a `Card` titled "Incident timeline" holding one
 * day-grouped list, or the loading, empty or error surface the page's query
 * put it in.
 */
export function IncidentTimeline({
  incidents,
  loading = false,
  error = null,
  onRetry,
  window: resolvedWindow = null,
}: IncidentTimelineProps): ReactElement {
  const windowLabel = resolvedWindow === null ? null : formatWindow(resolvedWindow);
  const actions =
    windowLabel === null ? undefined : <span style={WINDOW_STYLE}>{windowLabel}</span>;

  let body: ReactElement;
  if (error !== null && error !== '') {
    body = <StateMessage kind="error" message={error} onRetry={onRetry} />;
  } else if (incidents === undefined) {
    // No response yet. An empty array is the server answering that the window
    // holds no incidents, so only `undefined` is the loading surface.
    body = <StateMessage kind="loading" message="Loading the incident timeline…" />;
  } else if (incidents.length === 0) {
    body = <StateMessage kind="empty" message="No incidents in this window." />;
  } else {
    body = (
      <Timeline groups={groupByDay(incidents)} windowLabel={windowLabel} busy={loading} />
    );
  }

  return (
    <Card title="Incident timeline" actions={actions}>
      {body}
    </Card>
  );
}

/**
 * Default export alongside the named one: feature components are imported by
 * name in this tree, and the alias keeps a default import resolving to the same
 * component.
 */
export default IncidentTimeline;
