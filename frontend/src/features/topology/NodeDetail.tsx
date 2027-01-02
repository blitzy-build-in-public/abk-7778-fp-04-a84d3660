/**
 * Node detail — the read-only panel the topology screen shows beside the force
 * graph for the node the operator selected (plan 0.6.2, 0.7.1, 0.7.5, 0.10.2).
 *
 * Two mutually exclusive renderings, chosen by `node.kind`:
 *
 * - A managed host carries its host summary, read through `useHost` (a 15 s
 *   poll, plan 0.4.5), and the listening ports the topology snapshot already
 *   holds. The status is drawn with `hostStatusTone(node.status)`, so a colour
 *   always means a status (plan 0.7.5); the age of the last report is derived
 *   at read time from `last_report_at` and the configured interval (plan 0.4.2
 *   keeps no second stored field, so the two can never disagree) and is marked
 *   once it passes 1.5 or 3 report intervals — the thresholds the backend's
 *   liveness sweep uses (plan 0.4.6).
 * - An external leaf is an address a host connected to, not a managed host, so
 *   the panel shows the address and one sentence saying no host detail exists
 *   for it — and none of the host fields, so the panel never shows blank host
 *   rows that read as missing data.
 *
 * A host that stopped reporting keeps its shape: the ports shown are the last
 * known ones and a visible note says so (plan 0.7.5, plan 0.10.2). The list is
 * never hidden or zeroed because the host went quiet.
 *
 * Hook rules force the split into two sibling components: `useHost` takes a
 * non-empty host id and has no nullable-id form, so only the host rendering
 * calls it — once and unconditionally — and the external rendering calls no
 * hook at all.
 *
 * The panel is read-only (plan 0.7.5 lists no action on the topology screen and
 * plan 0.9.2 forbids manual diagram editing): the close button and the link to
 * the host's own page are the only controls. Every colour, spacing, radius,
 * font size and line height comes from `theme.ts` (plan 0.6.5), and the only
 * button element and the only table element in the tree are the `Button` and
 * `Table` primitives.
 */
import { useEffect, useRef } from 'react';
import type { CSSProperties, KeyboardEvent, ReactElement, ReactNode } from 'react';
import { Link } from 'react-router';

import type { ApiRequestError } from '../../api/client';
import { useHost } from '../../api/queries';
import type { HostStatus, HostSummary, TopologyNode } from '../../api/types';
import { StatusBadge, hostStatusTone } from '../../components/ui/Badge';
import { Button } from '../../components/ui/Button';
import { Card } from '../../components/ui/Card';
import { StateMessage } from '../../components/ui/StateMessage';
import { Table } from '../../components/ui/Table';
import type { TableColumn } from '../../components/ui/Table';
import { colors, fonts, fontSizes, lineHeight, radii, space } from '../../theme';

/** Props of {@link NodeDetail}: the selected node and the page's close handler. */
export interface NodeDetailProps {
  /** The selected node exactly as the topology snapshot declares it. */
  node: TopologyNode;
  /** Clears the page's selection; the topology page owns the selected node. */
  onClose: () => void;
}

/** Plan 0.4.6: the liveness sweep marks a host degraded past 1.5 report intervals. */
const DEGRADED_AFTER_INTERVALS = 1.5;

/** Plan 0.4.6: and down at three intervals — 90 s at the default 30 s cadence. */
const DOWN_AFTER_INTERVALS = 3;

/** Plan 0.4.2: a clock offset beyond 60 s earns a warning, derived at read time. */
const CLOCK_SKEW_THRESHOLD_MS = 60_000;

/** The read-time marker for the age of a host's last accepted report. */
type ReportAgeState = 'fresh' | 'degraded' | 'down';

/**
 * Reads the wall clock once for the render that needs it.
 *
 * The age of a host's last report is derived at read time from
 * `last_report_at` and the configured interval rather than stored, so the age
 * and the cadence can never disagree (plan 0.4.2). The call sits behind a
 * module-level function because the React Compiler's purity rule rejects a
 * direct `Date.now()` in a component body. The panel still reads the clock
 * exactly once per render and starts no timer of its own: the topology page
 * polls the snapshot at 30 s and `useHost` at 15 s, and each result re-renders
 * the panel with a fresh reading.
 */
function readClock(): number {
  return Date.now();
}

/**
 * The node's visible name: the snapshot's label, falling back to the node id
 * when the label is empty so the panel always has something to name the node
 * with instead of printing a blank heading.
 */
function displayLabel(node: TopologyNode): string {
  const label = node.label.trim();
  return label === '' ? node.id : label;
}

/**
 * The readable word beside a status badge. The value comes from the API and is
 * only given a spelling here, never recomputed (plan 0.4.6 keeps the liveness
 * decision in the backend). The switch is exhaustive over `HostStatus`, so a
 * status the backend adds fails the build until it has a label here.
 */
function statusLabel(status: HostStatus): string {
  switch (status) {
    case 'up':
      return 'up';
    case 'degraded':
      return 'degraded';
    case 'down':
      return 'down';
    case 'pending':
      return 'pending';
    case 'auth_failed':
      return 'auth failed';
    case 'disabled':
      return 'disabled';
    default: {
      const exhaustiveCheck: never = status;
      // Unreachable for a `HostStatus`: a value from a newer backend is shown
      // as it arrived rather than dressed in a status it has not earned.
      return exhaustiveCheck;
    }
  }
}

/**
 * Seconds as a short quantity with its unit: `30 s`, `45 s`, `37.5 s`. A
 * configured interval or a clock offset is a whole number of seconds, so a
 * trailing `.0` is dropped.
 */
function formatSeconds(seconds: number): string {
  const rounded = Math.round(seconds * 10) / 10;
  return `${rounded} s`;
}

/**
 * An elapsed age as a human quantity: `12 s` below a minute, `2 m 5 s` below an
 * hour, `3 h 4 m` below a day and `1 d 2 h` beyond it. Only called with a
 * non-negative finite age (`lastReportAgeMs` rejects everything else), so
 * there is no negative or NaN branch to print.
 */
function formatAge(ms: number): string {
  const totalSeconds = Math.floor(ms / 1_000);
  if (totalSeconds < 60) {
    return `${totalSeconds} s`;
  }

  const totalMinutes = Math.floor(totalSeconds / 60);
  if (totalMinutes < 60) {
    const seconds = totalSeconds % 60;
    return seconds === 0 ? `${totalMinutes} m` : `${totalMinutes} m ${seconds} s`;
  }

  const totalHours = Math.floor(totalMinutes / 60);
  if (totalHours < 24) {
    const minutes = totalMinutes % 60;
    return minutes === 0 ? `${totalHours} h` : `${totalHours} h ${minutes} m`;
  }

  const totalDays = Math.floor(totalHours / 24);
  const hours = totalHours % 24;
  return hours === 0 ? `${totalDays} d` : `${totalDays} d ${hours} h`;
}

/**
 * How long ago the last accepted report arrived, in milliseconds, or `null`
 * when there is no receipt time to age. An unparseable timestamp and a receipt
 * time in the future both return `null` — a clock disagreement is not a
 * negative age, and neither is a true statement about the host.
 */
function lastReportAgeMs(lastReportAt: string | null, now: number): number | null {
  if (lastReportAt === null || lastReportAt === '') {
    return null;
  }
  const reportedAt = Date.parse(lastReportAt);
  if (!Number.isFinite(reportedAt)) {
    return null;
  }
  const ageMs = now - reportedAt;
  return ageMs >= 0 ? ageMs : null;
}

/**
 * Where an age falls against the backend's liveness thresholds (plan 0.4.6):
 * past three report intervals is `down`, past 1.5 is `degraded`, anything else
 * — including a host that has never reported — is `fresh`.
 */
function reportAgeState(ageMs: number | null, intervalSeconds: number): ReportAgeState {
  if (ageMs === null || !Number.isFinite(intervalSeconds) || intervalSeconds <= 0) {
    return 'fresh';
  }
  const intervalMs = intervalSeconds * 1_000;
  if (ageMs > intervalMs * DOWN_AFTER_INTERVALS) {
    return 'down';
  }
  if (ageMs > intervalMs * DEGRADED_AFTER_INTERVALS) {
    return 'degraded';
  }
  return 'fresh';
}

/**
 * The clock-skew warning, or `null` while the stored offset is within a minute
 * (plan 0.4.2). `clock_offset_ms` is backend time minus host time, so a
 * positive offset puts the host clock behind the fleet clock and a negative one
 * puts it ahead. The sentence is derived from the one stored number and never
 * from a second field, so it can never disagree with the value it describes.
 */
function clockSkewText(offsetMs: number | null): string | null {
  if (offsetMs === null || Math.abs(offsetMs) <= CLOCK_SKEW_THRESHOLD_MS) {
    return null;
  }
  const direction = offsetMs < 0 ? 'ahead of' : 'behind';
  return `Host clock is ${formatSeconds(Math.abs(offsetMs) / 1_000)} ${direction} the fleet clock. Samples are aligned to the fleet clock and alert windows use receipt time.`;
}

/**
 * Sorted, unique listening ports. The wire contract in `api/types.ts` is a
 * plain number list; a duplicate or a non-positive entry is dropped here so the
 * table never shows the same port twice and every row key stays unique.
 */
function normalisePorts(ports: readonly number[]): number[] {
  const unique = new Set<number>();
  for (const port of ports) {
    if (Number.isInteger(port) && port > 0) {
      unique.add(port);
    }
  }
  return [...unique].sort((left, right) => left - right);
}

/**
 * The visible note explaining that the ports on screen are the last known ones,
 * or `null` while the node is current. It is shown when the snapshot is stale
 * or when the host's own status is `down`/`degraded`, so a host that stopped
 * reporting keeps its port list with the staleness marker plan 0.10.2 requires
 * instead of appearing to have no ports.
 */
function stalenessNote(node: TopologyNode, hasPorts: boolean): string | null {
  const status = node.status;
  const statusIsStale = status === 'down' || status === 'degraded';
  if (!node.stale && !statusIsStale) {
    return null;
  }
  const lead = node.stale
    ? 'Snapshot is stale'
    : `This host is ${status === 'down' ? 'down' : 'degraded'}`;
  return hasPorts
    ? `${lead} — these are the last known ports.`
    : `${lead} — no listening ports are known for this host.`;
}

/**
 * Layout for the panel. Every value comes from `theme.ts` (plan 0.6.5); the
 * `Card` primitive supplies the surface, the heading and the padding, so this
 * file only arranges the body, the facts grid, the labels, the staleness note
 * and the host link.
 */
const styles = {
  panel: {
    minWidth: 0,
  },
  body: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[4],
    minWidth: 0,
    color: colors.text,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
  },
  summary: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[3],
    minWidth: 0,
  },
  statusRow: {
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'center',
    gap: space[2],
    minWidth: 0,
  },
  reportLine: {
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'center',
    gap: space[2],
    margin: 0,
    minWidth: 0,
  },
  reportText: {
    minWidth: 0,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
    overflowWrap: 'break-word',
  },
  facts: {
    display: 'grid',
    gridTemplateColumns: 'auto minmax(0, 1fr)',
    columnGap: space[4],
    rowGap: space[2],
    margin: 0,
    padding: 0,
    minWidth: 0,
  },
  term: {
    margin: 0,
    color: colors.textMuted,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
  },
  value: {
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'center',
    gap: space[2],
    margin: 0,
    minWidth: 0,
    color: colors.text,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
    overflowWrap: 'break-word',
  },
  labels: {
    display: 'flex',
    flexWrap: 'wrap',
    gap: space[2],
    margin: 0,
    padding: 0,
    listStyle: 'none',
    minWidth: 0,
  },
  labelChip: {
    display: 'inline-flex',
    alignItems: 'center',
    maxWidth: '100%',
    paddingBlock: space[1],
    paddingInline: space[2],
    borderRadius: radii.sm,
    backgroundColor: colors.control,
    color: colors.text,
    fontFamily: fonts.mono,
    fontSize: fontSizes.xs,
    lineHeight: lineHeight.tight,
    overflowWrap: 'break-word',
  },
  skew: {
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'center',
    gap: space[2],
    margin: 0,
    minWidth: 0,
    color: colors.text,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
  },
  link: {
    alignSelf: 'flex-start',
    color: colors.link,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
    textDecoration: 'underline',
    overflowWrap: 'break-word',
  },
  ports: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[2],
    minWidth: 0,
  },
  staleNote: {
    margin: 0,
    color: colors.warningText,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
    overflowWrap: 'break-word',
  },
  sentence: {
    margin: 0,
    color: colors.text,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
    overflowWrap: 'break-word',
  },
} as const satisfies Record<string, CSSProperties>;

/** The one column of the listening-ports table: the port number itself. */
const PORT_COLUMNS: TableColumn<number>[] = [
  {
    key: 'port',
    header: 'Port',
    align: 'right',
    render: (port) => port,
  },
];

/** Props of {@link ReportAgeBadge}. */
interface ReportAgeBadgeProps {
  readonly state: ReportAgeState;
  readonly intervalSeconds: number;
}

/**
 * The visible marker for a report age past the liveness thresholds. Tones come
 * from `hostStatusTone` so the aged report wears the same colour the host's
 * own status does for that state; `fresh` renders nothing.
 */
function ReportAgeBadge({ state, intervalSeconds }: ReportAgeBadgeProps): ReactElement | null {
  if (state === 'down') {
    return (
      <StatusBadge
        tone={hostStatusTone('down')}
        label="report missing"
        title={`No report for more than ${formatSeconds(
          intervalSeconds * DOWN_AFTER_INTERVALS,
        )} (three report intervals) — the liveness sweep marks such a host down`}
      />
    );
  }
  if (state === 'degraded') {
    return (
      <StatusBadge
        tone={hostStatusTone('degraded')}
        label="report overdue"
        title={`No report for more than ${formatSeconds(
          intervalSeconds * DEGRADED_AFTER_INTERVALS,
        )} (1.5 report intervals) — the liveness sweep marks such a host degraded`}
      />
    );
  }
  return null;
}

/** Props of {@link NodeDetailPanel}: the node, the close handler and the body. */
interface NodeDetailPanelProps {
  readonly node: TopologyNode;
  readonly onClose: () => void;
  readonly children: ReactNode;
}

/**
 * The panel frame shared by both node kinds: a labelled `<section>` around the
 * `Card` primitive, whose heading is the node's label and whose only control is
 * the ghost `Button` that clears the page's selection.
 *
 * Opening the panel moves focus onto the section itself, so a node opened from
 * the node list or the graph puts the operator inside the detail rather than
 * leaving focus behind on the row that opened it; Escape dismisses it through
 * the same `onClose` the Close detail button calls; and unmounting returns
 * focus to the control that opened the panel, so the operator is back on the
 * row they came from instead of on `document.body`.
 */
function NodeDetailPanel({ node, onClose, children }: NodeDetailPanelProps): ReactElement {
  const label = displayLabel(node);
  const panelRef = useRef<HTMLElement | null>(null);
  // Callers pass inline closures, so the Escape handler reads the current
  // `onClose` through a ref instead of re-running the focus effect — which
  // would re-capture the opener — on every render.
  const latestOnCloseRef = useRef(onClose);
  useEffect(() => {
    latestOnCloseRef.current = onClose;
  });

  useEffect(() => {
    const panel = panelRef.current;
    if (panel === null) {
      return undefined;
    }
    const active = document.activeElement;
    const opener = active instanceof HTMLElement ? active : null;
    panel.focus();
    return () => {
      // The opener may have been removed from a screen that re-rendered while
      // the panel was open; focusing a detached node does nothing.
      if (opener !== null && opener.isConnected) {
        opener.focus();
      }
    };
  }, []);

  const handleKeyDown = (event: KeyboardEvent<HTMLElement>): void => {
    if (event.key !== 'Escape') {
      return;
    }
    // Stopped so a parent dialog or a screen-level key handler never reacts to
    // a dismissal this panel owns.
    event.preventDefault();
    event.stopPropagation();
    latestOnCloseRef.current();
  };

  return (
    <section
      ref={panelRef}
      aria-label={`Node detail: ${label}`}
      tabIndex={-1}
      onKeyDown={handleKeyDown}
      style={styles.panel}
    >
      <Card
        title={label}
        actions={
          <Button variant="ghost" size="sm" onClick={onClose}>
            Close detail
          </Button>
        }
      >
        {children}
      </Card>
    </section>
  );
}

/** Props of {@link PortsTable}: the sorted, unique ports of one node. */
interface PortsTableProps {
  readonly ports: number[];
}

/** The listening ports drawn through the `Table` primitive, captioned for its screen reader name. */
function PortsTable({ ports }: PortsTableProps): ReactElement {
  return (
    <Table<number>
      columns={PORT_COLUMNS}
      rows={ports}
      rowKey={(port) => String(port)}
      caption="Listening ports"
    />
  );
}

/** Props of {@link HostPorts}: the host node whose ports are listed. */
interface HostPortsProps {
  readonly node: TopologyNode;
}

/**
 * The host's listening ports: the staleness note when the ports are the last
 * known ones, the table when the node reports ports, and an explicit empty
 * state when it reports none — never an empty table body.
 */
function HostPorts({ node }: HostPortsProps): ReactElement {
  const ports = normalisePorts(node.ports);
  const note = stalenessNote(node, ports.length > 0);
  return (
    <div style={styles.ports}>
      {note === null ? null : (
        <p role="status" style={styles.staleNote}>
          {note}
        </p>
      )}
      {ports.length === 0 ? (
        <StateMessage kind="empty" message="No listening ports reported" />
      ) : (
        <PortsTable ports={ports} />
      )}
    </div>
  );
}

/** Props of {@link HostQueryError}: the failed host read and its retry action. */
interface HostQueryErrorProps {
  readonly hostId: string;
  readonly error: ApiRequestError | null;
  readonly onRetry: () => void;
}

/**
 * The failed host-summary read, stated explicitly (plan 0.7.5, plan 0.14.1).
 * A `404` means the host was deleted after the snapshot was built, so the
 * panel says it no longer exists and offers no retry — retrying cannot bring a
 * deleted host back. Any other failure carries the API's own message and a
 * retry action wired to the query's `refetch`.
 */
function HostQueryError({ hostId, error, onRetry }: HostQueryErrorProps): ReactElement {
  if (error !== null && error.status === 404) {
    return (
      <StateMessage
        kind="error"
        message={`Host ${hostId} no longer exists — it was deleted after this topology snapshot was built.`}
      />
    );
  }
  const message =
    error !== null && error.message !== ''
      ? error.message
      : 'The host summary could not be loaded.';
  return <StateMessage kind="error" message={message} onRetry={onRetry} />;
}

/** Props of {@link HostSummarySection}: the snapshot node and its loaded host row. */
interface HostSummarySectionProps {
  readonly node: TopologyNode;
  readonly host: HostSummary;
}

/**
 * The host node's summary: status, last-report age with its liveness marker,
 * agent version, open alerts, labels, the clock-skew warning when the stored
 * offset passes a minute, and the link through to the host's own page.
 */
function HostSummarySection({ node, host }: HostSummarySectionProps): ReactElement {
  // One clock read for this render: the age is derived at read time from the
  // receipt timestamp and the configured interval, never stored (plan 0.4.2).
  const now = readClock();
  const intervalSeconds = host.report_interval_seconds;
  const ageMs = lastReportAgeMs(host.last_report_at, now);
  const ageState = reportAgeState(ageMs, intervalSeconds);
  const reportSentence =
    ageMs === null
      ? `No report received yet (interval ${formatSeconds(intervalSeconds)})`
      : `Last report ${formatAge(ageMs)} ago (interval ${formatSeconds(intervalSeconds)})`;
  const reportColor =
    ageState === 'down'
      ? colors.criticalText
      : ageState === 'degraded'
        ? colors.warningText
        : colors.text;

  // The snapshot's status is the graph's own value; the host row is the
  // fallback for a node whose status the snapshot left null.
  const status = node.status ?? host.status;
  const agentVersion =
    host.agent_version === null || host.agent_version === '' ? null : host.agent_version;
  const alertCountColor = host.open_alerts > 0 ? colors.criticalText : colors.text;
  const labelEntries = Object.entries(host.labels);
  const skewText = clockSkewText(host.clock_offset_ms);

  return (
    <div style={styles.summary}>
      <div style={styles.statusRow}>
        <StatusBadge tone={hostStatusTone(status)} label={statusLabel(status)} />
      </div>

      <p style={styles.reportLine}>
        <span style={{ ...styles.reportText, color: reportColor }}>{reportSentence}</span>
        <ReportAgeBadge state={ageState} intervalSeconds={intervalSeconds} />
      </p>

      <dl style={styles.facts}>
        {agentVersion === null ? null : (
          <>
            <dt style={styles.term}>Agent version</dt>
            <dd style={styles.value}>{agentVersion}</dd>
          </>
        )}

        <dt style={styles.term}>Open alerts</dt>
        <dd style={{ ...styles.value, color: alertCountColor }}>{host.open_alerts}</dd>

        {labelEntries.length === 0 ? null : (
          <>
            <dt style={styles.term}>Labels</dt>
            <dd style={styles.value}>
              <ul style={styles.labels}>
                {labelEntries.map(([key, value]) => (
                  <li key={key} style={styles.labelChip}>{`${key}=${value}`}</li>
                ))}
              </ul>
            </dd>
          </>
        )}
      </dl>

      {skewText === null ? null : (
        <p style={styles.skew}>
          <StatusBadge tone="warning" label="clock skew" />
          <span>{skewText}</span>
        </p>
      )}

      <Link to={`/hosts/${encodeURIComponent(node.id)}`} style={styles.link}>
        Open host detail
      </Link>
    </div>
  );
}

/**
 * The managed-host rendering. `useHost` is called here, unconditionally, and
 * polled at its own 15 s cadence (plan 0.4.5) — the panel schedules nothing
 * itself. The host summary area shows the loading, error or loaded state
 * explicitly, while the listening ports — which come from the snapshot — stay
 * on screen throughout.
 */
function HostNodeDetail({ node, onClose }: NodeDetailProps): ReactElement {
  const { data, error, isError, isLoading, refetch } = useHost(node.id);

  let summary: ReactElement;
  if (isError) {
    summary = (
      <HostQueryError
        hostId={node.id}
        error={error}
        onRetry={() => {
          void refetch();
        }}
      />
    );
  } else if (isLoading || data === undefined) {
    summary = <StateMessage kind="loading" message="Loading host summary…" />;
  } else {
    summary = <HostSummarySection node={node} host={data.host} />;
  }

  return (
    <NodeDetailPanel node={node} onClose={onClose}>
      <div style={styles.body}>
        {summary}
        <HostPorts node={node} />
      </div>
    </NodeDetailPanel>
  );
}

/**
 * The external-leaf rendering: an address a managed host connected to, which
 * has no host record and therefore no status, no report age and no host link.
 * The panel says so in one explicit sentence and lists the node's ports only
 * when the snapshot declares ports.
 */
function ExternalNodeDetail({ node, onClose }: NodeDetailProps): ReactElement {
  const address = displayLabel(node);
  const ports = normalisePorts(node.ports);

  return (
    <NodeDetailPanel node={node} onClose={onClose}>
      <div style={styles.body}>
        <p style={styles.sentence}>
          {`${address} is an external endpoint, not a managed host, so no host detail exists for it.`}
        </p>
        {ports.length === 0 ? null : <PortsTable ports={ports} />}
      </div>
    </NodeDetailPanel>
  );
}

/**
 * The node detail panel: chooses the host or external rendering from
 * `node.kind`, with an exhaustive `never` default so a node kind the backend
 * adds later fails the build here instead of rendering a blank panel.
 */
export function NodeDetail({ node, onClose }: NodeDetailProps): ReactElement {
  switch (node.kind) {
    case 'host':
      return <HostNodeDetail node={node} onClose={onClose} />;
    case 'external':
      return <ExternalNodeDetail node={node} onClose={onClose} />;
    default: {
      const exhaustiveCheck: never = node.kind;
      // A node kind from a backend newer than this bundle: shown as an
      // explicit unsupported state rather than crashing the page.
      const kind: string = exhaustiveCheck;
      return (
        <NodeDetailPanel node={node} onClose={onClose}>
          <StateMessage
            kind="error"
            message={`Unsupported node kind "${kind}" — this dashboard cannot describe it.`}
          />
        </NodeDetailPanel>
      );
    }
  }
}

/**
 * Default export alongside the named one, matching the rest of the feature
 * folders so a caller may import the panel either way.
 */
export default NodeDetail;
