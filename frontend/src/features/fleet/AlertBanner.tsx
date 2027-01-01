/**
 * Fleet alert banner — the shell-wide statement that something in the fleet is
 * firing (plan 0.7.5, plan 0.7.1 `features/fleet/*`, plan 0.11.1).
 *
 * `router.tsx` hands this component to `AppShell`'s `alertBanner` slot, so it
 * renders in the dashboard header on every guarded route and is mounted once
 * for the whole session. It answers one question from any screen — "is
 * anything firing right now, and how bad is it?" — with counts rather than a
 * list, so the bar holds one line at 200 hosts (plan 0.7.5).
 *
 * Push is primary and the poll is the fallback (plan 0.4.5): the component
 * holds the `alerts` topic for as long as it is mounted, so the shared socket
 * in `hooks/useStream.ts` invalidates `['alerts']` on every `alert.state` and
 * `alert.event` envelope, and `useAlerts()` already carries the 30-second
 * fallback poll. This file therefore opens no socket, schedules no interval and
 * declares no poll cadence of its own.
 *
 * No alert row, count or envelope payload is ever copied into state (plan
 * 0.14.1): `useAlerts()` owns the server state, and the counts are derived from
 * the rows it returns in one `useMemo` per render.
 *
 * Three render rules from the plan shape the output:
 *
 * - Nothing firing and no failure → render nothing. The banner is not a panel,
 *   and a skeleton bar in the header would be noise (plan 0.7.5).
 * - Something firing → one bar: the total, the severities actually present in
 *   `critical` then `warning` order, the host count when the instances are
 *   spread over fewer hosts than instances, and a link to the Alerts page.
 * - The alert state cannot be read → a neutral bar that says so. An unreadable
 *   alert source is never "nothing is firing" (plan 0.14.1), and this is the
 *   one state in which the bar must appear without an alert to report.
 *
 * The bar is `role="status"` with `aria-live="polite"`, so a change from one
 * firing instance to two is announced without taking focus (plan 0.7.5); it is
 * not `role="alert"`, which would interrupt on every count change. It carries
 * no dismiss control: silencing and acknowledgement are per-instance actions
 * owned by the Alerts page (plan 0.4.6), and hiding the banner would hide the
 * truth (plan 0.9.2).
 *
 * What counts as firing is the API's own answer. The query asks
 * `GET /api/v1/alerts?state=firing`, whose filter is an exact match on the
 * instance state, so an acknowledged instance has left this set (it stays open
 * on the Alerts page until it resolves) and a resolved one was never in it.
 *
 * Styling obeys the design-layer contract (plan 0.6.5): every colour, length,
 * radius and font value comes from `theme.ts`, the status tones are carried by
 * `StatusBadge` alone — the bar paints `colors.surface` with a `colors.border`
 * edge and never invents a critical-tinted surface, because the token set has
 * none — and the link inherits the global `:focus-visible` ring from
 * `styles/tokens.css`.
 */
import { useEffect, useMemo } from 'react';
import type { CSSProperties, ReactElement } from 'react';
import { Link } from 'react-router';

import { useAlerts } from '../../api/queries';
import type { AlertSeverity, AlertWithContext } from '../../api/types';
import { StatusBadge } from '../../components/ui/Badge';
import type { StatusTone } from '../../components/ui/Badge';
import { useStream } from '../../hooks/useStream';
import {
  borderWidth,
  colors,
  fonts,
  fontSizes,
  lineHeight,
  radii,
  space,
} from '../../theme';

/* ============================================================================
 * Wording, routes and topics — text, not design values
 * ========================================================================== */

/**
 * The stream topic carrying alert transitions (plan 0.4.5). The banner holds
 * it while mounted so `alert.state` and `alert.event` envelopes reach this
 * screen's query cache without any screen having to pass the envelope along.
 */
const ALERTS_TOPIC = 'alerts';

/** The Alerts page that both states of the bar link to (plan 0.7.5). */
const ALERTS_PATH = '/alerts';

/** Visible text and accessible name of that link. */
const VIEW_ALERTS_LABEL = 'View alerts';

/** Badge label of the total, e.g. `3 firing`. */
function firingLabel(total: number): string {
  return `${total} firing`;
}

/** Badge label of one severity present in the fleet, e.g. `2 critical`. */
function severityLabel(count: number, severity: AlertSeverity): string {
  return `${count} ${severity}`;
}

/** Muted qualifier naming the affected host count, shown only when it differs from the total. */
function hostCountText(hostCount: number): string {
  return `on ${hostCount} ${hostCount === 1 ? 'host' : 'hosts'}`;
}

/** Badge label of the unreadable-source bar (plan 0.14.1). */
const UNAVAILABLE_BADGE_LABEL = 'alert status unavailable';

/**
 * Sentence beside that badge. It promises no retry of its own: the sentence
 * describes the poll `useAlerts()` already runs every 30 seconds, which is what
 * recovers the bar without an operator action here.
 */
const UNAVAILABLE_TEXT = 'Alert status unavailable — retrying';

/* ============================================================================
 * Ordering and tones — the same contract every alert surface keeps
 * ========================================================================== */

/**
 * Severities in the order the bar reports them, worst first — the order the
 * fleet summary cards print them in, so the severity a badged count names reads
 * in one sequence across the dashboard (plan 0.7.5).
 */
const SEVERITY_ORDER = ['critical', 'warning'] as const satisfies readonly AlertSeverity[];

/**
 * Badge tone per severity. `critical` maps to the critical fill and `warning`
 * to the warning fill, so a red badge still means something is wrong (plan
 * 0.7.5) and the severity word carries the meaning for anyone who cannot see
 * the colour.
 */
const SEVERITY_TONES: Record<AlertSeverity, StatusTone> = {
  critical: 'critical',
  warning: 'warning',
};

/* ============================================================================
 * Styles — theme.ts tokens only (plan 0.6.5)
 * ========================================================================== */

/**
 * The bar itself: a single row of badges, an optional muted qualifier and the
 * link. `flexWrap` keeps a narrow header from overflowing while the content
 * stays bounded — the counts do not grow with the fleet, so at 200 hosts the
 * row still holds one line. `colors.critical` is deliberately absent from the
 * surface: the token set paints status through the badge tone, and the bar
 * takes `colors.surface` with a `colors.border` edge in both states.
 *
 * The bar carries the page gutter itself: `AppShell` mounts it raw in the
 * content column, between the header and `<main>`, so without a margin it spans
 * the column edge to edge while every card sits inside `<main>`'s `space[5]`
 * padding. `marginInline: space[5]` matches that 24 px card inset on both
 * sides and `marginBlockStart: space[5]` keeps the same 24 px off the header;
 * there is no bottom margin because `<main>`'s own top padding already leaves
 * the 24 px gap below the bar that it gives every card. `minWidth: 0` stays so
 * the bar still shrinks inside a narrow column rather than widening it.
 */
const BAR_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  gap: space[2],
  marginBlockStart: space[5],
  marginInline: space[5],
  paddingBlock: space[1],
  paddingInline: space[3],
  backgroundColor: colors.surface,
  border: `${borderWidth} solid ${colors.border}`,
  borderRadius: radii.md,
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  minWidth: 0,
};

/** Muted qualifier: secondary text that wraps rather than pushing a badge out of the row. */
const MUTED_STYLE: CSSProperties = {
  minWidth: 0,
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  overflowWrap: 'break-word',
};

/**
 * The Alerts link. The anchor colour mirrors the global `a` rule of
 * `styles/tokens.css` from the token that rule uses, and the underline stays
 * permanent so the only actionable item in a status bar does not depend on
 * colour alone. The focus ring is the global `:focus-visible` ring and is never
 * restated or suppressed here.
 */
const LINK_STYLE: CSSProperties = {
  flex: 'none',
  color: colors.link,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  textDecoration: 'underline',
  whiteSpace: 'nowrap',
};

/* ============================================================================
 * Counts — derived from the rows on every render, never stored
 * ========================================================================== */

/**
 * Every number the bar prints for one page of firing instances: the total, the
 * count per severity (seeded with both severities so a lookup always finds an
 * entry) and the number of distinct hosts the instances sit on.
 */
interface BannerCounts {
  readonly total: number;
  readonly bySeverity: ReadonlyMap<AlertSeverity, number>;
  readonly hosts: number;
}

/** A shared empty page, so a pending or failed query summarises the same way. */
const NO_ALERTS: readonly AlertWithContext[] = [];

/**
 * Summarises firing instances.
 *
 * Severity and host are read from `instance`, never from the nested `rule` or
 * `host`: the instance carries the severity it fired with and the host id it
 * belongs to, which is what the alerts list shows beside it, so the banner and
 * the list cannot disagree. Deduplicating on `instance.host_id` also keeps the
 * count independent of the nested host summary, which the banner never reads.
 *
 * A severity outside this bundle's union has no seeded entry and is counted in
 * `total` only, rather than being drawn on a badge that has no tone for it.
 */
function summariseAlerts(alerts: readonly AlertWithContext[]): BannerCounts {
  const bySeverity = new Map<AlertSeverity, number>(
    SEVERITY_ORDER.map((severity): [AlertSeverity, number] => [severity, 0]),
  );
  const hosts = new Set<string>();
  for (const { instance } of alerts) {
    const seen = bySeverity.get(instance.severity);
    if (seen !== undefined) {
      bySeverity.set(instance.severity, seen + 1);
    }
    hosts.add(instance.host_id);
  }
  return { total: alerts.length, bySeverity, hosts: hosts.size };
}

/* ============================================================================
 * Bars
 * ========================================================================== */

/** Props of the private {@link FiringBar}. */
interface FiringBarProps {
  /** Counts derived from the firing instances `useAlerts()` returned. */
  readonly counts: BannerCounts;
}

/**
 * The bar shown while at least one instance is firing: the total, one badge per
 * severity actually present, the affected host count when it is smaller than
 * the instance count, and the link to the Alerts page.
 */
function FiringBar({ counts }: FiringBarProps): ReactElement {
  return (
    <div role="status" aria-live="polite" style={BAR_STYLE}>
      <StatusBadge tone="critical" label={firingLabel(counts.total)} />
      {SEVERITY_ORDER.map((severity) => {
        const count = counts.bySeverity.get(severity) ?? 0;
        if (count === 0) {
          return null;
        }
        return (
          <StatusBadge
            key={severity}
            tone={SEVERITY_TONES[severity]}
            label={severityLabel(count, severity)}
          />
        );
      })}
      {counts.hosts < counts.total ? (
        <span style={MUTED_STYLE}>{hostCountText(counts.hosts)}</span>
      ) : null}
      <Link to={ALERTS_PATH} style={LINK_STYLE}>
        {VIEW_ALERTS_LABEL}
      </Link>
    </div>
  );
}

/**
 * The bar shown when the alert source cannot be read (plan 0.14.1). It is a
 * neutral tone and its own sentence, so it can never be mistaken for "nothing
 * is firing", and it links to the Alerts page so the operator can see for
 * themselves what that surface reports.
 */
function UnavailableBar(): ReactElement {
  return (
    <div role="status" aria-live="polite" style={BAR_STYLE}>
      <StatusBadge tone="neutral" label={UNAVAILABLE_BADGE_LABEL} />
      <span style={MUTED_STYLE}>{UNAVAILABLE_TEXT}</span>
      <Link to={ALERTS_PATH} style={LINK_STYLE}>
        {VIEW_ALERTS_LABEL}
      </Link>
    </div>
  );
}

/* ============================================================================
 * Component
 * ========================================================================== */

/**
 * The fleet-wide firing banner of `AppShell`'s `alertBanner` slot: the firing
 * summary while anything is firing, an explicit unavailable bar when the alert
 * state cannot be read, and nothing at all while the first read is in flight or
 * the fleet is quiet (plan 0.4.5, plan 0.7.5).
 *
 * It takes no props, reads no context of its own and exports no hook: the
 * shared stream and the alerts query are the whole of its contract with the
 * rest of the dashboard.
 */
export function AlertBanner(): ReactElement | null {
  const { subscribe, unsubscribe } = useStream();

  // `subscribe` and `unsubscribe` are module-level functions behind the shared
  // hook, so their identities are stable across renders and this effect runs
  // once per mount — the topic is held for the banner's whole lifetime and
  // released on unmount, which keeps another screen's reference to `alerts`
  // intact (plan 0.4.5). The server subscription carries across reconnects, so
  // no second effect and no re-subscribe on reconnect are needed here.
  useEffect(() => {
    subscribe([ALERTS_TOPIC]);
    return () => {
      unsubscribe([ALERTS_TOPIC]);
    };
  }, [subscribe, unsubscribe]);

  // The firing set only: the API's `state` filter is an exact match, and the
  // banner answers "is something firing right now" rather than listing history.
  // `useAlerts()` owns the 30 s fallback poll; no interval is set here.
  const { data, isPending, isError } = useAlerts({ state: 'firing' });
  const counts = useMemo(() => summariseAlerts(data ?? NO_ALERTS), [data]);

  // A banner is not a panel: before the first read settles there is nothing to
  // announce, and no bar is drawn.
  if (isPending && data === undefined) {
    return null;
  }

  // No rows have ever arrived and the read failed: an unreadable alert source
  // must say so instead of disappearing (plan 0.14.1). A failed refetch over
  // rows already on screen falls through to those rows, which the 30 s poll
  // keeps retrying behind them.
  if (isError && data === undefined) {
    return <UnavailableBar />;
  }

  // Quiet fleet — or, defensively, a settled query with no rows yet.
  if (data === undefined || counts.total === 0) {
    return null;
  }

  return <FiringBar counts={counts} />;
}

/**
 * Default export alongside the named one, as every feature component carries:
 * `router.tsx` imports the named component, and either import style resolves to
 * the same banner.
 */
export default AlertBanner;
