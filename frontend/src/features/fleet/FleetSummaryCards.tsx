/**
 * Fleet summary cards — the fleet overview's first row (plan 0.7.1
 * `features/fleet/*`, plan 0.7.5, plan 0.11.1).
 *
 * Two labelled groups answer the overview's question — "is anything wrong right
 * now?" — before any table does: six host cards in `HOST_STATUS_ORDER`, one per
 * `HostStatus`, and two alert cards in `SEVERITY_ORDER`, one per
 * `AlertSeverity`. Every card states its label, its number and its denominator
 * as text, so colour is never the only carrier of meaning (plan 0.7.5): the
 * badge is decoration over a sentence that already reads. The host badge's tone
 * comes from `hostStatusTone` and nowhere else, so a status is drawn in one
 * colour on every screen.
 *
 * Counts are derived from the props on every render inside one `useMemo` keyed
 * on `[hosts, alerts]`; nothing is copied into state or cached in a module
 * variable, because the summary must agree with the rows the caller rendered
 * from the same query data (plan 0.14.1). A status the API never returned still
 * renders its card at `0`, so the row does not reflow as hosts change state.
 *
 * Alert arithmetic follows the state machine of plan 0.4.6: `firing` counts sit
 * on the firing line, and `acknowledged` instances — still open, merely owned by
 * an operator — are counted on a muted second line beside them rather than
 * being dropped or reported as resolved. `pending` and `resolved` are
 * deliberately absent: a pending instance has not fired yet, and a resolved one
 * is history rather than a statement about now, which is also why there is no
 * `Resolved` card.
 *
 * The row is display-only. Plan 0.7.5 gives the fleet screen its actions
 * elsewhere (open a host, acknowledge or silence an alert, filter by label,
 * search hosts); status filtering is not one of them, so no card is clickable,
 * focusable or a link.
 *
 * Styling obeys the design-layer contract (plan 0.6.5): every colour, length
 * and font value below is a `theme.ts` token, and the only literals are
 * structural keywords, grid units and the unitless counts that turn a spacing
 * token into a track floor (`flex`, `grid`, `repeat`, `minmax`, `max`,
 * `auto-fill`, `1fr`, `100%`, `0`).
 */
import { useMemo } from 'react';
import type { CSSProperties, ReactElement } from 'react';

import type {
  AlertSeverity,
  AlertState,
  AlertWithContext,
  HostStatus,
  HostSummary,
} from '../../api/types';
import { colors, fonts, fontSizes, lineHeight, space } from '../../theme';
import { StatusBadge, hostStatusTone } from '../../components/ui/Badge';
import { Card } from '../../components/ui/Card';
import { StateMessage } from '../../components/ui/StateMessage';

/* ============================================================================
 * Public constants and props
 * ========================================================================== */

/**
 * Host statuses in the order the row renders them, worst first: healthy,
 * degraded, silent, then the lifecycle and administrative states. The order is
 * fixed rather than derived from the data so the cards stay in the same place
 * as hosts change state — an operator reads a position, not just a label.
 */
export const HOST_STATUS_ORDER = [
  'up',
  'degraded',
  'down',
  'pending',
  'auth_failed',
  'disabled',
] as const satisfies readonly HostStatus[];

/** Alert severities in the order the row renders them, worst first. */
export const SEVERITY_ORDER = ['critical', 'warning'] as const satisfies readonly AlertSeverity[];

/** Props of {@link FleetSummaryCards}. */
export interface FleetSummaryCardsProps {
  /**
   * The hosts in view: the caller has already applied its own filters (label,
   * search), so the cards count the rows the table lists rather than the whole
   * fleet.
   */
  hosts: HostSummary[];
  /** Rows of `GET /api/v1/alerts`; every state is passed and counted here. */
  alerts: AlertWithContext[];
  /**
   * True while the fleet query is fetching. Used only to replace six zero cards
   * with a loading message on a cold start; a refetch over known data keeps the
   * numbers on screen (TanStack Query keeps previous data).
   */
  loading?: boolean;
}

/* ============================================================================
 * Wording — text, not design values
 * ========================================================================== */

/** Accessible name of the whole row. */
const SUMMARY_LABEL = 'Fleet summary';

/** Accessible names of the two groups inside it. */
const HOSTS_GROUP_LABEL = 'Hosts by status';
const ALERTS_GROUP_LABEL = 'Alerts';

/** Shown only on a cold start, where six zero cards would read as "nothing wrong". */
const LOADING_MESSAGE = 'Loading fleet status…';

/** Muted qualifier beside an alert card's count. */
const FIRING_CAPTION = 'firing';

/** Card headings for the severities; the badge keeps the API's own word. */
const SEVERITY_TITLES: Record<AlertSeverity, string> = {
  critical: 'Critical',
  warning: 'Warning',
};

/**
 * Heading and badge label for each host status. Only `auth_failed` departs from
 * the API's own word: it is an internal token with an underscore in it, and the
 * heading and badge are what the operator reads, so it is spelled as the
 * sentence it stands for. The other statuses are already the word the screen
 * uses. The badge uppercases the label through its own `text-transform`, so
 * heading and badge take the one string.
 *
 * Typed as a `Record<HostStatus, string>` over the union rather than an object
 * literal, so a status the backend adds fails to compile here until it has a
 * label instead of reaching the screen as a raw token (plan 0.14.1).
 */
const HOST_STATUS_LABELS: Record<HostStatus, string> = {
  up: 'up',
  degraded: 'degraded',
  down: 'down',
  pending: 'pending',
  auth_failed: 'Auth failed',
  disabled: 'disabled',
};

/* ============================================================================
 * Styles — theme.ts tokens only (plan 0.6.5)
 * ========================================================================== */

/** The row stacks its two groups with a `space[4]` gap between them. */
const ROOT_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[4],
  minWidth: 0,
};

/**
 * One group of cards: an equal-column grid whose column floor is the larger of
 * `space[8] * 2.5` (160 px — the narrowest card that still holds a status
 * heading with its badge on its own line) and a sixth of the row after its
 * five `space[3]` gutters. Six tracks are therefore the cap: once six of them
 * fit — from a 1220 px viewport up — the six host status cards share one row
 * and both groups keep the identical tracks while the row fills the content
 * column; a narrower viewport reflows them without a media query or a second
 * stylesheet (plan 0.9.2). Tracks are equal rather than content-driven, so an
 * alert card is as wide as a host card above it and no card is left alone on a
 * full-width line.
 *
 * `auto-fill`, not `auto-fit`, is deliberate: `auto-fit` collapses the empty
 * tracks of a partly filled row, which would stretch the two alert cards across
 * the whole row. With `auto-fill` both groups keep the same column tracks at
 * every width. `stretch` gives the cells of a row one height, which keeps the
 * cards' shadows aligned.
 */
const GROUP_STYLE: CSSProperties = {
  display: 'grid',
  gridTemplateColumns: `repeat(auto-fill, minmax(max(calc(${space[8]} * 2.5), calc((100% - calc(${space[3]} * 5)) / 6)), 1fr))`,
  alignItems: 'stretch',
  gap: space[3],
  minWidth: 0,
};

/**
 * Wrapper around one `Card`, one grid cell of `GROUP_STYLE`. The cell takes no
 * width of its own: the equal `1fr` tracks decide it, so the card fills the
 * cell by a column flex box instead — the card is the column's cross axis and
 * stretches to the track's width and the row's height. `minWidth: 0` lets a
 * card shrink below its content's intrinsic width inside a narrow track.
 */
const CARD_CELL_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  minWidth: 0,
};

/**
 * Card body: the badge on its own line under the heading, then the count
 * block. Every card renders this one structure, so a heading that wraps its
 * badge can never make one card taller than its neighbours.
 *
 * `alignItems: flex-start` keeps the badge its own width. A column flex box
 * stretches its children across the cross axis by default, and `StatusBadge`
 * is an inline-flex pill sized to its label: without this the badge would be
 * drawn as a full-width bar, a shape it wears on no other surface.
 */
const BODY_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  alignItems: 'flex-start',
  gap: space[2],
  minWidth: 0,
};

/** The count and its qualifier, with the optional second line beneath them. */
const COUNT_BLOCK_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[1],
  minWidth: 0,
};

/** Count and qualifier on one line, sharing a baseline so the number leads. */
const COUNT_ROW_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'baseline',
  gap: space[2],
  margin: 0,
  minWidth: 0,
};

/** The number: the largest text in the card, so the count reads first. */
const COUNT_STYLE: CSSProperties = {
  fontFamily: fonts.body,
  fontSize: fontSizes.xl,
  lineHeight: lineHeight.tight,
  color: colors.text,
};

const CAPTION_STYLE: CSSProperties = {
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  color: colors.textMuted,
};

const SECONDARY_STYLE: CSSProperties = {
  margin: 0,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  color: colors.textMuted,
  overflowWrap: 'break-word',
};

/* ============================================================================
 * Counts — derived from props, never stored
 * ========================================================================== */

/**
 * Every number the row renders for one `(hosts, alerts)` pair. Each map is
 * seeded with every member of its order array, so a lookup for a card always
 * finds an entry and a card with no matching rows reads `0` rather than
 * `undefined`.
 */
interface FleetSummaryCounts {
  readonly hostsByStatus: ReadonlyMap<HostStatus, number>;
  readonly firingBySeverity: ReadonlyMap<AlertSeverity, number>;
  readonly acknowledgedBySeverity: ReadonlyMap<AlertSeverity, number>;
}

/**
 * Counts alert instances of one `state` per severity.
 *
 * Severity is read from `instance.severity` alone, never from `rule.severity`:
 * the instance carries the severity the alert fired with, which is the value
 * the alerts list shows, so the card and the list cannot disagree. The state is
 * matched on `instance.state` for the same reason. A severity this bundle does
 * not know has no seeded entry and is left uncounted rather than added to a
 * card that has no tone for it.
 */
function countAlertsInState(
  alerts: readonly AlertWithContext[],
  state: AlertState,
): Map<AlertSeverity, number> {
  const counts = new Map<AlertSeverity, number>(
    SEVERITY_ORDER.map((severity): [AlertSeverity, number] => [severity, 0]),
  );
  for (const { instance } of alerts) {
    if (instance.state !== state) {
      continue;
    }
    const seen = counts.get(instance.severity);
    if (seen !== undefined) {
      counts.set(instance.severity, seen + 1);
    }
  }
  return counts;
}

/* ============================================================================
 * Card
 * ========================================================================== */

/** Props of the internal {@link SummaryCard}. */
interface SummaryCardProps {
  /** Visible heading: a host status's label or a severity's title. */
  title: string;
  /** The count, rendered as the card's largest text. */
  count: number;
  /** Muted qualifier beside the count, e.g. `of 12 hosts`. */
  caption: string;
  /** Optional muted line beneath the count, e.g. `1 acknowledged`. */
  secondary?: string;
  /**
   * Badge for the card, rendered on its own line beneath the heading rather
   * than in the header's actions slot: every card then has one structure, so
   * all six status cards — and both alert cards — keep the same height with
   * their counts on one baseline however narrow the track gets.
   */
  badge: ReactElement;
}

/**
 * One count card: the heading, then the badge on its own line inside the card
 * body, the number and its qualifier, and an optional muted second line. `Card`
 * renders the heading as a real `<h2>` and names the section with it, so
 * heading navigation reaches every card; the badge stays inside the card and
 * carries the status tone from `hostStatusTone`.
 *
 * The count carries no `aria-label`: the heading immediately above it already
 * names the population ("down"), and the qualifier beside it states the
 * denominator ("of 12 hosts") and the alert cards' "firing" / "acknowledged"
 * lines state the state, so a label would only repeat the visible text.
 */
function SummaryCard({ title, count, caption, secondary, badge }: SummaryCardProps): ReactElement {
  return (
    <div style={CARD_CELL_STYLE}>
      <Card title={title}>
        <div style={BODY_STYLE}>
          {badge}
          <div style={COUNT_BLOCK_STYLE}>
            <p style={COUNT_ROW_STYLE}>
              <span style={COUNT_STYLE}>{count}</span>
              <span style={CAPTION_STYLE}>{caption}</span>
            </p>
            {secondary === undefined ? null : <p style={SECONDARY_STYLE}>{secondary}</p>}
          </div>
        </div>
      </Card>
    </div>
  );
}

/* ============================================================================
 * FleetSummaryCards
 * ========================================================================== */

/**
 * The fleet overview's summary row: host counts by status and firing-alert
 * counts by severity, one `Card` per status and per severity, with
 * `StatusBadge` tones so colour always means status (plan 0.7.5).
 */
export function FleetSummaryCards({
  hosts,
  alerts,
  loading = false,
}: FleetSummaryCardsProps): ReactElement {
  const counts = useMemo<FleetSummaryCounts>(
    () => ({
      hostsByStatus: new Map<HostStatus, number>(
        HOST_STATUS_ORDER.map((status): [HostStatus, number] => [
          status,
          hosts.filter((host) => host.status === status).length,
        ]),
      ),
      firingBySeverity: countAlertsInState(alerts, 'firing'),
      acknowledgedBySeverity: countAlertsInState(alerts, 'acknowledged'),
    }),
    [hosts, alerts],
  );

  // A cold start shows one loading message rather than six zero cards, because
  // "0 down" before the first response reads as good news. Data already on
  // screen during a refetch keeps its numbers.
  if (loading && hosts.length === 0) {
    return (
      <div role="group" aria-label={SUMMARY_LABEL} style={ROOT_STYLE}>
        <StateMessage kind="loading" message={LOADING_MESSAGE} />
      </div>
    );
  }

  return (
    <div role="group" aria-label={SUMMARY_LABEL} style={ROOT_STYLE}>
      <div role="group" aria-label={HOSTS_GROUP_LABEL} style={GROUP_STYLE}>
        {HOST_STATUS_ORDER.map((status) => (
          <SummaryCard
            key={status}
            title={HOST_STATUS_LABELS[status]}
            count={counts.hostsByStatus.get(status) ?? 0}
            caption={`of ${hosts.length} ${hosts.length === 1 ? 'host' : 'hosts'}`}
            badge={<StatusBadge tone={hostStatusTone(status)} label={HOST_STATUS_LABELS[status]} />}
          />
        ))}
      </div>
      <div role="group" aria-label={ALERTS_GROUP_LABEL} style={GROUP_STYLE}>
        {SEVERITY_ORDER.map((severity) => (
          <SummaryCard
            key={severity}
            title={SEVERITY_TITLES[severity]}
            count={counts.firingBySeverity.get(severity) ?? 0}
            caption={FIRING_CAPTION}
            secondary={`${counts.acknowledgedBySeverity.get(severity) ?? 0} acknowledged`}
            /*
             * `AlertSeverity` is a subset of `StatusTone` — both of its members
             * are tones — so the severity is the tone. A severity added later
             * fails to compile here instead of silently borrowing `warning`.
             */
            badge={<StatusBadge tone={severity} label={severity} />}
          />
        ))}
      </div>
    </div>
  );
}

export default FleetSummaryCards;
