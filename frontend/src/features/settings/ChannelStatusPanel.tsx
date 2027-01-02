/**
 * Notification channel status — the admin-only `/settings` screen's channel
 * panel (plan 0.7.5 "channel status", plan 0.7.1 `features/settings/*`, plan
 * 0.11.1).
 *
 * `GET /api/v1/settings/channels` answers `{email: {enabled, from}, slack:
 * {enabled}}` and nothing else (plan 0.7.3): the SMTP host, the SMTP
 * credentials and the Slack incoming webhook URL are configured on the backend
 * from the environment and are never serialised toward the browser (plan
 * 0.4.7 — the webhook URL is itself the credential). This panel therefore
 * renders status and explains the absence, so an unconfigured channel reads as
 * a deliberate configuration choice rather than as missing data (plan 0.7.5:
 * the interface states its own gaps).
 *
 * Two rules hold over the whole file:
 *
 * - An unconfigured channel is neutral, never an error. The `critical` and
 *   `down` badge tones are reserved for faults, so a red mark always means
 *   something is wrong (plan 0.7.5); the only error this panel can show is a
 *   failed request.
 * - The panel is read-only by design. Channels are configured from the
 *   environment and have no write endpoint (plan 0.4.7, plan 0.9.2), so there
 *   is no form, no save action and no test-send control here, and no endpoint
 *   other than `GET /settings/channels` is called.
 *
 * Every value below comes from `theme.ts`; this file writes no colour, length,
 * radius, shadow or font literal of its own (plan 0.6.5). Server state lives in
 * TanStack Query alone (plan 0.14.1), so the component holds no state.
 */
import type { CSSProperties, ReactElement } from 'react';

import { useChannelStatus } from '../../api/queries';
import type { ChannelStatus } from '../../api/types';
import { StatusBadge } from '../../components/ui/Badge';
import { Card } from '../../components/ui/Card';
import { StateMessage } from '../../components/ui/StateMessage';
import { colors, fonts, fontSizes, lineHeight, space } from '../../theme';

/* ============================================================================
 * Wording
 *
 * Copy, not design: every visual value is a `theme.ts` token below.
 * ========================================================================== */

/** Panel heading; `Card` renders it as the section's `<h2>`. */
const PANEL_TITLE = 'Notification channels';

/** The two channels `GET /settings/channels` reports on, in the order it lists them. */
const EMAIL_NAME = 'Email';
const SLACK_NAME = 'Slack';

/** Badge wording for a channel the backend has configured. */
const CONFIGURED_LABEL = 'configured';

/**
 * Badge wording for a channel the backend has not configured. The same words
 * whether the variable is unset or the channel was switched off: the dashboard
 * is told only whether the channel is usable (plan 0.7.3).
 */
const NOT_CONFIGURED_LABEL = 'not configured';

/** Badge tooltips: what "configured" means for each channel, named by variable only. */
const EMAIL_TITLE_CONFIGURED = 'Email alerts configured on the backend through FLEETVIEW_SMTP_*';
const EMAIL_TITLE_UNCONFIGURED =
  'Email alerts not configured: set FLEETVIEW_SMTP_* in the backend environment';
const SLACK_TITLE_CONFIGURED =
  'Slack alerts configured on the backend through FLEETVIEW_SLACK_WEBHOOK_URL';
const SLACK_TITLE_UNCONFIGURED =
  'Slack alerts not configured: set FLEETVIEW_SLACK_WEBHOOK_URL in the backend environment';

/** Loading sentence, naming what is being fetched so the state is not a bare spinner. */
const LOADING_MESSAGE = 'Loading notification channel status…';

/* ============================================================================
 * Styles — `theme.ts` tokens only (plan 0.6.5)
 * ========================================================================== */

/**
 * Column of state (or rows) and the explanation beneath it. `Card`'s body has
 * no gap of its own, so the panel spaces its own children.
 */
const BODY_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[4],
  minWidth: 0,
};

/**
 * The two channel rows as a description list: one `<div>` per row grouping its
 * term and detail, stacked so a row wraps instead of overflowing the card.
 *
 * A row is a wrapping flex line rather than a fixed two-column grid on purpose.
 * A `max-content minmax(0, 1fr)` grid inside a narrow card hands the detail
 * column zero width — the badge then overhangs the card's padding edge —
 * whereas a wrapping line keeps the badge on the term's line while there is
 * room for both and drops it onto its own line when there is not.
 */
const LIST_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[3],
  margin: 0,
  minWidth: 0,
};

/** One channel's row: the term and its detail, kept together as a `dl` group. */
const ROW_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  columnGap: space[5],
  rowGap: space[2],
  minWidth: 0,
};

/** Channel name cell. The browser's default `dd`/`dl` indents are reset above and here. */
const TERM_STYLE: CSSProperties = {
  margin: 0,
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
};

/**
 * Detail cell: the badge, plus the summary line when the channel has one. Its
 * flex basis and minimum are the badge's own width, so the row wraps this cell
 * onto a line of its own rather than squeezing it below the badge.
 */
const DETAIL_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  gap: space[2],
  flexGrow: 1,
  flexShrink: 1,
  flexBasis: 'min-content',
  minWidth: 'min-content',
  margin: 0,
};

/** Secondary prose: the email summary line and the explanation beneath the rows. */
const MUTED_TEXT_STYLE: CSSProperties = {
  margin: 0,
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  overflowWrap: 'break-word',
  minWidth: 0,
};

/** Environment variable names inside the explanation, set in the monospace stack. */
const CODE_STYLE: CSSProperties = {
  fontFamily: fonts.mono,
};

/* ============================================================================
 * Helpers
 * ========================================================================== */

/**
 * The sentence the error state shows: the failed request's own message when it
 * carries one, so the operator reads what happened (a `503` from an unavailable
 * store, a `401` from an expired session, the client's "Network request
 * failed" when the backend is stopped) rather than a generic line; `undefined`
 * when the error has no text, so `StateMessage` falls back to its own wording.
 *
 * Nothing here can leak a credential: `GET /settings/channels` has no field
 * that could carry one (plan 0.4.7), and the uniform error envelope carries a
 * code, a message and details only (plan 0.7.3).
 */
function failureMessage(error: Error | null): string | undefined {
  if (error === null) {
    return undefined;
  }
  const message = error.message.trim();
  return message === '' ? undefined : message;
}

/**
 * The line rendered beside the Email badge.
 *
 * Enabled with a bounce address: `Sending as <from>`. Enabled without one:
 * `Sending as not set`, the explicit value rather than a blank cell. Disabled:
 * `null`, because a channel the backend has not configured has no bounce
 * address to report.
 */
function emailSummary(email: ChannelStatus['email']): string | null {
  if (!email.enabled) {
    return null;
  }
  const from = email.from === null ? '' : email.from.trim();
  return from === '' ? 'Sending as not set' : `Sending as ${from}`;
}

/* ============================================================================
 * Rows
 * ========================================================================== */

/** Props of one channel row: a term cell and its detail cell inside the list. */
interface ChannelRowProps {
  /** Channel name for the term cell. */
  name: string;
  /** Whether the backend reported this channel configured. */
  enabled: boolean;
  /** Tooltip spelling out what the badge's status means for this channel. */
  title: string;
  /** Optional summary line beside the badge; omitted when the row has none. */
  summary?: string;
}

/**
 * One row of the description list: a `<div>` grouping the term and its detail,
 * which HTML allows inside a `<dl>` and which keeps the term and detail paired
 * on one wrapping flex line.
 *
 * The badge's `label` is its whole visible text and its accessible name, so
 * assistive technology reads the status as words; the term cell beside it
 * supplies the channel and the `<dl>` supplies the pairing. Colour is never the
 * only carrier of the state.
 */
function ChannelRow({ name, enabled, title, summary }: ChannelRowProps): ReactElement {
  return (
    <div style={ROW_STYLE}>
      <dt style={TERM_STYLE}>{name}</dt>
      <dd style={DETAIL_STYLE}>
        <StatusBadge
          tone={enabled ? 'up' : 'neutral'}
          label={enabled ? CONFIGURED_LABEL : NOT_CONFIGURED_LABEL}
          title={title}
        />
        {summary === undefined ? null : <span style={MUTED_TEXT_STYLE}>{summary}</span>}
      </dd>
    </div>
  );
}

/** Props of {@link ChannelRows}: the status body the endpoint returned. */
interface ChannelRowsProps {
  /** The two channels' configured flags and the email bounce address. */
  status: ChannelStatus;
}

/**
 * The two channel rows. The Slack webhook URL is never rendered — not even
 * masked or truncated — because the response does not carry it and the URL is
 * itself the credential (plan 0.4.7).
 */
function ChannelRows({ status }: ChannelRowsProps): ReactElement {
  const summary = emailSummary(status.email);
  return (
    <dl style={LIST_STYLE}>
      <ChannelRow
        name={EMAIL_NAME}
        enabled={status.email.enabled}
        title={status.email.enabled ? EMAIL_TITLE_CONFIGURED : EMAIL_TITLE_UNCONFIGURED}
        summary={summary === null ? undefined : summary}
      />
      <ChannelRow
        name={SLACK_NAME}
        enabled={status.slack.enabled}
        title={status.slack.enabled ? SLACK_TITLE_CONFIGURED : SLACK_TITLE_UNCONFIGURED}
      />
    </dl>
  );
}

/* ============================================================================
 * Explanation
 * ========================================================================== */

/**
 * Why the panel shows status and no settings.
 *
 * Rendered in every state — below the rows, below the loading message and
 * below the error — so a failed request never looks like "the channels are
 * missing" and an operator learns from the screen itself where the values
 * live (plan 0.4.7, plan 0.7.5). Only variable *names* appear: no value is
 * read here, and the panel reads no environment variable at all (the one
 * build-time variable the SPA has, `VITE_API_BASE_URL`, is read in
 * `api/client.ts`).
 */
function ChannelConfigNote(): ReactElement {
  return (
    <p style={MUTED_TEXT_STYLE}>
      Notification delivery is configured on the backend, not here: the SMTP relay and its
      credentials come from the{' '}
      <code style={CODE_STYLE}>FLEETVIEW_SMTP_*</code> environment variables, and the Slack
      incoming webhook from{' '}
      <code style={CODE_STYLE}>FLEETVIEW_SLACK_WEBHOOK_URL</code>. Those values are deliberately
      not readable from the dashboard — a webhook URL is itself a credential — so this panel
      reports whether each channel is configured instead of showing or editing it. A channel
      shown as not configured is a configuration choice, not a fault.
    </p>
  );
}

/* ============================================================================
 * State
 * ========================================================================== */

/**
 * The result of `useChannelStatus()`, named once so the state helper below can
 * take it without this file importing TanStack Query's result types.
 */
type ChannelStatusQuery = ReturnType<typeof useChannelStatus>;

/** Props of {@link ChannelStatusBody}: the channel-status query as the hook returned it. */
interface ChannelStatusBodyProps {
  /** The live query result for `GET /settings/channels`. */
  query: ChannelStatusQuery;
}

/**
 * What the panel shows for the query's current state. The three states are
 * mutually exclusive and none of them is an empty panel:
 *
 * - error: `StateMessage kind="error"` carrying the failed request's message
 *   and a retry action, never "not configured" — a failed request is an error,
 *   not a configuration state;
 * - loading: `StateMessage kind="loading"` while the request is in flight, and
 *   whenever no body has arrived yet outside the error branch, so a panel is
 *   never rendered blank;
 * - success: the two channel rows.
 *
 * `isError` is read first on purpose: a background refetch that fails after an
 * earlier success leaves the previous body in `data` while setting `isError`,
 * and the operator has to see the failure instead of stale flags. `isLoading`
 * is TanStack Query's first-load flag and is `false` for a background refetch,
 * so the two checks cannot both hold.
 */
function ChannelStatusBody({ query }: ChannelStatusBodyProps): ReactElement {
  if (query.isError) {
    return (
      <StateMessage
        kind="error"
        message={failureMessage(query.error)}
        onRetry={() => {
          void query.refetch();
        }}
      />
    );
  }
  if (query.isLoading || query.data === undefined) {
    return <StateMessage kind="loading" message={LOADING_MESSAGE} />;
  }
  return <ChannelRows status={query.data} />;
}

/* ============================================================================
 * Panel
 * ========================================================================== */

/**
 * The notification channels panel of the admin-only `/settings` screen
 * (plan 0.7.5). Takes no props: it reads `GET /api/v1/settings/channels` through
 * `useChannelStatus()` and renders one `Card` titled "Notification channels".
 *
 * The explanation of where the channels are configured sits beneath every
 * state, so a failure is never mistaken for a fleet without notification
 * channels.
 */
export function ChannelStatusPanel(): ReactElement {
  const channels = useChannelStatus();

  return (
    <Card title={PANEL_TITLE}>
      <div style={BODY_STYLE}>
        <ChannelStatusBody query={channels} />
        <ChannelConfigNote />
      </div>
    </Card>
  );
}

/**
 * Default export alongside the named one, matching the dashboard's component
 * convention, so either import style resolves to the same panel.
 */
export default ChannelStatusPanel;
