/**
 * AgentTokenReveal — the one presentation of a one-time agent token on the
 * admin-only `/settings` screen (plan §0.4.2 "Creating the host returns a
 * 32-byte random agent token exactly once … The agent stores the token in
 * `/etc/fleetview/agent.token` (mode `0600`)", plan §0.7.3 `POST /api/v1/hosts`
 * and `POST /api/v1/hosts/{id}/token`, plan §0.9.1).
 *
 * Two panels can obtain a token: host enrolment creates a host and receives its
 * first token, and the host-token table rotates an existing host's token. Each
 * panel used to carry its own copy of the reveal markup and its own copy of the
 * reveal state, so a rotation could show a second "New agent token" block beside
 * the enrolment panel's stale one. Both now publish into the single reveal the
 * Settings page owns and render it through this component, so the token reads
 * identically wherever it was issued and only one can ever be on screen.
 *
 * The rules that shape this file:
 *
 * - **The token is a secret** (plan §0.4.7). It arrives as a prop for the length
 *   of one reveal and is never written to browser storage, a cookie, a URL, a
 *   query key or the TanStack Query cache, never logged and never placed in a
 *   `Toast` message or an error string. There is no copy button and no clipboard
 *   call: the operator selects the value with whatever tool they already use.
 * - **The issued token and the install sentence come from the record.** The
 *   heading names the host the token belongs to, and the closing sentence follows
 *   the source that issued it: an enrolment token must be installed before the
 *   agent's first request, a rotated token before the host's next request.
 * - **Every value is a `theme.ts` token** (plan §0.6.5): this file writes no
 *   colour, spacing, radius, shadow or font literal, and draws no control of its
 *   own — the Dismiss button is the `Button` primitive, which keeps the visible
 *   focus style and keyboard path the plan requires.
 */
import type { CSSProperties, ReactElement } from 'react';

import { Button } from '../../components/ui/Button';
import {
  borderWidth,
  colors,
  fonts,
  fontSizes,
  fontWeights,
  lineHeight,
  radii,
  space,
} from '../../theme';

/* ============================================================================
 * Wording — copy, not design: every visual value is a `theme.ts` token below
 * ========================================================================== */

/** Heading of the reveal; the host name completes it. */
const REVEAL_HEADING_PREFIX = 'New agent token for';

/**
 * Accessible name of the reveal region: the same words the heading carries, so a
 * screen reader announces the block by the name a sighted reader sees.
 */
const REVEAL_REGION_LABEL = 'New agent token';

/**
 * The unmissable warning: the token is shown once and the backend keeps only its
 * hash, so it cannot be retrieved again (plan §0.4.2).
 */
const REVEAL_WARNING =
  'Copy this token now and install it on the host. It is shown once and cannot be retrieved again — the backend stores only an argon2id hash.';

/** Host path and mode the token is installed at (plan §0.4.2). */
const TOKEN_PATH = '/etc/fleetview/agent.token';
const TOKEN_MODE = '0600';

/** The reveal's dismiss control. */
const DISMISS_LABEL = 'Dismiss';

/* ============================================================================
 * Styles — `theme.ts` tokens only (plan 0.6.5)
 * ========================================================================== */

/**
 * The one-time reveal panel: a control-filled well with a warning-coloured edge
 * so the operator cannot miss it. It sits inside the `Card` of the panel that
 * obtained the token.
 */
const REVEAL_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[3],
  paddingBlock: space[4],
  paddingInline: space[4],
  backgroundColor: colors.control,
  border: `${borderWidth} solid ${colors.warning}`,
  borderRadius: radii.md,
  minWidth: 0,
};

/** Heading of the reveal; `Card` owns the section's `<h2>`, so this is an `<h3>`. */
const REVEAL_HEADING_STYLE: CSSProperties = {
  margin: 0,
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.md,
  lineHeight: lineHeight.tight,
  overflowWrap: 'break-word',
};

/** The token itself, set in the monospace stack and readable in full. */
const REVEAL_TOKEN_STYLE: CSSProperties = {
  display: 'block',
  margin: 0,
  paddingBlock: space[3],
  paddingInline: space[3],
  backgroundColor: colors.bg,
  border: `${borderWidth} solid ${colors.border}`,
  borderRadius: radii.sm,
  color: colors.text,
  fontFamily: fonts.mono,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  // A 32-byte token can be one long unbroken run: break anywhere so it stays
  // inside the panel instead of widening it.
  wordBreak: 'break-all',
  overflowWrap: 'anywhere',
  minWidth: 0,
};

/** The unmissable warning sentence: the readable warning tone on the well. */
const REVEAL_WARNING_STYLE: CSSProperties = {
  margin: 0,
  color: colors.warningText,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  fontWeight: fontWeights.semibold,
  lineHeight: lineHeight.normal,
  overflowWrap: 'break-word',
  minWidth: 0,
};

/** Secondary prose: the install hint naming the path and the mode. */
const INSTALL_HINT_STYLE: CSSProperties = {
  margin: 0,
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  overflowWrap: 'break-word',
  minWidth: 0,
};

/** Action row of the reveal (the Dismiss button). */
const REVEAL_ACTIONS_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  gap: space[2],
  minWidth: 0,
};

/** Paths and modes inside prose. */
const INLINE_CODE_STYLE: CSSProperties = {
  fontFamily: fonts.mono,
};

/* ============================================================================
 * Types
 * ========================================================================== */

/**
 * Which panel obtained the token. It decides the sentence the reveal closes
 * with: a token an enrolment issued has to be on the host before the agent
 * first authenticates, a token a rotation issued before the host's next
 * request.
 */
export type AgentTokenRevealSource = 'enrolment' | 'rotation';

/**
 * A one-time agent token held in the Settings page's component memory for as
 * long as it is on screen. It is never persisted, cached, logged, copied or put
 * in a URL (plan §0.4.7).
 */
export interface RevealedAgentToken {
  /** Id of the host the token belongs to, so its removal can end the reveal. */
  hostId: string;
  /** Display name of the host the token belongs to, named in the heading. */
  hostName: string;
  /** The token itself. */
  token: string;
  /** The panel that obtained it, which decides the install sentence. */
  source: AgentTokenRevealSource;
}

/** The closing sentence of the install hint, per source. */
const INSTALL_SENTENCE_TAIL: Record<AgentTokenRevealSource, string> = {
  enrolment: "before the agent's first request.",
  rotation: 'before the next request it makes.',
};

/**
 * The part of the fleet read the retirement rule below needs: whether it is in
 * flight and the hosts it holds once it has settled. `useHosts()` satisfies it
 * structurally, so both the page and a panel can pass their own read.
 */
export interface RevealFleetPresence {
  /** True while the read is in flight: an unsettled list proves nothing. */
  readonly isFetching: boolean;
  /** The fleet once it has loaded, or `undefined` before the first answer. */
  readonly data?: readonly { readonly id: string }[] | undefined;
}

/**
 * The reveal that may be on screen: `reveal` while its host is still in the
 * fleet, `null` once the fleet list no longer holds it.
 *
 * One rule, called by every holder of a reveal — `SettingsPage` for the slot it
 * owns and each panel for the reveal it renders — so a token can never outlive
 * the host it was issued for, whichever component owns the state. Two guards
 * keep it honest: a read still in flight leaves the reveal alone (the
 * invalidation straight after an enrolment or a rotation would otherwise hide
 * the token for the length of its own refetch), and an unreadable or unanswered
 * list leaves it alone too, because it cannot prove the host is gone.
 */
export function liveReveal<T extends RevealedAgentToken>(
  reveal: T | null,
  fleet: RevealFleetPresence,
): T | null {
  if (reveal === null) {
    return null;
  }
  if (fleet.isFetching || fleet.data === undefined) {
    return reveal;
  }
  return fleet.data.some((host) => host.id === reveal.hostId) ? reveal : null;
}

/** Props of {@link AgentTokenReveal}: the issued token and the dismiss path. */
export interface AgentTokenRevealProps {
  /** The host name, token and source the enrolment or rotation returned. */
  reveal: RevealedAgentToken;
  /** Ends the reveal: the Settings page drops it from its own state. */
  onDismiss: () => void;
}

/* ============================================================================
 * The reveal
 * ========================================================================== */

/**
 * The one-time reveal: the host name, the token in the monospace stack, the
 * warning that it cannot be retrieved again, where to install it and the
 * control that ends it.
 */
export function AgentTokenReveal({ reveal, onDismiss }: AgentTokenRevealProps): ReactElement {
  return (
    <section style={REVEAL_STYLE} aria-label={REVEAL_REGION_LABEL}>
      <h3 style={REVEAL_HEADING_STYLE}>
        {REVEAL_HEADING_PREFIX} {reveal.hostName}
      </h3>
      <code style={REVEAL_TOKEN_STYLE}>{reveal.token}</code>
      <p style={REVEAL_WARNING_STYLE}>{REVEAL_WARNING}</p>
      <p style={INSTALL_HINT_STYLE}>
        Install it on the host at <code style={INLINE_CODE_STYLE}>{TOKEN_PATH}</code> (mode{' '}
        <code style={INLINE_CODE_STYLE}>{TOKEN_MODE}</code>){' '}
        {INSTALL_SENTENCE_TAIL[reveal.source]}
      </p>
      <div style={REVEAL_ACTIONS_STYLE}>
        <Button variant="secondary" size="sm" onClick={onDismiss}>
          {DISMISS_LABEL}
        </Button>
      </div>
    </section>
  );
}

/**
 * Default export alongside the named one, matching the settings folder's
 * convention, so either import style resolves to the same component.
 */
export default AgentTokenReveal;
