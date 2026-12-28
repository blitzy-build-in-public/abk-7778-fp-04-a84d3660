/**
 * State message — the primitive that names an empty, loading or failed surface
 * (plan 0.6.2, 0.6.4, 0.7.5, 0.14.1).
 *
 * Three plan rules are kept true here rather than in each screen: a chart never
 * renders a blank plot where a host stopped reporting (0.6.4); a window with no
 * data says so instead of drawing an empty axis, and a container surface says
 * `runtime unavailable` when the agent cannot reach the daemon (0.7.5); and an
 * unreachable host, daemon, store or stream each produce a distinct, visible
 * state rather than a silent empty region (0.14.1).
 *
 * The contract the calling screens rely on:
 *
 * - `kind` chooses the role: `alert` for `error`, `status` for `empty` and
 *   `loading`, and `aria-busy` only while loading. The role supplies its own
 *   politeness, so no second live region is declared.
 * - `message` carries a default per kind, so a caller may omit it and still
 *   render a sentence instead of an empty box.
 * - `onRetry` adds the retry action, rendered as the `Button` primitive rather
 *   than a bare button element (plan 0.6.5). Without it the surface is text only.
 * - `children` sits beneath the message for a caller explaining the state in
 *   its own words — the age of a host's last report, say. Its typography
 *   belongs to the caller.
 *
 * `colors.critical` is the error accent and is reserved for it, so a red mark
 * keeps meaning something is wrong (plan 0.7.5). The error sentence itself is
 * painted with `colors.criticalText`: `critical` measures 2.76:1 on the dark
 * surfaces and is below the 4.5:1 AA minimum for text, which `theme.ts`
 * documents and `Field` follows for its validation messages.
 *
 * Every value below comes from `theme.ts` and this file writes no colour,
 * length, radius, shadow or font literal of its own (plan 0.6.5). The marker is
 * static: the design layer defines no animation, and plan 0.6.3 confines motion
 * to hover and state transitions.
 */
import type { CSSProperties, ReactElement, ReactNode } from 'react';

import { colors, fonts, fontSizes, lineHeight, radii, shadows, space } from '../../theme';
import { Button } from './Button';

/** The three states a surface without its usual content can be in. */
export type StateMessageKind = 'empty' | 'error' | 'loading';

/** Props of {@link StateMessage}. */
export interface StateMessageProps {
  /** Which state the surface is in; selects the role, the default message and the accent. */
  kind: StateMessageKind;
  /** Sentence explaining the state. Defaults per kind, so a caller may omit it. */
  message?: string;
  /** Adds the retry action; the caller's handler runs on activation. */
  onRetry?: () => void;
  /** Further explanation beneath the message, e.g. the age of the last report. */
  children?: ReactNode;
}

/**
 * Fallback sentence per kind, so an omitted `message` still explains the
 * surface. Wording rather than design: the tokens below own every visual value.
 */
const DEFAULT_MESSAGES: Record<StateMessageKind, string> = {
  empty: 'No data in this window.',
  error: 'Something went wrong.',
  loading: 'Loading…',
};

/** `error` is an alert; `empty` and `loading` are ordinary status announcements. */
const ROLE_BY_KIND: Record<StateMessageKind, 'alert' | 'status'> = {
  empty: 'status',
  error: 'alert',
  loading: 'status',
};

/**
 * Sentence colour per kind: muted secondary text for `empty` and `loading`,
 * the readable critical tone for `error`, the same pairing `Field` gives a
 * validation message.
 */
const MESSAGE_COLORS: Record<StateMessageKind, string> = {
  empty: colors.textMuted,
  error: colors.criticalText,
  loading: colors.textMuted,
};

/**
 * Marker accent per kind. `colors.critical` is the error accent and nothing
 * else's, so a red mark always means something is wrong (plan 0.7.5).
 */
const ACCENT_COLORS: Record<StateMessageKind, string> = {
  empty: colors.textMuted,
  error: colors.critical,
  loading: colors.textMuted,
};

/**
 * The message surface. It paints `colors.surface` over whatever it sits in —
 * the page's `bg`, or a `Card` of the same fill, which it lifts off with a
 * `shadows` token — because the design layer exports no border-width token for
 * a surface edge (plan 0.6.3, and the border-width token is spent on form
 * controls in `Field`).
 */
const ROOT_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  alignItems: 'center',
  justifyContent: 'center',
  gap: space[3],
  paddingBlock: space[5],
  paddingInline: space[4],
  backgroundColor: colors.surface,
  color: colors.text,
  borderRadius: radii.md,
  boxShadow: shadows[1],
  textAlign: 'center',
  minWidth: 0,
};

/**
 * Static marker: the largest radius token rounds the square box into a circle,
 * the same construction `Button`'s busy marker uses, so the two read as one
 * indicator. No keyframes exist in the design layer, so nothing animates here.
 */
const MARKER_STYLE: CSSProperties = {
  display: 'inline-block',
  inlineSize: space[2],
  blockSize: space[2],
  flex: 'none',
  borderRadius: radii.lg,
};

const MESSAGE_STYLE: CSSProperties = {
  margin: 0,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  maxWidth: '100%',
  overflowWrap: 'break-word',
};

/** Layout only: the caller's explanation keeps the caller's typography. */
const DETAIL_STYLE: CSSProperties = {
  minWidth: 0,
  maxWidth: '100%',
};

/** Label of the retry action. Wording, not a design value. */
const RETRY_LABEL = 'Retry';

/**
 * `false`, `null`, `''` and `undefined` are conditional-render results rather
 * than content; treating them as absent keeps an empty detail wrapper from
 * rendering.
 */
function isPresent(node: ReactNode): boolean {
  return node !== null && node !== undefined && node !== '' && typeof node !== 'boolean';
}

/**
 * Names an empty, loading or failed surface: the marker in the state's accent,
 * the message, an optional caller explanation and an optional retry action.
 */
export function StateMessage({
  kind,
  message,
  onRetry,
  children,
}: StateMessageProps): ReactElement {
  const text = message !== undefined && message !== '' ? message : DEFAULT_MESSAGES[kind];
  const loading = kind === 'loading';
  const markerStyle: CSSProperties = { ...MARKER_STYLE, backgroundColor: ACCENT_COLORS[kind] };
  const messageStyle: CSSProperties = { ...MESSAGE_STYLE, color: MESSAGE_COLORS[kind] };

  return (
    <div role={ROLE_BY_KIND[kind]} aria-busy={loading ? true : undefined} style={ROOT_STYLE}>
      <span aria-hidden="true" style={markerStyle} />
      <p style={messageStyle}>{text}</p>
      {isPresent(children) ? <div style={DETAIL_STYLE}>{children}</div> : null}
      {onRetry === undefined ? null : (
        <Button variant="secondary" size="sm" onClick={onRetry}>
          {RETRY_LABEL}
        </Button>
      )}
    </div>
  );
}

/**
 * Default export alongside the named one: the folder's primitives are named
 * exports, and a default import resolves to the same component.
 */
export default StateMessage;
