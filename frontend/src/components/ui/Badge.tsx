/**
 * Status badge — the primitive that puts a state on screen (AAP 0.6.2, 0.7.5).
 *
 * Every status surface in the dashboard — a host's liveness, an alert's
 * severity, a discovered service's health, a role in the shell header — draws
 * through this module, because colour is reserved for status and a red badge
 * always means something is wrong (AAP 0.7.5). Three consequences shape the code:
 *
 * - `hostStatusTone` is the only place the `HostStatus` union becomes a tone,
 *   so nothing else in the tree can hand a status a colour of its own. Its
 *   `switch` is exhaustive over the union, which makes a status added by the
 *   backend a compile error until it has been given a tone (AAP 0.14.1).
 * - `hostStatusLabel` is its companion for the word: the only place a
 *   `HostStatus` becomes text an operator reads, so one status reads the same
 *   wherever the dashboard shows it. It is exhaustive over the union too.
 * - The badge is not an action: it renders one non-interactive `<span>` with
 *   its label as its only text, takes no click handler and never takes focus.
 *   The label carries the meaning to assistive technology, so no `aria-label`
 *   repeats it into an attribute.
 *
 * Every value below comes from `theme.ts`; this file writes no colour, length,
 * radius, shadow or font literal of its own (AAP 0.6.5).
 */
import type { CSSProperties, ReactElement } from 'react';

import type { HostStatus } from '../../api/types';
import { colors, fonts, fontSizes, lineHeight, radii, space } from '../../theme';

/**
 * The visual states a badge may claim. One tone per meaning, never one per
 * screen: `up` is healthy, `warning` is degraded but still serving, `critical`
 * is a fault (a firing alert, a failed deployment), `down` is the fill for a
 * host that has gone silent — the same critical colour, because the token set
 * has no separate `down` colour (AAP 0.6.3) — and `neutral` is anything
 * unknown, pending, disabled or administrative.
 */
export type StatusTone = 'up' | 'down' | 'warning' | 'critical' | 'neutral';

/** Props of {@link StatusBadge}. */
export interface StatusBadgeProps {
  /** Status meaning the badge claims; resolves to a background from `theme.ts`. */
  tone: StatusTone;
  /** Visible text — the badge's only text and its accessible name. */
  label: string;
  /** Optional tooltip, e.g. the age of the last report behind a `down` badge. */
  title?: string;
}

/**
 * Layout and type shared by every tone: a filled label that never wraps, sits
 * inline in a table cell or header, and stays a fixed height whatever its text.
 * There is no border: the fill alone carries the state (the border-width token
 * is for form controls).
 */
const BADGE_BASE_STYLE: CSSProperties = {
  display: 'inline-flex',
  alignItems: 'center',
  gap: space[1],
  paddingBlock: space[1],
  paddingInline: space[2],
  borderRadius: radii.sm,
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.tight,
  textTransform: 'uppercase',
  whiteSpace: 'nowrap',
};

/** The same capsule on a given status fill, so each tone is one object. */
function filledSurface(backgroundColor: string): CSSProperties {
  return { ...BADGE_BASE_STYLE, backgroundColor };
}

/*
 * A11Y: the label `colors.text` (#e2e8f0) at `fontSizes.xs` (12px) on
 * the `success` (#15803d) and `warning` (#b45309) fills measures 4.07:1, below
 * the 4.5:1 WCAG AA minimum for normal-size text; `critical` measures 5.25:1
 * and `neutral` 6.15:1 and pass. The token values are the design source (AAP
 * 0.6.3) and live in `styles/tokens.css` / `theme.ts`, so they are rendered
 * exactly as specified rather than darkened here. To clear AA either the two
 * fills or the badge's text colour needs a designer decision in the token file.
 */
const TONE_STYLES: Record<StatusTone, CSSProperties> = {
  up: filledSurface(colors.success),
  down: filledSurface(colors.critical),
  warning: filledSurface(colors.warning),
  critical: filledSurface(colors.critical),
  neutral: filledSurface(colors.neutral),
};

/**
 * The tone a host's lifecycle or liveness state is drawn in (AAP 0.7.2, 0.7.5).
 *
 * `degraded` is a warning — a host past 1.5 report intervals but not yet down;
 * `down` and `auth_failed` are both critical, the first because the host has
 * stopped reporting and the second because its agent can no longer authenticate;
 * `pending` and `disabled` are neutral, because neither is a fault in the host.
 *
 * The mapping lives here and nowhere else so every screen shows a given status
 * in the same colour. A value outside the union can only arrive at runtime,
 * from a backend newer than this bundle: for the compiler it narrows to
 * `never`, and at runtime it finds no entry in `TONE_STYLES`, so the badge is
 * drawn without a status colour instead of borrowing one.
 */
export function hostStatusTone(status: HostStatus): StatusTone {
  switch (status) {
    case 'up':
      return 'up';
    case 'degraded':
      return 'warning';
    case 'down':
    case 'auth_failed':
      return 'critical';
    case 'pending':
    case 'disabled':
      return 'neutral';
    default: {
      // `status` is `never` here, so a `HostStatus` member with no case above
      // fails the build instead of falling through to a wrong colour. Returning
      // the value keeps an unrecognised runtime status out of `TONE_STYLES`,
      // which leaves it uncoloured rather than wearing a state it has not earned.
      const exhaustiveCheck: never = status;
      return exhaustiveCheck;
    }
  }
}

/**
 * The word a host's lifecycle or liveness state is shown as (AAP 0.7.2, 0.7.5).
 *
 * This is the one place a `HostStatus` becomes text an operator reads, for the
 * same reason `hostStatusTone` above is the one place it becomes a colour: the
 * API's value is an internal enum, and every screen that puts it on the glass
 * has to spell it the same way for one status to read as one thing wherever the
 * operator meets it. `auth_failed` carries an underscore and is not a phrase
 * anyone writes, so it is spelled as the sentence it stands for; the other five
 * are already the word the dashboard uses and come back unchanged.
 *
 * The badge renders the result through its own `text-transform: uppercase`, so
 * the label is written here in sentence case and the raw token never reaches
 * the screen.
 *
 * The `switch` is exhaustive over the union exactly as `hostStatusTone`'s is, so
 * a status the backend adds fails the build here until it has been given a
 * label. A value outside the union can only arrive at runtime, from a backend
 * newer than this bundle: it is returned as it arrived rather than dressed in a
 * label it has not earned.
 */
export function hostStatusLabel(status: HostStatus): string {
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
      return 'Auth failed';
    case 'disabled':
      return 'disabled';
    default: {
      // `status` is `never` here, so a `HostStatus` member with no case above
      // fails the build instead of reaching the screen as a raw token. Returning
      // the value keeps an unrecognised runtime status as the backend wrote it,
      // which is a true statement about it where a borrowed word would not be.
      const exhaustiveCheck: never = status;
      return exhaustiveCheck;
    }
  }
}

/**
 * A status badge: one non-interactive `<span>` filled in the tone's colour
 * with `label` as its only text and, when supplied, `title` as its tooltip.
 *
 * `data-fv-badge` is a CSS hook only: in forced-colors mode the tone fills are
 * replaced by system colours, so `tokens.css` draws a `currentColor` border on
 * this element to keep the capsule visible (plan 0.6.5).
 */
export function StatusBadge({ tone, label, title }: StatusBadgeProps): ReactElement {
  return (
    <span data-fv-badge="" title={title} style={TONE_STYLES[tone]}>
      {label}
    </span>
  );
}
