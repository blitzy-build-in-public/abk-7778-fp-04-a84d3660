/**
 * RoleGate — the dashboard's single role gate (plan 0.7.1, 0.7.5, 0.14.1).
 *
 * Every action control in the dashboard sits inside this gate, so plan 0.7.5's
 * rule holds: a `viewer` reads why an action is unavailable instead of facing a
 * control that looks dead. The role comparison itself lives in one place —
 * `useAuth().canAct`, which ranks admin ⊇ operator ⊇ viewer (plan 0.3.2) — and
 * no role arrives from a prop: the only role this file receives is the one the
 * caller requires, never the one the user holds.
 *
 * Two shapes of denial, one reason. A gate around a button or a table cell
 * renders the reason as a bare muted line, which is all an inline action has
 * room for. A gate that stands in for a whole panel — the Terminal section, the
 * image-pull card, the Settings screen — passes `title`, and the reason renders
 * inside the design layer's `Card` under that heading, so a denied screen keeps
 * the heading it would have had instead of collapsing to one grey line.
 *
 * Both prop names are honoured on purpose. `router.tsx` gates the admin-only
 * settings route as `<RoleGate role="admin">` while the screens write
 * `<RoleGate required="operator">`; the props union below accepts either, so
 * both call sites compile and behave identically, and `required` — the
 * documented name — wins when both are supplied. The `role` alias stays for
 * that `router.tsx` call site and is not an accidental duplicate to delete.
 *
 * During session bootstrap (`status === 'unknown'`) the gate renders nothing.
 * Announcing a permission denial there would tell an admin they lack a role
 * they hold, the misleading state plan 0.7.5 forbids; the route guard renders
 * the loading state meanwhile and this branch is defence in depth.
 */
import type { CSSProperties, ReactNode } from 'react';

import type { Role } from '../../api/types';
import { Card } from '../../components/ui/Card';
import { useAuth } from '../../hooks/useAuth';
import { colors, fonts, fontSizes, lineHeight } from '../../theme';

/** Props of {@link RoleGate}: the gate is told the role it requires, never the role in force. */
export type RoleGateProps = {
  /** Rendered instead of the default reason when the signed-in user may not act. */
  fallback?: ReactNode;
  /**
   * Heading of the explanatory panel a denial renders instead of the gated
   * surface. A string becomes the `Card`'s own `<h2>`, which names the panel; a
   * heading element — the page's `<h1>`, for instance — is rendered untouched
   * at its own level, as `Card` does for any caller-supplied heading. Omitted,
   * the denial is the bare reason line an inline action gate wants.
   */
  title?: ReactNode;
  /** The gated control or panel; rendered only when the signed-in user may act. */
  children: ReactNode;
} & ({ required: Role; role?: Role } | { role: Role; required?: Role });

/**
 * The permission reason's typography, identical to the hint `Button` renders
 * for its `disabledReason`, so a gated control and a gated screen read the same
 * way. Every value comes from `theme.ts` (plan 0.6.5).
 */
const REASON_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.normal,
  maxWidth: '100%',
};

/**
 * Whether `title` names a panel. `Card` renders no heading for `false`, `null`,
 * `undefined` and `''`, so the gate treats the same values as absent: a falsy
 * title would otherwise wrap the reason in an unheaded panel instead of the
 * bare line its caller asked for.
 */
function hasTitle(title: ReactNode): boolean {
  return title !== null && title !== undefined && title !== '' && typeof title !== 'boolean';
}

/**
 * Renders `children` when the signed-in user holds the required role or better,
 * and otherwise names the role that is needed — in a `Card` headed by `title`
 * when the gate replaces a screen or a panel, and as a bare line when it
 * replaces a single control.
 */
export function RoleGate({
  required,
  role,
  fallback,
  title,
  children,
}: RoleGateProps): ReactNode {
  // Called before any early return: the hook subscribes this component to the
  // session store, so the gate re-renders once the session resolves.
  const { status, canAct } = useAuth();
  const requiredRole: Role | undefined = required ?? role;

  if (status === 'unknown') {
    return null;
  }
  // Reachable only from an untyped caller that passed neither name — the props
  // union makes one of the two compulsory — so it fails closed without naming
  // a role rather than guessing one.
  if (requiredRole === undefined) {
    return null;
  }
  if (canAct(requiredRole)) {
    return children;
  }
  if (fallback !== undefined) {
    return fallback;
  }

  // `role="status"` is the polite live region, so the reason is announced as
  // well as painted; adding `aria-live` on top would declare a second one.
  const reason = (
    <span role="status" style={REASON_STYLE}>
      {`Requires the ${requiredRole} role`}
    </span>
  );

  // A screen or panel gate names what it replaced: the reason sits in the
  // design layer's `Card` headed by the surface's own title, so a denied
  // visitor reads an explanatory panel that keeps the heading rather than one
  // grey line. An inline gate passes no title and keeps the bare line.
  if (hasTitle(title)) {
    return <Card title={title}>{reason}</Card>;
  }

  return reason;
}

/**
 * Default export alongside the named one: both call styles resolve to the same
 * component, matching the rest of the dashboard's modules.
 */
export default RoleGate;
