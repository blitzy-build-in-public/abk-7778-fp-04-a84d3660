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
import { useAuth } from '../../hooks/useAuth';
import { colors, fonts, fontSizes, lineHeight } from '../../theme';

/** Props of {@link RoleGate}: the gate is told the role it requires, never the role in force. */
export type RoleGateProps = {
  /** Rendered instead of the default reason when the signed-in user may not act. */
  fallback?: ReactNode;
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
 * Renders `children` when the signed-in user holds the required role or better,
 * and otherwise names the role that is needed.
 */
export function RoleGate({ required, role, fallback, children }: RoleGateProps): ReactNode {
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
  return (
    <span role="status" style={REASON_STYLE}>
      {`Requires the ${requiredRole} role`}
    </span>
  );
}

/**
 * Default export alongside the named one: both call styles resolve to the same
 * component, matching the rest of the dashboard's modules.
 */
export default RoleGate;
