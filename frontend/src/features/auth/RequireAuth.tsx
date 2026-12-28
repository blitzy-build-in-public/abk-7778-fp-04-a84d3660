/**
 * RequireAuth — the route guard every non-public route sits behind (plan 0.7.1,
 * 0.7.3, 0.7.5).
 *
 * `router.tsx` mounts this as the layout route around the signed-in screens, and
 * `App.tsx` may wrap it instead, so it renders `children ?? <Outlet/>` and never
 * both. Its one invariant, in the order the session resolves:
 *
 * - `unknown`: the session has not been read yet, so the guard shows the
 *   loading surface. It never renders the login form here, because an
 *   authenticated reload of a deep link must not flash a sign-in screen
 *   (plan 0.7.5).
 * - `anonymous`: send the visitor to `/login` with the address they asked for
 *   in `next`, `replace` so Back does not bounce between guard and form.
 * - `authenticated`: render the route's content.
 *
 * The session itself, its refresh schedule and every token belong to
 * `useAuth`, and per-route roles belong to `RoleGate`; nothing of either lives
 * here.
 */
import { useEffect, useRef } from 'react';
import type { ReactNode } from 'react';
import { Navigate, Outlet, useLocation } from 'react-router';

import { StateMessage } from '../../components/ui/StateMessage';
import { bootstrapAuth, useAuth } from '../../hooks/useAuth';

/** Props of {@link RequireAuth}: children for a wrapper mount, none for a layout route. */
export interface RequireAuthProps {
  /** Route content when the guard wraps it; omitted when the guard renders `<Outlet/>`. */
  children?: ReactNode;
}

/** Shown while the session is unresolved. The guard says what it is doing, not a form. */
const CHECKING_SESSION_MESSAGE = 'Checking your session…';

/** The sign-in route, and the one path the guard will not redirect to itself. */
const LOGIN_PATH = '/login';

/**
 * The guard: one of the loading surface, a redirect to sign-in, or the route's
 * own content, chosen from the session's status alone.
 */
export function RequireAuth({ children }: RequireAuthProps): ReactNode {
  const { status } = useAuth();
  const location = useLocation();
  const bootstrapRequested = useRef(false);

  // `useAuth` asks for the session once and `App.tsx` asks again; `bootstrapAuth`
  // shares one in-flight promise, so those callers together still send a single
  // `POST /auth/refresh`. This ref is what makes a remount — a route change, or
  // the effect StrictMode runs twice — ask no second time, and the dependency is
  // `status` alone so navigating never re-mints a session.
  useEffect(() => {
    if (status !== 'unknown' || bootstrapRequested.current) {
      return;
    }
    bootstrapRequested.current = true;
    void bootstrapAuth();
  }, [status]);

  switch (status) {
    case 'unknown':
      return <StateMessage kind="loading" message={CHECKING_SESSION_MESSAGE} />;
    case 'anonymous': {
      // A `/login` route that somehow sat behind this guard renders instead of
      // redirecting to itself, so a mistaken route table cannot loop.
      if (location.pathname === LOGIN_PATH) {
        return children ?? <Outlet />;
      }
      const next = encodeURIComponent(`${location.pathname}${location.search}`);
      return <Navigate to={`${LOGIN_PATH}?next=${next}`} replace />;
    }
    case 'authenticated':
      // `children ?? <Outlet/>`, never both: a wrapper mount renders its own
      // content, a layout mount renders the matched child route.
      return children ?? <Outlet />;
    default: {
      // `status` narrows to `never`, so an `AuthStatus` member added without a
      // case above fails the build here (plan 0.14.1). Unreachable at runtime:
      // an impossible status goes to the error boundary rather than being
      // guessed at as a sign-in or a signed-in screen (plan 0.7.5).
      const exhaustive: never = status;
      throw new Error(`RequireAuth: unhandled auth status ${String(exhaustive)}`);
    }
  }
}

export default RequireAuth;
