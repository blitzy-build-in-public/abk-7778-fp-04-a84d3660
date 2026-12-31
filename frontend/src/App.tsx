/**
 * App.tsx — the dashboard's composition root (plan 0.7.1, 0.8.1, 0.11.1).
 *
 * It owns what every screen relies on and no screen owns itself:
 *
 * - **One server-state cache for the app's lifetime.** `AppShell` renders the
 *   host scope selector, which reads the fleet list, and every screen calls a
 *   TanStack Query hook; all of them throw `No QueryClient set` without a client
 *   above them. The client is created once at module scope rather than per
 *   render, so a re-render of this component cannot discard the cache.
 * - **One history router around the route table in `router.tsx`.** The table is
 *   a `<Routes>` element rather than a data router, so it is mounted inside
 *   `BrowserRouter`; the backend serves `index.html` for every path it does not
 *   own, which is what lets a deep link resolve here instead of at the server.
 * - **One error boundary above the router.** A render failure inside any routed
 *   screen is named through `StateMessage` instead of leaving a blank document.
 * - **One session bootstrap and one push connection.** `bootstrapAuth()` is
 *   asked for once on mount, and `useStream()` is mounted once inside the
 *   provider, so the single dashboard socket follows the session for its whole
 *   life and hands the cache it invalidates on push (plan 0.4.5).
 *
 * `AppShell` is the route table's layout element (`router.tsx`), not a wrapper
 * here: it renders `NavLink`s and reads the current location to decide the
 * active item and the host scope, so it must sit inside the router rather than
 * above it.
 *
 * `React.StrictMode` belongs in `main.tsx`, which mounts this component.
 */
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { Component, Fragment, useEffect } from 'react';
import type { ReactElement, ReactNode } from 'react';
import { BrowserRouter } from 'react-router';

import { ApiRequestError } from './api/client';
import { StateMessage } from './components/ui/StateMessage';
import { bootstrapAuth } from './hooks/useAuth';
import { useStream } from './hooks/useStream';
import { AppRoutes } from './router';

/* ============================================================================
 * The query cache
 * ========================================================================== */

/**
 * How long a cached read counts as fresh on this client. It is deliberately
 * short: poll cadences, staleness and `keepPreviousData` belong to the hooks in
 * `api/queries.ts` (plan 0.4.5), so this value only stops a remount within the
 * same moment from firing a duplicate request.
 */
const QUERY_STALENESS_MS = 5_000;

/** Attempts after the first one that a failure a repeat could plausibly fix gets. */
const MAX_QUERY_RETRIES = 1;

/** Bounds of the client-error status range, which retrying cannot change. */
const CLIENT_ERROR_MIN = 400;
const CLIENT_ERROR_MAX = 499;

/**
 * The retry policy for reads.
 *
 * A 4xx is the request's own fault — a validation error, an absent session, a
 * missing row — and repeating it only delays the error the screen must show, so
 * it is never retried. Everything else (a network failure with status `0`, a
 * `5xx`, a throttle whose `Retry-After` the screen renders) gets exactly one
 * more attempt: enough to smooth a single dropped request, not enough to leave
 * an unavailable surface spinning through the library's default three.
 */
function shouldRetryQuery(failureCount: number, error: unknown): boolean {
  if (
    error instanceof ApiRequestError &&
    error.status >= CLIENT_ERROR_MIN &&
    error.status <= CLIENT_ERROR_MAX
  ) {
    return false;
  }
  return failureCount < MAX_QUERY_RETRIES;
}

/**
 * The dashboard's single query cache, created at module scope so a re-render of
 * `App` cannot replace it and drop every cached read.
 *
 * No global error handler is installed: an error surfaces in the screen that
 * queried, which is what makes every failure a distinct visible state (plan
 * 0.7.5). `gcTime` stays at the library default; the test harness overrides it
 * per render so no cache outlives its test.
 */
const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      // A tab that regains focus must not refetch every screen's reads; the
      // polls in `api/queries.ts` are the only cadence a screen has.
      refetchOnWindowFocus: false,
      // A browser that lost the network reconciles when it returns. This is
      // recovery, not polling.
      refetchOnReconnect: true,
      staleTime: QUERY_STALENESS_MS,
      retry: shouldRetryQuery,
    },
  },
});

/* ============================================================================
 * Error boundary
 * ========================================================================== */

/** What the fallback tells the operator when the routed tree cannot render. */
const RENDER_FAILED_MESSAGE = 'This screen could not be rendered.';

/** Props of {@link AppErrorBoundary}: the tree it guards. */
export interface AppErrorBoundaryProps {
  children: ReactNode;
}

/** What the boundary holds: the error that broke the tree, and its reset count. */
interface AppErrorBoundaryState {
  /** The error `getDerivedStateFromError` caught, or `null` while the tree renders. */
  error: Error | null;
  /**
   * Bumped by the retry action and used as the guarded tree's `key`, so a reset
   * mounts fresh instances instead of reusing the ones whose failed render left
   * their state behind.
   */
  generation: number;
}

/**
 * The dashboard's top-level error boundary.
 *
 * React 19 still has no hook equivalent for `getDerivedStateFromError`, so the
 * boundary is a class. The caught error is kept in state and rendered through
 * `StateMessage`; the boundary writes nothing to the console — the operator
 * reads the failure in the fallback, and React reports a caught error itself —
 * which is why there is no `componentDidCatch` hook here to log from.
 *
 * Exported so a test can mount it around a child that throws, which no routed
 * screen can exercise deterministically.
 */
export class AppErrorBoundary extends Component<AppErrorBoundaryProps, AppErrorBoundaryState> {
  override state: AppErrorBoundaryState = { error: null, generation: 0 };

  static getDerivedStateFromError(error: Error): Partial<AppErrorBoundaryState> {
    return { error };
  }

  /**
   * Clear the failure and remount the guarded tree. This does not reload the
   * page: the access token lives only in module scope, so a reload would drop a
   * live session and spend a refresh round trip to show the same screen.
   */
  private readonly handleRetry = (): void => {
    this.setState((previous) => ({ error: null, generation: previous.generation + 1 }));
  };

  override render(): ReactNode {
    if (this.state.error !== null) {
      return (
        <StateMessage kind="error" message={RENDER_FAILED_MESSAGE} onRetry={this.handleRetry} />
      );
    }
    return <Fragment key={this.state.generation}>{this.props.children}</Fragment>;
  }
}

/* ============================================================================
 * The application
 * ========================================================================== */

/**
 * Everything that needs the query cache: the shared push connection and the
 * routed screens.
 *
 * `useStream()` is mounted once here — inside `QueryClientProvider`, because the
 * hook reads the client from context to attach it — and above the route table,
 * so one dashboard socket exists for the session's lifetime and every screen
 * that calls `useStream()` shares it (plan 0.4.5). This component never opens,
 * closes or re-tickets a socket, and no token reaches the hook.
 */
function AppContent(): ReactElement {
  useStream();
  return (
    <BrowserRouter>
      <AppRoutes />
    </BrowserRouter>
  );
}

/**
 * The dashboard: the error boundary around the query cache, the push connection
 * and the routed screens.
 */
export function App(): ReactElement {
  // Ask for the session once on mount. This effect is the only bootstrap
  // trigger at the app root, and the routed tree follows the session through
  // `RequireAuth`'s own `useAuth` subscription, so subscribing here would only
  // re-render the boundary and the provider on every session write — a timed
  // token refresh included. `bootstrapAuth()` memoises its in-flight promise,
  // so this call and the ones `RequireAuth` and `useAuth` make send exactly one
  // `POST /api/v1/auth/refresh` per page load — including under StrictMode's
  // double-invoked effect.
  useEffect(() => {
    void bootstrapAuth();
  }, []);

  return (
    <AppErrorBoundary>
      <QueryClientProvider client={queryClient}>
        <AppContent />
      </QueryClientProvider>
    </AppErrorBoundary>
  );
}

/**
 * Default export alongside the named one, matching the dashboard's convention,
 * so `main.tsx` and any later consumer resolve the same component either way.
 */
export default App;
