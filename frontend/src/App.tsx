/**
 * App.tsx — the dashboard's composition root (plan 0.7.1, 0.8.1, 0.11.1).
 *
 * It owns the three things every screen relies on and no screen owns itself:
 *
 * - **One server-state cache for the app's lifetime.** `AppShell` renders the
 *   host scope selector, which reads the fleet list, and every screen calls a
 *   TanStack Query hook; all of them throw `No QueryClient set` without a
 *   client above them. The client is created once at module scope rather than
 *   per render, so a re-render of this component cannot empty the cache.
 * - **One router.** `BrowserRouter` supplies the history the route table
 *   navigates; the backend serves `index.html` for every path, so a deep link
 *   resolves here instead of at the server.
 * - **One error boundary.** A render failure inside the routed tree is caught
 *   at the top rather than leaving a blank document: the boundary names the
 *   failure through `StateMessage` and offers the retry its `onRetry` slot
 *   renders, which clears the failure and remounts the tree.
 *
 * The session bootstrap is asked for once on mount. `bootstrapAuth()` memoises
 * its in-flight promise, so this call and the ones `RequireAuth` and `useAuth`
 * make together still send exactly one `POST /api/v1/auth/refresh` per page
 * load, including under `StrictMode`'s double-invoked effect.
 *
 * Every visual value below is a `theme.ts` token (plan 0.6.5).
 */
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { Component, Fragment, useEffect } from 'react';
import type { CSSProperties, ErrorInfo, ReactElement, ReactNode } from 'react';
import { BrowserRouter } from 'react-router';

import { StateMessage } from './components/ui/StateMessage';
import { bootstrapAuth } from './hooks/useAuth';
import { AppRoutes } from './router';
import { colors, fonts, space } from './theme';

/* ============================================================================
 * The query cache
 * ========================================================================== */

/**
 * The dashboard's single query cache.
 *
 * Only the retry policy is set here: one retry smooths a single dropped request
 * without leaving a genuinely unavailable surface spinning through three
 * attempts. Poll cadences, staleness and `keepPreviousData` belong to the hooks
 * in `api/queries.ts`, which each know the delivery table's cadence for their
 * own surface, so this client does not second-guess them.
 */
const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      retry: 1,
    },
  },
});

/* ============================================================================
 * Wording and styles for the error boundary
 * ========================================================================== */

/** What the boundary says when the routed tree fails to render. */
const RENDER_FAILED_MESSAGE = 'This screen could not be rendered.';

/**
 * The boundary's own frame: the shell is not mounted above it, so it paints the
 * page background and spacing itself. Every value is a `theme.ts` token.
 */
const FALLBACK_STYLE: CSSProperties = {
  minHeight: '100%',
  padding: space[5],
  backgroundColor: colors.bg,
  color: colors.text,
  fontFamily: fonts.body,
};

/* ============================================================================
 * Error boundary
 * ========================================================================== */

/** Props of {@link AppErrorBoundary}: the tree it guards. */
export interface AppErrorBoundaryProps {
  children: ReactNode;
}

/** What the boundary records: whether it failed, and how many times it reset. */
interface AppErrorBoundaryState {
  /** Set by `getDerivedStateFromError` when a descendant throws while rendering. */
  failed: boolean;
  /**
   * Bumped by the reset action. It is the `key` of the guarded tree, so a reset
   * discards the failed subtree instead of re-rendering the same instance that
   * holds the state its failed render left behind.
   */
  generation: number;
}

/**
 * The dashboard's top-level error boundary.
 *
 * React 19 still requires a class component for this: `getDerivedStateFromError`
 * and `componentDidCatch` have no hook equivalent. It is exported so a test can
 * mount it around a failing child and assert the recovery, which no routed
 * screen can exercise deterministically.
 */
export class AppErrorBoundary extends Component<AppErrorBoundaryProps, AppErrorBoundaryState> {
  override state: AppErrorBoundaryState = { failed: false, generation: 0 };

  static getDerivedStateFromError(): Partial<AppErrorBoundaryState> {
    return { failed: true };
  }

  override componentDidCatch(error: Error, info: ErrorInfo): void {
    // The one record of a render failure: nothing else in the dashboard sees it,
    // and the operator on the other side of the fallback needs it in devtools
    // and in the browser console. It carries no payload and no secret — only the
    // error and the component stack React supplies.
    console.error('The dashboard tree failed to render.', error, info.componentStack);
  }

  private readonly handleReset = (): void => {
    this.setState((previous) => ({ failed: false, generation: previous.generation + 1 }));
  };

  override render(): ReactNode {
    if (this.state.failed) {
      return (
        <div style={FALLBACK_STYLE}>
          {/* `onRetry` is what renders the recovery action: `StateMessage` draws
              it with the `Button` primitive, secondary variant, so no bare
              `<button>` sits outside a primitive (plan 0.6.5). */}
          <StateMessage kind="error" message={RENDER_FAILED_MESSAGE} onRetry={this.handleReset} />
        </div>
      );
    }
    return <Fragment key={this.state.generation}>{this.props.children}</Fragment>;
  }
}

/* ============================================================================
 * The application
 * ========================================================================== */

/**
 * The dashboard: the error boundary around the query cache, the history router
 * and the route table.
 */
export function App(): ReactElement {
  useEffect(() => {
    // Resolve the session once for the page load. The call is memoised inside
    // `useAuth`, so `RequireAuth`'s and `useAuth`'s own requests join this one
    // rather than sending a second refresh.
    void bootstrapAuth();
  }, []);

  return (
    <AppErrorBoundary>
      <QueryClientProvider client={queryClient}>
        <BrowserRouter>
          <AppRoutes />
        </BrowserRouter>
      </QueryClientProvider>
    </AppErrorBoundary>
  );
}

/**
 * Default export alongside the named one, matching the dashboard's convention,
 * so `main.tsx` and any later consumer resolve the same component either way.
 */
export default App;
