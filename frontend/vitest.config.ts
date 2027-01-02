import react from '@vitejs/plugin-react'
import { defineConfig } from 'vitest/config'

/**
 * Vitest configuration for the dashboard's component and unit tests, run by
 * `npm test` (`vitest run`) and `npm run test:coverage` (`vitest run --coverage`).
 *
 * Kept standalone rather than merged over vite.config.ts: a test run must not
 * inherit the dev proxy (a test reaching a backend would need the stack up, and
 * the frontend job runs with no backend at all), the `es2021` build target, the
 * sourcemap setting or the vendor chunk split. The production build keeps its
 * settings in vite.config.ts, which nothing here touches.
 *
 * Three rules the tests rely on, and the options below that make them hold:
 *
 * - No network. A test stubs `globalThis.fetch` with `vi.stubGlobal` and replaces
 *   `globalThis.WebSocket` with a fake it drives itself, so nothing the app can
 *   call leaves the worker.
 * - No wall clock. Report age, chart buckets and reconnect backoff are asserted
 *   by advancing `vi.useFakeTimers()` / `vi.setSystemTime()`, never the clock of
 *   the machine running the suite.
 * - No shared state. A stubbed global or a spy from one test must not reach the
 *   next, and each rendered tree gets its own `QueryClient` from
 *   `src/test/render.tsx`, so the query cache never crosses a test boundary.
 *   Both together are what make the suite order-independent.
 */
export default defineConfig({
  // The JSX transform for .tsx tests. Fast refresh is inert under the test
  // runner and costs nothing.
  plugins: [react()],
  test: {
    // xterm.js, Recharts' ResponsiveContainer and react-force-graph-2d's canvas
    // all need a DOM. jsdom is the pinned environment; the DOM APIs it lacks are
    // installed in the setup file below.
    environment: 'jsdom',
    // Runs once per worker before any test module: jest-dom's matchers, and the
    // cleanup() that unmounts every rendered React tree.
    setupFiles: ['./src/test/setup.ts'],
    // Tests import describe/it/expect/vi from 'vitest'; tsconfig declares only
    // the node and vite/client types, so no test global is ambient.
    globals: false,
    include: ['src/**/*.test.tsx', 'src/**/*.test.ts'],
    // Components import styles/tokens.css transitively; without CSS processing
    // those imports throw instead of being answered.
    css: true,
    clearMocks: true,
    restoreMocks: true,
    // restoreMocks undoes vi.spyOn registrations only. A global replaced with
    // vi.stubGlobal is restored by vi.unstubAllGlobals alone, which Vitest calls
    // between tests only when this is set: without it, a test that stubs fetch
    // hands the stub to whatever runs next and the order tests run in decides
    // the result.
    unstubGlobals: true,
    // Component tests advance fake timers across a poll interval or a reconnect
    // backoff; the 5s default would time them out before the assertion, so the
    // bound is generous rather than the waits shortened.
    testTimeout: 10000,
    environmentOptions: {
      jsdom: {
        // react-router and same-origin checks need a real origin; jsdom's own
        // default leaves the document at http://localhost:3000.
        url: 'http://localhost/',
      },
    },
    coverage: {
      provider: 'v8',
      reporter: ['text', 'lcov'],
      reportsDirectory: 'coverage',
      include: ['src/**/*.{ts,tsx}'],
      exclude: [
        'src/**/*.test.{ts,tsx}',
        'src/test/**',
        'src/vite-env.d.ts',
        // The bootstrap that only mounts App; there is nothing in it to exercise.
        'src/main.tsx',
      ],
      // Deliberately no percentage gate: the frontend reports coverage to be
      // read, never to fail a run, because a percentage over presentational
      // markup measures nothing worth failing a build for. The suite's own gate
      // is that every screen which performs an action has a test.
    },
  },
})
