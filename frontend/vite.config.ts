import react from '@vitejs/plugin-react'
import { defineConfig } from 'vite'

/**
 * A group of npm packages emitted as one vendor chunk.
 *
 * `packages` matches the package name exactly, `prefixes` matches the start of a
 * package name so a whole family (`d3-scale`, `d3-selection`, …) travels together
 * without listing every member.
 */
interface VendorChunk {
  readonly chunk: string
  readonly packages: readonly string[]
  readonly prefixes: readonly string[]
}

/**
 * The heavy dependencies whose release cadence differs from the application's, so each
 * family gets its own cacheable chunk and the app chunk stays small.
 *
 * A package listed here lands in the named chunk when a build imports it, and is simply
 * absent from the output when it does not (`three` only arrives with the 3D graph
 * renderer). `d3-*` sits with the charts chunk because `victory-vendor`, Recharts' d3
 * source, owns the arithmetic while the force-graph packages pull the layout and
 * selection modules built on it — one family, one set of instances. Everything not
 * listed keeps Rollup's default chunking, which is what leaves the per-screen lazy
 * chunks intact.
 */
const VENDOR_CHUNKS: readonly VendorChunk[] = [
  {
    chunk: 'vendor-terminal',
    packages: ['@xterm/xterm', '@xterm/addon-fit'],
    prefixes: ['@xterm/'],
  },
  {
    chunk: 'vendor-react',
    packages: [
      'react',
      'react-dom',
      'react-is',
      'react-router',
      'scheduler',
      'prop-types',
      'loose-envify',
      'object-assign',
      'use-sync-external-store',
      '@remix-run/route-pattern',
      'cookie-es',
      '@tanstack/react-query',
      '@tanstack/query-core',
    ],
    prefixes: ['@tanstack/', '@remix-run/'],
  },
  {
    chunk: 'vendor-charts',
    packages: [
      'recharts',
      'victory-vendor',
      'react-redux',
      'redux',
      'redux-thunk',
      'reselect',
      'immer',
      'es-toolkit',
      'eventemitter3',
      'decimal.js-light',
      'tiny-invariant',
    ],
    prefixes: ['d3-', 'victory-', '@reduxjs/', '@standard-schema/'],
  },
  {
    chunk: 'vendor-graph',
    packages: [
      'react-force-graph-2d',
      'force-graph',
      'three',
      'react-kapsule',
      'kapsule',
      'jerrypick',
      'lodash-es',
      'bezier-js',
      'accessor-fn',
      'canvas-color-tracker',
      'tinycolor2',
      'float-tooltip',
      'dompurify',
      'preact',
      'index-array-by',
      '@tweenjs/tween.js',
    ],
    prefixes: [],
  },
]

/**
 * The npm package a Rollup module id belongs to, or `null` when the id is application
 * source or a virtual module. Matching on the package name rather than on a path keeps
 * the split working when a package is reached through a sub-path
 * (`react-dom/client`, `use-sync-external-store/shim`) or a query suffix.
 */
function packageNameOf(id: string): string | null {
  const [cleanId = id] = id.split('?', 1)
  const marker = '/node_modules/'
  const start = cleanId.lastIndexOf(marker)
  if (start === -1) {
    return null
  }
  const [first, second] = cleanId.slice(start + marker.length).split('/')
  if (first === undefined || first === '') {
    return null
  }
  if (first.startsWith('@')) {
    return second === undefined || second === '' ? null : `${first}/${second}`
  }
  return first
}

/**
 * Assigns third-party modules to the vendor chunks above and leaves everything else to
 * Rollup's default chunking, which keeps per-screen code splitting intact.
 */
function manualChunks(id: string): string | undefined {
  const packageName = packageNameOf(id)
  if (packageName === null) {
    return undefined
  }
  for (const group of VENDOR_CHUNKS) {
    if (
      group.packages.includes(packageName) ||
      group.prefixes.some((prefix) => packageName.startsWith(prefix))
    ) {
      return group.chunk
    }
  }
  return undefined
}

export default defineConfig({
  // The backend serves the built bundle from the site root with an index.html fallback,
  // so the default `base` of '/' is what keeps the client routes resolving; an absolute
  // base would break the deep links the router hands out.
  plugins: [react()],
  server: {
    // Stated so the dashboard URL is not left to a default that could drift.
    port: 5173,
    proxy: {
      // Every backend route — the HTTP API and the four browser WebSocket endpoints
      // (/api/v1/stream, /api/v1/terminals/{session_id},
      // /api/v1/hosts/{id}/containers/{cid}/logs, /api/v1/logs/tail) — lives under /api,
      // so one rule covers both and `ws: true` is what lets the sockets upgrade through
      // the dev server. The target is the port the backend publishes and stays a
      // literal: the single build-time variable this product reads is the API base, it is
      // resolved in src/api/client.ts, and the dev proxy must not introduce a second one.
      '/api': {
        target: 'http://localhost:8000',
        changeOrigin: true,
        ws: true,
      },
    },
  },
  build: {
    // @xterm/xterm 6.0.0 ships ESM whose DECRQM/DECRPM mode-report path
    // (InputHandler.requestMode) breaks when a bundler re-minifies it for a target at or
    // below es2020: esbuild lowers the logical-assignment patterns (`||=`) the parser
    // needs, rendering freezes and keystrokes still reach the PTY. Holding the target at
    // es2021 stops that lowering, and `esbuild.minifySyntax` below stops the rewrite as
    // well. Both are required — neither alone is sufficient, and minifyIdentifiers does
    // not fix it. A "modernise the target" change must keep both or the terminal breaks.
    target: 'es2021',
    // backend/Dockerfile copies this directory into the image at /app/static.
    outDir: 'dist',
    // A stale chunk surviving a rebuild would be served as a live asset.
    emptyOutDir: true,
    // The bundle is served over plain HTTP on a trusted network; a source map would
    // publish the application source into the served tree.
    sourcemap: false,
    rollupOptions: {
      output: {
        manualChunks,
      },
    },
  },
  // Pairs with build.target above: syntax minification is what rewrites `||=` inside
  // @xterm/xterm 6.0.0, so it stays off while identifier mangling remains on.
  esbuild: {
    minifySyntax: false,
  },
})
