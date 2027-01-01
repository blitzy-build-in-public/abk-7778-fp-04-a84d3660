import react from '@vitejs/plugin-react'
import { defineConfig } from 'vite'
import type { Plugin } from 'vite'

/**
 * A group of npm packages emitted as one vendor chunk.
 *
 * `packages` matches the package name exactly, `prefixes` matches the start of a
 * package name so a whole family (`@tanstack/react-query`, `@tanstack/query-core`, …)
 * travels together without listing every member.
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
 * renderer). The three d3 rows are split so neither family drags the other's library in:
 *
 * - `vendor-charts` holds Recharts with `victory-vendor`, the d3 source Recharts draws
 *   its scales and shapes from (`victory-vendor/d3-scale`, `victory-vendor/d3-shape`),
 *   plus the two d3 packages only a chart reaches, `d3-shape` and `d3-path`.
 * - `vendor-d3` holds the d3 arithmetic both families import — the scales, arrays,
 *   interpolators, colour maths and time formatting that `victory-vendor` and
 *   `force-graph` each request — so there is one set of instances without one library's
 *   chunk carrying the other's: the topology route loads the force-graph d3 set with no
 *   Recharts code behind it.
 * - `vendor-graph` holds `force-graph`'s own d3 packages: the force layout and its
 *   quadtree/octree trees, selection, drag, zoom, dispatch, transition and the
 *   chromatic scale, none of which a chart imports.
 *
 * Everything not listed keeps Rollup's default chunking, which is what leaves the
 * per-screen lazy chunks intact.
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
      'd3-shape',
      'd3-path',
    ],
    prefixes: ['victory-', '@reduxjs/', '@standard-schema/'],
  },
  {
    chunk: 'vendor-d3',
    packages: [
      'd3-array',
      'd3-color',
      'd3-ease',
      'd3-format',
      'd3-interpolate',
      'd3-scale',
      'd3-time',
      'd3-time-format',
      'd3-timer',
    ],
    prefixes: [],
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
      'd3-force-3d',
      'd3-quadtree',
      'd3-octree',
      'd3-binarytree',
      'd3-selection',
      'd3-drag',
      'd3-zoom',
      'd3-transition',
      'd3-dispatch',
      'd3-scale-chromatic',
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

/**
 * Removes HTML comments from a document and leaves every other line and tag as it was.
 *
 * A comment that fills its own lines — leading indentation, the comment, trailing
 * horizontal space and the newline after it — is removed with its lines, so no blank line
 * is left where it stood; a comment sharing a line with markup loses only its own tokens
 * and keeps the markup around it. Only `<!-- … -->` matches as a comment: `<!doctype html>`
 * also opens with `<!` and must survive untouched.
 */
export function stripHtmlComments(html: string): string {
  return html.replace(/^[ \t]*<!--[\s\S]*?-->[ \t]*\r?\n|<!--[\s\S]*?-->/gm, '')
}

/**
 * A build-only Vite plugin that strips HTML comments from the emitted index document.
 *
 * Vite copies index.html into the bundle with its comments intact, and the backend serves
 * that document at the site root and on every SPA deep link, so a comment written to
 * explain the shell to a developer in this repository becomes a comment every browser
 * response carries. The rationale in index.html stays in the source where it documents the
 * shell; this transform removes it from the built document, and because it strips comments
 * rather than deleting today's block it also catches any comment a later edit adds. The
 * shipped bundle carries no internal path or plan id.
 *
 * `apply: 'build'` leaves the dev server serving the source document untouched, and
 * `order: 'post'` runs after Vite's own HTML handling has resolved the hashed script and
 * modulepreload tags.
 */
export function stripHtmlCommentsPlugin(): Plugin {
  return {
    name: 'fleetview:strip-html-comments',
    apply: 'build',
    transformIndexHtml: {
      order: 'post',
      handler: (html) => stripHtmlComments(html),
    },
  }
}

export default defineConfig({
  // The backend serves the built bundle from the site root with an index.html fallback,
  // so the default `base` of '/' is what keeps the client routes resolving; an absolute
  // base would break the deep links the router hands out.
  plugins: [react(), stripHtmlCommentsPlugin()],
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
