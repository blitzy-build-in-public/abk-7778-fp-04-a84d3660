/// <reference types="vite/client" />

/**
 * Build-time environment contract for the dashboard bundle.
 *
 * `VITE_API_BASE_URL` is the only build-time variable the frontend may read
 * (plan 0.4.7 — External Integrations and Secrets), and it is optional: unset
 * means same-origin (`''`). It is compiled into the bundle in clear text, so it
 * must never carry a secret — no token, webhook URL, database or InfluxDB value
 * — and no other `VITE_*` key may be added here.
 *
 * Without this declaration `import.meta.env.VITE_API_BASE_URL` falls back to the
 * `any` index signature that `vite/client` declares on `ImportMetaEnv`.
 *
 * This file must stay a global script: an `import` or `export` statement would
 * turn it into a module and the interface merging below would stop applying.
 */
interface ImportMetaEnv {
  readonly VITE_API_BASE_URL?: string
}

interface ImportMeta {
  readonly env: ImportMetaEnv
}
