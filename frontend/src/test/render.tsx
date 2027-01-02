/**
 * The dashboard's single render helper and the only home for its test doubles.
 *
 * Plan 0.14.2 requires component tests to be deterministic and order
 * independent, so every `renderWithProviders` call builds its own query cache
 * and its own router entries instead of sharing module state between tests.
 * Plan 0.5.4 pins no mocking library (no MSW, no jest-mock, no nock), so the
 * `fetch` and `WebSocket` doubles below are hand-written and installed for the
 * duration of one test with `vi.stubGlobal`.
 *
 * What this module deliberately does not do:
 *
 * - It does not import `hooks/useAuth.ts` or `hooks/useStream.ts` to reset
 *   their module-scope singletons: importing them here would pull the
 *   application into every test worker. Each test calls `resetAuthForTests()`
 *   and `resetStreamForTests()` in its own `beforeEach`.
 * - It does not stub the DOM APIs `test/setup.ts` owns (ResizeObserver,
 *   matchMedia, the canvas 2d context, scrollIntoView).
 * - It installs nothing on import, touches no timer and reads no clock: a test
 *   decides what it needs and calls `install()` / `uninstall()` around the code
 *   under test.
 * - It wraps no provider that owns module-scope state: `AppShell`, `App`,
 *   `router`, `ErrorBoundary`, `useAuth` and `useStream` stay out. A screen test
 *   renders the page component inside the provider pair below.
 */

import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { render } from '@testing-library/react'
import type { RenderResult } from '@testing-library/react'
import type { ReactElement } from 'react'
import { MemoryRouter } from 'react-router'
import { vi } from 'vitest'

/* ============================================================================
 * Render helper
 * ========================================================================== */

/**
 * Renders `ui` inside a fresh query cache and a memory router.
 *
 * The returned `queryClient` is what makes a push-driven screen testable: a
 * test asserts that the stream hook invalidated a key
 * (`queryClient.getQueryState(['alerts'])?.isInvalidated`) rather than that it
 * wrote data into the cache.
 *
 * `options.route` seeds `MemoryRouter` with `initialEntries` set to a one
 * element array created for this call, so no route state survives a render.
 *
 * `options.seed` runs once against the fresh cache before `ui` renders, so a
 * case can start from a cache entry an earlier read left behind — the state a
 * screen meets when a mutation invalidated the list and its refetch is still in
 * flight. It is the only way a case gets pre-existing cache data: nothing else
 * writes to the client before the first render.
 */
export function renderWithProviders(
  ui: ReactElement,
  options?: { route?: string; seed?: (queryClient: QueryClient) => void },
): RenderResult & { queryClient: QueryClient } {
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: {
        // Plan requirement: a failing query in a test surfaces as a rejection
        // instead of three silent retries that stretch the test's wall clock.
        retry: false,
        // Plan requirement: no cache outlives its render, so a later test can
        // never read data an earlier one left behind.
        gcTime: 0,
        // Determinism decisions, beyond the plan's own list: a cached query is
        // never fresh enough to skip a refetch on mount, and no window focus or
        // reconnect event can start a refetch in the middle of an assertion.
        staleTime: 0,
        refetchOnWindowFocus: false,
        refetchOnReconnect: false,
      },
      mutations: {
        retry: false,
      },
    },
  })

  options?.seed?.(queryClient)

  const result = render(
    <QueryClientProvider client={queryClient}>
      <MemoryRouter initialEntries={[options?.route ?? '/']}>{ui}</MemoryRouter>
    </QueryClientProvider>,
  )

  return { ...result, queryClient }
}

/* ============================================================================
 * fetch stub
 * ========================================================================== */

/** The HTTP methods the dashboard API uses; any other method is still recorded. */
export type StubMethod = 'GET' | 'POST' | 'PATCH' | 'PUT' | 'DELETE'

/** One `fetch` invocation as the code under test made it. */
export interface FetchCall {
  /**
   * Uppercased method, `'GET'` when the caller set none. `StubMethod` names the
   * methods the API uses while any other method a caller sends is still
   * recorded; `string & {}` keeps that union from being a redundant constituent.
   */
  method: StubMethod | (string & {})
  /** `URL.pathname` of the request: the value handler patterns match against. */
  path: string
  /** The resolved absolute URL, query string included. */
  url: string
  /** Request headers flattened into a plain object. */
  headers: Record<string, string>
  /** Parsed JSON body, the raw string when it is not JSON, or `null` when absent. */
  body: unknown
  /** The request's abort signal, so a test can assert the request was aborted. */
  signal: AbortSignal | null
}

/**
 * What a handler answers. Body fields are ranked: `ndjson` wins over `text`,
 * which wins over `body`. The stub always builds a real `Response`, so
 * `api/client.ts` and its `streamNdjson` reader see production behaviour.
 */
export interface StubResponse {
  /** HTTP status, `200` when omitted. */
  status?: number
  /** JSON-serialised with `Content-Type: application/json` unless overridden. */
  body?: unknown
  /** Sent verbatim with `Content-Type: text/plain; charset=utf-8`. */
  text?: string
  /** One JSON object per line — the body `streamNdjson` reads for image pulls. */
  ndjson?: readonly unknown[]
  /** Extra response headers; they override the default for the body kind. */
  headers?: Record<string, string>
}

/** Answers one request; may be async and may inspect the recorded call. */
export type StubHandler = (call: FetchCall) => StubResponse | Promise<StubResponse>

/**
 * Handlers keyed `"<METHOD> <path pattern>"`, for example
 * `'GET /api/v1/hosts'`, `'GET /api/v1/hosts/:id/metrics'`,
 * `'POST /api/v1/alerts/:id/ack'`, or `'*'` as a catch-all.
 *
 * In a pattern `:name` matches exactly one path segment and `*` matches any
 * tail. The first key, in insertion order, whose method and pattern match the
 * request wins.
 */
export type FetchStubHandlers = Record<string, StubHandler>

/** The stub returned by `createFetchStub`. */
export interface FetchStub {
  /** Pass to `vi.stubGlobal('fetch', stub.fetch)`; `install()` does that for you. */
  readonly fetch: typeof fetch
  /** Every invocation, oldest first, including requests no handler matched. */
  readonly calls: FetchCall[]
  /** The most recent call, or `undefined` before the first one. */
  lastCall(): FetchCall | undefined
  /**
   * Calls filtered by method, and by path pattern when one is given — the same
   * pattern syntax handler keys use, so `callsFor('GET', '/api/v1/hosts/:id')`
   * works.
   */
  callsFor(method: string, pathPattern?: string): FetchCall[]
  /** Replaces the global `fetch` with this stub. */
  install(): void
  /** Restores every global `vi.stubGlobal` replaced, `fetch` and `WebSocket` alike. */
  uninstall(): void
  /** Forgets the recorded calls but keeps the handler map for the next case. */
  reset(): void
}

/** Escapes the regexp metacharacters of a literal pattern segment. */
const escapeRegExp = (literal: string): string => literal.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')

/**
 * Compiles a path pattern into a regexp: `:name` is one path segment, `*`
 * inside a segment is any tail (including none).
 */
const compilePathPattern = (pattern: string): RegExp => {
  const source = pattern
    .split('/')
    .map((segment) => {
      if (segment.startsWith(':') && segment.length > 1) {
        return '[^/]+'
      }
      return escapeRegExp(segment).replace(/\\\*/g, '.*')
    })
    .join('/')

  return new RegExp(`^${source}$`)
}

/** True when `pathname` satisfies a handler path pattern. */
const pathMatches = (pattern: string, pathname: string): boolean => {
  if (pattern === '' || pattern === '*') {
    return true
  }
  return compilePathPattern(pattern).test(pathname)
}

/** `null` method means "any method"; a `'*'` path pattern means "any path". */
const parseHandlerKey = (key: string): { method: string | null; pathPattern: string } => {
  if (key === '*') {
    return { method: null, pathPattern: '*' }
  }

  const spaceIndex = key.indexOf(' ')
  if (spaceIndex === -1) {
    // A bare method key such as `'GET'` accepts that method on any path.
    return { method: key.toUpperCase(), pathPattern: '*' }
  }

  return {
    method: key.slice(0, spaceIndex).toUpperCase(),
    pathPattern: key.slice(spaceIndex + 1).trim(),
  }
}

const handlerMatches = (key: string, method: string, pathname: string): boolean => {
  const parsed = parseHandlerKey(key)
  if (parsed.method !== null && parsed.method !== method) {
    return false
  }
  return pathMatches(parsed.pathPattern, pathname)
}

/* ============================================================================
 * fetch stub — request normalisation and response construction
 * ========================================================================== */

/**
 * The request target of any `fetch` input. Typed on `unknown` so the stub does
 * not depend on which `fetch` declaration (`lib.dom` or `@types/node`) the
 * project resolves.
 */
const requestTarget = (input: unknown): string => {
  if (typeof input === 'string') {
    return input
  }
  if (input instanceof URL) {
    return input.toString()
  }
  if (input !== null && typeof input === 'object' && 'url' in input) {
    const { url } = input as { url?: unknown }
    if (typeof url === 'string') {
      return url
    }
  }
  throw new Error('createFetchStub: unsupported fetch input; expected a URL string, URL or Request')
}

/** The uppercased HTTP method: `init.method` first, then a `Request`, then `GET`. */
const resolveMethod = (input: unknown, init: { readonly method?: string } | undefined): string => {
  if (init?.method !== undefined && init.method !== '') {
    return init.method.toUpperCase()
  }
  if (input !== null && typeof input === 'object' && 'method' in input) {
    const { method } = input as { method?: unknown }
    if (typeof method === 'string' && method !== '') {
      return method.toUpperCase()
    }
  }
  return 'GET'
}

/**
 * `Array.isArray` widens its argument to `any[]`; this narrowing helper keeps
 * every later read typed `unknown`.
 */
const asUnknownArray = (value: unknown): unknown[] | null =>
  Array.isArray(value) ? (value as unknown[]) : null

/**
 * A header member as text. Request headers are strings in practice; a number or
 * boolean is accepted because a caller writing `{ 'X-Retry': 1 }` means the
 * same thing. Anything else has no faithful text form and is left out rather
 * than recorded as `[object Object]`.
 */
const toHeaderText = (value: unknown): string | null => {
  if (typeof value === 'string') {
    return value
  }
  if (typeof value === 'number' || typeof value === 'boolean' || typeof value === 'bigint') {
    return String(value)
  }
  return null
}

/**
 * Flattens the three `HeadersInit` forms a caller may pass — `Headers`, an
 * array of `[name, value]` pairs, or a plain record — into one plain object.
 */
const recordHeaders = (source: unknown): Record<string, string> => {
  const recorded: Record<string, string> = {}

  if (source === undefined || source === null) {
    return recorded
  }

  if (typeof Headers !== 'undefined' && source instanceof Headers) {
    source.forEach((value, key) => {
      recorded[key] = value
    })
    return recorded
  }

  const pairs = asUnknownArray(source)
  if (pairs !== null) {
    for (const entry of pairs) {
      const pair = asUnknownArray(entry)
      if (pair === null) {
        continue
      }
      const [key, value] = pair
      const text = toHeaderText(value)
      if (typeof key === 'string' && text !== null) {
        recorded[key] = text
      }
    }
    return recorded
  }

  if (typeof source === 'object') {
    for (const [key, value] of Object.entries(source as Record<string, unknown>)) {
      const text = toHeaderText(value)
      if (text !== null) {
        recorded[key] = text
      }
    }
  }

  return recorded
}

/** Parses `text` as JSON, falling back to the raw string when it is not JSON. */
const parseJsonOrRaw = (text: string): unknown => {
  try {
    const parsed: unknown = JSON.parse(text)
    return parsed
  } catch {
    return text
  }
}

/**
 * Records a request body for assertions: a JSON string is recorded parsed, any
 * other string raw, a `URLSearchParams` as its query-encoded text, absent as
 * `null`, and anything else by reference.
 */
const recordBody = (body: unknown): unknown => {
  if (body === undefined || body === null) {
    return null
  }
  if (typeof body === 'string') {
    return parseJsonOrRaw(body)
  }
  if (typeof URLSearchParams !== 'undefined' && body instanceof URLSearchParams) {
    return body.toString()
  }
  return body
}

/** Statuses whose `Response` may not carry a body. */
const NULL_BODY_STATUSES = new Set([204, 205, 304])

/** Builds the real `Response` a handler's `StubResponse` describes. */
const toResponse = (stubbed: StubResponse): Response => {
  const status = stubbed.status ?? 200
  const headers: Record<string, string> = { ...(stubbed.headers ?? {}) }

  if (NULL_BODY_STATUSES.has(status)) {
    return new Response(null, { status, headers })
  }

  if (stubbed.ndjson !== undefined) {
    // The image-pull progress stream (plan 0.10.2): one JSON object per line,
    // newline-terminated so `streamNdjson`'s splitter sees a complete last
    // line. A `Response` built from a string exposes a real ReadableStream body
    // on Node 22, which is exactly what `response.body.getReader()` needs.
    const body =
      stubbed.ndjson.length === 0
        ? ''
        : `${stubbed.ndjson.map((frame) => JSON.stringify(frame)).join('\n')}\n`
    return new Response(body, {
      status,
      headers: { 'Content-Type': 'application/x-ndjson', ...headers },
    })
  }

  if (stubbed.text !== undefined) {
    return new Response(stubbed.text, {
      status,
      headers: { 'Content-Type': 'text/plain; charset=utf-8', ...headers },
    })
  }

  if (stubbed.body === undefined) {
    return new Response(null, { status, headers })
  }

  return new Response(JSON.stringify(stubbed.body), {
    status,
    headers: { 'Content-Type': 'application/json', ...headers },
  })
}

/**
 * Replaces the global `fetch` for one test with a handler table.
 *
 * The stub never touches the network, never waits on a timer and never
 * randomises anything. A request no handler matches rejects with an `Error`
 * naming the method and pathname, so a test that forgot a handler fails at the
 * call site instead of hanging.
 */
export function createFetchStub(handlers: FetchStubHandlers): FetchStub {
  const entries = Object.entries(handlers)
  const calls: FetchCall[] = []

  const stubFetch: typeof fetch = async (input, init) => {
    const url = new URL(requestTarget(input), 'http://localhost')
    const method = resolveMethod(input, init)
    const call: FetchCall = {
      method,
      path: url.pathname,
      url: url.href,
      headers: recordHeaders(init?.headers),
      body: recordBody(init?.body),
      signal: init?.signal ?? null,
    }

    // Recorded before the handler runs, so a failing or throwing handler still
    // leaves the request visible in `stub.calls`.
    calls.push(call)

    const matched = entries.find(([key]) => handlerMatches(key, method, url.pathname))
    if (matched === undefined) {
      throw new Error(`No fetch stub handler for ${method} ${url.pathname}`)
    }

    const handler = matched[1]
    return toResponse(await handler(call))
  }

  return {
    fetch: stubFetch,
    calls,
    lastCall: () => calls[calls.length - 1],
    callsFor: (method, pathPattern) => {
      const wanted = method.toUpperCase()
      return calls.filter(
        (call) =>
          call.method.toUpperCase() === wanted &&
          (pathPattern === undefined || pathMatches(pathPattern, call.path)),
      )
    },
    install: () => {
      vi.stubGlobal('fetch', stubFetch)
    },
    uninstall: () => {
      vi.unstubAllGlobals()
    },
    reset: () => {
      calls.length = 0
    },
  }
}

/* ============================================================================
 * Session-presence hint
 * ========================================================================== */

/**
 * The `localStorage` key of the dashboard's non-secret session-presence hint.
 *
 * `frontend/src/hooks/useAuth.ts` owns this key: it writes the hint whenever it
 * adopts a token and clears it on a refused session, a logout and its test
 * reset. This harness does not import that module (see the header above), so
 * the literal is repeated here and the two must be kept in step — a drift shows
 * up as a bootstrap probe that never fires.
 */
export const SESSION_HINT_STORAGE_KEY = 'fleetview.auth.session-hint'

/**
 * The hint's lifetime: the refresh cookie's 7-day sliding lifetime, as
 * `useAuth.ts` computes it (`SESSION_HINT_TTL_MS` there).
 */
export const SESSION_HINT_TTL_MS = 7 * 24 * 60 * 60 * 1000

/**
 * Seed the session-presence hint, so the browser under test looks like one that
 * holds a refresh session.
 *
 * The hint gates the bootstrap probe: without it `bootstrapAuth()` resolves
 * anonymous and sends no `POST /api/v1/auth/refresh`, so a test whose stub
 * answers that probe as a signed-in browser needs the hint present first. Call
 * it after `resetAuthForTests()`, which clears the hint along with the rest of
 * the module's state.
 *
 * `ttlMs` is relative to now, so a case can seed a hint that is already expired
 * by passing a negative value.
 */
export function seedSessionHint(ttlMs: number = SESSION_HINT_TTL_MS): void {
  localStorage.setItem(SESSION_HINT_STORAGE_KEY, String(Date.now() + ttlMs))
}

/* ============================================================================
 * FakeWebSocket
 * ========================================================================== */

/**
 * A listener registered through `addEventListener`: a function or an object
 * with a `handleEvent` method, the two forms the DOM accepts.
 */
type SocketListener = ((event: Event) => void) | { handleEvent(event: Event): void }

/**
 * The instances the class constructor registers with. `installWebSocketFake()`
 * points this at the array its registry exposes, so a test reads the sockets the
 * component opened without the class holding any state of its own.
 */
let registryInstances: FakeWebSocket[] | null = null

/**
 * A WebSocket the browser surface of the app can drive without a server.
 *
 * It carries the members the dashboard's socket consumers read (`url`,
 * `readyState`, the four `on*` slots, the constants off both the class and the
 * instance) plus the drivers a test uses to play the server side
 * (`emitOpen`, `emitMessage`, `emitError`, `emitClose`).
 *
 * Construction leaves the socket in `CONNECTING`: nothing opens itself, so a
 * test can assert the connecting state before calling `emitOpen()`.
 */
export class FakeWebSocket {
  static readonly CONNECTING = 0
  static readonly OPEN = 1
  static readonly CLOSING = 2
  static readonly CLOSED = 3

  // Repeated on the instance because component code compares
  // `socket.readyState === WebSocket.OPEN` and some of it reads the constants
  // off the socket it holds.
  readonly CONNECTING = FakeWebSocket.CONNECTING
  readonly OPEN = FakeWebSocket.OPEN
  readonly CLOSING = FakeWebSocket.CLOSING
  readonly CLOSED = FakeWebSocket.CLOSED

  /** The URL exactly as given, single-use `?ticket=` included. */
  readonly url: string
  readonly protocol: string
  readonly extensions = ''

  readyState: 0 | 1 | 2 | 3 = FakeWebSocket.CONNECTING
  binaryType: 'blob' | 'arraybuffer' = 'blob'
  bufferedAmount = 0

  onopen: ((event: Event) => void) | null = null
  onmessage: ((event: MessageEvent<string>) => void) | null = null
  onclose: ((event: CloseEvent) => void) | null = null
  onerror: ((event: ErrorEvent) => void) | null = null

  /** Every frame the component passed to `send()`, oldest first, raw. */
  readonly sentFrames: string[] = []
  /** Every `close()` call the component made, in order. */
  readonly closeCalls: { code: number; reason: string }[] = []

  private readonly listeners = new Map<string, SocketListener[]>()

  constructor(url: string, protocols?: string | string[]) {
    this.url = url
    this.protocol = Array.isArray(protocols) ? (protocols[0] ?? '') : (protocols ?? '')
    registryInstances?.push(this)
  }

  /**
   * Records `data` and applies browser send semantics: a frame sent while the
   * handshake is still in flight throws (browsers raise `InvalidStateError`),
   * and a frame sent while the socket is closing or closed is dropped without
   * being delivered. Either way the frame stays in `sentFrames`, so a test can
   * assert both that the component tried to send it and that nothing arrived.
   */
  send(data: string): void {
    this.sentFrames.push(data)
    if (this.readyState === FakeWebSocket.CONNECTING) {
      throw new Error('FakeWebSocket.send() is not allowed while readyState is CONNECTING (0)')
    }
  }

  /**
   * Closes from the client side: the socket passes through `CLOSING` to `CLOSED`
   * and the close event fires with the code given (`1000` when omitted).
   *
   * The event is fired synchronously rather than queued. A browser queues it,
   * but a queued event would force every socket test to await a tick that exists
   * only in the browser.
   */
  close(code?: number, reason?: string): void {
    if (this.readyState === FakeWebSocket.CLOSING || this.readyState === FakeWebSocket.CLOSED) {
      // Closing an already closing or closed socket is a no-op, as in a browser.
      return
    }

    const closeCode = code ?? 1000
    const closeReason = reason ?? ''
    const wasClean = code === undefined || code === 1000

    this.readyState = FakeWebSocket.CLOSING
    this.closeCalls.push({ code: closeCode, reason: closeReason })
    // As in a browser, the socket is already CLOSED by the time the handler runs.
    this.readyState = FakeWebSocket.CLOSED
    this.fireClose(new CloseEvent('close', { code: closeCode, reason: closeReason, wasClean }))
  }

  addEventListener(type: string, listener: SocketListener | null): void {
    if (listener === null) {
      return
    }
    const registered = this.listeners.get(type)
    if (registered === undefined) {
      this.listeners.set(type, [listener])
      return
    }
    if (!registered.includes(listener)) {
      registered.push(listener)
    }
  }

  removeEventListener(type: string, listener: SocketListener | null): void {
    if (listener === null) {
      return
    }
    const registered = this.listeners.get(type)
    if (registered === undefined) {
      return
    }
    const index = registered.indexOf(listener)
    if (index !== -1) {
      registered.splice(index, 1)
    }
  }

  /** Opens the socket: `readyState` becomes `OPEN` and `open` fires. */
  emitOpen(): void {
    this.readyState = FakeWebSocket.OPEN
    const event = new Event('open')
    this.onopen?.(event)
    this.dispatchToListeners('open', event)
  }

  /**
   * Delivers a message. An object is `JSON.stringify`-ed, so a `StreamEnvelope`
   * or a `TerminalServerFrame` can be passed as a literal and reaches the
   * component as the exact JSON text the server would have sent.
   */
  emitMessage(data: string | object): void {
    const payload = typeof data === 'string' ? data : JSON.stringify(data)
    const event = new MessageEvent<string>('message', { data: payload })
    // One event object for both dispatch paths, so a socket with an `onmessage`
    // handler and one added with `addEventListener` see the same event.
    this.onmessage?.(event)
    this.dispatchToListeners('message', event)
  }

  /** Fires `error` with `message`; the socket stays open, as it does in a browser. */
  emitError(message?: string): void {
    const event = new ErrorEvent('error', { message: message ?? '' })
    this.onerror?.(event)
    this.dispatchToListeners('error', event)
  }

  /**
   * Plays the server side of a close: `readyState` becomes `CLOSED` and the
   * close event fires. It is not recorded in `closeCalls`, which counts only
   * the closes the component itself asked for.
   */
  emitClose(code?: number, reason?: string): void {
    const closeCode = code ?? 1000
    const closeReason = reason ?? ''
    this.readyState = FakeWebSocket.CLOSED
    this.fireClose(
      new CloseEvent('close', {
        code: closeCode,
        reason: closeReason,
        wasClean: closeCode === 1000,
      }),
    )
  }

  /**
   * The frames passed to `send()`, JSON-parsed. With `index` it returns the one
   * frame at that position, and throws when the component never sent it instead
   * of returning `undefined` through `noUncheckedIndexedAccess`.
   */
  sent<T = unknown>(index?: number): T[] {
    if (index === undefined) {
      return this.sentFrames.map((frame) => JSON.parse(frame) as T)
    }

    const frame = this.sentFrames[index]
    if (frame === undefined) {
      throw new Error(
        `FakeWebSocket has no sent frame at index ${String(index)}; ${String(this.sentFrames.length)} frame(s) were sent`,
      )
    }
    return [JSON.parse(frame) as T]
  }

  private fireClose(event: CloseEvent): void {
    this.onclose?.(event)
    this.dispatchToListeners('close', event)
  }

  private dispatchToListeners(type: string, event: Event): void {
    const registered = this.listeners.get(type)
    if (registered === undefined) {
      return
    }
    for (const listener of registered) {
      if (typeof listener === 'function') {
        listener(event)
      } else {
        listener.handleEvent(event)
      }
    }
  }
}

/** The sockets `installWebSocketFake()` has collected for one test. */
export interface WebSocketFakeRegistry {
  /** Every socket constructed since the registry was installed or last reset. */
  readonly instances: FakeWebSocket[]
  /** The most recently constructed socket; throws when the code opened none. */
  last(): FakeWebSocket
  /** The first socket whose URL contains `fragment`, e.g. `'ticket=t-1'`. */
  byUrl(fragment: string): FakeWebSocket | undefined
  /** Forgets the sockets seen so far; the global stub stays installed. */
  reset(): void
  /** Detaches the registry and restores every global `vi.stubGlobal` replaced. */
  uninstall(): void
}

/**
 * Replaces the global `WebSocket` with `FakeWebSocket` and returns the registry
 * that collects every socket the code under test opens.
 */
export function installWebSocketFake(): WebSocketFakeRegistry {
  const instances: FakeWebSocket[] = []
  registryInstances = instances
  vi.stubGlobal('WebSocket', FakeWebSocket)

  return {
    instances,
    last: () => {
      const last = instances[instances.length - 1]
      if (last === undefined) {
        throw new Error(
          'No FakeWebSocket was constructed: the code under test opened no socket while the fake was installed',
        )
      }
      return last
    },
    byUrl: (fragment) => instances.find((instance) => instance.url.includes(fragment)),
    reset: () => {
      instances.length = 0
    },
    uninstall: () => {
      if (registryInstances === instances) {
        registryInstances = null
      }
      vi.unstubAllGlobals()
    },
  }
}

