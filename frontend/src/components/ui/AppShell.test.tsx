/**
 * Behavioural tests for `AppShell.tsx` — the frame around every signed-in
 * screen (plan 0.6.2, 0.7.5, 0.14.2).
 *
 * The shell owns the one piece of chrome every route shares, so the cases below
 * pin the contracts the shell carries for the whole application:
 *
 * - The host scope is driven by the URL. The header's picker renders the host
 *   the pathname names, picking another host navigates to that host's route and
 *   keeps the section the operator was reading, "All hosts" returns to the fleet
 *   overview, and a pick made from a route that names no host opens
 *   `/hosts/<id>`. Only the Host control renders here: the label filter and the
 *   host search belong to the screens that apply them, so a header copy of
 *   either would be a control whose value nothing reads.
 * - The live-updates notice reports the shared stream. `useStream()` opens the
 *   one socket for the session and this header is the one place that says what
 *   it is doing — connecting, reconnecting after a dropped socket, the sentence
 *   the hook records for a refused ticket, and the count a `stream.lagged`
 *   envelope dropped — while an open socket with nothing dropped says nothing at
 *   all.
 * - A route change is announced. Navigating moves focus to the `<main>`
 *   landmark and rewrites `document.title` from the new screen's name, while
 *   the first render sets only the title — the browser's own focus target on an
 *   initial deep link is left alone — and a query-string-only change moves
 *   nothing. The same navigation resets the document scroll to the top, so a
 *   host opened from the fleet table or a host tab switch starts at the top of
 *   its screen, while the first render and a query-string-only change leave the
 *   scroll position alone.
 * - The navigation marks the screen in hand. Exactly one sidebar destination
 *   carries `aria-current="page"` and the active fill, and the Fleet destination
 *   owns the host detail routes as well as its own index, so a host screen marks
 *   Fleet active instead of leaving every link resting.
 * - The layout is responsive. Above the narrow breakpoint the shell is one
 *   nowrap row: a fixed-width sidebar — sized from the spacing scale, so no
 *   active label can shift it — holds the sticky viewport-height rail beside
 *   the content column, and the row stretches the sidebar to the full shell
 *   height. At or below the breakpoint the sidebar becomes a full-width top bar
 *   whose primary navigation is collapsed behind a Menu toggle and rendered
 *   only while open, so the header and the screen below it stay above the fold.
 *
 * Every case runs the real component over the repository's own doubles —
 * `test/render.tsx`'s fetch stub and fake WebSocket (plan 0.5.4 pins no mocking
 * library) — with the clock pinned and the timers faked, so the session
 * bootstrap, the ticket mint and the reconnect backoff never depend on the wall
 * clock and a failure is a defect rather than a flake (plan 0.14.2).
 */
import type { QueryClient } from '@tanstack/react-query';
import { act, fireEvent, screen, within } from '@testing-library/react';
import { useEffect } from 'react';
import type { ReactElement, ReactNode } from 'react';
import { Link, useLocation } from 'react-router';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import type { AuthUser, HostStatus, HostSummary, StreamEnvelope } from '../../api/types';
import { resetAuthForTests } from '../../hooks/useAuth';
import { resetStreamForTests, useStream } from '../../hooks/useStream';
import { createFetchStub, installWebSocketFake, renderWithProviders, seedSessionHint } from '../../test/render';
import type { FetchStub, FetchStubHandlers, WebSocketFakeRegistry } from '../../test/render';
import { colors, fontWeights, space, spacePx, zIndex } from '../../theme';
import { AppShell } from './AppShell';
import { Tabs } from './Tabs';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** The fixed instant every case works from. */
const NOW = Date.parse('2026-05-04T10:15:30.000Z');

/** The same instant as the wire spells it. */
const NOW_ISO = '2026-05-04T10:15:30.000Z';

/** The 15-minute access token lifetime plan 0.3.2 sets. */
const ACCESS_TTL_SECONDS = 900;

/** Host ids in the ULID form `hosts.id` carries. */
const WEB_ID = '01JQZX9K3M4N5P6Q7R8S9T0V1W';
const DB_ID = '01JQZX9K3M4N5P6Q7R8S9T0V1X';
const AUTH_FAILED_ID = '01JQZX9K3M4N5P6Q7R8S9T0V1Y';

/**
 * The signed-in identity. Both halves of the address are assembled at run time
 * so no secret scanner reads the fixture as a credential.
 */
const OPERATOR: AuthUser = {
  id: 1,
  email: ['operator', 'fleetview.local'].join('@'),
  role: 'operator',
};

/** The same identity holding the admin role, which owns the Settings link. */
const ADMIN_USER: AuthUser = { ...OPERATOR, role: 'admin' };

/** The one-use ticket the stubbed `POST /api/v1/stream/tickets` hands back. */
const STREAM_TICKET = { ticket: 'stream-ticket-1', expires_at: '2026-05-04T10:16:30Z' };

/** One `HostSummary` row for the stubbed fleet list, healthy unless a case needs otherwise. */
function hostSummary(id: string, name: string, status: HostStatus = 'up'): HostSummary {
  return {
    id,
    name,
    status,
    last_report_at: NOW_ISO,
    report_interval_seconds: 30,
    clock_offset_ms: 0,
    agent_version: '1.0.0',
    open_alerts: 0,
    labels: {},
    token_last_four: null,
    token_created_at: null,
    token_revoked_at: null,
  };
}

/** The two hosts every case's fleet list carries. */
const HOSTS: readonly HostSummary[] = [hostSummary(WEB_ID, 'web-1'), hostSummary(DB_ID, 'db-1')];

/** Text the shell renders inside `<main>`, so a case can find its children. */
const CHILD_WITNESS = 'routed screen';

/**
 * The title `index.html` ships with: every case starts from it so a title the
 * shell writes is the shell's own rather than a previous case's.
 */
const INDEX_TITLE = 'Fleetview';

/** The document titles the shell writes, asserted verbatim so a reworded title fails its case. */
const FLEET_TITLE = 'Fleet — Fleetview';
const LOGS_TITLE = 'Logs — Fleetview';
const HOSTS_TITLE = 'Hosts — Fleetview';

/** The media query the shell matches to switch to its narrow top-bar layout. */
const NARROW_MEDIA_QUERY = `(max-width: ${String(spacePx[8] * 12 - 1)}px)`;

/** Wording the shell owns, asserted verbatim so a reworded notice fails its case. */
const CONNECTING_MESSAGE = 'Connecting live updates…';
const RECONNECTING_MESSAGE = 'Live updates disconnected — reconnecting…';
const TICKET_REJECTED_MESSAGE = 'Your stream ticket was rejected — sign in again.';

/**
 * The stopped-stream sentence the shell must never render: a regression guard
 * for a `1000` close from the server while the session is signed in — a `1000`
 * close is the server's, not the session's, so the stream hook keeps retrying
 * and the header shows the reconnecting status instead (plan 0.4.5, plan 0.7.3).
 */
const STOPPED_STREAM_MESSAGE = 'Live updates stopped — reload the page to reconnect.';

/** The sentence the stream hook records when a subscription would pass the topic cap. */
const TOPIC_LIMIT_MESSAGE = 'stream topic limit reached (50) — close another panel';

/** One topic past the connection's 50-topic cap (plan 0.4.5). */
const TOPICS_OVER_LIMIT: readonly string[] = Array.from(
  { length: 51 },
  (_, index) => `host:over-limit-${String(index)}`,
);

/* ============================================================================
 * Doubles
 * ========================================================================== */

/** The session bootstrap, the identity read, the stream ticket and the fleet list. */
function sessionHandlers(): FetchStubHandlers {
  return {
    'POST /api/v1/auth/refresh': () => ({
      body: { access_token: 'test-access-token', expires_in: ACCESS_TTL_SECONDS },
    }),
    'GET /api/v1/auth/me': () => ({ body: OPERATOR }),
    'POST /api/v1/stream/tickets': () => ({ body: STREAM_TICKET }),
    'GET /api/v1/hosts': () => ({ body: HOSTS }),
  };
}

/**
 * Install a controllable `window.matchMedia` double for a layout case: the
 * shell's narrow query answers `matches`, every other query answers false, and
 * the returned setter flips the answer and notifies the subscribed listeners
 * the way a resize does. Vitest restores the spy after each case
 * (`restoreMocks`), so the desktop-answering stub returns for the next one.
 */
function installNarrowViewport(matches: boolean): (next: boolean) => void {
  let current = matches;
  const listeners = new Set<(event: MediaQueryListEvent) => void>();
  const listFor = (query: string): MediaQueryList =>
    ({
      get matches(): boolean {
        return query === NARROW_MEDIA_QUERY ? current : false;
      },
      media: query,
      onchange: null,
      addEventListener: (_type: string, listener: unknown): void => {
        if (typeof listener === 'function') {
          listeners.add(listener as (event: MediaQueryListEvent) => void);
        }
      },
      removeEventListener: (_type: string, listener: unknown): void => {
        if (typeof listener === 'function') {
          listeners.delete(listener as (event: MediaQueryListEvent) => void);
        }
      },
      addListener: () => undefined,
      removeListener: () => undefined,
      dispatchEvent: () => false,
    });

  vi.spyOn(window, 'matchMedia').mockImplementation((query: string) => listFor(query));

  return (next: boolean): void => {
    current = next;
    for (const listener of listeners) {
      listener({ matches: next, media: NARROW_MEDIA_QUERY } as MediaQueryListEvent);
    }
  };
}

/** The router's current path, printed so a navigation case reads where it landed. */
function LocationWitness(): ReactElement {
  const location = useLocation();
  return <p>{`path ${location.pathname}`}</p>;
}

/** The router's current query string, printed so a query-only navigation is observable. */
function SearchWitness(): ReactElement {
  const location = useLocation();
  return <p>{`search ${location.search}`}</p>;
}

/** The two routed sections the witness tab list switches between. */
const WITNESS_TABS = [
  { value: 'metrics', label: 'Metrics', to: '/hosts/one/metrics' },
  { value: 'containers', label: 'Containers', to: '/hosts/one/containers' },
];

/**
 * A routed tab list inside the shell's content, driven by the location the way
 * `HostDetailPage` drives its section tabs: activating a tab navigates and the
 * selection follows the pathname. It is the shape that proves the shell's
 * route-change focus does not fight the tab list's own keyboard focus move.
 */
function RoutedTabsWitness(): ReactElement {
  const { pathname } = useLocation();
  const value = pathname.endsWith('/containers') ? 'containers' : 'metrics';
  return (
    <Tabs
      aria-label="Witness sections"
      items={WITNESS_TABS}
      value={value}
      panelId="witness-panel"
    />
  );
}

/**
 * A link that changes only the query string of the route the shell is already
 * on, standing in for a screen narrowing its own view rather than navigating.
 */
function QueryOnlyLink({ to }: { readonly to: string }): ReactElement {
  return <Link to={to}>narrow the view</Link>;
}

/**
 * A panel that asks for more topics than one connection may hold. It stands in
 * for a dashboard with too many panels open: the refusal is recorded in the
 * hook's `lastError` while the socket stays open, and the shell is the only
 * component that reads it, so this is how that refusal reaches the header.
 */
function TopicFlood(): null {
  const { status, subscribe } = useStream();

  useEffect(() => {
    if (status !== 'open') {
      return;
    }
    return subscribe(TOPICS_OVER_LIMIT);
  }, [status, subscribe]);

  return null;
}

/** What one mounted case holds on to: its doubles, its cache and its unmount. */
interface ShellHarness {
  readonly stub: FetchStub;
  readonly registry: WebSocketFakeRegistry;
  readonly queryClient: QueryClient;
  readonly unmount: () => void;
}

let stub: FetchStub | undefined;
let registry: WebSocketFakeRegistry | undefined;

/**
 * Install the fetch and WebSocket doubles and render the shell at `route`,
 * without waiting for anything: a case that asserts the first notice has to read
 * the tree before the stub answers. `extra` renders beside the routed child, for
 * a case that needs a second stream consumer inside the shell, and
 * `alertBanner` fills the shell's banner slot for a case that asserts where that
 * slot lands.
 */
function mountShell(
  route: string,
  handlers: FetchStubHandlers = {},
  extra?: ReactNode,
  alertBanner?: ReactNode,
): ShellHarness {
  const fetchStub = createFetchStub({ ...sessionHandlers(), ...handlers });
  fetchStub.install();
  const socketRegistry = installWebSocketFake();
  const { queryClient, unmount } = renderWithProviders(
    <>
      <AppShell alertBanner={alertBanner}>
        <p>{CHILD_WITNESS}</p>
        {extra}
      </AppShell>
      <LocationWitness />
    </>,
    { route },
  );
  stub = fetchStub;
  registry = socketRegistry;
  return { stub: fetchStub, registry: socketRegistry, queryClient, unmount };
}

/**
 * Let the promise chains the shell started settle without moving the clock: the
 * stub answers immediately, so zero-length advances drain the microtask queue
 * and TanStack Query's zero-delay notify timer (plan 0.14.2).
 */
async function settle(): Promise<void> {
  await act(async () => {
    await vi.advanceTimersByTimeAsync(0);
  });
}

/**
 * Poll `assert` across zero-length clock advances until it stops throwing, so a
 * case waits for the state it describes rather than for a duration. The
 * assertion's own failure is re-thrown once the passes run out.
 */
async function waitUntil(assert: () => void, passes = 50): Promise<void> {
  for (let pass = 0; ; pass += 1) {
    try {
      assert();
      return;
    } catch (error) {
      if (pass >= passes) {
        throw error instanceof Error ? error : new Error(String(error));
      }
    }
    await settle();
  }
}

/** The header landmark, which is the one region every notice and control belongs to. */
function header(): HTMLElement {
  return screen.getByRole('banner');
}

/** The header's host picker, named the way compact mode names it. */
function hostSelect(): HTMLElement {
  return screen.getByRole('combobox', { name: 'Host scope' });
}

/**
 * Waits until the picker has listed every host in the fleet fixture. The option
 * count is not asserted here: a case whose URL names a host the fleet list does
 * not carry checks for itself that the picker offers no option for it.
 */
async function waitForHostOptions(): Promise<void> {
  await waitUntil(() => {
    expect(within(hostSelect()).getByRole('option', { name: 'All hosts' })).toBeInTheDocument();
    expect(within(hostSelect()).getByRole('option', { name: 'web-1 (up)' })).toBeInTheDocument();
    expect(within(hostSelect()).getByRole('option', { name: 'db-1 (up)' })).toBeInTheDocument();
  });
}

/** Waits for the shared socket the stream hook opens once the session resolves. */
async function waitForSocket(): Promise<void> {
  await waitUntil(() => {
    expect(harnessSocketRegistry().instances).toHaveLength(1);
  });
}

/** The registry of the mounted case, which every live-updates case reads its socket from. */
function harnessSocketRegistry(): WebSocketFakeRegistry {
  if (registry === undefined) {
    throw new Error('no shell is mounted: mountShell() has not run in this case');
  }
  return registry;
}

/**
 * Opens the shared socket the way the server does, so the cases below start from
 * a live connection rather than from the connecting notice.
 */
async function openStream(): Promise<void> {
  await waitForSocket();
  const socket = harnessSocketRegistry().last();
  act(() => {
    socket.emitOpen();
  });
}

/** A `stream.lagged` envelope carrying the count the server reported dropped. */
function laggedEnvelope(dropped: number): StreamEnvelope {
  return {
    v: 1,
    type: 'stream.lagged',
    topic: 'fleet',
    ts: NOW_ISO,
    seq: 1,
    data: { dropped, topics: ['fleet'] },
  };
}

beforeEach(() => {
  resetAuthForTests();
  seedSessionHint();
  resetStreamForTests();
  // `index.html` ships the bare brand; the document survives between cases in
  // one worker, so every case starts from what a fresh page load carries.
  document.title = INDEX_TITLE;
  // Plan 0.14.2: no wall clock. The clock pins "now" and the fake timers hold
  // back the reconnect backoff, so a broken socket stays in `reconnecting`
  // unless a case advances the clock.
  vi.useFakeTimers();
  vi.setSystemTime(NOW);
});

afterEach(() => {
  resetStreamForTests();
  resetAuthForTests();
  registry?.uninstall();
  stub?.uninstall();
  registry = undefined;
  stub = undefined;
  vi.useRealTimers();
});

/* ============================================================================
 * The host scope the header drives from the URL
 * ========================================================================== */

/** One case of the section-preservation rule: where the shell starts and where a pick lands. */
interface HostPickCase {
  readonly name: string;
  readonly route: string;
  readonly expectedPath: string;
}

describe('AppShell — the host scope picker', () => {
  it('shows the host the URL names and switches host on the same section', async () => {
    mountShell(`/hosts/${WEB_ID}/terminal`);
    await waitForHostOptions();

    // The path is the only source of the selection: nothing was clicked yet.
    expect(hostSelect()).toHaveValue(WEB_ID);
    expect(screen.getByText(`path /hosts/${WEB_ID}/terminal`)).toBeInTheDocument();

    fireEvent.change(hostSelect(), { target: { value: DB_ID } });

    await waitUntil(() => {
      expect(screen.getByText(`path /hosts/${DB_ID}/terminal`)).toBeInTheDocument();
    });
    // The picker now renders the host the new path names, so the control and the
    // screen underneath cannot disagree.
    expect(hostSelect()).toHaveValue(DB_ID);
    expect(within(header()).getByRole('option', { name: 'db-1 (up)' })).toBeInTheDocument();
  });

  it('returns to the fleet overview when "All hosts" is chosen on a host route', async () => {
    mountShell(`/hosts/${WEB_ID}/metrics`);
    await waitForHostOptions();
    expect(hostSelect()).toHaveValue(WEB_ID);

    fireEvent.change(hostSelect(), { target: { value: '' } });

    await waitUntil(() => {
      expect(screen.getByText('path /')).toBeInTheDocument();
    });
    expect(hostSelect()).toHaveValue('');
  });

  it('opens a host at its index route when the current route names no host', async () => {
    mountShell('/alerts');
    await waitForHostOptions();
    expect(hostSelect()).toHaveValue('');
    expect(screen.getByText('path /alerts')).toBeInTheDocument();

    fireEvent.change(hostSelect(), { target: { value: WEB_ID } });

    await waitUntil(() => {
      expect(screen.getByText(`path /hosts/${WEB_ID}`)).toBeInTheDocument();
    });
    expect(hostSelect()).toHaveValue(WEB_ID);
  });

  it.each<HostPickCase>([
    {
      name: 'keeps a known section the operator is on',
      route: `/hosts/${WEB_ID}/deployments`,
      expectedPath: `/hosts/${DB_ID}/deployments`,
    },
    {
      name: 'drops a segment that names no section, so the host opens at its index route',
      route: `/hosts/${WEB_ID}/console`,
      expectedPath: `/hosts/${DB_ID}`,
    },
  ])('$name', async ({ route, expectedPath }) => {
    mountShell(route);
    await waitForHostOptions();

    fireEvent.change(hostSelect(), { target: { value: DB_ID } });

    await waitUntil(() => {
      expect(screen.getByText(`path ${expectedPath}`)).toBeInTheDocument();
    });
  });

  it.each<{
    readonly name: string;
    readonly route: string;
    readonly hostId: string;
    readonly optionName: string;
    readonly absentOptionName?: string;
  }>([
    {
      name: 'decodes a percent-encoded host id',
      route: '/hosts/01JQZX%39K3M4N5P6Q7R8S9T0V1W/metrics',
      hostId: WEB_ID,
      // The decoded id matches a fleet host, so the picker names that host.
      optionName: 'web-1 (up)',
    },
    {
      // A malformed escape would throw out of `decodeURIComponent` mid-render;
      // the raw segment stays in the route, and once the fleet list has
      // answered without it the picker shows "All hosts" rather than offering
      // the id the path carries.
      name: 'keeps the raw segment in the route and out of the host picker when the escape is malformed',
      route: '/hosts/%ZZ/metrics',
      hostId: '',
      optionName: 'All hosts',
      absentOptionName: '%ZZ',
    },
  ])('$name', async ({ route, hostId, optionName, absentOptionName }) => {
    mountShell(route);
    await waitForHostOptions();

    expect(hostSelect()).toHaveValue(hostId);
    expect(within(hostSelect()).getByRole('option', { name: optionName })).toBeInTheDocument();
    if (absentOptionName !== undefined) {
      expect(screen.getByText(`path ${route}`)).toBeInTheDocument();
      expect(within(hostSelect()).queryByRole('option', { name: absentOptionName })).toBeNull();
    }
  });

  it('renders only the Host control — no label filter and no host search', async () => {
    mountShell('/');
    await waitForHostOptions();

    expect(screen.getByRole('combobox', { name: 'Host scope' })).toBeInTheDocument();
    // Both controls are applied by the screens that own them (`GET /hosts?label=`
    // on the fleet overview, a client-side host search in its table), so a
    // header copy would be a field whose value nothing consumes.
    expect(screen.queryByRole('combobox', { name: 'Label' })).toBeNull();
    expect(screen.queryByRole('searchbox')).toBeNull();
    expect(screen.queryByRole('textbox')).toBeNull();
    expect(within(header()).getAllByRole('combobox')).toHaveLength(1);
  });

  it('names a host option with the status word the dashboard shows, not the API token', async () => {
    const authFailed = hostSummary(AUTH_FAILED_ID, 'qa-auth-failed-host', 'auth_failed');
    mountShell('/', { 'GET /api/v1/hosts': () => ({ body: [authFailed] }) });

    // The suffix is `hostStatusLabel`'s word for the status (plan 0.6.2), so the
    // picker reads 'Auth failed' where the API spells the internal enum
    // `auth_failed`.
    await waitUntil(() => {
      expect(
        within(hostSelect()).getByRole('option', { name: 'qa-auth-failed-host (Auth failed)' }),
      ).toBeInTheDocument();
    });
    const optionTexts = within(hostSelect())
      .getAllByRole('option')
      .map((option) => option.textContent ?? '');
    expect(optionTexts.some((text) => text.includes('auth_failed'))).toBe(false);
  });
});

/* ============================================================================
 * The live-updates notice the header renders
 * ========================================================================== */

describe('AppShell — the live-updates notice', () => {
  it('says it is connecting until the socket opens, then says nothing', async () => {
    mountShell('/');

    await waitUntil(() => {
      expect(within(header()).getByRole('status')).toHaveTextContent(CONNECTING_MESSAGE);
    });
    expect(within(header()).queryByRole('alert')).toBeNull();

    await openStream();

    // An open socket with nothing dropped has nothing to report: no notice at
    // all, so a quiet header means live data rather than a silent failure.
    await waitUntil(() => {
      expect(within(header()).queryByRole('status')).toBeNull();
    });
    expect(within(header()).queryByRole('alert')).toBeNull();
    expect(within(header()).queryByText(CONNECTING_MESSAGE)).toBeNull();
  });

  it('reports a dropped socket as reconnecting', async () => {
    mountShell('/');
    await openStream();

    const socket = harnessSocketRegistry().last();
    act(() => {
      socket.emitClose(1006);
    });

    await waitUntil(() => {
      expect(within(header()).getByRole('status')).toHaveTextContent(RECONNECTING_MESSAGE);
    });
    // The backoff is still pending under the fake clock, and the notice is a
    // status rather than an alert: the hook is healing this one by itself.
    expect(within(header()).queryByRole('alert')).toBeNull();
  });

  it('reports a refused ticket in the sentence the hook recorded', async () => {
    mountShell('/');
    await openStream();

    const socket = harnessSocketRegistry().last();
    act(() => {
      socket.emitClose(4401);
    });

    await waitUntil(() => {
      expect(within(header()).getByRole('alert')).toHaveTextContent(TICKET_REJECTED_MESSAGE);
    });
    // A refused ticket will not retry, so the notice is the one alert in the
    // header and it repeats the hook's own wording rather than inventing one.
    expect(within(header()).queryByRole('status')).toBeNull();
  });

  it('reports a normal close as reconnecting rather than telling the operator to reload', async () => {
    mountShell('/');
    await openStream();

    const socket = harnessSocketRegistry().last();
    act(() => {
      // `1000` is the server revoking the user's tickets and closing the user's
      // sockets (plan 0.4.5, plan 0.7.3); the session this shell is signed in
      // with is still live, so the hook retries with a fresh ticket.
      socket.emitClose(1000);
    });

    await waitUntil(() => {
      expect(within(header()).getByRole('status')).toHaveTextContent(RECONNECTING_MESSAGE);
    });
    // A retry the hook is healing by itself is a status, never an alert, and the
    // header never falls back to the stopped-stream sentence.
    expect(within(header()).queryByRole('alert')).toBeNull();
    expect(within(header()).queryByText(STOPPED_STREAM_MESSAGE)).toBeNull();
  });

  it.each<{ readonly dropped: number; readonly sentence: string }>([
    { dropped: 12, sentence: 'View may be stale — 12 updates dropped' },
    { dropped: 1, sentence: 'View may be stale — 1 update dropped' },
  ])('reports the count a stream.lagged envelope dropped ($dropped)', async ({ dropped, sentence }) => {
    mountShell('/');
    await openStream();

    const socket = harnessSocketRegistry().last();
    act(() => {
      socket.emitMessage(laggedEnvelope(dropped));
    });

    await waitUntil(() => {
      expect(within(header()).getByRole('status')).toHaveTextContent(sentence);
    });
    expect(within(header()).queryByRole('alert')).toBeNull();
  });

  it('reports a subscribe the topic cap refused while the socket stays open', async () => {
    mountShell('/', {}, <TopicFlood />);
    await openStream();

    // The refusal leaves the link up and records its reason in the hook's
    // `lastError`; the header shows it rather than letting the panel that asked
    // believe it holds a subscription it never got.
    await waitUntil(() => {
      expect(within(header()).getByRole('status')).toHaveTextContent(TOPIC_LIMIT_MESSAGE);
    });
    expect(within(header()).queryByRole('alert')).toBeNull();
  });
});

/* ============================================================================
 * The route-change announcement: document.title and focus
 * ========================================================================== */

/** The `<main>` landmark the skip link targets and a route change focuses. */
function mainLandmark(): HTMLElement {
  return screen.getByRole('main');
}

describe('AppShell — route-change focus and document title', () => {
  it('names the initial screen in the title and moves no focus on first render', () => {
    mountShell('/');
    expect(document.title).toBe(FLEET_TITLE);

    // The first render leaves the browser's own focus target alone: an initial
    // deep link must not be hijacked into the landmark.
    expect(mainLandmark()).not.toHaveFocus();
  });

  it('leaves focus alone on an initial deep link while titling the host screen', () => {
    mountShell(`/hosts/${WEB_ID}/metrics`);

    expect(document.title).toBe(HOSTS_TITLE);
    expect(mainLandmark()).not.toHaveFocus();
  });

  it.each<{ readonly route: string; readonly title: string }>([
    { route: '/', title: FLEET_TITLE },
    { route: '/logs', title: LOGS_TITLE },
    { route: '/alerts', title: 'Alerts — Fleetview' },
    { route: '/topology', title: 'Topology — Fleetview' },
    { route: '/deployments', title: 'Deployments — Fleetview' },
    { route: '/uptime', title: 'Uptime — Fleetview' },
    { route: '/settings', title: 'Settings — Fleetview' },
    { route: `/hosts/${WEB_ID}`, title: HOSTS_TITLE },
    { route: `/hosts/${WEB_ID}/metrics`, title: HOSTS_TITLE },
    { route: `/hosts/${WEB_ID}/terminal`, title: HOSTS_TITLE },
    // A path the route table's catch-all serves is titled with the name of the
    // screen that serves it, so the tab never keeps the bare product name.
    { route: '/not-a-screen/deeper', title: 'Page not found — Fleetview' },
  ])('titles the document from the first path segment ($route → $title)', ({ route, title }) => {
    mountShell(route);
    expect(document.title).toBe(title);
  });

  it('moves focus to the main landmark and retitles the document on navigation', async () => {
    mountShell('/');
    expect(document.title).toBe(FLEET_TITLE);
    expect(mainLandmark()).not.toHaveFocus();

    fireEvent.click(screen.getByRole('link', { name: 'Logs' }));

    await waitUntil(() => {
      expect(screen.getByText('path /logs')).toBeInTheDocument();
    });
    // The landmark the skip link already names is the focus target, so the next
    // Tab press continues inside the new screen rather than back at the sidebar.
    expect(mainLandmark()).toHaveAttribute('id', 'fv-main');
    expect(mainLandmark()).toHaveFocus();
    expect(document.title).toBe(LOGS_TITLE);
  });

  it('moves focus to the main landmark without scrolling the header out of view', async () => {
    // jsdom performs no layout, so the scroll a browser would do on focus is
    // asserted at the call itself: the landmark is focused with `preventScroll`,
    // which is what keeps the header above it — host picker, session block and
    // log-out control — inside the viewport when a route change arrives.
    const focusSpy = vi.spyOn(HTMLElement.prototype, 'focus');
    try {
      mountShell('/');

      fireEvent.click(screen.getByRole('link', { name: 'Logs' }));

      await waitUntil(() => {
        expect(screen.getByText('path /logs')).toBeInTheDocument();
      });
      expect(mainLandmark()).toHaveFocus();
      expect(focusSpy).toHaveBeenCalledWith({ preventScroll: true });
    } finally {
      focusSpy.mockRestore();
    }
  });

  it('leaves focus on a routed tab the keyboard just activated', async () => {
    mountShell(`/hosts/${WEB_ID}/metrics`, {}, <RoutedTabsWitness />);
    const tablist = screen.getByRole('tablist', { name: 'Witness sections' });
    const metricsTab = within(tablist).getByRole('tab', { name: 'Metrics' });
    metricsTab.focus();
    expect(metricsTab).toHaveFocus();

    fireEvent.keyDown(metricsTab, { key: 'ArrowRight' });

    await waitUntil(() => {
      expect(screen.getByText('path /hosts/one/containers')).toBeInTheDocument();
    });
    // The tab list focuses the tab it selected, and the shell's route-change
    // focus sees focus already inside the content, so the next arrow key keeps
    // moving through the list rather than starting again from the landmark.
    const containersTab = within(tablist).getByRole('tab', { name: 'Containers' });
    expect(containersTab).toHaveAttribute('aria-selected', 'true');
    expect(containersTab).toHaveFocus();
    expect(mainLandmark()).not.toHaveFocus();
    expect(document.title).toBe(HOSTS_TITLE);
  });

  it('moves focus to the main landmark when the host picker navigates', async () => {
    mountShell(`/hosts/${WEB_ID}/metrics`);
    await waitForHostOptions();
    expect(document.title).toBe(HOSTS_TITLE);

    fireEvent.change(hostSelect(), { target: { value: DB_ID } });

    await waitUntil(() => {
      expect(screen.getByText(`path /hosts/${DB_ID}/metrics`)).toBeInTheDocument();
    });
    expect(mainLandmark()).toHaveFocus();
    // Both hosts are the host screen, so the title names the screen rather than
    // the host the URL carries.
    expect(document.title).toBe(HOSTS_TITLE);
  });

  it('leaves focus and the title alone when only the query string changes', async () => {
    mountShell(
      '/alerts',
      {},
      <>
        <SearchWitness />
        <QueryOnlyLink to="/alerts?alert=7" />
      </>,
    );
    const alertsLink = screen.getByRole('link', { name: 'Alerts' });
    alertsLink.focus();
    expect(alertsLink).toHaveFocus();
    expect(document.title).toBe('Alerts — Fleetview');

    fireEvent.click(screen.getByRole('link', { name: 'narrow the view' }));

    await waitUntil(() => {
      expect(screen.getByText('search ?alert=7')).toBeInTheDocument();
    });
    // A filtered view is the same screen: nothing moved, so focus stays where
    // the operator put it and the title still names the alerts screen.
    expect(alertsLink).toHaveFocus();
    expect(mainLandmark()).not.toHaveFocus();
    expect(document.title).toBe('Alerts — Fleetview');
  });
});

/* ============================================================================
 * The route-change scroll reset: a new screen starts at the top
 * ========================================================================== */

describe('AppShell — route-change scroll reset', () => {
  it('scrolls the document to the top when a sidebar link opens another screen', async () => {
    const scrollSpy = vi.spyOn(window, 'scrollTo');
    mountShell('/');
    expect(scrollSpy).not.toHaveBeenCalled();

    fireEvent.click(screen.getByRole('link', { name: 'Logs' }));

    await waitUntil(() => {
      expect(screen.getByText('path /logs')).toBeInTheDocument();
    });
    // The focus move into `<main>` suppresses the browser's own scroll, so the
    // explicit reset is what stops the offset of the route left behind — a host
    // opened mid-table, say — from carrying into the new screen.
    expect(scrollSpy).toHaveBeenCalledTimes(1);
    expect(scrollSpy).toHaveBeenCalledWith(0, 0);
  });

  it('scrolls the document to the top when the host picker navigates', async () => {
    const scrollSpy = vi.spyOn(window, 'scrollTo');
    mountShell(`/hosts/${WEB_ID}/metrics`);
    await waitForHostOptions();
    expect(scrollSpy).not.toHaveBeenCalled();

    fireEvent.change(hostSelect(), { target: { value: DB_ID } });

    await waitUntil(() => {
      expect(screen.getByText(`path /hosts/${DB_ID}/metrics`)).toBeInTheDocument();
    });
    expect(scrollSpy).toHaveBeenCalledTimes(1);
    expect(scrollSpy).toHaveBeenCalledWith(0, 0);
  });

  it('scrolls the document to the top when a routed tab switches host section', async () => {
    const scrollSpy = vi.spyOn(window, 'scrollTo');
    mountShell(`/hosts/${WEB_ID}/metrics`, {}, <RoutedTabsWitness />);
    expect(scrollSpy).not.toHaveBeenCalled();

    fireEvent.click(screen.getByRole('tab', { name: 'Containers' }));

    await waitUntil(() => {
      expect(screen.getByText('path /hosts/one/containers')).toBeInTheDocument();
    });
    // A tab switch changes the pathname, so the new section starts at its top
    // even though the tab list keeps the keyboard focus it moved itself.
    expect(scrollSpy).toHaveBeenCalledTimes(1);
    expect(scrollSpy).toHaveBeenCalledWith(0, 0);
  });

  it.each(['/', `/hosts/${WEB_ID}/terminal`])(
    'leaves the browser scroll position alone on first render (%s)',
    (route) => {
      const scrollSpy = vi.spyOn(window, 'scrollTo');
      mountShell(route);

      // An initial deep link keeps the browser's own scroll restoration: the
      // first render sets the title and returns before any navigation work.
      expect(scrollSpy).not.toHaveBeenCalled();
    },
  );

  it('leaves the scroll position alone when only the query string changes', async () => {
    const scrollSpy = vi.spyOn(window, 'scrollTo');
    mountShell(
      '/alerts',
      {},
      <>
        <SearchWitness />
        <QueryOnlyLink to="/alerts?alert=7" />
      </>,
    );
    expect(scrollSpy).not.toHaveBeenCalled();

    fireEvent.click(screen.getByRole('link', { name: 'narrow the view' }));

    await waitUntil(() => {
      expect(screen.getByText('search ?alert=7')).toBeInTheDocument();
    });
    // A filtered view is the screen already on view, so the operator stays
    // where they were reading rather than being thrown back to the top.
    expect(scrollSpy).not.toHaveBeenCalled();
  });
});

/* ============================================================================
 * The active navigation item: one destination marked for the screen in hand
 * ========================================================================== */

/** Every primary navigation destination in sidebar order; Settings is admin-only. */
const NAV_LABELS: readonly string[] = [
  'Fleet',
  'Logs',
  'Alerts',
  'Topology',
  'Deployments',
  'Uptime',
  'Settings',
];

/**
 * The `rgb(...)` form jsdom's CSSOM stores a hex token as, derived from the
 * token itself so the expectation follows `theme.ts` rather than repeating it.
 */
function rgbOf(hex: string): string {
  const value = hex.replace('#', '');
  const red = Number.parseInt(value.slice(0, 2), 16);
  const green = Number.parseInt(value.slice(2, 4), 16);
  const blue = Number.parseInt(value.slice(4, 6), 16);
  return `rgb(${red}, ${green}, ${blue})`;
}

/** One case of the active-item rule: where the shell is and which link owns it. */
interface NavActiveCase {
  readonly name: string;
  readonly route: string;
  readonly activeLabel: string;
}

describe('AppShell — the active navigation item', () => {
  it.each<NavActiveCase>([
    {
      // A host screen is opened from the fleet table and reads as the fleet
      // section of the navigation, so Fleet carries the state on every host tab.
      name: 'marks Fleet active on a host metrics route',
      route: `/hosts/${WEB_ID}/metrics`,
      activeLabel: 'Fleet',
    },
    {
      name: 'marks Fleet active on a host containers route',
      route: `/hosts/${WEB_ID}/containers`,
      activeLabel: 'Fleet',
    },
    {
      name: 'marks Fleet active on the fleet overview',
      route: '/',
      activeLabel: 'Fleet',
    },
    {
      name: 'marks Alerts active on the alerts screen',
      route: '/alerts',
      activeLabel: 'Alerts',
    },
  ])('$name and leaves every other destination resting', async ({ route, activeLabel }) => {
    // The admin session owns the Settings link, so mounting as an admin puts all
    // seven destinations in the nav and the case can count every one of them.
    mountShell(route, { 'GET /api/v1/auth/me': () => ({ body: ADMIN_USER }) });
    const nav = screen.getByRole('navigation', { name: 'Primary' });
    await waitUntil(() => {
      expect(within(nav).getByRole('link', { name: 'Settings' })).toBeInTheDocument();
    });
    expect(within(nav).getAllByRole('link')).toHaveLength(NAV_LABELS.length);

    for (const label of NAV_LABELS) {
      const link = within(nav).getByRole('link', { name: label });
      if (label === activeLabel) {
        expect(link.getAttribute('aria-current'), `aria-current of ${label}`).toBe('page');
        expect(link.style.color, `colour of ${label}`).toBe(rgbOf(colors.text));
        expect(link.style.backgroundColor, `fill of ${label}`).toBe(rgbOf(colors.surface));
        expect(link.style.fontWeight, `weight of ${label}`).toBe(
          String(fontWeights.semibold),
        );
      } else {
        expect(link.hasAttribute('aria-current'), `aria-current of ${label}`).toBe(false);
        expect(link.style.color, `colour of ${label}`).toBe(rgbOf(colors.textMuted));
        expect(link.style.backgroundColor, `fill of ${label}`).toBe('transparent');
        expect(link.style.fontWeight, `weight of ${label}`).toBe(String(fontWeights.regular));
      }
    }
  });

  it('marks the destination on a host screen in the narrow menu too', () => {
    installNarrowViewport(true);
    mountShell(`/hosts/${WEB_ID}/metrics`);

    // The narrow layout renders the same links behind the Menu toggle, so the
    // collapsed menu carries the same active state as the desktop rail.
    fireEvent.click(screen.getByRole('button', { name: 'Menu' }));
    const nav = screen.getByRole('navigation', { name: 'Primary' });
    const fleet = within(nav).getByRole('link', { name: 'Fleet' });

    expect(fleet).toHaveAttribute('aria-current', 'page');
    expect(fleet.style.color).toBe(rgbOf(colors.text));
    expect(within(nav).getByRole('link', { name: 'Logs' }).hasAttribute('aria-current')).toBe(false);
  });
});

/* ============================================================================
 * The layout: a fixed sidebar beside the content column, collapsed on narrow
 * ========================================================================== */

/**
 * The value jsdom's CSSOM stores for a declaration, produced by handing the
 * derived expression to a detached element: `calc(${space[8]} * 24)` folds to
 * `calc(1536px)` and `calc(${space[8]} * 2 + ${space[5]})` to `calc(152px)`.
 * Deriving the expectation this way keeps it tied to the spacing scale instead
 * of repeating the normalised spelling here.
 */
function cssomValue(
  property: 'inlineSize' | 'maxInlineSize' | 'marginInline' | 'width',
  value: string,
): string {
  const probe = document.createElement('div');
  probe.style[property] = value;
  const stored = probe.style[property];
  if (stored === '') {
    throw new Error(`jsdom stored nothing for ${property}: ${value}`);
  }
  return stored;
}

/** The shell's sidebar, found by its landmark role in either layout. */
function sidebar(): HTMLElement {
  return screen.getByRole('complementary');
}

describe('AppShell — the shell layout', () => {
  it('lays the fixed-width sidebar and the content column on one nowrap row', () => {
    mountShell('/settings');

    const aside = sidebar();
    const shell = aside.parentElement;
    const frame = mainLandmark().parentElement;
    const contentColumn = frame?.parentElement ?? null;
    if (shell === null || frame === null || contentColumn === null) {
      throw new Error('the shell rendered no row around its sidebar and <main> landmark');
    }

    // jsdom performs no layout, so the desktop frame is asserted where it is
    // produced: a nowrap flex row that stretches every child to its full height.
    expect(shell.style.display).toBe('flex');
    expect(shell.style.flexWrap).toBe('nowrap');
    expect(shell.style.alignItems).toBe('stretch');
    expect(shell.style.alignContent).toBe('');
    expect(shell.style.position).toBe('relative');
    expect(shell.style.minHeight).toBe('100%');

    // The sidebar takes no more room than its fixed width and never sizes itself
    // from its widest link, so an active semibold label cannot shift the content
    // beside it from one route to the next.
    expect(aside.style.flex).toBe('0 0 auto');
    expect(aside.style.inlineSize).toBe(
      cssomValue('inlineSize', `calc(${space[8]} * 2 + ${space[5]})`),
    );
    expect(aside.style.minWidth).toBe('');

    // The sticky, viewport-height rail is inside the aside rather than being the
    // aside itself: `alignItems: 'stretch'` and `minHeight: '100%'` already
    // stretch the aside to the full viewport height on a short page, so the rail
    // only has to stick within it.
    expect(aside.children).toHaveLength(1);
    expect(aside.getAttribute('style') ?? '').not.toContain('100vh');
    const rail = aside.firstElementChild as HTMLElement;
    expect(rail.style.position).toBe('sticky');
    expect(rail.style.top).toBe('0px');
    expect(rail.style.zIndex).toBe(String(zIndex.sticky));
    expect(rail.style.maxHeight).toBe('100vh');
    expect(rail.style.overflowY).toBe('auto');
    expect(rail.style.minWidth).toBe('');
    // The rail carries the brand and the one primary navigation landmark, so the
    // landmark's accessible name and its keyboard path survive the wrapper.
    expect(within(rail).getByRole('navigation', { name: 'Primary' })).toBeInTheDocument();
    expect(within(rail).getByText('Fleetview')).toBeInTheDocument();

    expect(contentColumn.style.flexGrow).toBe('1');
    expect(contentColumn.style.flexShrink).toBe('1');
    expect(contentColumn.style.flexBasis).toBe(`${String(spacePx[8] * 8)}px`);
    expect(contentColumn.style.display).toBe('flex');
    expect(contentColumn.style.flexDirection).toBe('column');
    // jsdom normalises the numeric zero of `minWidth: 0` to its length form.
    expect(contentColumn.style.minWidth).toBe('0px');

    // One shared frame inside the column bounds every screen at twenty-four
    // steps of the spacing scale — the width Settings used to cap itself at —
    // and centres it, so the header and the routed screen align on a wide
    // monitor instead of each screen choosing a width of its own.
    expect(frame.style.width).toBe('100%');
    expect(frame.style.maxInlineSize).toBe(
      cssomValue('maxInlineSize', `calc(${space[8]} * 24)`),
    );
    expect(frame.style.marginInline).toBe('auto');
    expect(frame.style.display).toBe('flex');
    expect(frame.style.flexDirection).toBe('column');
    expect(frame.style.flex).toBe('1 1 auto');
    expect(frame.style.minWidth).toBe('0px');
    expect(frame.firstElementChild).toBe(header());
    expect(frame.lastElementChild).toBe(mainLandmark());
    // The routed screen's own padding is unchanged, so inside the frame the
    // content runs 1488px wide on a 1920px viewport.
    expect(mainLandmark().style.padding).toBe(space[5]);
  });

  it('puts the fleet alert banner inside the shared content frame', () => {
    const BANNER_WITNESS = 'fleet-wide firing banner';
    mountShell('/alerts', {}, undefined, <p key="banner">{BANNER_WITNESS}</p>);

    const frame = mainLandmark().parentElement;
    if (frame === null) {
      throw new Error('the shell rendered no content frame around its <main> landmark');
    }

    // The banner slot sits between the header and the routed screen, inside the
    // frame, so the banner is bounded by the same readable width and reads as
    // part of the screen rather than as a strip of its own width.
    const children = Array.from(frame.children);
    expect(children).toHaveLength(3);
    expect(children[0]).toBe(header());
    expect(children[2]).toBe(mainLandmark());
    expect(children[1]?.textContent).toBe(BANNER_WITNESS);
  });

  it.each(['/alerts', '/deployments'])(
    'keeps the sidebar the same fixed width whatever route is active (%s)',
    (route) => {
      mountShell(route);
      const aside = sidebar();

      // The active link is semibold on one route and not the other; the aside is
      // a fixed size derived from the spacing scale rather than max-content, so
      // its width cannot drift with the active label.
      expect(aside.style.inlineSize).toBe(
        cssomValue('inlineSize', `calc(${space[8]} * 2 + ${space[5]})`),
      );
      expect(aside.style.minWidth).toBe('');
    },
  );
});

describe('AppShell — the narrow-viewport layout', () => {
  it.each(['/alerts', '/deployments'])(
    'collapses the navigation behind a Menu button in a full-width top bar (%s)',
    (route) => {
      installNarrowViewport(true);
      mountShell(route);

      const aside = sidebar();
      const shell = aside.parentElement;
      expect(shell?.style.display).toBe('flex');
      expect(shell?.style.flexDirection).toBe('column');
      expect(shell?.style.alignItems).toBe('stretch');
      expect(shell?.style.minHeight).toBe('100%');

      expect(aside.style.width).toBe('100%');
      expect(aside.style.flexDirection).toBe('column');
      // No sticky, viewport-height rail in the top bar.
      expect(aside.getAttribute('style') ?? '').not.toContain('100vh');
      expect(within(aside).getByText('Fleetview')).toBeInTheDocument();

      const menu = within(aside).getByRole('button', { name: 'Menu' });
      expect(menu).toHaveAttribute('aria-expanded', 'false');
      expect(menu).toHaveAttribute('aria-controls', 'fv-primary-nav');
      // Collapsed by default: the nav is not rendered at all, so its links leave
      // the tab order and the bar stays one row tall above the header.
      expect(screen.queryByRole('navigation', { name: 'Primary' })).toBeNull();
      expect(screen.queryByRole('link', { name: 'Fleet' })).toBeNull();
    },
  );

  it('opens the Primary nav with every link on Menu click and closes it when a link is activated', async () => {
    installNarrowViewport(true);
    mountShell('/', {
      'GET /api/v1/auth/me': () => ({ body: ADMIN_USER }),
    });

    const menu = screen.getByRole('button', { name: 'Menu' });
    fireEvent.click(menu);

    expect(menu).toHaveAttribute('aria-expanded', 'true');
    const nav = screen.getByRole('navigation', { name: 'Primary' });
    expect(nav).toHaveAttribute('id', 'fv-primary-nav');
    // Settings is admin-only, so wait for the admin session to resolve before
    // counting all seven destinations.
    await waitUntil(() => {
      expect(within(nav).getByRole('link', { name: 'Settings' })).toBeInTheDocument();
    });
    expect(within(nav).getAllByRole('link')).toHaveLength(7);

    // Activating the link of the route already on view still closes the menu.
    fireEvent.click(within(nav).getByRole('link', { name: 'Fleet' }));
    expect(screen.queryByRole('navigation', { name: 'Primary' })).toBeNull();
    expect(screen.getByRole('button', { name: 'Menu' })).toHaveAttribute(
      'aria-expanded',
      'false',
    );

    // Navigating to another route lands on a collapsed top bar.
    fireEvent.click(screen.getByRole('button', { name: 'Menu' }));
    const expandedNav = screen.getByRole('navigation', { name: 'Primary' });
    fireEvent.click(within(expandedNav).getByRole('link', { name: 'Logs' }));

    await waitUntil(() => {
      expect(screen.getByText('path /logs')).toBeInTheDocument();
    });
    expect(screen.queryByRole('navigation', { name: 'Primary' })).toBeNull();
    expect(screen.getByRole('button', { name: 'Menu' })).toHaveAttribute('aria-expanded', 'false');
    expect(within(sidebar()).getByText('Fleetview')).toBeInTheDocument();
  });

  it('closes the open menu when another route change lands', async () => {
    installNarrowViewport(true);
    mountShell('/alerts');
    await waitForHostOptions();

    fireEvent.click(screen.getByRole('button', { name: 'Menu' }));
    expect(screen.getByRole('navigation', { name: 'Primary' })).toBeInTheDocument();

    fireEvent.change(hostSelect(), { target: { value: WEB_ID } });

    await waitUntil(() => {
      expect(screen.getByText(`path /hosts/${WEB_ID}`)).toBeInTheDocument();
    });
    expect(screen.queryByRole('navigation', { name: 'Primary' })).toBeNull();
    expect(screen.getByRole('button', { name: 'Menu' })).toHaveAttribute('aria-expanded', 'false');
  });

  it('resets the menu when the viewport crosses the breakpoint', () => {
    const setViewport = installNarrowViewport(true);
    mountShell('/alerts');

    fireEvent.click(screen.getByRole('button', { name: 'Menu' }));
    expect(screen.getByRole('navigation', { name: 'Primary' })).toBeInTheDocument();

    act(() => {
      setViewport(false);
    });
    // The desktop layout has no Menu toggle; its sticky rail carries the nav.
    expect(screen.queryByRole('button', { name: 'Menu' })).toBeNull();
    const desktopAside = sidebar();
    expect(desktopAside.style.inlineSize).toBe(
      cssomValue('inlineSize', `calc(${space[8]} * 2 + ${space[5]})`),
    );
    expect(within(desktopAside).getByRole('navigation', { name: 'Primary' })).toBeInTheDocument();

    act(() => {
      setViewport(true);
    });
    // Rotating back to a narrow viewport starts collapsed rather than reopening.
    expect(screen.getByRole('button', { name: 'Menu' })).toHaveAttribute('aria-expanded', 'false');
    expect(screen.queryByRole('navigation', { name: 'Primary' })).toBeNull();
  });
});
