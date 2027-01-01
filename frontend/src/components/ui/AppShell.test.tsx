/**
 * Behavioural tests for `AppShell.tsx` — the frame around every signed-in
 * screen (plan 0.6.2, 0.7.5, 0.14.2).
 *
 * The shell owns the one piece of chrome every route shares, so the cases below
 * pin the four contracts the shell carries for the whole application:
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
 *   nothing.
 * - The layout wraps rather than squeezing. The shell is a wrapping flex row
 *   whose content column asks for a basis derived from the spacing scale, so a
 *   narrow viewport gives the content a full-width line of its own, and the
 *   sticky viewport-height rail lives inside the sidebar column rather than
 *   being the column, so the stacked sidebar takes only its own height.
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

import type { AuthUser, HostSummary, StreamEnvelope } from '../../api/types';
import { resetAuthForTests } from '../../hooks/useAuth';
import { resetStreamForTests, useStream } from '../../hooks/useStream';
import { createFetchStub, installWebSocketFake, renderWithProviders } from '../../test/render';
import type { FetchStub, FetchStubHandlers, WebSocketFakeRegistry } from '../../test/render';
import { spacePx, zIndex } from '../../theme';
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

/**
 * The signed-in identity. Both halves of the address are assembled at run time
 * so no secret scanner reads the fixture as a credential.
 */
const OPERATOR: AuthUser = {
  id: 1,
  email: ['operator', 'fleetview.local'].join('@'),
  role: 'operator',
};

/** The one-use ticket the stubbed `POST /api/v1/stream/tickets` hands back. */
const STREAM_TICKET = { ticket: 'stream-ticket-1', expires_at: '2026-05-04T10:16:30Z' };

/** One `HostSummary` row for the stubbed fleet list. */
function hostSummary(id: string, name: string): HostSummary {
  return {
    id,
    name,
    status: 'up',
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

/** Wording the shell owns, asserted verbatim so a reworded notice fails its case. */
const CONNECTING_MESSAGE = 'Connecting live updates…';
const RECONNECTING_MESSAGE = 'Live updates disconnected — reconnecting…';
const TICKET_REJECTED_MESSAGE = 'Your stream ticket was rejected — sign in again.';

/**
 * The sentence a socket the server closed for good used to leave in the header.
 * A `1000` close is the server's, not the session's, so the shell must never
 * render it for a signed-in session (plan 0.4.5, plan 0.7.3).
 */
const RETIRED_STOPPED_MESSAGE = 'Live updates stopped — reload the page to reconnect.';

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
 * a case that needs a second stream consumer inside the shell.
 */
function mountShell(
  route: string,
  handlers: FetchStubHandlers = {},
  extra?: ReactNode,
): ShellHarness {
  const fetchStub = createFetchStub({ ...sessionHandlers(), ...handlers });
  fetchStub.install();
  const socketRegistry = installWebSocketFake();
  const { queryClient, unmount } = renderWithProviders(
    <>
      <AppShell>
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
  return screen.getByRole('combobox', { name: 'Host' });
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

    expect(screen.getByRole('combobox', { name: 'Host' })).toBeInTheDocument();
    // Both controls are applied by the screens that own them (`GET /hosts?label=`
    // on the fleet overview, a client-side host search in its table), so a
    // header copy would be a field whose value nothing consumes.
    expect(screen.queryByRole('combobox', { name: 'Label' })).toBeNull();
    expect(screen.queryByRole('searchbox')).toBeNull();
    expect(screen.queryByRole('textbox')).toBeNull();
    expect(within(header()).getAllByRole('combobox')).toHaveLength(1);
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
    // sentence that told the operator to reload the page is gone for good.
    expect(within(header()).queryByRole('alert')).toBeNull();
    expect(within(header()).queryByText(RETIRED_STOPPED_MESSAGE)).toBeNull();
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
    // A path the route table's catch-all serves has no screen of its own to
    // name, so the title is the bare product name.
    { route: '/not-a-screen/deeper', title: INDEX_TITLE },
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
 * The layout: a wrapping shell with a sticky rail inside the sidebar
 * ========================================================================== */

describe('AppShell — the shell layout', () => {
  it('wraps the content column onto its own line and keeps the sticky rail inside the aside', () => {
    mountShell('/settings');

    const contentColumn = mainLandmark().parentElement;
    const shell = contentColumn?.parentElement ?? null;
    if (contentColumn === null || shell === null) {
      throw new Error('the shell rendered no content column around its <main> landmark');
    }

    // jsdom performs no layout, so the wrap is asserted where it is produced: a
    // wrapping flex row whose content column asks for a basis derived from the
    // spacing scale. Eight 64px steps (512) plus the sidebar's own width no
    // longer fits a narrow viewport, which is what moves the content onto a
    // full-width line of its own instead of squeezing it beside the sidebar.
    expect(shell.style.display).toBe('flex');
    expect(shell.style.flexWrap).toBe('wrap');
    expect(shell.style.alignItems).toBe('stretch');
    expect(shell.style.alignContent).toBe('flex-start');
    expect(shell.style.position).toBe('relative');
    expect(contentColumn.style.flexBasis).toBe(`${String(spacePx[8] * 8)}px`);
    expect(contentColumn.style.flexGrow).toBe('1');
    expect(contentColumn.style.flexShrink).toBe('1');

    const aside = screen.getByRole('complementary');
    // The sticky, viewport-height rail is inside the aside rather than being the
    // aside itself: the column has to stretch to the shell row's height while it
    // stands beside the content (the rail's travel range) and to take only its
    // own height once the content has wrapped below it, so a rail sized to the
    // viewport would leave the stacked sidebar a viewport tall.
    expect(aside.children).toHaveLength(1);
    expect(aside.getAttribute('style') ?? '').not.toContain('100vh');
    const rail = aside.firstElementChild as HTMLElement;
    expect(rail.style.position).toBe('sticky');
    expect(rail.style.top).toBe('0px');
    expect(rail.style.zIndex).toBe(String(zIndex.sticky));
    expect(rail.style.maxHeight).toBe('100vh');
    expect(rail.style.overflowY).toBe('auto');
    // The rail carries the brand and the one primary navigation landmark, so the
    // landmark's accessible name and its keyboard path survive the wrapper.
    expect(within(rail).getByRole('navigation', { name: 'Primary' })).toBeInTheDocument();
    expect(within(rail).getByText('Fleetview')).toBeInTheDocument();
  });
});
