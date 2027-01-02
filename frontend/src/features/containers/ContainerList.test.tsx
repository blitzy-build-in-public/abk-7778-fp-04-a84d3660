/**
 * Behavioural tests for one host's container inventory (`ContainerList.tsx`) —
 * the failure states the surface distinguishes (AAP 0.7.5, 0.14.1) and the
 * operator role gate on the image-pull form (AAP 0.7.3).
 *
 * The control plane separates two causes behind `runtime unavailable`: the host
 * has no agent channel (`agent_offline`) and the Docker daemon behind the agent
 * cannot be reached (`agent_error`, `runtime_unavailable`). The panel and the
 * pull card are one surface, so both must name the cause that was observed —
 * the defect pinned here was the pull card's note reading "The host's agent is
 * not connected" beside a panel that said the daemon could not be reached.
 *
 * The table's scroll region is pinned the same way: `Table` owns the focusable
 * horizontal scroller, so this screen adds none of its own and the region's
 * focus ring is never clipped by a wrapper above it.
 *
 * The layout's fold is pinned the same way (finding HOSTOPS-F02). The box the
 * table is drawn in is measured with a `ResizeObserver` the case fires itself,
 * so the seven-column table — ACTIONS header included, pinned to the scroller's
 * trailing edge — is asserted while the box is unmeasured and at the
 * breakpoint, and the one `Container` column is asserted at the 279 px a 375 px
 * viewport leaves inside the card: the state badge, the labelled facts and the
 * row's controls all present, with no cell pinned over another (AAP 0.7.5).
 *
 * A failed read that holds no rows is pinned the same way: it is not polled
 * while the failure stands, and when the operator's Retry fetches it again
 * query-core clears the error and reports `pending` while it fetches a query
 * with no data, so one case holds that retry's answer open and asserts the
 * `runtime unavailable` state, the absent loading table and the inert pull
 * form survive the whole request, and that the first success restores the 15 s
 * poll (AAP 0.4.5, 0.7.5, 0.14.1).
 *
 * Both ways out of that failure are pinned. The operator's Retry re-reads on
 * demand; and, with no click at all, the first host report after the failure
 * does too — the panel observes the `last_report_at` of the `['host', id]`
 * entry the host-detail route already polls, so a host row rewritten with the
 * same receipt re-arms nothing, a new receipt issues the read again, the panel
 * clears, the row appears and the 15 s poll is back (AAP 0.4.5, 0.7.5, 0.14.1).
 *
 * Determinism (AAP 0.14.2): each case installs its own fetch stub through
 * `test/render.tsx` and renders through `renderWithProviders`, so no query
 * cache, no route entry and no handler table outlives it; the auth store the
 * row controls gate on is reset around every case, and no clock is read.
 */
import { act, fireEvent, screen, within } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { queryKeys } from '../../api/queries';
import type {
  AuthUser,
  Container,
  HostDetailResponse,
  HostStatus,
  HostSummary,
} from '../../api/types';
import { resetAuthForTests } from '../../hooks/useAuth';
import { createFetchStub, renderWithProviders, seedSessionHint } from '../../test/render';
import type { FetchStub, FetchStubHandlers, StubHandler, StubResponse } from '../../test/render';
import { CONTAINER_LIST_COMPACT_BREAKPOINT_PX, ContainerList } from './ContainerList';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** The host the inventory belongs to: a ULID, as `hosts.id` is. */
const HOST_ID = '01J9Z0HOST0000000000000001';

/** The handler key and the path the inventory endpoint answers on (AAP 0.7.3). */
const CONTAINERS_HANDLER_KEY = 'GET /api/v1/hosts/:id/containers';
const CONTAINERS_PATH = '/api/v1/hosts/:id/containers';

/**
 * The host-detail path the host-detail route polls every 15 s. This screen
 * only observes that read's cache entry, so a case asserts nothing is fetched
 * here.
 */
const HOST_DETAIL_PATH = '/api/v1/hosts/:id';

/** The label of the pull form's one control and of its submit primitive. */
const PULL_INPUT_LABEL = 'Image reference';
const PULL_SUBMIT_LABEL = 'Pull image';

/** A reference that passes the form's grammar, so only the inert state can stop it. */
const REFERENCE = 'nginx:1.27';

/** The signed-in operator the row controls gate on. */
const OPERATOR: AuthUser = { id: 7, email: 'operator@fleetview.local', role: 'operator' };

/** The signed-in viewer: read-only, so the pull form is withheld and the gate says why. */
const VIEWER: AuthUser = { id: 8, email: 'viewer@fleetview.local', role: 'viewer' };

/** The reason `RoleGate` renders in place of a control the signed-in role may not use. */
const OPERATOR_REASON = 'Requires the operator role';

/** One running container, as `GET /hosts/{id}/containers` reports it. */
const CONTAINER: Container = {
  id: 'c0n71a1ner00000000000001',
  name: 'fleetview-edge',
  image: 'nginx:1.27',
  state: 'running',
  status: 'Up 4 minutes',
  ports: [],
  labels: {},
};

/**
 * A container carrying every fact the wide table's columns show — a reference
 * with a digest, a published port, an uptime and a label — so a width case can
 * assert that the folded column still shows them all.
 */
const DIGEST = 'sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef';
const DETAILED_CONTAINER: Container = {
  id: 'c0n71a1ner00000000000002',
  name: 'payment-gateway',
  image: `ghcr.io/fleetview/payment-gateway:1.4.0@${DIGEST}`,
  state: 'running',
  status: 'Up 4 minutes',
  ports: [{ private_port: 8080, public_port: 18080, type: 'tcp', ip: '0.0.0.0' }],
  labels: { 'fleetview.host': 'sim-host-b' },
};

/** The image digest as the table shows it: `sha256:` plus its first twelve hex characters. */
const SHORT_DIGEST = 'sha256:0123456789ab';

/**
 * Two successive receipts on the host row (`hosts.last_report_at`), one report
 * interval apart (AAP 0.4.2). A new receipt on the `['host', id]` entry the
 * host-detail route polls is the recovery signal a failed read re-arms on.
 */
const REPORT_T0 = '2026-05-04T10:15:00.000Z';
const REPORT_T1 = '2026-05-04T10:15:30.000Z';

/**
 * The `['host', id]` entry (`GET /api/v1/hosts/{id}`, AAP 0.7.3) for a case
 * that writes the host row into the cache, at a chosen `last_report_at` and
 * lifecycle status.
 */
function hostDetailWith(
  lastReportAt: string | null,
  status: HostStatus = 'up',
): HostDetailResponse {
  const host: HostSummary = {
    id: HOST_ID,
    name: 'sim-host-b',
    status,
    last_report_at: lastReportAt,
    report_interval_seconds: 30,
    clock_offset_ms: 0,
    agent_version: '1.0.0',
    token_last_four: null,
    token_created_at: null,
    token_revoked_at: null,
    open_alerts: 0,
    labels: {},
  };
  return {
    host,
    counts: { open_alerts: 0, services: 0, deployments: 0, log_sources: 0 },
    latest_metrics: {
      collected_at: lastReportAt,
      cpu_percent: null,
      mem_percent: null,
      disk_percent: null,
      net_recv_bps: null,
      net_sent_bps: null,
    },
  };
}

/**
 * The caption the inventory table carries, and the accessible name the
 * primitive's scroll region takes from it (`Table.tsx`).
 */
const TABLE_CAPTION = 'Containers on this host';
const SCROLL_REGION_NAME = `Scrollable table: ${TABLE_CAPTION}`;

/** The seven column headings of the wide table, in document order. */
const WIDE_HEADERS = ['Name', 'State', 'Image', 'Ports', 'Uptime', 'Labels', 'Actions'];

/** The one column heading of the compact layout. */
const COMPACT_HEADERS = ['Container'];

/**
 * The two boxes the width cases measure: the 1032 px card body a 1280 px
 * viewport leaves, and the 279 px a 375 px viewport leaves at the narrowest
 * supported width (finding HOSTOPS-F02).
 */
const WIDE_BOX_WIDTH = 1032;
const NARROW_BOX_WIDTH = 279;

/**
 * The two causes, as the panel above the table states them and as the pull
 * card's note beside the control states the same cause (AAP 0.7.5).
 */
const AGENT_OFFLINE_PANEL =
  "Runtime unavailable — this host's agent is not connected, so container state cannot be read.";
const DAEMON_UNREACHABLE_PANEL =
  'Runtime unavailable — the Docker daemon on this host could not be reached.';
const AGENT_OFFLINE_PULL_REASON = "The host's agent is not connected";
const DAEMON_UNREACHABLE_PULL_REASON = "The host's Docker daemon could not be reached";

/**
 * The availability codes the control plane can answer the inventory with, the
 * panel sentence each earns and the causes each must leave off the pull card.
 * `agent_error` and `runtime_unavailable` differ only in the code they carry,
 * so they share one table of cases.
 */
const FAILURE_CASES = [
  {
    code: 'agent_offline',
    status: 503,
    panel: AGENT_OFFLINE_PANEL,
    pullReason: AGENT_OFFLINE_PULL_REASON,
    otherReason: DAEMON_UNREACHABLE_PULL_REASON,
  },
  {
    code: 'runtime_unavailable',
    status: 503,
    panel: DAEMON_UNREACHABLE_PANEL,
    pullReason: DAEMON_UNREACHABLE_PULL_REASON,
    otherReason: AGENT_OFFLINE_PULL_REASON,
  },
  {
    code: 'agent_error',
    status: 502,
    panel: DAEMON_UNREACHABLE_PANEL,
    pullReason: DAEMON_UNREACHABLE_PULL_REASON,
    otherReason: AGENT_OFFLINE_PULL_REASON,
  },
] as const;

/* ============================================================================
 * Harness
 * ========================================================================== */

/** The uniform error envelope the API sends on a non-2xx response (AAP 0.7.3). */
function errorEnvelope(code: string, message: string): object {
  return { error: { code, message, details: {} } };
}

/** Answers the session bootstrap the row controls' role gate triggers. */
const SESSION_HANDLERS: FetchStubHandlers = {
  'POST /api/v1/auth/refresh': () => ({
    body: { access_token: 'test-access-token', expires_in: 900 },
  }),
  'GET /api/v1/auth/me': () => ({ body: OPERATOR }),
};

/**
 * Installs a fetch stub with the session handlers plus the case's inventory
 * answer. `user` is the identity `GET /api/v1/auth/me` reports, which is what
 * the role gates resolve against; it defaults to the operator. The inventory
 * handler may hold its answer open (`StubHandler` returns a promise), which is
 * how a case observes the screen while a retry is in flight.
 */
function installStub(inventory: StubHandler, user: AuthUser = OPERATOR): FetchStub {
  const stub = createFetchStub({
    ...SESSION_HANDLERS,
    'GET /api/v1/auth/me': () => ({ body: user }),
    [CONTAINERS_HANDLER_KEY]: inventory,
  });
  stub.install();
  return stub;
}

/** One inventory answer the case decides when to send. */
interface HeldResponse {
  /** Handed back to the stub, which awaits it before it builds a `Response`. */
  readonly promise: Promise<StubResponse>;
  /** Sends the answer, letting the in-flight request finish. */
  readonly release: (response: StubResponse) => void;
}

/** Builds a response the case releases when it has finished asserting. */
function holdResponse(): HeldResponse {
  let send: ((response: StubResponse) => void) | null = null;
  const promise = new Promise<StubResponse>((resolve) => {
    send = resolve;
  });
  return {
    promise,
    release: (response: StubResponse): void => {
      send?.(response);
    },
  };
}

/**
 * Let the promise chains a case started settle, and run the zero-delay
 * `setTimeout` TanStack Query schedules its notifications with: the fake clock
 * runs a timer scheduled at the current instant only once it moves past it, so
 * the advance is one millisecond rather than none, and the flush leaves the
 * 15 s cadence untouched (AAP 0.14.2).
 */
async function settle(): Promise<void> {
  await act(async () => {
    await vi.advanceTimersByTimeAsync(1);
  });
}

/**
 * Poll `assert` across those advances until it stops throwing, so a case waits
 * for the state it describes rather than for a duration. The assertion's own
 * failure is re-thrown once the passes run out.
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

/**
 * Every element between `element` and the render root that holds it, the root
 * itself excluded: the boxes a screen could have wrapped around the region.
 */
function ancestorsBetween(element: HTMLElement, root: HTMLElement): HTMLElement[] {
  const ancestors: HTMLElement[] = [];
  for (let node = element.parentElement; node !== null && node !== root; node = node.parentElement) {
    ancestors.push(node);
  }
  return ancestors;
}

/** The headings of the inventory table, in document order. */
function headersOf(container: HTMLElement): (string | null)[] {
  const table = within(container).getByRole('table', { name: TABLE_CAPTION });
  return within(table)
    .getAllByRole('columnheader')
    .map((cell) => cell.textContent);
}

/** A ResizeObserver the case drives itself, so the measured width is explicit. */
interface ControlledResizeObserver {
  /** Delivers one content-box width to every callback the table registered. */
  resize(width: number): void;
}

/**
 * Replaces the global ResizeObserver with one that never fires on its own: the
 * case decides which width the table measures, so the wide and compact layouts
 * are asserted against a box it chose instead of one the harness reported.
 */
function installControlledResizeObserver(): ControlledResizeObserver {
  const callbacks: ResizeObserverCallback[] = [];

  class Observer implements ResizeObserver {
    constructor(callback: ResizeObserverCallback) {
      callbacks.push(callback);
    }

    observe(): void {
      // Notifications are fired by the case, not on observe.
    }

    unobserve(): void {
      // Nothing to release.
    }

    disconnect(): void {
      // Nothing to release.
    }
  }

  vi.stubGlobal('ResizeObserver', Observer);

  return {
    resize(width: number): void {
      const entry = {
        contentRect: { width, height: 0, top: 0, left: 0, right: width, x: 0, y: 0 },
      } as unknown as ResizeObserverEntry;
      for (const callback of callbacks) {
        callback([entry], {} as ResizeObserver);
      }
    },
  };
}

beforeEach(() => {
  resetAuthForTests();
  seedSessionHint();
});

afterEach(() => {
  resetAuthForTests();
  // The stub is installed with `vi.stubGlobal`, so removing it here keeps a
  // later case from answering through this one's handler table.
  vi.unstubAllGlobals();
});

/* ============================================================================
 * Failure states: one cause, stated twice in agreement
 * ========================================================================== */

describe('ContainerList: the pull card states the cause the panel states', () => {
  it.each(FAILURE_CASES)(
    'states the cause of $code in the panel and in the pull card',
    async ({ code, status, panel, pullReason, otherReason }) => {
      installStub(() => ({ status, body: errorEnvelope(code, 'The daemon could not be asked.') }));

      renderWithProviders(<ContainerList hostId={HOST_ID} />);

      // The panel reports the failure. With no rows on screen the read is the
      // whole body, so the sentence arrives through `StateMessage`.
      expect(await screen.findByText(panel)).toBeInTheDocument();

      // The pull card states the same cause: visible hint, control title and
      // description, with the form's controls inert. The form sits behind the
      // operator gate, so it arrives once the session has resolved, which is a
      // later answer than the inventory's.
      const submitButton = await screen.findByRole('button', { name: PULL_SUBMIT_LABEL });
      expect(screen.getByLabelText(PULL_INPUT_LABEL)).toBeDisabled();
      expect(submitButton).toBeDisabled();
      expect(screen.getByText(pullReason)).toBeVisible();
      expect(submitButton).toHaveAttribute('title', pullReason);
      expect(submitButton).toHaveAccessibleDescription(pullReason);
      // The other cause appears nowhere on the screen.
      expect(screen.queryByText(otherReason)).toBeNull();
    },
  );

  it('leaves the pull form usable when the inventory reads cleanly', async () => {
    const stub = installStub(() => ({ body: [CONTAINER] }));

    renderWithProviders(<ContainerList hostId={HOST_ID} />);

    expect(await screen.findByText('fleetview-edge')).toBeInTheDocument();

    // No cause was reported, so nothing disables the form: a reference typed in
    // can be pulled (AAP 0.10.2 row 3). The gate mounts the form only after the
    // session resolves, so the await is part of reaching it.
    const input = await screen.findByLabelText(PULL_INPUT_LABEL);
    expect(input).toBeEnabled();
    fireEvent.change(input, { target: { value: REFERENCE } });
    expect(screen.getByRole('button', { name: PULL_SUBMIT_LABEL })).toBeEnabled();
    expect(stub.callsFor('GET', CONTAINERS_PATH).length).toBeGreaterThan(0);
  });

  it('keeps the pull form usable for a failure that is not about the runtime', async () => {
    // A fault the runtime's availability says nothing about: the panel reports
    // the server's own message and the pull card stays ready, because the host
    // has not been shown unable to take a pull.
    const failure = 'The container list could not be assembled.';
    installStub(() => ({ status: 500, body: errorEnvelope('internal_error', failure) }));

    renderWithProviders(<ContainerList hostId={HOST_ID} />);

    expect(await screen.findByText(failure)).toBeInTheDocument();
    // Behind the operator gate, so the form is awaited rather than queried.
    expect(await screen.findByLabelText(PULL_INPUT_LABEL)).toBeEnabled();
    expect(screen.queryByText(AGENT_OFFLINE_PULL_REASON)).toBeNull();
    expect(screen.queryByText(DAEMON_UNREACHABLE_PULL_REASON)).toBeNull();
  });
});

/* ============================================================================
 * Role gate: the pull form is an operator control
 * ========================================================================== */

describe('ContainerList: the image-pull form is gated to operator and above', () => {
  it('gives a viewer the role reason instead of the pull form, and still lists the inventory', async () => {
    // `GET /hosts/{id}/containers` is viewer+, so the table stays readable; the
    // pull is operator+ (AAP 0.7.3), so its mount is gated.
    const stub = installStub(() => ({ body: [CONTAINER] }), VIEWER);

    renderWithProviders(<ContainerList hostId={HOST_ID} />);

    // The inventory renders for a viewer, row and table alike.
    expect(await screen.findByText('fleetview-edge')).toBeInTheDocument();
    expect(screen.getByRole('table')).toBeInTheDocument();

    // The gate names the role the pull needs; no control answers a 403. The
    // row's own action cell is the one other place a viewer reads the same
    // reason, so the screen carries it once per gated operator surface: the row
    // actions and the pull form.
    const reasons = await screen.findAllByText(OPERATOR_REASON);
    expect(reasons).toHaveLength(2);
    for (const reason of reasons) {
      expect(reason).toHaveAttribute('role', 'status');
    }
    expect(screen.queryByLabelText(PULL_INPUT_LABEL)).toBeNull();
    expect(screen.queryByRole('button', { name: PULL_SUBMIT_LABEL })).toBeNull();
    expect(stub.callsFor('POST', '/api/v1/hosts/:id/images/pull')).toHaveLength(0);
  });
});

/* ============================================================================
 * Scroll region: the table primitive owns the only one
 * ========================================================================== */

describe('ContainerList: the table primitive owns the only horizontal scroll region', () => {
  it('leaves the sideways scrolling to the primitive region, with no wrapper above it', async () => {
    installStub(() => ({ body: [CONTAINER] }));

    const { container } = renderWithProviders(<ContainerList hostId={HOST_ID} />);
    expect(await screen.findByText('fleetview-edge')).toBeInTheDocument();

    // The primitive's region is the table's scroller: a tab stop named from the
    // caption, and the box the `<table>` itself sits in.
    const region = screen.getByRole('region', { name: SCROLL_REGION_NAME });
    expect(region).toHaveAttribute('tabindex', '0');
    expect(region.style.overflowX).toBe('auto');
    expect(region.contains(screen.getByRole('table'))).toBe(true);

    // It is the only element on the screen that scrolls sideways. A wrapper of
    // the screen's own would be a second scroll container, nesting the region
    // inside it.
    const scrollers = Array.from(container.querySelectorAll<HTMLElement>('*')).filter(
      (element) => element.style.overflowX === 'auto',
    );
    expect(scrollers).toHaveLength(1);
    expect(scrollers[0]).toBe(region);

    // No ancestor of the region, up to the rendered root, scrolls sideways by
    // any other means: such a box clips the region's focus ring away.
    const ancestorOverflow = ancestorsBetween(region, container).map(
      (ancestor) => window.getComputedStyle(ancestor).overflowX,
    );
    expect(ancestorOverflow).not.toContain('auto');
  });
});

/* ============================================================================
 * Width: the table folds into one column below the breakpoint
 * ========================================================================== */

describe('ContainerList: the inventory folds into one stacked column at a narrow width', () => {
  it('draws the seven-column table with the ACTIONS column pinned while the box is unmeasured', async () => {
    // The observer is installed and never fired: the box has reported no width
    // yet, which is the first paint and a host without ResizeObserver alike.
    installControlledResizeObserver();
    installStub(() => ({ body: [DETAILED_CONTAINER] }));

    const { container } = renderWithProviders(<ContainerList hostId={HOST_ID} />);
    expect(await screen.findByText('payment-gateway')).toBeInTheDocument();

    expect(headersOf(container)).toEqual(WIDE_HEADERS);

    // The wide table's ACTIONS header is the pinned cell: sticky to the
    // scroller's trailing edge, which is what keeps the controls on screen
    // above the breakpoint (plan 0.7.5).
    const actionsHeader = screen.getByRole('columnheader', { name: 'Actions' });
    expect(actionsHeader.style.position).toBe('sticky');
    expect(actionsHeader.style.right).toBe('0px');
  });

  it('folds each row into one stacked column with its state readable at 375 px', async () => {
    const observer = installControlledResizeObserver();
    installStub(() => ({ body: [DETAILED_CONTAINER] }));

    const { container } = renderWithProviders(<ContainerList hostId={HOST_ID} />);
    expect(await screen.findByText('payment-gateway')).toBeInTheDocument();

    act(() => {
      observer.resize(NARROW_BOX_WIDTH);
    });

    // One column, and nothing pinned over it: no header or body cell is
    // sticky, so the STATE cell can no longer be covered by an ACTIONS cell at
    // rest (finding HOSTOPS-F02).
    expect(headersOf(container)).toEqual(COMPACT_HEADERS);
    const cells = [...screen.getAllByRole('columnheader'), ...screen.getAllByRole('cell')];
    expect(cells.length).toBeGreaterThan(1);
    for (const cell of cells) {
      expect(cell.style.position).not.toBe('sticky');
      expect(cell.style.right).not.toBe('0px');
    }

    // The state badge is on screen, in the row itself.
    expect(screen.getByText('running')).toBeInTheDocument();

    // Every fact the wide columns carried is still there, under the wide
    // table's own column wording as its label.
    for (const label of ['Image', 'Ports', 'Uptime', 'Labels']) {
      expect(screen.getByText(label)).toBeInTheDocument();
    }
    expect(screen.getByText('ghcr.io/fleetview/payment-gateway:1.4.0')).toBeInTheDocument();
    expect(screen.getByText(SHORT_DIGEST)).toBeInTheDocument();
    expect(screen.getByText(SHORT_DIGEST)).toHaveAttribute('title', DIGEST);
    expect(screen.getByText('0.0.0.0:18080→8080/tcp')).toBeInTheDocument();
    expect(screen.getByText('4 minutes')).toBeInTheDocument();
    expect(screen.getByText('fleetview.host=sim-host-b')).toBeInTheDocument();

    // The row's controls survive the fold behind the same operator gate, with
    // the same accessible names.
    expect(await screen.findByRole('button', { name: 'Start payment-gateway' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Stop' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Restart' })).toBeInTheDocument();
    expect(
      screen.getByRole('button', { name: 'View logs for payment-gateway' }),
    ).toBeInTheDocument();
  });

  it('keeps the seven-column table at the breakpoint and returns to it when the box grows', async () => {
    const observer = installControlledResizeObserver();
    installStub(() => ({ body: [DETAILED_CONTAINER] }));

    const { container } = renderWithProviders(<ContainerList hostId={HOST_ID} />);
    expect(await screen.findByText('payment-gateway')).toBeInTheDocument();

    // One pixel below the breakpoint folds; the breakpoint itself does not, and
    // a wide card is the table it always was — ACTIONS header pinned included.
    act(() => {
      observer.resize(CONTAINER_LIST_COMPACT_BREAKPOINT_PX - 1);
    });
    expect(headersOf(container)).toEqual(COMPACT_HEADERS);

    act(() => {
      observer.resize(CONTAINER_LIST_COMPACT_BREAKPOINT_PX);
    });
    expect(headersOf(container)).toEqual(WIDE_HEADERS);

    act(() => {
      observer.resize(WIDE_BOX_WIDTH);
    });
    expect(headersOf(container)).toEqual(WIDE_HEADERS);
    const actionsHeader = screen.getByRole('columnheader', { name: 'Actions' });
    expect(actionsHeader.style.position).toBe('sticky');
    expect(actionsHeader.style.right).toBe('0px');
  });
});

/* ============================================================================
 * A failed read is not polled, and keeps its state while Retry is in flight
 * ========================================================================== */

/** The inventory poll cadence `useContainers` carries while the read is live (AAP 0.4.5). */
const CONTAINER_POLL_MS = 15_000;

describe('ContainerList: a failed read stays on screen while its retry is in flight', () => {
  beforeEach(() => {
    // AAP 0.14.2: no wall clock. The 15 s poll starts only when a case advances
    // the fake clock, and the answer a case holds open pins the in-flight state.
    vi.useFakeTimers();
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it('does not poll a failed read, keeps it through Retry, and resumes on success', async () => {
    const held = holdResponse();
    let reads = 0;
    const stub = installStub(() => {
      reads += 1;
      if (reads === 1) {
        return { status: 503, body: errorEnvelope('agent_offline', 'The agent is not connected.') };
      }
      // The operator's Retry: the case decides when the answer arrives.
      return reads === 2 ? held.promise : { body: [CONTAINER] };
    });

    renderWithProviders(<ContainerList hostId={HOST_ID} />);

    // The first read fails: the panel states the cause and the pull form is
    // inert for the same reason (AAP 0.7.5).
    await waitUntil(() => {
      expect(screen.getByText(AGENT_OFFLINE_PANEL)).toBeInTheDocument();
    });
    await waitUntil(() => {
      expect(screen.getByLabelText(PULL_INPUT_LABEL)).toBeDisabled();
      expect(screen.getByText(AGENT_OFFLINE_PULL_REASON)).toBeVisible();
    });
    expect(stub.callsFor('GET', CONTAINERS_PATH)).toHaveLength(1);

    // The failure stands and the panel states it with a Retry: four poll
    // intervals change nothing, so a failed read is not polled — the paused
    // poll is this surface's error-state behaviour (AAP 0.7.5), while AAP
    // 0.4.5's 15 s cadence governs the live read.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(4 * CONTAINER_POLL_MS);
    });
    expect(stub.callsFor('GET', CONTAINERS_PATH)).toHaveLength(1);

    // The operator's Retry issues the next read, which the case holds open.
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }));
    await waitUntil(() => {
      expect(stub.callsFor('GET', CONTAINERS_PATH)).toHaveLength(2);
    });

    // WHILE that retry is in flight the query holds no data and query-core has
    // cleared its error and reported `pending`. The panel must keep the failure
    // instead of swapping to the loading table, and the pull form must stay
    // inert for the same cause (AAP 0.7.5, 0.14.1).
    expect(screen.getByRole('alert')).toHaveTextContent(AGENT_OFFLINE_PANEL);
    expect(screen.queryByRole('table')).toBeNull();
    expect(screen.queryByRole('region', { name: SCROLL_REGION_NAME })).toBeNull();
    // Neither the loading table (`<table aria-busy>`) nor the loading state
    // message (`StateMessage kind="loading"`, also `aria-busy`) is on screen.
    expect(document.querySelector('[aria-busy="true"]')).toBeNull();
    expect(screen.getByLabelText(PULL_INPUT_LABEL)).toBeDisabled();
    expect(screen.getByText(AGENT_OFFLINE_PULL_REASON)).toBeVisible();

    // The retry answers with the inventory: the failure clears, the row
    // appears and the pull form becomes usable again.
    await act(async () => {
      held.release({ body: [CONTAINER] });
      await vi.advanceTimersByTimeAsync(0);
    });
    await waitUntil(() => {
      expect(screen.getByText('fleetview-edge')).toBeInTheDocument();
    });
    expect(screen.queryByRole('alert')).toBeNull();
    expect(screen.queryByText(AGENT_OFFLINE_PANEL)).toBeNull();
    expect(screen.queryByText(AGENT_OFFLINE_PULL_REASON)).toBeNull();
    expect(screen.getByLabelText(PULL_INPUT_LABEL)).toBeEnabled();

    // The first success restores the 15 s cadence: one more interval reads
    // again, and the row stays on screen.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(CONTAINER_POLL_MS);
    });
    await waitUntil(() => {
      expect(stub.callsFor('GET', CONTAINERS_PATH)).toHaveLength(3);
    });
    expect(screen.getByText('fleetview-edge')).toBeInTheDocument();
  });
});

/* ============================================================================
 * A failed read re-arms itself from the host row the route already polls
 * ========================================================================== */

describe('ContainerList: a failed read heals on the first host report', () => {
  beforeEach(() => {
    // AAP 0.14.2: no wall clock. Nothing re-arms until the case writes a new
    // report receipt into the `['host', id]` entry.
    vi.useFakeTimers();
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it('refetches when the host row shows a new report, with no operator click', async () => {
    let reads = 0;
    const stub = installStub(() => {
      reads += 1;
      if (reads === 1) {
        return { status: 503, body: errorEnvelope('agent_offline', 'The agent is not connected.') };
      }
      return { body: [CONTAINER] };
    });

    // The route's `['host', id]` entry carries the last receipt from before the
    // agent went silent, which is what the host detail header's poll reports.
    const { queryClient } = renderWithProviders(<ContainerList hostId={HOST_ID} />, {
      seed: (client) => {
        client.setQueryData(queryKeys.host(HOST_ID), hostDetailWith(REPORT_T0));
      },
    });

    // The first read fails: the panel states the cause and the pull form is
    // inert for the same cause (AAP 0.7.5). The panel observes the host entry
    // without fetching it, so the only read on the wire is the inventory's.
    await waitUntil(() => {
      expect(screen.getByText(AGENT_OFFLINE_PANEL)).toBeInTheDocument();
    });
    await waitUntil(() => {
      expect(screen.getByLabelText(PULL_INPUT_LABEL)).toBeDisabled();
      expect(screen.getByText(AGENT_OFFLINE_PULL_REASON)).toBeVisible();
    });
    expect(stub.callsFor('GET', CONTAINERS_PATH)).toHaveLength(1);
    expect(stub.callsFor('GET', HOST_DETAIL_PATH)).toHaveLength(0);

    // While the agent stays silent no report lands, so `last_report_at` does
    // not move: four 15 s host polls change nothing and the read stays paused.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(4 * CONTAINER_POLL_MS);
    });
    expect(stub.callsFor('GET', CONTAINERS_PATH)).toHaveLength(1);

    // The host row is rewritten with the SAME receipt and a different lifecycle
    // status — a liveness transition with no report behind it. Nothing about
    // the agent changed, so the read is not re-armed.
    act(() => {
      queryClient.setQueryData(queryKeys.host(HOST_ID), hostDetailWith(REPORT_T0, 'down'));
    });
    await settle();
    const hostRow = queryClient.getQueryData<HostDetailResponse>(queryKeys.host(HOST_ID));
    expect(hostRow?.host.status).toBe('down');
    expect(stub.callsFor('GET', CONTAINERS_PATH)).toHaveLength(1);

    // The agent reports again: the host row's new `last_report_at` is the
    // recovery signal this page already receives, and the containers read comes
    // back on its own — no click and no second polling timer.
    act(() => {
      queryClient.setQueryData(queryKeys.host(HOST_ID), hostDetailWith(REPORT_T1));
    });
    await waitUntil(() => {
      expect(stub.callsFor('GET', CONTAINERS_PATH)).toHaveLength(2);
    });
    await waitUntil(() => {
      expect(screen.getByText('fleetview-edge')).toBeInTheDocument();
    });
    expect(screen.queryByRole('alert')).toBeNull();
    expect(screen.queryByText(AGENT_OFFLINE_PANEL)).toBeNull();
    expect(screen.queryByText(AGENT_OFFLINE_PULL_REASON)).toBeNull();
    expect(screen.getByLabelText(PULL_INPUT_LABEL)).toBeEnabled();

    // The first success restores the 15 s poll (AAP 0.4.5): one interval later
    // the live read runs again and the row stays on screen.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(CONTAINER_POLL_MS);
    });
    await waitUntil(() => {
      expect(stub.callsFor('GET', CONTAINERS_PATH)).toHaveLength(3);
    });
    expect(screen.getByText('fleetview-edge')).toBeInTheDocument();
  });
});
