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
 * The 15-second poll of a failed read that holds no rows is pinned the same
 * way: query-core clears the error and reports `pending` while it fetches a
 * query with no data, so one case holds a poll's answer open and asserts the
 * `runtime unavailable` state, the absent loading table and the inert pull
 * form survive the whole request (AAP 0.4.5, 0.7.5, 0.14.1).
 *
 * Determinism (AAP 0.14.2): each case installs its own fetch stub through
 * `test/render.tsx` and renders through `renderWithProviders`, so no query
 * cache, no route entry and no handler table outlives it; the auth store the
 * row controls gate on is reset around every case, and no clock is read.
 */
import { act, fireEvent, screen } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import type { AuthUser, Container } from '../../api/types';
import { resetAuthForTests } from '../../hooks/useAuth';
import { createFetchStub, renderWithProviders } from '../../test/render';
import type { FetchStub, FetchStubHandlers, StubHandler, StubResponse } from '../../test/render';
import { ContainerList } from './ContainerList';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** The host the inventory belongs to: a ULID, as `hosts.id` is. */
const HOST_ID = '01J9Z0HOST0000000000000001';

/** The handler key and the path the inventory endpoint answers on (AAP 0.7.3). */
const CONTAINERS_HANDLER_KEY = 'GET /api/v1/hosts/:id/containers';
const CONTAINERS_PATH = '/api/v1/hosts/:id/containers';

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
 * The caption the inventory table carries, and the accessible name the
 * primitive's scroll region takes from it (`Table.tsx`).
 */
const TABLE_CAPTION = 'Containers on this host';
const SCROLL_REGION_NAME = `Scrollable table: ${TABLE_CAPTION}`;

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
 * how a case observes the screen while a poll is in flight.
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
 * the advance is one millisecond rather than none, and a held poll still leaves
 * the 15 s cadence untouched (AAP 0.14.2).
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

beforeEach(() => {
  resetAuthForTests();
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
 * A failed read keeps its state while the poll is in flight
 * ========================================================================== */

/** The inventory poll cadence `useContainers` carries (AAP 0.4.5). */
const CONTAINER_POLL_MS = 15_000;

describe('ContainerList: a failed read stays on screen while its poll is in flight', () => {
  beforeEach(() => {
    // AAP 0.14.2: no wall clock. The 15 s poll starts only when a case advances
    // the fake clock, and the answer a case holds open pins the in-flight state.
    vi.useFakeTimers();
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it('keeps the runtime-unavailable state and the inert pull form until the poll answers', async () => {
    const held = holdResponse();
    let reads = 0;
    const stub = installStub(() => {
      reads += 1;
      if (reads === 1) {
        return { status: 503, body: errorEnvelope('agent_offline', 'The agent is not connected.') };
      }
      // The 15 s poll: the case decides when the answer arrives.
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

    // Advance one poll interval: the second read is issued and held open.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(CONTAINER_POLL_MS);
    });
    await waitUntil(() => {
      expect(stub.callsFor('GET', CONTAINERS_PATH)).toHaveLength(2);
    });

    // WHILE that poll is in flight the query holds no data and query-core has
    // cleared its error and reported `pending`. The panel must keep the failure
    // instead of swapping to the loading table, and the pull form must stay
    // inert for the same cause (AAP 0.4.5, 0.7.5, 0.14.1).
    expect(screen.getByRole('alert')).toHaveTextContent(AGENT_OFFLINE_PANEL);
    expect(screen.queryByRole('table')).toBeNull();
    expect(screen.queryByRole('region', { name: SCROLL_REGION_NAME })).toBeNull();
    // Neither the loading table (`<table aria-busy>`) nor the loading state
    // message (`StateMessage kind="loading"`, also `aria-busy`) is on screen.
    expect(document.querySelector('[aria-busy="true"]')).toBeNull();
    expect(screen.getByLabelText(PULL_INPUT_LABEL)).toBeDisabled();
    expect(screen.getByText(AGENT_OFFLINE_PULL_REASON)).toBeVisible();

    // The held poll answers with the inventory: the failure clears, the row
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
  });
});
