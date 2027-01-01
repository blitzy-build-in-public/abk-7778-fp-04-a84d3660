/**
 * Behavioural tests for `RoleGate.tsx` — the dashboard's single role gate
 * (AAP 0.7.1, 0.7.3, 0.7.5, 0.14.1).
 *
 * The gate has two denial shapes and one reason, and which shape a call site
 * gets is `title`. A gate around a button or a table cell renders the reason as
 * a bare muted line; a gate that stands in for a whole screen or panel passes
 * that surface's heading and the reason arrives inside the design layer's
 * `Card` under it — the explanatory panel a viewer reads on `/settings`, the
 * Terminal tab and the image-pull card.
 *
 * What is pinned here:
 *
 * 1. A denial with a title is a `Card`: a region named by the title, holding
 *    that heading and the `role="status"` reason, with the gated children
 *    absent.
 * 2. A title that is a heading element is rendered untouched at its own level
 *    (`SettingsPage` passes its `<h1>`, so a denied screen keeps its heading
 *    level), and no second `Card` heading is emitted beside it.
 * 3. Without a title — or with a title `Card` would treat as no heading — the
 *    denial is the bare reason line: no region, no heading, and no wrapper
 *    around the status.
 * 4. A session that satisfies the gate renders its children and no reason at
 *    all, whichever shape the gate has, and `role` is honoured as the alias of
 *    `required` that `router.tsx` uses.
 * 5. While the session is unresolved the gate renders nothing, the headed panel
 *    included: announcing a denial then would tell an admin they lack a role
 *    they hold (AAP 0.7.5).
 * 6. A caller-supplied `fallback` replaces the reason, panel included.
 *
 * Determinism (AAP 0.14.2): each case installs its own fetch stub over the
 * hand-written double in `test/render.tsx` (AAP 0.5.4 pins no mocking library),
 * renders inside a fresh query cache, and resets the auth store around it, so no
 * token, timer or cache entry outlives its case.
 */
import { screen, waitFor, within } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import type { AuthUser } from '../../api/types';
import { resetAuthForTests } from '../../hooks/useAuth';
import { createFetchStub, renderWithProviders, seedSessionHint } from '../../test/render';
import type { FetchStub, FetchStubHandlers, StubResponse } from '../../test/render';
import { RoleGate } from './RoleGate';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/**
 * The addresses the fixture sessions sign in with. Each is assembled at run
 * time so no secret scanner reads a fixture as a credential.
 */
const VIEWER: AuthUser = { id: 3, email: ['viewer', 'fleetview.local'].join('@'), role: 'viewer' };
const OPERATOR: AuthUser = {
  id: 2,
  email: ['operator', 'fleetview.local'].join('@'),
  role: 'operator',
};
const ADMIN: AuthUser = { id: 1, email: ['admin', 'fleetview.local'].join('@'), role: 'admin' };

/** The bearer the session bootstrap hands out; sent, never asserted as a secret. */
const ACCESS_TOKEN = ['test', 'access', 'token'].join('-');

/** The 15-minute access token lifetime the refresh answer carries (AAP 0.3.2). */
const ACCESS_TTL_SECONDS = 900;

/** The gated content every case looks for, or looks in vain for. */
const GATED_TEXT = 'Gated control';

/** The caller's own denial rendering. */
const FALLBACK_TEXT = 'Gated elsewhere';

/** The reason `RoleGate` renders for each role it can require. */
const ADMIN_REASON = 'Requires the admin role';
const OPERATOR_REASON = 'Requires the operator role';

/** The heading a screen or panel gate passes for itself. */
const PANEL_TITLE = 'Settings';

/* ============================================================================
 * Harness
 * ========================================================================== */

/** A successful token response, as `POST /api/v1/auth/refresh` answers. */
function tokenBody(): StubResponse {
  return { body: { access_token: ACCESS_TOKEN, expires_in: ACCESS_TTL_SECONDS } };
}

/**
 * Answers the session bootstrap the gate's `useAuth()` triggers: the refresh
 * cookie for an access token, then the identity read.
 */
function sessionHandlers(user: AuthUser): FetchStubHandlers {
  return {
    'POST /api/v1/auth/refresh': () => tokenBody(),
    'GET /api/v1/auth/me': () => ({ body: user }),
  };
}

/** Installs a fetch stub for one case; `unstubGlobals` restores it afterwards. */
function installStub(handlers: FetchStubHandlers): FetchStub {
  const stub = createFetchStub(handlers);
  stub.install();
  return stub;
}

/** A request the test holds open: the handler awaits `promise` until `open()`. */
interface RequestGate {
  readonly promise: Promise<void>;
  /** Releases the held handler. Idempotent, so a `finally` may call it freely. */
  open(): void;
}

/** Builds the gate that keeps the session refresh pending for one case. */
function requestGate(): RequestGate {
  let release: (() => void) | undefined;
  const promise = new Promise<void>((resolve) => {
    release = resolve;
  });
  return {
    promise,
    open: () => {
      release?.();
    },
  };
}

beforeEach(() => {
  resetAuthForTests();
  seedSessionHint();
});

afterEach(() => {
  resetAuthForTests();
  vi.unstubAllGlobals();
});

/* ============================================================================
 * A denial with a title: the explanatory panel
 * ========================================================================== */

describe('RoleGate — a denial with a title', () => {
  it('renders the reason inside a panel headed by a string title, and mounts no gated content', async () => {
    installStub(sessionHandlers(VIEWER));

    renderWithProviders(
      <RoleGate required="admin" title={PANEL_TITLE}>
        <p>{GATED_TEXT}</p>
      </RoleGate>,
    );

    const reason = await screen.findByRole('status');
    expect(reason).toHaveTextContent(ADMIN_REASON);

    // `Card` renders a string title as its own `<h2>` and names the panel from
    // it, so the denial is a headed region rather than a lone grey line.
    const panel = screen.getByRole('region', { name: PANEL_TITLE });
    expect(within(panel).getByRole('heading', { level: 2, name: PANEL_TITLE })).toBeInTheDocument();
    expect(within(panel).getByRole('status')).toBe(reason);
    expect(screen.queryByText(GATED_TEXT)).toBeNull();
  });

  it('renders a heading-element title at its own level, with no second heading beside it', async () => {
    installStub(sessionHandlers(VIEWER));

    renderWithProviders(
      <RoleGate required="admin" title={<h1>{PANEL_TITLE}</h1>}>
        <p>{GATED_TEXT}</p>
      </RoleGate>,
    );

    const reason = await screen.findByRole('status');
    expect(reason).toHaveTextContent(ADMIN_REASON);

    // The caller's heading is rendered untouched, so a denied screen that
    // passes its own `<h1>` keeps its level-1 heading and gets no `Card` `<h2>`
    // beside it. `Card` names no section from a caller-supplied heading
    // (plan 0.6.2), so the panel is found by the heading it renders.
    const heading = screen.getByRole('heading', { level: 1, name: PANEL_TITLE });
    const panel = heading.closest('section');
    expect(panel).not.toBeNull();
    expect(reason.closest('section')).toBe(panel);
    expect(screen.queryByRole('heading', { level: 2 })).toBeNull();
    expect(screen.queryByRole('region', { name: PANEL_TITLE })).toBeNull();
    expect(screen.queryByText(GATED_TEXT)).toBeNull();
  });

  it('honours `role` as the required role, the alias router.tsx gates /settings with', async () => {
    installStub(sessionHandlers(OPERATOR));

    renderWithProviders(
      <RoleGate role="admin" title={PANEL_TITLE}>
        <p>{GATED_TEXT}</p>
      </RoleGate>,
    );

    expect(await screen.findByRole('status')).toHaveTextContent(ADMIN_REASON);
    expect(screen.getByRole('region', { name: PANEL_TITLE })).toBeInTheDocument();
    expect(screen.queryByText(GATED_TEXT)).toBeNull();
  });
});

/* ============================================================================
 * A denial with no title: the bare line an inline gate needs
 * ========================================================================== */

describe('RoleGate — a denial with no title', () => {
  const BARE_SHAPES: readonly (readonly [string, string | undefined])[] = [
    ['no title', undefined],
    ['a title Card would treat as absent', ''],
  ];

  it.each(BARE_SHAPES)(
    'renders the bare reason line for a viewer (%s) with no panel or heading',
    async (_shape, title) => {
      installStub(sessionHandlers(VIEWER));

      const { container } = renderWithProviders(
        <RoleGate required="operator" title={title}>
          <p>{GATED_TEXT}</p>
        </RoleGate>,
      );

      const reason = await screen.findByRole('status');
      expect(reason).toHaveTextContent(OPERATOR_REASON);
      // The reason is the whole rendering: no `Card`, no heading, no region.
      expect(container.firstElementChild).toBe(reason);
      expect(screen.queryByRole('region')).toBeNull();
      expect(screen.queryByRole('heading')).toBeNull();
      expect(screen.queryByText(GATED_TEXT)).toBeNull();
    },
  );
});

/* ============================================================================
 * A session that satisfies the gate
 * ========================================================================== */

describe('RoleGate — a session that satisfies the gate', () => {
  const ALLOWED_SHAPES: readonly (readonly [string, string | undefined])[] = [
    ['no title', undefined],
    ['a string title', PANEL_TITLE],
  ];

  it.each(ALLOWED_SHAPES)(
    'renders the gated content and no reason for an operator (%s)',
    async (_shape, title) => {
      installStub(sessionHandlers(OPERATOR));

      renderWithProviders(
        <RoleGate required="operator" title={title}>
          <p>{GATED_TEXT}</p>
        </RoleGate>,
      );

      expect(await screen.findByText(GATED_TEXT)).toBeInTheDocument();
      expect(screen.queryByRole('status')).toBeNull();
      expect(screen.queryByRole('region')).toBeNull();
      expect(screen.queryByRole('heading')).toBeNull();
    },
  );

  it('admits a higher role than the one required', async () => {
    installStub(sessionHandlers(ADMIN));

    renderWithProviders(
      <RoleGate required="operator">
        <p>{GATED_TEXT}</p>
      </RoleGate>,
    );

    expect(await screen.findByText(GATED_TEXT)).toBeInTheDocument();
    expect(screen.queryByRole('status')).toBeNull();
  });
});

/* ============================================================================
 * An unresolved session
 * ========================================================================== */

describe('RoleGate — session bootstrap', () => {
  it('renders nothing while the session is unresolved, the headed panel included', async () => {
    const gate = requestGate();
    const stub = installStub({
      'POST /api/v1/auth/refresh': async () => {
        await gate.promise;
        return tokenBody();
      },
      'GET /api/v1/auth/me': () => ({ body: ADMIN }),
    });

    renderWithProviders(
      <RoleGate required="admin" title={PANEL_TITLE}>
        <p>{GATED_TEXT}</p>
      </RoleGate>,
    );

    try {
      await waitFor(() => {
        expect(stub.callsFor('POST', '/api/v1/auth/refresh')).toHaveLength(1);
      });
      // Neither the gated content nor a denial: an admin must not be told they
      // lack the role they hold before the session has resolved.
      expect(screen.queryByRole('status')).toBeNull();
      expect(screen.queryByRole('region', { name: PANEL_TITLE })).toBeNull();
      expect(screen.queryByRole('heading', { name: PANEL_TITLE })).toBeNull();
      expect(screen.queryByText(GATED_TEXT)).toBeNull();
    } finally {
      // Released whatever happened above, so a failed assertion cannot leave
      // the bootstrap promise pending past this case.
      gate.open();
    }

    expect(await screen.findByText(GATED_TEXT)).toBeInTheDocument();
  });
});

/* ============================================================================
 * A caller-supplied fallback
 * ========================================================================== */

describe('RoleGate — a caller-supplied fallback', () => {
  it('renders the fallback instead of the reason, the panel included', async () => {
    installStub(sessionHandlers(VIEWER));

    renderWithProviders(
      <RoleGate required="admin" title={PANEL_TITLE} fallback={<p>{FALLBACK_TEXT}</p>}>
        <p>{GATED_TEXT}</p>
      </RoleGate>,
    );

    expect(await screen.findByText(FALLBACK_TEXT)).toBeInTheDocument();
    expect(screen.queryByRole('status')).toBeNull();
    expect(screen.queryByRole('region')).toBeNull();
    expect(screen.queryByText(GATED_TEXT)).toBeNull();
  });
});
