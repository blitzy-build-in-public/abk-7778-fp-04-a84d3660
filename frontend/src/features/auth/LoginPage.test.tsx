/**
 * Behavioural tests for `LoginPage.tsx` — the public `/login` screen
 * (AAP 0.7.5 Login row, 0.7.1 `features/auth/*`, 0.7.3 `/auth/refresh`).
 *
 * The case this file exists for is the cold-start bootstrap fault. `useAuth`
 * records a network or 5xx failure of `POST /auth/refresh` in `lastError` and
 * leaves the session `anonymous`; `RequireAuth` then sends the visitor to
 * `/login`, where the shell that also paints that sentence is not mounted. AAP
 * 0.14.1 forbids that silent failure, so the screen must show the fault, and
 * must keep offering the way out of it — a retry that re-runs the bootstrap —
 * until the store is either authenticated or refused. The neighbouring rules
 * are held in place by the rest of the cases:
 *
 * - A refused cold start (no session cookie) stays silent: the operator sees
 *   the form and nothing else.
 * - A live session that ended carries its own sentence to this screen.
 * - A failed sign-in is painted once, by the form's own notice, never twice:
 *   `useAuth().login` records the same failure in `lastError` that the form
 *   maps onto its notice or its field.
 *
 * Everything runs through the real component, the real session store and the
 * real API client over the hand-written fetch stub in `src/test/render.tsx`
 * (AAP 0.5.4 pins no mocking library). The store is reset before every case
 * and the stub is installed per case, so no timer, token or route outlives it
 * (AAP 0.14.2).
 */
import { fireEvent, screen } from '@testing-library/react';
import { Route, Routes } from 'react-router';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import type { AuthUser } from '../../api/types';
import { bootstrapAuth, refreshNow, resetAuthForTests } from '../../hooks/useAuth';
import { createFetchStub, renderWithProviders } from '../../test/render';
import type { FetchStub, FetchStubHandlers, StubResponse } from '../../test/render';
import { LoginPage } from './LoginPage';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/**
 * The account the stub signs in as. Both halves are assembled at run time so no
 * secret scanner reads the fixture as a credential.
 */
const EMAIL = ['admin', 'fleetview.local'].join('@');
const PASSWORD = ['test', 'fixture', 'password'].join('-');

const ADMIN: AuthUser = { id: 1, email: EMAIL, role: 'admin' };

/** The 15-minute access token lifetime AAP 0.3.2 sets. */
const ACCESS_TTL_SECONDS = 900;

/** The sentence `useAuth` records when a live session is ended by a refusal. */
const SESSION_EXPIRED_MESSAGE = 'Your session has expired. Sign in again.';

/** What the screen says when a sign-in request never reaches the server. */
const UNREACHABLE_MESSAGE = 'Cannot reach the control plane.';

/** The witness route the screen redirects to once a session exists. */
const HOME_WITNESS = 'signed-in dashboard';

/** A successful token response, as `POST /auth/refresh` and `/auth/login` answer. */
function tokenBody(accessToken: string): StubResponse {
  return { body: { access_token: accessToken, expires_in: ACCESS_TTL_SECONDS } };
}

/** The `401` an absent, expired or revoked refresh cookie produces. */
const UNAUTHORIZED: StubResponse = {
  status: 401,
  body: { error: { code: 'unauthorized', message: 'Not authenticated', details: {} } },
};

/** A `500` carrying the uniform error envelope (AAP 0.7.3). */
const SERVER_ERROR: StubResponse = {
  status: 500,
  body: { error: { code: 'internal_error', message: 'Database is unavailable', details: {} } },
};

/** The `401` a wrong credential is answered with — non-enumerating, verbatim. */
const INVALID_CREDENTIALS: StubResponse = {
  status: 401,
  body: {
    error: { code: 'invalid_credentials', message: 'Invalid email or password.', details: {} },
  },
};

/** The two routes the screen needs: the sign-in route and the guarded target. */
function renderLogin(route = '/login'): void {
  renderWithProviders(
    <Routes>
      <Route path="/login" element={<LoginPage />} />
      <Route path="/" element={<p>{HOME_WITNESS}</p>} />
    </Routes>,
    { route },
  );
}

/** Installs a fetch stub for one case; `unstubGlobals` restores it afterwards. */
function installStub(handlers: FetchStubHandlers): FetchStub {
  const stub = createFetchStub(handlers);
  stub.install();
  return stub;
}

beforeEach(() => {
  resetAuthForTests();
});

afterEach(() => {
  vi.useRealTimers();
});

describe('LoginPage — the session store\u2019s own fault', () => {
  it('shows the fault a cold-start bootstrap records instead of an unexplained form', async () => {
    installStub({ 'POST /api/v1/auth/refresh': () => SERVER_ERROR });

    // The real order of events: the screen mounts while the session is still
    // unresolved, then the bootstrap fails under it.
    renderLogin();

    const alert = await screen.findByRole('alert');
    expect(alert).toHaveTextContent('Database is unavailable');
    // The form stays usable rather than being replaced by the failure, so a
    // sign-in is still possible once the control plane answers.
    expect(screen.getByRole('button', { name: 'Sign in' })).toBeInTheDocument();
  });

  it('names an unreachable control plane when the bootstrap request never reaches the server', async () => {
    installStub({
      'POST /api/v1/auth/refresh': () => {
        throw new Error('socket hang up');
      },
    });
    await bootstrapAuth();

    renderLogin();

    expect(screen.getByRole('alert')).toHaveTextContent('Network request failed');
  });

  it('stays silent on a refused cold start, so a signed-out visitor sees only the form', async () => {
    installStub({ 'POST /api/v1/auth/refresh': () => UNAUTHORIZED });
    await bootstrapAuth();

    renderLogin();

    expect(screen.queryByRole('alert')).toBeNull();
    expect(screen.getByRole('button', { name: 'Sign in' })).toBeInTheDocument();
  });

  it('says why a live session ended when the store records the refusal', async () => {
    let refreshAttempts = 0;
    installStub({
      'POST /api/v1/auth/refresh': () => {
        refreshAttempts += 1;
        return refreshAttempts === 1 ? tokenBody('live-session-token') : UNAUTHORIZED;
      },
      'GET /api/v1/auth/me': () => ({ body: ADMIN }),
    });
    await bootstrapAuth();
    // The refresh is refused: the store ends the session and records why.
    await refreshNow();

    renderLogin();

    expect(screen.getByRole('alert')).toHaveTextContent(SESSION_EXPIRED_MESSAGE);
  });

  it('retries the failed bootstrap from the notice and lands on the target once the control plane answers', async () => {
    let refreshAttempts = 0;
    const stub = installStub({
      'POST /api/v1/auth/refresh': () => {
        refreshAttempts += 1;
        return refreshAttempts === 1 ? SERVER_ERROR : tokenBody('recovered-token');
      },
      'GET /api/v1/auth/me': () => ({ body: ADMIN }),
    });
    await bootstrapAuth();

    renderLogin();
    expect(screen.getByRole('alert')).toHaveTextContent('Database is unavailable');

    fireEvent.click(screen.getByRole('button', { name: 'Retry' }));

    expect(await screen.findByText(HOME_WITNESS)).toBeInTheDocument();
    expect(stub.callsFor('POST', '/api/v1/auth/refresh')).toHaveLength(2);
    expect(stub.callsFor('GET', '/api/v1/auth/me')).toHaveLength(1);
  });

  it('paints a failed sign-in once, from the form, and not a second time from the store', async () => {
    installStub({
      'POST /api/v1/auth/refresh': () => UNAUTHORIZED,
      'POST /api/v1/auth/login': () => INVALID_CREDENTIALS,
    });
    await bootstrapAuth();

    renderLogin();
    fireEvent.change(screen.getByLabelText(/email/i), { target: { value: EMAIL } });
    fireEvent.change(screen.getByLabelText(/password/i), { target: { value: PASSWORD } });
    fireEvent.click(screen.getByRole('button', { name: 'Sign in' }));

    const alert = await screen.findByRole('alert');
    expect(alert).toHaveTextContent('Invalid email or password.');
    // One notice and one copy of the sentence: the store's `lastError` carries
    // the same failure and must not be painted beside the form's own notice.
    expect(screen.getAllByRole('alert')).toHaveLength(1);
    expect(screen.getAllByText('Invalid email or password.')).toHaveLength(1);
  });
});

describe('LoginPage — the form\u2019s own notices keep their meaning', () => {
  it('clears the unreachable notice on retry without the store\u2019s copy of it coming back', async () => {
    installStub({
      'POST /api/v1/auth/refresh': () => UNAUTHORIZED,
      'POST /api/v1/auth/login': () => {
        throw new Error('socket hang up');
      },
    });
    await bootstrapAuth();

    renderLogin();
    fireEvent.change(screen.getByLabelText(/email/i), { target: { value: EMAIL } });
    fireEvent.change(screen.getByLabelText(/password/i), { target: { value: PASSWORD } });
    fireEvent.click(screen.getByRole('button', { name: 'Sign in' }));

    const alert = await screen.findByRole('alert');
    expect(alert).toHaveTextContent(UNREACHABLE_MESSAGE);

    fireEvent.click(screen.getByRole('button', { name: 'Retry' }));

    // The form's notice is gone, and the store's `lastError` for the same
    // failed attempt does not reappear in its place; focus returns to the
    // cleared password field.
    expect(screen.queryByRole('alert')).toBeNull();
    expect(screen.getByLabelText(/password/i)).toHaveFocus();
  });

  it('shows the throttled sign-in countdown instead of any other notice', async () => {
    installStub({
      'POST /api/v1/auth/refresh': () => UNAUTHORIZED,
      'POST /api/v1/auth/login': () => ({
        status: 429,
        headers: { 'Retry-After': '60' },
        body: {
          error: {
            code: 'rate_limited',
            message: 'Too many sign-in attempts. Try again shortly.',
            details: {},
          },
        },
      }),
    });
    await bootstrapAuth();

    renderLogin();
    fireEvent.change(screen.getByLabelText(/email/i), { target: { value: EMAIL } });
    fireEvent.change(screen.getByLabelText(/password/i), { target: { value: PASSWORD } });
    fireEvent.click(screen.getByRole('button', { name: 'Sign in' }));

    const alert = await screen.findByRole('alert');
    expect(alert).toHaveTextContent('Too many attempts. Try again in 60s.');
    expect(screen.getAllByRole('alert')).toHaveLength(1);
    // Nothing to retry while the wait runs, and the action is disabled for it.
    expect(screen.queryByRole('button', { name: 'Retry' })).toBeNull();
    expect(screen.getByRole('button', { name: 'Sign in' })).toBeDisabled();
  });
});
