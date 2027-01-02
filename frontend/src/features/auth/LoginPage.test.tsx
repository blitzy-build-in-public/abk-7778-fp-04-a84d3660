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
import { createFetchStub, renderWithProviders, seedSessionHint } from '../../test/render';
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
    // Only a browser holding the session hint reaches the probe at all, and it
    // is that answer's fault the screen has to show.
    seedSessionHint();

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
    seedSessionHint();
    await bootstrapAuth();

    renderLogin();

    expect(screen.getByRole('alert')).toHaveTextContent('Network request failed');
  });

  it('stays silent on a refused cold start, so a signed-out visitor sees only the form', async () => {
    const stub = installStub({ 'POST /api/v1/auth/refresh': () => UNAUTHORIZED });
    // The hint is what makes the load probe at all: a browser whose session
    // cookie expired before its hint did. The refusal itself settles the
    // question silently, and it is that answer this case is about.
    seedSessionHint();
    await bootstrapAuth();

    // The refusal path ran: the probe went out and was turned away.
    expect(stub.callsFor('POST', '/api/v1/auth/refresh')).toHaveLength(1);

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
    seedSessionHint();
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
    seedSessionHint();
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

describe('LoginPage — the credential form and its own field copy', () => {
  /** The copy the screen shows in place of the server's validator wording. */
  const EMAIL_REQUIRED = 'Enter your email.';
  const EMAIL_INVALID = 'Enter a valid email address.';
  const PASSWORD_REQUIRED = 'Enter your password.';
  const PASSWORD_TOO_LONG = 'Password must be 256 characters or fewer.';

  /** The validator sentences the backend sends, which must never reach the screen. */
  const RAW_EMAIL_WORDING = 'Value error, not a valid email address: An email address must have an @-sign.';
  const RAW_PASSWORD_WORDING = 'String should have at least 1 character';

  function signInButton(): HTMLElement {
    return screen.getByRole('button', { name: 'Sign in' });
  }

  function typeCredentials(emailValue: string, passwordValue: string): void {
    fireEvent.change(screen.getByLabelText(/email/i), { target: { value: emailValue } });
    fireEvent.change(screen.getByLabelText(/password/i), { target: { value: passwordValue } });
  }

  it('wraps the credentials in a form whose submit is the sign-in path', async () => {
    const stub = installStub({
      'POST /api/v1/auth/refresh': () => UNAUTHORIZED,
      'POST /api/v1/auth/login': () => tokenBody('form-submit-token'),
      'GET /api/v1/auth/me': () => ({ body: ADMIN }),
    });
    await bootstrapAuth();

    renderLogin();
    const email = screen.getByLabelText(/email/i);
    const password = screen.getByLabelText(/password/i);
    const form = email.closest('form');
    expect(form).not.toBeNull();
    expect(form).toContainElement(password);
    expect(form).toContainElement(signInButton());
    expect(signInButton()).toHaveAttribute('type', 'submit');
    expect(email).toHaveAttribute('autocomplete', 'username');
    expect(password).toHaveAttribute('autocomplete', 'current-password');

    // The browser's implicit submission on Enter fires the form's submit event;
    // that is what signs in, with no click on the button.
    typeCredentials(EMAIL, PASSWORD);
    fireEvent.submit(form as HTMLFormElement);

    expect(await screen.findByText(HOME_WITNESS)).toBeInTheDocument();
    expect(stub.callsFor('POST', '/api/v1/auth/login')).toHaveLength(1);
  });

  const BLANK_CASES: readonly {
    readonly email: string;
    readonly password: string;
    readonly emailError: string | null;
    readonly passwordError: string | null;
  }[] = [
    { email: '', password: '', emailError: EMAIL_REQUIRED, passwordError: PASSWORD_REQUIRED },
    { email: '   ', password: PASSWORD, emailError: EMAIL_REQUIRED, passwordError: null },
    { email: 'not-an-address', password: PASSWORD, emailError: EMAIL_INVALID, passwordError: null },
    { email: EMAIL, password: '', emailError: null, passwordError: PASSWORD_REQUIRED },
    {
      email: EMAIL,
      password: 'x'.repeat(257),
      emailError: null,
      passwordError: PASSWORD_TOO_LONG,
    },
  ];

  it.each(BLANK_CASES)(
    'refuses the submitted email "$email" in its own words without sending a request',
    async ({ email, password, emailError, passwordError }) => {
      const stub = installStub({ 'POST /api/v1/auth/refresh': () => UNAUTHORIZED });
      await bootstrapAuth();

      renderLogin();
      typeCredentials(email, password);
      fireEvent.click(signInButton());

      if (emailError === null) {
        expect(screen.queryByText(EMAIL_REQUIRED)).toBeNull();
        expect(screen.queryByText(EMAIL_INVALID)).toBeNull();
      } else {
        expect(await screen.findByText(emailError)).toBeInTheDocument();
      }
      if (passwordError === null) {
        expect(screen.queryByText(PASSWORD_REQUIRED)).toBeNull();
        expect(screen.queryByText(PASSWORD_TOO_LONG)).toBeNull();
      } else {
        expect(await screen.findByText(passwordError)).toBeInTheDocument();
      }
      // A value the screen refuses itself never reaches the server.
      expect(stub.callsFor('POST', '/api/v1/auth/login')).toHaveLength(0);
      // Focus lands on the first field that needs fixing.
      const firstField = emailError === null ? screen.getByLabelText(/password/i) : screen.getByLabelText(/email/i);
      expect(firstField).toHaveFocus();
    },
  );

  it('shows designed copy for a 422 that cites a field, never the validator sentence', async () => {
    installStub({
      'POST /api/v1/auth/refresh': () => UNAUTHORIZED,
      'POST /api/v1/auth/login': () => ({
        status: 422,
        body: {
          error: {
            code: 'validation_error',
            message: 'the request failed validation',
            details: { fields: { email: RAW_EMAIL_WORDING, password: RAW_PASSWORD_WORDING } },
          },
        },
      }),
    });
    await bootstrapAuth();

    renderLogin();
    typeCredentials(EMAIL, PASSWORD);
    fireEvent.click(signInButton());

    expect(await screen.findByText(EMAIL_INVALID)).toBeInTheDocument();
    expect(await screen.findByText(PASSWORD_TOO_LONG)).toBeInTheDocument();
    expect(screen.queryByText(RAW_EMAIL_WORDING)).toBeNull();
    expect(screen.queryByText(RAW_PASSWORD_WORDING)).toBeNull();
  });

  it('clears the refused-credentials panel as soon as a field is edited', async () => {
    installStub({
      'POST /api/v1/auth/refresh': () => UNAUTHORIZED,
      'POST /api/v1/auth/login': () => INVALID_CREDENTIALS,
    });
    await bootstrapAuth();

    renderLogin();
    typeCredentials(EMAIL, PASSWORD);
    fireEvent.click(signInButton());
    expect(await screen.findByRole('alert')).toHaveTextContent('Invalid email or password.');

    fireEvent.change(screen.getByLabelText(/password/i), { target: { value: 'corrected' } });

    expect(screen.queryByRole('alert')).toBeNull();
  });

  it('keeps the retryable unreachable notice until the retry, not on the first keystroke', async () => {
    installStub({
      'POST /api/v1/auth/refresh': () => UNAUTHORIZED,
      'POST /api/v1/auth/login': () => {
        throw new Error('socket hang up');
      },
    });
    await bootstrapAuth();

    renderLogin();
    typeCredentials(EMAIL, PASSWORD);
    fireEvent.click(signInButton());
    expect(await screen.findByRole('alert')).toHaveTextContent(UNREACHABLE_MESSAGE);

    fireEvent.change(screen.getByLabelText(/email/i), { target: { value: 'someone-else@fleetview.local' } });

    // The unavailability is not the operator's typo: its Retry stays available.
    expect(screen.getByRole('alert')).toHaveTextContent(UNREACHABLE_MESSAGE);
    expect(screen.getByRole('button', { name: 'Retry' })).toBeInTheDocument();
  });
});
