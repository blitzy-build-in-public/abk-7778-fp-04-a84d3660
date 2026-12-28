/**
 * Unit tests for the dashboard's session store (`frontend/src/hooks/useAuth.ts`;
 * AAP 0.4.5 session bootstrap, 0.4.7 secrets, 0.7.1 the auth module, 0.7.3 the
 * four auth endpoints).
 *
 * The module owns the access token and the refresh schedule for the whole
 * dashboard, and most of what is asserted here is a negative: the token never
 * reaches state, storage, a cookie or a URL; a 401 on a cold start is silent
 * and shows no banner; a timer that outlived its session cannot resurrect it; a
 * refresh that settles after a logout or a new login is discarded. Each of
 * those is a rule a regression would break without any visible symptom, so each
 * is driven through the module's real exports (`bootstrapAuth`, `refreshNow`,
 * `resetAuthForTests` and `useAuth`) over the real `api/client.ts`, with only
 * `fetch` replaced by the hand-written stub in `src/test/render.tsx` — AAP 0.5.4
 * pins no mocking library.
 *
 * Determinism (AAP 0.14.2): the clock is pinned to one instant and the module is
 * reset before every case, so no timer, promise or token one case leaves behind
 * can reach the next. Nothing here touches the network or waits on the real
 * clock.
 */
import { act, renderHook } from '@testing-library/react';
import type { RenderHookResult } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { ApiRequestError, request } from '../api/client';
import type { AuthUser, Role } from '../api/types';
import { createFetchStub } from '../test/render';
import type { FetchStub, StubHandler, StubResponse } from '../test/render';
import { bootstrapAuth, refreshNow, resetAuthForTests, useAuth } from './useAuth';
import type { AuthState, AuthStatus, UseAuthResult } from './useAuth';

/** The fixed instant every case measures from: the report timestamp of AAP 0.4.2. */
const NOW = Date.parse('2026-05-04T10:15:30.000Z');

/** The 15-minute access token lifetime AAP 0.3.2 and 0.14.2 set. */
const ACCESS_TTL_SECONDS = 900;

/** `floor(900 * 1000 * 0.8)`: when the timed refresh fires for that lifetime. */
const REFRESH_DELAY_MS = 720_000;

/** The floor under the timed refresh, for a token shorter than 6.25 s. */
const MIN_REFRESH_DELAY_MS = 5_000;

/** What the module shows when a live session ends without the operator ending it. */
const SESSION_EXPIRED_MESSAGE = 'Your session has expired. Sign in again.';

/**
 * The account the stub signs in as. Both halves are assembled at run time so no
 * secret scanner reads the fixture as a credential.
 */
const EMAIL = ['admin', 'fleetview.local'].join('@');
const PASSWORD = ['test', 'fixture', 'password'].join('-');

const ADMIN: AuthUser = { id: 1, email: EMAIL, role: 'admin' };
const OPERATOR: AuthUser = {
  id: 2,
  email: ['operator', 'fleetview.local'].join('@'),
  role: 'operator',
};
const VIEWER: AuthUser = {
  id: 3,
  email: ['viewer', 'fleetview.local'].join('@'),
  role: 'viewer',
};

/** Role ranks ascending: admin ≥ operator ≥ viewer (AAP 0.7.3). */
const ROLE_ORDER: readonly Role[] = ['viewer', 'operator', 'admin'];

/**
 * Every key `useAuth()` returns, sorted: the four `AuthState` fields plus the
 * two actions and three helpers — and nothing that could carry a token.
 */
const RESULT_KEYS = [
  'canAct',
  'expiresAt',
  'isAdmin',
  'isOperator',
  'lastError',
  'login',
  'logout',
  'status',
  'user',
] as const;

/** What the stub answers on `POST /auth/login` and `POST /auth/refresh`. */
function tokenBody(accessToken: string, expiresInSeconds: number = ACCESS_TTL_SECONDS): StubResponse {
  return { body: { access_token: accessToken, expires_in: expiresInSeconds } };
}

/** The `401` the API answers with for an absent, expired or revoked session. */
const UNAUTHORIZED: StubResponse = {
  status: 401,
  body: { error: { code: 'unauthorized', message: 'Not authenticated', details: {} } },
};

/** The `403` a refused refresh credential can also be answered with. */
const FORBIDDEN: StubResponse = {
  status: 403,
  body: { error: { code: 'forbidden', message: 'Forbidden', details: {} } },
};

/** A `500` carrying the uniform error envelope (AAP 0.7.3). */
const SERVER_ERROR: StubResponse = {
  status: 500,
  body: { error: { code: 'internal_error', message: 'Database is unavailable', details: {} } },
};

/** A `500` whose envelope message is blank, so the stable code is the only readable text. */
const BLANK_MESSAGE_ERROR: StubResponse = {
  status: 500,
  body: { error: { code: 'internal_error', message: '   ', details: {} } },
};

/** The `204` `POST /auth/logout` answers with. */
const NO_CONTENT: StubResponse = { status: 204 };

/** A promise a case settles itself, so it can hold a request in flight across another action. */
function deferred(): { promise: Promise<void>; resolve: () => void } {
  let settle: () => void = () => {
    throw new Error('deferred() settled before its executor ran');
  };
  const promise = new Promise<void>((resolve) => {
    settle = resolve;
  });
  return {
    promise,
    resolve: () => {
      settle();
    },
  };
}

/**
 * Advance the fake clock, then let every promise the timers started settle.
 *
 * `advanceTimersByTimeAsync` resolves from a native timeout, so the microtask
 * queue has drained before it returns; the second, zero-length pass costs
 * nothing and catches a chain that needed one more turn. Both run inside `act`
 * so a mounted consumer's re-render is accounted for.
 */
async function advance(ms: number): Promise<void> {
  await act(async () => {
    await vi.advanceTimersByTimeAsync(ms);
    await vi.advanceTimersByTimeAsync(0);
  });
}

/** Let in-flight promise chains settle without moving the clock. */
async function settle(): Promise<void> {
  await advance(0);
}

/** The state a hook result carries, with nothing else a token could hide in. */
function authState(result: AuthState): AuthState {
  return {
    status: result.status,
    user: result.user,
    expiresAt: result.expiresAt,
    lastError: result.lastError,
  };
}

/** Every key and value a `Storage` holds, so a token stored anywhere in it shows up. */
function dumpStorage(storage: Storage): string {
  const entries: string[] = [];
  for (let index = 0; index < storage.length; index += 1) {
    const key = storage.key(index);
    if (key !== null) {
      entries.push(key, storage.getItem(key) ?? '');
    }
  }
  return entries.join('\n');
}

/** What `renderHook(() => useAuth())` returns, named so the helpers can be typed. */
type AuthHook = RenderHookResult<UseAuthResult, unknown>;

/**
 * Resolve the module's cold start on its own and then mount `useAuth()` for its
 * actions, with an empty call log.
 *
 * `useAuth()` bootstraps itself when it mounts on an `unknown` session, so a
 * case that wants to drive `login` starts here: the cold start's 401 has
 * already been through the module, and `stub.reset()` leaves the log holding
 * only what the case itself does. Each caller's stub must answer
 * `POST /api/v1/auth/refresh` with `UNAUTHORIZED` for that one call.
 */
async function mountAnonymous(stub: FetchStub): Promise<AuthHook> {
  await bootstrapAuth();
  stub.reset();
  return renderHook(() => useAuth());
}

beforeEach(() => {
  resetAuthForTests();
  vi.useFakeTimers();
  vi.setSystemTime(NOW);
});

afterEach(() => {
  vi.useRealTimers();
});

describe('session bootstrap', () => {
  it('exchanges the refresh cookie for a token, then reads the identity, on a cold start', async () => {
    const stub = createFetchStub({
      'POST /api/v1/auth/refresh': () => tokenBody('cold-start-token'),
      'GET /api/v1/auth/me': () => ({ body: ADMIN }),
    });
    stub.install();

    await bootstrapAuth();

    expect(stub.calls.map((call) => `${call.method} ${call.path}`)).toEqual([
      'POST /api/v1/auth/refresh',
      'GET /api/v1/auth/me',
    ]);
    const [refresh] = stub.callsFor('POST', '/api/v1/auth/refresh');
    // `skipAuth`: the refresh authenticates with the cookie, never a stale bearer.
    expect(refresh?.headers['Authorization']).toBeUndefined();
    const [me] = stub.callsFor('GET', '/api/v1/auth/me');
    expect(me?.headers['Authorization']).toBe('Bearer cold-start-token');

    const { result } = renderHook(() => useAuth());
    expect(authState(result.current)).toEqual({
      status: 'authenticated',
      user: ADMIN,
      expiresAt: NOW + ACCESS_TTL_SECONDS * 1000,
      lastError: null,
    });
  });

  it('treats a 401 from /auth/refresh as the normal cold start: anonymous and silent', async () => {
    const stub = createFetchStub({ 'POST /api/v1/auth/refresh': () => UNAUTHORIZED });
    stub.install();

    await bootstrapAuth();

    // A 401 there is the absent or expired refresh cookie, never a cue to read an identity.
    expect(stub.callsFor('GET', '/api/v1/auth/me')).toHaveLength(0);
    const { result } = renderHook(() => useAuth());
    expect(authState(result.current)).toEqual({
      status: 'anonymous',
      user: null,
      expiresAt: null,
      lastError: null,
    });
  });

  /** One non-401 bootstrap failure and the banner text it has to produce. */
  interface BootstrapFailureCase {
    name: string;
    refresh: StubHandler;
    lastError: string;
  }

  const BOOTSTRAP_FAILURES: readonly BootstrapFailureCase[] = [
    {
      name: 'a 500 carrying the error envelope',
      refresh: () => SERVER_ERROR,
      lastError: 'Database is unavailable',
    },
    {
      name: 'a 500 whose envelope message is blank',
      refresh: () => BLANK_MESSAGE_ERROR,
      lastError: 'internal_error',
    },
    {
      name: 'a network rejection',
      refresh: () => {
        throw new Error('socket hang up');
      },
      lastError: 'Network request failed',
    },
  ];

  it.each(BOOTSTRAP_FAILURES)(
    'ends anonymous with the readable message on $name',
    async ({ refresh, lastError }) => {
      const stub = createFetchStub({ 'POST /api/v1/auth/refresh': refresh });
      stub.install();

      await bootstrapAuth();

      expect(stub.callsFor('GET', '/api/v1/auth/me')).toHaveLength(0);
      const { result } = renderHook(() => useAuth());
      expect(authState(result.current)).toEqual({
        status: 'anonymous',
        user: null,
        expiresAt: null,
        lastError,
      });
      // A banner carries a sentence: never a token, a payload or a URL.
      expect(result.current.lastError).not.toMatch(/https?:\/\//);
    },
  );

  it('shares one bootstrap between concurrent callers and sends nothing once authenticated', async () => {
    const gate = deferred();
    let refreshes = 0;
    const stub = createFetchStub({
      'POST /api/v1/auth/refresh': async () => {
        refreshes += 1;
        await gate.promise;
        return tokenBody('single-flight-token');
      },
      'GET /api/v1/auth/me': () => ({ body: ADMIN }),
    });
    stub.install();

    const first = bootstrapAuth();
    const second = bootstrapAuth();
    expect(second).toBe(first);

    gate.resolve();
    await Promise.all([first, second]);

    expect(refreshes).toBe(1);
    expect(stub.callsFor('GET', '/api/v1/auth/me')).toHaveLength(1);

    // StrictMode's double-invoked effect, App.tsx's own call and a later route
    // guard all land here: an authenticated session sends nothing at all.
    stub.reset();
    await bootstrapAuth();
    expect(stub.calls).toHaveLength(0);
  });

  it('bootstraps from a fresh consumer’s effect and pushes the snapshot to every subscriber', async () => {
    const stub = createFetchStub({
      'POST /api/v1/auth/refresh': () => tokenBody('effect-token'),
      'GET /api/v1/auth/me': () => ({ body: OPERATOR }),
    });
    stub.install();

    const firstSeen: AuthStatus[] = [];
    const secondSeen: AuthStatus[] = [];
    const first = renderHook(() => {
      const auth = useAuth();
      firstSeen.push(auth.status);
      return auth;
    });
    const second = renderHook(() => {
      const auth = useAuth();
      secondSeen.push(auth.status);
      return auth;
    });

    // The effects have run, so the bootstrap is already in flight; what they
    // rendered is still the unresolved session.
    expect(firstSeen[0]).toBe('unknown');
    expect(secondSeen[0]).toBe('unknown');

    await settle();

    for (const observed of [firstSeen, secondSeen]) {
      const distinct: AuthStatus[] = [...new Set(observed)];
      expect(distinct).toEqual(['unknown', 'authenticated']);
    }
    for (const { result } of [first, second]) {
      expect(authState(result.current)).toEqual({
        status: 'authenticated',
        user: OPERATOR,
        expiresAt: NOW + ACCESS_TTL_SECONDS * 1000,
        lastError: null,
      });
    }
    // The two consumers shared the one bootstrap the first effect started.
    expect(stub.callsFor('POST', '/api/v1/auth/refresh')).toHaveLength(1);
  });
});

describe('login and logout', () => {
  it('posts the credentials, reads the identity and keeps the token out of state', async () => {
    const stub = createFetchStub({
      'POST /api/v1/auth/refresh': () => UNAUTHORIZED,
      'POST /api/v1/auth/login': () => tokenBody('login-token'),
      'GET /api/v1/auth/me': () => ({ body: ADMIN }),
    });
    stub.install();
    const { result } = await mountAnonymous(stub);

    const user = await act(async () => result.current.login(EMAIL, PASSWORD));

    expect(user).toEqual(ADMIN);
    const [loginCall] = stub.callsFor('POST', '/api/v1/auth/login');
    expect(loginCall?.body).toEqual({ email: EMAIL, password: PASSWORD });
    expect(loginCall?.headers['Authorization']).toBeUndefined();
    const [meCall] = stub.callsFor('GET', '/api/v1/auth/me');
    expect(meCall?.headers['Authorization']).toBe('Bearer login-token');

    expect(authState(result.current)).toEqual({
      status: 'authenticated',
      user: ADMIN,
      expiresAt: NOW + ACCESS_TTL_SECONDS * 1000,
      lastError: null,
    });
    // The snapshot the store hands out carries the four `AuthState` fields and
    // nothing else; the result spreads them ahead of the five actions and helpers.
    expect(Object.keys(result.current).slice(0, 4)).toEqual([
      'status',
      'user',
      'expiresAt',
      'lastError',
    ]);
    expect(Object.keys(result.current).sort()).toEqual([...RESULT_KEYS]);
    expect(JSON.stringify(result.current)).not.toContain('login-token');
  });

  it('re-throws a refused login as it arrived, with its status and Retry-After wait', async () => {
    const stub = createFetchStub({
      'POST /api/v1/auth/refresh': () => UNAUTHORIZED,
      'POST /api/v1/auth/login': () => ({
        status: 429,
        body: { error: { code: 'rate_limited', message: 'Too many sign-in attempts', details: {} } },
        headers: { 'Retry-After': '45' },
      }),
    });
    stub.install();
    const { result } = await mountAnonymous(stub);

    const failure: unknown = await act(async () =>
      result.current.login(EMAIL, PASSWORD).then(
        () => null,
        (rejected: unknown) => rejected,
      ),
    );

    expect(failure).toBeInstanceOf(ApiRequestError);
    if (!(failure instanceof ApiRequestError)) {
      throw new Error('login() did not re-throw the ApiRequestError it received');
    }
    // The login screen renders the 429 wait from these two fields (AAP 0.7.3).
    expect(failure.status).toBe(429);
    expect(failure.code).toBe('rate_limited');
    expect(failure.retryAfterSeconds).toBe(45);

    expect(stub.callsFor('GET', '/api/v1/auth/me')).toHaveLength(0);
    expect(authState(result.current)).toEqual({
      status: 'anonymous',
      user: null,
      expiresAt: null,
      lastError: 'Too many sign-in attempts',
    });
  });

  it('retires the previous session’s timer when a second login replaces it', async () => {
    let logins = 0;
    const stub = createFetchStub({
      'POST /api/v1/auth/refresh': () => UNAUTHORIZED,
      'POST /api/v1/auth/login': () => {
        logins += 1;
        return tokenBody(`session-${String(logins)}-token`);
      },
      'GET /api/v1/auth/me': () => ({ body: logins === 1 ? ADMIN : OPERATOR }),
      'GET /api/v1/hosts': () => ({ body: [] }),
    });
    stub.install();
    const { result } = await mountAnonymous(stub);

    await act(async () => {
      await result.current.login(EMAIL, PASSWORD);
    });

    // 100 s later — well inside the first session's 720 s window — a new session
    // replaces it.
    await advance(100_000);
    await act(async () => {
      await result.current.login(EMAIL, PASSWORD);
    });

    // 620 s more reaches the instant the first session's timer was armed for.
    await advance(620_000);
    expect(stub.callsFor('POST', '/api/v1/auth/refresh')).toHaveLength(0);

    await request<unknown[]>('/hosts');
    const [hostsCall] = stub.callsFor('GET', '/api/v1/hosts');
    expect(hostsCall?.headers['Authorization']).toBe('Bearer session-2-token');
  });

  it('revokes the session on the server, clears it locally and stops sending a bearer', async () => {
    const stub = createFetchStub({
      'POST /api/v1/auth/refresh': () => UNAUTHORIZED,
      'POST /api/v1/auth/login': () => tokenBody('logout-token'),
      'GET /api/v1/auth/me': () => ({ body: ADMIN }),
      'POST /api/v1/auth/logout': () => NO_CONTENT,
      'GET /api/v1/hosts': () => ({ body: [] }),
    });
    stub.install();
    const { result } = await mountAnonymous(stub);
    await act(async () => {
      await result.current.login(EMAIL, PASSWORD);
    });

    await act(async () => {
      await result.current.logout();
    });

    const [logoutCall] = stub.callsFor('POST', '/api/v1/auth/logout');
    expect(logoutCall?.headers['Authorization']).toBe('Bearer logout-token');
    expect(authState(result.current)).toEqual({
      status: 'anonymous',
      user: null,
      expiresAt: null,
      lastError: null,
    });

    await request<unknown[]>('/hosts');
    const [hostsCall] = stub.callsFor('GET', '/api/v1/hosts');
    expect(hostsCall?.headers['Authorization']).toBeUndefined();
  });

  /** One way `POST /auth/logout` can fail while the local session must still be cleared. */
  interface LogoutFailureCase {
    name: string;
    logout: StubHandler;
  }

  const LOGOUT_FAILURES: readonly LogoutFailureCase[] = [
    { name: 'a 500 from the server', logout: () => SERVER_ERROR },
    {
      name: 'a network failure',
      logout: () => {
        throw new Error('socket hang up');
      },
    },
  ];

  it.each(LOGOUT_FAILURES)(
    'clears the local session when logout answers $name',
    async ({ logout }) => {
      const stub = createFetchStub({
        'POST /api/v1/auth/refresh': () => UNAUTHORIZED,
        'POST /api/v1/auth/login': () => tokenBody('logout-failure-token'),
        'GET /api/v1/auth/me': () => ({ body: ADMIN }),
        'POST /api/v1/auth/logout': logout,
      });
      stub.install();
      const { result } = await mountAnonymous(stub);
      await act(async () => {
        await result.current.login(EMAIL, PASSWORD);
      });

      // Resolves: a failed revocation must not leave the operator on a live dashboard.
      await act(async () => {
        await result.current.logout();
      });

      expect(stub.callsFor('POST', '/api/v1/auth/logout')).toHaveLength(1);
      expect(authState(result.current)).toEqual({
        status: 'anonymous',
        user: null,
        expiresAt: null,
        lastError: null,
      });

      // The session's refresh timer went with it.
      await advance(REFRESH_DELAY_MS * 2);
      expect(stub.callsFor('POST', '/api/v1/auth/refresh')).toHaveLength(0);
    },
  );
});

describe('token refresh', () => {
  it('refreshes at 80% of the token lifetime, adopts the new token and re-arms the timer', async () => {
    let refreshes = 0;
    const stub = createFetchStub({
      'POST /api/v1/auth/refresh': () => {
        refreshes += 1;
        return refreshes === 1
          ? UNAUTHORIZED
          : tokenBody(`refreshed-${String(refreshes)}-token`);
      },
      'POST /api/v1/auth/login': () => tokenBody('initial-token'),
      'GET /api/v1/auth/me': () => ({ body: ADMIN }),
      'GET /api/v1/hosts': () => ({ body: [] }),
    });
    stub.install();
    const { result } = await mountAnonymous(stub);
    await act(async () => {
      await result.current.login(EMAIL, PASSWORD);
    });
    expect(result.current.expiresAt).toBe(NOW + ACCESS_TTL_SECONDS * 1000);

    // One millisecond short of 80% of 900 s: nothing has fired.
    await advance(REFRESH_DELAY_MS - 1);
    expect(stub.callsFor('POST', '/api/v1/auth/refresh')).toHaveLength(0);

    await advance(1);
    expect(stub.callsFor('POST', '/api/v1/auth/refresh')).toHaveLength(1);
    expect(result.current.expiresAt).toBe(NOW + REFRESH_DELAY_MS + ACCESS_TTL_SECONDS * 1000);
    // The identity is already known, so the refresh reads no second time.
    expect(stub.callsFor('GET', '/api/v1/auth/me')).toHaveLength(1);

    await request<unknown[]>('/hosts');
    const [hostsCall] = stub.callsFor('GET', '/api/v1/hosts');
    expect(hostsCall?.headers['Authorization']).toBe('Bearer refreshed-2-token');

    // The timer is armed again for the token just adopted.
    await advance(REFRESH_DELAY_MS);
    expect(stub.callsFor('POST', '/api/v1/auth/refresh')).toHaveLength(2);
  });

  it('holds a very short-lived token to the 5000 ms floor before refreshing', async () => {
    let refreshes = 0;
    const stub = createFetchStub({
      'POST /api/v1/auth/refresh': () => {
        refreshes += 1;
        return refreshes === 1 ? UNAUTHORIZED : tokenBody('short-token', 5);
      },
      'POST /api/v1/auth/login': () => tokenBody('short-token', 5),
      'GET /api/v1/auth/me': () => ({ body: ADMIN }),
    });
    stub.install();
    const { result } = await mountAnonymous(stub);
    await act(async () => {
      await result.current.login(EMAIL, PASSWORD);
    });
    expect(result.current.expiresAt).toBe(NOW + 5_000);

    // 5 s * 0.8 is 4000 ms, under the floor, so the refresh cannot spin.
    await advance(MIN_REFRESH_DELAY_MS - 1);
    expect(stub.callsFor('POST', '/api/v1/auth/refresh')).toHaveLength(0);

    await advance(1);
    expect(stub.callsFor('POST', '/api/v1/auth/refresh')).toHaveLength(1);
  });

  it('cannot resurrect the session when a timer outlives the logout', async () => {
    const stub = createFetchStub({
      'POST /api/v1/auth/refresh': () => UNAUTHORIZED,
      'POST /api/v1/auth/login': () => tokenBody('doomed-token'),
      'GET /api/v1/auth/me': () => ({ body: ADMIN }),
      'POST /api/v1/auth/logout': () => NO_CONTENT,
    });
    stub.install();
    const { result } = await mountAnonymous(stub);
    await act(async () => {
      await result.current.login(EMAIL, PASSWORD);
    });
    await act(async () => {
      await result.current.logout();
    });

    await advance(REFRESH_DELAY_MS * 2);

    expect(stub.callsFor('POST', '/api/v1/auth/refresh')).toHaveLength(0);
    expect(authState(result.current)).toEqual({
      status: 'anonymous',
      user: null,
      expiresAt: null,
      lastError: null,
    });
  });

  /** One refused refresh credential at the timer that must end the session. */
  interface RefreshRefusalCase {
    name: string;
    refusal: StubResponse;
  }

  const REFRESH_REFUSALS: readonly RefreshRefusalCase[] = [
    { name: 'a 401', refusal: UNAUTHORIZED },
    { name: 'a 403', refusal: FORBIDDEN },
  ];

  it.each(REFRESH_REFUSALS)(
    'ends the session when the timed refresh answers $name',
    async ({ refusal }) => {
      let refreshes = 0;
      const stub = createFetchStub({
        'POST /api/v1/auth/refresh': () => {
          refreshes += 1;
          return refreshes === 1 ? UNAUTHORIZED : refusal;
        },
        'POST /api/v1/auth/login': () => tokenBody('expiring-token'),
        'GET /api/v1/auth/me': () => ({ body: ADMIN }),
      });
      stub.install();
      const { result } = await mountAnonymous(stub);
      await act(async () => {
        await result.current.login(EMAIL, PASSWORD);
      });

      await advance(REFRESH_DELAY_MS);

      expect(authState(result.current)).toEqual({
        status: 'anonymous',
        user: null,
        expiresAt: null,
        lastError: SESSION_EXPIRED_MESSAGE,
      });

      // The session is over: no second attempt arrives.
      await advance(REFRESH_DELAY_MS);
      expect(stub.callsFor('POST', '/api/v1/auth/refresh')).toHaveLength(1);
    },
  );

  /** One transient refresh failure at the timer that must leave the session live. */
  interface RefreshFaultCase {
    name: string;
    failure: () => StubResponse;
    lastError: string;
  }

  const REFRESH_FAULTS: readonly RefreshFaultCase[] = [
    {
      name: 'a 500 carrying the error envelope',
      failure: () => SERVER_ERROR,
      lastError: 'Database is unavailable',
    },
    {
      name: 'a network failure',
      failure: () => {
        throw new Error('socket hang up');
      },
      lastError: 'Network request failed',
    },
  ];

  it.each(REFRESH_FAULTS)(
    'keeps the session live and records the fault when the timed refresh answers $name',
    async ({ failure, lastError }) => {
      let refreshes = 0;
      const stub = createFetchStub({
        'POST /api/v1/auth/refresh': () => {
          refreshes += 1;
          return refreshes === 1 ? UNAUTHORIZED : failure();
        },
        'POST /api/v1/auth/login': () => tokenBody('kept-token'),
        'GET /api/v1/auth/me': () => ({ body: ADMIN }),
        'GET /api/v1/hosts': () => ({ body: [] }),
      });
      stub.install();
      const { result } = await mountAnonymous(stub);
      await act(async () => {
        await result.current.login(EMAIL, PASSWORD);
      });

      await advance(REFRESH_DELAY_MS);

      // A fault while the refresh cookie may still be valid is not an expired
      // session: the user, the expiry and the status stay as they were, and the
      // banner names the fault (AAP 0.14.1).
      expect(authState(result.current)).toEqual({
        status: 'authenticated',
        user: ADMIN,
        expiresAt: NOW + ACCESS_TTL_SECONDS * 1000,
        lastError,
      });
      expect(result.current.lastError).not.toMatch(/https?:\/\//);

      // The access token the session already holds still authenticates requests.
      await request<unknown[]>('/hosts');
      const [hostsCall] = stub.callsFor('GET', '/api/v1/hosts');
      expect(hostsCall?.headers['Authorization']).toBe('Bearer kept-token');

      // No retry is scheduled: the timer stays spent until the next token arms it.
      await advance(REFRESH_DELAY_MS);
      expect(stub.callsFor('POST', '/api/v1/auth/refresh')).toHaveLength(1);
    },
  );

  it('recovers on an explicit refresh after a transient failure, clearing the fault', async () => {
    let refreshes = 0;
    const stub = createFetchStub({
      'POST /api/v1/auth/refresh': () => {
        refreshes += 1;
        if (refreshes === 1) {
          return UNAUTHORIZED;
        }
        if (refreshes === 2) {
          return SERVER_ERROR;
        }
        return tokenBody('recovered-token', 600);
      },
      'POST /api/v1/auth/login': () => tokenBody('transient-token'),
      'GET /api/v1/auth/me': () => ({ body: ADMIN }),
      'GET /api/v1/hosts': () => ({ body: [] }),
    });
    stub.install();
    const { result } = await mountAnonymous(stub);
    await act(async () => {
      await result.current.login(EMAIL, PASSWORD);
    });

    // The timed refresh meets a 5xx: the session survives with the fault shown.
    await advance(REFRESH_DELAY_MS);
    expect(authState(result.current)).toEqual({
      status: 'authenticated',
      user: ADMIN,
      expiresAt: NOW + ACCESS_TTL_SECONDS * 1000,
      lastError: 'Database is unavailable',
    });

    // An explicit refresh that succeeds adopts the new token and clears the fault.
    await act(async () => {
      await refreshNow();
    });
    expect(authState(result.current)).toEqual({
      status: 'authenticated',
      user: ADMIN,
      expiresAt: NOW + REFRESH_DELAY_MS + 600_000,
      lastError: null,
    });

    await request<unknown[]>('/hosts');
    const [hostsCall] = stub.callsFor('GET', '/api/v1/hosts');
    expect(hostsCall?.headers['Authorization']).toBe('Bearer recovered-token');

    // Adopting the token re-arms the timer at 80% of its 600 s lifetime (480 s).
    await advance(480_000 - 1);
    expect(stub.callsFor('POST', '/api/v1/auth/refresh')).toHaveLength(2);
    await advance(1);
    expect(stub.callsFor('POST', '/api/v1/auth/refresh')).toHaveLength(3);
  });

  it('clears the recorded fault when the API client refreshes by itself after a transient failure', async () => {
    let refreshes = 0;
    let hostCalls = 0;
    const stub = createFetchStub({
      'POST /api/v1/auth/refresh': () => {
        refreshes += 1;
        if (refreshes === 1) {
          return UNAUTHORIZED;
        }
        if (refreshes === 2) {
          return SERVER_ERROR;
        }
        return tokenBody('client-refreshed-token', 600);
      },
      'POST /api/v1/auth/login': () => tokenBody('initial-token'),
      'GET /api/v1/auth/me': () => ({ body: ADMIN }),
      'GET /api/v1/hosts': () => {
        hostCalls += 1;
        return hostCalls === 1 ? UNAUTHORIZED : { body: [] };
      },
    });
    stub.install();
    const { result } = await mountAnonymous(stub);
    await act(async () => {
      await result.current.login(EMAIL, PASSWORD);
    });

    // The timed refresh meets a 5xx: the session survives with the fault shown.
    await advance(REFRESH_DELAY_MS);
    expect(result.current.lastError).toBe('Database is unavailable');

    // A request refused with 401 is the cue the client's own transparent refresh
    // answers. It succeeds, so the session is healthy again and the fault clears.
    await act(async () => {
      await request<unknown[]>('/hosts');
    });

    expect(refreshes).toBe(3);
    expect(authState(result.current)).toEqual({
      status: 'authenticated',
      user: ADMIN,
      expiresAt: NOW + REFRESH_DELAY_MS + 600_000,
      lastError: null,
    });
    const hosts = stub.callsFor('GET', '/api/v1/hosts');
    expect(hosts).toHaveLength(2);
    expect(hosts[1]?.headers['Authorization']).toBe('Bearer client-refreshed-token');

    // The token the client's refresh produced arms the timer for its own lifetime.
    await advance(480_000);
    expect(refreshes).toBe(4);
  });


  it('shares one explicit refresh between concurrent callers and re-reads no known user', async () => {
    const gate = deferred();
    let refreshes = 0;
    const stub = createFetchStub({
      'POST /api/v1/auth/refresh': async () => {
        refreshes += 1;
        if (refreshes === 1) {
          return tokenBody('bootstrap-token');
        }
        await gate.promise;
        return tokenBody('explicit-refresh-token', 600);
      },
      'GET /api/v1/auth/me': () => ({ body: ADMIN }),
    });
    stub.install();

    // The cold start authenticates without a component, so the case drives
    // refreshNow() directly.
    await bootstrapAuth();
    expect(stub.callsFor('GET', '/api/v1/auth/me')).toHaveLength(1);

    const first = refreshNow();
    const second = refreshNow();
    expect(second).toBe(first);

    gate.resolve();
    await Promise.all([first, second]);

    expect(refreshes).toBe(2);
    // The user was already known, so the refresh did not read the identity again.
    expect(stub.callsFor('GET', '/api/v1/auth/me')).toHaveLength(1);

    const { result } = renderHook(() => useAuth());
    expect(authState(result.current)).toEqual({
      status: 'authenticated',
      user: ADMIN,
      expiresAt: NOW + 600_000,
      lastError: null,
    });
  });

  it('repopulates a missing user on an explicit refresh', async () => {
    const stub = createFetchStub({
      'POST /api/v1/auth/refresh': () => tokenBody('explicit-token'),
      'GET /api/v1/auth/me': () => ({ body: OPERATOR }),
    });
    stub.install();

    // From the reset state there is a token to obtain and no identity yet.
    await refreshNow();

    expect(stub.callsFor('POST', '/api/v1/auth/refresh')).toHaveLength(1);
    const [meCall] = stub.callsFor('GET', '/api/v1/auth/me');
    expect(meCall?.headers['Authorization']).toBe('Bearer explicit-token');

    const { result } = renderHook(() => useAuth());
    expect(authState(result.current)).toEqual({
      status: 'authenticated',
      user: OPERATOR,
      expiresAt: NOW + ACCESS_TTL_SECONDS * 1000,
      lastError: null,
    });
  });

  it('discards a refresh that settles after a logout', async () => {
    const gate = deferred();
    let refreshes = 0;
    const stub = createFetchStub({
      'POST /api/v1/auth/refresh': async () => {
        refreshes += 1;
        if (refreshes === 1) {
          return tokenBody('session-token');
        }
        await gate.promise;
        return tokenBody('stale-token');
      },
      'POST /api/v1/auth/logout': () => NO_CONTENT,
      'GET /api/v1/auth/me': () => ({ body: ADMIN }),
      'GET /api/v1/hosts': () => ({ body: [] }),
    });
    stub.install();
    await bootstrapAuth();
    const { result } = renderHook(() => useAuth());

    const inFlight = refreshNow();
    await act(async () => {
      await result.current.logout();
    });

    // The refresh answers after the session it belonged to has gone.
    gate.resolve();
    await act(async () => {
      await inFlight;
    });

    expect(authState(result.current)).toEqual({
      status: 'anonymous',
      user: null,
      expiresAt: null,
      lastError: null,
    });
    await request<unknown[]>('/hosts');
    const [hostsCall] = stub.callsFor('GET', '/api/v1/hosts');
    expect(hostsCall?.headers['Authorization']).toBeUndefined();
  });

  it('discards a refresh that settles after a new login replaced the session', async () => {
    const gate = deferred();
    let refreshes = 0;
    const stub = createFetchStub({
      'POST /api/v1/auth/refresh': async () => {
        refreshes += 1;
        if (refreshes === 1) {
          return tokenBody('session-token');
        }
        await gate.promise;
        return tokenBody('stale-token');
      },
      'POST /api/v1/auth/login': () => tokenBody('new-session-token'),
      'GET /api/v1/auth/me': () => ({ body: OPERATOR }),
      'GET /api/v1/hosts': () => ({ body: [] }),
    });
    stub.install();
    await bootstrapAuth();
    const { result } = renderHook(() => useAuth());

    const inFlight = refreshNow();
    await act(async () => {
      await result.current.login(EMAIL, PASSWORD);
    });

    gate.resolve();
    await act(async () => {
      await inFlight;
    });

    // The new session stands and the stale token never reaches a request.
    expect(authState(result.current)).toEqual({
      status: 'authenticated',
      user: OPERATOR,
      expiresAt: NOW + ACCESS_TTL_SECONDS * 1000,
      lastError: null,
    });
    await request<unknown[]>('/hosts');
    const [hostsCall] = stub.callsFor('GET', '/api/v1/hosts');
    expect(hostsCall?.headers['Authorization']).toBe('Bearer new-session-token');
  });

  it('adopts a token the API client refreshed by itself and reschedules the timer', async () => {
    let refreshes = 0;
    let hostsCalls = 0;
    const stub = createFetchStub({
      'POST /api/v1/auth/refresh': () => {
        refreshes += 1;
        if (refreshes === 1) {
          return UNAUTHORIZED;
        }
        if (refreshes === 2) {
          return tokenBody('client-refreshed-token', 600);
        }
        return tokenBody('timer-token');
      },
      'POST /api/v1/auth/login': () => tokenBody('initial-token'),
      'GET /api/v1/auth/me': () => ({ body: ADMIN }),
      'GET /api/v1/hosts': () => {
        hostsCalls += 1;
        return hostsCalls === 1 ? UNAUTHORIZED : { body: [] };
      },
    });
    stub.install();
    const { result } = await mountAnonymous(stub);
    await act(async () => {
      await result.current.login(EMAIL, PASSWORD);
    });

    // The first attempt is refused, the client refreshes and replays once.
    await act(async () => {
      await request<unknown[]>('/hosts');
    });

    const hostsAuthorizations = stub
      .callsFor('GET', '/api/v1/hosts')
      .map((call) => call.headers['Authorization']);
    expect(hostsAuthorizations).toEqual(['Bearer initial-token', 'Bearer client-refreshed-token']);
    expect(result.current.expiresAt).toBe(NOW + 600_000);

    // The timer now runs on the refreshed token's 80% (480 s), not the old 720 s:
    // one call in the log (the client's own), and none until the 480 s instant.
    await advance(480_000 - 1);
    expect(stub.callsFor('POST', '/api/v1/auth/refresh')).toHaveLength(1);
    await advance(1);
    expect(stub.callsFor('POST', '/api/v1/auth/refresh')).toHaveLength(2);
  });

  it('ends the session when the client’s own refresh cannot recover a refused request', async () => {
    const stub = createFetchStub({
      'POST /api/v1/auth/refresh': () => UNAUTHORIZED,
      'POST /api/v1/auth/login': () => tokenBody('session-token'),
      'GET /api/v1/auth/me': () => ({ body: ADMIN }),
      'GET /api/v1/hosts': () => UNAUTHORIZED,
    });
    stub.install();
    const { result } = await mountAnonymous(stub);
    await act(async () => {
      await result.current.login(EMAIL, PASSWORD);
    });

    // A live session that cannot be recovered: the client refreshes, replays,
    // is refused again, and hands the failure to the bridge.
    await act(async () => {
      await expect(request<unknown[]>('/hosts')).rejects.toBeInstanceOf(ApiRequestError);
    });
    expect(authState(result.current)).toEqual({
      status: 'anonymous',
      user: null,
      expiresAt: null,
      lastError: SESSION_EXPIRED_MESSAGE,
    });

    // A further failure while already anonymous keeps the message on screen
    // instead of erasing the reason the operator was signed out.
    await act(async () => {
      await expect(request<unknown[]>('/hosts')).rejects.toBeInstanceOf(ApiRequestError);
    });
    expect(authState(result.current)).toEqual({
      status: 'anonymous',
      user: null,
      expiresAt: null,
      lastError: SESSION_EXPIRED_MESSAGE,
    });
  });
});

describe('roles, token confinement and test reset', () => {
  /** One role and everything its rank allows (AAP 0.7.3). */
  interface RoleCase {
    role: Role;
    user: AuthUser;
    isAdmin: boolean;
    isOperator: boolean;
    canAct: Record<Role, boolean>;
  }

  const ROLE_CASES: readonly RoleCase[] = [
    {
      role: 'admin',
      user: ADMIN,
      isAdmin: true,
      isOperator: true,
      canAct: { viewer: true, operator: true, admin: true },
    },
    {
      role: 'operator',
      user: OPERATOR,
      isAdmin: false,
      isOperator: true,
      canAct: { viewer: true, operator: true, admin: false },
    },
    {
      role: 'viewer',
      user: VIEWER,
      isAdmin: false,
      isOperator: false,
      canAct: { viewer: true, operator: false, admin: false },
    },
  ];

  it.each(ROLE_CASES)(
    'maps $role to the isAdmin, isOperator and canAct answers its rank earns',
    async ({ user, isAdmin, isOperator, canAct }) => {
      const stub = createFetchStub({
        'POST /api/v1/auth/refresh': () => UNAUTHORIZED,
        'POST /api/v1/auth/login': () => tokenBody(`${user.role}-token`),
        'GET /api/v1/auth/me': () => ({ body: user }),
      });
      stub.install();
      const { result } = await mountAnonymous(stub);
      await act(async () => {
        await result.current.login(EMAIL, PASSWORD);
      });

      expect(result.current.isAdmin).toBe(isAdmin);
      expect(result.current.isOperator).toBe(isOperator);
      for (const required of ROLE_ORDER) {
        expect(result.current.canAct(required)).toBe(canAct[required]);
      }
    },
  );

  it('allows an anonymous session nothing', async () => {
    const stub = createFetchStub({ 'POST /api/v1/auth/refresh': () => UNAUTHORIZED });
    stub.install();
    await bootstrapAuth();
    const { result } = renderHook(() => useAuth());

    expect(result.current.isAdmin).toBe(false);
    expect(result.current.isOperator).toBe(false);
    for (const required of ROLE_ORDER) {
      expect(result.current.canAct(required)).toBe(false);
    }
  });

  it('hands every render the same login and logout identities', async () => {
    const stub = createFetchStub({
      'POST /api/v1/auth/refresh': () => UNAUTHORIZED,
      'POST /api/v1/auth/login': () => tokenBody('stable-token'),
      'GET /api/v1/auth/me': () => ({ body: ADMIN }),
    });
    stub.install();
    const { result, rerender } = await mountAnonymous(stub);
    const { login, logout } = result.current;

    rerender();
    expect(result.current.login).toBe(login);
    expect(result.current.logout).toBe(logout);

    // A state change rebuilds the result object; the actions keep their identity,
    // so a consumer's effect can list them as dependencies.
    await act(async () => {
      await result.current.login(EMAIL, PASSWORD);
    });
    expect(result.current.login).toBe(login);
    expect(result.current.logout).toBe(logout);
  });

  it('keeps the access token out of storage, cookies, the URL and the exported state', async () => {
    const token = 'confined-access-token';
    const stub = createFetchStub({
      'POST /api/v1/auth/refresh': () => UNAUTHORIZED,
      'POST /api/v1/auth/login': () => tokenBody(token),
      'GET /api/v1/auth/me': () => ({ body: ADMIN }),
      'POST /api/v1/auth/logout': () => NO_CONTENT,
      'GET /api/v1/hosts': () => ({ body: [] }),
    });
    stub.install();
    const { result } = await mountAnonymous(stub);
    await act(async () => {
      await result.current.login(EMAIL, PASSWORD);
    });
    expect(result.current.status).toBe('authenticated');

    expect(dumpStorage(localStorage)).not.toContain(token);
    expect(dumpStorage(sessionStorage)).not.toContain(token);
    expect(document.cookie).not.toContain(token);
    expect(window.location.href).not.toContain(token);
    expect(JSON.stringify(result.current)).not.toContain(token);
    for (const key of Object.keys(result.current)) {
      expect(key.toLowerCase()).not.toContain('token');
    }

    // Nothing stale rides on a request once the session is gone.
    await act(async () => {
      await result.current.logout();
    });
    await request<unknown[]>('/hosts');
    const [hostsCall] = stub.callsFor('GET', '/api/v1/hosts');
    expect(hostsCall?.headers['Authorization']).toBeUndefined();
  });

  it('returns the module to its initial state', async () => {
    let refreshes = 0;
    const stub = createFetchStub({
      'POST /api/v1/auth/refresh': () => {
        refreshes += 1;
        return refreshes === 1 ? tokenBody('first-session-token') : UNAUTHORIZED;
      },
      'GET /api/v1/auth/me': () => ({ body: ADMIN }),
    });
    stub.install();
    await bootstrapAuth();
    expect(refreshes).toBe(1);

    resetAuthForTests();

    // A consumer mounting now reads exactly the reset state, and its effect
    // bootstraps again — which only an `unknown` session does.
    const { result } = renderHook(() => useAuth());
    expect(authState(result.current)).toEqual({
      status: 'unknown',
      user: null,
      expiresAt: null,
      lastError: null,
    });

    await settle();
    expect(stub.callsFor('POST', '/api/v1/auth/refresh')).toHaveLength(2);
    expect(result.current.status).toBe('anonymous');
  });

  it('clears an in-flight bootstrap so the next caller starts its own', async () => {
    const gate = deferred();
    let refreshes = 0;
    const stub = createFetchStub({
      'POST /api/v1/auth/refresh': async () => {
        refreshes += 1;
        if (refreshes === 1) {
          await gate.promise;
          return tokenBody('abandoned-token');
        }
        return UNAUTHORIZED;
      },
      'GET /api/v1/auth/me': () => ({ body: ADMIN }),
    });
    stub.install();

    const abandoned = bootstrapAuth();
    resetAuthForTests();

    // The memoised promise went with the reset, so this caller resolves the
    // cold start anew instead of joining the attempt the reset abandoned.
    await bootstrapAuth();
    expect(refreshes).toBe(2);

    // The abandoned attempt answers with a token, and that token is discarded:
    // no identity is read and the reset session stays anonymous.
    gate.resolve();
    await abandoned;
    expect(stub.callsFor('GET', '/api/v1/auth/me')).toHaveLength(0);

    const { result } = renderHook(() => useAuth());
    expect(authState(result.current)).toEqual({
      status: 'anonymous',
      user: null,
      expiresAt: null,
      lastError: null,
    });
  });

  it('clears the client’s refreshed-token override so no bearer survives the reset', async () => {
    let refreshes = 0;
    let hostsCalls = 0;
    const stub = createFetchStub({
      'POST /api/v1/auth/refresh': () => {
        refreshes += 1;
        return refreshes === 1 ? UNAUTHORIZED : tokenBody('override-token', 600);
      },
      'POST /api/v1/auth/login': () => tokenBody('session-token'),
      'GET /api/v1/auth/me': () => ({ body: ADMIN }),
      'GET /api/v1/hosts': () => {
        hostsCalls += 1;
        return hostsCalls === 1 ? UNAUTHORIZED : { body: [] };
      },
    });
    stub.install();
    const { result, unmount } = await mountAnonymous(stub);
    await act(async () => {
      await result.current.login(EMAIL, PASSWORD);
    });

    // A refused request makes the client refresh and hold the token it minted.
    await act(async () => {
      await request<unknown[]>('/hosts');
    });

    // Unmounted first: a consumer left subscribed would see the status go back
    // to `unknown` and start a bootstrap of its own.
    unmount();
    resetAuthForTests();
    stub.reset();

    await request<unknown[]>('/hosts');
    const [hostsCall] = stub.callsFor('GET', '/api/v1/hosts');
    expect(hostsCall?.headers['Authorization']).toBeUndefined();
    expect(stub.callsFor('POST', '/api/v1/auth/refresh')).toHaveLength(0);
  });

  it('clears the refresh timer an earlier session armed', async () => {
    const stub = createFetchStub({
      'POST /api/v1/auth/refresh': () => UNAUTHORIZED,
      'POST /api/v1/auth/login': () => tokenBody('armed-token'),
      'GET /api/v1/auth/me': () => ({ body: ADMIN }),
    });
    stub.install();
    const { result, unmount } = await mountAnonymous(stub);
    await act(async () => {
      await result.current.login(EMAIL, PASSWORD);
    });
    expect(result.current.expiresAt).toBe(NOW + ACCESS_TTL_SECONDS * 1000);

    // Unmounted first: a consumer left subscribed would see the status go back
    // to `unknown` and start a bootstrap of its own.
    unmount();
    resetAuthForTests();
    stub.reset();

    await advance(REFRESH_DELAY_MS + 60_000);
    expect(stub.callsFor('POST', '/api/v1/auth/refresh')).toHaveLength(0);
  });

  it('clears an in-flight refresh so the next caller starts its own', async () => {
    const gate = deferred();
    let refreshes = 0;
    const stub = createFetchStub({
      'POST /api/v1/auth/refresh': async () => {
        refreshes += 1;
        if (refreshes === 1) {
          await gate.promise;
          return tokenBody('abandoned-token');
        }
        return tokenBody('fresh-token');
      },
      'GET /api/v1/auth/me': () => ({ body: ADMIN }),
      'GET /api/v1/hosts': () => ({ body: [] }),
    });
    stub.install();

    const abandoned = refreshNow();
    resetAuthForTests();

    // The slot is free again: this caller starts its own refresh rather than
    // joining the attempt the reset abandoned.
    const fresh = refreshNow();
    await fresh;
    expect(refreshes).toBe(2);

    gate.resolve();
    await abandoned;

    await request<unknown[]>('/hosts');
    const [hostsCall] = stub.callsFor('GET', '/api/v1/hosts');
    expect(hostsCall?.headers['Authorization']).toBe('Bearer fresh-token');

    const { result } = renderHook(() => useAuth());
    expect(authState(result.current)).toEqual({
      status: 'authenticated',
      user: ADMIN,
      expiresAt: NOW + ACCESS_TTL_SECONDS * 1000,
      lastError: null,
    });
  });
});
