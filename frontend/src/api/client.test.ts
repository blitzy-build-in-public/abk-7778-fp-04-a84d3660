/**
 * Session-replacement tests for the API client's transparent refresh
 * (`frontend/src/api/client.ts`, AAP 0.7.1: typed fetch wrapper with auth
 * header and 401 refresh; AAP 0.4.5: a logout ends the session, and a client
 * that reconnects does so through a fresh token).
 *
 * The refresh path is the one place this module holds a token of its own:
 * `useAuth` owns the session, `setAuthBridge` installs its callbacks, and a
 * `401` mints a new access token through `POST /api/v1/auth/refresh`. What
 * these tests pin is that a refresh belongs to the session that asked for it.
 * A logout or a new login replaces the module's session, so a refresh that
 * settles afterwards must be discarded: its token cannot land in the module's
 * override, cannot be reported through `onTokenRefreshed`, and cannot ride on
 * the replayed request.
 *
 * The first case deliberately reinstalls the *same* bridge object, which is
 * what `useAuth` may do across a logout and the next login — an object-identity
 * check would accept that previous session's token as the new session's.
 */
import { describe, expect, it } from 'vitest';

import { createFetchStub } from '../test/render';
import type { StubResponse } from '../test/render';
import { request, setAuthBridge } from './client';
import type { AuthBridge } from './client';

/** The 200 body `POST /api/v1/auth/refresh` answers with. */
function loginResponse(accessToken: string): StubResponse {
  return { body: { access_token: accessToken, expires_in: 900 } };
}

/** The error envelope a refused request carries. */
const UNAUTHORIZED: StubResponse = {
  status: 401,
  body: { error: { code: 'unauthorized', message: 'access token expired', details: {} } },
};

/** A promise a test settles explicitly, so it can interleave two sessions. */
function deferred<T>(): { promise: Promise<T>; resolve: (value: T) => void } {
  let settle: (value: T) => void = () => {
    throw new Error('deferred() settled before its executor ran');
  };
  const promise = new Promise<T>((resolve) => {
    settle = resolve;
  });
  return {
    promise,
    resolve: (value: T) => {
      settle(value);
    },
  };
}

/** A bridge over `getAccessToken` that records what it is told. */
function recordingBridge(getAccessToken: () => string | null): {
  bridge: AuthBridge;
  refreshed: { accessToken: string; expiresIn: number }[];
  unauthorized: number[];
} {
  const refreshed: { accessToken: string; expiresIn: number }[] = [];
  const unauthorized: number[] = [];
  const bridge: AuthBridge = {
    getAccessToken,
    onUnauthorized: () => {
      unauthorized.push(1);
    },
    onTokenRefreshed: (accessToken, expiresIn) => {
      refreshed.push({ accessToken, expiresIn });
    },
  };
  return { bridge, refreshed, unauthorized };
}

/** The bearer header of every recorded call to `method path`. */
function authorizationHeaders(
  stub: ReturnType<typeof createFetchStub>,
  method: string,
  path: string,
): (string | undefined)[] {
  return stub.callsFor(method, path).map((call) => call.headers['Authorization']);
}

describe('transparent refresh across a session replacement', () => {
  it('discards an in-flight refresh when the same bridge object is reinstalled for a new session', async () => {
    // `useAuth` may reinstall one bridge object across a logout and the next
    // login, so the object alone cannot say which session a refresh belongs to.
    let currentToken: string | null = 'old-session-access-token';
    const session = recordingBridge(() => currentToken);
    setAuthBridge(session.bridge);

    const refreshStarted = deferred<void>();
    const refreshGate = deferred<void>();
    let refreshCalls = 0;
    let hostCalls = 0;
    const stub = createFetchStub({
      'POST /api/v1/auth/refresh': async () => {
        refreshCalls += 1;
        refreshStarted.resolve();
        await refreshGate.promise;
        return loginResponse('previous-session-access-token');
      },
      'GET /api/v1/hosts': () => {
        hostCalls += 1;
        return hostCalls === 1 ? UNAUTHORIZED : { body: [] };
      },
    });
    stub.install();

    // The previous session's request is refused and starts a refresh.
    const stale = request<unknown[]>('/hosts');
    await refreshStarted.promise;

    // Logout, then a new login: the same bridge object is installed again,
    // now reporting the new session's access token.
    currentToken = 'new-session-access-token';
    setAuthBridge(session.bridge);

    // The previous session's refresh answers with its own token.
    refreshGate.resolve();
    await stale;

    expect(refreshCalls).toBe(1);
    expect(session.refreshed).toEqual([]);
    expect(session.unauthorized).toEqual([]);

    // A later request in the new session carries the new session's token.
    await request<unknown[]>('/hosts');

    expect(authorizationHeaders(stub, 'GET', '/api/v1/hosts')).toEqual([
      'Bearer old-session-access-token',
      'Bearer new-session-access-token',
      'Bearer new-session-access-token',
    ]);
  });

  it('starts a refresh for the new session instead of joining the previous session’s in-flight one', async () => {
    const previousToken: string | null = 'old-session-access-token';
    const previous = recordingBridge(() => previousToken);
    setAuthBridge(previous.bridge);

    const previousRefreshStarted = deferred<void>();
    const previousRefreshGate = deferred<void>();
    let refreshCalls = 0;
    let hostCalls = 0;
    let serviceCalls = 0;
    const stub = createFetchStub({
      'POST /api/v1/auth/refresh': async () => {
        refreshCalls += 1;
        if (refreshCalls === 1) {
          previousRefreshStarted.resolve();
          await previousRefreshGate.promise;
          return loginResponse('previous-session-access-token');
        }
        return loginResponse('new-session-access-token');
      },
      'GET /api/v1/hosts': () => {
        hostCalls += 1;
        return hostCalls === 1 ? UNAUTHORIZED : { body: [] };
      },
      'GET /api/v1/services': () => {
        serviceCalls += 1;
        return serviceCalls === 1 ? UNAUTHORIZED : { body: [] };
      },
    });
    stub.install();

    const stale = request<unknown[]>('/hosts');
    await previousRefreshStarted.promise;

    // Logout, then login as a new session.
    const nextToken: string | null = 'new-session-access-token';
    const next = recordingBridge(() => nextToken);
    setAuthBridge(next.bridge);

    // The new session's refused request must mint its own token, not wait on
    // the refresh the previous session left in flight.
    await request<unknown[]>('/services');
    expect(refreshCalls).toBe(2);
    expect(next.refreshed).toEqual([{ accessToken: 'new-session-access-token', expiresIn: 900 }]);

    // The previous session's refresh settles afterwards and is discarded.
    previousRefreshGate.resolve();
    await stale;

    expect(previous.refreshed).toEqual([]);
    expect(previous.unauthorized).toEqual([]);
    expect(next.refreshed).toEqual([{ accessToken: 'new-session-access-token', expiresIn: 900 }]);

    expect(authorizationHeaders(stub, 'GET', '/api/v1/services')).toEqual([
      'Bearer new-session-access-token',
      'Bearer new-session-access-token',
    ]);
    expect(authorizationHeaders(stub, 'GET', '/api/v1/hosts')).toEqual([
      'Bearer old-session-access-token',
      'Bearer new-session-access-token',
    ]);
  });
});
