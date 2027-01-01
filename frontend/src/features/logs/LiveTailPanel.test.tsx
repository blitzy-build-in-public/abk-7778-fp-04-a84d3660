/**
 * Behavioural tests for the host a live-tail row names (AAP 0.4.5, 0.7.3,
 * 0.7.5, 0.14.2) and for the fleet read that resolves it.
 *
 * A tail line arrives over `WS /api/v1/logs/tail` carrying `host_id` and no
 * display name, while the stored rows on the same screen print the fleet's
 * host name. Two rules hold the panel to the same identification in both
 * panes:
 *
 * - `toTailRows` resolves a line's `host_id` to the display name the fleet
 *   list carries for it, falls back to the identifier itself for a host no
 *   entry names (a fleet read still loading or failed, or a host created
 *   since), and leaves a blank `host_id` blank so `LogViewer` keeps omitting
 *   the host part of the cell.
 * - The fleet list is read through the shared `useHosts` hook below the role
 *   gate, so a viewer fetches nothing, and the tail's own lines still arrive
 *   only on the socket — no case here advances a timer or waits for a poll.
 *
 * Every fixture is a literal and every assertion reads the DOM the case itself
 * rendered: no case reads the clock, the network or another case's state
 * (AAP 0.14.2).
 */
import { screen, waitFor } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';

import type { AuthUser, HostSummary, LogEntry } from '../../api/types';
import { resetAuthForTests } from '../../hooks/useAuth';
import { createFetchStub, installWebSocketFake, renderWithProviders, seedSessionHint } from '../../test/render';
import type { FetchStub, FetchStubHandlers } from '../../test/render';
import { EMPTY_TAIL_BUFFER, LiveTailPanel, appendTailLines, toTailRows } from './LiveTailPanel';
import type { LogViewerRow } from './LogViewer';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** The host the tailed source belongs to, in the ULID form `hosts.id` carries. */
const HOST_A = '01J9Z0HOST0000000000000001';

/** A host the fleet list does not carry — a line for a host deleted since. */
const UNKNOWN_HOST_ID = '01J9Z0HOST0000000000000009';

/** The display name the fleet list gives {@link HOST_A}: what the column must print. */
const HOST_A_NAME = 'sim-host-a';

/** The fleet list the panel reads, one host carrying a name for `HOST_A`. */
const HOSTS: readonly HostSummary[] = [
  {
    id: HOST_A,
    name: HOST_A_NAME,
    status: 'up',
    last_report_at: '2026-05-04T10:15:00Z',
    report_interval_seconds: 30,
    clock_offset_ms: 0,
    agent_version: '1.0.0',
    token_last_four: null,
    token_created_at: null,
    token_revoked_at: null,
    open_alerts: 0,
    labels: {},
  },
];

/** One line for the host the fleet list names (`LogEntry.id` is the store identity). */
const KNOWN_HOST_LINE: LogEntry = {
  id: 9402,
  ts: '2026-05-04T10:15:30.000Z',
  host_id: HOST_A,
  source: 'app',
  level: 'info',
  message: 'payment-gateway health check ok',
};

/** One line for a host the fleet list does not carry. */
const UNKNOWN_HOST_LINE: LogEntry = {
  id: 9401,
  ts: '2026-05-04T10:15:29.000Z',
  host_id: UNKNOWN_HOST_ID,
  source: 'app',
  level: 'warn',
  message: 'payment-gateway slow upstream',
};

/** The one-use ticket the stubbed ticket endpoint hands back for a tail. */
const TAIL_TICKET = ['fvt', 'tail', 'FIXTURE', '9401'].join('_');

const OPERATOR: AuthUser = { id: 2, email: 'operator@fleetview.local', role: 'operator' };
const VIEWER: AuthUser = { id: 3, email: 'viewer@fleetview.local', role: 'viewer' };

/* ============================================================================
 * Doubles and helpers
 * ========================================================================== */

/** Un-helped resources torn down after each case, newest last. */
let cleanups: (() => void)[] = [];

/** Registers a resource whose `uninstall()` runs after the case. */
function track<T extends { uninstall(): void }>(resource: T): T {
  cleanups.push(() => {
    resource.uninstall();
  });
  return resource;
}

beforeEach(() => {
  cleanups = [];
  resetAuthForTests();
  seedSessionHint();
});

afterEach(() => {
  for (const uninstall of cleanups) {
    uninstall();
  }
  cleanups = [];
  resetAuthForTests();
});

/**
 * Answers the session bootstrap `LiveTailPanel`'s `RoleGate` triggers: the
 * refresh call then `GET /auth/me`, so the gate resolves to the given user.
 */
function sessionHandlers(user: AuthUser): FetchStubHandlers {
  return {
    'POST /api/v1/auth/refresh': () => ({
      body: { access_token: 'test-access-token', expires_in: 900 },
    }),
    'GET /api/v1/auth/me': () => ({ body: user }),
  };
}

/** Installs the fleet, ticket and session handlers plus the case's own. */
function installStub(extra: FetchStubHandlers = {}, user: AuthUser = OPERATOR): FetchStub {
  const stub = createFetchStub({
    'GET /api/v1/hosts': () => ({ body: HOSTS }),
    'POST /api/v1/stream/tickets': () => ({
      body: { ticket: TAIL_TICKET, expires_at: '2026-05-04T10:16:30Z' },
    }),
    ...sessionHandlers(user),
    ...extra,
  });
  stub.install();
  track(stub);
  return stub;
}

/** The text of every line the viewer rendered, in DOM order. */
function renderedLines(): string[] {
  return screen.getAllByTestId('log-viewer-line').map((line) => line.textContent ?? '');
}

/** The `host` of the one line row `toTailRows` built, or a throw when it built none. */
function singleLineHost(rows: readonly LogViewerRow[]): string | undefined {
  const row = rows[0];
  if (row === undefined || row.kind === 'dropped') {
    throw new Error('toTailRows built no line row for the buffered line');
  }
  return row.host;
}

/** A buffer holding exactly the given lines, as one pushed frame would leave it. */
function bufferOf(entries: readonly LogEntry[]): ReturnType<typeof appendTailLines> {
  return appendTailLines(EMPTY_TAIL_BUFFER, entries);
}

/* ============================================================================
 * toTailRows: the host each row names
 * ========================================================================== */

describe('toTailRows: the host a tail row names', () => {
  it.each<{
    label: string;
    hostId: string;
    hostNames: ReadonlyMap<string, string> | undefined;
    expected: string;
  }>([
    {
      label: 'the fleet display name for a host the fleet list carries',
      hostId: HOST_A,
      hostNames: new Map([[HOST_A, HOST_A_NAME]]),
      expected: HOST_A_NAME,
    },
    {
      label: 'the identifier itself for a host the fleet list does not carry',
      hostId: HOST_A,
      hostNames: new Map([[UNKNOWN_HOST_ID, 'sim-host-zz']]),
      expected: HOST_A,
    },
    {
      label: 'the identifier itself when no fleet list was resolved',
      hostId: HOST_A,
      hostNames: undefined,
      expected: HOST_A,
    },
    {
      label: 'the identifier itself when the fleet list carries a blank name for the host',
      hostId: HOST_A,
      hostNames: new Map([[HOST_A, '   ']]),
      expected: HOST_A,
    },
    {
      label: 'an empty host id, so the viewer keeps omitting the host cell',
      hostId: '',
      hostNames: new Map([[HOST_A, HOST_A_NAME]]),
      expected: '',
    },
  ])('names $label', ({ hostId, hostNames, expected }) => {
    const buffer = bufferOf([{ ...KNOWN_HOST_LINE, host_id: hostId }]);

    const rows = toTailRows(buffer, hostNames);

    expect(rows).toHaveLength(1);
    expect(singleLineHost(rows)).toBe(expected);
  });
});

/* ============================================================================
 * The panel: a pushed line names the host the fleet list knows
 * ========================================================================== */

describe('LiveTailPanel: the host a pushed line names', () => {
  it('prints the fleet name for a host the list carries and the id for one it does not', async () => {
    const registry = track(installWebSocketFake());
    const stub = installStub();

    renderWithProviders(<LiveTailPanel hostId={HOST_A} sourceId="7" sourceName="app" />);

    await waitFor(() => {
      expect(registry.instances).toHaveLength(1);
    });
    const socket = registry.last();
    socket.emitOpen();
    // One `log` frame, as the server batches them (AAP 0.4.5): a line for the
    // host the fleet list names and one for a host it does not carry.
    socket.emitMessage({ type: 'log', lines: [KNOWN_HOST_LINE, UNKNOWN_HOST_LINE] });

    await waitFor(() => {
      expect(renderedLines()).toHaveLength(2);
      // The known host prints the name the stored rows print; the assertion
      // waits with the rows because the fleet read settles into the same
      // render as the pushed lines.
      expect(renderedLines()[0]).toContain(`app ${HOST_A_NAME}`);
    });
    const [knownHost, unknownHost] = renderedLines();

    // The known host never falls back to its ULID once the list carries it.
    expect(knownHost).not.toContain(HOST_A);
    expect(knownHost).toContain(KNOWN_HOST_LINE.message);
    // The unknown host keeps its identifier rather than a blank cell.
    expect(unknownHost).toContain(`app ${UNKNOWN_HOST_ID}`);
    expect(unknownHost).toContain(UNKNOWN_HOST_LINE.message);
    // The names came from one fleet read, and the lines came off the socket:
    // nothing re-requested them over HTTP.
    expect(stub.callsFor('GET', '/api/v1/hosts')).toHaveLength(1);
    expect(stub.callsFor('GET', '/api/v1/logs')).toHaveLength(0);
  });

  it('reads no fleet list for a viewer, which the role gate keeps out of the panel', async () => {
    const registry = track(installWebSocketFake());
    const stub = installStub({}, VIEWER);

    renderWithProviders(<LiveTailPanel hostId={HOST_A} sourceId="7" sourceName="app" />);

    // The gate names the role it needs and mounts nothing behind it, so the
    // fleet read the panel makes never runs for a viewer.
    expect(await screen.findByText('Requires the operator role')).toBeInTheDocument();
    expect(stub.callsFor('GET', '/api/v1/hosts')).toHaveLength(0);
    expect(stub.callsFor('POST', '/api/v1/stream/tickets')).toHaveLength(0);
    expect(registry.instances).toHaveLength(0);
  });
});
