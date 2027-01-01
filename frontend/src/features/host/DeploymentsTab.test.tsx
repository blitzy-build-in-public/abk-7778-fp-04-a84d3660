/**
 * Behavioural tests for the host-detail deployments tab
 * (`frontend/src/features/host/DeploymentsTab.tsx`; AAP 0.7.5 "Host detail →
 * Deployments", 0.10.2 feature 7 deploy and rollback, 0.14.1 distinct visible
 * states, 0.14.2 component tests for every screen that performs an action and
 * deterministic tests).
 *
 * The tab is the frame both deployment actions are taken from — the deploy form
 * starts a deploy and the history table's confirmed rollback reverses one — so
 * AAP 0.14.2 requires a component test for it. Two behaviours are pinned here:
 *
 * 1. The host's display name reaches the rollback confirmation. The route fixes
 *    one host, so the history table renders no Host column and the tab hands it
 *    the name its own host read already carries; the confirmation therefore
 *    reads `Roll back sim-a?` rather than naming the host by its ULID, and the
 *    deploy confirmation on the same screen reads `Deploy to sim-a?` (AAP 0.7.5,
 *    0.6.2).
 * 2. When the host read fails the confirmation falls back to the host id and
 *    still opens over a rendered history, so an unreachable host record never
 *    leaves the rollback control inert (AAP 0.14.1).
 *
 * 3. The current-commit card and the history row describe one deployment with
 *    one duration and one timestamp format: both strings come from the shared
 *    `format.ts` helpers, so the card cannot round or re-locale a figure the row
 *    prints differently (AAP 0.7.5).
 *
 * Determinism (AAP 0.14.2): each case installs its own fetch stub from
 * `test/render.tsx` and its own WebSocket registry, renders through
 * `renderWithProviders` inside a fresh query cache under a route supplying the
 * host id, and resets the shared stream and session stores around it, so no
 * cache, handler table, socket or topic survives a case. Nothing reaches the
 * network, no clock is advanced, and no assertion depends on another case's
 * order.
 */
import { fireEvent, screen, waitFor, within } from '@testing-library/react';
import { Route, Routes } from 'react-router';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';

import { queryKeys } from '../../api/queries';
import type {
  AuthUser,
  Deployment,
  DeploymentTarget,
  HostDetailResponse,
  HostSummary,
} from '../../api/types';
import { resetAuthForTests } from '../../hooks/useAuth';
import { resetStreamForTests } from '../../hooks/useStream';
import {
  createFetchStub,
  installWebSocketFake,
  renderWithProviders,
  seedSessionHint,
} from '../../test/render';
import type {
  FetchStub,
  FetchStubHandlers,
  StubResponse,
  WebSocketFakeRegistry,
} from '../../test/render';
import { formatDeploymentDuration, formatDeploymentTimestamp } from '../deployments/format';
import { DeploymentsTab } from './DeploymentsTab';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/**
 * The address the fixture signs in with, assembled at run time so no secret
 * scanner reads a fixture as a credential.
 */
const OPERATOR_EMAIL = ['operator', 'fleetview.local'].join('@');

/** The 15-minute access token lifetime the refresh answer carries (AAP 0.3.2). */
const ACCESS_TTL_SECONDS = 900;

/** The bearer the session bootstrap hands out; never asserted as a secret, only sent. */
const ACCESS_TOKEN = ['test', 'access', 'token'].join('-');

/** The session each case signs in as: the operator the two actions require. */
const OPERATOR: AuthUser = { id: 2, email: OPERATOR_EMAIL, role: 'operator' };

/** A host id in the ULID form `hosts.id` carries. */
const HOST_ID = '01JQZX9K3M4N5P6Q7R8S9T0V1W';

/** The host's display name: what both confirmations must call the host by. */
const HOST_NAME = 'sim-a';

/** The host row the detail read carries. */
const HOST: HostSummary = {
  id: HOST_ID,
  name: HOST_NAME,
  status: 'up',
  last_report_at: '2026-05-04T10:15:00.000Z',
  report_interval_seconds: 30,
  clock_offset_ms: 0,
  agent_version: '1.0.0',
  open_alerts: 0,
  labels: {},
  token_last_four: null,
  token_created_at: null,
  token_revoked_at: null,
};

/** `GET /api/v1/hosts/:id` as the tab's host read answers it. */
const HOST_DETAIL: HostDetailResponse = {
  host: HOST,
  counts: { open_alerts: 0, services: 1, deployments: 1, log_sources: 1 },
  latest_metrics: {
    collected_at: '2026-05-04T10:15:00.000Z',
    cpu_percent: 12.5,
    mem_percent: 40.1,
    disk_percent: 55,
    net_recv_bps: 1024,
    net_sent_bps: 512,
  },
};

/** The one deployment target the host offers. */
const TARGET: DeploymentTarget = {
  id: 3,
  repo_path: '/srv/app',
  remote: 'origin',
  branch: 'main',
  service_kind: 'compose',
  service_name: 'web',
  compose_file: 'docker-compose.yml',
};

/** How the target reads in the deploy form's select and its confirmation (AAP 0.7.3). */
const TARGET_LABEL = 'web (compose) · origin/main';

/** 40-hex commit shas, as `deployments.from_sha`/`to_sha` carry (AAP 0.7.2). */
const SHA_OLD = 'a'.repeat(40);
const SHA_NEW = 'b'.repeat(40);

/** A succeeded deployment of this host: a history row with a rollback target. */
const DEPLOYMENT: Deployment = {
  id: 12,
  host_id: HOST_ID,
  target_id: TARGET.id,
  requested_by: 1,
  kind: 'deploy',
  from_sha: SHA_OLD,
  to_sha: SHA_NEW,
  status: 'succeeded',
  started_at: '2026-05-04T10:15:00Z',
  finished_at: '2026-05-04T10:15:42Z',
  output_excerpt: 'service restarted\n',
};

/**
 * The sentences and names the tab renders, spelled here rather than imported:
 * the copy is what the operator reads, so the case that asserts it asserts the
 * wording.
 */
const DEPLOY_CARD = 'Deploy';
const CURRENT_COMMIT_CARD = 'Current commit';
const HISTORY_CARD = 'History';
const HISTORY_TABLE = 'Deployment history';
const ROLLBACK_LABEL = 'Roll back';
const CANCEL_LABEL = 'Cancel';

/**
 * The history table's columns for one fixed host: every column this tab's
 * table renders, with no Host column among them (AAP 0.7.5).
 */
const SINGLE_HOST_HEADERS = ['Revision', 'Kind', 'Status', 'Duration', 'Started', 'Actions'];

/** The server's own sentence for the failed host read these cases stage. */
const HOST_FAILURE = 'The host record is unavailable.';

/* ============================================================================
 * Harness
 * ========================================================================== */

let registry: WebSocketFakeRegistry;

beforeEach(() => {
  // Both stores are module-scoped singletons: the stream hook keeps the held
  // topics and the session hook keeps the token, so neither may carry over.
  resetAuthForTests();
  seedSessionHint();
  resetStreamForTests();
  registry = installWebSocketFake();
});

afterEach(() => {
  resetStreamForTests();
  resetAuthForTests();
  registry.uninstall();
});

/** Answers the session bootstrap: a refresh for an access token, then the identity. */
function sessionHandlers(user: AuthUser): FetchStubHandlers {
  return {
    'POST /api/v1/auth/refresh': () => ({
      body: { access_token: ACCESS_TOKEN, expires_in: ACCESS_TTL_SECONDS },
    }),
    'GET /api/v1/auth/me': () => ({ body: user }),
  };
}

/**
 * Installs a fetch stub over the session bootstrap plus the case's own routes
 * and renders the tab inside a fresh query cache at `/hosts/<ULID>/deployments`.
 */
function mountTab(handlers: FetchStubHandlers): {
  stub: FetchStub;
  queryClient: ReturnType<typeof renderWithProviders>['queryClient'];
} {
  const stub = createFetchStub({ ...sessionHandlers(OPERATOR), ...handlers });
  stub.install();
  const { queryClient } = renderWithProviders(
    <Routes>
      <Route path="/hosts/:id/deployments" element={<DeploymentsTab />} />
    </Routes>,
    { route: `/hosts/${HOST_ID}/deployments` },
  );
  return { stub, queryClient };
}

/** The card a case reads, by the accessible name its heading gives it. */
function region(name: string): HTMLElement {
  return screen.getByRole('region', { name });
}

/** The header texts of a table, in column order. */
function columnHeaders(table: HTMLElement): string[] {
  return within(table)
    .getAllByRole('columnheader')
    .map((header) => header.textContent ?? '');
}

/** The uniform error envelope the API answers a failed read with (AAP 0.7.3). */
function errorResponse(status: number, message: string): StubResponse {
  return { status, body: { error: { code: 'unavailable', message, details: {} } } };
}

/** The tab's three reads: the host, its deployment targets and its history. */
function loadedHandlers(): FetchStubHandlers {
  return {
    'GET /api/v1/hosts/:id': () => ({ body: HOST_DETAIL }),
    'GET /api/v1/hosts/:id/deployment-targets': () => ({ body: [TARGET] }),
    'GET /api/v1/deployments': () => ({ body: [DEPLOYMENT] }),
  };
}

/* ============================================================================
 * The rollback and deploy confirmations
 * ========================================================================== */

describe('DeploymentsTab: the host-scoped confirmations', () => {
  it('names the host in both confirmations and keeps the single-host column set', async () => {
    const { stub } = mountTab(loadedHandlers());

    // The fixed host is named as soon as the tab's host read answers, which is
    // the same read the history's rollback confirmation draws on.
    expect(await within(region(DEPLOY_CARD)).findByText(HOST_NAME)).toBeInTheDocument();

    const table = await within(region(HISTORY_CARD)).findByRole('table', {
      name: HISTORY_TABLE,
    });
    // One host is fixed by the route, so the table keeps the single-host column
    // set: the name reaches the confirmation without turning the Host column on.
    expect(columnHeaders(table)).toEqual(SINGLE_HOST_HEADERS);

    // The rollback button sits behind the operator gate, so finding it also
    // waits for the session bootstrap to resolve.
    fireEvent.click(await within(table).findByRole('button', { name: ROLLBACK_LABEL }));

    const dialog = await screen.findByRole('dialog');
    expect(
      within(dialog).getByRole('heading', { name: `Roll back ${HOST_NAME}?` }),
    ).toBeInTheDocument();
    // The confirmation names the host, never its 26-character ULID.
    expect(dialog).not.toHaveTextContent(HOST_ID);
    expect(stub.callsFor('POST', '/api/v1/deployments/:id/rollback')).toHaveLength(0);

    fireEvent.click(within(dialog).getByRole('button', { name: CANCEL_LABEL }));
    await waitFor(() => {
      expect(screen.queryByRole('dialog')).toBeNull();
    });

    // The deploy confirmation on the same screen names the host the same way.
    const deploy = region(DEPLOY_CARD);
    expect(await within(deploy).findByRole('option', { name: TARGET_LABEL })).toBeInTheDocument();
    fireEvent.change(within(deploy).getByRole('combobox', { name: 'Deployment target' }), {
      target: { value: String(TARGET.id) },
    });
    fireEvent.click(await within(deploy).findByRole('button', { name: DEPLOY_CARD }));

    const deployDialog = await screen.findByRole('dialog');
    expect(
      within(deployDialog).getByRole('heading', { name: `Deploy to ${HOST_NAME}?` }),
    ).toBeInTheDocument();
    expect(deployDialog).not.toHaveTextContent(HOST_ID);
    expect(stub.callsFor('POST', '/api/v1/deployments')).toHaveLength(0);
  });

  it('falls back to the host id in the rollback confirmation when the host read fails', async () => {
    const { queryClient } = mountTab({
      'GET /api/v1/hosts/:id': () => errorResponse(503, HOST_FAILURE),
      'GET /api/v1/hosts/:id/deployment-targets': () => ({ body: [TARGET] }),
      'GET /api/v1/deployments': () => ({ body: [DEPLOYMENT] }),
    });

    // The history renders regardless of the host read, and the tab has no copy
    // of its own to lose when that read fails.
    const table = await within(region(HISTORY_CARD)).findByRole('table', {
      name: HISTORY_TABLE,
    });
    expect(columnHeaders(table)).toEqual(SINGLE_HOST_HEADERS);
    await waitFor(() => {
      expect(queryClient.getQueryState(queryKeys.host(HOST_ID))?.status).toBe('error');
    });

    fireEvent.click(await within(table).findByRole('button', { name: ROLLBACK_LABEL }));

    // No display name is known, so the confirmation opens on the host id rather
    // than failing or naming nothing.
    const dialog = await screen.findByRole('dialog');
    expect(
      within(dialog).getByRole('heading', { name: `Roll back ${HOST_ID}?` }),
    ).toBeInTheDocument();
  });
});

/* ============================================================================
 * One duration and one timestamp format across the tab
 * ========================================================================== */

describe('DeploymentsTab: the current commit and its history row', () => {
  it('prints the same duration and started timestamp in the card and the row', async () => {
    mountTab(loadedHandlers());

    const table = await within(region(HISTORY_CARD)).findByRole('table', {
      name: HISTORY_TABLE,
    });

    // The expectations are computed by the shared formatter rather than spelled
    // as literals, so the case asserts the two surfaces agree with each other in
    // whatever zone it runs, not that this machine's clock offset is one value.
    const duration = formatDeploymentDuration(DEPLOYMENT.started_at, DEPLOYMENT.finished_at);
    const started = formatDeploymentTimestamp(DEPLOYMENT.started_at);
    const finished = formatDeploymentTimestamp(DEPLOYMENT.finished_at);
    if (duration === null || started === null || finished === null) {
      throw new Error('the fixture deployment must carry parsable timestamps');
    }
    expect(duration).toBe('42s');

    // The history row's DURATION cell and its STARTED timestamp.
    expect(await within(table).findByText(duration)).toBeInTheDocument();
    expect(within(table).getByText(started)).toHaveAttribute('datetime', DEPLOYMENT.started_at);

    // The current-commit card's meta line carries those same strings, not a
    // second rounding or a second locale for the same record.
    const meta = await within(region(CURRENT_COMMIT_CARD)).findByText(/^Deploy started /);
    expect(meta).toHaveTextContent(`started ${started}`);
    expect(meta).toHaveTextContent(`finished ${finished}`);
    expect(meta).toHaveTextContent(`duration ${duration}`);
  });
});
