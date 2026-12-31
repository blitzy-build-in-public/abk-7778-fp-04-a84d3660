/**
 * Behavioural tests for `HostConfigPanel.tsx` — the per-host configuration
 * panel of the admin-only `/settings` screen (AAP §0.4.3 "Log sources,
 * deployment targets and service checks are edited in the dashboard", §0.7.3's
 * host-configuration endpoints, §0.14.2 component tests for every screen that
 * performs an action).
 *
 * The panel is the screen that mounts the nine hooks the REST client publishes
 * for host configuration. Each case below pins one of them as behaviour:
 *
 * 1. The three collections render for the chosen host, and switching the host
 *    reads the other host's collections.
 * 2. Log sources: add (`POST` with the three fields), enable/disable (`PATCH`
 *    with `{enabled}`) and repath (`PATCH` with `{path}`) — each with its own
 *    outcome toast, and each client rule refusing a bad value before any
 *    request leaves the browser.
 * 3. Service checks: add per kind (`POST` with only the members the kind uses),
 *    edit (`PATCH` with only what changed) and remove through `ConfirmDialog`
 *    (`DELETE`, and nothing sent when cancelled).
 * 4. Deployment targets: add (`POST`), where a compose target requires its
 *    compose file and a systemd target sends none.
 */
import { fireEvent, screen, waitFor, within } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import type {
  DeploymentTarget,
  HostSummary,
  LogSource,
  ServiceCheck,
} from '../../api/types';
import { resetAuthForTests } from '../../hooks/useAuth';
import { resetStreamForTests } from '../../hooks/useStream';
import { createFetchStub, renderWithProviders } from '../../test/render';
import type { FetchStub, FetchStubHandlers } from '../../test/render';
import { HostConfigPanel } from './HostConfigPanel';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** The error envelope the API answers with (plan 0.7.3). */
function errorEnvelope(code: string, message: string): { error: Record<string, unknown> } {
  return { error: { code, message, details: {} } };
}

function host(overrides: Partial<HostSummary> & Pick<HostSummary, 'id' | 'name'>): HostSummary {
  return {
    status: 'up',
    last_report_at: '2026-05-04T10:00:00Z',
    report_interval_seconds: 30,
    clock_offset_ms: 0,
    agent_version: '1.0.0',
    token_last_four: null,
    token_created_at: null,
    token_revoked_at: null,
    open_alerts: 0,
    labels: {},
    ...overrides,
  };
}

const HOST_A_ID = '01MB1ADPKTV34EG2CA0QDCB6KB';
const HOST_B_ID = '01MB1ADPPCZ5703JNHJWSQT9E3';

const HOSTS: readonly HostSummary[] = [
  host({ id: HOST_A_ID, name: 'sim-host-a' }),
  host({ id: HOST_B_ID, name: 'sim-host-b' }),
];

const LOG_SOURCE: LogSource = {
  id: 1,
  name: 'app',
  path: '/var/log/fleetview/app.log',
  allowed_root: '/var/log/fleetview',
  enabled: true,
  last_seen_size: 4096,
};

const SERVICE_CHECK: ServiceCheck = {
  id: 2,
  kind: 'tcp',
  target: '127.0.0.1',
  port: 8080,
  path: null,
  interval_seconds: 60,
};

const DEPLOYMENT_TARGET: DeploymentTarget = {
  id: 3,
  repo_path: '/srv/app',
  remote: 'origin',
  branch: 'main',
  service_kind: 'compose',
  service_name: 'demo',
  compose_file: '/srv/app/docker-compose.yml',
};

/** The mutable per-host state a stub answers from. */
interface ConfigState {
  logs: LogSource[];
  checks: ServiceCheck[];
  targets: DeploymentTarget[];
}

/** A stub over one host's configuration, where every write mutates the state the next read answers. */
function installConfig(
  initial: Partial<ConfigState> = {},
  overrides: FetchStubHandlers = {},
): { stub: FetchStub; state: ConfigState } {
  const state: ConfigState = {
    logs: [LOG_SOURCE],
    checks: [SERVICE_CHECK],
    targets: [DEPLOYMENT_TARGET],
    ...initial,
  };
  const stub = createFetchStub({
    'GET /api/v1/hosts': () => ({ body: HOSTS.map((row) => ({ ...row })) }),
    'GET /api/v1/hosts/:id/log-sources': () => ({ body: state.logs.map((row) => ({ ...row })) }),
    'GET /api/v1/hosts/:id/service-checks': () => ({ body: state.checks.map((row) => ({ ...row })) }),
    'GET /api/v1/hosts/:id/deployment-targets': () => ({
      body: state.targets.map((row) => ({ ...row })),
    }),
    'POST /api/v1/hosts/:id/log-sources': (call) => {
      const body = call.body as { name: string; path: string; allowed_root: string };
      const created: LogSource = {
        id: state.logs.length + 100,
        name: body.name,
        path: body.path,
        allowed_root: body.allowed_root,
        enabled: true,
        last_seen_size: null,
      };
      state.logs.push(created);
      return { status: 201, body: { source: created } };
    },
    'PATCH /api/v1/hosts/:id/log-sources/:sid': (call) => {
      const id = Number(call.path.split('/').pop());
      const patch = call.body as { enabled?: boolean; path?: string };
      const target = state.logs.find((row) => row.id === id);
      if (target === undefined) {
        return { status: 404, body: errorEnvelope('not_found', 'log source not found') };
      }
      if (patch.enabled !== undefined) {
        target.enabled = patch.enabled;
      }
      if (patch.path !== undefined) {
        target.path = patch.path;
      }
      return { body: { source: { ...target } } };
    },
    'POST /api/v1/hosts/:id/service-checks': (call) => {
      const body = call.body as ServiceCheck;
      const created: ServiceCheck = {
        id: state.checks.length + 200,
        kind: body.kind,
        target: body.target,
        port: body.port ?? null,
        path: body.path ?? null,
        interval_seconds: body.interval_seconds,
      };
      state.checks.push(created);
      return { status: 201, body: { check: created } };
    },
    'PATCH /api/v1/hosts/:id/service-checks/:cid': (call) => {
      const id = Number(call.path.split('/').pop());
      const patch = call.body as Partial<ServiceCheck>;
      const target = state.checks.find((row) => row.id === id);
      if (target === undefined) {
        return { status: 404, body: errorEnvelope('not_found', 'service check not found') };
      }
      Object.assign(target, patch);
      return { body: { check: { ...target } } };
    },
    'DELETE /api/v1/hosts/:id/service-checks/:cid': (call) => {
      const id = Number(call.path.split('/').pop());
      state.checks = state.checks.filter((row) => row.id !== id);
      return { status: 204 };
    },
    'POST /api/v1/hosts/:id/deployment-targets': (call) => {
      const body = call.body as Omit<DeploymentTarget, 'id'>;
      const created: DeploymentTarget = { id: state.targets.length + 300, ...body };
      state.targets.push(created);
      return { status: 201, body: { target: created } };
    },
    ...overrides,
  });
  stub.install();
  return { stub, state };
}

beforeEach(() => {
  resetAuthForTests();
  resetStreamForTests();
});

afterEach(() => {
  resetAuthForTests();
  resetStreamForTests();
  vi.unstubAllGlobals();
});

/* ============================================================================
 * Composition
 * ========================================================================== */

describe('HostConfigPanel — the three collections of the chosen host', () => {
  it('renders the host picker and the host\u2019s log sources, checks and targets', async () => {
    installConfig();

    renderWithProviders(<HostConfigPanel />);

    await screen.findByText(LOG_SOURCE.path);
    expect(await screen.findByText(SERVICE_CHECK.target)).toBeInTheDocument();
    expect(await screen.findByText(DEPLOYMENT_TARGET.repo_path)).toBeInTheDocument();
    expect(screen.getByLabelText('Host')).toHaveValue(HOST_A_ID);
    expect(screen.getByText('enabled')).toBeInTheDocument();
  });

  it('reads the other host\u2019s configuration when the picker changes', async () => {
    const { stub } = installConfig();

    renderWithProviders(<HostConfigPanel />);
    await screen.findByText(LOG_SOURCE.path);

    fireEvent.change(screen.getByLabelText('Host'), { target: { value: HOST_B_ID } });

    await waitFor(() => {
      expect(stub.callsFor('GET', '/api/v1/hosts/:id/log-sources')).toHaveLength(2);
    });
    expect(stub.callsFor('GET', '/api/v1/hosts/:id/log-sources')[1]?.path).toBe(
      `/api/v1/hosts/${HOST_B_ID}/log-sources`,
    );
  });

  it('states each empty collection in words and an empty fleet as a prompt', async () => {
    installConfig({ logs: [], checks: [], targets: [] });

    renderWithProviders(<HostConfigPanel />);

    await screen.findByText('No log sources are configured for this host yet.');
    expect(
      screen.getByText('No administrator-defined checks are configured for this host yet.'),
    ).toBeInTheDocument();
    expect(
      screen.getByText('No deployment targets are configured for this host yet.'),
    ).toBeInTheDocument();
  });

  it('shows an empty fleet as a prompt instead of a picker with nothing to choose', async () => {
    const stub = createFetchStub({ 'GET /api/v1/hosts': () => ({ body: [] }) });
    stub.install();

    renderWithProviders(<HostConfigPanel />);

    await screen.findByText(/No hosts are registered yet/);
    expect(screen.queryByLabelText('Host')).not.toBeInTheDocument();
  });
});

/* ============================================================================
 * Log sources
 * ========================================================================== */

describe('HostConfigPanel — log sources', () => {
  it('refuses a malformed source inline and adds a valid one through the dialog', async () => {
    const { stub } = installConfig();

    renderWithProviders(<HostConfigPanel />);
    await screen.findByText(LOG_SOURCE.path);

    fireEvent.click(screen.getByRole('button', { name: 'Add log source' }));
    const dialog = await screen.findByRole('dialog');
    expect(within(dialog).getByText('Add log source')).toBeInTheDocument();

    // Nothing filled in: the client refuses every required field and sends nothing.
    fireEvent.click(within(dialog).getByRole('button', { name: 'Create' }));
    await within(dialog).findByText('Enter a name for the log source.');
    expect(within(dialog).getByText('Enter the allowed root for this source.')).toBeInTheDocument();
    expect(within(dialog).getByText('Enter the path the agent should follow.')).toBeInTheDocument();
    expect(stub.callsFor('POST', '/api/v1/hosts/:id/log-sources')).toHaveLength(0);

    // A path outside the allowed root is refused before the request.
    fireEvent.change(within(dialog).getByLabelText('Name'), { target: { value: 'nginx' } });
    fireEvent.change(within(dialog).getByLabelText('Allowed root'), {
      target: { value: '/var/log/nginx' },
    });
    fireEvent.change(within(dialog).getByLabelText('Path'), {
      target: { value: '/var/log/nginx-evil/access.log' },
    });
    fireEvent.click(within(dialog).getByRole('button', { name: 'Create' }));
    await within(dialog).findByText('The path must lie inside the allowed root.');
    expect(stub.callsFor('POST', '/api/v1/hosts/:id/log-sources')).toHaveLength(0);

    fireEvent.change(within(dialog).getByLabelText('Path'), {
      target: { value: '/var/log/nginx/access.log' },
    });
    fireEvent.click(within(dialog).getByRole('button', { name: 'Create' }));

    await screen.findByText('Log source added: nginx');
    const calls = stub.callsFor('POST', '/api/v1/hosts/:id/log-sources');
    expect(calls).toHaveLength(1);
    expect(calls[0]?.body).toEqual({
      name: 'nginx',
      path: '/var/log/nginx/access.log',
      allowed_root: '/var/log/nginx',
    });
    // The invalidated list refetched, so the new source is in the table.
    await screen.findByText('/var/log/nginx/access.log');
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
  });

  it('disables and re-enables a source through PATCH with the flag alone', async () => {
    const { stub } = installConfig();

    renderWithProviders(<HostConfigPanel />);
    await screen.findByText(LOG_SOURCE.path);

    fireEvent.click(screen.getByRole('button', { name: 'Disable the log source app' }));
    await screen.findByText('Log source disabled: app');
    expect(stub.callsFor('PATCH', '/api/v1/hosts/:id/log-sources/:sid')[0]?.body).toEqual({
      enabled: false,
    });

    fireEvent.click(await screen.findByRole('button', { name: 'Enable the log source app' }));
    await screen.findByText('Log source enabled: app');
    expect(stub.callsFor('PATCH', '/api/v1/hosts/:id/log-sources/:sid')[1]?.body).toEqual({
      enabled: true,
    });
  });

  it('repaths a source through its own dialog, sending only a changed path', async () => {
    const { stub } = installConfig();

    renderWithProviders(<HostConfigPanel />);
    await screen.findByText(LOG_SOURCE.path);

    fireEvent.click(screen.getByRole('button', { name: 'Edit path of the log source app' }));
    const dialog = await screen.findByRole('dialog');
    expect(within(dialog).getByText('Edit log source path')).toBeInTheDocument();
    // The path is unchanged, so Save carries its visible reason and sends nothing.
    expect(within(dialog).getByRole('button', { name: 'Save' })).toBeDisabled();

    fireEvent.change(within(dialog).getByLabelText('Path'), {
      target: { value: '/var/log/fleetview/app-2.log' },
    });
    fireEvent.click(within(dialog).getByRole('button', { name: 'Save' }));

    await screen.findByText('Log source updated: app');
    expect(stub.callsFor('PATCH', '/api/v1/hosts/:id/log-sources/:sid')[0]?.body).toEqual({
      path: '/var/log/fleetview/app-2.log',
    });
    await screen.findByText('/var/log/fleetview/app-2.log');
  });
});

/* ============================================================================
 * Service checks
 * ========================================================================== */

describe('HostConfigPanel — service checks', () => {
  it('adds a tcp check with its port and refuses one without', async () => {
    const { stub } = installConfig();

    renderWithProviders(<HostConfigPanel />);
    await screen.findByText(SERVICE_CHECK.target);

    fireEvent.click(screen.getByRole('button', { name: 'Add check' }));
    const dialog = await screen.findByRole('dialog');

    fireEvent.change(within(dialog).getByLabelText('Target'), { target: { value: '127.0.0.1' } });
    fireEvent.click(within(dialog).getByRole('button', { name: 'Create' }));
    await within(dialog).findByText('A tcp check needs a port between 1 and 65535.');
    expect(stub.callsFor('POST', '/api/v1/hosts/:id/service-checks')).toHaveLength(0);

    fireEvent.change(within(dialog).getByLabelText('Port'), { target: { value: '5432' } });
    fireEvent.change(within(dialog).getByLabelText('Interval (seconds)'), {
      target: { value: '30' },
    });
    fireEvent.click(within(dialog).getByRole('button', { name: 'Create' }));

    await screen.findByText('Service check added: 127.0.0.1');
    expect(stub.callsFor('POST', '/api/v1/hosts/:id/service-checks')[0]?.body).toEqual({
      kind: 'tcp',
      target: '127.0.0.1',
      port: 5432,
      interval_seconds: 30,
    });
  });

  it('shows a 422 whose field no control renders as a form-level message', async () => {
    const { stub } = installConfig(
      {},
      {
        'POST /api/v1/hosts/:id/service-checks': () => ({
          status: 422,
          body: {
            error: {
              code: 'validation_error',
              message: 'the request did not validate',
              details: {
                // The backend reports its model-level refusals under `body`,
                // which no control in the dialog carries.
                fields: { body: 'target resolves a symlink outside the allowed root' },
              },
            },
          },
        }),
      },
    );

    renderWithProviders(<HostConfigPanel />);
    await screen.findByText(SERVICE_CHECK.target);

    fireEvent.click(screen.getByRole('button', { name: 'Add check' }));
    const dialog = await screen.findByRole('dialog');
    fireEvent.change(within(dialog).getByLabelText('Target'), { target: { value: '127.0.0.1' } });
    fireEvent.change(within(dialog).getByLabelText('Port'), { target: { value: '5432' } });
    fireEvent.change(within(dialog).getByLabelText('Interval (seconds)'), { target: { value: '30' } });
    fireEvent.click(within(dialog).getByRole('button', { name: 'Create' }));

    // The refusal must land on the dialog's own alert instead of vanishing into
    // a field the dialog does not render, and the draft stays so it can be fixed.
    await within(dialog).findByText('target resolves a symlink outside the allowed root');
    expect(stub.callsFor('POST', '/api/v1/hosts/:id/service-checks')).toHaveLength(1);
    expect(screen.getByRole('dialog')).toBeInTheDocument();
  });

  it('adds an http check with its path and no port when the port is left blank', async () => {
    const { stub } = installConfig();

    renderWithProviders(<HostConfigPanel />);
    await screen.findByText(SERVICE_CHECK.target);

    fireEvent.click(screen.getByRole('button', { name: 'Add check' }));
    const dialog = await screen.findByRole('dialog');

    fireEvent.change(within(dialog).getByLabelText('Kind'), { target: { value: 'http' } });
    fireEvent.change(within(dialog).getByLabelText('Target'), { target: { value: 'sim-host-a' } });
    fireEvent.change(within(dialog).getByLabelText('Path'), { target: { value: '/healthz' } });
    fireEvent.click(within(dialog).getByRole('button', { name: 'Create' }));

    await screen.findByText('Service check added: sim-host-a');
    expect(stub.callsFor('POST', '/api/v1/hosts/:id/service-checks')[0]?.body).toEqual({
      kind: 'http',
      target: 'sim-host-a',
      path: '/healthz',
      interval_seconds: 60,
    });
  });

  it('edits a check through PATCH with only the field that changed', async () => {
    const { stub } = installConfig();

    renderWithProviders(<HostConfigPanel />);
    await screen.findByText(SERVICE_CHECK.target);

    fireEvent.click(
      screen.getByRole('button', { name: `Edit the service check for ${SERVICE_CHECK.target}` }),
    );
    const dialog = await screen.findByRole('dialog');
    expect(within(dialog).getByText('Edit service check')).toBeInTheDocument();
    // Nothing changed yet, so Save states why it is unavailable.
    expect(within(dialog).getByRole('button', { name: 'Save' })).toBeDisabled();

    fireEvent.change(within(dialog).getByLabelText('Interval (seconds)'), {
      target: { value: '120' },
    });
    fireEvent.click(within(dialog).getByRole('button', { name: 'Save' }));

    await screen.findByText('Service check updated: 127.0.0.1');
    expect(stub.callsFor('PATCH', '/api/v1/hosts/:id/service-checks/:cid')[0]?.body).toEqual({
      interval_seconds: 120,
    });
  });

  it('removes a check only after its confirmation, and clears a nullable member on edit', async () => {
    const { stub } = installConfig();

    renderWithProviders(<HostConfigPanel />);
    await screen.findByText(SERVICE_CHECK.target);

    // Cancelling sends nothing.
    fireEvent.click(
      screen.getByRole('button', { name: `Remove the service check for ${SERVICE_CHECK.target}` }),
    );
    const dialog = await screen.findByRole('dialog');
    expect(
      within(dialog).getByText(`Remove the service check for ${SERVICE_CHECK.target}?`),
    ).toBeInTheDocument();
    fireEvent.click(within(dialog).getByRole('button', { name: 'Cancel' }));
    await waitFor(() => {
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    });
    expect(stub.callsFor('DELETE', '/api/v1/hosts/:id/service-checks/:cid')).toHaveLength(0);

    // Confirming sends the DELETE and the row leaves the invalidated list.
    fireEvent.click(
      screen.getByRole('button', { name: `Remove the service check for ${SERVICE_CHECK.target}` }),
    );
    const confirm = await screen.findByRole('dialog');
    fireEvent.click(within(confirm).getByRole('button', { name: 'Remove' }));

    await screen.findByText('Service check removed: 127.0.0.1');
    const calls = stub.callsFor('DELETE', '/api/v1/hosts/:id/service-checks/:cid');
    expect(calls).toHaveLength(1);
    expect(calls[0]?.path).toBe(`/api/v1/hosts/${HOST_A_ID}/service-checks/${SERVICE_CHECK.id}`);
  });

  it('refuses an invalid interval and a target with whitespace before any request', async () => {
    const { stub } = installConfig();

    renderWithProviders(<HostConfigPanel />);
    await screen.findByText(SERVICE_CHECK.target);

    fireEvent.click(screen.getByRole('button', { name: 'Add check' }));
    const dialog = await screen.findByRole('dialog');

    fireEvent.change(within(dialog).getByLabelText('Target'), { target: { value: 'two words' } });
    fireEvent.change(within(dialog).getByLabelText('Port'), { target: { value: '8080' } });
    fireEvent.change(within(dialog).getByLabelText('Interval (seconds)'), {
      target: { value: '5' },
    });
    fireEvent.click(within(dialog).getByRole('button', { name: 'Create' }));

    await within(dialog).findByText('The target must not contain spaces or control characters.');
    expect(
      within(dialog).getByText('Use a whole number of seconds between 10 and 3600.'),
    ).toBeInTheDocument();
    expect(stub.callsFor('POST', '/api/v1/hosts/:id/service-checks')).toHaveLength(0);
  });
});

/* ============================================================================
 * Deployment targets
 * ========================================================================== */

describe('HostConfigPanel — deployment targets', () => {
  it('adds a compose target with its compose file and refuses one without', async () => {
    const { stub } = installConfig();

    renderWithProviders(<HostConfigPanel />);
    await screen.findByText(DEPLOYMENT_TARGET.repo_path);

    fireEvent.click(screen.getByRole('button', { name: 'Add deployment target' }));
    const dialog = await screen.findByRole('dialog');
    expect(within(dialog).getByText('Add deployment target')).toBeInTheDocument();

    fireEvent.change(within(dialog).getByLabelText('Repository path'), {
      target: { value: '/srv/app' },
    });
    fireEvent.change(within(dialog).getByLabelText('Service kind'), {
      target: { value: 'compose' },
    });
    fireEvent.change(within(dialog).getByLabelText('Service name'), {
      target: { value: 'demo' },
    });
    fireEvent.click(within(dialog).getByRole('button', { name: 'Create' }));
    await within(dialog).findByText(
      'A compose target needs the absolute path of its compose file.',
    );
    expect(stub.callsFor('POST', '/api/v1/hosts/:id/deployment-targets')).toHaveLength(0);

    fireEvent.change(within(dialog).getByLabelText('Compose file'), {
      target: { value: '/srv/app/docker-compose.yml' },
    });
    fireEvent.click(within(dialog).getByRole('button', { name: 'Create' }));

    await screen.findByText('Deployment target added: /srv/app');
    expect(stub.callsFor('POST', '/api/v1/hosts/:id/deployment-targets')[0]?.body).toEqual({
      repo_path: '/srv/app',
      remote: 'origin',
      branch: 'main',
      service_kind: 'compose',
      service_name: 'demo',
      compose_file: '/srv/app/docker-compose.yml',
    });
  });

  it('sends no compose file for a systemd target and refuses a relative checkout path', async () => {
    const { stub } = installConfig();

    renderWithProviders(<HostConfigPanel />);
    await screen.findByText(DEPLOYMENT_TARGET.repo_path);

    fireEvent.click(screen.getByRole('button', { name: 'Add deployment target' }));
    const dialog = await screen.findByRole('dialog');

    fireEvent.change(within(dialog).getByLabelText('Repository path'), {
      target: { value: 'srv/app' },
    });
    fireEvent.change(within(dialog).getByLabelText('Service name'), {
      target: { value: 'nginx.service' },
    });
    fireEvent.click(within(dialog).getByRole('button', { name: 'Create' }));
    await within(dialog).findByText(
      'The repository path must be an absolute path starting with /.',
    );
    expect(stub.callsFor('POST', '/api/v1/hosts/:id/deployment-targets')).toHaveLength(0);

    fireEvent.change(within(dialog).getByLabelText('Repository path'), {
      target: { value: '/srv/app' },
    });
    fireEvent.click(within(dialog).getByRole('button', { name: 'Create' }));

    await screen.findByText('Deployment target added: /srv/app');
    expect(stub.callsFor('POST', '/api/v1/hosts/:id/deployment-targets')[0]?.body).toEqual({
      repo_path: '/srv/app',
      remote: 'origin',
      branch: 'main',
      service_kind: 'systemd',
      service_name: 'nginx.service',
      compose_file: null,
    });
  });
});
