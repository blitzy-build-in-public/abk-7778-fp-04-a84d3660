/**
 * Behavioural tests for `HostTokensPanel.tsx` — the host-token panel of the
 * admin-only `/settings` screen (plan 0.7.5 Settings row, plan 0.7.3
 * `GET`/`PATCH /api/v1/hosts` and `POST /api/v1/hosts/{id}/token`, plan 0.14.2
 * component tests for every screen that performs an action).
 *
 * Two things the panel owes the administrator are pinned here, each a defect
 * when it fails silently:
 *
 * 1. The three token-metadata columns show the host's own values — the stored
 *    last four characters and the created/revoked timestamps the host row
 *    carries — with a stated placeholder for a host that has no token row, and
 *    the retired "not exposed by the API" gap text appears nowhere.
 * 2. The lifecycle action is confirmed and truthful: `Disable host` sends
 *    `PATCH /api/v1/hosts/{id}` with `{disabled: true}`, `Enable host` (offered
 *    only while the host stands `disabled`) sends `{disabled: false}`, a
 *    cancelled dialog sends nothing, a refusal shows the server's message with
 *    the `Retry-After` wait on a 429, and the status badge beside the control
 *    reads the refetched fleet list rather than a local guess. Rotation keeps
 *    working: its one-time reveal shows the token once and no toast carries it.
 *
 * Determinism (plan 0.14.2): each case installs its own fetch stub over the
 * hand-written double in `test/render.tsx` (plan 0.5.4 pins no mocking library),
 * renders inside a fresh query cache, and resets the auth and stream stores
 * around it, so no token, timer, cache entry or route outlives its case.
 */
import { fireEvent, screen, waitFor, within } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import type { HostSummary } from '../../api/types';
import { resetAuthForTests } from '../../hooks/useAuth';
import { resetStreamForTests } from '../../hooks/useStream';
import { createFetchStub, renderWithProviders } from '../../test/render';
import type { FetchStub, FetchStubHandlers } from '../../test/render';
import { HostTokensPanel } from './HostTokensPanel';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** The rather-shaped token a rotation answers with; never a real credential. */
const ROTATED_TOKEN = ['rotated', 'agent', 'token', 'value'].join('-');

/** The error envelope the API answers with (plan 0.7.3). */
function errorEnvelope(code: string, message: string): { error: Record<string, unknown> } {
  return { error: { code, message, details: {} } };
}

/** One host row as `GET /api/v1/hosts` answers it (plan 0.7.3, docs/api.md). */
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

/** A live host whose token was created and never revoked. */
const HOST_A = host({
  id: '01MB1ADPKTV34EG2CA0QDCB6KB',
  name: 'sim-host-a',
  status: 'up',
  token_last_four: '3-J8',
  token_created_at: '2026-05-01T09:00:00Z',
});

/** A host that stands disabled: its row offers `Enable host`. */
const HOST_B = host({
  id: '01MB1ADPPCZ5703JNHJWSQT9E3',
  name: 'sim-host-b',
  status: 'disabled',
  token_last_four: 'kQ7m',
  token_created_at: '2026-04-02T08:30:00Z',
});

/** A host whose token was revoked: the revocation column carries an instant. */
const HOST_C = host({
  id: '01MB1ADPRN0ZG6T5YZETYQRD0G',
  name: 'sim-host-c',
  status: 'auth_failed',
  token_last_four: 'Ab12',
  token_created_at: '2026-03-01T07:00:00Z',
  token_revoked_at: '2026-03-02T07:00:00Z',
});

/** A host with no `host_tokens` row: all three metadata members are null. */
const HOST_D = host({
  id: '01MB1AE00R4Q9Z8T7S6V5W4X3Y',
  name: 'sim-host-d',
  status: 'pending',
  agent_version: null,
  last_report_at: null,
  clock_offset_ms: null,
});

/** The fleet the panel lists unless a case says otherwise. */
const HOSTS: readonly HostSummary[] = [HOST_A, HOST_B, HOST_C, HOST_D];

/**
 * The instant the panel formats with the same locale options `UsersPanel` uses:
 * the expectation is computed with those options so the assertion pins the
 * formatting, not the machine's locale shorthand.
 */
const CREATED_FORMATTER = new Intl.DateTimeFormat(undefined, {
  year: 'numeric',
  month: 'short',
  day: 'numeric',
  hour: '2-digit',
  minute: '2-digit',
  hourCycle: 'h23',
});

/** A live fleet stub: `GET /hosts` answers the mutable list, `PATCH` applies it. */
interface FleetStub {
  /** The installed stub, for call assertions. */
  readonly stub: FetchStub;
  /** The rows the next `GET /api/v1/hosts` answers with. */
  readonly rows: HostSummary[];
}

/**
 * Installs a fetch stub whose `GET /api/v1/hosts` answers a mutable copy of
 * `initial`, and whose `PATCH /api/v1/hosts/{id}` applies the `disabled` flag to
 * that copy so the invalidated fleet list refetch shows the server's new status.
 * Any handler in `overrides` wins over the defaults.
 */
function installFleet(
  initial: readonly HostSummary[],
  overrides: FetchStubHandlers = {},
): FleetStub {
  const rows: HostSummary[] = initial.map((row) => ({ ...row }));
  const stub = createFetchStub({
    'GET /api/v1/hosts': () => ({ body: rows.map((row) => ({ ...row })) }),
    'PATCH /api/v1/hosts/:id': (call) => {
      const target = rows.find((row) => call.path.endsWith(row.id));
      const body = (call.body ?? {}) as { disabled?: boolean };
      if (target === undefined || typeof body.disabled !== 'boolean') {
        return { status: 404, body: errorEnvelope('not_found', 'host not found') };
      }
      target.status = body.disabled ? 'disabled' : 'pending';
      return { body: { host: { ...target } } };
    },
    'POST /api/v1/hosts/:id/token': () => ({ body: { agent_token: ROTATED_TOKEN } }),
    ...overrides,
  });
  stub.install();
  return { stub, rows };
}

/** The table row of one host, found by the host's name cell. */
function rowFor(name: string): HTMLElement {
  const cell = screen.getByText(name);
  const row = cell.closest('tr');
  if (row === null) {
    throw new Error(`no table row for host ${name}`);
  }
  return row;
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
 * Token metadata columns
 * ========================================================================== */

describe('HostTokensPanel — the token metadata columns', () => {
  it('renders each host\u2019s last four, created and revoked values and the stated placeholders', async () => {
    installFleet(HOSTS);

    renderWithProviders(<HostTokensPanel />);
    await screen.findByText('sim-host-a');

    const liveRow = rowFor('sim-host-a');
    expect(within(liveRow).getByText('3-J8')).toBeInTheDocument();
    const created = liveRow.querySelector('time[datetime="2026-05-01T09:00:00Z"]');
    expect(created).not.toBeNull();
    expect(created?.textContent).toBe(CREATED_FORMATTER.format(Date.parse(HOST_A.token_created_at ?? '')));
    expect(within(liveRow).getByText('not revoked')).toBeInTheDocument();

    const revokedRow = rowFor('sim-host-c');
    expect(revokedRow.querySelector('time[datetime="2026-03-02T07:00:00Z"]')).not.toBeNull();

    // A host with no host_tokens row states the gap in all three token columns
    // (the pending host's agent version is a fourth placeholder in its row).
    const emptyRow = rowFor('sim-host-d');
    expect(within(emptyRow).getAllByText('—')).toHaveLength(4);

    // The retired gap text is gone: the values come from the host row now.
    expect(screen.queryByText(/not exposed by the API/i)).not.toBeInTheDocument();
  });

  it('offers rotate on every row and enable only while the host stands disabled', async () => {
    installFleet(HOSTS);

    renderWithProviders(<HostTokensPanel />);
    await screen.findByText('sim-host-a');

    expect(screen.getByRole('button', { name: 'Rotate the agent token for sim-host-a' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Disable the host sim-host-a' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Enable the host sim-host-b' })).toBeInTheDocument();
    expect(
      screen.queryByRole('button', { name: 'Disable the host sim-host-b' }),
    ).not.toBeInTheDocument();
  });
});

/* ============================================================================
 * Disable and enable
 * ========================================================================== */

describe('HostTokensPanel — disabling and enabling a host', () => {
  it('confirms first, sends {disabled: true} once, toasts the outcome and shows the refetched status', async () => {
    const fleet = installFleet(HOSTS);

    renderWithProviders(<HostTokensPanel />);
    await screen.findByText('sim-host-a');

    fireEvent.click(screen.getByRole('button', { name: 'Disable the host sim-host-a' }));

    const dialog = await screen.findByRole('dialog');
    expect(within(dialog).getByText('Disable the host sim-host-a?')).toBeInTheDocument();
    expect(dialog.textContent ?? '').toContain('refuses its agent at authentication');
    // Nothing is sent until the dialog is confirmed.
    expect(fleet.stub.callsFor('PATCH', '/api/v1/hosts/:id')).toHaveLength(0);

    fireEvent.click(within(dialog).getByRole('button', { name: 'Disable host' }));

    await waitFor(() => {
      expect(fleet.stub.callsFor('PATCH', '/api/v1/hosts/:id')).toHaveLength(1);
    });
    const call = fleet.stub.callsFor('PATCH', '/api/v1/hosts/:id')[0];
    expect(call?.path).toBe(`/api/v1/hosts/${HOST_A.id}`);
    expect(call?.body).toEqual({ disabled: true });

    await screen.findByText('Host disabled: sim-host-a');
    await waitFor(() => {
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    });
    // The badge and the row control follow the server's answer after the
    // invalidated fleet list refetches: the host now reads disabled.
    await waitFor(() => {
      expect(within(rowFor('sim-host-a')).getByText('disabled')).toBeInTheDocument();
    });
    expect(
      screen.getByRole('button', { name: 'Enable the host sim-host-a' }),
    ).toBeInTheDocument();
  });

  it('sends nothing when the confirmation is cancelled', async () => {
    const fleet = installFleet(HOSTS);

    renderWithProviders(<HostTokensPanel />);
    await screen.findByText('sim-host-a');

    fireEvent.click(screen.getByRole('button', { name: 'Disable the host sim-host-a' }));
    const dialog = await screen.findByRole('dialog');
    fireEvent.click(within(dialog).getByRole('button', { name: 'Cancel' }));

    await waitFor(() => {
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    });
    expect(fleet.stub.callsFor('PATCH', '/api/v1/hosts/:id')).toHaveLength(0);
    expect(within(rowFor('sim-host-a')).getByText('up')).toBeInTheDocument();
  });

  it('re-enables a disabled host with {disabled: false} through its own confirmation', async () => {
    const fleet = installFleet(HOSTS);

    renderWithProviders(<HostTokensPanel />);
    await screen.findByText('sim-host-b');

    fireEvent.click(screen.getByRole('button', { name: 'Enable the host sim-host-b' }));

    const dialog = await screen.findByRole('dialog');
    expect(within(dialog).getByText('Enable the host sim-host-b?')).toBeInTheDocument();
    expect(dialog.textContent ?? '').toContain('accepts its agent');

    fireEvent.click(within(dialog).getByRole('button', { name: 'Enable host' }));

    await waitFor(() => {
      expect(fleet.stub.callsFor('PATCH', '/api/v1/hosts/:id')).toHaveLength(1);
    });
    const call = fleet.stub.callsFor('PATCH', '/api/v1/hosts/:id')[0];
    expect(call?.path).toBe(`/api/v1/hosts/${HOST_B.id}`);
    expect(call?.body).toEqual({ disabled: false });
    await screen.findByText('Host enabled: sim-host-b');
  });

  it('shows the server\u2019s message and the Retry-After wait when the write is throttled', async () => {
    installFleet(HOSTS, {
      'PATCH /api/v1/hosts/:id': () => ({
        status: 429,
        headers: { 'Retry-After': '7' },
        body: errorEnvelope('rate_limited', 'Too many host actions'),
      }),
    });

    renderWithProviders(<HostTokensPanel />);
    await screen.findByText('sim-host-a');

    fireEvent.click(screen.getByRole('button', { name: 'Disable the host sim-host-a' }));
    const dialog = await screen.findByRole('dialog');
    fireEvent.click(within(dialog).getByRole('button', { name: 'Disable host' }));

    await screen.findByText(/Too many host actions Try again in 7 seconds\./);
    await waitFor(() => {
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    });
  });

  it('shows the server\u2019s refusal when the caller may not change the host', async () => {
    installFleet(HOSTS, {
      'PATCH /api/v1/hosts/:id': () => ({
        status: 403,
        body: errorEnvelope('forbidden', 'Requires the admin role'),
      }),
    });

    renderWithProviders(<HostTokensPanel />);
    await screen.findByText('sim-host-a');

    fireEvent.click(screen.getByRole('button', { name: 'Disable the host sim-host-a' }));
    const dialog = await screen.findByRole('dialog');
    fireEvent.click(within(dialog).getByRole('button', { name: 'Disable host' }));

    await screen.findByText('Requires the admin role');
  });

  it('disables both row controls with their reasons while the write is in flight', async () => {
    let release: (() => void) | undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const fleet = installFleet(HOSTS, {
      'PATCH /api/v1/hosts/:id': async (call) => {
        await gate;
        const row = fleet.rows.find((candidate) => call.path.endsWith(candidate.id));
        if (row === undefined) {
          return { status: 404, body: errorEnvelope('not_found', 'host not found') };
        }
        row.status = 'disabled';
        return { body: { host: { ...row } } };
      },
    });

    renderWithProviders(<HostTokensPanel />);
    await screen.findByText('sim-host-a');

    fireEvent.click(screen.getByRole('button', { name: 'Disable the host sim-host-a' }));
    const dialog = await screen.findByRole('dialog');
    fireEvent.click(within(dialog).getByRole('button', { name: 'Disable host' }));

    await waitFor(() => {
      expect(fleet.stub.callsFor('PATCH', '/api/v1/hosts/:id')).toHaveLength(1);
    });
    // The confirm dialog is still open, so the panel behind its scrim is
    // aria-hidden: the row controls stay asserted with `hidden` because what
    // this case checks is their own disabled state, not the accessibility tree.
    const ownButton = screen.getByRole('button', {
      name: 'Disable the host sim-host-a',
      hidden: true,
    });
    expect(ownButton).toBeDisabled();
    expect(ownButton).toHaveAttribute('title', "Changing this host's status…");
    const otherButton = screen.getByRole('button', {
      name: 'Disable the host sim-host-c',
      hidden: true,
    });
    expect(otherButton).toBeDisabled();
    expect(otherButton).toHaveAttribute('title', "Another host's settings are being changed.");
    expect(within(dialog).getByRole('button', { name: 'Disable host' })).toBeDisabled();

    release?.();
    await screen.findByText('Host disabled: sim-host-a');
  });
});

/* ============================================================================
 * Rotation
 * ========================================================================== */

describe('HostTokensPanel — token rotation', () => {
  it('rotates through its own confirmation and reveals the new token once, outside the toast', async () => {
    const fleet = installFleet(HOSTS);

    renderWithProviders(<HostTokensPanel />);
    await screen.findByText('sim-host-a');

    fireEvent.click(screen.getByRole('button', { name: 'Rotate the agent token for sim-host-a' }));
    const dialog = await screen.findByRole('dialog');
    expect(within(dialog).getByText('Rotate the agent token for sim-host-a?')).toBeInTheDocument();
    expect(fleet.stub.callsFor('POST', '/api/v1/hosts/:id/token')).toHaveLength(0);

    fireEvent.click(within(dialog).getByRole('button', { name: 'Rotate token' }));

    await waitFor(() => {
      expect(fleet.stub.callsFor('POST', '/api/v1/hosts/:id/token')).toHaveLength(1);
    });
    expect(fleet.stub.callsFor('POST', '/api/v1/hosts/:id/token')[0]?.path).toBe(
      `/api/v1/hosts/${HOST_A.id}/token`,
    );

    // The reveal shows the token; the toast names the host and never the token.
    await screen.findByText(ROTATED_TOKEN);
    expect(screen.getByText('New agent token for sim-host-a')).toBeInTheDocument();
    const toast = (await screen.findByText('Token rotated for sim-host-a')).closest(
      '[role="status"]',
    );
    expect(toast).not.toBeNull();
    expect(toast?.textContent ?? '').not.toContain(ROTATED_TOKEN);

    // The panel's own dismiss control sits in the reveal region (the toast has a
    // Dismiss button of its own, hence the scoped query).
    const reveal = screen.getByRole('region', { name: 'New agent token' });
    fireEvent.click(within(reveal).getByRole('button', { name: 'Dismiss' }));
    expect(screen.queryByText(ROTATED_TOKEN)).not.toBeInTheDocument();
  });
});

/* ============================================================================
 * Host removal (plan 0.9.1, 0.7.3 DELETE /hosts/{id})
 * ========================================================================== */

describe('HostTokensPanel — removing a host', () => {
  /** A fleet stub whose DELETE drops the row the next GET answers with. */
  function installRemovableFleet(overrides: FetchStubHandlers = {}): {
    stub: FetchStub;
    deleted: string[];
  } {
    const deleted: string[] = [];
    const stub = createFetchStub({
      'GET /api/v1/hosts': () => ({
        body: HOSTS.filter((row) => !deleted.includes(row.id)).map((row) => ({ ...row })),
      }),
      'DELETE /api/v1/hosts/:id': (call) => {
        const target = HOSTS.find((row) => call.path.endsWith(row.id));
        if (target === undefined) {
          return { status: 404, body: errorEnvelope('not_found', 'host not found') };
        }
        deleted.push(target.id);
        return { status: 204 };
      },
      ...overrides,
    });
    stub.install();
    return { stub, deleted };
  }

  it('confirms first, sends DELETE once, toasts the removal and drops the row on refetch', async () => {
    const { stub } = installRemovableFleet();

    renderWithProviders(<HostTokensPanel />);
    await screen.findByText('sim-host-a');

    fireEvent.click(screen.getByRole('button', { name: 'Remove the host sim-host-a' }));

    const dialog = await screen.findByRole('dialog');
    expect(within(dialog).getByText('Remove the host sim-host-a?')).toBeInTheDocument();
    expect(dialog.textContent ?? '').toContain('cannot be undone');
    // Nothing is sent until the dialog is confirmed.
    expect(stub.callsFor('DELETE', '/api/v1/hosts/:id')).toHaveLength(0);

    fireEvent.click(within(dialog).getByRole('button', { name: 'Remove host' }));

    await waitFor(() => {
      expect(stub.callsFor('DELETE', '/api/v1/hosts/:id')).toHaveLength(1);
    });
    const call = stub.callsFor('DELETE', '/api/v1/hosts/:id')[0];
    expect(call?.path).toBe(`/api/v1/hosts/${HOST_A.id}`);
    expect(call?.body).toBeNull();

    await screen.findByText('Host removed: sim-host-a');
    await waitFor(() => {
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    });
    // The invalidated fleet list refetches, and the deleted row is gone.
    await waitFor(() => {
      expect(screen.queryByText('sim-host-a')).not.toBeInTheDocument();
    });
    expect(screen.getByText('sim-host-b')).toBeInTheDocument();
  });

  it('sends nothing when the removal confirmation is cancelled', async () => {
    const { stub } = installRemovableFleet();

    renderWithProviders(<HostTokensPanel />);
    await screen.findByText('sim-host-a');

    fireEvent.click(screen.getByRole('button', { name: 'Remove the host sim-host-a' }));
    const dialog = await screen.findByRole('dialog');
    fireEvent.click(within(dialog).getByRole('button', { name: 'Cancel' }));

    await waitFor(() => {
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    });
    expect(stub.callsFor('DELETE', '/api/v1/hosts/:id')).toHaveLength(0);
    expect(screen.getByText('sim-host-a')).toBeInTheDocument();
  });

  it('shows the server\u2019s refusal when the caller may not remove the host', async () => {
    const { stub } = installRemovableFleet({
      'DELETE /api/v1/hosts/:id': () => ({
        status: 403,
        body: errorEnvelope('forbidden', 'Requires the admin role'),
      }),
    });

    renderWithProviders(<HostTokensPanel />);
    await screen.findByText('sim-host-a');

    fireEvent.click(screen.getByRole('button', { name: 'Remove the host sim-host-a' }));
    const dialog = await screen.findByRole('dialog');
    fireEvent.click(within(dialog).getByRole('button', { name: 'Remove host' }));

    await screen.findByText('Requires the admin role');
    await waitFor(() => {
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    });
    expect(screen.getByText('sim-host-a')).toBeInTheDocument();
    expect(stub.callsFor('DELETE', '/api/v1/hosts/:id')).toHaveLength(1);
  });
});
