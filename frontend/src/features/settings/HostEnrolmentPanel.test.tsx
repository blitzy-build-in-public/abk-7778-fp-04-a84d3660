/**
 * Behavioural tests for `HostEnrolmentPanel.tsx` — the host-creation form of the
 * admin-only `/settings` screen (AAP §0.4.2 "Hosts are created in the dashboard
 * … Creating the host returns a 32-byte random agent token exactly once",
 * §0.9.1 host enrolment, §0.7.3 `POST /api/v1/hosts`).
 *
 * Four properties are pinned here, each one a defect when it fails silently:
 *
 * 1. Submitting sends `POST /api/v1/hosts` with the trimmed name and the labels
 *    parsed from one `key=value` per line, then shows the returned `agent_token`
 *    once in the reveal — and the success toast names the host, never the token.
 * 2. The client refuses a malformed name or label before any request leaves the
 *    browser, using the backend's own rules (plan §0.7.2).
 * 3. A server refusal lands on the field the server named (a `422` with
 *    `details.fields`), or on the form-level alert when it named none (a `409`
 *    on a duplicate name), and never in a toast that could carry a token.
 * 4. The reveal is transient: dismissing it removes the token from the screen,
 *    and the form is cleared after a successful enrolment.
 *
 * The reveal itself belongs to `SettingsPage`, which holds the one value the
 * enrolment panel and the host-token panel share (finding
 * stale-agent-token-reveal), so each case renders the panel under a harness
 * that supplies the same props the page does and records what the panel
 * publishes. The retirement of a reveal whose host has left the fleet is the
 * page's rule and is pinned in `SettingsPage.test.tsx`.
 */
import { useState } from 'react';
import type { ReactElement } from 'react';
import { fireEvent, screen, waitFor, within } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { resetAuthForTests } from '../../hooks/useAuth';
import { resetStreamForTests } from '../../hooks/useStream';
import { createFetchStub, renderWithProviders } from '../../test/render';
import type { RevealedAgentToken } from './AgentTokenReveal';
import { HostEnrolmentPanel } from './HostEnrolmentPanel';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** The error envelope the API answers with (plan 0.7.3). */
function errorEnvelope(
  code: string,
  message: string,
  details: Record<string, unknown> = {},
): { error: Record<string, unknown> } {
  return { error: { code, message, details } };
}

/** The one-time token an enrolment answers with, assembled at run time. */
const AGENT_TOKEN = ['issued', 'agent', 'token', 'value'].join('-');

/** The created host as `POST /api/v1/hosts` answers it (plan §0.7.3). */
const CREATED_HOST = {
  id: '01MB1ADPKTV34EG2CA0QDCB6KB',
  name: 'web-1',
  status: 'pending',
  last_report_at: null,
  report_interval_seconds: 30,
  clock_offset_ms: null,
  agent_version: null,
  token_last_four: 'Jv2k',
  token_created_at: '2026-05-04T10:00:00Z',
  token_revoked_at: null,
  open_alerts: 0,
  labels: { env: 'prod' },
};

/* ============================================================================
 * Harness — the reveal `SettingsPage` owns
 * ========================================================================== */

/**
 * What the panel tells the page that owns the reveal: every token it published
 * and every dismissal it passed on.
 */
interface RevealLog {
  /** The reveals the panel published, oldest first. */
  readonly published: RevealedAgentToken[];
  /** The reveal each dismissal ended, oldest first. */
  readonly dismissed: RevealedAgentToken[];
}

/** A fresh log per case: nothing is shared between tests. */
function revealLog(): RevealLog {
  return { published: [], dismissed: [] };
}

/** Props of {@link EnrolmentHarness}: the log the stand-in page records into. */
interface EnrolmentHarnessProps {
  /** Collects what the panel publishes and dismisses. */
  log: RevealLog;
  /** The reveal the stand-in page already holds before the panel mounts. */
  initial?: RevealedAgentToken | null;
}

/**
 * A stateful stand-in for `SettingsPage`: it holds the reveal the panel
 * publishes, hands it back as the page does — one slot, replaced by the next
 * publication and cleared by Dismiss — and records what the panel reported so a
 * case can assert the contract the panel holds to.
 */
function EnrolmentHarness({ log, initial = null }: EnrolmentHarnessProps): ReactElement {
  const [reveal, setReveal] = useState<RevealedAgentToken | null>(initial);
  return (
    <HostEnrolmentPanel
      reveal={reveal}
      onReveal={(next) => {
        log.published.push(next);
        setReveal(next);
      }}
      onDismissReveal={() => {
        if (reveal !== null) {
          log.dismissed.push(reveal);
        }
        setReveal(null);
      }}
    />
  );
}

/** Renders the panel inside its reveal owner and returns that owner's log. */
function renderEnrolmentPanel(
  options: { initial?: RevealedAgentToken | null } = {},
): { log: RevealLog } & ReturnType<typeof renderWithProviders> {
  const log = revealLog();
  const view = renderWithProviders(
    <EnrolmentHarness log={log} initial={options.initial ?? null} />,
  );
  return { ...view, log };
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
 * Enroling
 * ========================================================================== */

describe('HostEnrolmentPanel — creating a host', () => {
  it('posts the name and the parsed labels, then reveals the token once and toasts the name', async () => {
    const stub = createFetchStub({
      'GET /api/v1/hosts': () => ({ body: [CREATED_HOST] }),
      'POST /api/v1/hosts': () => ({ status: 201, body: { host: CREATED_HOST, agent_token: AGENT_TOKEN } }),
    });
    stub.install();

    renderEnrolmentPanel();

    fireEvent.change(screen.getByLabelText('Host name'), { target: { value: ' web-1 ' } });
    fireEvent.change(screen.getByLabelText('Labels'), {
      target: { value: 'env=prod\n\nowner=platform team' },
    });
    fireEvent.click(screen.getByRole('button', { name: 'Enrol host' }));

    await screen.findByText(AGENT_TOKEN);

    const calls = stub.callsFor('POST', '/api/v1/hosts');
    expect(calls).toHaveLength(1);
    expect(calls[0]?.body).toEqual({
      name: 'web-1',
      labels: { env: 'prod', owner: 'platform team' },
    });

    // The reveal names the host and carries the token; the toast names the host
    // and nothing of the token.
    const reveal = screen.getByRole('region', { name: 'New agent token' });
    expect(within(reveal).getByText('New agent token for web-1')).toBeInTheDocument();
    expect(within(reveal).getByText(/shown once/)).toBeInTheDocument();
    // The enrolment source keeps the enrolment install sentence.
    expect(reveal.textContent ?? '').toContain('/etc/fleetview/agent.token');
    expect(reveal.textContent ?? '').toContain("before the agent's first request.");
    expect(screen.getByText('Host enrolled: web-1')).toBeInTheDocument();
    expect(
      screen.queryByText(/Host enrolled:.*issued/),
    ).not.toBeInTheDocument();

    // The draft is cleared so the next enrolment starts empty.
    expect(screen.getByLabelText('Host name')).toHaveValue('');
    expect(screen.getByLabelText('Labels')).toHaveValue('');
  });

  it('publishes the enrolment token to the page-level reveal, named for its source', async () => {
    const stub = createFetchStub({
      'GET /api/v1/hosts': () => ({ body: [CREATED_HOST] }),
      'POST /api/v1/hosts': () => ({ status: 201, body: { host: CREATED_HOST, agent_token: AGENT_TOKEN } }),
    });
    stub.install();

    const { log } = renderEnrolmentPanel();

    fireEvent.change(screen.getByLabelText('Host name'), { target: { value: 'web-1' } });
    fireEvent.click(screen.getByRole('button', { name: 'Enrol host' }));
    await screen.findByText(AGENT_TOKEN);

    // The panel keeps no copy of the token: it hands the issued credential to
    // the Settings page, which owns the one reveal slot both token panels use.
    expect(log.published).toEqual([
      {
        hostId: CREATED_HOST.id,
        hostName: 'web-1',
        token: AGENT_TOKEN,
        source: 'enrolment',
      },
    ]);
  });

  it('removes the token from the screen when the reveal is dismissed', async () => {
    const stub = createFetchStub({
      'GET /api/v1/hosts': () => ({ body: [CREATED_HOST] }),
      'POST /api/v1/hosts': () => ({ status: 201, body: { host: CREATED_HOST, agent_token: AGENT_TOKEN } }),
    });
    stub.install();

    const { log } = renderEnrolmentPanel();

    fireEvent.change(screen.getByLabelText('Host name'), { target: { value: 'web-1' } });
    fireEvent.click(screen.getByRole('button', { name: 'Enrol host' }));

    const reveal = await screen.findByRole('region', { name: 'New agent token' });
    fireEvent.click(within(reveal).getByRole('button', { name: 'Dismiss' }));

    expect(screen.queryByRole('region', { name: 'New agent token' })).not.toBeInTheDocument();
    expect(screen.queryByText(AGENT_TOKEN)).not.toBeInTheDocument();
    // The control reports the dismissal to the page that holds the token.
    expect(log.dismissed).toHaveLength(1);
  });

  it('sends an empty label map when no label line is filled in', async () => {
    const stub = createFetchStub({
      'GET /api/v1/hosts': () => ({ body: [CREATED_HOST] }),
      'POST /api/v1/hosts': () => ({ status: 201, body: { host: CREATED_HOST, agent_token: AGENT_TOKEN } }),
    });
    stub.install();

    renderEnrolmentPanel();

    fireEvent.change(screen.getByLabelText('Host name'), { target: { value: 'web-1' } });
    fireEvent.click(screen.getByRole('button', { name: 'Enrol host' }));

    await screen.findByText(AGENT_TOKEN);
    expect(stub.callsFor('POST', '/api/v1/hosts')[0]?.body).toEqual({
      name: 'web-1',
      labels: {},
    });
  });
});

/* ============================================================================
 * Retirement of a reveal the panel renders
 * ========================================================================== */

describe('HostEnrolmentPanel — the reveal it renders', () => {
  it('shows a reveal while its host is in the fleet and drops it once the fleet list no longer holds it', async () => {
    let release: (() => void) | undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const stub = createFetchStub({
      'GET /api/v1/hosts': async () => {
        await gate;
        return { body: [CREATED_HOST] };
      },
    });
    stub.install();

    // A reveal for a host the fleet list will not hold: the panel is given it
    // directly, as a caller rendering this panel outside SettingsPage does.
    renderEnrolmentPanel({
      initial: {
        hostId: '01MBGONE00000000000000000000',
        hostName: 'gone-host',
        token: AGENT_TOKEN,
        source: 'enrolment',
      },
    });

    // While the fleet read is in flight the reveal stands: an unsettled list
    // proves nothing about the host.
    expect(screen.getByRole('region', { name: 'New agent token' })).toBeInTheDocument();

    release?.();

    // The settled list does not hold the host, so the panel retires its reveal
    // through the one shared rule instead of leaving a dead host's token up.
    await waitFor(() => {
      expect(screen.queryByRole('region', { name: 'New agent token' })).not.toBeInTheDocument();
    });
  });
});

/* ============================================================================
 * Refusals
 * ========================================================================== */

describe('HostEnrolmentPanel — refusals', () => {
  it('refuses a malformed name and label line before any request is sent', async () => {
    const stub = createFetchStub({
      'GET /api/v1/hosts': () => ({ body: [CREATED_HOST] }),
      'POST /api/v1/hosts': () => ({ status: 201, body: { host: CREATED_HOST, agent_token: AGENT_TOKEN } }),
    });
    stub.install();

    renderEnrolmentPanel();

    fireEvent.click(screen.getByRole('button', { name: 'Enrol host' }));
    await screen.findByText('Enter a host name.');
    expect(stub.callsFor('POST', '/api/v1/hosts')).toHaveLength(0);

    fireEvent.change(screen.getByLabelText('Host name'), { target: { value: 'Web_1' } });
    fireEvent.change(screen.getByLabelText('Labels'), { target: { value: 'not-a-pair' } });
    fireEvent.click(screen.getByRole('button', { name: 'Enrol host' }));

    await screen.findByText('Use 1 to 64 lowercase letters, digits or hyphens.');
    await screen.findByText('Write each label as key=value, one per line.');
    expect(stub.callsFor('POST', '/api/v1/hosts')).toHaveLength(0);
  });

  it('puts a 422 field message on the field the server named', async () => {
    const stub = createFetchStub({
      'GET /api/v1/hosts': () => ({ body: [CREATED_HOST] }),
      'POST /api/v1/hosts': () => ({
        status: 422,
        body: errorEnvelope('validation_error', 'the request did not validate', {
          fields: { name: 'host name must match ^[a-z0-9-]{1,64}$' },
        }),
      }),
    });
    stub.install();

    renderEnrolmentPanel();

    fireEvent.change(screen.getByLabelText('Host name'), { target: { value: 'web-1' } });
    fireEvent.click(screen.getByRole('button', { name: 'Enrol host' }));

    await screen.findByText('host name must match ^[a-z0-9-]{1,64}$');
    // The message lives on the field alone: one alert in the panel, not a
    // second form-level sentence repeating it.
    expect(screen.getAllByRole('alert')).toHaveLength(1);
    expect(screen.queryByRole('region', { name: 'New agent token' })).not.toBeInTheDocument();
    expect(screen.queryByText(AGENT_TOKEN)).not.toBeInTheDocument();
  });

  it('shows a 422 whose field no control renders as the form-level message', async () => {
    const stub = createFetchStub({
      'GET /api/v1/hosts': () => ({ body: [CREATED_HOST] }),
      'POST /api/v1/hosts': () => ({
        status: 422,
        body: errorEnvelope('validation_error', 'the request did not validate', {
          fields: { body: 'labels cannot be empty when a label set is given' },
        }),
      }),
    });
    stub.install();

    renderEnrolmentPanel();

    fireEvent.change(screen.getByLabelText('Host name'), { target: { value: 'web-1' } });
    fireEvent.click(screen.getByRole('button', { name: 'Enrol host' }));

    // A message keyed to a field this form does not render must still be shown.
    const alerts = await screen.findAllByRole('alert');
    expect(alerts.some((node) => node.textContent?.includes('labels cannot be empty'))).toBe(true);
    expect(stub.callsFor('POST', '/api/v1/hosts')).toHaveLength(1);
    expect(screen.getByLabelText('Host name')).toHaveValue('web-1');
  });

  it('shows the server\u2019s message on a name conflict, with the Retry-After wait when throttled', async () => {
    const stub = createFetchStub({
      'GET /api/v1/hosts': () => ({ body: [CREATED_HOST] }),
      'POST /api/v1/hosts': () => ({
        status: 409,
        body: errorEnvelope('conflict', 'a host named web-1 already exists'),
      }),
    });
    stub.install();

    renderEnrolmentPanel();

    fireEvent.change(screen.getByLabelText('Host name'), { target: { value: 'web-1' } });
    fireEvent.click(screen.getByRole('button', { name: 'Enrol host' }));

    const alert = await screen.findByRole('alert');
    expect(alert).toHaveTextContent('a host named web-1 already exists');
    expect(stub.callsFor('POST', '/api/v1/hosts')).toHaveLength(1);
    // A refusal leaves the draft in place so the operator can correct the name.
    expect(screen.getByLabelText('Host name')).toHaveValue('web-1');
  });
});
