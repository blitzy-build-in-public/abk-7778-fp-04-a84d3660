/**
 * Behavioural tests for `AlertActions.tsx` — the acknowledge / resolve /
 * silence controls for one alert instance (plan 0.7.5, 0.7.3, 0.4.6, 0.9.2).
 *
 * The cases pin the two seams the plan fixes for this file:
 *
 * 1. An acknowledge issues exactly one `POST /api/v1/alerts/{id}/ack` and the
 *    mutation invalidates the `['alerts']` prefix, so the screen refreshes from
 *    a refetch rather than a local edit (plan 0.14.1).
 * 2. A silence timestamp that is not in the future is refused in the browser:
 *    zero fetch calls leave the page and the field error is visible. The server
 *    re-checks the same rule at write time (plan 0.7.2).
 *
 * The rest of the suite covers the role gate, the state-based disabling, the
 * failure mapping (429 `Retry-After`, 403 role) and the dialog staying open on
 * failure. Each case installs its own fetch stub through `test/render.tsx` and
 * renders inside a fresh query cache, so no cache, route or handler table
 * outlives it (plan 0.14.2). The silence cases pin the clock to one fixed
 * instant and build both `datetime-local` values from it, so the same form
 * input is past in one test and future in the other in every timezone.
 */
import { fireEvent, screen, waitFor } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import type {
  AlertInstance,
  AlertRule,
  AlertWithContext,
  AuthUser,
  HostSummary,
} from '../../api/types';
import { resetAuthForTests } from '../../hooks/useAuth';
import { createFetchStub, renderWithProviders, seedSessionHint } from '../../test/render';
import type { FetchStub, FetchStubHandlers, StubResponse } from '../../test/render';
import { AlertActions, validateSilence } from './AlertActions';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

const HOST: HostSummary = {
  id: '01JQ8Z6T9K4M2X5V7B1C3D5E7F',
  name: 'web-1',
  status: 'up',
  last_report_at: '2026-05-04T10:15:30Z',
  report_interval_seconds: 30,
  clock_offset_ms: null,
  agent_version: '1.0.0',
  token_last_four: null,
  token_created_at: null,
  token_revoked_at: null,
  open_alerts: 1,
  labels: {},
};

const RULE: AlertRule = {
  id: 7,
  name: 'CPU above 90%',
  metric: 'cpu.usage_total',
  comparison: 'gt',
  threshold: 90,
  unit: '%',
  target: '',
  consecutive_breaches: 2,
  severity: 'critical',
  channels: ['email'],
  channel_config: { recipients: ['ops@fleetview.local'] },
  repeat_interval_seconds: 3600,
  enabled: true,
};

const INSTANCE: AlertInstance = {
  id: 42,
  host_id: HOST.id,
  rule_id: RULE.id,
  target: '',
  state: 'firing',
  severity: 'critical',
  started_at: '2026-05-04T10:00:00Z',
  acknowledged_at: null,
  acknowledged_by: null,
  resolved_at: null,
  silenced_until: null,
  silence_reason: null,
  value: 93.4,
  breach_count: 2,
};

/** An alert with the fixture host and rule, overridable per case. */
function alertWith(overrides: Partial<AlertInstance> = {}): AlertWithContext {
  return { instance: { ...INSTANCE, ...overrides }, rule: RULE, host: HOST };
}

const OPERATOR: AuthUser = { id: 1, email: 'operator@fleetview.local', role: 'operator' };
const VIEWER: AuthUser = { id: 2, email: 'viewer@fleetview.local', role: 'viewer' };

/** The instant the silence cases pin "now" to, so no case reads the host clock. */
const NOW = new Date('2026-05-04T10:00:00Z');

/** One hour, the offset both silence instants are built from. */
const ONE_HOUR_MS = 60 * 60 * 1000;

/**
 * Formats an instant as the local `YYYY-MM-DDTHH:mm` a `datetime-local` input
 * holds. `datetime-local` values parse in the runner's zone, so building both
 * the past and the future value from the pinned `NOW` keeps the cases
 * deterministic in every timezone (plan 0.14.2).
 */
function toLocalInput(date: Date): string {
  const pad = (n: number): string => String(n).padStart(2, '0');
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(date.getHours())}:${pad(date.getMinutes())}`;
}

/**
 * The locale format the silence toast prints its instant in — the same options
 * the alert row's "silenced until" column uses — so the expectation holds in any
 * locale and zone instead of pinning one output string.
 */
const SILENCED_UNTIL_FORMATTER = new Intl.DateTimeFormat(undefined, {
  year: 'numeric',
  month: 'short',
  day: '2-digit',
  hour: '2-digit',
  minute: '2-digit',
  hourCycle: 'h23',
});

/** The acknowledge endpoint's request path for the fixture instance. */
const ACK_PATH = '/api/v1/alerts/42/ack';
const RESOLVE_PATH = '/api/v1/alerts/42/resolve';
const SILENCE_PATH = '/api/v1/alerts/42/silence';

/** The notice the silence dialog must carry verbatim (plan 0.4.6, 0.9.2). */
const SILENCE_NOTICE =
  'Silencing suppresses email and Slack delivery until the chosen time. The alert stays visible here, and the host still counts as down in SLA reports.';

/** The uniform error envelope the API sends on a non-2xx response (plan 0.7.3). */
function errorEnvelope(code: string, message: string): object {
  return { error: { code, message, details: {} } };
}

/** Answers the session bootstrap `RoleGate` triggers: refresh cookie then `/auth/me`. */
function sessionHandlers(user: AuthUser): FetchStubHandlers {
  return {
    'POST /api/v1/auth/refresh': () => ({
      body: { access_token: 'test-access-token', expires_in: 900 },
    }),
    'GET /api/v1/auth/me': () => ({ body: user }),
  };
}

/** Installs a fetch stub with the session handlers plus the case's own routes. */
function installStub(extra: FetchStubHandlers, user: AuthUser = OPERATOR): FetchStub {
  const stub = createFetchStub({ ...sessionHandlers(user), ...extra });
  stub.install();
  return stub;
}

/** The instance the API answers with after a transition. */
function instanceResponse(overrides: Partial<AlertInstance> = {}): StubResponse {
  return { body: { instance: { ...INSTANCE, ...overrides } } };
}

beforeEach(() => {
  resetAuthForTests();
  seedSessionHint();
});

afterEach(() => {
  resetAuthForTests();
  vi.unstubAllGlobals();
});

/** Waits for the role gate to resolve and clicks the named control. */
async function clickButton(name: string): Promise<void> {
  fireEvent.click(await screen.findByRole('button', { name }));
}

/** Opens the silence dialog and fills both fields. */
function fillSilenceForm(reason: string, until: string): void {
  fireEvent.change(screen.getByLabelText('Reason'), { target: { value: reason } });
  fireEvent.change(screen.getByLabelText('Silence until'), { target: { value: until } });
}

/* ============================================================================
 * Acknowledge
 * ========================================================================== */

describe('AlertActions: acknowledge', () => {
  it('issues exactly one POST /alerts/{id}/ack and invalidates the alerts query', async () => {
    const stub = installStub({
      'POST /api/v1/alerts/:id/ack': () =>
        instanceResponse({
          state: 'acknowledged',
          acknowledged_at: '2026-05-04T10:16:00Z',
          acknowledged_by: OPERATOR.id,
        }),
    });
    const { queryClient } = renderWithProviders(<AlertActions alert={alertWith()} />);
    const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries');

    await clickButton('Acknowledge');

    await waitFor(() => {
      expect(stub.callsFor('POST', ACK_PATH)).toHaveLength(1);
    });
    const [call] = stub.callsFor('POST', ACK_PATH);
    // No note is captured on this screen, so the body is the empty ack body.
    expect(call?.body).toEqual({});

    await waitFor(() => {
      expect(invalidateSpy).toHaveBeenCalledWith({ queryKey: ['alerts'] });
    });
    // The outcome names the host and the rule in the Toast's status live region.
    expect(await screen.findByRole('status')).toHaveTextContent(
      'web-1 CPU above 90% acknowledged',
    );
    // Exactly one acknowledge request was made, never two.
    expect(stub.callsFor('POST', ACK_PATH)).toHaveLength(1);
    expect(stub.callsFor('POST', RESOLVE_PATH)).toHaveLength(0);
  });

  it('hands the outcome to onResult instead of rendering a Toast when the parent supplies one', async () => {
    installStub({ 'POST /api/v1/alerts/:id/ack': () => instanceResponse({ state: 'acknowledged' }) });
    const onResult = vi.fn<(message: string, tone: 'success' | 'error') => void>();
    renderWithProviders(<AlertActions alert={alertWith()} onResult={onResult} />);

    await clickButton('Acknowledge');

    await waitFor(() => {
      expect(onResult).toHaveBeenCalledWith('web-1 CPU above 90% acknowledged', 'success');
    });
    expect(screen.queryByRole('status')).toBeNull();
  });
});

/* ============================================================================
 * Resolve
 * ========================================================================== */

describe('AlertActions: resolve', () => {
  it('issues one POST /alerts/{id}/resolve and reports the host and rule', async () => {
    const stub = installStub({
      'POST /api/v1/alerts/:id/resolve': () =>
        instanceResponse({ state: 'resolved', resolved_at: '2026-05-04T10:20:00Z' }),
    });
    renderWithProviders(<AlertActions alert={alertWith()} />);

    await clickButton('Resolve');

    await waitFor(() => {
      expect(stub.callsFor('POST', RESOLVE_PATH)).toHaveLength(1);
    });
    expect(await screen.findByText('web-1 CPU above 90% resolved')).toBeInTheDocument();
    expect(stub.callsFor('POST', ACK_PATH)).toHaveLength(0);
  });
});

/* ============================================================================
 * Silence
 * ========================================================================== */

describe('AlertActions: silence', () => {
  beforeEach(() => {
    // `setSystemTime` without `useFakeTimers` mocks only the Date constructor,
    // leaving the real timers `waitFor` polls on. The form compares the chosen
    // instant against `Date.now()`, so a pinned `now` is what makes both
    // directions deterministic in every timezone (plan 0.14.2).
    vi.setSystemTime(NOW);
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it('refuses a timestamp in the past: zero requests and a visible field error', async () => {
    const stub = installStub({
      'POST /api/v1/alerts/:id/silence': () =>
        instanceResponse({ silenced_until: '2026-05-04T11:00:00.000Z' }),
    });
    renderWithProviders(<AlertActions alert={alertWith()} />);

    await clickButton('Silence');

    expect(screen.getByRole('dialog')).toBeInTheDocument();
    expect(screen.getByText(SILENCE_NOTICE)).toBeInTheDocument();

    fillSilenceForm('Investigating', toLocalInput(new Date(NOW.getTime() - ONE_HOUR_MS)));
    // Forget the session bootstrap's two reads so the count covers the submit alone.
    stub.reset();
    fireEvent.click(screen.getByRole('button', { name: 'Silence alert' }));

    expect(screen.getByText('Choose a time in the future')).toBeInTheDocument();
    expect(stub.calls).toHaveLength(0);
    expect(stub.callsFor('POST', SILENCE_PATH)).toHaveLength(0);
    // The dialog stays open with the field error visible.
    expect(screen.getByRole('dialog')).toBeInTheDocument();
  });

  it('refuses a whitespace-only reason with its field error and no request', async () => {
    const stub = installStub({
      'POST /api/v1/alerts/:id/silence': () => instanceResponse(),
    });
    renderWithProviders(<AlertActions alert={alertWith()} />);

    await clickButton('Silence');
    fillSilenceForm('   ', toLocalInput(new Date(NOW.getTime() + ONE_HOUR_MS)));
    stub.reset();
    fireEvent.click(screen.getByRole('button', { name: 'Silence alert' }));

    expect(screen.getByText('A reason is required')).toBeInTheDocument();
    expect(stub.calls).toHaveLength(0);
  });

  it('sends the ISO-8601 future instant and closes the dialog on success', async () => {
    const until = new Date(NOW.getTime() + ONE_HOUR_MS);
    const stub = installStub({
      'POST /api/v1/alerts/:id/silence': () =>
        instanceResponse({
          silenced_until: until.toISOString(),
          silence_reason: 'maintenance',
        }),
    });
    const { queryClient } = renderWithProviders(<AlertActions alert={alertWith()} />);
    const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries');

    await clickButton('Silence');
    fillSilenceForm('maintenance', toLocalInput(until));
    fireEvent.click(screen.getByRole('button', { name: 'Silence alert' }));

    await waitFor(() => {
      expect(stub.callsFor('POST', SILENCE_PATH)).toHaveLength(1);
    });
    const [call] = stub.callsFor('POST', SILENCE_PATH);
    // An ISO-8601 instant with a Z, strictly after the pinned now, and never
    // the local string the control holds.
    expect(call?.body).toEqual({ until: until.toISOString(), reason: 'maintenance' });
    expect(until.toISOString() > NOW.toISOString()).toBe(true);

    await waitFor(() => {
      expect(screen.queryByRole('dialog')).toBeNull();
    });
    const feedback = await screen.findByRole('status');
    expect(feedback).toHaveTextContent(
      `web-1 CPU above 90% silenced until ${SILENCED_UNTIL_FORMATTER.format(until)}`,
    );
    // The toast names the operator's wall clock, never the raw UTC instant the
    // request body carries.
    expect(feedback).not.toHaveTextContent(until.toISOString());
    expect(invalidateSpy).toHaveBeenCalledWith({ queryKey: ['alerts'] });
  });

  it('keeps the dialog open with the failure shown inline and in the toast', async () => {
    const stub = installStub({
      'POST /api/v1/alerts/:id/silence': () => ({
        status: 409,
        body: errorEnvelope('conflict', 'instance is already resolved.'),
      }),
    });
    renderWithProviders(<AlertActions alert={alertWith()} />);

    await clickButton('Silence');
    fillSilenceForm('maintenance', toLocalInput(new Date(NOW.getTime() + ONE_HOUR_MS)));
    fireEvent.click(screen.getByRole('button', { name: 'Silence alert' }));

    await waitFor(() => {
      expect(stub.callsFor('POST', SILENCE_PATH)).toHaveLength(1);
    });
    // The message appears twice: the dialog's alert line and the toast.
    await waitFor(() => {
      expect(screen.getAllByText('instance is already resolved.')).toHaveLength(2);
    });
    expect(screen.getByRole('dialog')).toBeInTheDocument();
  });
});

/* ============================================================================
 * Failure mapping (plan 0.7.3)
 * ========================================================================== */

describe('AlertActions: failure mapping', () => {
  it('surfaces the Retry-After wait of a 429 in the error toast and retries nothing', async () => {
    const stub = installStub({
      'POST /api/v1/alerts/:id/ack': () => ({
        status: 429,
        body: errorEnvelope('rate_limited', 'Too many requests'),
        headers: { 'Retry-After': '12' },
      }),
    });
    renderWithProviders(<AlertActions alert={alertWith()} />);

    await clickButton('Acknowledge');

    const feedback = await screen.findByRole('status');
    expect(feedback).toHaveTextContent('12');
    expect(feedback).toHaveTextContent('Too many requests Try again in 12s.');
    // The mutation does not retry a 429, so exactly one request left the page.
    expect(stub.callsFor('POST', ACK_PATH)).toHaveLength(1);
  });

  it.each([
    {
      status: 500,
      body: errorEnvelope('internal_error', 'Database unavailable'),
      expected: 'Database unavailable',
    },
    {
      status: 403,
      body: errorEnvelope('forbidden', 'Forbidden'),
      expected: 'Your role is not allowed to perform this action.',
    },
  ])('maps a $status acknowledge failure to "$expected"', async ({ status, body, expected }) => {
    const stub = installStub({
      'POST /api/v1/alerts/:id/ack': () => ({ status, body }),
    });
    renderWithProviders(<AlertActions alert={alertWith()} />);

    await clickButton('Acknowledge');

    await waitFor(() => {
      expect(stub.callsFor('POST', ACK_PATH)).toHaveLength(1);
    });
    expect(await screen.findByRole('status')).toHaveTextContent(expected);
  });
});

/* ============================================================================
 * Role gate and state-based disabling
 * ========================================================================== */

describe('AlertActions: role gate', () => {
  it('renders the role reason and no control for a viewer', async () => {
    installStub({}, VIEWER);
    renderWithProviders(<AlertActions alert={alertWith()} />);

    expect(await screen.findByText('Requires the operator role')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Acknowledge' })).toBeNull();
    expect(screen.queryByRole('button', { name: 'Resolve' })).toBeNull();
    expect(screen.queryByRole('button', { name: 'Silence' })).toBeNull();
  });
});

describe('AlertActions: state-based disabling', () => {
  it('disables Acknowledge with its reason for an acknowledged instance and keeps Resolve enabled', async () => {
    installStub({});
    renderWithProviders(<AlertActions alert={alertWith({ state: 'acknowledged' })} />);

    const ackButton = await screen.findByRole('button', { name: 'Acknowledge' });
    expect(ackButton).toBeDisabled();
    expect(screen.getByText('already acknowledged')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Resolve' })).toBeEnabled();
  });

  it('disables Acknowledge and Resolve with their reasons for a resolved instance', async () => {
    installStub({});
    renderWithProviders(<AlertActions alert={alertWith({ state: 'resolved' })} />);

    const ackButton = await screen.findByRole('button', { name: 'Acknowledge' });
    expect(ackButton).toBeDisabled();
    expect(screen.getByRole('button', { name: 'Resolve' })).toBeDisabled();
    expect(screen.getAllByText('already resolved')).toHaveLength(2);
  });
});

/* ============================================================================
 * In-flight state and keyboard path
 * ========================================================================== */

describe('AlertActions: in-flight and keyboard behaviour', () => {
  it('marks the button busy and prevents a double submit while the acknowledge is in flight', async () => {
    let release: (() => void) | undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const stub = installStub({
      'POST /api/v1/alerts/:id/ack': async () => {
        await gate;
        return instanceResponse({ state: 'acknowledged' });
      },
    });
    renderWithProviders(<AlertActions alert={alertWith()} />);

    const button = await screen.findByRole('button', { name: 'Acknowledge' });
    fireEvent.click(button);

    await waitFor(() => {
      expect(button).toBeDisabled();
    });
    expect(button).toHaveAttribute('aria-busy', 'true');
    // A second activation while the first is in flight issues nothing.
    fireEvent.click(button);

    release?.();
    await waitFor(() => {
      expect(stub.callsFor('POST', ACK_PATH)).toHaveLength(1);
    });
    expect(stub.callsFor('POST', ACK_PATH)).toHaveLength(1);
  });

  it('closes the dialog on Escape and returns focus to the Silence button', async () => {
    installStub({});
    renderWithProviders(<AlertActions alert={alertWith()} />);

    const silenceButton = await screen.findByRole('button', { name: 'Silence' });
    silenceButton.focus();
    fireEvent.click(silenceButton);

    expect(screen.getByRole('dialog')).toBeInTheDocument();
    expect(screen.getByLabelText('Reason')).toHaveFocus();

    fireEvent.keyDown(document, { key: 'Escape' });

    await waitFor(() => {
      expect(screen.queryByRole('dialog')).toBeNull();
    });
    expect(silenceButton).toHaveFocus();
  });
});

/* ============================================================================
 * validateSilence — pure rule behind the dialog
 * ========================================================================== */

describe('validateSilence', () => {
  const NOW_MS = NOW.getTime();

  it('accepts a non-blank reason and a future instant', () => {
    const result = validateSilence('maintenance', '2026-05-04T10:30:00Z', NOW_MS);
    expect(result.reasonError).toBeNull();
    expect(result.untilError).toBeNull();
    expect(result.until?.toISOString()).toBe('2026-05-04T10:30:00.000Z');
  });

  it.each([
    { label: 'an empty instant', until: '' },
    { label: 'an unparsable instant', until: 'not-a-date' },
    { label: 'the current instant', until: '2026-05-04T10:00:00Z' },
    { label: 'an instant in the past', until: '2026-05-04T09:59:59Z' },
  ])('refuses $label with the future-time message', ({ until }) => {
    const result = validateSilence('maintenance', until, NOW_MS);
    expect(result.untilError).toBe('Choose a time in the future');
    expect(result.until).toBeNull();
  });

  it('refuses a blank or whitespace-only reason', () => {
    expect(validateSilence('', '2026-05-04T10:30:00Z', NOW_MS).reasonError).toBe(
      'A reason is required',
    );
    expect(validateSilence('   ', '2026-05-04T10:30:00Z', NOW_MS).reasonError).toBe(
      'A reason is required',
    );
  });
});
