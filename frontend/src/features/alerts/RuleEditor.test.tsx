/**
 * Behavioural tests for the alert rule editor (`RuleEditor.tsx`) — the
 * FRONTEND×API seam of plan 0.7.2's validation rules and plan 0.14.2's
 * component-test requirement for screens that perform an action.
 *
 * Two refusals and their positive controls are pinned together, because a form
 * that never refuses sends the server work the browser has already decided,
 * while a form that only ever refuses hides whether it can submit at all:
 *
 * 1. An `email` channel with no recipient is refused in the browser: the
 *    recipient count is a plan rule (0.7.2), so no request leaves, the field
 *    carries its sentence, the dialog stays open and `onClose` is not called.
 * 2. `comparison=absent` with no target is refused the same way: an `absent`
 *    rule compares presence, so a rule watching no process and no systemd unit
 *    watches nothing (plan 0.7.2, 0.4.6).
 * 3. The positive controls complete the same shapes — an accepted recipient
 *    list and an absent rule with its target — and assert the parsed JSON body
 *    of the one `POST /api/v1/alert-rules` each one sends, the absent rule's
 *    body in full.
 *
 * The recipient check itself pins a direction rather than a format, because the
 * server is the authority. `app.schemas.common.validate_email_address` — the
 * validator behind `AlertRecipient` — waives email-validator's reserved-domain
 * and period rules, so the API accepts `ops@mail`, `root@localhost` and
 * `alerts@fleetview.local` (plan 0.4.7 seeds the local stack on
 * `fleetview.local`). A client pattern that required a period in the domain
 * refused those addresses before any request left the browser, which made a
 * recipient list the API takes unsaveable from this form. So the cases below
 * assert both halves of that rule: an address list the API accepts is
 * submitted verbatim in `channel_config.recipients`, and a malformed address is
 * refused in the browser with the field's own sentence and no request at all.
 *
 * What is deliberately not asserted: that the client refuses everything the
 * server refuses. It does not — a value that slips past this shape check earns
 * the server's `422`, which lands on the field that owns it. The last cases
 * cover that path for both `details` shapes the backend's envelope can carry.
 *
 * Determinism (plan 0.14.2): each case installs its own fetch stub from
 * `test/render.tsx` and renders through `renderWithProviders`, so no query
 * cache, route entry or handler table outlives it; the stub builds a real
 * `Response`, so `api/client.ts`'s own reader runs, and nothing reaches the
 * network. The refusal cases install an empty handler map, whose request
 * function records the call and throws, so an accidental request is both
 * counted and named rather than silently answered.
 */
import { act, fireEvent, screen, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { Mock } from 'vitest';

import type { AlertRule, AlertRuleCreateRequest } from '../../api/types';
import { createFetchStub, renderWithProviders } from '../../test/render';
import type { FetchCall, FetchStubHandlers, StubResponse } from '../../test/render';
import type { FetchStub } from '../../test/render';
import { RuleEditor } from './RuleEditor';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** The handler key and path pattern the create endpoint answers on (plan 0.7.3). */
const CREATE_HANDLER_KEY = 'POST /api/v1/alert-rules';
const CREATE_PATH_PATTERN = '/api/v1/alert-rules';

/** The dialog's accessible name in create mode: `Modal` names itself by its title. */
const CREATE_DIALOG_NAME = 'Create alert rule';

/** The labels of the controls the cases drive, exactly as the fields render them. */
const NAME_LABEL = 'Name';
const METRIC_LABEL = 'Metric';
const COMPARISON_LABEL = 'Comparison';
const THRESHOLD_LABEL = 'Threshold';
const BREACHES_LABEL = 'Consecutive breaches';
const SEVERITY_LABEL = 'Severity';
const CHANNELS_LABEL = 'Channels';
const RECIPIENTS_LABEL = 'Recipients';
const REPEAT_LABEL = 'Repeat interval';
const TARGET_LABEL = 'Target';
const SAVE_LABEL = 'Save rule';

/** The option values the metric, comparison and channel selects are driven by. */
const CPU_METRIC = 'cpu.usage_total';
const PROCESS_METRIC = 'process.present';
const COMPARISON_GT = 'gt';
const CHANNEL_EMAIL = 'email';
const CHANNEL_SLACK = 'slack';

/** The values every case types into the rule's scalar fields. */
const RULE_NAME = 'CPU high';
const THRESHOLD_VALUE = '90';
const BREACHES_VALUE = '2';
const SEVERITY_VALUE = 'critical';
const REPEAT_VALUE = '3600';

/** The process or systemd unit an `absent` rule watches (plan 0.4.6). */
const ABSENT_TARGET = 'nginx.service';

/**
 * The field sentences the form shows for its three validation paths. Spelled
 * here rather than imported: the sentence is what the operator reads, so a case
 * that asserts it asserts the copy itself.
 */
const RECIPIENTS_REQUIRED_SENTENCE = 'Enter at least one recipient.';
const RECIPIENTS_INVALID_SENTENCE = 'Every recipient must be a valid email address.';
const TARGET_REQUIRED_SENTENCE = 'Enter a target: a process name or systemd unit.';

/**
 * Addresses `app.schemas.common.validate_email_address` accepts, in the order
 * the case types them: two dotless domains (`ops@mail`, `root@localhost`), the
 * reserved domain the local stack uses, an ordinary address, a tagged address
 * and an internationalised domain — every shape a `hostname.label` check would
 * have refused.
 */
const ACCEPTED_RECIPIENTS: readonly string[] = [
  'ops@mail',
  'root@localhost',
  'alerts@fleetview.local',
  'a@b.co',
  'user.name+tag@example.com',
  'user@münchen.de',
];

/** One accepted address, for the cases that need a valid recipient list of one. */
const LOCAL_RECIPIENT = 'alerts@fleetview.local';

/**
 * Addresses the same validator refuses, each for a shape reason the client
 * check can see without the server.
 */
const REFUSED_RECIPIENTS: readonly string[] = [
  'not-an-email',
  'admin@',
  '@fleetview.local',
  'admin@example..com',
  'admin@example.com.',
];

/** The rule row the stub answers with; the handler spells the saved fields itself. */
const SAVED_RULE: AlertRule = {
  id: 7,
  name: 'CPU high',
  metric: 'cpu.usage_total',
  comparison: 'gt',
  threshold: 90,
  unit: '%',
  target: '',
  consecutive_breaches: 2,
  severity: 'critical',
  channels: ['email'],
  channel_config: { recipients: ['ops@mail'] },
  repeat_interval_seconds: 3600,
  enabled: true,
};

/** The server's sentence for a threshold it refused (plan 0.7.2 bounds 0–100). */
const SERVER_THRESHOLD_SENTENCE = 'must be between 0 and 100';

/**
 * The two `details` shapes a `422` can carry. This API's envelope types
 * `details` as a record (`{"error": {"code", "message", "details"}}`), so
 * FastAPI's entry list arrives nested under `detail` rather than as the detail
 * itself, and both have to land on the same control.
 */
const SERVER_DETAIL_SHAPES: readonly {
  readonly shape: string;
  readonly details: Record<string, unknown>;
}[] = [
  { shape: 'a field-keyed detail record', details: { threshold: [SERVER_THRESHOLD_SENTENCE] } },
  {
    shape: 'a FastAPI loc/msg entry list',
    details: { detail: [{ loc: ['body', 'threshold'], msg: SERVER_THRESHOLD_SENTENCE }] },
  },
];

/** The signature of the `onSaved` and `onClose` props. */
type SavedCallback = (rule: AlertRule) => void;
type CloseCallback = () => void;

/* ============================================================================
 * Harness
 * ========================================================================== */

/** The fetch double and the callbacks one case holds. */
interface EditorHarness {
  readonly stub: FetchStub;
  readonly onSaved: Mock<SavedCallback>;
  readonly onClose: Mock<CloseCallback>;
}

afterEach(() => {
  // The stub is installed with `vi.stubGlobal`, so removing it here keeps a later
  // case from answering through this one's handler table.
  vi.unstubAllGlobals();
});

/** Answers `POST /api/v1/alert-rules` with the rule the request body describes. */
function created(call: FetchCall): StubResponse {
  const body = call.body as AlertRuleCreateRequest;
  const rule: AlertRule = {
    ...SAVED_RULE,
    name: body.name,
    threshold: body.threshold,
    channels: body.channels,
    channel_config: body.channel_config ?? null,
  };
  return { status: 201, body: { rule } };
}

/** The handler table a case uses when the save is expected to succeed. */
const CREATED_HANDLERS: FetchStubHandlers = { [CREATE_HANDLER_KEY]: created };

/**
 * Renders the editor in create mode over `handlers`: the create endpoint by
 * default, and an empty handler map for the cases whose whole point is that no
 * request is made — there, an accidental request is recorded and throws.
 */
function mountEditor(handlers: FetchStubHandlers = CREATED_HANDLERS): EditorHarness {
  const stub = createFetchStub(handlers);
  stub.install();
  const onSaved = vi.fn<SavedCallback>();
  const onClose = vi.fn<CloseCallback>();
  renderWithProviders(<RuleEditor open onClose={onClose} onSaved={onSaved} />);
  return { stub, onSaved, onClose };
}

/** Types `value` into the control its label names. */
function setField(label: string, value: string): void {
  fireEvent.change(screen.getByLabelText(label), { target: { value } });
}

/** Fills every field a valid create needs, leaving the channel set as chosen. */
function fillValidFields(channels: string): void {
  setField(NAME_LABEL, RULE_NAME);
  setField(METRIC_LABEL, CPU_METRIC);
  setField(COMPARISON_LABEL, COMPARISON_GT);
  setField(THRESHOLD_LABEL, THRESHOLD_VALUE);
  setField(BREACHES_LABEL, BREACHES_VALUE);
  setField(SEVERITY_LABEL, SEVERITY_VALUE);
  setField(REPEAT_LABEL, REPEAT_VALUE);
  setField(CHANNELS_LABEL, channels);
}

/**
 * Fills the fields an `absent` rule needs. Choosing the `process.present` metric
 * is what flips the comparison to `absent`, hides the threshold and reveals the
 * required target (plan 0.7.2).
 */
function fillAbsentRule(): void {
  setField(NAME_LABEL, RULE_NAME);
  setField(SEVERITY_LABEL, SEVERITY_VALUE);
  setField(REPEAT_LABEL, REPEAT_VALUE);
  setField(METRIC_LABEL, PROCESS_METRIC);
  setField(CHANNELS_LABEL, CHANNEL_SLACK);
}

/** Activates the dialog's submit primitive, which submits the form it belongs to. */
function save(): void {
  fireEvent.click(screen.getByRole('button', { name: SAVE_LABEL }));
}

/**
 * Lets the pending promise chain and one timer turn run, so a request the form
 * was willing to send has already been sent by the next assertion. react-query
 * reaches a mutation's function through its own promise turns, so a synchronous
 * "no request" check would pass whether or not the form tried to send one.
 */
async function settle(): Promise<void> {
  await act(async () => {
    await new Promise((resolve) => {
      setTimeout(resolve, 0);
    });
  });
}

/* ============================================================================
 * Refusals — the client pass blocks the request
 * ========================================================================== */

describe('RuleEditor: a rule the client pass refuses is never sent', () => {
  it('refuses the email channel with no recipient and keeps the dialog open', async () => {
    const { stub, onSaved, onClose } = mountEditor({});

    fillValidFields(CHANNEL_EMAIL);
    save();
    await settle();

    // The claim this case exists for: nothing left the browser.
    expect(stub.calls).toHaveLength(0);
    expect(screen.getByRole('dialog', { name: CREATE_DIALOG_NAME })).toBeInTheDocument();
    expect(screen.getByRole('alert')).toHaveTextContent(RECIPIENTS_REQUIRED_SENTENCE);
    expect(screen.getByLabelText(RECIPIENTS_LABEL)).toHaveAttribute('aria-invalid', 'true');
    expect(onSaved).not.toHaveBeenCalled();
    expect(onClose).not.toHaveBeenCalled();
  });

  it('refuses comparison=absent with no target and keeps the dialog open', async () => {
    const { stub, onSaved, onClose } = mountEditor({});

    fillAbsentRule();
    save();
    await settle();

    // The claim this case exists for: nothing left the browser.
    expect(stub.calls).toHaveLength(0);
    expect(screen.getByRole('dialog', { name: CREATE_DIALOG_NAME })).toBeInTheDocument();
    // An `absent` rule compares presence, so there is no threshold to enter.
    expect(screen.queryByLabelText(THRESHOLD_LABEL)).toBeNull();
    expect(screen.getByRole('alert')).toHaveTextContent(TARGET_REQUIRED_SENTENCE);
    expect(screen.getByLabelText(TARGET_LABEL)).toHaveAttribute('aria-invalid', 'true');
    expect(onSaved).not.toHaveBeenCalled();
    expect(onClose).not.toHaveBeenCalled();
  });
});

/* ============================================================================
 * Submissions — the same shapes, completed, reach the API
 * ========================================================================== */

describe('RuleEditor: an accepted rule is sent with its validated payload', () => {
  it('saves a list of addresses the API accepts, dotless and reserved domains included', async () => {
    const { stub, onSaved, onClose } = mountEditor();

    fillValidFields(CHANNEL_EMAIL);
    setField(RECIPIENTS_LABEL, ACCEPTED_RECIPIENTS.join(', '));
    save();

    await waitFor(() => {
      expect(onSaved).toHaveBeenCalledTimes(1);
    });

    const calls = stub.callsFor('POST', CREATE_PATH_PATTERN);
    expect(calls).toHaveLength(1);
    expect(stub.calls).toHaveLength(1);
    expect(calls[0]?.body).toMatchObject({
      channels: [CHANNEL_EMAIL],
      channel_config: { recipients: [...ACCEPTED_RECIPIENTS] },
    });
    expect(screen.queryByText(RECIPIENTS_INVALID_SENTENCE)).toBeNull();
    expect(screen.queryByRole('alert')).toBeNull();
    expect(onSaved).toHaveBeenCalledWith(
      expect.objectContaining({
        channel_config: { recipients: [...ACCEPTED_RECIPIENTS] },
      }),
    );
    expect(onClose).toHaveBeenCalledTimes(1);
  });

  it('submits an absent rule with its target, the selected channels and the repeat interval', async () => {
    const { stub, onSaved, onClose } = mountEditor();

    fillAbsentRule();
    setField(TARGET_LABEL, ABSENT_TARGET);
    save();

    await waitFor(() => {
      expect(onSaved).toHaveBeenCalledTimes(1);
    });

    const calls = stub.callsFor('POST', CREATE_PATH_PATTERN);
    expect(calls).toHaveLength(1);
    expect(stub.calls).toHaveLength(1);
    // The whole body, so the two refusals above are shown to be validation
    // decisions rather than a form that never submits.
    expect(calls[0]?.body).toEqual({
      name: RULE_NAME,
      metric: PROCESS_METRIC,
      comparison: 'absent',
      threshold: 0,
      unit: '',
      target: ABSENT_TARGET,
      consecutive_breaches: 2,
      severity: SEVERITY_VALUE,
      channels: [CHANNEL_SLACK],
      channel_config: null,
      repeat_interval_seconds: 3600,
      enabled: true,
    });
    expect(onClose).toHaveBeenCalledTimes(1);
  });

  it.each(REFUSED_RECIPIENTS)(
    'refuses the malformed recipient %s in the browser and sends no request',
    async (recipient) => {
      const { stub, onSaved, onClose } = mountEditor({});

      fillValidFields(CHANNEL_EMAIL);
      setField(RECIPIENTS_LABEL, recipient);
      save();
      await settle();

      expect(stub.calls).toHaveLength(0);
      expect(screen.getByText(RECIPIENTS_INVALID_SENTENCE)).toBeInTheDocument();
      expect(screen.getByRole('alert')).toHaveTextContent(RECIPIENTS_INVALID_SENTENCE);
      expect(onSaved).not.toHaveBeenCalled();
      expect(onClose).not.toHaveBeenCalled();
    },
  );
});

/* ============================================================================
 * The server stays the authority
 * ========================================================================== */

describe('RuleEditor: a server 422 lands on the field that owns it', () => {
  it.each(SERVER_DETAIL_SHAPES)(
    'shows the message on the threshold field for $shape',
    async ({ details }) => {
      const { stub, onSaved, onClose } = mountEditor({
        [CREATE_HANDLER_KEY]: () => ({
          status: 422,
          body: { error: { code: 'validation_error', message: 'invalid', details } },
        }),
      });

      fillValidFields(CHANNEL_EMAIL);
      setField(RECIPIENTS_LABEL, LOCAL_RECIPIENT);
      save();

      await waitFor(() => {
        expect(screen.getByRole('alert')).toHaveTextContent(SERVER_THRESHOLD_SENTENCE);
      });

      expect(screen.getByLabelText(THRESHOLD_LABEL)).toHaveAttribute('aria-invalid', 'true');
      expect(screen.getByRole('dialog', { name: CREATE_DIALOG_NAME })).toBeInTheDocument();
      expect(stub.calls).toHaveLength(1);
      expect(onSaved).not.toHaveBeenCalled();
      expect(onClose).not.toHaveBeenCalled();
    },
  );
});

