/**
 * Behavioural tests for the alert rule editor's recipient check
 * (`RuleEditor.tsx`) — the FRONTEND×API seam of plan 0.7.2's validation rule
 * ("recipient lists are validated email addresses") and 0.14.2's component-test
 * requirement for screens that perform an action.
 *
 * The seam the cases pin is a direction, not a format: the server is the
 * authority. `app.schemas.common.validate_email_address` — the validator behind
 * `AlertRecipient` — waives email-validator's reserved-domain and period rules,
 * so the API accepts `ops@mail`, `root@localhost` and `alerts@fleetview.local`
 * (plan 0.4.7 seeds the local stack on `fleetview.local`). A client pattern that
 * required a period in the domain refused those addresses before any request
 * left the browser, which made a recipient list the API takes unsaveable from
 * this form. So the cases below assert both halves of the rule:
 *
 * 1. An address list the API accepts — dotless domains and reserved domains
 *    included — is submitted verbatim in `channel_config.recipients` of
 *    `POST /api/v1/alert-rules`, with no field message and no blocked save.
 * 2. A malformed recipient is still caught in the browser with the field's own
 *    sentence, and no request is issued at all.
 *
 * What is deliberately not asserted: that the client refuses everything the
 * server refuses. It does not, and the file's docstring says so — a value that
 * slips past this shape check earns the server's `422`, which lands on the
 * recipients field.
 *
 * Determinism (plan 0.14.2): each case installs its own fetch stub from
 * `test/render.tsx` and renders through `renderWithProviders`, so no query
 * cache, route entry or handler table outlives it; the stub builds a real
 * `Response`, so `api/client.ts`'s own reader runs, and nothing reaches the
 * network.
 */
import { fireEvent, screen, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { Mock } from 'vitest';

import type { AlertRule, AlertRuleCreateRequest } from '../../api/types';
import { createFetchStub, renderWithProviders } from '../../test/render';
import type { FetchCall, FetchStub, StubResponse } from '../../test/render';
import { RuleEditor } from './RuleEditor';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** The handler key and path pattern the create endpoint answers on (plan 0.7.3). */
const CREATE_HANDLER_KEY = 'POST /api/v1/alert-rules';
const CREATE_PATH_PATTERN = '/api/v1/alert-rules';

/** The labels the case types into, and the primitive that submits the form. */
const NAME_LABEL = 'Name';
const THRESHOLD_LABEL = 'Threshold';
const CHANNELS_LABEL = 'Channels';
const RECIPIENTS_LABEL = 'Recipients';
const SAVE_LABEL = 'Save rule';

/** The channel selection that reveals the recipients control. */
const EMAIL_CHANNEL = 'email';

/** The field sentence a recipient the shape check refuses earns. */
const RECIPIENT_FIELD_SENTENCE = 'Every recipient must be a valid email address.';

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
  name: 'CPU hot',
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

/** Renders the editor in create mode over a stubbed create endpoint. */
function mountEditor(): EditorHarness {
  const stub = createFetchStub({ [CREATE_HANDLER_KEY]: created });
  stub.install();
  const onSaved = vi.fn<SavedCallback>();
  const onClose = vi.fn<CloseCallback>();
  renderWithProviders(<RuleEditor open onClose={onClose} onSaved={onSaved} />);
  return { stub, onSaved, onClose };
}

/** Fills the form the way an operator does, with `recipients` in the address box. */
function fillRule(recipients: string): void {
  fireEvent.change(screen.getByLabelText(NAME_LABEL), { target: { value: 'CPU hot' } });
  fireEvent.change(screen.getByLabelText(THRESHOLD_LABEL), { target: { value: '90' } });
  fireEvent.change(screen.getByLabelText(CHANNELS_LABEL), { target: { value: EMAIL_CHANNEL } });
  fireEvent.change(screen.getByLabelText(RECIPIENTS_LABEL), { target: { value: recipients } });
}

/** Activates the dialog's submit primitive, which is associated with the form. */
function save(): void {
  const button = screen.getByRole('button', { name: SAVE_LABEL });
  const form = (button as HTMLButtonElement).form;
  fireEvent.submit(form ?? button);
}

/* ============================================================================
 * Seam behaviour
 * ========================================================================== */

describe('RuleEditor: the recipient check follows the server rule', () => {
  it('saves a list of addresses the API accepts, dotless and reserved domains included', async () => {
    const { stub, onSaved, onClose } = mountEditor();

    fillRule(ACCEPTED_RECIPIENTS.join(', '));
    save();

    await waitFor(() => {
      expect(onSaved).toHaveBeenCalledTimes(1);
    });

    const calls = stub.callsFor('POST', CREATE_PATH_PATTERN);
    expect(calls).toHaveLength(1);
    expect(stub.calls).toHaveLength(1);
    expect(calls[0]?.body).toMatchObject({
      channels: ['email'],
      channel_config: { recipients: [...ACCEPTED_RECIPIENTS] },
    });
    expect(screen.queryByText(RECIPIENT_FIELD_SENTENCE)).toBeNull();
    expect(screen.queryByRole('alert')).toBeNull();
    expect(onSaved).toHaveBeenCalledWith(
      expect.objectContaining({
        channel_config: { recipients: [...ACCEPTED_RECIPIENTS] },
      }),
    );
    expect(onClose).toHaveBeenCalledTimes(1);
  });

  it.each(REFUSED_RECIPIENTS)(
    'refuses the malformed recipient %s in the browser and sends no request',
    (recipient) => {
      const { stub, onSaved, onClose } = mountEditor();

      fillRule(recipient);
      save();

      expect(screen.getByText(RECIPIENT_FIELD_SENTENCE)).toBeInTheDocument();
      expect(screen.getByRole('alert')).toHaveTextContent(RECIPIENT_FIELD_SENTENCE);
      expect(stub.calls).toHaveLength(0);
      expect(onSaved).not.toHaveBeenCalled();
      expect(onClose).not.toHaveBeenCalled();
    },
  );
});
