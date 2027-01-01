/**
 * Behavioural tests for the per-host override dialog (`OverrideEditor.tsx`) —
 * the FRONTEND×API seam of plan 0.7.2's nullable override columns, plan 0.7.3's
 * `PUT /alert-rules/{id}/overrides/{host_id}` and plan 0.7.5's "effective
 * thresholds per host" preview.
 *
 * The defect these cases pin: the API accepts and stores a `target` on any
 * rule and the evaluator applies an override's target whatever the metric, so
 * a threshold rule's override can carry a target (the seeded disk rule's
 * `sim-host-a` override is `/mnt/data`). The dialog must therefore show that
 * stored target in an editable field, name it in the effective preview and send
 * it back unchanged on save — while an empty field still means inherit (`null`),
 * and a threshold rule with no target in effect keeps the preview line it had:
 * threshold, breaches and enabled only.
 *
 * The two behaviours that already existed are pinned alongside: a threshold
 * rule with a rule-level target shows it in the preview when the override
 * inherits (the empty field sends `null`), and an `absent` rule's process
 * target round-trips through the field and the `PUT`.
 *
 * The dialog title names the rule as well as the host it overrides — an
 * operator opening it from the rules table reads which rule the override tunes
 * — and names only the rule when the fleet list holds no host to pick.
 *
 * Determinism (plan 0.14.2): each case installs its own fetch stub from
 * `test/render.tsx` and renders through `renderWithProviders`, so no query
 * cache or handler table outlives it; the stub builds a real `Response`, so
 * `api/client.ts`'s own reader runs, and nothing reaches the network.
 */
import { fireEvent, screen, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { Mock } from 'vitest';

import type {
  AlertRule,
  AlertRuleOverride,
  AlertRuleOverridePutRequest,
  AlertRuleWithOverrides,
} from '../../api/types';
import { createFetchStub, renderWithProviders } from '../../test/render';
import type { FetchCall, FetchStub, FetchStubHandlers, StubResponse } from '../../test/render';
import { OverrideEditor } from './OverrideEditor';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** The handler key and path pattern the override upsert answers on (plan 0.7.3). */
const PUT_HANDLER_KEY = 'PUT /api/v1/alert-rules/:id/overrides/:host_id';

/** The two fleet hosts the dialog offers. */
const HOST_A_ID = '01JQZ3H8N0SIMHOSTAXXXXXXXX';
const HOST_A_NAME = 'sim-host-a';
const HOST_B_ID = '01JQZ3H8N0SIMHOSTBYYYYYYYY';
const HOST_B_NAME = 'sim-host-b';

/** One fleet row as the screen passes it from its single `useHosts()` query. */
type HostOption = { id: string; name: string };

/** The fleet list the screen passes from its single `useHosts()` query. */
const HOSTS: readonly HostOption[] = [
  { id: HOST_A_ID, name: HOST_A_NAME },
  { id: HOST_B_ID, name: HOST_B_NAME },
];

/** The rule-level target a disk rule can carry: its configured mount path. */
const RULE_TARGET = '/var/lib/docker';

/** The per-host override target the seeded disk rule's `sim-host-a` row carries. */
const OVERRIDE_TARGET = '/mnt/data';

/** A percentage threshold rule whose rule-level target is the disk's mount path. */
const DISK_RULE: AlertRule = {
  id: 5,
  name: 'Disk /var/lib/docker above 80%',
  metric: 'disk.used_percent',
  comparison: 'gt',
  threshold: 80,
  unit: '%',
  target: RULE_TARGET,
  consecutive_breaches: 2,
  severity: 'critical',
  channels: [],
  channel_config: null,
  repeat_interval_seconds: 3600,
  enabled: true,
};

/** The same threshold rule with no rule-level target: the ordinary CPU/memory shape. */
const TARGETLESS_DISK_RULE: AlertRule = { ...DISK_RULE, target: '' };

/** A process-present rule: an `absent` rule requires its rule-level target (plan 0.7.2). */
const PROCESS_RULE: AlertRule = {
  id: 8,
  name: 'Process nginx running',
  metric: 'process.present',
  comparison: 'absent',
  threshold: null,
  unit: '',
  target: 'nginx.service',
  consecutive_breaches: 2,
  severity: 'critical',
  channels: [],
  channel_config: null,
  repeat_interval_seconds: 3600,
  enabled: true,
};

/** The labels of the controls the cases drive, exactly as the fields render them. */
const TARGET_LABEL = 'Target';

/** One dialog button, as its accessible name reads. */
const SAVE_LABEL = 'Save override';

/** The signature of the `onSaved` and `onClose` props. */
type SavedCallback = (message: string) => void;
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

/** One host's override row with every column inheriting unless the case sets it. */
function overrideFor(
  rule: AlertRule,
  hostId: string,
  patch: Partial<AlertRuleOverride> = {},
): AlertRuleOverride {
  return {
    rule_id: rule.id,
    host_id: hostId,
    threshold: null,
    consecutive_breaches: null,
    target: null,
    enabled: null,
    ...patch,
  };
}

/** Answers `PUT /api/v1/alert-rules/{id}/overrides/{host_id}` with the row the body describes. */
function saved(call: FetchCall): StubResponse {
  const body = call.body as AlertRuleOverridePutRequest;
  const segments = call.path.split('/');
  const ruleId = Number(segments[4] ?? '');
  const hostId = segments[6] ?? '';
  return {
    body: {
      override: {
        rule_id: ruleId,
        host_id: hostId,
        threshold: body.threshold ?? null,
        consecutive_breaches: body.consecutive_breaches ?? null,
        target: body.target ?? null,
        enabled: body.enabled ?? null,
      },
    },
  };
}

/** The handler table a case uses when the save is expected to succeed. */
const SAVED_HANDLERS: FetchStubHandlers = { [PUT_HANDLER_KEY]: saved };

/** The path one rule-and-host override is saved on. */
function overridePath(ruleId: number, hostId: string): string {
  return `/api/v1/alert-rules/${String(ruleId)}/overrides/${hostId}`;
}

/**
 * Renders the open dialog over `handlers` for `ruleWithOverrides`. `initialHostId`
 * preselects the host the screen opened the dialog on; `null` leaves the first
 * fleet host preselected, as the screen does. `hosts` is the fleet list the
 * screen passes, overridable to render the dialog with no host to pick.
 */
function mountEditor(
  ruleWithOverrides: AlertRuleWithOverrides,
  initialHostId: string | null = null,
  handlers: FetchStubHandlers = SAVED_HANDLERS,
  hosts: readonly HostOption[] = HOSTS,
): EditorHarness {
  const stub = createFetchStub(handlers);
  stub.install();
  const onSaved = vi.fn<SavedCallback>();
  const onClose = vi.fn<CloseCallback>();
  renderWithProviders(
    <OverrideEditor
      open
      ruleWithOverrides={ruleWithOverrides}
      hosts={[...hosts]}
      initialHostId={initialHostId}
      onClose={onClose}
      onSaved={onSaved}
    />,
  );
  return { stub, onSaved, onClose };
}

/** Types `value` into the Target control. */
function setTarget(value: string): void {
  fireEvent.change(screen.getByLabelText(TARGET_LABEL), { target: { value } });
}

/** Activates the dialog's submit primitive, which submits the form it belongs to. */
function save(): void {
  fireEvent.click(screen.getByRole('button', { name: SAVE_LABEL }));
}

/** The one-line effective preview, read by the sentence it starts with. */
function previewText(hostName: string): string {
  const line = screen.getByText(new RegExp(`^Effective for ${hostName}: `, 'u'));
  return line.textContent ?? '';
}

/* ============================================================================
 * A threshold rule's override carries a target the API accepted
 * ========================================================================== */

describe('OverrideEditor: a threshold rule keeps its per-host target', () => {
  it('shows the stored override target, previews it and sends it back on save', async () => {
    const { stub, onSaved, onClose } = mountEditor(
      {
        rule: DISK_RULE,
        overrides: [overrideFor(DISK_RULE, HOST_A_ID, { target: OVERRIDE_TARGET })],
      },
      HOST_A_ID,
    );

    expect(
      screen.getByRole('dialog', {
        name: `Edit override — ${DISK_RULE.name} on ${HOST_A_NAME}`,
      }),
    ).toBeInTheDocument();

    // The stored target is visible and editable, not blanked and disabled.
    const target = screen.getByLabelText(TARGET_LABEL);
    expect(target).toHaveValue(OVERRIDE_TARGET);
    expect(target).toBeEnabled();

    // The preview names every value in force for the host, the target included.
    expect(previewText(HOST_A_NAME)).toBe(
      `Effective for ${HOST_A_NAME}: threshold 80 %, target ${OVERRIDE_TARGET}, ` +
        '2 consecutive breaches, enabled',
    );

    save();

    await waitFor(() => {
      expect(onSaved).toHaveBeenCalledTimes(1);
    });

    const calls = stub.callsFor('PUT', overridePath(DISK_RULE.id, HOST_A_ID));
    expect(calls).toHaveLength(1);
    expect(stub.calls).toHaveLength(1);
    // The stored target is sent back unchanged; the untouched columns inherit.
    expect(calls[0]?.body).toEqual({
      threshold: null,
      consecutive_breaches: null,
      target: OVERRIDE_TARGET,
      enabled: null,
    });
    expect(onSaved).toHaveBeenCalledWith(`Override for ${HOST_A_NAME} saved`);
    expect(onClose).toHaveBeenCalledTimes(1);
  });

  it('previews the rule-level target when the override inherits it and sends a null target', async () => {
    const { stub, onSaved } = mountEditor(
      { rule: DISK_RULE, overrides: [overrideFor(DISK_RULE, HOST_A_ID)] },
      HOST_A_ID,
    );

    const target = screen.getByLabelText(TARGET_LABEL);
    expect(target).toHaveValue('');
    expect(target).toBeEnabled();

    // The empty field inherits the rule's own target, so the preview names it.
    expect(previewText(HOST_A_NAME)).toBe(
      `Effective for ${HOST_A_NAME}: threshold 80 %, target ${RULE_TARGET}, ` +
        '2 consecutive breaches, enabled',
    );

    save();

    await waitFor(() => {
      expect(onSaved).toHaveBeenCalledTimes(1);
    });

    const calls = stub.callsFor('PUT', overridePath(DISK_RULE.id, HOST_A_ID));
    expect(calls).toHaveLength(1);
    expect(calls[0]?.body).toEqual({
      threshold: null,
      consecutive_breaches: null,
      target: null,
      enabled: null,
    });
  });

  it('lets the operator set a target on a threshold rule override', async () => {
    const { stub, onSaved } = mountEditor({ rule: TARGETLESS_DISK_RULE, overrides: [] });

    setTarget(OVERRIDE_TARGET);

    expect(previewText(HOST_A_NAME)).toBe(
      `Effective for ${HOST_A_NAME}: threshold 80 %, target ${OVERRIDE_TARGET}, ` +
        '2 consecutive breaches, enabled',
    );

    save();

    await waitFor(() => {
      expect(onSaved).toHaveBeenCalledTimes(1);
    });

    const calls = stub.callsFor('PUT', overridePath(TARGETLESS_DISK_RULE.id, HOST_A_ID));
    expect(calls).toHaveLength(1);
    expect(calls[0]?.body).toEqual({
      threshold: null,
      consecutive_breaches: null,
      target: OVERRIDE_TARGET,
      enabled: null,
    });
  });

  it.each([
    { label: 'an empty Target field', typed: '' },
    { label: 'a whitespace-only Target field', typed: '   ' },
  ])(
    'sends a null target and keeps the preview exact for $label with no target in effect',
    async ({ typed }) => {
      const { stub, onSaved } = mountEditor(
        { rule: TARGETLESS_DISK_RULE, overrides: [overrideFor(TARGETLESS_DISK_RULE, HOST_A_ID)] },
        HOST_A_ID,
      );

      setTarget(typed);

      // With no target in effect the preview is the line this dialog always
      // produced: threshold, breaches and enabled, with no target part.
      expect(previewText(HOST_A_NAME)).toBe(
        `Effective for ${HOST_A_NAME}: threshold 80 %, 2 consecutive breaches, enabled`,
      );

      save();

      await waitFor(() => {
        expect(onSaved).toHaveBeenCalledTimes(1);
      });

      const calls = stub.callsFor('PUT', overridePath(TARGETLESS_DISK_RULE.id, HOST_A_ID));
      expect(calls).toHaveLength(1);
      expect(calls[0]?.body).toEqual({
        threshold: null,
        consecutive_breaches: null,
        target: null,
        enabled: null,
      });
    },
  );
});

/* ============================================================================
 * An absent rule's process target round-trips, as it always did
 * ========================================================================== */

describe('OverrideEditor: an absent rule override carries its process target', () => {
  it('shows the stored process target, previews it and sends an edited one', async () => {
    const { stub, onSaved } = mountEditor(
      {
        rule: PROCESS_RULE,
        overrides: [overrideFor(PROCESS_RULE, HOST_A_ID, { target: 'worker' })],
      },
      HOST_A_ID,
    );

    const target = screen.getByLabelText(TARGET_LABEL);
    expect(target).toHaveValue('worker');
    expect(target).toBeEnabled();
    expect(previewText(HOST_A_NAME)).toBe(
      `Effective for ${HOST_A_NAME}: target worker, 2 consecutive breaches, enabled`,
    );

    setTarget('redis.service');
    expect(previewText(HOST_A_NAME)).toBe(
      `Effective for ${HOST_A_NAME}: target redis.service, 2 consecutive breaches, enabled`,
    );

    save();

    await waitFor(() => {
      expect(onSaved).toHaveBeenCalledTimes(1);
    });

    const calls = stub.callsFor('PUT', overridePath(PROCESS_RULE.id, HOST_A_ID));
    expect(calls).toHaveLength(1);
    expect(calls[0]?.body).toEqual({
      threshold: null,
      consecutive_breaches: null,
      target: 'redis.service',
      enabled: null,
    });
  });

  it('previews the rule-level process target when the override has none', async () => {
    const { stub, onSaved } = mountEditor({ rule: PROCESS_RULE, overrides: [] });

    expect(screen.getByLabelText(TARGET_LABEL)).toHaveValue('');
    // An `absent` rule leads with its target and shows no threshold, as before.
    expect(previewText(HOST_A_NAME)).toBe(
      `Effective for ${HOST_A_NAME}: target nginx.service, 2 consecutive breaches, enabled`,
    );

    save();

    await waitFor(() => {
      expect(onSaved).toHaveBeenCalledTimes(1);
    });

    const calls = stub.callsFor('PUT', overridePath(PROCESS_RULE.id, HOST_A_ID));
    expect(calls).toHaveLength(1);
    expect(calls[0]?.body).toEqual({
      threshold: null,
      consecutive_breaches: null,
      target: null,
      enabled: null,
    });
  });
});

/* ============================================================================
 * The dialog title names the rule, and the host once one is selected
 * ========================================================================== */

describe('OverrideEditor: the dialog title names the rule and host', () => {
  it('names only the rule when the fleet list offers no host to override', () => {
    mountEditor({ rule: DISK_RULE, overrides: [] }, null, SAVED_HANDLERS, []);

    expect(
      screen.getByRole('dialog', { name: `Add override — ${DISK_RULE.name}` }),
    ).toBeInTheDocument();
    expect(
      screen.getByText('No hosts are registered yet, so there is nothing to override.'),
    ).toBeInTheDocument();
  });
});
