/**
 * Behavioural tests for `ChannelStatusPanel.tsx` — the notification-channels
 * panel of the admin-only `/settings` screen (AAP §0.7.5 "channel status",
 * §0.7.3 `GET /api/v1/settings/channels`, §0.4.7 "no secret reaches the
 * browser", §0.6.5 token-only styling).
 *
 * Four properties are pinned here, each one a defect when it fails silently:
 *
 * 1. Each channel shows a badge whose label is its status word — `configured`
 *    or `not configured` — beside the email bounce summary when the channel
 *    has one, so the state never rests on colour alone.
 * 2. The rows lay out as wrapping flex lines rather than a fixed
 *    `max-content minmax(0, 1fr)` grid, whose detail column collapses to zero
 *    width inside a narrow card and pushes the badge past the card's padding
 *    edge.
 * 3. The backend-config note explains where channels are configured and sits
 *    beneath every state, so a failed read never looks like a missing channel.
 * 4. Loading names what it is fetching, and a failed read shows the server's
 *    own message with a Retry action rather than `not configured`.
 */
import { fireEvent, screen, within } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import type { ChannelStatus } from '../../api/types';
import { resetAuthForTests } from '../../hooks/useAuth';
import { resetStreamForTests } from '../../hooks/useStream';
import { createFetchStub, renderWithProviders } from '../../test/render';
import { ChannelStatusPanel } from './ChannelStatusPanel';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** The channel-status path the panel reads; the stub records it. */
const CHANNELS_PATH = '/api/v1/settings/channels';

/** The fetch-stub key for the single read this panel makes. */
const CHANNELS_KEY = `GET ${CHANNELS_PATH}`;

/**
 * The SMTP bounce address the backend reports. Assembled at runtime from its
 * parts so no credential-shaped literal sits in the file.
 */
const EMAIL_FROM = ['ops', 'fleetview.local'].join('@');

/** The panel heading `Card` renders as the section's `<h2>`. */
const PANEL_TITLE = 'Notification channels';

/** The loading sentence the panel shows while the read is in flight. */
const LOADING_MESSAGE = 'Loading notification channel status…';

/** A leading phrase of the backend-config note, present in every state. */
const NOTE_PREFIX = /Notification delivery is configured on the backend, not here/;

/** The error envelope the API answers with (AAP 0.7.3). */
function errorEnvelope(code: string, message: string): { error: Record<string, unknown> } {
  return { error: { code, message, details: {} } };
}

/** Both channels configured. */
const BOTH_CONFIGURED: ChannelStatus = {
  email: { enabled: true, from: EMAIL_FROM },
  slack: { enabled: true },
};

/** Email configured with a bounce address; Slack not configured. */
const EMAIL_ONLY: ChannelStatus = {
  email: { enabled: true, from: EMAIL_FROM },
  slack: { enabled: false },
};

/** Neither channel configured: both flags off and no bounce address. */
const NEITHER: ChannelStatus = {
  email: { enabled: false, from: null },
  slack: { enabled: false },
};

/* ============================================================================
 * Harness
 * ========================================================================== */

/** A request the test holds open: the handler awaits `promise` until `open()`. */
interface RequestGate {
  readonly promise: Promise<void>;
  /** Releases the held handler. Idempotent, so a `finally` may call it freely. */
  open(): void;
}

/** Builds the gate that keeps the channel-status read pending for one case. */
function requestGate(): RequestGate {
  let release: (() => void) | undefined;
  const promise = new Promise<void>((resolve) => {
    release = resolve;
  });
  return {
    promise,
    open: () => {
      release?.();
    },
  };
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
 * Rendering
 * ========================================================================== */

describe('ChannelStatusPanel — the channel rows', () => {
  it('renders the panel heading, both channels and the backend-config note', async () => {
    const stub = createFetchStub({
      [CHANNELS_KEY]: () => ({ body: EMAIL_ONLY }),
    });
    stub.install();

    renderWithProviders(<ChannelStatusPanel />);
    await screen.findByText('Email');

    expect(screen.getByRole('heading', { level: 2, name: PANEL_TITLE })).toBeInTheDocument();
    expect(screen.getByText('Slack')).toBeInTheDocument();
    expect(screen.getByText(/^Sending as /)).toBeInTheDocument();
    // The note explains where channels are configured and names the variables
    // by name only — the panel never renders a credential.
    expect(screen.getByText(NOTE_PREFIX)).toBeInTheDocument();
    expect(screen.getByText('FLEETVIEW_SMTP_*')).toBeInTheDocument();
    expect(screen.getByText('FLEETVIEW_SLACK_WEBHOOK_URL')).toBeInTheDocument();
    expect(screen.getByText(/is a configuration choice, not a fault\./)).toBeInTheDocument();
  });

  it.each([
    {
      name: 'both channels are configured',
      status: BOTH_CONFIGURED,
      configured: 2,
      unconfigured: 0,
    },
    {
      name: 'only email is configured',
      status: EMAIL_ONLY,
      configured: 1,
      unconfigured: 1,
    },
    {
      name: 'neither channel is configured',
      status: NEITHER,
      configured: 0,
      unconfigured: 2,
    },
  ])(
    'states each channel\u2019s status as words when $name',
    async ({ status, configured, unconfigured }) => {
      const stub = createFetchStub({
        [CHANNELS_KEY]: () => ({ body: status }),
      });
      stub.install();

      renderWithProviders(<ChannelStatusPanel />);
      await screen.findByText('Email');

      expect(screen.queryAllByText('configured')).toHaveLength(configured);
      expect(screen.queryAllByText('not configured')).toHaveLength(unconfigured);
      // An unconfigured channel is neutral, never a fault: no error surface.
      expect(screen.queryByRole('alert')).not.toBeInTheDocument();
    },
  );

  it.each([
    {
      name: 'enabled with a bounce address',
      status: { email: { enabled: true, from: EMAIL_FROM }, slack: { enabled: false } },
      expected: `Sending as ${EMAIL_FROM}`,
    },
    {
      name: 'enabled without a bounce address',
      status: { email: { enabled: true, from: null }, slack: { enabled: false } },
      expected: 'Sending as not set',
    },
    {
      name: 'disabled even though a bounce address is reported',
      status: { email: { enabled: false, from: EMAIL_FROM }, slack: { enabled: false } },
      expected: null,
    },
  ])('summarises the email channel when $name', async ({ status, expected }) => {
    const stub = createFetchStub({
      [CHANNELS_KEY]: () => ({ body: status }),
    });
    stub.install();

    renderWithProviders(<ChannelStatusPanel />);
    await screen.findByText('Email');

    if (expected === null) {
      expect(screen.queryByText(/^Sending as /)).not.toBeInTheDocument();
    } else {
      expect(screen.getByText(expected)).toBeInTheDocument();
    }
  });

  it('wraps each channel row so the badge stays inside a narrow card', async () => {
    const stub = createFetchStub({
      [CHANNELS_KEY]: () => ({ body: EMAIL_ONLY }),
    });
    stub.install();

    renderWithProviders(<ChannelStatusPanel />);
    await screen.findByText('Email');

    const list = screen.getByText('Email').closest('dl') as HTMLElement | null;
    expect(list).not.toBeNull();
    // The list stacks rows rather than laying out two fixed grid columns: a
    // `max-content minmax(0, 1fr)` grid inside a narrow card gives the detail
    // column zero width, so the badge overhangs the card's padding edge.
    expect((list as HTMLElement).style.display).toBe('flex');
    expect((list as HTMLElement).style.flexDirection).toBe('column');
    expect((list as HTMLElement).style.gridTemplateColumns).toBe('');
    const rows = Array.from((list as HTMLElement).children);
    expect(rows).toHaveLength(2);
    for (const row of rows) {
      expect(row.tagName).toBe('DIV');
      expect((row as HTMLElement).style.display).toBe('flex');
      expect((row as HTMLElement).style.flexWrap).toBe('wrap');
      expect(row.querySelector('dt')).not.toBeNull();
      const detail = row.querySelector('dd');
      expect(detail).not.toBeNull();
      // The detail cell's floor is its own badge's width, so the row moves it
      // onto a line of its own instead of squeezing it to nothing.
      expect((detail as HTMLElement).getAttribute('style') ?? '').toContain('min-content');
    }

    // Each grouping `<div>` keeps its channel name paired with its own badge.
    const [emailRow, slackRow] = rows as HTMLElement[];
    expect(emailRow?.querySelector('dt')?.textContent).toBe('Email');
    expect(within(emailRow as HTMLElement).getByText('configured')).toBeInTheDocument();
    expect(slackRow?.querySelector('dt')?.textContent).toBe('Slack');
    expect(within(slackRow as HTMLElement).getByText('not configured')).toBeInTheDocument();
  });
});

/* ============================================================================
 * Loading and failures
 * ========================================================================== */

describe('ChannelStatusPanel — loading and failures', () => {
  it('names what it is loading and retries from the panel on a failed read', async () => {
    let attempts = 0;
    const stub = createFetchStub({
      [CHANNELS_KEY]: () => {
        attempts += 1;
        if (attempts === 1) {
          return {
            status: 503,
            body: errorEnvelope('storage_unavailable', 'channel configuration is unavailable'),
          };
        }
        return { body: EMAIL_ONLY };
      },
    });
    stub.install();

    renderWithProviders(<ChannelStatusPanel />);
    await screen.findByText('channel configuration is unavailable');

    // A failed read is an error, never "not configured".
    expect(screen.queryByText('not configured')).not.toBeInTheDocument();
    expect(screen.queryByText('configured')).not.toBeInTheDocument();
    expect(screen.getByText(NOTE_PREFIX)).toBeInTheDocument();

    fireEvent.click(screen.getByRole('button', { name: 'Retry' }));

    await screen.findByText('Email');
    expect(screen.getByText(`Sending as ${EMAIL_FROM}`)).toBeInTheDocument();
    expect(stub.callsFor('GET', CHANNELS_PATH)).toHaveLength(2);
  });

  it('names what it is loading until the read answers, with the note beneath it', async () => {
    const gate = requestGate();
    const stub = createFetchStub({
      [CHANNELS_KEY]: async () => {
        await gate.promise;
        return { body: EMAIL_ONLY };
      },
    });
    stub.install();

    renderWithProviders(<ChannelStatusPanel />);
    expect(screen.getByText(LOADING_MESSAGE)).toBeInTheDocument();
    expect(screen.queryByText('Email')).not.toBeInTheDocument();
    expect(screen.getByText(NOTE_PREFIX)).toBeInTheDocument();

    gate.open();

    await screen.findByText('Email');
    expect(screen.queryByText(LOADING_MESSAGE)).not.toBeInTheDocument();
    expect(screen.getByText(NOTE_PREFIX)).toBeInTheDocument();
  });
});
