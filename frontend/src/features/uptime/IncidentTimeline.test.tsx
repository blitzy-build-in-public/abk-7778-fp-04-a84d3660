/**
 * Behavioural tests for the incident timeline panel
 * (`frontend/src/features/uptime/IncidentTimeline.tsx`; AAP 0.7.5 Uptime & SLA,
 * 0.6.2 StatusBadge, 0.6.3 state tokens, 0.14.2 deterministic component tests).
 *
 * The panel is the one place the four tones of `StatusBadge` meet in a single
 * row, so what is asserted here is the contract the finding on this panel asks
 * for: every kind is drawn as a badge filled in the tone its meaning earns —
 * the same critical/success/warning/neutral fills every other status surface
 * uses — rather than as the one muted grey label every kind used to share.
 *
 * Four rules the cases pin:
 *
 * 1. Each of the seven kinds renders a `StatusBadge` carrying its own wording,
 *    filled from the tone map: a host going down, an alert firing and a failed
 *    deployment are critical; a host coming back and an alert resolving are
 *    `up`; an acknowledgement is `warning`; a silenced alert is `neutral`. The
 *    badge stays non-interactive — no role, tabindex or click handler.
 * 2. A kind the bundle does not know still renders: its label is humanised
 *    (`some_new_kind` → `Some new kind`) and its tone is neutral, so a backend
 *    newer than the bundle cannot produce an uncoloured or missing row.
 * 3. A host-down summary that still carries a raw controlled reason token
 *    (`app.services.uptime.OPEN_REASONS`, the shape `"{host} went down
 *    ({reason})"`) is humanised on screen — `(silence)` reads `(stopped
 *    reporting)` — while a plain word that names no reason and an alert's
 *    parenthesised target (`(/)`, `(nginx.service)`, `(CPU above 90%)`) are
 *    left exactly as they came. `app/services/sla.py` now words the cause
 *    itself (matching these labels), so the cases exercise the fallback path
 *    for a row that arrives raw.
 * 4. The row's links are unchanged: the host name links to `/hosts/{id}` and an
 *    alert row links to `/alerts?alert={id}`, which `AlertsPage` reads.
 *
 * Determinism (AAP 0.14.2): every case renders through `renderWithProviders`,
 * which supplies a fresh query cache and a `MemoryRouter` for the links, and
 * the fixtures carry fixed timestamps. Nothing reaches the network, no timer is
 * read, and no state outlives a render.
 *
 * Inline declarations are read through `element.style`, as the badge's own
 * tests do: jsdom's CSSOM normalises hex colours to `rgb()`, so the expectation
 * is derived from the `theme.ts` token the component renders.
 */
import { within } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import type { Incident } from '../../api/types';
import { colors } from '../../theme';
import { renderWithProviders } from '../../test/render';
import { IncidentTimeline } from './IncidentTimeline';

/* ============================================================================
 * Fixtures
 * ========================================================================== */

/** The host every fixture row belongs to: a ULID, as `hosts.id` is. */
const HOST_ID = '01JQZX9K3M4N5P6Q7R8S9T0V1W';

/** That host's display name, sent as both `host_name` and its `host` mirror. */
const HOST_NAME = 'sim-host-a';

/** One fixed instant, in the one-hour window the Uptime & SLA page asks for. */
const AT = '2026-05-04T09:52:00.000Z';

/** Builds a timeline row, overriding only what a case is about. */
function incident(fields: Partial<Incident> & Pick<Incident, 'kind'>): Incident {
  return {
    at: AT,
    host_id: HOST_ID,
    host_name: HOST_NAME,
    host: HOST_NAME,
    summary: `${HOST_NAME} went down`,
    alert_id: null,
    ...fields,
  };
}

/** Renders the panel over `incidents` and returns the rendered container. */
function renderTimeline(incidents: readonly Incident[]): HTMLElement {
  const { container } = renderWithProviders(<IncidentTimeline incidents={[...incidents]} />);
  return container;
}

/** The kind badge whose text reads `label`. */
function badgeFor(container: HTMLElement, label: string): HTMLElement {
  return within(container).getByText(label);
}

/** The timeline row the badge for `label` sits in. */
function rowWithBadge(container: HTMLElement, label: string): HTMLElement {
  const row = badgeFor(container, label).closest('li');
  if (row === null) {
    throw new Error(`expected the badge "${label}" to sit inside a list item`);
  }
  return row;
}

/**
 * The `rgb(...)` form jsdom's CSSOM stores a hex token as, derived from the
 * token itself so the expectation follows `theme.ts` rather than repeating it.
 */
function rgbOf(hex: string): string {
  const value = hex.replace('#', '');
  const red = Number.parseInt(value.slice(0, 2), 16);
  const green = Number.parseInt(value.slice(2, 4), 16);
  const blue = Number.parseInt(value.slice(4, 6), 16);
  return `rgb(${red}, ${green}, ${blue})`;
}

/* ============================================================================
 * Kind tone map — the fills AAP 0.6.3 assigns to the four tones
 * ========================================================================== */

/**
 * Every kind the backend emits today, with the label it renders and the fill
 * its tone resolves to. Listed one row per kind so a kind left out of the tone
 * map, or given the wrong tone, fails here rather than on screen.
 */
const KIND_FILLS: readonly { kind: string; label: string; fill: string }[] = [
  { kind: 'host_down', label: 'Host down', fill: colors.critical },
  { kind: 'host_up', label: 'Host up', fill: colors.success },
  { kind: 'alert_firing', label: 'Alert firing', fill: colors.critical },
  { kind: 'alert_acknowledged', label: 'Alert acknowledged', fill: colors.warning },
  { kind: 'alert_resolved', label: 'Alert resolved', fill: colors.success },
  { kind: 'alert_silenced', label: 'Alert silenced', fill: colors.neutral },
  { kind: 'deployment_failed', label: 'Deployment failed', fill: colors.critical },
];

/* ============================================================================
 * Cases — kind badges
 * ========================================================================== */

describe('IncidentTimeline — a kind is a toned badge', () => {
  it('fills each kind with its tone from the theme and keeps its wording', () => {
    const container = renderTimeline(KIND_FILLS.map(({ kind }) => incident({ kind })));

    const fills: string[] = [];
    for (const { kind, label, fill } of KIND_FILLS) {
      const badge = badgeFor(container, label);

      // The badge is the primitive's own span, filled with the tone's token —
      // this is what makes the kinds distinguishable instead of one grey label.
      expect(badge.tagName, `element of ${kind}`).toBe('SPAN');
      expect(badge.style.backgroundColor, `tone fill of ${kind}`).toBe(rgbOf(fill));
      fills.push(badge.style.backgroundColor);
    }

    // Four distinct fills across the seven kinds: critical, success, warning
    // and neutral all appear, so no two tones collapse into one colour.
    expect(new Set(fills).size, 'distinct tone fills').toBe(4);
  });

  it('draws the badge non-interactive: no role, tabindex or click handler', () => {
    const container = renderTimeline([incident({ kind: 'alert_acknowledged' })]);
    const badge = within(container).getByText('Alert acknowledged');

    expect(badge.getAttribute('role')).toBeNull();
    expect(badge.getAttribute('tabindex')).toBeNull();
    expect(badge.getAttribute('aria-label')).toBeNull();
    expect(badge.hasAttribute('onclick')).toBe(false);
    expect(badge.tabIndex).toBe(-1);
  });

  it('renders an unrecognised kind neutral with a humanised label', () => {
    const cases: readonly { kind: string; label: string }[] = [
      { kind: 'some_new_kind', label: 'Some new kind' },
      { kind: 'deployment_rolled_back', label: 'Deployment rolled back' },
      { kind: '', label: 'Event' },
    ];

    const container = renderTimeline(cases.map(({ kind }) => incident({ kind })));

    for (const { kind, label } of cases) {
      const badge = badgeFor(container, label);
      expect(badge.style.backgroundColor, `tone fill of kind "${kind}"`).toBe(rgbOf(colors.neutral));
    }
  });
});

/* ============================================================================
 * Cases — humanised summaries
 * ========================================================================== */

describe('IncidentTimeline — the raw reason token is humanised', () => {
  /**
   * A summary in the raw-token host-down shape and the sentence the row must
   * show. The first block is the host-down shape (`app/services/sla.py` now
   * words these causes itself, so a current row arrives already worded and is
   * unchanged by the rewrite); the second is every other shape the API emits,
   * which must pass through untouched — an alert's target is a mount path, a
   * systemd unit or the rule itself.
   */
  const SUMMARY_CASES: readonly { summary: string; shown: string }[] = [
    {
      summary: 'sim-host-a went down (silence)',
      shown: 'sim-host-a went down (stopped reporting)',
    },
    {
      summary: 'sim-host-b went down (agent_disconnected)',
      shown: 'sim-host-b went down (agent disconnected)',
    },
    { summary: 'sim-host-c went down (host_down)', shown: 'sim-host-c went down (host down)' },
    {
      summary: 'sim-host-a went down (closed)',
      shown: 'sim-host-a went down (interval closed)',
    },
    {
      summary: 'sim-host-a went down (auth_failed)',
      shown: 'sim-host-a went down (authentication failed)',
    },
    {
      summary: 'sim-host-a went down (custom_reason)',
      shown: 'sim-host-a went down (custom reason)',
    },
    // A plain word in the trailing parenthetical names no controlled reason, so
    // it is content rather than a code and stays as the backend wrote it.
    { summary: 'sim-host-a went down (disk)', shown: 'sim-host-a went down (disk)' },
    // No parenthetical at all: the row is a complete sentence already.
    { summary: 'sim-host-a went down', shown: 'sim-host-a went down' },
    // Alert summaries end with their target in parentheses — a mount path, a
    // unit name, or the rule's own wording. None of them may be rewritten.
    {
      summary: 'CPU above 90% firing on sim-host-a (/)',
      shown: 'CPU above 90% firing on sim-host-a (/)',
    },
    {
      summary: 'Process nginx absent firing on sim-host-a (nginx.service)',
      shown: 'Process nginx absent firing on sim-host-a (nginx.service)',
    },
    {
      summary: 'Disk usage high firing on sim-host-a (/var)',
      shown: 'Disk usage high firing on sim-host-a (/var)',
    },
    {
      summary: 'Memory above 95% firing on sim-host-a (Memory above 95%)',
      shown: 'Memory above 95% firing on sim-host-a (Memory above 95%)',
    },
    { summary: 'Host web-1 stopped reporting', shown: 'Host web-1 stopped reporting' },
    { summary: 'sim-host-a came back up', shown: 'sim-host-a came back up' },
    {
      summary: 'Deployment of api failed on sim-host-a',
      shown: 'Deployment of api failed on sim-host-a',
    },
  ];

  it('rewrites a host-down reason and leaves every other summary verbatim', () => {
    const container = renderTimeline(
      SUMMARY_CASES.map(({ summary }) => incident({ kind: 'host_down', summary })),
    );

    for (const { summary, shown } of SUMMARY_CASES) {
      // The row renders the sentence and nothing else in that span, so an exact
      // match proves the whole summary, not just a fragment of it.
      expect(within(container).getByText(shown), `rendering of "${summary}"`).toBeInTheDocument();
    }

    // The raw tokens themselves are gone from the screen.
    expect(within(container).queryByText('(silence)', { exact: false })).toBeNull();
    expect(within(container).queryByText('(agent_disconnected)', { exact: false })).toBeNull();
  });
});

/* ============================================================================
 * Cases — links
 * ========================================================================== */

describe('IncidentTimeline — host and alert links', () => {
  it('links the host to its route and an alert row to its alert, and neither when absent', () => {
    const container = renderTimeline([
      incident({
        kind: 'alert_firing',
        summary: 'CPU above 90% firing on sim-host-a',
        alert_id: 42,
      }),
      incident({ kind: 'host_down', summary: 'sim-host-a went down (silence)' }),
      incident({
        kind: 'host_up',
        host_id: null,
        host_name: 'web-2',
        host: 'web-2',
        summary: 'web-2 came back up',
      }),
    ]);

    // The alert row: the host link and the alert link, both with their routes.
    const alertRow = rowWithBadge(container, 'Alert firing');
    const hostLink = within(alertRow).getByRole('link', { name: HOST_NAME });
    expect(hostLink).toHaveAttribute('href', `/hosts/${HOST_ID}`);
    const alertLink = within(alertRow).getByRole('link', { name: 'View alert #42' });
    expect(alertLink).toHaveAttribute('href', '/alerts?alert=42');

    // A row that came from a status change has the host link and no alert link.
    const downRow = rowWithBadge(container, 'Host down');
    expect(within(downRow).getByRole('link', { name: HOST_NAME })).toHaveAttribute(
      'href',
      `/hosts/${HOST_ID}`,
    );
    expect(within(downRow).queryByRole('link', { name: /View alert/ })).toBeNull();

    // A row with no host id shows the host name as text instead of a dead link.
    const upRow = rowWithBadge(container, 'Host up');
    expect(within(upRow).getByText('web-2')).toBeInTheDocument();
    expect(within(upRow).queryByRole('link')).toBeNull();
  });

  it('keeps the row order newest first with the badge, summary and links in one row', () => {
    const container = renderTimeline([
      incident({
        kind: 'host_up',
        at: '2026-05-04T09:53:00.000Z',
        summary: 'sim-host-a came back up',
      }),
      incident({
        kind: 'host_down',
        at: '2026-05-04T09:52:00.000Z',
        summary: 'sim-host-a went down (silence)',
      }),
    ]);

    const rows = within(container).getAllByRole('listitem');
    expect(rows).toHaveLength(2);
    expect(rows[0]).toHaveTextContent('Host up');
    expect(rows[0]).toHaveTextContent('sim-host-a came back up');
    expect(rows[1]).toHaveTextContent('Host down');
    expect(rows[1]).toHaveTextContent('sim-host-a went down (stopped reporting)');
  });
});
