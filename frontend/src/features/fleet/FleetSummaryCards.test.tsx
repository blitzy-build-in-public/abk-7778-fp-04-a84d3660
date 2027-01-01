/**
 * Layout and wording tests for the fleet summary cards (AAP 0.6.3, 0.6.5,
 * 0.7.5, 0.14.2).
 *
 * Two properties of the row are asserted here, both of them ones the rendered
 * screen got wrong:
 *
 * - Both card groups are one equal-column grid. A wrapping flex row sized every
 *   card to its content (154.6 to 262.9 px at 1280) and let the sixth host card
 *   take a row of its own. `repeat(auto-fill, minmax(calc(space[8] * 4), 1fr))`
 *   gives every card in a row the same width at any viewport, and `auto-fill`
 *   rather than `auto-fit` keeps the two alert cards on the same tracks as the
 *   host cards above them instead of stretching them across the whole row.
 * - The `auth_failed` status is spelled as the sentence it stands for. It is an
 *   internal token and both the card heading and the badge read it, so neither
 *   may show `auth_failed`.
 *
 * Inline declarations are read through `element.style`, as `HostTable.test.tsx`
 * does. jsdom's CSSOM normalises the value it stores, resolving `calc(64px * 4)`
 * to `calc(256px)`, so the expectation below is the normalised form of the floor
 * derived from the `space` token rather than a copy of the component's string.
 */
import { screen, within } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import type { HostStatus, HostSummary } from '../../api/types';
import { renderWithProviders } from '../../test/render';
import { space } from '../../theme';
import { FleetSummaryCards } from './FleetSummaryCards';

/** Accessible names the component gives its two groups. */
const HOSTS_GROUP_LABEL = 'Hosts by status';
const ALERTS_GROUP_LABEL = 'Alerts';

/**
 * The track declaration both groups must carry, in the form jsdom stores it: a
 * column floor of `space[8]` times four (256 px), resolved from the token so
 * this expectation follows `theme.ts` rather than repeating its value.
 */
const EQUAL_COLUMN_TRACKS = `repeat(auto-fill, minmax(calc(${Number.parseFloat(space[8]) * 4}px), 1fr))`;

/**
 * The heading each host status card reads, in `HOST_STATUS_ORDER`: every status
 * keeps the API's own word except `auth_failed`, which is humanised.
 */
const EXPECTED_HOST_HEADINGS = ['up', 'degraded', 'down', 'pending', 'Auth failed', 'disabled'];

/** One `HostSummary` row of `GET /api/v1/hosts`, carrying only what the cards read. */
function host(id: string, status: HostStatus): HostSummary {
  return {
    id,
    name: `host-${id}`,
    status,
    last_report_at: new Date().toISOString(),
    report_interval_seconds: 30,
    clock_offset_ms: 0,
    agent_version: '1.0.0',
    token_last_four: null,
    token_created_at: null,
    token_revoked_at: null,
    open_alerts: 0,
    labels: {},
  };
}

describe('FleetSummaryCards equal-column grid', () => {
  it('lays both card groups out on the same equal-column grid', () => {
    renderWithProviders(
      <FleetSummaryCards hosts={[host('a', 'up'), host('b', 'auth_failed')]} alerts={[]} />,
    );

    // One assertion per group: both carry the one declaration, so an alert card
    // is as wide as the host card above it however many cards a row holds.
    for (const name of [HOSTS_GROUP_LABEL, ALERTS_GROUP_LABEL]) {
      const group = screen.getByRole('group', { name });
      expect(group.style.display, name).toBe('grid');
      expect(group.style.gridTemplateColumns, name).toBe(EQUAL_COLUMN_TRACKS);
      // The gutter is the `space[3]` token, not a length of the component's own.
      expect(group.style.gap, name).toBe(space[3]);
    }
  });
});

describe('FleetSummaryCards status wording', () => {
  it('reads "Auth failed" for the auth_failed card and leaves no raw token on screen', () => {
    const { container } = renderWithProviders(
      <FleetSummaryCards hosts={[host('a', 'auth_failed')]} alerts={[]} />,
    );

    // The card is named by its heading, so the humanised label is what a screen
    // reader announces as well as what the eye reads.
    const card = screen.getByRole('region', { name: 'Auth failed' });
    expect(within(card).getByRole('heading', { level: 2 })).toHaveTextContent('Auth failed');
    // The badge carries the same label; its uppercase is the badge's own
    // `text-transform`, which jsdom does not apply to `textContent`.
    expect(within(card).getByText('Auth failed', { selector: 'span' })).toBeInTheDocument();
    // The host is counted on the card for its own status.
    expect(within(card).getByText('1')).toBeInTheDocument();

    // Every status card reads the label its entry in the map gives it, in the
    // fixed order the row renders them.
    const hostsGroup = screen.getByRole('group', { name: HOSTS_GROUP_LABEL });
    expect(
      within(hostsGroup)
        .getAllByRole('heading', { level: 2 })
        .map((heading) => heading.textContent),
    ).toEqual(EXPECTED_HOST_HEADINGS);

    // Neither the raw token nor an uppercase copy of it reaches the page.
    const pageText = container.textContent ?? '';
    expect(pageText.toLowerCase()).not.toContain('auth_failed');
  });
});
