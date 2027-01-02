/**
 * Layout and wording tests for the fleet summary cards (AAP 0.6.3, 0.6.5,
 * 0.7.5, 0.14.2).
 *
 * Three properties of the row are asserted here, each of them one the rendered
 * screen got wrong:
 *
 * - Both card groups are one equal-column grid. A wrapping flex row sized every
 *   card to its content and let the sixth host card take a row of its own; a
 *   256 px column floor (`space[8] * 4`) then wrapped the six status cards 4+2
 *   at the 1280 px dashboard width. The floor is now the larger of
 *   `space[8] * 2.5` (160 px, the narrowest card that holds a heading with its
 *   badge beneath it) and a sixth of the row after its five `space[3]` gutters,
 *   so six tracks are the cap: the six status cards share one row from 1280 px
 *   up, and both groups keep identical tracks while the row fills the column.
 *   `auto-fill` rather than `auto-fit` keeps the two alert cards on the same
 *   tracks as the host cards above them instead of stretching them across the
 *   whole row.
 * - Every card has one structure — heading, badge on its own line in the card
 *   body, count — so a badge can never wrap a heading in the header and leave
 *   the row's cards ragged.
 * - The `auth_failed` status is spelled as the sentence it stands for. It is an
 *   internal token and both the card heading and the badge read it, so neither
 *   may show `auth_failed`.
 *
 * Inline declarations are read through `element.style`, as `HostTable.test.tsx`
 * does. jsdom's CSSOM normalises the value it stores: `calc(64px * 2.5)` becomes
 * `160px` and `calc((100% - calc(12px * 5)) / 6)` becomes `16.6667% - 10px`, so
 * the expectation below is that normalised form, derived from the `space` token
 * rather than copied from the component's string.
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
 * The terms of the column floor, each resolved from the `space` tokens so this
 * expectation follows `theme.ts` rather than repeating its values: `space[8]`
 * times 2.5 is the narrowest card that holds a heading with its badge beneath
 * it, and the share is one sixth of the row after its five `space[3]` gutters.
 */
const SIX_TRACK_FLOOR_PX = Number.parseFloat(space[8]) * 2.5;
const SIX_TRACK_SHARE_PERCENT = Number((100 / 6).toFixed(4));
const SIX_TRACK_GUTTER_PX = Number.parseFloat(space[3]) * 5;

/**
 * The track declaration both groups must carry, in the form jsdom stores it:
 * six equal tracks at most, each at least the 160 px card floor, so the six
 * status cards share one row once six of those tracks fit the content column.
 */
const EQUAL_COLUMN_TRACKS =
  `repeat(auto-fill, minmax(max(${SIX_TRACK_FLOOR_PX}px, ` +
  `${SIX_TRACK_SHARE_PERCENT}% - ${SIX_TRACK_GUTTER_PX / 6}px), 1fr))`;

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

describe('FleetSummaryCards card structure', () => {
  it('renders the status badge inside the card body rather than the header', () => {
    renderWithProviders(<FleetSummaryCards hosts={[host('a', 'up')]} alerts={[]} />);

    const card = screen.getByRole('region', { name: 'up' });
    const badge = within(card).getByText('up', { selector: 'span' });
    const header = card.querySelector('header');

    // The heading is the card's own `<h2>` in the header and still names the
    // region; the badge sits beneath it in the card body, so it can never wrap
    // the header and make one card taller than its neighbours.
    expect(header).not.toBeNull();
    expect(header).not.toContainElement(badge);
    expect(card).toContainElement(badge);
    expect(within(card).getByRole('heading', { level: 2 })).toHaveTextContent('up');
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
