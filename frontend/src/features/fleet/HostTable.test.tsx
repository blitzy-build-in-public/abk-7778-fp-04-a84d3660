/**
 * Behavioural tests for the host table's open-alert count (AAP 0.6.2, 0.6.3,
 * 0.6.5, 0.7.5, 0.14.2).
 *
 * The open-alert count is the one number in a host row that has to read as a
 * fault the moment the eye lands on it, and it sits on a banded table: `Table`
 * paints even body rows `colors.surface` and odd body rows `colors.bg`, so the
 * same cell is drawn on either dark surface depending on where its host sorts.
 *
 * What is asserted here is the palette rule `theme.ts` documents and
 * `LogViewer`, `StateMessage` and `Field` already follow: a non-zero count
 * paints the readable text tone of its status, `colors.criticalText`, never the
 * status fill `colors.critical` (2.76:1 on `bg` and 2.26:1 on `surface`, below
 * the WCAG AA 4.5:1 minimum for normal-size text), while a zero count stays
 * muted. Every rendered tone must clear 4.5:1 against both banded fills,
 * measured from the colour the cell actually rendered rather than from the
 * token alone.
 *
 * Inline declarations are read through `element.style` rather than
 * `toHaveStyle`: jsdom's CSSOM normalises the value it stores, so a hex colour
 * comes back as `rgb(...)` and the expectation compares it with the stored form
 * of the same token rather than with a copy of the rewritten string.
 */
import { within } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import type { HostSummary, SeriesPoint } from '../../api/types';
import { renderWithProviders } from '../../test/render';
import { colors } from '../../theme';
import { HostTable } from './HostTable';

/** Tooltip the alert-count cell carries, which is how a test finds it in a row. */
const OPEN_ALERTS_TITLE = 'open alert instances';

/** WCAG 2.1 AA minimum contrast ratio for normal-size text. */
const TEXT_CONTRAST_MIN = 4.5;

/**
 * A timestamp the row reads as freshly reported: a `not reporting` badge beside
 * the age would be a second status mark in a test about the alert count.
 */
const LAST_REPORT_AT = new Date().toISOString();

/** One branch of the count: the value a host carries, the text shown and the token it wears. */
interface CountCase {
  readonly name: string;
  readonly openAlerts: number;
  readonly label: string;
  readonly colour: string;
}

/**
 * The two branches of the count: any positive number is a fault and wears the
 * critical text tone; zero is nothing to report and stays muted.
 */
const COUNT_CASES: readonly CountCase[] = [
  { name: 'a non-zero count', openAlerts: 3, label: '3', colour: colors.criticalText },
  { name: 'a zero count', openAlerts: 0, label: '0', colour: colors.textMuted },
];

/** One `HostSummary` row of `GET /api/v1/hosts`, carrying only what the count reads. */
function host(id: string, openAlerts: number): HostSummary {
  return {
    id,
    name: `host-${id}`,
    status: 'up',
    last_report_at: LAST_REPORT_AT,
    report_interval_seconds: 30,
    clock_offset_ms: 0,
    agent_version: '1.0.0',
    token_last_four: null,
    token_created_at: null,
    token_revoked_at: null,
    open_alerts: openAlerts,
    labels: {},
  };
}

/**
 * The alert-count cell of every body row, in render order. Each row holds one
 * span carrying the count's tooltip, which tells it apart from the status badge
 * and the sparkline beside it.
 */
function alertCountCells(container: HTMLElement): HTMLElement[] {
  return Array.from(
    container.querySelectorAll<HTMLElement>(`tbody tr span[title="${OPEN_ALERTS_TITLE}"]`),
  );
}

/** The sRGB channels of an `#rrggbb` token. */
function hexChannels(hex: string): [number, number, number] {
  const value = hex.replace('#', '');
  return [
    Number.parseInt(value.slice(0, 2), 16),
    Number.parseInt(value.slice(2, 4), 16),
    Number.parseInt(value.slice(4, 6), 16),
  ];
}

/** The sRGB channels of the `rgb(...)` form jsdom stores a colour as. */
function renderedChannels(cssColor: string): [number, number, number] {
  const match = /^rgb\((\d+),\s*(\d+),\s*(\d+)\)$/.exec(cssColor);
  if (match === null) {
    throw new Error(`the rendered colour "${cssColor}" is not an rgb() triplet`);
  }
  const [, red = '', green = '', blue = ''] = match;
  return [Number(red), Number(green), Number(blue)];
}

/** One sRGB channel in the 0..1 range the luminance formula takes. */
function linear(channel: number): number {
  const value = channel / 255;
  return value <= 0.03928 ? value / 12.92 : ((value + 0.055) / 1.055) ** 2.4;
}

/** WCAG 2.1 relative luminance of an sRGB colour. */
function luminance([red, green, blue]: readonly [number, number, number]): number {
  return 0.2126 * linear(red) + 0.7152 * linear(green) + 0.0722 * linear(blue);
}

/** WCAG 2.1 contrast ratio between two sRGB colours. */
function contrast(
  foreground: readonly [number, number, number],
  background: readonly [number, number, number],
): number {
  const a = luminance(foreground);
  const b = luminance(background);
  return (Math.max(a, b) + 0.05) / (Math.min(a, b) + 0.05);
}

/**
 * The `rgb(...)` form jsdom's CSSOM stores a hex token as, derived from the
 * token itself so the expectation follows `theme.ts` rather than repeating it.
 */
function rgbOf(hex: string): string {
  const [red, green, blue] = hexChannels(hex);
  return `rgb(${red}, ${green}, ${blue})`;
}

describe('HostTable open-alert count', () => {
  it.each(COUNT_CASES)('paints $name in $colour', ({ openAlerts, label, colour }) => {
    const { container } = renderWithProviders(<HostTable hosts={[host('a', openAlerts)]} />);
    const [cell] = alertCountCells(container);
    if (cell === undefined) {
      throw new Error('the table rendered no open-alert count cell');
    }

    expect(cell.textContent).toBe(label);
    expect(cell.title).toBe(OPEN_ALERTS_TITLE);
    expect(cell.style.color).toBe(rgbOf(colour));
  });

  it('never paints the count with a status fill', () => {
    for (const { name, colour } of COUNT_CASES) {
      expect(colour, name).not.toBe(colors.critical);
      expect(colour, name).not.toBe(colors.warning);
    }
  });

  it.each(COUNT_CASES)('keeps $name at 4.5:1 or better on bg and surface', ({ openAlerts }) => {
    const { container } = renderWithProviders(<HostTable hosts={[host('a', openAlerts)]} />);
    const [cell] = alertCountCells(container);
    if (cell === undefined) {
      throw new Error('the table rendered no open-alert count cell');
    }
    const rendered = renderedChannels(cell.style.color);

    expect(contrast(rendered, hexChannels(colors.bg))).toBeGreaterThanOrEqual(TEXT_CONTRAST_MIN);
    expect(contrast(rendered, hexChannels(colors.surface))).toBeGreaterThanOrEqual(
      TEXT_CONTRAST_MIN,
    );
  });

  it('places the count on both banded fills, clearing 4.5:1 on each', () => {
    const { container } = renderWithProviders(<HostTable hosts={[host('a', 3), host('b', 0)]} />);
    const rows = Array.from(container.querySelectorAll<HTMLElement>('tbody tr'));

    expect(rows.map((row) => row.style.backgroundColor)).toEqual([
      rgbOf(colors.surface),
      rgbOf(colors.bg),
    ]);

    for (const row of rows) {
      const cell = within(row).getByTitle(OPEN_ALERTS_TITLE);
      const foreground = renderedChannels(cell.style.color);
      const background = renderedChannels(row.style.backgroundColor);

      expect(contrast(foreground, background)).toBeGreaterThanOrEqual(TEXT_CONTRAST_MIN);
    }
  });
});

/**
 * A usable CPU trend: three of the host's own reports inside the 1 h window the
 * fleet overview requests, in the `[timestamp, value]` shape `GET
 * /api/v1/hosts/{id}/metrics` answers with.
 */
const CPU_TREND: readonly SeriesPoint[] = [
  ['2026-05-04T10:00:00.000Z', 21.5],
  ['2026-05-04T10:00:30.000Z', 34.25],
  ['2026-05-04T10:01:00.000Z', 28],
];

/** Tooltip of the "no series" placeholder cell, which is how a test finds it. */
const NO_TREND_TITLE = 'No CPU trend series available for this host';

/**
 * A series `Sparkline` cannot draw, so the row has to say `no data` rather than
 * paint an axis (AAP 0.7.5): fewer than the two usable samples a trend needs.
 */
const UNDRAWABLE_CASES: readonly { readonly name: string; readonly series: SeriesPoint[] }[] = [
  { name: 'a single-point series', series: [['2026-05-04T10:00:00.000Z', 42]] },
  { name: 'an empty series', series: [] },
];

/** Accessible name of one host's sparkline, as the table sets it. */
function trendLabel(hostName: string): string {
  return `CPU last hour for ${hostName}`;
}

/**
 * How long a case waits for a deferred chart to arrive. `Sparkline` mounts
 * after an idle turn and a dynamic import of its chunk, which on a loaded
 * machine takes longer than the 1 s `findBy*` default rather than longer than
 * the component takes in a browser.
 */
const CHUNK_LOAD_TIMEOUT_MS = 10_000;

/** The texts of the table's column headers, in render order. */
function headerLabels(container: HTMLElement): (string | null)[] {
  return Array.from(container.querySelectorAll<HTMLElement>('thead th')).map(
    (cell) => cell.textContent,
  );
}

/** The body rows of the table, in render order. */
function bodyRows(container: HTMLElement): HTMLElement[] {
  return Array.from(container.querySelectorAll<HTMLElement>('tbody tr'));
}

describe('HostTable trend sparkline (AAP 0.6.2)', () => {
  it('renders the sparkline in a host row and the placeholder in a row without a series', async () => {
    const trends = new Map<string, SeriesPoint[]>([['a', [...CPU_TREND]]]);
    const { container } = renderWithProviders(
      <HostTable hosts={[host('a', 0), host('b', 0)]} trends={trends} />,
    );

    // The column sits between Status and Last report, and the six-column
    // geometry still spans the full table.
    expect(headerLabels(container)).toEqual([
      'Name',
      'Status',
      'Trend',
      'Last report',
      'Open alerts',
      'Clock',
    ]);

    const [withSeries, withoutSeries] = bodyRows(container);
    if (withSeries === undefined || withoutSeries === undefined) {
      throw new Error('the table rendered fewer than two host rows');
    }

    // Recharts draws little in jsdom; the accessible surface Sparkline always
    // renders is the wrapper image named for the host. The chart mounts once the
    // browser is idle and its chunk has arrived, so the row is waited for — with
    // a budget that covers the chunk's own load, not just a re-render.
    expect(
      await within(withSeries).findByRole(
        'img',
        { name: trendLabel('host-a') },
        { timeout: CHUNK_LOAD_TIMEOUT_MS },
      ),
    ).toBeInTheDocument();
    expect(within(withSeries).queryByTitle(NO_TREND_TITLE)).toBeNull();

    // A host with no series entry gets the "nothing to show here" placeholder,
    // never a `no data` chart that would claim the host reported nothing.
    expect(within(withoutSeries).queryByRole('img')).toBeNull();
    expect(within(withoutSeries).queryByRole('group')).toBeNull();
    const placeholder = within(withoutSeries).getByTitle(NO_TREND_TITLE);
    expect(placeholder.textContent).toBe('—');
    expect(placeholder.getAttribute('aria-hidden')).toBe('true');
  });

  it.each(UNDRAWABLE_CASES)('shows Sparkline\'s no data state for $name', async ({ series }) => {
    const trends = new Map<string, SeriesPoint[]>([['a', series]]);
    const { container } = renderWithProviders(
      <HostTable hosts={[host('a', 0)]} trends={trends} />,
    );
    const [row] = bodyRows(container);
    if (row === undefined) {
      throw new Error('the table rendered no host row');
    }

    // Under two usable samples Sparkline renders the same named image a drawn
    // trend is, with its state spelled into the name, holding the `no data`
    // note instead of an empty axis (AAP 0.7.5). The chart mounts once the
    // browser is idle and its chunk has arrived.
    const surface = await within(row).findByRole(
      'img',
      { name: `${trendLabel('host-a')} \u2014 no data` },
      { timeout: CHUNK_LOAD_TIMEOUT_MS },
    );
    expect(surface).toHaveTextContent('no data');
    expect(within(row).queryByRole('img', { name: trendLabel('host-a') })).toBeNull();
  });

  it('renders no Trend column when the screen supplies no series', () => {
    const { container } = renderWithProviders(<HostTable hosts={[host('a', 0)]} />);

    expect(headerLabels(container)).toEqual([
      'Name',
      'Status',
      'Last report',
      'Open alerts',
      'Clock',
    ]);
    expect(container.querySelector('[role="img"]')).toBeNull();
  });
});

/**
 * A hyphenated name is what a host row reads at 768 px: the six-column geometry
 * gives the name 24 % of a narrow table, and `Table`'s body cells wrap on
 * `overflow-wrap: break-word`, so without a nowrap declaration the hyphens split
 * `qa-empty-host` over three lines.
 */
describe('HostTable host name column', () => {
  it('keeps a hyphenated host name on one line', () => {
    const { container } = renderWithProviders(
      <HostTable hosts={[{ ...host('a', 0), name: 'qa-empty-host' }]} />,
    );
    const [row] = bodyRows(container);
    if (row === undefined) {
      throw new Error('the table rendered no host row');
    }

    const name = within(row).getByText('qa-empty-host');

    // Read as an inline declaration, the same way the alert-count cases read
    // their colour: jsdom's CSSOM stores the keyword verbatim.
    expect(name.style.whiteSpace).toBe('nowrap');
  });

  /**
   * A host that carries labels used to stack the muted summary under the name,
   * which made its row 59 px tall at 768 px where an unlabelled row is 40 px.
   * The two share one row of the cell, and the summary cannot wrap, so the row
   * stays one line tall whatever labels the host carries.
   */
  it('lays the name and its label summary out on one line', () => {
    const { container } = renderWithProviders(
      <HostTable
        hosts={[
          {
            ...host('a', 0),
            name: 'qa-empty-host',
            labels: { env: 'qa', region: 'eu-west' },
          },
        ]}
      />,
    );
    const [row] = bodyRows(container);
    if (row === undefined) {
      throw new Error('the table rendered no host row');
    }

    const name = within(row).getByText('qa-empty-host');
    const labels = within(row).getByText('env=qa region=eu-west');
    const nameCell = name.parentElement;
    if (nameCell === null) {
      throw new Error('the host name rendered outside its cell');
    }

    // Read as inline declarations, the same way the name and age cases read
    // theirs: jsdom's CSSOM stores each keyword verbatim.
    expect(nameCell.style.display).toBe('flex');
    expect(nameCell.style.flexDirection).toBe('row');
    expect(labels.style.whiteSpace).toBe('nowrap');
  });
});

/**
 * A pending host that has never reported reads `never reported` in the Last
 * report column. The six-column geometry gives that cell about 84 px of content
 * box at 768 px, so without a nowrap declaration the label breaks at its space
 * into a second line and the row grows to 58 px where its neighbours are 40 px.
 */
describe('HostTable last report column', () => {
  it('keeps the never-reported age on one line', () => {
    const { container } = renderWithProviders(
      <HostTable hosts={[{ ...host('a', 0), status: 'pending', last_report_at: null }]} />,
    );
    const [row] = bodyRows(container);
    if (row === undefined) {
      throw new Error('the table rendered no host row');
    }

    const age = within(row).getByText('never reported');

    // Read as an inline declaration, the same way the name and alert-count
    // cases read theirs: jsdom's CSSOM stores the keyword verbatim.
    expect(age.style.whiteSpace).toBe('nowrap');
  });
});
