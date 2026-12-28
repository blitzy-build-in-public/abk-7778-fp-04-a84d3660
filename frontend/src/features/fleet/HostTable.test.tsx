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

import type { HostSummary } from '../../api/types';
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
