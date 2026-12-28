/**
 * Behavioural tests for the log viewer's colour contract (AAP 0.6.2, 0.6.3,
 * 0.6.5, 0.7.5, 0.14.2).
 *
 * The level column is where a line's severity is carried inside a dense
 * monospace grid, so what is asserted here is the palette rule `theme.ts`
 * documents: the level cell paints the readable text tone of its status —
 * `colors.criticalText` for errors and `colors.warningText` for warnings, never
 * the status fills `critical` (2.76:1 on `bg`) and `warning` (3.56:1) — while
 * info keeps body text and debug, trace, empty and unrecognised levels stay
 * muted. Every rendered tone must clear the WCAG AA 4.5:1 minimum for
 * normal-size text on the surfaces it is drawn on, which is checked against the
 * colour the cell actually rendered rather than against the token alone.
 *
 * The search hit gets the same floor: `colors.text` on a solid `colors.primary`
 * fill measures 4.19:1, so the `<mark>` fill is `primary` at 22% over `surface`
 * — the blend `Tabs` derives for its selected tab — and the ratio is computed
 * numerically from the same tokens the component builds the fill from.
 *
 * Inline declarations are read through `element.style` rather than
 * `toHaveStyle`: jsdom's CSSOM normalises what it stores (hex colours become
 * `rgb()`, and a `color-mix()` over hex tokens is re-serialised with each token
 * as `rgb()` and the complementary percentage spelled out), so the expectations
 * compare against the same token expressions the component builds instead of a
 * copy of the rewritten string.
 */
import { render } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import { colors } from '../../theme';
import { LogViewer, logLevelColor } from './LogViewer';
import type { LogViewerLine } from './LogViewer';

/** Share of `--fv-color-primary` in a search hit's fill (LogViewer.tsx). */
const HIGHLIGHT_PRIMARY_PERCENT = 22;

/** The remaining share, which the hit's fill takes from `surface`. */
const HIGHLIGHT_SURFACE_PERCENT = 100 - HIGHLIGHT_PRIMARY_PERCENT;

/** One colour a level maps to, with the levels that must map to it. */
interface LevelColourCase {
  readonly tone: string;
  readonly level: string;
  readonly colour: string;
}

/**
 * The level vocabulary grouped by the colour its cell paints, so a new level
 * cannot skip the assertions its neighbours carry and each row of the table
 * becomes one case per level.
 */
const LEVEL_COLOUR_CASES: readonly LevelColourCase[] = (
  [
    { tone: 'critical', levels: ['error', 'critical', 'fatal', 'panic'], colour: colors.criticalText },
    { tone: 'warning', levels: ['warn', 'warning'], colour: colors.warningText },
    { tone: 'body text', levels: ['info', 'notice'], colour: colors.text },
    { tone: 'muted', levels: ['debug', 'trace', '', 'unknown'], colour: colors.textMuted },
  ] as const
).flatMap(({ tone, levels, colour }) => levels.map((level) => ({ tone, level, colour })));

/** Levels whose rendered colour is held to the 4.5:1 text floor. */
const CONTRAST_LEVELS: readonly { readonly level: string; readonly name: string }[] = [
  { level: 'error', name: 'error' },
  { level: 'warn', name: 'warning' },
];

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
 * The sRGB result of `color-mix(in srgb, first percent%, second)`: a linear
 * blend of the two colours' channels, which is what the CSS function computes.
 */
function blend(
  first: readonly [number, number, number],
  second: readonly [number, number, number],
  percent: number,
): [number, number, number] {
  const share = percent / 100;
  return [
    share * first[0] + (1 - share) * second[0],
    share * first[1] + (1 - share) * second[1],
    share * first[2] + (1 - share) * second[2],
  ];
}

/**
 * The `rgb(...)` form jsdom's CSSOM stores a hex token as, derived from the
 * token itself so the expectation follows `theme.ts` rather than repeating it.
 */
function rgbOf(hex: string): string {
  const [red, green, blue] = hexChannels(hex);
  return `rgb(${red}, ${green}, ${blue})`;
}

/**
 * A search hit's fill as jsdom's CSSOM stores it: the component writes
 * `color-mix()` over the hex tokens and jsdom serialises each token to `rgb()`,
 * spelling out the complementary percentage the component leaves implicit.
 */
function highlightFill(): string {
  return `color-mix(in srgb, ${rgbOf(colors.primary)} ${HIGHLIGHT_PRIMARY_PERCENT}%, ${rgbOf(colors.surface)} ${HIGHLIGHT_SURFACE_PERCENT}%)`;
}

/** One line row to render. */
function line(level: string, message: string): LogViewerLine {
  return {
    key: `line-${level}-${message}`,
    ts: '2026-01-01T00:00:00.000Z',
    level,
    source: 'syslog',
    message,
  };
}

/** The single line row a rendered viewer holds. */
function onlyLineOf(container: HTMLElement): HTMLElement {
  const rows = Array.from(container.querySelectorAll<HTMLElement>('[data-testid="log-viewer-line"]'));
  const [row] = rows;
  if (rows.length !== 1 || row === undefined) {
    throw new Error(`the viewer rendered ${rows.length} line rows where one was expected`);
  }
  return row;
}

/** The level cell: the span second among the row's children, after `<time>`. */
function levelCellOf(row: HTMLElement): HTMLElement {
  const cell = row.children[1];
  if (!(cell instanceof HTMLElement) || cell.tagName !== 'SPAN') {
    throw new Error('the log line rendered no level span as its second child');
  }
  return cell;
}

describe('logLevelColor', () => {
  it.each(LEVEL_COLOUR_CASES)('$tone: "$level" paints $colour', ({ level, colour }) => {
    expect(logLevelColor(level)).toBe(colour);
  });

  it.each(LEVEL_COLOUR_CASES)('$tone: "$level" never paints a status fill', ({ colour }) => {
    expect(colour).not.toBe(colors.critical);
    expect(colour).not.toBe(colors.warning);
  });
});

describe('LogViewer level colouring', () => {
  it.each(LEVEL_COLOUR_CASES)(
    '$tone: a "$level" line paints its level cell $colour',
    ({ level, colour }) => {
      const { container } = render(<LogViewer lines={[line(level, 'a line of output')]} />);
      const cell = levelCellOf(onlyLineOf(container));

      expect(cell.textContent).toBe(level.toUpperCase());
      expect(cell.style.color).toBe(rgbOf(colour));
    },
  );

  it.each(CONTRAST_LEVELS)(
    'paints a $name line at 4.5:1 or better on bg and surface',
    ({ level }) => {
      const { container } = render(<LogViewer lines={[line(level, 'a line of output')]} />);
      const rendered = renderedChannels(levelCellOf(onlyLineOf(container)).style.color);

      expect(contrast(rendered, hexChannels(colors.bg))).toBeGreaterThanOrEqual(4.5);
      expect(contrast(rendered, hexChannels(colors.surface))).toBeGreaterThanOrEqual(4.5);
    },
  );
});

describe('LogViewer search highlight', () => {
  it('paints a hit with colors.text on the blended primary-over-surface fill', () => {
    const { container } = render(
      <LogViewer lines={[line('error', 'disk full on /var')]} onSearch={{ query: 'disk' }} />,
    );
    const mark = onlyLineOf(container).querySelector('mark');
    if (!(mark instanceof HTMLElement)) {
      throw new Error('the search term was not wrapped in a <mark>');
    }

    expect(mark.textContent).toBe('disk');
    expect(mark.style.color).toBe(rgbOf(colors.text));
    expect(mark.style.backgroundColor).toBe(highlightFill());
  });

  it('keeps the blend at 4.5:1 or better against colors.text', () => {
    const fill = blend(
      hexChannels(colors.primary),
      hexChannels(colors.surface),
      HIGHLIGHT_PRIMARY_PERCENT,
    );

    expect(contrast(hexChannels(colors.text), fill)).toBeGreaterThanOrEqual(4.5);
  });
});
