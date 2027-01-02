/**
 * Behavioural tests for LogViewer (AAP 0.6.2, 0.6.5, 0.7.5, 0.10.2 row 6,
 * 0.11.1, 0.14.2) and for the design record the headers of `theme.ts` and
 * `styles/tokens.css` carry.
 *
 * The viewer is where a log line becomes text an operator reads, so the suite
 * holds it to the four things the plan asks of it: a followed view keeps the
 * newest line in sight and stops following the moment the operator scrolls up
 * (without dropping a line while they read), a bounded window never holds more
 * than `MAX_RENDERED_ROWS` line rows and says what it did with the rest, a log
 * line is untrusted input that reaches the DOM as text — a search hit is a
 * `<mark>` built from text nodes, and a message containing `<script>` renders
 * as that text rather than as markup — and each row keeps the message readable
 * at every width, which jsdom can only state as the responsive declarations the
 * row and its cells carry.
 *
 * The level column and the search-hit fill carry the palette rule `theme.ts`
 * documents: the level cell paints the readable text tone of its status —
 * `colors.criticalText` for errors and `colors.warningText` for warnings, never
 * the status fills `critical` (2.76:1 on `bg`) and `warning` (3.56:1) — while
 * info keeps body text and debug, trace, empty and unrecognised levels stay
 * muted. Every rendered tone must clear the 4.5:1 floor for normal-size text on
 * the surfaces it is drawn on, measured from the colour the cell actually
 * rendered rather than from the token alone; the search hit gets the same floor,
 * so its `<mark>` fill is `primary` at 22% over `surface`. That floor is the
 * design layer's own chosen constraint, item 6 of the record in the headers of
 * `src/theme.ts` and `src/styles/tokens.css`, not an AAP requirement: AAP 0.9.2
 * puts an accessibility audit out of scope, and what AAP 0.6.5 contributes to
 * these assertions is the no-colour-literals rule — every colour they read comes
 * from `theme.ts`.
 *
 * Inline declarations are read through `element.style` rather than
 * `toHaveStyle`: jsdom's CSSOM normalises what it stores (hex colours become
 * `rgb()`, and a `color-mix()` over hex tokens is re-serialised with each token
 * as `rgb()` and the complementary percentage spelled out), so the expectations
 * compare against the same token expressions the component builds instead of a
 * copy of the rewritten string.
 *
 * Two harness facts the file relies on:
 *
 * - The viewer keeps the newest line in view by writing its own scroll region's
 *   `scrollTop` and never calls `Element.prototype.scrollIntoView`, which would
 *   scroll every scrollable ancestor including the document and push the host
 *   header and tab strip off-screen while a tail streams. The suite still spies
 *   on `test/setup.ts`'s no-op `scrollIntoView` to prove no path calls it.
 * - `renderWithProviders` renders its providers inline rather than as a
 *   `wrapper`, so a `rerender` with the bare component swaps the provider
 *   element for `LogViewer` and remounts it — resetting the scroll pin the
 *   follow cases assert. Cases that append lines through `rerender` therefore
 *   use Testing Library's `render` directly, the choice `Field.test.tsx` and
 *   `Toast.test.tsx` make; everything else goes through the shared helper.
 *
 * Every instant, key and geometry value below is a literal or is derived from a
 * fixture index: no case reads the clock, the network or another case's DOM
 * (AAP 0.14.2).
 */
import { fireEvent, render, screen, within } from '@testing-library/react';
import type { ReactElement } from 'react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { MockInstance } from 'vitest';

import type { LogEntry } from '../../api/types';
import { renderWithProviders } from '../../test/render';
import { colors, space } from '../../theme';
import {
  AUTOSCROLL_THRESHOLD_PX,
  LogViewer,
  MAX_RENDERED_ROWS,
  formatLogTime,
  isScrolledToBottom,
  logLevelColor,
  logLevelTone,
  logLineKey,
  toLogViewerRows,
} from './LogViewer';
import type {
  LogLevelTone,
  LogViewerDropped,
  LogViewerLine,
  LogViewerProps,
  LogViewerRow,
} from './LogViewer';

/* ============================================================================
 * Fixtures and harness
 * ========================================================================== */

/** Levels the fixture cycles through, so consecutive lines differ in every column. */
const FIXTURE_LEVELS = ['info', 'warn', 'error'] as const;

/** The host every fixture line belongs to unless a case overrides it. */
const FIXTURE_HOST = 'web-1';

/**
 * One log line. Every column derives from `index` and the instant is a fixed
 * UTC value, so a case that appends `line(3)` knows the exact timestamp its row
 * must render.
 */
function line(index: number, overrides: Partial<LogViewerLine> = {}): LogViewerLine {
  return {
    key: `line-${String(index)}`,
    ts: new Date(Date.UTC(2026, 4, 4, 10, 15, 30 + index)).toISOString(),
    level: FIXTURE_LEVELS[index % FIXTURE_LEVELS.length] ?? 'info',
    source: index % 2 === 0 ? 'app' : 'access',
    host: FIXTURE_HOST,
    message: `payment-gateway timeout sample ${String(index)}`,
    ...overrides,
  };
}

/** The `count` fixture lines `0..count-1`, oldest first. */
function lines(count: number): LogViewerLine[] {
  return Array.from({ length: count }, (_, index) => line(index));
}

/** The line rows of a viewer row list, with any dropped marker left out. */
function linesOf(rows: readonly LogViewerRow[]): LogViewerLine[] {
  return rows.filter((row): row is LogViewerLine => row.kind !== 'dropped');
}

/** One element shape for the first render and for every `rerender`. */
function tree(props: LogViewerProps): ReactElement {
  return <LogViewer {...props} />;
}

/** The scroll geometry a case installs on the scroll container. */
interface ScrollMetrics {
  readonly scrollHeight: number;
  readonly clientHeight: number;
  readonly scrollTop: number;
}

/**
 * Installs the scroll geometry as own configurable properties. jsdom has no
 * layout engine, so an element reports `scrollHeight` 0 and a clamped
 * `scrollTop`; without this the viewer's `isScrolledToBottom` could never see a
 * scroll position and no pause would be observable. `scrollTop` is a
 * getter/setter over a local variable so a later `el.scrollTop = 0` is the
 * value the scroll handler reads.
 */
function setScrollMetrics(el: HTMLElement, metrics: ScrollMetrics): void {
  let scrollTop = metrics.scrollTop;
  Object.defineProperty(el, 'scrollHeight', {
    configurable: true,
    get: (): number => metrics.scrollHeight,
  });
  Object.defineProperty(el, 'clientHeight', {
    configurable: true,
    get: (): number => metrics.clientHeight,
  });
  Object.defineProperty(el, 'scrollTop', {
    configurable: true,
    get: (): number => scrollTop,
    set: (value: number): void => {
      scrollTop = value;
    },
  });
}

/** The rendered line rows, in document order. */
function renderedRows(): HTMLElement[] {
  return screen.getAllByTestId('log-viewer-line');
}

/** The row at `index`, failing loudly when the viewer rendered fewer. */
function renderedRow(index: number): HTMLElement {
  const rows = renderedRows();
  const row = rows[index];
  if (row === undefined) {
    throw new Error(
      `the viewer rendered ${String(rows.length)} line rows; row ${String(index)} is missing`,
    );
  }
  return row;
}

/**
 * The spy wrapping `setup.ts`'s no-op `scrollIntoView`. The viewer must never
 * call it — `scrollIntoView` scrolls every scrollable ancestor including the
 * document — so every follow case asserts it stayed uncalled while the region's
 * own `scrollTop` moved. Reassigned per test by the `beforeEach` below, so no
 * case can observe another case's calls.
 */
let scrollSpy: MockInstance<typeof Element.prototype.scrollIntoView>;

beforeEach(() => {
  scrollSpy = vi.spyOn(Element.prototype, 'scrollIntoView');
});

afterEach(() => {
  scrollSpy.mockRestore();
});

/* ============================================================================
 * Pure helpers
 * ========================================================================== */

describe('logLineKey', () => {
  it('joins the instant and the store id so a re-sort cannot collide', () => {
    expect(logLineKey('2026-05-04T10:15:30.000Z', 7)).toBe('2026-05-04T10:15:30.000Z:7');
    expect(logLineKey('2026-05-04T10:15:30.000Z', 'abc')).toBe('2026-05-04T10:15:30.000Z:abc');
  });
});

describe('toLogViewerRows', () => {
  it('maps a stored entry onto the row the viewer renders', () => {
    const entry: LogEntry = {
      id: 7,
      ts: '2026-05-04T10:15:30.000Z',
      host_id: 'host-ulid-1',
      source: 'app',
      level: 'warn',
      message: 'payment-gateway timeout',
    };

    expect(toLogViewerRows([entry])).toEqual([
      {
        key: '2026-05-04T10:15:30.000Z:7',
        ts: '2026-05-04T10:15:30.000Z',
        level: 'warn',
        source: 'app',
        host: 'host-ulid-1',
        message: 'payment-gateway timeout',
      },
    ]);
  });

  it('keeps a distinct key per stored line even when two share an instant', () => {
    const ts = '2026-05-04T10:15:30.000Z';
    const mapped = toLogViewerRows([
      { id: 1, ts, host_id: 'host-1', source: 'app', level: 'info', message: 'first' },
      { id: 2, ts, host_id: 'host-1', source: 'app', level: 'error', message: 'second' },
    ]);

    expect(mapped.map((row) => row.kind)).toEqual([undefined, undefined]);
    const rows = linesOf(mapped);
    expect(rows).toHaveLength(2);
    expect(rows.map((row) => row.key)).toEqual([`${ts}:1`, `${ts}:2`]);
    expect(new Set(rows.map((row) => row.key)).size).toBe(2);
    expect(rows.map((row) => row.message)).toEqual(['first', 'second']);
    expect(rows.map((row) => row.host)).toEqual(['host-1', 'host-1']);
  });

  it('returns no rows for an empty result set', () => {
    expect(toLogViewerRows([])).toEqual([]);
  });
});

describe('formatLogTime', () => {
  it.each([
    { ts: '2026-05-04T10:15:30.000Z', expected: '10:15:30.000' },
    { ts: '2026-05-04T10:15:30.042Z', expected: '10:15:30.042' },
    { ts: '2026-05-04T00:00:00.000Z', expected: '00:00:00.000' },
  ])('renders $ts on the UTC clock as $expected', ({ ts, expected }) => {
    expect(formatLogTime(ts)).toBe(expected);
  });

  it('reads an offset instant on the fleet clock rather than the host-local one', () => {
    expect(formatLogTime('2026-05-04T12:15:30.000+02:00')).toBe('10:15:30.000');
  });

  it.each([{ ts: 'not-a-timestamp' }, { ts: '' }])(
    'returns "$ts" unchanged when it cannot be parsed',
    ({ ts }) => {
      expect(formatLogTime(ts)).toBe(ts);
    },
  );
});

/* ============================================================================
 * Level vocabulary: tone and colour
 * ========================================================================== */

/** One tone expectation: the level as a log line carries it, and its tone. */
interface ToneCase {
  readonly level: string;
  readonly tone: LogLevelTone;
}

/**
 * The whole level vocabulary, including the casing and padding a heuristic may
 * leave on a level and the empty string an unparseable line produces.
 */
const TONE_CASES: readonly ToneCase[] = [
  { level: 'error', tone: 'critical' },
  { level: 'ERROR', tone: 'critical' },
  { level: 'critical', tone: 'critical' },
  { level: 'fatal', tone: 'critical' },
  { level: '  panic  ', tone: 'critical' },
  { level: 'warn', tone: 'warning' },
  { level: 'Warning', tone: 'warning' },
  { level: 'info', tone: 'neutral' },
  { level: 'notice', tone: 'neutral' },
  { level: 'debug', tone: 'neutral' },
  { level: 'trace', tone: 'neutral' },
  { level: '', tone: 'neutral' },
  { level: 'unknown', tone: 'neutral' },
];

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
    {
      tone: 'critical',
      levels: ['error', 'critical', 'fatal', 'panic'],
      colour: colors.criticalText,
    },
    { tone: 'warning', levels: ['warn', 'warning'], colour: colors.warningText },
    { tone: 'body text', levels: ['info', 'notice'], colour: colors.text },
    { tone: 'muted', levels: ['debug', 'trace', '', 'unknown'], colour: colors.textMuted },
  ] as const
).flatMap(({ tone, levels, colour }) => levels.map((level) => ({ tone, level, colour })));

describe('logLevelTone', () => {
  it.each(TONE_CASES)('maps level "$level" to $tone', ({ level, tone }) => {
    expect(logLevelTone(level)).toBe(tone);
  });
});


/** Share of `--fv-color-primary` in a search hit's fill (LogViewer.tsx). */
const HIGHLIGHT_PRIMARY_PERCENT = 22;

/** The remaining share, which the hit's fill takes from `surface`. */
const HIGHLIGHT_SURFACE_PERCENT = 100 - HIGHLIGHT_PRIMARY_PERCENT;

/** Levels whose rendered colour is held to the design record's 4.5:1 text floor. */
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
  const [firstRed = 0, firstGreen = 0, firstBlue = 0] = first;
  const [secondRed = 0, secondGreen = 0, secondBlue = 0] = second;
  return [
    share * firstRed + (1 - share) * secondRed,
    share * firstGreen + (1 - share) * secondGreen,
    share * firstBlue + (1 - share) * secondBlue,
  ];
}

/**
 * The `rgb(...)` form jsdom's CSSOM stores a hex token as, derived from the
 * token itself so the expectation follows `theme.ts` rather than repeating it.
 */
function rgbOf(hex: string): string {
  const [red, green, blue] = hexChannels(hex);
  return `rgb(${String(red)}, ${String(green)}, ${String(blue)})`;
}

/**
 * A search hit's fill as jsdom's CSSOM stores it: the component writes
 * `color-mix()` over the hex tokens and jsdom serialises each token to `rgb()`,
 * spelling out the complementary percentage the component leaves implicit.
 */
function highlightFill(): string {
  const primary = `${rgbOf(colors.primary)} ${String(HIGHLIGHT_PRIMARY_PERCENT)}%`;
  const surface = `${rgbOf(colors.surface)} ${String(HIGHLIGHT_SURFACE_PERCENT)}%`;
  return `color-mix(in srgb, ${primary}, ${surface})`;
}

/** The level cell: the span second among the row's children, after `<time>`. */
function levelCellOf(row: HTMLElement): HTMLElement {
  const cell = row.children[1];
  if (!(cell instanceof HTMLElement) || cell.tagName !== 'SPAN') {
    throw new Error('the log line rendered no level span as its second child');
  }
  return cell;
}

/** The source cell: the span third among the row's children. */
function sourceCellOf(row: HTMLElement): HTMLElement {
  const cell = row.children[2];
  if (!(cell instanceof HTMLElement) || cell.tagName !== 'SPAN') {
    throw new Error('the log line rendered no source span as its third child');
  }
  return cell;
}

/** The message cell: the span fourth among the row's children. */
function messageCellOf(row: HTMLElement): HTMLElement {
  const cell = row.children[3];
  if (!(cell instanceof HTMLElement) || cell.tagName !== 'SPAN') {
    throw new Error('the log line rendered no message span as its fourth child');
  }
  return cell;
}

/**
 * The multiples of the last spacing step (`space[8]`, `--fv-space-8`) that
 * LogViewer.tsx scales for its row geometry. jsdom's CSSOM reduces a
 * `calc(64px * 1.75)` to `calc(112px)`, so the expectations reproduce that
 * reduction from the token rather than repeating the resolved literal.
 */
const TIME_BASIS_STEPS = 1.75;
const LEVEL_BASIS_STEPS = 1.25;
const SOURCE_MAX_STEPS = 3.5;
const MESSAGE_BASIS_STEPS = 5;

/** The last spacing step in pixels, read from the token itself. */
const SPACE_8_PX = Number.parseFloat(space[8]);

/** The `calc(...)` string jsdom's CSSOM stores for `space[8]` times `steps`. */
function calcOf(steps: number): string {
  return `calc(${String(SPACE_8_PX * steps)}px)`;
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
      renderWithProviders(tree({ lines: [line(0, { level, message: 'a line of output' })] }));
      expect(renderedRows()).toHaveLength(1);
      const cell = levelCellOf(renderedRow(0));

      expect(cell.textContent).toBe(level.toUpperCase());
      expect(cell.style.color).toBe(rgbOf(colour));
    },
  );

  it.each(CONTRAST_LEVELS)(
    'paints a $name line at 4.5:1 or better on bg and surface',
    ({ level }) => {
      renderWithProviders(tree({ lines: [line(0, { level, message: 'a line of output' })] }));
      expect(renderedRows()).toHaveLength(1);
      const rendered = renderedChannels(levelCellOf(renderedRow(0)).style.color);

      expect(contrast(rendered, hexChannels(colors.bg))).toBeGreaterThanOrEqual(4.5);
      expect(contrast(rendered, hexChannels(colors.surface))).toBeGreaterThanOrEqual(4.5);
    },
  );
});

describe('LogViewer search-hit fill', () => {
  it('paints a hit with colors.text on the blended primary-over-surface fill', () => {
    renderWithProviders(
      tree({
        lines: [line(0, { level: 'error', message: 'disk full on /var' })],
        onSearch: { query: 'disk' },
      }),
    );
    const mark = renderedRow(0).querySelector('mark');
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

/* ============================================================================
 * isScrolledToBottom
 * ========================================================================== */

/**
 * The geometry the boundary cases share: a 1000px stream in a 300px viewport,
 * so 700px of travel separates the top from the end.
 */
const SCROLL_BASE = { scrollHeight: 1000, clientHeight: 300 } as const;

/** The scroll position at which the stream is scrolled all the way to its end. */
const SCROLL_END = SCROLL_BASE.scrollHeight - SCROLL_BASE.clientHeight;

/** One boundary case: where the view sits and whether that counts as the end. */
interface BottomCase {
  readonly name: string;
  readonly scrollTop: number;
  readonly expected: boolean;
}

const BOTTOM_CASES: readonly BottomCase[] = [
  { name: 'at the very end', scrollTop: SCROLL_END, expected: true },
  {
    name: 'exactly the threshold short of the end',
    scrollTop: SCROLL_END - AUTOSCROLL_THRESHOLD_PX,
    expected: true,
  },
  {
    name: 'one pixel beyond the threshold',
    scrollTop: SCROLL_END - AUTOSCROLL_THRESHOLD_PX - 1,
    expected: false,
  },
  { name: 'at the top of a long stream', scrollTop: 0, expected: false },
  { name: 'overscrolled past the end', scrollTop: SCROLL_END + 200, expected: true },
];

describe('isScrolledToBottom', () => {
  it.each(BOTTOM_CASES)('$name is $expected', ({ scrollTop, expected }) => {
    expect(isScrolledToBottom({ ...SCROLL_BASE, scrollTop })).toBe(expected);
  });

  it('honours a caller-supplied threshold on the same distance', () => {
    const el = { ...SCROLL_BASE, scrollTop: SCROLL_END - 100 };

    expect(isScrolledToBottom(el, 100)).toBe(true);
    expect(isScrolledToBottom(el, 99)).toBe(false);
    expect(isScrolledToBottom(el)).toBe(false);
  });
});

/* ============================================================================
 * Rendering
 * ========================================================================== */

describe('LogViewer rendering', () => {
  it('renders one row per line with time, level, source, host and message', () => {
    renderWithProviders(tree({ lines: [line(0), line(1), line(2)] }));

    expect(renderedRows()).toHaveLength(3);

    const first = renderedRow(0);
    const time = within(first).getByText('10:15:30.000');
    expect(time.tagName).toBe('TIME');
    expect(time).toHaveAttribute('dateTime', '2026-05-04T10:15:30.000Z');
    expect(time).toHaveAttribute('title', '2026-05-04T10:15:30.000Z');
    expect(within(first).getByText('INFO')).toBeInTheDocument();
    expect(within(first).getByText('app')).toBeInTheDocument();
    expect(within(first).getByText('web-1')).toBeInTheDocument();
    expect(within(first).getByText('payment-gateway timeout sample 0')).toBeInTheDocument();

    const second = renderedRow(1);
    expect(within(second).getByText('10:15:31.000')).toBeInTheDocument();
    expect(within(second).getByText('WARN')).toBeInTheDocument();
    expect(within(second).getByText('access')).toBeInTheDocument();
    expect(within(second).getByText('payment-gateway timeout sample 1')).toBeInTheDocument();

    const third = renderedRow(2);
    expect(within(third).getByText('10:15:32.000')).toBeInTheDocument();
    expect(within(third).getByText('ERROR')).toBeInTheDocument();
    expect(within(third).getByText('payment-gateway timeout sample 2')).toBeInTheDocument();
  });

  it('omits the host cell when the line carries no host', () => {
    renderWithProviders(tree({ lines: [line(0, { host: undefined }), line(1, { host: '' })] }));

    const rows = renderedRows();
    expect(rows).toHaveLength(2);
    for (const row of rows) {
      expect(row.textContent).not.toContain(FIXTURE_HOST);
    }
    expect(within(renderedRow(0)).getByText('app')).toBeInTheDocument();
    expect(within(renderedRow(1)).getByText('access')).toBeInTheDocument();
  });

  it('names the scroll region as the live log surface', () => {
    renderWithProviders(tree({ lines: [line(0)] }));

    const scroll = screen.getByTestId('log-viewer-scroll');
    expect(scroll).toHaveAttribute('role', 'log');
    expect(scroll).toHaveAttribute('aria-label', 'Log output');
    expect(scroll).toHaveAttribute('aria-live', 'off');
  });

  it('keeps the end sentinel inside the scroll region as its last child', () => {
    renderWithProviders(tree({ lines: [line(0)] }));

    const scroll = screen.getByTestId('log-viewer-scroll');
    const sentinel = screen.getByTestId('log-viewer-end');
    expect(scroll.lastElementChild).toBe(sentinel);
    expect(sentinel).toHaveAttribute('aria-hidden', 'true');
  });

  it.each([
    { count: 0, label: '0 lines' },
    { count: 1, label: '1 line' },
    { count: 2, label: '2 lines' },
    { count: 12, label: '12 lines' },
  ])('counts $count lines in the header as "$label"', ({ count, label }) => {
    renderWithProviders(tree({ lines: lines(count) }));

    expect(screen.getByTestId('log-viewer-count').textContent).toBe(label);
  });

  it('names the empty stream inside the scroll region', () => {
    renderWithProviders(tree({ lines: [] }));

    const scroll = screen.getByTestId('log-viewer-scroll');
    expect(within(scroll).getByRole('status')).toHaveTextContent('No lines yet');
    expect(screen.queryAllByTestId('log-viewer-line')).toHaveLength(0);
  });
});

/* ============================================================================
 * Row layout
 * ========================================================================== */

/*
 * jsdom has no layout engine, so the responsive behaviour is pinned through the
 * declarations that produce it: the row is a wrapping flex row, the metadata
 * cells ask for fixed token-derived basis widths, and the message cell asks for
 * a basis wider than a narrow row leaves it with a zero minimum, which is what
 * drops it onto a full-width line of its own at 375 and 768 while it stays
 * inline beside the metadata at 1280.
 */
describe('LogViewer row layout', () => {
  it('lays a row out as a wrapping flex row with token-derived gaps', () => {
    renderWithProviders(tree({ lines: [line(0)] }));
    const row = renderedRow(0);

    expect(row.style.display).toBe('flex');
    expect(row.style.flexWrap).toBe('wrap');
    expect(row.style.columnGap).toBe(space[3]);
    expect(row.style.rowGap).toBe(space[1]);
    expect(row.style.alignItems).toBe('baseline');
  });

  it('gives the message cell a wide basis, a zero minimum and the growth to fill its own line', () => {
    renderWithProviders(tree({ lines: [line(0)] }));
    const message = messageCellOf(renderedRow(0));

    expect(message.style.minWidth).toBe('0px');
    expect(message.style.flexGrow).toBe('1');
    expect(message.style.flexShrink).toBe('1');
    expect(message.style.flexBasis).toBe(calcOf(MESSAGE_BASIS_STEPS));
  });

  it('holds the time and level cells at fixed token-derived basis widths and caps the source cell', () => {
    renderWithProviders(tree({ lines: [line(0)] }));
    const row = renderedRow(0);
    const time = row.querySelector('time');
    if (!(time instanceof HTMLElement)) {
      throw new Error('the log line rendered no <time> as its first child');
    }

    expect(time.style.flexGrow).toBe('0');
    expect(time.style.flexShrink).toBe('0');
    expect(time.style.flexBasis).toBe(calcOf(TIME_BASIS_STEPS));

    const level = levelCellOf(row);
    expect(level.style.flexGrow).toBe('0');
    expect(level.style.flexShrink).toBe('0');
    expect(level.style.flexBasis).toBe(calcOf(LEVEL_BASIS_STEPS));

    const source = sourceCellOf(row);
    expect(source.style.flexShrink).toBe('1');
    expect(source.style.minWidth).toBe('0px');
    expect(source.style.maxWidth).toBe(calcOf(SOURCE_MAX_STEPS));
  });
});

/* ============================================================================
 * Search highlight
 * ========================================================================== */

describe('LogViewer search highlight', () => {
  it('wraps every occurrence of the query in a <mark>, ignoring case', () => {
    renderWithProviders(
      tree({
        lines: [line(0, { message: 'Payment-Gateway timeout: payment-gateway retry' })],
        onSearch: { query: 'payment-gateway' },
      }),
    );

    const row = renderedRow(0);
    const marks = Array.from(row.querySelectorAll('mark'));
    expect(marks).toHaveLength(2);
    expect(marks.map((mark) => mark.textContent)).toEqual(['Payment-Gateway', 'payment-gateway']);
    expect(row.textContent).toContain('timeout: payment-gateway retry');
  });

  it('leaves a message unmarked when the query does not occur', () => {
    renderWithProviders(tree({ lines: [line(0)], onSearch: { query: 'no-such-phrase' } }));

    const row = renderedRow(0);
    expect(row.querySelectorAll('mark')).toHaveLength(0);
    expect(within(row).getByText('payment-gateway timeout sample 0')).toBeInTheDocument();
  });

  it('treats a regex metacharacter query as literal text', () => {
    renderWithProviders(
      tree({
        lines: [line(0, { message: 'value .* matched literally' })],
        onSearch: { query: '.*' },
      }),
    );

    const row = renderedRow(0);
    const marks = Array.from(row.querySelectorAll('mark'));
    expect(marks).toHaveLength(1);
    expect(marks[0]?.textContent).toBe('.*');
    expect(row.textContent).toContain('value .* matched literally');
  });

  it('does not let a dot in the query stand for any character', () => {
    renderWithProviders(tree({ lines: [line(0, { message: 'abc' })], onSearch: { query: 'a.c' } }));

    expect(renderedRow(0).querySelectorAll('mark')).toHaveLength(0);
  });

  it('renders markup in a log line as text rather than as HTML', () => {
    const message = 'failed to load <script>alert(1)</script> from upstream';
    renderWithProviders(
      tree({ lines: [line(0, { message })], onSearch: { query: '<script>' } }),
    );

    expect(document.querySelector('script')).toBeNull();

    const row = renderedRow(0);
    const marks = Array.from(row.querySelectorAll('mark'));
    expect(marks).toHaveLength(1);
    expect(marks[0]?.textContent).toBe('<script>');
    expect(row.textContent).toContain(message);
  });
});


/* ============================================================================
 * Dropped-lines notice
 * ========================================================================== */

/** A "N lines dropped" marker, which the tail buffer emits in place of lines. */
function dropped(count: number, key = 'dropped'): LogViewerDropped {
  return { kind: 'dropped', key, count };
}

describe('LogViewer dropped-lines notice', () => {
  it('folds a dropped marker into one notice and never renders it as a line', () => {
    renderWithProviders(tree({ lines: [line(0), dropped(12), line(1)] }));

    const notice = screen.getByTestId('log-viewer-dropped');
    expect(notice.textContent).toBe('12 older lines dropped (bounded buffer)');
    expect(notice.textContent).toMatch(/dropped/i);

    const rows = renderedRows();
    expect(rows).toHaveLength(2);
    for (const row of rows) {
      expect(row.textContent).not.toContain('dropped');
      expect(row.textContent).not.toContain('12');
    }
  });

  it('uses the singular for a single dropped line', () => {
    renderWithProviders(tree({ lines: [line(0), dropped(1)] }));

    expect(screen.getByTestId('log-viewer-dropped').textContent).toBe(
      '1 older line dropped (bounded buffer)',
    );
  });

  it('sums every dropped marker into one notice', () => {
    renderWithProviders(
      tree({ lines: [dropped(3, 'dropped-a'), line(0), dropped(9, 'dropped-b')] }),
    );

    const notices = screen.getAllByTestId('log-viewer-dropped');
    expect(notices).toHaveLength(1);
    expect(notices[0]?.textContent).toBe('12 older lines dropped (bounded buffer)');
    expect(renderedRows()).toHaveLength(1);
  });

  it('keeps a dropped total whose marker sits among the rows the window slices away', () => {
    const slicedAway = 10;
    const total = slicedAway + MAX_RENDERED_ROWS;
    const rows: LogViewerRow[] = [
      ...lines(slicedAway),
      dropped(7),
      ...Array.from({ length: MAX_RENDERED_ROWS }, (_, offset) => line(slicedAway + offset)),
    ];
    renderWithProviders(tree({ lines: rows }));

    expect(screen.getByTestId('log-viewer-dropped').textContent).toBe(
      '7 older lines dropped (bounded buffer)',
    );
    expect(screen.getByTestId('log-viewer-truncated').textContent).toBe(
      `Showing the last ${String(MAX_RENDERED_ROWS)} of ${String(total)} lines`,
    );
    expect(renderedRows()).toHaveLength(MAX_RENDERED_ROWS);
    expect(
      screen.queryByText(`payment-gateway timeout sample ${String(slicedAway - 1)}`),
    ).toBeNull();
    expect(
      screen.getByText(`payment-gateway timeout sample ${String(slicedAway)}`),
    ).toBeInTheDocument();
  });

  it('shows the notice instead of the empty state when only drops arrived', () => {
    renderWithProviders(tree({ lines: [dropped(5)] }));

    expect(screen.getByTestId('log-viewer-dropped').textContent).toBe(
      '5 older lines dropped (bounded buffer)',
    );
    expect(screen.queryAllByTestId('log-viewer-line')).toHaveLength(0);
    expect(screen.queryByRole('status')).toBeNull();
  });

  it.each([
    { name: 'a zero count', count: 0 },
    { name: 'a negative count', count: -3 },
    { name: 'a non-finite count', count: Number.NaN },
  ])('ignores a marker reporting $name', ({ count }) => {
    renderWithProviders(tree({ lines: [dropped(count)] }));

    expect(screen.queryByTestId('log-viewer-dropped')).toBeNull();
    expect(within(screen.getByTestId('log-viewer-scroll')).getByRole('status')).toHaveTextContent(
      'No lines yet',
    );
  });
});

/* ============================================================================
 * Bounded window
 * ========================================================================== */

describe('LogViewer bounded window', () => {
  it('renders only the newest rows and says how many it kept', () => {
    const total = MAX_RENDERED_ROWS + 10;
    const firstVisible = total - MAX_RENDERED_ROWS;
    renderWithProviders(tree({ lines: lines(total) }));

    expect(renderedRows()).toHaveLength(MAX_RENDERED_ROWS);

    const notice = screen.getByTestId('log-viewer-truncated');
    expect(notice.textContent).toBe(
      `Showing the last ${String(MAX_RENDERED_ROWS)} of ${String(total)} lines`,
    );
    expect(notice.textContent).toContain(String(MAX_RENDERED_ROWS));
    expect(notice.textContent).toContain(String(total));

    expect(
      screen.getByText(`payment-gateway timeout sample ${String(total - 1)}`),
    ).toBeInTheDocument();
    expect(
      screen.getByText(`payment-gateway timeout sample ${String(firstVisible)}`),
    ).toBeInTheDocument();
    expect(
      screen.queryByText(`payment-gateway timeout sample ${String(firstVisible - 1)}`),
    ).toBeNull();
    expect(screen.queryByText('payment-gateway timeout sample 0')).toBeNull();
  });

  it('does not truncate at exactly the cap', () => {
    renderWithProviders(tree({ lines: lines(MAX_RENDERED_ROWS) }));

    expect(renderedRows()).toHaveLength(MAX_RENDERED_ROWS);
    expect(screen.queryByTestId('log-viewer-truncated')).toBeNull();
    expect(screen.getByText('payment-gateway timeout sample 0')).toBeInTheDocument();
  });
});

/* ============================================================================
 * Follow, pause and resume
 * ========================================================================== */

describe('LogViewer follow behaviour', () => {
  it('does not follow when follow is off, and appending a line scrolls nothing', () => {
    const { rerender } = render(tree({ lines: [line(0), line(1)] }));

    expect(screen.getByTestId('log-viewer-follow').textContent).toBe('Not following');
    expect(screen.getByRole('heading', { level: 2 }).textContent).toBe('Log output');
    expect(screen.queryByRole('button', { name: 'Jump to latest' })).toBeNull();

    const scroll = screen.getByTestId('log-viewer-scroll');
    setScrollMetrics(scroll, {
      scrollHeight: SCROLL_BASE.scrollHeight,
      clientHeight: SCROLL_BASE.clientHeight,
      scrollTop: 0,
    });

    rerender(tree({ lines: [line(0), line(1), line(2)] }));

    expect(screen.getByText('payment-gateway timeout sample 2')).toBeInTheDocument();
    expect(scroll.scrollTop).toBe(0);
    expect(scrollSpy).not.toHaveBeenCalled();
  });

  it('follows appended lines by scrolling its own region to the end', () => {
    const { rerender } = render(tree({ lines: [line(0), line(1), line(2)], follow: true }));

    expect(screen.getByTestId('log-viewer-follow').textContent).toBe('Following');
    expect(screen.getByRole('heading', { level: 2 }).textContent).toBe('Log output — following');
    expect(screen.getByText('payment-gateway timeout sample 0')).toBeInTheDocument();
    expect(screen.getByText('payment-gateway timeout sample 1')).toBeInTheDocument();
    expect(screen.getByText('payment-gateway timeout sample 2')).toBeInTheDocument();

    const scroll = screen.getByTestId('log-viewer-scroll');
    setScrollMetrics(scroll, {
      scrollHeight: SCROLL_BASE.scrollHeight,
      clientHeight: SCROLL_BASE.clientHeight,
      scrollTop: 0,
    });

    rerender(tree({ lines: [line(0), line(1), line(2), line(3)], follow: true }));

    expect(screen.getByText('payment-gateway timeout sample 3')).toBeInTheDocument();
    expect(scroll.scrollTop).toBe(SCROLL_BASE.scrollHeight);
    // The document is never scrolled through a child: no path calls
    // `scrollIntoView`, which would scroll every ancestor of the region.
    expect(scrollSpy).not.toHaveBeenCalled();
  });

  it('pauses on scroll-up, keeps rendering while paused, and resumes at the bottom', () => {
    const { rerender } = render(tree({ lines: [line(0), line(1)], follow: true }));
    const scroll = screen.getByTestId('log-viewer-scroll');
    setScrollMetrics(scroll, {
      scrollHeight: SCROLL_BASE.scrollHeight,
      clientHeight: SCROLL_BASE.clientHeight,
      scrollTop: SCROLL_END,
    });

    // At the bottom the pin holds and the region scrolls to its own end.
    fireEvent.scroll(scroll);
    expect(screen.getByTestId('log-viewer-follow').textContent).toBe('Following');
    expect(screen.queryByRole('button', { name: 'Jump to latest' })).toBeNull();
    expect(scroll.scrollTop).toBe(SCROLL_BASE.scrollHeight);

    // Scrolling up pauses the follow without dropping a line.
    scroll.scrollTop = 0;
    fireEvent.scroll(scroll);
    expect(screen.getByTestId('log-viewer-follow').textContent).toBe('Paused — scrolled up');
    expect(screen.getByRole('button', { name: 'Jump to latest' })).toBeInTheDocument();

    rerender(tree({ lines: [line(0), line(1), line(2)], follow: true }));
    expect(screen.getByText('payment-gateway timeout sample 2')).toBeInTheDocument();
    expect(screen.getByTestId('log-viewer-follow').textContent).toBe('Paused — scrolled up');
    expect(scroll.scrollTop).toBe(0);

    // Returning to the bottom re-pins the view.
    scroll.scrollTop = SCROLL_END;
    fireEvent.scroll(scroll);
    expect(screen.getByTestId('log-viewer-follow').textContent).toBe('Following');
    expect(screen.queryByRole('button', { name: 'Jump to latest' })).toBeNull();
    expect(scroll.scrollTop).toBe(SCROLL_BASE.scrollHeight);

    rerender(tree({ lines: [line(0), line(1), line(2), line(3)], follow: true }));
    expect(screen.getByText('payment-gateway timeout sample 3')).toBeInTheDocument();
    expect(scroll.scrollTop).toBe(SCROLL_BASE.scrollHeight);
    expect(scrollSpy).not.toHaveBeenCalled();
  });

  it('re-pins the view when the jump control is activated', () => {
    render(tree({ lines: [line(0)], follow: true }));
    const scroll = screen.getByTestId('log-viewer-scroll');
    setScrollMetrics(scroll, {
      scrollHeight: SCROLL_BASE.scrollHeight,
      clientHeight: SCROLL_BASE.clientHeight,
      scrollTop: 0,
    });

    fireEvent.scroll(scroll);
    expect(screen.getByTestId('log-viewer-follow').textContent).toBe('Paused — scrolled up');

    fireEvent.click(screen.getByRole('button', { name: 'Jump to latest' }));

    expect(screen.getByTestId('log-viewer-follow').textContent).toBe('Following');
    expect(screen.queryByRole('button', { name: 'Jump to latest' })).toBeNull();
    expect(scroll.scrollTop).toBe(SCROLL_BASE.scrollHeight);
    expect(scrollSpy).not.toHaveBeenCalled();
  });

  it('keeps following inside the auto-scroll threshold and pauses beyond it', () => {
    render(tree({ lines: [line(0)], follow: true }));
    const scroll = screen.getByTestId('log-viewer-scroll');
    setScrollMetrics(scroll, {
      scrollHeight: SCROLL_BASE.scrollHeight,
      clientHeight: SCROLL_BASE.clientHeight,
      scrollTop: 0,
    });

    scroll.scrollTop = SCROLL_END - AUTOSCROLL_THRESHOLD_PX;
    fireEvent.scroll(scroll);
    expect(screen.getByTestId('log-viewer-follow').textContent).toBe('Following');
    expect(scroll.scrollTop).toBe(SCROLL_BASE.scrollHeight);

    scroll.scrollTop = SCROLL_END - AUTOSCROLL_THRESHOLD_PX - 1;
    fireEvent.scroll(scroll);
    expect(screen.getByTestId('log-viewer-follow').textContent).toBe('Paused — scrolled up');
    expect(scroll.scrollTop).toBe(SCROLL_END - AUTOSCROLL_THRESHOLD_PX - 1);
    expect(scrollSpy).not.toHaveBeenCalled();
  });

  it('never scrolls on a scroll event while follow is off', () => {
    render(tree({ lines: [line(0), line(1)] }));
    const scroll = screen.getByTestId('log-viewer-scroll');
    setScrollMetrics(scroll, {
      scrollHeight: SCROLL_BASE.scrollHeight,
      clientHeight: SCROLL_BASE.clientHeight,
      scrollTop: 0,
    });

    fireEvent.scroll(scroll);
    scroll.scrollTop = SCROLL_END;
    fireEvent.scroll(scroll);

    expect(screen.getByTestId('log-viewer-follow').textContent).toBe('Not following');
    expect(scroll.scrollTop).toBe(SCROLL_END);
    expect(scrollSpy).not.toHaveBeenCalled();
  });
});
