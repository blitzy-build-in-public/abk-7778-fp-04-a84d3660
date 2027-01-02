/**
 * Contract tests for the design-token layer (plan 0.6.1, 0.6.3, 0.6.5).
 *
 * Four regressions are guarded here. First, the palette's only critical tone
 * (#b91c1c) is a status fill that measures 2.76:1 on the page background, so
 * error text uses the lighter `criticalText` tone and that tone must keep
 * clearing the WCAG AA 4.5:1 threshold on every dark surface it is drawn on.
 * Second, the warning status fill (#b45309) measures 3.56:1 on the page
 * background, so warning text uses the lighter `warningText` tone, which must
 * keep clearing that same threshold without colliding with a chart series.
 * Third, the brand tone `primary` (#2563eb) is a fill that measures 2.83:1 on
 * a panel surface, so link text takes the lighter `link` tone, which must keep
 * clearing that same threshold while `primary` stays the fill. Fourth,
 * `theme.ts` and `styles/tokens.css` are two halves of one token set: every
 * value exported here has to be the value declared there.
 */
import { describe, expect, it } from 'vitest';

import tokensCss from './styles/tokens.css?raw';
import {
  borderWidth,
  chartColors,
  colors,
  fontSizes,
  fontWeights,
  fonts,
  lineHeight,
  outlineOffset,
  radii,
  shadows,
  space,
  spacePx,
  tracking,
  transition,
  zIndex,
} from './theme';

/** WCAG 2.1 relative luminance of an `#rrggbb` colour. */
function luminance(hex: string): number {
  const value = hex.replace('#', '');
  const channels = [0, 2, 4].map((offset) => {
    const parsed = Number.parseInt(value.slice(offset, offset + 2), 16);
    return parsed / 255;
  });
  const [red = 0, green = 0, blue = 0] = channels.map((channel) =>
    channel <= 0.03928 ? channel / 12.92 : ((channel + 0.055) / 1.055) ** 2.4,
  );
  return 0.2126 * red + 0.7152 * green + 0.0722 * blue;
}

/** WCAG 2.1 contrast ratio between two `#rrggbb` colours. */
function contrast(foreground: string, background: string): number {
  const a = luminance(foreground);
  const b = luminance(background);
  return (Math.max(a, b) + 0.05) / (Math.min(a, b) + 0.05);
}

/**
 * The declarations of `styles/tokens.css`, with its comments removed: the
 * header comment names several tokens, and a lookup must read a declaration,
 * never prose.
 */
const tokenDeclarations = tokensCss.replace(/\/\*[\s\S]*?\*\//g, '');

/** The value `styles/tokens.css` declares for one `--fv-*` custom property. */
function cssToken(name: string): string | undefined {
  const escaped = name.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  const match = new RegExp(`^\\s*${escaped}:\\s*([^;]+);`, 'm').exec(tokenDeclarations);
  return match?.[1]?.trim();
}

describe('theme tokens', () => {
  describe('critical text tone', () => {
    it.each([
      ['the page background', colors.bg],
      ['a panel surface', colors.surface],
      ['the control fill', colors.control],
    ])('clears WCAG AA 4.5:1 for normal text on %s', (_surfaceName, surface) => {
      expect(contrast(colors.criticalText, surface)).toBeGreaterThanOrEqual(4.5);
    });

    it('keeps the status critical fill at the value the palette fixes', () => {
      expect(colors.critical).toBe('#b91c1c');
    });
  });

  describe('warning text tone', () => {
    it.each([
      ['the page background', colors.bg],
      ['a panel surface', colors.surface],
      ['the control fill', colors.control],
    ])('clears WCAG AA 4.5:1 for normal text on %s', (_surfaceName, surface) => {
      expect(contrast(colors.warningText, surface)).toBeGreaterThanOrEqual(4.5);
    });

    it('keeps the status warning fill at the value the palette fixes', () => {
      expect(colors.warning).toBe('#b45309');
    });

    it('keeps the warning text tone distinct from every chart series colour', () => {
      expect(Object.values(chartColors)).not.toContain(colors.warningText);
    });
  });

  describe('link tone', () => {
    it.each([
      ['the page background', colors.bg],
      ['a panel surface', colors.surface],
      ['the control fill', colors.control],
    ])('clears WCAG AA 4.5:1 for normal text on %s', (_surfaceName, surface) => {
      expect(contrast(colors.link, surface)).toBeGreaterThanOrEqual(4.5);
    });

    it('keeps the brand fill at the value the palette fixes', () => {
      expect(colors.primary).toBe('#2563eb');
    });
  });

  describe('control surface and border width', () => {
    it('gives a control a fill distinct from the panel it sits in', () => {
      expect(colors.control).not.toBe(colors.surface);
      expect(colors.control).not.toBe(colors.bg);
      expect(contrast(colors.control, colors.surface)).toBeGreaterThan(1);
    });

    it('keeps body and muted text legible on the control fill', () => {
      expect(contrast(colors.text, colors.control)).toBeGreaterThanOrEqual(4.5);
      expect(contrast(colors.textMuted, colors.control)).toBeGreaterThanOrEqual(4.5);
    });

    it('exports the border width as a 1px rule', () => {
      expect(borderWidth).toBe('1px');
    });
  });

  describe('styles/tokens.css mirror', () => {
    it('declares every theme.ts token character-identically', () => {
      const pairs: ReadonlyArray<readonly [string, string]> = [
        ['--fv-color-primary', colors.primary],
        ['--fv-color-success', colors.success],
        ['--fv-color-warning', colors.warning],
        ['--fv-color-critical', colors.critical],
        ['--fv-color-neutral', colors.neutral],
        ['--fv-color-bg', colors.bg],
        ['--fv-color-surface', colors.surface],
        ['--fv-color-control', colors.control],
        ['--fv-color-border', colors.border],
        ['--fv-color-text', colors.text],
        ['--fv-color-text-muted', colors.textMuted],
        ['--fv-color-critical-text', colors.criticalText],
        ['--fv-color-warning-text', colors.warningText],
        ['--fv-color-link', colors.link],
        ['--fv-chart-cpu', chartColors.cpu],
        ['--fv-chart-mem', chartColors.mem],
        ['--fv-chart-disk', chartColors.disk],
        ['--fv-chart-net', chartColors.net],
        ['--fv-space-1', space[1]],
        ['--fv-space-2', space[2]],
        ['--fv-space-3', space[3]],
        ['--fv-space-4', space[4]],
        ['--fv-space-5', space[5]],
        ['--fv-space-6', space[6]],
        ['--fv-space-7', space[7]],
        ['--fv-space-8', space[8]],
        ['--fv-font-body', fonts.body],
        ['--fv-font-mono', fonts.mono],
        ['--fv-text-xs', fontSizes.xs],
        ['--fv-text-sm', fontSizes.sm],
        ['--fv-text-md', fontSizes.md],
        ['--fv-text-lg', fontSizes.lg],
        ['--fv-text-xl', fontSizes.xl],
        ['--fv-leading-tight', String(lineHeight.tight)],
        ['--fv-leading-normal', String(lineHeight.normal)],
        ['--fv-font-weight-regular', String(fontWeights.regular)],
        ['--fv-font-weight-semibold', String(fontWeights.semibold)],
        ['--fv-radius-sm', radii.sm],
        ['--fv-radius-md', radii.md],
        ['--fv-radius-lg', radii.lg],
        ['--fv-border-width', borderWidth],
        ['--fv-outline-offset', outlineOffset.outward],
        ['--fv-outline-offset-inset', outlineOffset.inset],
        ['--fv-tracking-wide', tracking.wide],
        ['--fv-shadow-1', shadows[1]],
        ['--fv-shadow-2', shadows[2]],
        ['--fv-z-sticky', String(zIndex.sticky)],
        ['--fv-z-dialog', String(zIndex.dialog)],
        ['--fv-z-toast', String(zIndex.toast)],
        ['--fv-transition-fast', transition],
      ];

      for (const [name, value] of pairs) {
        expect(cssToken(name), name).toBe(value);
      }
    });

    it('keeps the numeric spacing scale in step with the CSS spacing scale', () => {
      expect(spacePx[1]).toBe(4);
      expect(spacePx[4]).toBe(16);
      expect(spacePx[8]).toBe(64);
    });

    /**
     * The `styles/tokens.css` header records, as a table, the ten tokens that
     * extend AAP 0.6.3 with a value and a rationale, and that table is the
     * design record for the extension in the CSS half. The table and the
     * declarations it describes are two statements of the same values, so they
     * cannot drift: the recorded value of every row must equal the value the
     * file declares for that custom property and the value exported here, and
     * the table must name exactly those ten tokens and nothing else. The
     * record is comment text, so it is read from the block comments directly —
     * `tokenDeclarations` strips them, and a lookup must see the record, never
     * the declarations. A font weight carries no contrast ratio, so its
     * rationale names the unitless weight and where it is drawn.
     */
    it('records the ten tokens that extend AAP 0.6.3 with the values both halves declare', () => {
      const blockComments = tokensCss.match(/\/\*[\s\S]*?\*\//g) ?? [];
      const recordRow =
        /^[ \t]*\*[ \t]{4}(--fv-[a-z0-9-]+)[ \t]{2,}(\S+)[ \t]{2,}(theme\.[A-Za-z.]+)[ \t]{2,}(\S.*)$/gm;
      const record = new Map<string, { value: string; themeKey: string; rationale: string }>();
      for (const comment of blockComments) {
        for (const row of comment.matchAll(recordRow)) {
          const [, name, value, themeKey, rationale] = row;
          if (
            name === undefined ||
            value === undefined ||
            themeKey === undefined ||
            rationale === undefined
          ) {
            throw new Error(`unreadable extension-record row: ${row[0]}`);
          }
          record.set(name, { value, themeKey, rationale });
        }
      }

      const extension = {
        '--fv-color-control': { value: colors.control, themeKey: 'theme.colors.control' },
        '--fv-color-critical-text': {
          value: colors.criticalText,
          themeKey: 'theme.colors.criticalText',
        },
        '--fv-color-warning-text': {
          value: colors.warningText,
          themeKey: 'theme.colors.warningText',
        },
        '--fv-color-link': { value: colors.link, themeKey: 'theme.colors.link' },
        '--fv-border-width': { value: borderWidth, themeKey: 'theme.borderWidth' },
        '--fv-font-weight-regular': {
          value: String(fontWeights.regular),
          themeKey: 'theme.fontWeights.regular',
        },
        '--fv-font-weight-semibold': {
          value: String(fontWeights.semibold),
          themeKey: 'theme.fontWeights.semibold',
        },
        '--fv-outline-offset': {
          value: outlineOffset.outward,
          themeKey: 'theme.outlineOffset.outward',
        },
        '--fv-outline-offset-inset': {
          value: outlineOffset.inset,
          themeKey: 'theme.outlineOffset.inset',
        },
        '--fv-tracking-wide': { value: tracking.wide, themeKey: 'theme.tracking.wide' },
      } as const;

      expect([...record.keys()].sort()).toEqual(Object.keys(extension).sort());
      for (const [name, expected] of Object.entries(extension)) {
        const entry = record.get(name);
        expect(entry?.themeKey, `${name} theme.ts key`).toBe(expected.themeKey);
        expect(entry?.value, `${name} value exported by theme.ts`).toBe(expected.value);
        expect(entry?.value, `${name} value declared in tokens.css`).toBe(cssToken(name));
        expect((entry?.rationale ?? '').length, `${name} contrast rationale`).toBeGreaterThan(0);
      }
    });
  });

  describe('visually hidden utility', () => {
    it('keeps the utility the table caption uses to name the table without drawing it', () => {
      // The caption element stays in the accessibility tree while its box is
      // clipped to a pixel, so the visible caption block can wrap inside the
      // table's scroll region without the label being read twice.
      expect(tokenDeclarations).toContain('.fv-visually-hidden {');
      expect(tokenDeclarations).toContain('clip-path: inset(50%);');
    });
  });

  describe('mode media rules', () => {
    /**
     * The body of the `@media (<query>)` block: brace-matched from its opening
     * brace, because the block holds rule braces of its own that a regular
     * expression would mis-count. Comments are already stripped by
     * `tokenDeclarations`, so prose cannot be mistaken for a declaration.
     */
    function mediaBlock(query: string): string {
      const start = tokenDeclarations.indexOf(`@media (${query})`);
      if (start === -1) {
        throw new Error(`tokens.css declares no @media (${query}) block`);
      }
      const open = tokenDeclarations.indexOf('{', start);
      let depth = 0;
      for (let index = open; index < tokenDeclarations.length; index += 1) {
        const character = tokenDeclarations.charAt(index);
        if (character === '{') {
          depth += 1;
        } else if (character === '}') {
          depth -= 1;
          if (depth === 0) {
            return tokenDeclarations.slice(open + 1, index);
          }
        }
      }
      throw new Error(`@media (${query}) block is never closed`);
    }

    it('neutralises motion when the user asks for reduced motion', () => {
      const reduce = mediaBlock('prefers-reduced-motion: reduce');

      // The token override reaches CSS consumers; the universal rule's
      // `!important` is what reaches the inline `transition` styles the
      // components build from `theme.transition`, since a media query cannot
      // rewrite a normal-priority inline declaration.
      expect(reduce).toContain('--fv-transition-fast: 0ms;');
      expect(reduce).toContain('transition-duration: 0ms !important;');
    });

    it('restores in forced colors the boundaries the design draws with fill and elevation', () => {
      const forced = mediaBlock('forced-colors: active');

      for (const selector of ['[data-fv-card]', '[data-fv-badge]', 'button', "th[scope='col']"]) {
        expect(forced, selector).toContain(`${selector} {`);
      }
      expect(forced).toContain('border: var(--fv-border-width) solid');
      // The button rule must outrank the primitive's inline `border` shorthand.
      expect(forced).toContain('border: var(--fv-border-width) solid !important;');
    });

    it('recolours Recharts tick labels, which Recharts 3 mounts under the tick-label group', () => {
      const forced = mediaBlock('forced-colors: active');

      // A tick's `<line>` sits in a `recharts-cartesian-axis-tick` group while
      // its `<text>` sits in a sibling `recharts-cartesian-axis-tick-label`
      // group, so a selector naming only the `-tick` group matches no label.
      expect(forced).toContain('.recharts-cartesian-axis-tick-label text');
      expect(forced).toContain('.recharts-cartesian-axis-tick-value');
      expect(forced).toContain('fill: currentColor !important;');
    });
  });
});
