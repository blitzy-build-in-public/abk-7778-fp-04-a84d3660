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
  fonts,
  lineHeight,
  radii,
  shadows,
  space,
  spacePx,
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
        ['--fv-radius-sm', radii.sm],
        ['--fv-radius-md', radii.md],
        ['--fv-radius-lg', radii.lg],
        ['--fv-border-width', borderWidth],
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
  });
});
