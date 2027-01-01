/**
 * Behavioural tests for the status badge primitive (AAP 0.6.2, 0.6.3, 0.7.5).
 *
 * The badge is the only place a status becomes a colour, so what is asserted
 * here is the contract every status surface in the dashboard inherits: one
 * non-interactive `<span>` carrying its label as its only text, the tone's
 * fill from `theme.ts` and no styling literal of its own.
 *
 * Inline declarations are read through `element.style` rather than
 * `toHaveStyle`: jsdom's CSSOM normalises the values it stores (it drops the
 * quotes around font family names), so the assertions compare the parsed
 * property values with the same token the component renders.
 */
import { render } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import type { HostStatus } from '../../api/types';
import { colors, fonts, fontSizes, lineHeight, radii, space } from '../../theme';
import { StatusBadge, hostStatusLabel, hostStatusTone } from './Badge';
import type { StatusTone } from './Badge';

/** Every tone the primitive claims, so a new one cannot skip the fill assertions. */
const TONES: readonly StatusTone[] = ['up', 'down', 'warning', 'critical', 'neutral'];

/** The fill each tone must resolve to from the design tokens (AAP 0.6.3). */
const EXPECTED_FILLS: Record<StatusTone, string> = {
  up: colors.success,
  down: colors.critical,
  warning: colors.warning,
  critical: colors.critical,
  neutral: colors.neutral,
};

/**
 * `fontFamily` as jsdom stores it: the CSSOM drops the quotes around the family
 * names, so `system-ui, -apple-system, BlinkMacSystemFont, 'Segoe UI', ...`
 * reads back unquoted. Comparing against the stripped token keeps the assertion
 * tied to `theme.ts` instead of to a copy of the stack.
 */
const FONT_FAMILY_WITHOUT_QUOTES = fonts.body.replaceAll("'", '');

/** Renders one badge and returns its single element. */
function renderBadge(tone: StatusTone, label: string, title?: string): HTMLElement {
  const { container } = render(<StatusBadge tone={tone} label={label} title={title} />);
  const span = container.querySelector('span');
  if (span === null) {
    throw new Error('StatusBadge rendered no <span>');
  }
  return span;
}

describe('StatusBadge', () => {
  it('renders exactly one span whose only text is the label', () => {
    const { container } = render(<StatusBadge tone="up" label="Online" />);

    expect(container.children).toHaveLength(1);
    const badge = container.firstElementChild;
    expect(badge?.tagName).toBe('SPAN');
    expect(badge?.childElementCount).toBe(0);
    expect(badge?.textContent).toBe('Online');
  });

  it('forwards the title as a tooltip when supplied and omits the attribute otherwise', () => {
    expect(renderBadge('down', 'Down', 'last report 4m ago').getAttribute('title')).toBe(
      'last report 4m ago',
    );

    const { container } = render(<StatusBadge tone="up" label="Up" />);
    expect(container.querySelector('span')?.hasAttribute('title')).toBe(false);
  });

  it('stays non-interactive: no role, accessible-name attribute, tabindex or click handler', () => {
    const badge = renderBadge('critical', 'Firing', 'rule cpu > 90%');

    expect(badge.getAttribute('role')).toBeNull();
    expect(badge.getAttribute('aria-label')).toBeNull();
    expect(badge.getAttribute('tabindex')).toBeNull();
    expect(badge.getAttribute('aria-hidden')).toBeNull();
    expect(badge.hasAttribute('onclick')).toBe(false);
    // Nothing inside the badge is focusable either: a badge never takes focus.
    expect(badge.tabIndex).toBe(-1);
  });

  it('fills each tone from the theme palette', () => {
    for (const tone of TONES) {
      const badge = renderBadge(tone, tone);
      // jsdom stores hex colours as rgb() in the inline declaration; reading the
      // declared value keeps the comparison against the palette token itself.
      expect(badge.style.backgroundColor, `background of tone ${tone}`).toBe(
        rgbOf(EXPECTED_FILLS[tone]),
      );
    }
  });

  it('draws every tone on the shared layout and type scale with no border', () => {
    for (const tone of TONES) {
      const { style } = renderBadge(tone, tone);

      expect(style.display, `display of ${tone}`).toBe('inline-flex');
      expect(style.alignItems, `alignItems of ${tone}`).toBe('center');
      expect(style.gap, `gap of ${tone}`).toBe(space[1]);
      expect(style.borderRadius, `borderRadius of ${tone}`).toBe(radii.sm);
      expect(style.color, `color of ${tone}`).toBe(rgbOf(colors.text));
      expect(style.fontFamily, `fontFamily of ${tone}`).toBe(FONT_FAMILY_WITHOUT_QUOTES);
      expect(style.fontSize, `fontSize of ${tone}`).toBe(fontSizes.xs);
      expect(style.lineHeight, `lineHeight of ${tone}`).toBe(String(lineHeight.tight));
      expect(style.textTransform, `textTransform of ${tone}`).toBe('uppercase');
      expect(style.whiteSpace, `whiteSpace of ${tone}`).toBe('nowrap');

      // A badge declares no border: the fill alone carries the state (AAP 0.6.5).
      expect(style.border, `border of ${tone}`).toBe('');
      expect(style.borderWidth, `borderWidth of ${tone}`).toBe('');
      expect(style.borderStyle, `borderStyle of ${tone}`).toBe('');
    }
  });

  it('pads the capsule on the space scale: 4px block, 8px inline', () => {
    for (const tone of TONES) {
      const { style } = renderBadge(tone, tone);

      // Logical properties: React writes them through `setProperty`, so they are
      // read back by their CSS names.
      expect(style.getPropertyValue('padding-block'), `padding-block of ${tone}`).toBe(space[1]);
      expect(style.getPropertyValue('padding-inline'), `padding-inline of ${tone}`).toBe(space[2]);
    }
  });
});

describe('hostStatusTone', () => {
  it('maps every HostStatus to the tone the design names', () => {
    const expected: Record<HostStatus, StatusTone> = {
      pending: 'neutral',
      up: 'up',
      degraded: 'warning',
      down: 'critical',
      auth_failed: 'critical',
      disabled: 'neutral',
    };

    for (const [status, tone] of Object.entries(expected) as [HostStatus, StatusTone][]) {
      expect(hostStatusTone(status), `tone of ${status}`).toBe(tone);
    }
  });

  it('gives every member of the union a tone the badge can fill', () => {
    const statuses: readonly HostStatus[] = [
      'pending',
      'up',
      'degraded',
      'down',
      'auth_failed',
      'disabled',
    ];

    for (const status of statuses) {
      expect(TONES, `tone for ${status}`).toContain(hostStatusTone(status));
    }
  });
});

describe('hostStatusLabel', () => {
  it('maps every HostStatus to the word the operator reads', () => {
    const expected: Record<HostStatus, string> = {
      pending: 'pending',
      up: 'up',
      degraded: 'degraded',
      down: 'down',
      auth_failed: 'Auth failed',
      disabled: 'disabled',
    };

    for (const [status, label] of Object.entries(expected) as [HostStatus, string][]) {
      expect(hostStatusLabel(status), `label of ${status}`).toBe(label);
    }
  });

  it('returns a status outside the union as it arrived rather than inventing a word', () => {
    // Only a backend newer than this bundle can hand over one of these, so the
    // union type cannot express it at the call site.
    const fromNewerBackend = 'paused' as unknown as HostStatus;

    expect(hostStatusLabel(fromNewerBackend)).toBe('paused');
  });
});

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
