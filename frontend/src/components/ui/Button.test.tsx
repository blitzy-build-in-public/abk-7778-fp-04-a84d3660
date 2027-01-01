/**
 * Behavioural tests for the button primitive (AAP 0.6.2, 0.6.3, 0.6.5, 0.14.2).
 *
 * `Button` is the dashboard's single `<button>`, so what is asserted here is
 * the tone contract every caller inherits: the pointer states take their fills
 * from `theme.ts`, the `ghost` tone gives visible feedback over the `Card` and
 * header surfaces it sits on instead of stepping to their own `surface` fill,
 * and a disabled control stays on its resting fill. Inline declarations are
 * read through `element.style` rather than `toHaveStyle`: jsdom's CSSOM
 * normalises what it stores (hex colours become `rgb()`), so the assertions
 * compare the parsed property values with the tokens in `theme.ts`.
 */
import { fireEvent, render } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import { colors, transition } from '../../theme';
import { Button } from './Button';
import type { ButtonVariant } from './Button';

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

/** One variant, so the disabled case runs against every tone in the table. */
interface VariantCase {
  readonly name: string;
  readonly variant: ButtonVariant;
}

const VARIANTS: readonly VariantCase[] = [
  { name: 'primary', variant: 'primary' },
  { name: 'secondary', variant: 'secondary' },
  { name: 'danger', variant: 'danger' },
  { name: 'ghost', variant: 'ghost' },
];

/**
 * Each variant's resting fill as jsdom stores it: a disabled control keeps it
 * whatever pointer events arrive.
 */
const RESTING_FILL: Record<ButtonVariant, string> = {
  primary: rgbOf(colors.primary),
  secondary: rgbOf(colors.control),
  danger: rgbOf(colors.critical),
  ghost: 'transparent',
};

/** Renders one `<Button>` in a variant and returns its button element. */
function renderButton(variant: ButtonVariant, disabled = false): HTMLButtonElement {
  const { container } = render(
    <Button variant={variant} disabled={disabled}>
      Action
    </Button>,
  );
  const button = container.querySelector('button');
  if (!(button instanceof HTMLButtonElement)) {
    throw new Error(`Button rendered no <button> for the ${variant} variant`);
  }
  return button;
}

describe('ghost tone pointer states', () => {
  it('hover paints colors.border, a fill distinct from the surface it sits on', () => {
    const button = renderButton('ghost');

    // The bare-text action is transparent at rest, over whatever surface holds it.
    expect(button.style.backgroundColor).toBe('transparent');
    expect(button.style.transition).toBe(`background-color ${transition}`);

    fireEvent.mouseEnter(button);
    expect(button.style.backgroundColor).toBe(rgbOf(colors.border));
    // The hover fill has to read against the Card and header fills it sits on,
    // which are both `colors.surface` (QA finding F40).
    expect(button.style.backgroundColor).not.toBe(rgbOf(colors.surface));
  });

  it('press paints colors.neutral and release returns to the hover fill', () => {
    const button = renderButton('ghost');

    fireEvent.mouseEnter(button);
    fireEvent.mouseDown(button);
    expect(button.style.backgroundColor).toBe(rgbOf(colors.neutral));

    fireEvent.mouseUp(button);
    expect(button.style.backgroundColor).toBe(rgbOf(colors.border));
  });

  it('leaving while pressed restores the transparent resting fill', () => {
    const button = renderButton('ghost');

    fireEvent.mouseEnter(button);
    fireEvent.mouseDown(button);
    expect(button.style.backgroundColor).toBe(rgbOf(colors.neutral));

    fireEvent.mouseLeave(button);
    expect(button.style.backgroundColor).toBe('transparent');
  });
});

describe('secondary tone pointer states', () => {
  it('hover paints colors.border, press colors.neutral, and leave the control fill', () => {
    const button = renderButton('secondary');

    expect(button.style.backgroundColor).toBe(rgbOf(colors.control));

    fireEvent.mouseEnter(button);
    expect(button.style.backgroundColor).toBe(rgbOf(colors.border));

    fireEvent.mouseDown(button);
    expect(button.style.backgroundColor).toBe(rgbOf(colors.neutral));

    fireEvent.mouseUp(button);
    expect(button.style.backgroundColor).toBe(rgbOf(colors.border));

    fireEvent.mouseLeave(button);
    expect(button.style.backgroundColor).toBe(rgbOf(colors.control));
  });
});

describe('disabled pointer states', () => {
  it.each(VARIANTS)('$name: a disabled button keeps its resting fill through hover and press', ({
    variant,
  }) => {
    const button = renderButton(variant, true);

    expect(button.disabled).toBe(true);
    expect(button.style.backgroundColor).toBe(RESTING_FILL[variant]);

    fireEvent.mouseEnter(button);
    expect(button.style.backgroundColor).toBe(RESTING_FILL[variant]);

    fireEvent.mouseDown(button);
    expect(button.style.backgroundColor).toBe(RESTING_FILL[variant]);

    fireEvent.mouseLeave(button);
    expect(button.style.backgroundColor).toBe(RESTING_FILL[variant]);
  });
});
