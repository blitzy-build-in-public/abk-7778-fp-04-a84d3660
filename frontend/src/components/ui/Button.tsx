/**
 * Button — the one <button> primitive of the dashboard (plan 0.6.2, 0.6.5).
 *
 * Every primitive and screen composes this component instead of writing a raw
 * <button>, so keyboard activation, the focus ring, the disabled explanation
 * and the token palette are defined once. Native button attributes spread onto
 * the element untouched, which is what lets Tabs render `role="tab"` with
 * `aria-selected`, `tabIndex` and `onKeyDown`, and TimeRangePicker render
 * `aria-pressed`.
 *
 * Styling is one inline `CSSProperties` object built from `theme.ts` tokens:
 * the design layer contract forbids a colour, spacing, radius, shadow or font
 * value anywhere outside `styles/tokens.css` and `theme.ts`. The global
 * `*:focus-visible` ring in `styles/tokens.css` is the focus indicator and is
 * never restated or suppressed here.
 */
import { useId, useState } from 'react';
import type {
  ButtonHTMLAttributes,
  CSSProperties,
  FocusEvent,
  MouseEvent,
  ReactElement,
  Ref,
} from 'react';

import {
  borderWidth,
  colors,
  fonts,
  fontSizes,
  lineHeight,
  radii,
  space,
  transition,
} from '../../theme';

export type ButtonVariant = 'primary' | 'secondary' | 'danger' | 'ghost';
export type ButtonSize = 'xs' | 'sm' | 'md';

/**
 * Props of {@link Button}: every native `<button>` attribute passes through
 * untouched, plus the variant, size, loading and disabled-reason options that
 * select the token palette.
 */
export interface ButtonProps extends ButtonHTMLAttributes<HTMLButtonElement> {
  /** Visual weight; defaults to `primary`. */
  variant?: ButtonVariant;
  /**
   * `xs` is the compact size for tightly packed control groups, `sm` the dense
   * size for tables, tabs and toolbars; `md` is the default.
   */
  size?: ButtonSize;
  /** Disables the control, sets `aria-busy` and renders a static busy marker. */
  loading?: boolean;
  /** Native `disabled`; `disabledReason` also disables the control. */
  disabled?: boolean;
  /** Defaults to `button`, so a Button inside a form never submits by accident. */
  type?: 'button' | 'submit' | 'reset';
  /**
   * Says why the action is unavailable (plan 0.7.5). Disables the control and
   * renders the reason as visible text wired to `aria-describedby`, so a
   * `viewer` sees why the action is unavailable instead of a dead control.
   */
  disabledReason?: string;
  /** Ref to the underlying <button>, for roving focus or arrow-key navigation. */
  ref?: Ref<HTMLButtonElement>;
}

/**
 * Padding, type size and radius per size. `md` reaches the 44-pixel touch
 * target the accessibility guidance asks for; `sm` is the dense size; `xs`
 * carries the `Badge` capsule's own metrics — 4px/8px padding, 12px text, 4px
 * radius — for a control group packed tightly enough that the `sm` step would
 * re-wrap it. Each value is a `theme.ts` token, so the compact size adds no
 * spacing, type or radius literal to the tree (plan 0.6.5).
 */
const SIZE_STYLES: Record<ButtonSize, CSSProperties> = {
  xs: {
    paddingBlock: space[1],
    paddingInline: space[2],
    fontSize: fontSizes.xs,
    borderRadius: radii.sm,
  },
  sm: {
    paddingBlock: space[1],
    paddingInline: space[3],
    fontSize: fontSizes.sm,
    borderRadius: radii.sm,
  },
  md: {
    paddingBlock: space[3],
    paddingInline: space[5],
    fontSize: fontSizes.md,
    borderRadius: radii.md,
  },
};

interface VariantTone {
  readonly color: string;
  readonly background: string;
  readonly border: string;
  readonly hover: string;
  readonly pressed: string;
}

/*
 * DESIGN_SYSTEM_GAP: theme.ts exports one tone per hue and no hover/pressed
 * step, so `secondary` and `ghost` step to existing neutral tokens while
 * `primary` and `danger` derive their hover and pressed shades from their own
 * token with color-mix() — every colour still resolves to a theme token, and
 * no literal is written here.
 * `secondary` takes the `colors.control` fill and a `borderWidth` rule in
 * `colors.border` — the fill-and-border pair `Field` gives every control — so
 * the button keeps a well of its own and a visible edge inside a `Card` or
 * `StateMessage` panel, whose `surface` fill it would otherwise share with no
 * border of its own. `ghost` steps its hover fill to `colors.border` and its
 * pressed fill to `colors.neutral`, because a hover fill equal to `surface`
 * would be invisible on the `Card` and header surfaces it sits on. The filled
 * variants carry a body of colour and `ghost` is a deliberate bare-text
 * action, so those three keep `none`.
 * A11Y: colors.text on colors.primary computes 4.2:1, below the WCAG AA 4.5:1
 * guidance for normal text; the palette carries no on-primary token, so the
 * pair is kept as the design layer defines it for designer review.
 */
const VARIANT_TONES: Record<ButtonVariant, VariantTone> = {
  primary: {
    color: colors.text,
    background: colors.primary,
    border: 'none',
    hover: `color-mix(in srgb, ${colors.primary} 90%, ${colors.text})`,
    pressed: `color-mix(in srgb, ${colors.primary} 84%, ${colors.bg})`,
  },
  secondary: {
    color: colors.text,
    background: colors.control,
    border: `${borderWidth} solid ${colors.border}`,
    hover: colors.border,
    pressed: colors.neutral,
  },
  danger: {
    color: colors.text,
    background: colors.critical,
    border: 'none',
    hover: `color-mix(in srgb, ${colors.critical} 90%, ${colors.text})`,
    pressed: `color-mix(in srgb, ${colors.critical} 84%, ${colors.bg})`,
  },
  ghost: {
    color: colors.text,
    background: 'transparent',
    border: 'none',
    hover: colors.border,
    pressed: colors.neutral,
  },
};

const BASE_STYLE: CSSProperties = {
  display: 'inline-flex',
  alignItems: 'center',
  justifyContent: 'center',
  gap: space[2],
  margin: 0,
  // Each variant's own `border` restates this below: `none` strips the native
  // button border where the fill or the bare-text `ghost` treatment carries the
  // control, while `secondary` draws a `borderWidth` edge in `colors.border` so
  // it keeps a visible boundary on a panel of its own fill.
  border: 'none',
  appearance: 'none',
  fontFamily: fonts.body,
  lineHeight: lineHeight.tight,
  textAlign: 'center',
  transition: `background-color ${transition}`,
};

/**
 * Wrapper used only when a `disabledReason` exists: it stacks the hint under
 * the control without changing the DOM of the common reason-less button, so
 * Tabs and TimeRangePicker keep the button as their direct flex child.
 */
const REASON_WRAPPER_STYLE: CSSProperties = {
  display: 'inline-flex',
  flexDirection: 'column',
  alignItems: 'flex-start',
  gap: space[1],
};

const REASON_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.normal,
  maxWidth: '100%',
};

/**
 * Static busy marker: no keyframes or animation exist in the design layer.
 * The largest radius token rounds the square box into a circle — the browser
 * scales the corners down to half the box, as it does for a percentage radius
 * — so the dot carries no radius literal of its own (plan 0.6.5).
 */
const BUSY_MARKER_STYLE: CSSProperties = {
  display: 'inline-block',
  inlineSize: space[2],
  blockSize: space[2],
  flex: 'none',
  borderRadius: radii.lg,
  backgroundColor: 'currentColor',
};

/** Resolves the resting, hovered or pressed background for a variant tone. */
function resolveBackground(
  tone: VariantTone,
  interactive: boolean,
  hovered: boolean,
  pressed: boolean,
): string {
  if (!interactive) {
    return tone.background;
  }
  if (pressed) {
    return tone.pressed;
  }
  if (hovered) {
    return tone.hover;
  }
  return tone.background;
}

/**
 * The dashboard's only `<button>`: native button attributes spread onto the
 * element untouched and every visual value comes from `theme.ts` tokens.
 */
export function Button({
  variant = 'primary',
  size = 'md',
  loading = false,
  disabled = false,
  type = 'button',
  disabledReason,
  children,
  ref,
  title,
  'aria-describedby': ariaDescribedBy,
  onMouseEnter,
  onMouseLeave,
  onMouseDown,
  onMouseUp,
  onBlur,
  ...rest
}: ButtonProps): ReactElement {
  const hintId = useId();
  // Inline styles cannot express :hover/:active, so the pointer state lives in
  // component state and is driven by the events below.
  const [hovered, setHovered] = useState(false);
  const [pressed, setPressed] = useState(false);

  const hasDisabledReason = disabledReason !== undefined && disabledReason !== '';
  const isDisabled = disabled || loading || hasDisabledReason;
  const interactive = !isDisabled;

  const tone = VARIANT_TONES[variant];
  const buttonStyle: CSSProperties = {
    ...BASE_STYLE,
    ...SIZE_STYLES[size],
    backgroundColor: resolveBackground(tone, interactive, hovered, pressed),
    border: tone.border,
    color: tone.color,
    cursor: interactive ? 'pointer' : 'not-allowed',
    // DESIGN_SYSTEM_GAP: theme.ts has no disabled-state tone, so the
    // resting palette is dimmed with an opacity scalar rather than a new
    // colour. A loading button keeps full strength: its busy marker carries
    // the state.
    opacity: disabled || hasDisabledReason ? 0.6 : 1,
  };

  const describedBy = hasDisabledReason
    ? ariaDescribedBy === undefined || ariaDescribedBy === ''
      ? hintId
      : `${ariaDescribedBy} ${hintId}`
    : ariaDescribedBy;

  // Every handler the component owns runs the caller's handler first, so a
  // caller's pointer or blur logic is never overwritten. onKeyDown, onFocus
  // and onClick pass through the native spread untouched.
  const handleMouseEnter = (event: MouseEvent<HTMLButtonElement>): void => {
    onMouseEnter?.(event);
    if (interactive) {
      setHovered(true);
    }
  };

  const handleMouseLeave = (event: MouseEvent<HTMLButtonElement>): void => {
    onMouseLeave?.(event);
    setHovered(false);
    setPressed(false);
  };

  const handleMouseDown = (event: MouseEvent<HTMLButtonElement>): void => {
    onMouseDown?.(event);
    if (interactive) {
      setPressed(true);
    }
  };

  const handleMouseUp = (event: MouseEvent<HTMLButtonElement>): void => {
    onMouseUp?.(event);
    setPressed(false);
  };

  const handleBlur = (event: FocusEvent<HTMLButtonElement>): void => {
    onBlur?.(event);
    setPressed(false);
  };

  // `onFocus`, `onKeyDown`, `onClick`, `role`, `aria-selected`, `aria-pressed`,
  // `tabIndex` and every other native attribute arrive through `rest`: Enter
  // and Space activation and Tab order are the native button's own, and
  // nothing here intercepts them.
  const control = (
    <button
      {...rest}
      ref={ref}
      type={type}
      disabled={isDisabled}
      aria-busy={loading || undefined}
      aria-disabled={isDisabled || undefined}
      aria-describedby={describedBy}
      title={hasDisabledReason ? disabledReason : title}
      style={buttonStyle}
      onMouseEnter={handleMouseEnter}
      onMouseLeave={handleMouseLeave}
      onMouseDown={handleMouseDown}
      onMouseUp={handleMouseUp}
      onBlur={handleBlur}
    >
      {loading ? <span aria-hidden="true" style={BUSY_MARKER_STYLE} /> : null}
      {children}
    </button>
  );

  if (!hasDisabledReason) {
    return control;
  }

  return (
    <span style={REASON_WRAPPER_STYLE}>
      {control}
      <span id={hintId} style={REASON_STYLE}>
        {disabledReason}
      </span>
    </span>
  );
}

/**
 * Default export alongside the named one: the folder's primitives are named
 * exports, and a default import resolves to the same component.
 */
export default Button;
