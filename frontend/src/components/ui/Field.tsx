/**
 * Form field primitives — `Field`, `TextInput`, `Select` and `TextArea`.
 *
 * Plan 0.6.2 maps `Field` to this file with the props `label`, `hint`, `error`
 * and `children`; plan 0.6.5 makes the primitives the only place a raw
 * `<input>`, `<select>` or `<textarea>` exists in the dashboard. Every form in
 * the product therefore describes and validates itself through the same
 * wiring: login, the alert rule editor, the deploy form, image pull, log
 * search, users and the SLA report.
 *
 * The wiring is published through context rather than by cloning children:
 * `Field` resolves the control id, the `aria-describedby` list and the
 * invalid/required flags once and the three controls read them, so a call site
 * writes `<Field label="Host name"><TextInput ... /></Field>` and gets the
 * label association, the hint and error descriptions, `aria-invalid` and
 * `required` with no boilerplate. An explicit `id`, `aria-describedby`,
 * `aria-invalid` or `required` on the control always wins over the context,
 * because a caller who supplied one is describing the control from outside the
 * field.
 *
 * Styling obeys the design-layer contract (plan 0.6.5): every colour, length,
 * radius and shadow comes from `theme.ts` and no literal is written here. A
 * control paints the `control` fill — a step below the `surface` a `Card`
 * paints — and draws `borderWidth` of `colors.border`, so a field inside a
 * panel has both a distinct well and a visible edge. The global
 * `*:focus-visible` ring in `styles/tokens.css` is the one focus indicator:
 * this file never suppresses it with `outline: 'none'`.
 */
import { createContext, useContext, useId, useMemo } from 'react';
import type {
  AriaAttributes,
  CSSProperties,
  InputHTMLAttributes,
  ReactElement,
  ReactNode,
  Ref,
  SelectHTMLAttributes,
  TextareaHTMLAttributes,
} from 'react';

import {
  borderWidth,
  colors,
  fonts,
  fontSizes,
  lineHeight,
  radii,
  shadows,
  space,
} from '../../theme';

/** The `aria-invalid` value the React types accept; `undefined` omits the attribute. */
type AriaInvalid = AriaAttributes['aria-invalid'];

/* ============================================================================
 * Styles — token references only (plan 0.6.5)
 * ========================================================================== */

const fieldStyle: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[1],
  width: '100%',
};

/** The label and its required marker share one row, `space[1]` apart. */
const labelRowStyle: CSSProperties = {
  display: 'flex',
  alignItems: 'center',
  gap: space[1],
};

const labelStyle: CSSProperties = {
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.tight,
};

/**
 * The required marker is neutral text, not a status colour: plan 0.7.5 reserves
 * the status palette for things that are wrong, and a required field is not.
 */
const requiredMarkerStyle: CSSProperties = {
  color: colors.textMuted,
};

/**
 * Shared by all three controls: the `control` fill — one step below the
 * `surface` a `Card` paints — a `borderWidth` rule in `colors.border` and the
 * first elevation step, so a control inside a panel has both a well of its own
 * and a visible edge. The rule also replaces the browser's own inset border
 * that Chrome would otherwise paint as a 2px grey frame around every field.
 */
const controlStyle: CSSProperties = {
  width: '100%',
  backgroundColor: colors.control,
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  paddingBlock: space[2],
  paddingInline: space[3],
  border: `${borderWidth} solid ${colors.border}`,
  borderRadius: radii.sm,
  boxShadow: shadows[1],
};

/** A textarea starts from the control box and is the one control a user may resize. */
const textAreaStyle: CSSProperties = {
  ...controlStyle,
  resize: 'vertical',
};

const hintStyle: CSSProperties = {
  margin: 0,
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.normal,
};

const errorStyle: CSSProperties = {
  margin: 0,
  // `criticalText` is the critical tone for text on the dark surfaces: the
  // status `critical` fill (#b91c1c) measures 2.76:1 on `bg`, below the 4.5:1
  // WCAG AA minimum for 12px text, while this tone measures 6.45:1 on `bg` and
  // 5.29:1 on `surface`.
  color: colors.criticalText,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.normal,
};

/* ============================================================================
 * Field context
 * ========================================================================== */

/**
 * What `Field` hands its control: the id the label points at, the space-joined
 * `aria-describedby` of the hint and error that actually rendered, and the two
 * flags the control mirrors onto itself.
 */
interface FieldContextValue {
  readonly inputId: string;
  readonly describedBy: string | undefined;
  readonly invalid: boolean;
  readonly required: boolean;
}

/**
 * Module-scoped and deliberately not exported: the only consumers are the three
 * controls below, and keeping it internal stops a feature reaching into a
 * field's wiring instead of rendering through the primitives. `null` means the
 * control renders outside a `Field`, which is a supported state — it then uses
 * only the attributes it was given.
 */
const FieldContext = createContext<FieldContextValue | null>(null);

/**
 * Whether a `ReactNode` slot has anything to render. `0` is a legitimate node
 * (a count in a hint), so only `null`, `undefined`, `false` and the empty
 * string count as absent.
 */
function isPresent(node: ReactNode): boolean {
  return node !== null && node !== undefined && node !== false && node !== '';
}

/* ============================================================================
 * Field
 * ========================================================================== */

export interface FieldProps {
  /** Label content, rendered in a real `<label>` bound to the control's id. */
  label: ReactNode;
  /**
   * The control's id when the caller owns it. Without it `Field` generates one
   * and the control takes it from the context, so the label and the control
   * share one id either way.
   */
  htmlFor?: string;
  /** Helper text under the control; referenced by the control's `aria-describedby`. */
  hint?: ReactNode;
  /** Validation message; a non-empty value makes the control `aria-invalid`. */
  error?: string;
  /**
   * Marks the field required: a visible marker on the label and the native
   * `required` attribute on the control, so the requirement is conveyed by
   * semantics rather than by the marker alone.
   */
  required?: boolean;
  /** The control inside the field, normally one `TextInput`, `Select` or `TextArea`. */
  children: ReactNode;
}

/**
 * Wraps one control with its label, hint and error, and publishes the wiring
 * its control reads from `FieldContext`.
 */
export function Field({
  label,
  htmlFor,
  hint,
  error,
  required = false,
  children,
}: FieldProps): ReactElement {
  const generatedId = useId();
  // One generated base id feeds the control id (unless `htmlFor` supplies it)
  // and both description ids, so two `Field`s on one screen cannot collide.
  const baseId = `fv-field-${generatedId}`;
  const inputId = htmlFor ?? baseId;

  // A whitespace-only error counts as absent: it would otherwise make the
  // control `aria-invalid` while `aria-describedby` pointed at a paragraph that
  // reads as nothing.
  const errorText = error !== undefined && error.trim() !== '' ? error : undefined;
  const hasHint = isPresent(hint);

  const hintId = hasHint ? `${baseId}-hint` : undefined;
  const errorId = errorText === undefined ? undefined : `${baseId}-error`;
  const describedBy =
    [hintId, errorId].filter((value): value is string => value !== undefined).join(' ') ||
    undefined;
  const invalid = errorText !== undefined;

  // Memoised so a `Field` re-render with unchanged wiring does not re-render
  // memoised children through a fresh context value.
  const contextValue = useMemo<FieldContextValue>(
    () => ({ inputId, describedBy, invalid, required }),
    [inputId, describedBy, invalid, required],
  );

  return (
    <FieldContext.Provider value={contextValue}>
      <div style={fieldStyle}>
        <div style={labelRowStyle}>
          <label htmlFor={inputId} style={labelStyle}>
            {label}
          </label>
          {required ? (
            // The marker sits beside the `<label>` rather than inside it, so the
            // label's text is exactly the label and the accessible name stays
            // clean. The native `required` attribute is what tells assistive
            // technology the field is required; the marker is decorative and
            // stays out of the accessibility tree instead of being read out.
            <span aria-hidden="true" style={requiredMarkerStyle}>
              *
            </span>
          ) : null}
        </div>
        {children}
        {hasHint ? (
          <p id={hintId} style={hintStyle}>
            {hint}
          </p>
        ) : null}
        {errorText === undefined ? null : (
          <p id={errorId} style={errorStyle}>
            {errorText}
          </p>
        )}
      </div>
    </FieldContext.Provider>
  );
}

/* ============================================================================
 * Control wiring
 * ========================================================================== */

/** A control's own accessibility props, before the enclosing `Field` fills the gaps. */
interface ControlOwnProps {
  readonly id: string | undefined;
  readonly describedBy: string | undefined;
  readonly ariaInvalid: AriaInvalid | undefined;
  readonly required: boolean | undefined;
}

/** The accessibility props a control renders once `FieldContext` has filled the gaps. */
interface ControlWiring {
  readonly id: string | undefined;
  readonly describedBy: string | undefined;
  readonly ariaInvalid: AriaInvalid | undefined;
  readonly required: boolean;
}

/**
 * Merges a control's own props with the enclosing `Field`'s wiring. An explicit
 * prop wins over the context: a control given its own `id` or
 * `aria-describedby` is described by something outside the field, and
 * overriding it would break that association.
 *
 * Outside a `Field` the hook is inert — `id` and `aria-describedby` stay as
 * given, `aria-invalid` is omitted and `required` comes only from the control's
 * own prop.
 */
function useControlWiring(own: ControlOwnProps): ControlWiring {
  const field = useContext(FieldContext);

  return {
    id: own.id ?? field?.inputId,
    describedBy: own.describedBy ?? field?.describedBy,
    // Omitted rather than `false` when nothing is wrong, so a valid control
    // never carries the attribute at all.
    ariaInvalid: own.ariaInvalid ?? (field?.invalid === true ? true : undefined),
    required: own.required ?? field?.required ?? false,
  };
}

/* ============================================================================
 * TextInput
 * ========================================================================== */

export interface TextInputProps extends InputHTMLAttributes<HTMLInputElement> {
  /**
   * React 19 takes `ref` as an ordinary prop of a function component; it points
   * at the `<input>`. Declared here because `InputHTMLAttributes` does not
   * carry it.
   */
  ref?: Ref<HTMLInputElement>;
}

/**
 * Single-line text control. `type` is deliberately left in the spread props, so
 * `email`, `password`, `number`, `datetime-local` and every other native input
 * type pass through unchanged with their native keyboard behaviour.
 */
export function TextInput({
  id,
  style,
  ref,
  'aria-describedby': ariaDescribedBy,
  'aria-invalid': ariaInvalid,
  required,
  ...rest
}: TextInputProps): ReactElement {
  const wiring = useControlWiring({
    id,
    describedBy: ariaDescribedBy,
    ariaInvalid,
    required,
  });

  return (
    <input
      {...rest}
      ref={ref}
      id={wiring.id}
      aria-describedby={wiring.describedBy}
      aria-invalid={wiring.ariaInvalid}
      required={wiring.required}
      style={{ ...controlStyle, ...style }}
    />
  );
}

/* ============================================================================
 * Select
 * ========================================================================== */

export interface SelectProps extends SelectHTMLAttributes<HTMLSelectElement> {
  /** React 19 ref prop; it points at the `<select>`. */
  ref?: Ref<HTMLSelectElement>;
}

/**
 * Native `<select>`. Its `<option>`s arrive as children — there is no `options`
 * prop — and the element keeps its own type-ahead, arrow-key and listbox
 * behaviour, which is this control's keyboard path.
 */
export function Select({
  id,
  style,
  ref,
  'aria-describedby': ariaDescribedBy,
  'aria-invalid': ariaInvalid,
  required,
  ...rest
}: SelectProps): ReactElement {
  const wiring = useControlWiring({
    id,
    describedBy: ariaDescribedBy,
    ariaInvalid,
    required,
  });

  return (
    <select
      {...rest}
      ref={ref}
      id={wiring.id}
      aria-describedby={wiring.describedBy}
      aria-invalid={wiring.ariaInvalid}
      required={wiring.required}
      style={{ ...controlStyle, ...style }}
    />
  );
}

/* ============================================================================
 * TextArea
 * ========================================================================== */

export interface TextAreaProps extends TextareaHTMLAttributes<HTMLTextAreaElement> {
  /** React 19 ref prop; it points at the `<textarea>`. */
  ref?: Ref<HTMLTextAreaElement>;
}

/**
 * Multi-line text control for the inputs that need it — alert annotations, log
 * queries — resizable vertically so it cannot widen its form column.
 */
export function TextArea({
  id,
  style,
  ref,
  'aria-describedby': ariaDescribedBy,
  'aria-invalid': ariaInvalid,
  required,
  ...rest
}: TextAreaProps): ReactElement {
  const wiring = useControlWiring({
    id,
    describedBy: ariaDescribedBy,
    ariaInvalid,
    required,
  });

  return (
    <textarea
      {...rest}
      ref={ref}
      id={wiring.id}
      aria-describedby={wiring.describedBy}
      aria-invalid={wiring.ariaInvalid}
      required={wiring.required}
      style={{ ...textAreaStyle, ...style }}
    />
  );
}
