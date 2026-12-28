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
 * `Field` resolves the `aria-describedby` list and the invalid/required flags
 * once and the three controls read them, so a call site writes
 * `<Field label="Host name"><TextInput ... /></Field>` and gets the label
 * association, the hint and error descriptions, `aria-invalid` and `required`
 * with no boilerplate. An explicit `aria-describedby`, `aria-invalid` or
 * `required` on the control always wins over the context, because a caller who
 * supplied one is describing the control from outside the field.
 *
 * An explicit `id` on the control wins over the context id for the same reason,
 * and the label follows it: a control that carries its own `id` registers that
 * id with the enclosing `Field`, which points its `<label for>` at the id that
 * actually rendered rather than at the one it would have handed the control
 * itself. A `<label for>` that named anything else would point at no element
 * and leave the control without a label-derived accessible name.
 *
 * Styling obeys the design-layer contract (plan 0.6.5): every colour, length,
 * radius and shadow comes from `theme.ts` and no literal is written here. A
 * control paints the `control` fill — a step below the `surface` a `Card`
 * paints — and draws `borderWidth` of `colors.border`, so a field inside a
 * panel has both a distinct well and a visible edge. The global
 * `*:focus-visible` ring in `styles/tokens.css` is the one focus indicator:
 * this file never suppresses it with `outline: 'none'`. Because `controlStyle`
 * paints that palette inline, overriding the appearance a browser gives a
 * disabled control on its own, each control reads its `disabled` prop and dims
 * itself the way `Button` does.
 */
import {
  createContext,
  useCallback,
  useContext,
  useId,
  useLayoutEffect,
  useMemo,
  useState,
} from 'react';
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

/**
 * DESIGN_SYSTEM_GAP: theme.ts exports no disabled-state tone, so the resting
 * palette is dimmed with an opacity scalar rather than a new colour — the same
 * treatment `Button` applies. `controlStyle` paints the fill, text colour and
 * border inline, which overrides the muted appearance a browser would give a
 * disabled control on its own, so a disabled control has to say it here. An
 * enabled control takes none of this object and renders unchanged.
 */
const disabledControlStyle: CSSProperties = {
  opacity: 0.6,
  cursor: 'not-allowed',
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
 * What `Field` hands its control: the id the label falls back to, the
 * space-joined `aria-describedby` of the hint and error that actually rendered,
 * the two flags the control mirrors onto itself, and the callback a control
 * carrying its own `id` calls so the label can follow the id that element
 * really renders.
 *
 * `registerControlId` has a stable identity for the life of the `Field` and the
 * registration changes nothing else in this value, so a control that registers
 * its id neither re-runs its effect nor re-renders its memoised siblings.
 */
interface FieldContextValue {
  readonly inputId: string;
  readonly describedBy: string | undefined;
  readonly invalid: boolean;
  readonly required: boolean;
  /**
   * Registers the `id` a control rendered from its own `id` prop and returns
   * the function that unregisters it.
   */
  readonly registerControlId: (id: string) => () => void;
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

/**
 * One control's claim on the field's label. The claim is an object rather than
 * the bare id so that two controls inside one field cannot unregister each
 * other's claim when their ids happen to be equal.
 */
interface ControlIdClaim {
  readonly id: string;
}

export interface FieldProps {
  /** Label content, rendered in a real `<label>` bound to the control's id. */
  label: ReactNode;
  /**
   * The id the label falls back to, and the id the control takes from the
   * context when it carries no `id` of its own. Without it `Field` generates
   * one, so the label and the control share one id either way. A control that
   * does carry its own `id` keeps it and registers it here, and the label
   * follows that id, because a `<label for>` must name the element that
   * actually rendered.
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
 * its control reads from `FieldContext`. The label is bound to the id the
 * control actually renders: the id that control registered when it carries one
 * of its own, otherwise `htmlFor`, otherwise the id generated here.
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

  // The ids controls inside this field registered from their own `id` prop.
  // Held beside the context value rather than in it: a registration must not
  // change what the controls read from the context.
  const [controlIdClaims, setControlIdClaims] = useState<readonly ControlIdClaim[]>([]);

  // Stable for the life of the `Field` — `useCallback` over the state setter,
  // which React guarantees is stable — so a control's registration effect
  // re-runs only when that control's own id changes.
  const registerControlId = useCallback((id: string): (() => void) => {
    const claim: ControlIdClaim = { id };
    setControlIdClaims((claims) => [...claims, claim]);
    return () => {
      setControlIdClaims((claims) => claims.filter((candidate) => candidate !== claim));
    };
  }, []);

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

  // A registration beats `htmlFor`: `useControlWiring` gives a control's own
  // `id` precedence over the context id, so `htmlFor` only reaches the DOM as
  // the control's id when the control carries none of its own. Where a caller
  // nests several controls in one field, the most recently registered id is the
  // one the label can name.
  const registeredControlId = controlIdClaims[controlIdClaims.length - 1]?.id;
  const labelForId = registeredControlId ?? inputId;

  // Memoised so a `Field` re-render with unchanged wiring does not re-render
  // memoised children through a fresh context value. A registration changes the
  // label, not this value: `labelForId` stays out of it on purpose.
  const contextValue = useMemo<FieldContextValue>(
    () => ({ inputId, describedBy, invalid, required, registerControlId }),
    [inputId, describedBy, invalid, required, registerControlId],
  );

  return (
    <FieldContext.Provider value={contextValue}>
      <div style={fieldStyle}>
        <div style={labelRowStyle}>
          <label htmlFor={labelForId} style={labelStyle}>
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
          // `role="alert"` makes the message a live region, so an error that
          // appears after a failed submit is announced while focus is still on
          // the submit control; `aria-describedby` alone only reaches assistive
          // technology once focus lands on the control. `role="alert"` already
          // implies `aria-live`, so the attribute is not repeated. The id stays
          // because the control's `aria-describedby` still points at this
          // element. The hint is deliberately not a live region: it is static
          // help, not something that changes in response to an action.
          <p id={errorId} role="alert" style={errorStyle}>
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
 * prop wins over the context: a control given its own `aria-describedby` is
 * described by something outside the field, and overriding it would break that
 * association.
 *
 * `id` follows the same precedence and adds one step: because the `Field`'s
 * label has to point at the element that actually rendered, a control carrying
 * its own `id` registers it with the enclosing `Field` — and unregisters it on
 * unmount or when the id changes — so the `<label for>` names that id instead
 * of the context's. The registration is inert when there is no enclosing
 * `Field` or when the control has no `id` of its own.
 *
 * Outside a `Field` the hook is inert — `id` and `aria-describedby` stay as
 * given, `aria-invalid` is omitted and `required` comes only from the control's
 * own prop.
 */
function useControlWiring(own: ControlOwnProps): ControlWiring {
  const field = useContext(FieldContext);
  const controlId = own.id;
  const registerControlId = field?.registerControlId;

  // A layout effect rather than an effect: the label must name the control's id
  // before the browser paints, so no frame shows a `<label for>` pointing at an
  // element that does not exist. `registerControlId` is stable, so this re-runs
  // only when the control's own id changes.
  useLayoutEffect(() => {
    if (registerControlId === undefined || controlId === undefined) {
      return undefined;
    }
    return registerControlId(controlId);
  }, [registerControlId, controlId]);

  return {
    id: controlId ?? field?.inputId,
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
  disabled,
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
      disabled={disabled}
      aria-describedby={wiring.describedBy}
      aria-invalid={wiring.ariaInvalid}
      required={wiring.required}
      style={{
        ...controlStyle,
        ...(disabled === true ? disabledControlStyle : {}),
        ...style,
      }}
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
  disabled,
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
      disabled={disabled}
      aria-describedby={wiring.describedBy}
      aria-invalid={wiring.ariaInvalid}
      required={wiring.required}
      style={{
        ...controlStyle,
        ...(disabled === true ? disabledControlStyle : {}),
        ...style,
      }}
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
  disabled,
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
      disabled={disabled}
      aria-describedby={wiring.describedBy}
      aria-invalid={wiring.ariaInvalid}
      required={wiring.required}
      style={{
        ...textAreaStyle,
        ...(disabled === true ? disabledControlStyle : {}),
        ...style,
      }}
    />
  );
}
