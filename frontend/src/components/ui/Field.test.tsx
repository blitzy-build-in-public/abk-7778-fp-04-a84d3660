/**
 * Behavioural tests for the form field primitives (AAP 0.6.2, 0.6.5, 0.7.5).
 *
 * `Field` is the only place a label and a control are bound together, so what
 * is asserted here is that the `<label for>` names the element that actually
 * rendered in every combination the props allow: an `id` on the control alone,
 * a `Field` `htmlFor` alone, neither (the generated id) and both together, where
 * the control's own id must win because that is the id the DOM carries. A label
 * pointing anywhere else would leave the control with no label-derived
 * accessible name, which is why these tests check the association itself —
 * through `label.control`, the control's `labels` list and `getByLabelText` —
 * rather than only the id strings.
 *
 * The rest of the contract is the wiring the control reads from the context:
 * `aria-describedby` names only the hint and error that rendered, on ids derived
 * from the generated base, `aria-invalid` appears only for a non-empty error,
 * and `required` mirrors the field. Outside a `Field` a control is inert: it
 * keeps what it was given and gains no association.
 *
 * An error is also announced, not merely described: the message paragraph is a
 * `role="alert"` live region on the same id the control names, so a message
 * that appears after a failed submit reaches assistive technology while focus
 * is still on the submit control, and the hint stays static help. And because
 * `controlStyle` paints fill, border and text colour inline — overriding the
 * user agent's own disabled appearance — each control carries its own disabled
 * state, the dimmed treatment `Button` uses.
 */
import { render } from '@testing-library/react';
import type { ReactElement } from 'react';
import { describe, expect, it } from 'vitest';

import { Field, Select, TextArea, TextInput } from './Field';

/** The three elements the primitives render; every one of them is labelable. */
type ControlElement = HTMLInputElement | HTMLSelectElement | HTMLTextAreaElement;

/** One primitive, so every binding case runs against all three controls. */
interface ControlCase {
  readonly name: string;
  /** Renders the control with the `id` prop the case decides. */
  readonly renderControl: (id?: string) => ReactElement;
}

const CONTROLS: readonly ControlCase[] = [
  { name: 'TextInput', renderControl: (id) => <TextInput id={id} /> },
  {
    name: 'Select',
    renderControl: (id) => (
      <Select id={id}>
        <option value="up">up</option>
      </Select>
    ),
  },
  { name: 'TextArea', renderControl: (id) => <TextArea id={id} /> },
];

/** The one control a rendered tree holds, narrowed to its element type. */
function queryControl(container: HTMLElement): ControlElement {
  const element = container.querySelector('input, select, textarea');
  if (element instanceof HTMLInputElement) {
    return element;
  }
  if (element instanceof HTMLSelectElement) {
    return element;
  }
  if (element instanceof HTMLTextAreaElement) {
    return element;
  }
  throw new Error('the field rendered no input, select or textarea');
}

/** The one `<label>` a rendered tree holds. */
function queryLabel(container: HTMLElement): HTMLLabelElement {
  const label = container.querySelector('label');
  if (!(label instanceof HTMLLabelElement)) {
    throw new Error('the field rendered no <label>');
  }
  return label;
}

/** The ids a control's `aria-describedby` names, in the order it names them. */
function describedByIds(control: ControlElement): string[] {
  const describedBy = control.getAttribute('aria-describedby');
  return describedBy === null ? [] : describedBy.split(' ');
}

/** The `<label>`s the DOM itself associates with a control — its accessible name source. */
function labelsOf(control: ControlElement): HTMLLabelElement[] {
  return Array.from(control.labels ?? []);
}

describe('Field label binding', () => {
  it.each(CONTROLS)('$name: the label follows the id the control carries', ({
    renderControl,
  }) => {
    const { container, getByLabelText } = render(
      <Field label="Host name">{renderControl('adhoc-name')}</Field>,
    );

    const label = queryLabel(container);
    const control = queryControl(container);

    expect(control.id).toBe('adhoc-name');
    expect(label.htmlFor).toBe('adhoc-name');
    expect(label.control).toBe(control);
    expect(document.getElementById(label.htmlFor)).toBe(control);
    expect(labelsOf(control)).toHaveLength(1);
    expect(labelsOf(control)[0]).toBe(label);
    expect(labelsOf(control)[0]?.textContent).toBe('Host name');
    expect(getByLabelText('Host name')).toBe(control);
  });

  it.each(CONTROLS)('$name: the label and the control share the Field htmlFor', ({
    renderControl,
  }) => {
    const { container, getByLabelText } = render(
      <Field label="Host name" htmlFor="host-name">
        {renderControl()}
      </Field>,
    );

    const label = queryLabel(container);
    const control = queryControl(container);

    expect(control.id).toBe('host-name');
    expect(label.htmlFor).toBe('host-name');
    expect(label.control).toBe(control);
    expect(document.getElementById(label.htmlFor)).toBe(control);
    expect(labelsOf(control)).toHaveLength(1);
    expect(labelsOf(control)[0]).toBe(label);
    expect(getByLabelText('Host name')).toBe(control);
  });

  it.each(CONTROLS)('$name: with neither htmlFor nor id both share the generated id', ({
    renderControl,
  }) => {
    const { container } = render(<Field label="Host name">{renderControl()}</Field>);

    const label = queryLabel(container);
    const control = queryControl(container);

    expect(control.id).toMatch(/^fv-field-/);
    expect(label.htmlFor).toBe(control.id);
    expect(label.control).toBe(control);
    expect(document.getElementById(label.htmlFor)).toBe(control);
    expect(labelsOf(control)).toHaveLength(1);
    expect(labelsOf(control)[0]).toBe(label);
  });

  it.each(CONTROLS)('$name: a control id wins over the Field htmlFor on the label', ({
    renderControl,
  }) => {
    const { container } = render(
      <Field label="Host name" htmlFor="host-name">
        {renderControl('override-name')}
      </Field>,
    );

    const label = queryLabel(container);
    const control = queryControl(container);

    expect(control.id).toBe('override-name');
    expect(label.htmlFor).toBe('override-name');
    expect(label.control).toBe(control);
    expect(labelsOf(control)).toHaveLength(1);
    expect(labelsOf(control)[0]).toBe(label);
    // Nothing rendered carries the htmlFor the control overrode, so a label
    // pointing at it would name no element at all.
    expect(container.querySelector('#host-name')).toBeNull();
  });

  it('gives two fields on one screen distinct generated ids', () => {
    const { container } = render(
      <>
        <Field label="First">
          <TextInput />
        </Field>
        <Field label="Second">
          <TextInput />
        </Field>
      </>,
    );

    const controlIds = Array.from(container.querySelectorAll('input')).map((input) => input.id);
    const labelTargets = Array.from(container.querySelectorAll('label')).map(
      (label) => label.htmlFor,
    );

    expect(controlIds).toHaveLength(2);
    expect(new Set(controlIds).size).toBe(2);
    expect(labelTargets).toEqual(controlIds);
    for (const id of controlIds) {
      expect(document.getElementById(id), `element for ${id}`).not.toBeNull();
    }
  });

  it('follows a control id that changes and drops the previous registration', () => {
    const { container, rerender } = render(
      <Field label="Host name">
        <TextInput id="first-name" />
      </Field>,
    );
    expect(queryLabel(container).htmlFor).toBe('first-name');

    rerender(
      <Field label="Host name">
        <TextInput id="second-name" />
      </Field>,
    );

    const label = queryLabel(container);
    expect(queryControl(container).id).toBe('second-name');
    expect(label.htmlFor).toBe('second-name');
    expect(label.control).toBe(queryControl(container));
  });

  it('falls back to the Field htmlFor when the control drops its own id', () => {
    const { container, rerender } = render(
      <Field label="Host name" htmlFor="host-name">
        <TextInput id="own-id" />
      </Field>,
    );
    expect(queryLabel(container).htmlFor).toBe('own-id');

    rerender(
      <Field label="Host name" htmlFor="host-name">
        <TextInput />
      </Field>,
    );

    const label = queryLabel(container);
    expect(queryControl(container).id).toBe('host-name');
    expect(label.htmlFor).toBe('host-name');
    expect(label.control).toBe(queryControl(container));

    // A control that unmounts altogether takes its registration with it, so the
    // label never names an id nothing renders.
    rerender(<Field label="Host name" htmlFor="host-name">{null}</Field>);

    expect(queryLabel(container).htmlFor).toBe('host-name');
  });
});

/** One combination of the description and required flags a field can carry. */
interface WiringCase {
  readonly name: string;
  readonly hint?: string;
  readonly error?: string;
  readonly required?: boolean;
  /** The description ids the control must name, as the suffixes of the base id. */
  readonly descriptionSuffixes: readonly string[];
  readonly invalid: boolean;
  readonly requiredAttr: boolean;
}

const WIRING_CASES: readonly WiringCase[] = [
  {
    name: 'a hint alone describes the control',
    hint: 'FQDN or IP address',
    descriptionSuffixes: ['-hint'],
    invalid: false,
    requiredAttr: false,
  },
  {
    name: 'a non-empty error describes the control and marks it invalid',
    error: 'Host name is required',
    descriptionSuffixes: ['-error'],
    invalid: true,
    requiredAttr: false,
  },
  {
    name: 'hint and error are described in that order, required mirrored',
    hint: 'FQDN or IP address',
    error: 'Host name is required',
    required: true,
    descriptionSuffixes: ['-hint', '-error'],
    invalid: true,
    requiredAttr: true,
  },
  {
    name: 'a whitespace-only error is absent and leaves the control valid',
    hint: 'FQDN or IP address',
    error: '   ',
    descriptionSuffixes: ['-hint'],
    invalid: false,
    requiredAttr: false,
  },
  {
    name: 'a field with neither hint nor error describes nothing',
    descriptionSuffixes: [],
    invalid: false,
    requiredAttr: false,
  },
];

describe('Field wiring read by its control', () => {
  it.each(WIRING_CASES)('$name', ({
    hint,
    error,
    required,
    descriptionSuffixes,
    invalid,
    requiredAttr,
  }) => {
    const { container } = render(
      <Field label="Host name" hint={hint} error={error} required={required}>
        <TextInput />
      </Field>,
    );

    const control = queryControl(container);
    const baseId = control.id;
    const ids = describedByIds(control);

    expect(ids).toEqual(descriptionSuffixes.map((suffix) => `${baseId}${suffix}`));
    for (const id of ids) {
      const description = document.getElementById(id);
      expect(description, `element for ${id}`).not.toBeNull();
    }
    if (hint !== undefined) {
      expect(document.getElementById(`${baseId}-hint`)?.textContent).toBe(hint);
    }
    if (descriptionSuffixes.includes('-error')) {
      expect(document.getElementById(`${baseId}-error`)?.textContent).toBe(error);
    }
    expect(control.getAttribute('aria-invalid')).toBe(invalid ? 'true' : null);
    expect(control.required).toBe(requiredAttr);
  });

  it('keeps the hint and error ids on the generated base when the control owns its id', () => {
    const { container } = render(
      <Field label="Host name" hint="FQDN or IP address" error="Host name is required">
        <TextInput id="own-id" />
      </Field>,
    );

    const control = queryControl(container);
    const ids = describedByIds(control);
    const hintId = ids[0];
    const errorId = ids[1];

    expect(ids).toHaveLength(2);
    expect(hintId).toMatch(/^fv-field-.*-hint$/);
    expect(errorId).toMatch(/^fv-field-.*-error$/);
    // Both description ids hang off the generated base, not off the id the
    // control brought with it.
    expect(hintId?.replace(/-hint$/, '')).toBe(errorId?.replace(/-error$/, ''));
    expect(control.id).toBe('own-id');
    expect(hintId?.startsWith(control.id)).toBe(false);
    expect(document.getElementById(hintId ?? '')?.textContent).toBe('FQDN or IP address');
    expect(document.getElementById(errorId ?? '')?.textContent).toBe('Host name is required');
  });
});

describe('Field error announcement', () => {
  it.each(CONTROLS)('$name: the error is an alert on the id the control describes', ({
    renderControl,
  }) => {
    const { container, getByRole } = render(
      <Field label="Host name" hint="FQDN or IP address" error="Host name is required">
        {renderControl()}
      </Field>,
    );

    const control = queryControl(container);
    const alert = getByRole('alert');

    expect(alert.tagName).toBe('P');
    expect(alert.textContent).toBe('Host name is required');
    expect(alert.id).toMatch(/-error$/);
    expect(describedByIds(control)).toContain(alert.id);
    // The announced element is the described one, not a second copy of the
    // message mounted beside it.
    expect(document.getElementById(alert.id)).toBe(alert);
    expect(container.querySelectorAll('p')).toHaveLength(2);

    // The hint is static help, not a change to announce, so it stays a plain
    // paragraph outside any live region.
    const hint = document.getElementById(`${control.id}-hint`);
    expect(hint?.textContent).toBe('FQDN or IP address');
    expect(hint?.hasAttribute('role')).toBe(false);
    expect(hint?.getAttribute('aria-live')).toBeNull();
    expect(hint?.closest('[role="alert"], [aria-live]')).toBeNull();
  });

  it.each(CONTROLS)('$name: an error that appears on a later render is announced', ({
    renderControl,
  }) => {
    const { container, getByRole, queryByRole, rerender } = render(
      <Field label="Host name">{renderControl()}</Field>,
    );

    expect(queryByRole('alert')).toBeNull();

    rerender(
      <Field label="Host name" error="Host name is required">
        {renderControl()}
      </Field>,
    );

    const control = queryControl(container);
    const alert = getByRole('alert');

    expect(alert.textContent).toBe('Host name is required');
    expect(alert.id).toMatch(/-error$/);
    expect(alert.id).toBe(`${control.id}-error`);
    expect(describedByIds(control)).toEqual([alert.id]);
    expect(control.getAttribute('aria-invalid')).toBe('true');
    expect(container.querySelectorAll('p')).toHaveLength(1);
  });
});

describe('controls outside a Field', () => {
  it.each(CONTROLS)('$name: keeps its own id and gains no field wiring', ({ renderControl }) => {
    const { container } = render(renderControl('standalone'));

    const control = queryControl(container);

    expect(control.id).toBe('standalone');
    expect(control.hasAttribute('aria-describedby')).toBe(false);
    expect(control.hasAttribute('aria-invalid')).toBe(false);
    expect(control.required).toBe(false);
    expect(container.querySelector('label')).toBeNull();
    expect(Array.from(control.labels ?? [])).toEqual([]);
  });

  it.each(CONTROLS)('$name: renders no id attribute when it is given none', ({
    renderControl,
  }) => {
    const { container } = render(renderControl());

    const control = queryControl(container);

    expect(control.hasAttribute('id')).toBe(false);
    expect(Array.from(control.labels ?? [])).toEqual([]);
  });
});

/** One primitive rendered with the `disabled` prop the case decides. */
interface DisabledCase {
  readonly name: string;
  /** Renders the control with the `disabled` prop the case decides. */
  readonly renderControl: (disabled: boolean) => ReactElement;
}

const DISABLABLE_CONTROLS: readonly DisabledCase[] = [
  { name: 'TextInput', renderControl: (disabled) => <TextInput disabled={disabled} /> },
  {
    name: 'Select',
    renderControl: (disabled) => (
      <Select disabled={disabled}>
        <option value="up">up</option>
      </Select>
    ),
  },
  { name: 'TextArea', renderControl: (disabled) => <TextArea disabled={disabled} /> },
];

describe('control disabled state', () => {
  it.each(DISABLABLE_CONTROLS)(
    '$name: renders disabled natively and dims the control',
    ({ renderControl }) => {
      const { container } = render(renderControl(true));

      const control = queryControl(container);

      expect(control).toBeDisabled();
      // `disabled` is destructured to pick the style, so it must still reach the
      // element as the native attribute rather than being swallowed here.
      expect(control.hasAttribute('disabled')).toBe(true);
      expect(control).toHaveStyle({ opacity: '0.6', cursor: 'not-allowed' });
      expect(getComputedStyle(control).opacity).toBe('0.6');
      expect(getComputedStyle(control).cursor).toBe('not-allowed');
    },
  );

  it.each(DISABLABLE_CONTROLS)('$name: an enabled control keeps full strength', ({
    renderControl,
  }) => {
    const { container } = render(renderControl(false));

    const control = queryControl(container);

    expect(control).not.toBeDisabled();
    expect(control.hasAttribute('disabled')).toBe(false);
    // No inline opacity: the control paints at its resting strength of 1.
    expect(control.style.opacity).toBe('');
    expect(control).not.toHaveStyle({ opacity: '0.6', cursor: 'not-allowed' });
  });
});
