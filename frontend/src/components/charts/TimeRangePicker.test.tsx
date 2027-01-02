/**
 * Behavioural tests for the chart time-range picker (AAP 0.6.2, 0.6.4 gap 2, 0.6.5).
 *
 * The picker is the one control that chooses a range, and the contract every
 * chart screen inherits from it is what is asserted here: a `role="group"`
 * named "Time range" holding one real `Button` primitive per offered range in
 * `RANGE_OPTIONS` order, `aria-pressed` and the variant fill set from the
 * `value` prop alone, and ArrowLeft/ArrowRight (wrapping) plus Home/End moving
 * the selection and the focus while Tab, Enter and Space stay the buttons' own.
 * Each option's label carries the tone of its own state — the body tone while
 * pressed, the muted tone at rest — so the control reads as chosen without
 * relying on the fill alone. Both densities are pinned: `compact` tightens the
 * group gap to `space[1]` and gives every pill `Button`'s `xs` metrics, while
 * the default keeps the `space[2]` gap and the `sm` metrics every other caller
 * renders, and neither changes the options, the pressed state or the keyboard.
 * It is fully controlled — a click or a handled key reports the range through
 * `onChange` and changes nothing on its own — and it computes no query
 * parameter: the tree is the group, its buttons and each option's label span
 * and nothing else, because range → window → resolution lives in
 * `useMetricRange` (AAP 0.6.4 gap 2).
 *
 * Inline declarations are read through `element.style` rather than
 * `toHaveStyle`: jsdom's CSSOM normalises the values it stores (hex colours
 * come back as `rgb(...)`), so every expectation is derived from the token the
 * component renders rather than from a second copy of its value.
 */
import { fireEvent, render } from '@testing-library/react';
import type { RenderResult } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';

import { RANGE_OPTIONS } from '../../hooks/useMetricRange';
import type { RangeOption, TimeRange } from '../../hooks/useMetricRange';
import { colors, fontSizes, space } from '../../theme';
import { TimeRangePicker } from './TimeRangePicker';

/** The props a test supplies; `options`, `disabled` and `compact` fall back to the component's defaults. */
interface PickerProps {
  readonly value: TimeRange;
  readonly onChange: (range: TimeRange) => void;
  readonly options?: readonly RangeOption[];
  readonly disabled?: boolean;
  readonly compact?: boolean;
}

/** The four keys the group claims; every other key is left to the browser. */
const HANDLED_KEYS: readonly string[] = ['ArrowRight', 'ArrowLeft', 'Home', 'End'];

/** A caller-supplied subset whose labels differ from the defaults, so the label source is pinned. */
const CUSTOM_OPTIONS: readonly RangeOption[] = [
  { value: '1h', label: 'Past hour' },
  { value: '24h', label: 'Past day' },
];

/** One key press the group handles: where it starts, what it selects and where focus lands. */
interface KeyCase {
  readonly name: string;
  readonly from: TimeRange;
  readonly key: string;
  readonly to: TimeRange;
  /** Which element the key is dispatched on; both bubble to the group's listener. */
  readonly target: 'group' | 'button';
}

const KEY_CASES: readonly KeyCase[] = [
  {
    name: 'ArrowRight selects the next range',
    from: '6h',
    key: 'ArrowRight',
    to: '24h',
    target: 'group',
  },
  {
    name: 'ArrowLeft selects the previous range',
    from: '24h',
    key: 'ArrowLeft',
    to: '6h',
    target: 'group',
  },
  {
    name: 'ArrowRight wraps from the last range to the first',
    from: '30d',
    key: 'ArrowRight',
    to: '1h',
    target: 'button',
  },
  {
    name: 'ArrowLeft wraps from the first range to the last',
    from: '1h',
    key: 'ArrowLeft',
    to: '30d',
    target: 'button',
  },
  {
    name: 'Home selects the first range',
    from: '30d',
    key: 'Home',
    to: '1h',
    target: 'group',
  },
  {
    name: 'End selects the last range',
    from: '7d',
    key: 'End',
    to: '30d',
    target: 'button',
  },
];

/** Keys the group does not own: Tab, Enter and Space remain the button's native activation. */
const UNHANDLED_KEYS: readonly { readonly name: string; readonly key: string }[] = [
  { name: 'Tab', key: 'Tab' },
  { name: 'Enter', key: 'Enter' },
  { name: 'Space', key: ' ' },
  { name: 'a letter', key: 'a' },
];

/** Renders the picker with the props a test decides. */
function renderPicker(props: PickerProps): RenderResult {
  return render(
    <TimeRangePicker
      value={props.value}
      onChange={props.onChange}
      options={props.options}
      disabled={props.disabled}
      compact={props.compact}
    />,
  );
}

/** The `role="group"` element the picker renders, or an error naming what is missing. */
function queryGroup(container: HTMLElement): HTMLElement {
  const group = container.querySelector<HTMLElement>('[role="group"]');
  if (group === null) {
    throw new Error('TimeRangePicker rendered no role="group" element');
  }
  return group;
}

/** Every option button, in DOM order. */
function optionButtons(container: HTMLElement): HTMLButtonElement[] {
  return Array.from(container.querySelectorAll('button'));
}

/** The one label span inside an option button, or an error naming the miss. */
function labelSpan(button: HTMLButtonElement): HTMLElement {
  const spans = button.querySelectorAll<HTMLElement>('span');
  const [span] = spans;
  if (spans.length !== 1 || span === undefined) {
    throw new Error(
      `expected exactly one label span in "${button.textContent ?? ''}", found ${String(spans.length)}`,
    );
  }
  return span;
}

/** The one button whose text is `label`, or an error naming the miss. */
function buttonLabelled(container: HTMLElement, label: string): HTMLButtonElement {
  const matches = optionButtons(container).filter((button) => button.textContent === label);
  const [match] = matches;
  if (matches.length !== 1 || match === undefined) {
    throw new Error(
      `expected exactly one option labelled "${label}", found ${String(matches.length)}`,
    );
  }
  return match;
}

/** The labels of the buttons that report themselves pressed, in DOM order. */
function pressedLabels(container: HTMLElement): string[] {
  return optionButtons(container)
    .filter((button) => button.getAttribute('aria-pressed') === 'true')
    .map((button) => button.textContent ?? '');
}

/** The label `RANGE_OPTIONS` gives a range, so a test never repeats the table. */
function labelOf(range: TimeRange): string {
  const option = RANGE_OPTIONS.find((candidate) => candidate.value === range);
  if (option === undefined) {
    throw new Error(`RANGE_OPTIONS holds no option for range "${range}"`);
  }
  return option.label;
}

/** A change spy typed with the component's own callback signature. */
function changeSpy(): (range: TimeRange) => void {
  return vi.fn<(range: TimeRange) => void>();
}

describe('TimeRangePicker group', () => {
  it('renders one role="group" named "Time range" on the flex toolbar tokens', () => {
    const { container, getByRole } = renderPicker({ value: '1h', onChange: changeSpy() });

    const group = getByRole('group', { name: 'Time range' });

    expect(container.children).toHaveLength(1);
    expect(container.firstElementChild).toBe(group);
    expect(group).toBe(queryGroup(container));
    expect(group.getAttribute('aria-label')).toBe('Time range');
    expect(group.style.display).toBe('flex');
    expect(group.style.flexWrap).toBe('wrap');
    expect(group.style.alignItems).toBe('center');
    expect(group.style.gap).toBe(space[2]);
  });
});

/** One control density: the gap the group carries and the metrics each pill carries. */
interface DensityCase {
  readonly name: string;
  readonly compact: boolean;
  readonly gap: string;
  readonly paddingInline: string;
  readonly fontSize: string;
}

/**
 * The two densities: the default `sm` pills over the `space[2]` gap that every
 * existing caller renders, and the `compact` form — `xs` pills over the
 * `space[1]` gap — that keeps the five ranges on one row inside a narrow
 * panel's content box (the deployments history filter row).
 */
const DENSITIES: readonly DensityCase[] = [
  {
    name: 'the default density',
    compact: false,
    gap: space[2],
    paddingInline: space[3],
    fontSize: fontSizes.sm,
  },
  {
    name: 'compact',
    compact: true,
    gap: space[1],
    paddingInline: space[2],
    fontSize: fontSizes.xs,
  },
];

describe('TimeRangePicker density', () => {
  it.each(DENSITIES)(
    '$name: the group gap is $gap and every pill carries its size metrics',
    ({ compact, gap, paddingInline, fontSize }) => {
      const { container } = renderPicker({ value: '24h', onChange: changeSpy(), compact });

      const group = queryGroup(container);
      expect(group.style.gap).toBe(gap);

      const buttons = optionButtons(container);
      expect(buttons).toHaveLength(RANGE_OPTIONS.length);
      for (const button of buttons) {
        const which = button.textContent ?? '';
        // Logical padding: React writes it through `setProperty`, so it reads
        // back by its CSS name.
        expect(button.style.getPropertyValue('padding-inline'), `padding-inline of ${which}`).toBe(
          paddingInline,
        );
        expect(button.style.fontSize, `fontSize of ${which}`).toBe(fontSize);
      }
    },
  );

  it('compacts the metrics alone: the five ranges, their labels and the pressed state stay as they are', () => {
    const onChange = changeSpy();
    const { container } = renderPicker({ value: '7d', onChange, compact: true });

    expect(optionButtons(container).map((button) => button.textContent)).toEqual(
      RANGE_OPTIONS.map((option) => option.label),
    );
    expect(pressedLabels(container)).toEqual([labelOf('7d')]);

    fireEvent.click(buttonLabelled(container, labelOf('30d')));
    expect(onChange).toHaveBeenCalledTimes(1);
    expect(onChange).toHaveBeenCalledWith('30d');

    // The keyboard path is the group's own whatever the density.
    expect(fireEvent.keyDown(queryGroup(container), { key: 'ArrowLeft' })).toBe(false);
    expect(onChange).toHaveBeenLastCalledWith('24h');
    expect(document.activeElement).toBe(buttonLabelled(container, labelOf('24h')));
  });
});

describe('TimeRangePicker options', () => {
  it('renders one real button per default range in RANGE_OPTIONS order', () => {
    const { container } = renderPicker({ value: '1h', onChange: changeSpy() });

    const buttons = optionButtons(container);

    expect(buttons).toHaveLength(RANGE_OPTIONS.length);
    expect(buttons.map((button) => button.textContent)).toEqual(
      RANGE_OPTIONS.map((option) => option.label),
    );
    for (const button of buttons) {
      expect(button.tagName).toBe('BUTTON');
      expect(button.getAttribute('type')).toBe('button');
    }
    // The five ranges the AAP names (0.6.2), in the order the picker offers them.
    expect(RANGE_OPTIONS.map((option) => option.value)).toEqual(['1h', '6h', '24h', '7d', '30d']);
  });

  it('holds nothing but the group, its option buttons and their label spans: no inputs and no data-* parameters', () => {
    const { container } = renderPicker({ value: '24h', onChange: changeSpy() });

    const elements = Array.from(container.querySelectorAll('*'));

    // The group, one Button primitive per offered range and one label span in
    // each button — nothing else is rendered.
    expect(elements).toHaveLength(RANGE_OPTIONS.length * 2 + 1);
    const group = queryGroup(container);
    expect(elements[0]).toBe(group);
    const buttons = Array.from(group.children);
    expect(buttons).toHaveLength(RANGE_OPTIONS.length);
    for (const [index, button] of buttons.entries()) {
      expect(button.tagName).toBe('BUTTON');
      const labels = Array.from(button.children);
      expect(labels).toHaveLength(1);
      const [label] = labels;
      expect(label?.tagName).toBe('SPAN');
      expect(label?.textContent).toBe(RANGE_OPTIONS[index]?.label);
    }
    expect(container.querySelectorAll('input, select, textarea, form, fieldset')).toHaveLength(0);
    // Range → window → resolution lives in useMetricRange, so the picker emits no
    // step, bucket, resolution, interval or limit — and no data-* parameter at all.
    for (const element of elements) {
      const dataAttributes = element
        .getAttributeNames()
        .filter((attribute) => attribute.startsWith('data-'));
      expect(dataAttributes, `data-* attributes of <${element.tagName.toLowerCase()}>`).toEqual([]);
    }
  });
});

describe('TimeRangePicker pressed state', () => {
  it.each(RANGE_OPTIONS)(
    'marks $label pressed alone and fills it from the primary token',
    ({ value, label }) => {
      const { container } = renderPicker({ value, onChange: changeSpy() });

      expect(pressedLabels(container)).toEqual([label]);
      for (const button of optionButtons(container)) {
        const selected = button.textContent === label;
        const which = button.textContent ?? '';
        expect(button.getAttribute('aria-pressed'), `aria-pressed of ${which}`).toBe(
          selected ? 'true' : 'false',
        );
        // Selected: the primary token. Unselected: the ghost variant's exempt
        // `transparent` fill (AAP 0.6.5).
        expect(button.style.backgroundColor, `fill of ${which}`).toBe(
          selected ? rgbOf(colors.primary) : 'transparent',
        );
      }
    },
  );
});

describe('TimeRangePicker label tone', () => {
  it.each(RANGE_OPTIONS)(
    'paints $label in the body tone and every other option muted',
    ({ value, label }) => {
      const { container } = renderPicker({ value, onChange: changeSpy() });

      for (const button of optionButtons(container)) {
        const selected = button.textContent === label;
        const which = button.textContent ?? '';
        // Selected: the body text token. Unselected: the muted token, so the
        // resting control shows which range is chosen (AAP 0.6.3).
        expect(labelSpan(button).style.color, `label colour of ${which}`).toBe(
          selected ? rgbOf(colors.text) : rgbOf(colors.textMuted),
        );
      }
    },
  );
});

describe('TimeRangePicker controlled selection', () => {
  it.each(RANGE_OPTIONS)('clicking $label reports $value and nothing else', ({ value, label }) => {
    const onChange = changeSpy();
    const { container } = renderPicker({ value: '1h', onChange });

    fireEvent.click(buttonLabelled(container, label));

    expect(onChange).toHaveBeenCalledTimes(1);
    expect(onChange).toHaveBeenCalledWith(value);
  });

  it('keeps the pressed state on the value prop until the parent changes it', () => {
    const onChange = changeSpy();
    const { container, rerender } = renderPicker({ value: '1h', onChange });

    fireEvent.click(buttonLabelled(container, labelOf('24h')));

    expect(onChange).toHaveBeenCalledTimes(1);
    expect(onChange).toHaveBeenCalledWith('24h');
    // Controlled: the component keeps no selection state of its own.
    expect(pressedLabels(container)).toEqual([labelOf('1h')]);

    rerender(<TimeRangePicker value="24h" onChange={onChange} />);

    expect(pressedLabels(container)).toEqual([labelOf('24h')]);
    expect(buttonLabelled(container, labelOf('1h')).getAttribute('aria-pressed')).toBe('false');
    expect(buttonLabelled(container, labelOf('24h')).style.backgroundColor).toBe(
      rgbOf(colors.primary),
    );
    expect(onChange).toHaveBeenCalledTimes(1);
  });
});

describe('TimeRangePicker custom options', () => {
  it('replaces the default list wholesale, labels included', () => {
    const onChange = changeSpy();
    const { container } = renderPicker({ value: '24h', onChange, options: CUSTOM_OPTIONS });

    expect(optionButtons(container).map((button) => button.textContent)).toEqual(
      CUSTOM_OPTIONS.map((option) => option.label),
    );
    const renderedLabels = optionButtons(container).map((button) => button.textContent);
    for (const option of RANGE_OPTIONS) {
      if (!CUSTOM_OPTIONS.some((offered) => offered.label === option.label)) {
        expect(renderedLabels, `${option.label} still rendered`).not.toContain(option.label);
      }
    }
    expect(pressedLabels(container)).toEqual(['Past day']);

    fireEvent.click(buttonLabelled(container, 'Past hour'));
    expect(onChange).toHaveBeenCalledWith('1h');
  });

  it.each([
    { key: 'ArrowRight', name: 'the first option', to: '1h', toLabel: 'Past hour' },
    { key: 'ArrowLeft', name: 'the last option', to: '24h', toLabel: 'Past day' },
  ])(
    'leaves every button unpressed for an off-list value and $key selects $name',
    ({ key, to, toLabel }) => {
      const onChange = changeSpy();
      const { container } = renderPicker({ value: '30d', onChange, options: CUSTOM_OPTIONS });

      expect(pressedLabels(container)).toEqual([]);
      for (const button of optionButtons(container)) {
        expect(button.getAttribute('aria-pressed')).toBe('false');
        expect(button.style.backgroundColor).toBe('transparent');
      }

      expect(fireEvent.keyDown(queryGroup(container), { key })).toBe(false);
      expect(onChange).toHaveBeenCalledTimes(1);
      expect(onChange).toHaveBeenCalledWith(to);
      expect(document.activeElement).toBe(buttonLabelled(container, toLabel));
    },
  );
});

describe('TimeRangePicker keyboard navigation', () => {
  it.each(KEY_CASES)(
    '$name, prevents the browser default and focuses the chosen button',
    ({ from, key, to, target }) => {
      const onChange = changeSpy();
      const { container } = renderPicker({ value: from, onChange });

      const dispatchTarget =
        target === 'button' ? buttonLabelled(container, labelOf(from)) : queryGroup(container);

      // fireEvent returns false when the handler called preventDefault.
      expect(fireEvent.keyDown(dispatchTarget, { key })).toBe(false);

      expect(onChange).toHaveBeenCalledTimes(1);
      expect(onChange).toHaveBeenCalledWith(to);
      expect(document.activeElement).toBe(buttonLabelled(container, labelOf(to)));
      // Controlled: the selection the parent still holds is the one left pressed.
      expect(pressedLabels(container)).toEqual([labelOf(from)]);
    },
  );

  it.each(UNHANDLED_KEYS)('$name: no selection, no preventDefault, focus untouched', ({ key }) => {
    const onChange = changeSpy();
    const { container } = renderPicker({ value: '6h', onChange });

    expect(fireEvent.keyDown(queryGroup(container), { key })).toBe(true);

    expect(onChange).not.toHaveBeenCalled();
    expect(document.activeElement).toBe(document.body);
    expect(pressedLabels(container)).toEqual([labelOf('6h')]);
  });
});

describe('TimeRangePicker disabled', () => {
  it('disables every button and reports nothing on click or key', () => {
    const onChange = changeSpy();
    const { container } = renderPicker({ value: '6h', onChange, disabled: true });

    const buttons = optionButtons(container);
    expect(buttons).toHaveLength(RANGE_OPTIONS.length);
    for (const button of buttons) {
      expect(button).toBeDisabled();
      expect(button.hasAttribute('disabled')).toBe(true);
      fireEvent.click(button);
    }
    expect(onChange).not.toHaveBeenCalled();

    const group = queryGroup(container);
    for (const key of HANDLED_KEYS) {
      expect(fireEvent.keyDown(group, { key }), `preventDefault for ${key}`).toBe(true);
    }
    expect(onChange).not.toHaveBeenCalled();
    expect(document.activeElement).toBe(document.body);
    // A disabled picker still shows the range the screen holds.
    expect(pressedLabels(container)).toEqual([labelOf('6h')]);
  });
});

describe('TimeRangePicker with no options', () => {
  it('renders an empty group and treats every key as unhandled', () => {
    const onChange = changeSpy();
    const { container } = renderPicker({ value: '1h', onChange, options: [] });

    const group = queryGroup(container);

    expect(optionButtons(container)).toEqual([]);
    expect(container.querySelectorAll('*')).toHaveLength(1);
    expect(container.querySelector('[aria-pressed="true"]')).toBeNull();
    for (const key of HANDLED_KEYS) {
      expect(fireEvent.keyDown(group, { key }), `preventDefault for ${key}`).toBe(true);
    }
    expect(onChange).not.toHaveBeenCalled();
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
