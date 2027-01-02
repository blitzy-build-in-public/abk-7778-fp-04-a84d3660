/**
 * TimeRangePicker — the chart range selector (AAP 0.6.2, 0.6.4 gap 2).
 *
 * The picker selects a range and nothing else. The window that range implies
 * comes from `useMetricRange` and the data resolution comes from the server,
 * which picks raw, 5-minute or 1-hour buckets from the window itself (AAP
 * 0.4.4, 0.7.3) — so this file computes and emits no `step`, `bucket`,
 * `resolution`, `interval` or `limit`. Keeping the whole range → window →
 * resolution chain inside `useMetricRange` is what stops a screen from
 * requesting raw 30-day data (AAP 0.6.4 gap 2).
 *
 * The control is a `role="group"` of `Button` primitives — the design layer owns
 * the only button element (AAP 0.6.5) — each carrying `aria-pressed`, with the variant
 * distinguishing the selected range from the rest. The `ghost` variant paints
 * its text in the body tone, which is the same tone the `primary` variant uses,
 * so each option's label carries its own tone as well: `colors.text` while
 * pressed and `colors.textMuted` at rest, which is what makes the chosen range
 * legible at rest and not only by its fill. ArrowLeft/ArrowRight
 * (wrapping) and Home/End move the selection; every button stays in the tab
 * order and takes the global `:focus-visible` ring.
 *
 * The component is fully controlled: `value` in, `onChange` out. No internal
 * selection state, no effect, no debouncing, no data fetching.
 *
 * `compact` is for a caller whose row has to hold all five pills inside a
 * narrow box: it tightens the group's gap to `space[1]` and steps every option
 * to `Button`'s `xs` size, which is what keeps the five ranges on one line
 * inside a panel's content box at 768px without the panel lending padding. It
 * defaults to `false`, so a caller that says nothing keeps the `sm` buttons and
 * the `space[2]` gap this control has always rendered.
 */
import { useRef } from 'react';
import type { CSSProperties, KeyboardEvent, ReactElement } from 'react';

import { RANGE_OPTIONS } from '../../hooks/useMetricRange';
import type { RangeOption, TimeRange } from '../../hooks/useMetricRange';
import { colors, space } from '../../theme';
import { Button } from '../ui/Button';

/** Props of {@link TimeRangePicker}. */
export interface TimeRangePickerProps {
  /** Currently selected range; owned by the screen through `useMetricRange`. */
  value: TimeRange;
  /** Receives the range the operator picked, whether by click or by key. */
  onChange: (range: TimeRange) => void;
  /**
   * Ranges offered, in display order. Defaults to `RANGE_OPTIONS` (1h → 30d);
   * a caller-supplied list replaces it wholesale for a screen offering a
   * subset. A `value` outside the list leaves every option unpressed rather
   * than throwing.
   */
  options?: readonly RangeOption[];
  /** Disables every button and ignores the keyboard shortcuts. */
  disabled?: boolean;
  /**
   * Tightens the control for a row that has to carry all five ranges inside a
   * narrow panel: the group gap drops from `space[2]` to `space[1]` and each
   * option renders at `Button`'s `xs` size instead of `sm`. Defaults to
   * `false`, so every caller that does not ask for it renders exactly the
   * control it rendered before.
   */
  compact?: boolean;
}

/**
 * One row of buttons that wraps when the toolbar is narrow. `space[2]` is the
 * 8px step of the spacing scale; `spacePx` mirrors the same scale as numbers
 * for canvas maths (AAP 0.6.3) and is not a CSS length.
 */
const GROUP_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  gap: space[2],
};

/**
 * The same row one spacing step tighter, for `compact`: five `sm` pills with
 * the `space[2]` gap need 536.3px, which does not fit a card's content box at
 * 768px, while the `space[1]` gap over `xs` pills needs 425.4px and fits with
 * room to spare. Only the gap changes here — the buttons' own metrics belong to
 * `Button`'s `xs` size, so no length is written in this file (AAP 0.6.5).
 */
const COMPACT_GROUP_STYLE: CSSProperties = {
  ...GROUP_STYLE,
  gap: space[1],
};

/**
 * Label tone of the pressed option: the body text token on the `primary` fill.
 */
const SELECTED_LABEL_STYLE: CSSProperties = { color: colors.text };

/**
 * Label tone of every unpressed option. `Button`'s `ghost` variant paints its
 * text in the body tone — the same one `primary` uses — so without this the
 * control showed no resting difference between the chosen range and the rest;
 * the muted token is the design layer's secondary text tone (AAP 0.6.3).
 */
const UNSELECTED_LABEL_STYLE: CSSProperties = { color: colors.textMuted };

/**
 * The index an arrow, Home or End key selects, or `null` for every key the
 * group leaves alone (Tab, Enter and Space stay the buttons' own). `activeIndex`
 * is `-1` when the current value is not among the options: right then starts at
 * the first option and left at the last, so the selection is always reachable
 * from an unset value.
 */
function selectionForKey(key: string, activeIndex: number, count: number): number | null {
  switch (key) {
    case 'ArrowRight':
      return activeIndex === -1 ? 0 : (activeIndex + 1) % count;
    case 'ArrowLeft':
      return activeIndex === -1 ? count - 1 : (activeIndex - 1 + count) % count;
    case 'Home':
      return 0;
    case 'End':
      return count - 1;
    default:
      return null;
  }
}

/**
 * Range selector for the metric charts: one pressed-state button per range,
 * with arrow-key selection. Purely a control — it reports the chosen range and
 * computes no query parameter.
 */
export function TimeRangePicker({
  value,
  onChange,
  options = RANGE_OPTIONS,
  disabled = false,
  compact = false,
}: TimeRangePickerProps): ReactElement {
  // One ref per button so a keyboard selection can hand focus to the option it
  // selected; each callback ref records the node React commits for its index.
  const buttonRefs = useRef<Array<HTMLButtonElement | null>>([]);

  const activeIndex = options.findIndex((option) => option.value === value);

  const handleKeyDown = (event: KeyboardEvent<HTMLDivElement>): void => {
    if (disabled || options.length === 0) {
      return;
    }
    const nextIndex = selectionForKey(event.key, activeIndex, options.length);
    if (nextIndex === null) {
      return;
    }
    const next = options[nextIndex];
    if (next === undefined) {
      return;
    }
    // Handled keys would otherwise scroll the page while the group owns them.
    event.preventDefault();
    onChange(next.value);
    buttonRefs.current[nextIndex]?.focus();
  };

  return (
    <div
      role="group"
      aria-label="Time range"
      style={compact ? COMPACT_GROUP_STYLE : GROUP_STYLE}
      onKeyDown={handleKeyDown}
    >
      {options.map((option, index) => {
        const selected = option.value === value;
        return (
          <Button
            key={option.value}
            ref={(node) => {
              buttonRefs.current[index] = node;
            }}
            type="button"
            size={compact ? 'xs' : 'sm'}
            variant={selected ? 'primary' : 'ghost'}
            disabled={disabled}
            aria-pressed={selected}
            onClick={() => {
              if (!disabled) {
                onChange(option.value);
              }
            }}
          >
            <span style={selected ? SELECTED_LABEL_STYLE : UNSELECTED_LABEL_STYLE}>
              {option.label}
            </span>
          </Button>
        );
      })}
    </div>
  );
}
