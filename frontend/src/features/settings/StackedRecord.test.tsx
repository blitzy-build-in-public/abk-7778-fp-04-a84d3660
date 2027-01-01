/**
 * Behavioural tests for `StackedRecord.tsx` — the narrow-tier record cell and
 * the bounded one-line value the wide and medium tiers share.
 *
 * What is asserted is the contract the Settings tables rely on: every field
 * renders as its own term/value pair in order with the label in muted x-small
 * text and the value wrapping anywhere, and a truncated value keeps the whole
 * text in `title`, truncates with an ellipsis and carries the token-composed
 * bound it was given.
 */
import { render, screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import { colors, fonts, fontSizes, space } from '../../theme';
import { StackedRecord, TruncatedText } from './StackedRecord';

/** How jsdom stores a font stack: the CSSOM drops the quotes around family names. */
const FONT_MONO_WITHOUT_QUOTES = fonts.mono.replaceAll("'", '');

/** How jsdom stores a hex colour in an inline declaration: as rgb(). */
function rgbOf(hex: string): string {
  const value = hex.replace('#', '');
  const red = Number.parseInt(value.slice(0, 2), 16);
  const green = Number.parseInt(value.slice(2, 4), 16);
  const blue = Number.parseInt(value.slice(4, 6), 16);
  return `rgb(${String(red)}, ${String(green)}, ${String(blue)})`;
}

describe('StackedRecord', () => {
  it('renders every field as a labelled term and value, in the order given', () => {
    const { container } = render(
      <StackedRecord
        fields={[
          { label: 'Host', value: 'sim-host-a' },
          { label: 'Result', value: <span>ok</span> },
          { label: 'Duration', value: '420 ms' },
        ]}
      />,
    );

    const list = container.querySelector('dl');
    expect(list).not.toBeNull();
    expect(Array.from(container.querySelectorAll('dt')).map((term) => term.textContent)).toEqual([
      'Host',
      'Result',
      'Duration',
    ]);
    expect(Array.from(container.querySelectorAll('dd')).map((value) => value.textContent)).toEqual([
      'sim-host-a',
      'ok',
      '420 ms',
    ]);
  });

  it('sets the label in muted x-small text and lets the value wrap anywhere', () => {
    const { container } = render(
      <StackedRecord fields={[{ label: 'Arguments', value: 'container=4f9c2a1b7e3d' }]} />,
    );

    const term = container.querySelector('dt');
    const value = container.querySelector('dd');
    expect(term?.style.color).toBe(rgbOf(colors.textMuted));
    expect(term?.style.fontSize).toBe(fontSizes.xs);
    expect(value?.style.overflowWrap).toBe('anywhere');
    expect(value?.style.margin).toBe('0px');
  });
});

describe('TruncatedText', () => {
  it('truncates to the token-sized bound and carries the full text in its title', () => {
    const text = 'container=4f9c2a1b7e3d';
    render(<TruncatedText text={text} maxInlineSize={`calc(${space[8]} * 2)`} />);

    const span = screen.getByText(text);
    expect(span.getAttribute('title')).toBe(text);
    expect(span.style.display).toBe('block');
    expect(span.style.overflow).toBe('hidden');
    expect(span.style.textOverflow).toBe('ellipsis');
    expect(span.style.whiteSpace).toBe('nowrap');
    expect(span.style.maxInlineSize).toBe('calc(128px)');
  });

  it('keeps a richer tooltip when given one and applies a type override', () => {
    render(
      <TruncatedText
        text="container.restart"
        title="container.restart with its digest"
        maxInlineSize={space[8]}
        style={{ fontFamily: fonts.mono }}
      />,
    );

    const span = screen.getByText('container.restart');
    expect(span.getAttribute('title')).toBe('container.restart with its digest');
    expect(span.style.fontFamily).toBe(FONT_MONO_WITHOUT_QUOTES);
    expect(span.style.maxInlineSize).toBe('64px');
  });
});
