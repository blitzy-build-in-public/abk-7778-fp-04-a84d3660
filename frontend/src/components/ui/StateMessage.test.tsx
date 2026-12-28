/**
 * Behavioural tests for the state-message primitive (AAP 0.6.2, 0.6.5, 0.7.5,
 * 0.14.2).
 *
 * `StateMessage` is the only place a dashboard surface says why it has nothing
 * to draw, so what is asserted here is the contract every empty, failed and
 * loading region inherits: a chart with no data in the window says so instead
 * of drawing an empty axis (AAP 0.7.5), an unreachable host, daemon, store or
 * stream each produces a distinct visible state (AAP 0.7.5), and the wording a
 * caller may omit still arrives as a sentence per kind.
 *
 * Three parts of that contract are invisible to the eye and are what the tests
 * spend most of their assertions on:
 *
 * - The role and busy state assistive technology is given: `role="alert"` for
 *   `error`, `role="status"` for `empty` and `loading`, `aria-busy` only while
 *   loading, and no second live region beside the role the root already
 *   carries.
 * - The palette, which comes from `theme.ts` and nowhere else (AAP 0.6.5): the
 *   marker wears the kind's accent — `colors.critical` for `error` and no other
 *   kind — while the message paragraph wears the readable text tone, which for
 *   `error` is `colors.criticalText` rather than the status fill.
 * - The retry action, which is the `Button` primitive rather than a bare
 *   button element, so its label, variant and native `type="button"` are the
 *   primitive's own.
 *
 * Inline declarations are read through `element.style` rather than
 * `toHaveStyle`: jsdom's CSSOM normalises the values it stores (hex colours
 * become `rgb(...)`, font family names lose their quotes, a multi-layer
 * `box-shadow` is reordered), so the expectations compare the rendered value
 * with the stored form of the same `theme.ts` token instead of with a copy of
 * the rewritten string.
 */
import { fireEvent, render } from '@testing-library/react';
import type { ReactNode } from 'react';
import { describe, expect, it, vi } from 'vitest';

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
import DefaultStateMessage, { StateMessage } from './StateMessage';
import type { StateMessageKind } from './StateMessage';

/** One kind's contract: what the primitive announces and paints for that state. */
interface KindCase {
  readonly name: string;
  readonly kind: StateMessageKind;
  readonly role: 'alert' | 'status';
  readonly defaultMessage: string;
  /** Accent of the marker span: `colors.critical` belongs to `error` alone. */
  readonly accent: string;
  /** Colour of the message paragraph: the readable critical tone for `error`. */
  readonly messageColor: string;
}

/**
 * Every kind the primitive claims, so a new one cannot skip the assertions the
 * others carry. `error` is the alert and the only kind with a red accent.
 */
const KIND_CASES: readonly KindCase[] = [
  {
    name: 'empty',
    kind: 'empty',
    role: 'status',
    defaultMessage: 'No data in this window.',
    accent: colors.textMuted,
    messageColor: colors.textMuted,
  },
  {
    name: 'error',
    kind: 'error',
    role: 'alert',
    defaultMessage: 'Something went wrong.',
    accent: colors.critical,
    messageColor: colors.criticalText,
  },
  {
    name: 'loading',
    kind: 'loading',
    role: 'status',
    defaultMessage: 'Loading…',
    accent: colors.textMuted,
    messageColor: colors.textMuted,
  },
];

/** A `children` value that is a conditional-render result rather than content. */
interface AbsentChildCase {
  readonly name: string;
  readonly value: ReactNode;
}

/**
 * The values `children` takes when a caller's condition is false or its data is
 * missing. None of them may leave an empty detail wrapper behind.
 */
const ABSENT_CHILDREN: readonly AbsentChildCase[] = [
  { name: 'null', value: null },
  { name: 'undefined', value: undefined },
  { name: 'the empty string', value: '' },
  { name: 'false', value: false },
  { name: 'true', value: true },
];

/**
 * `fontFamily` as jsdom stores it: the CSSOM drops the quotes around the family
 * names, so `system-ui, -apple-system, ..., 'Segoe UI', ...` reads back
 * unquoted. Comparing against the stripped token keeps the assertion tied to
 * `theme.ts` instead of to a copy of the stack.
 */
const FONT_FAMILY_WITHOUT_QUOTES = fonts.body.replaceAll("'", '');

/** The props a caller may add to the required `kind` when rendering. */
interface RenderOptions {
  readonly message?: string;
  readonly onRetry?: () => void;
  readonly children?: ReactNode;
}

/** Renders one state message and returns the rendered tree. */
function renderStateMessage(kind: StateMessageKind, options: RenderOptions = {}): HTMLElement {
  return render(
    <StateMessage kind={kind} message={options.message} onRetry={options.onRetry}>
      {options.children}
    </StateMessage>,
  ).container;
}

/** The single root element a rendered state message consists of. */
function rootOf(container: HTMLElement): HTMLElement {
  const root = container.firstElementChild;
  if (!(root instanceof HTMLElement)) {
    throw new Error('StateMessage rendered no root element');
  }
  return root;
}

/** The marker span the primitive draws beside its message. */
function markerOf(container: HTMLElement): HTMLSpanElement {
  const marker = container.querySelector('span[aria-hidden="true"]');
  if (!(marker instanceof HTMLSpanElement)) {
    throw new Error('StateMessage rendered no marker span with aria-hidden="true"');
  }
  return marker;
}

/** The message paragraph the primitive names the state with. */
function paragraphOf(container: HTMLElement): HTMLParagraphElement {
  const paragraph = container.querySelector('p');
  if (!(paragraph instanceof HTMLParagraphElement)) {
    throw new Error('StateMessage rendered no <p> message paragraph');
  }
  return paragraph;
}

/** The wrapper the caller's `children` are rendered in. */
function detailOf(container: HTMLElement): HTMLDivElement {
  const detail = rootOf(container).querySelector('div');
  if (!(detail instanceof HTMLDivElement)) {
    throw new Error('StateMessage rendered no detail wrapper for its children');
  }
  return detail;
}

/** The retry action the primitive renders when `onRetry` is supplied. */
function retryButtonOf(container: HTMLElement): HTMLButtonElement {
  const button = container.querySelector('button');
  if (!(button instanceof HTMLButtonElement)) {
    throw new Error('StateMessage rendered no retry button');
  }
  return button;
}

/** The tag names of the root's children, in document order. */
function childTagsOf(root: HTMLElement): string[] {
  return Array.from(root.children).map((child) => child.tagName);
}

/**
 * One declaration pushed through jsdom's own CSSOM. jsdom rewrites what React
 * writes — `flex: none` expands to `0 0 auto` and a multi-layer `box-shadow` is
 * reordered with px lengths — so an expectation expressed this way stays derived
 * from the `theme.ts` token instead of from a copy of the rewritten string.
 */
function storedDeclaration(
  property: string,
  apply: (style: CSSStyleDeclaration) => void,
): string {
  const probe = document.createElement('div');
  apply(probe.style);
  return probe.style.getPropertyValue(property);
}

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

describe('StateMessage announcement', () => {
  it('covers every kind the union declares', () => {
    const declared: readonly StateMessageKind[] = ['empty', 'error', 'loading'];
    expect(KIND_CASES.map((kindCase) => kindCase.kind).sort()).toEqual([...declared].sort());
  });

  it.each(KIND_CASES)(
    '$name: is a div whose role is $role, busy only while loading',
    ({ kind, role }) => {
      const container = renderStateMessage(kind);
      const root = rootOf(container);

      expect(root.tagName).toBe('DIV');
      expect(root.getAttribute('role')).toBe(role);
      expect(container.querySelector('[role]:not([role="none"])')).toBe(root);
      // `alert` and `status` supply their own politeness, so the busy flag is the
      // only other state attribute and it marks loading alone.
      if (kind === 'loading') {
        expect(root.getAttribute('aria-busy')).toBe('true');
      } else {
        expect(root.getAttribute('aria-busy')).toBeNull();
        expect(root.hasAttribute('aria-busy')).toBe(false);
      }
    },
  );

  it.each(KIND_CASES)('$name: declares no second live region beside the root role', ({ kind }) => {
    const container = renderStateMessage(kind);
    const root = rootOf(container);

    expect(container.querySelectorAll('[role="alert"], [role="status"]')).toHaveLength(1);
    expect(root.hasAttribute('aria-live')).toBe(false);
    expect(container.querySelector('[aria-live]')).toBeNull();
  });

  it('renders only the marker and the message paragraph when given nothing else', () => {
    const container = renderStateMessage('empty');
    const root = rootOf(container);

    expect(childTagsOf(root)).toEqual(['SPAN', 'P']);
    expect(root.childElementCount).toBe(2);
    expect(container.querySelector('button')).toBeNull();
  });
});

describe('StateMessage message', () => {
  it.each(KIND_CASES)(
    '$name: says "$defaultMessage" when no message is given',
    ({ kind, defaultMessage }) => {
      const container = renderStateMessage(kind);

      expect(paragraphOf(container).textContent).toBe(defaultMessage);
    },
  );

  it.each(KIND_CASES)(
    '$name: falls back to the default sentence for an empty-string message',
    ({ kind, defaultMessage }) => {
      const container = renderStateMessage(kind, { message: '' });

      expect(paragraphOf(container).textContent).toBe(defaultMessage);
    },
  );

  it.each(KIND_CASES)(
    '$name: renders a non-empty message verbatim instead of the default',
    ({ kind, defaultMessage }) => {
      const message = 'Host stopped reporting 4m ago';
      const container = renderStateMessage(kind, { message });

      expect(paragraphOf(container).textContent).toBe(message);
      expect(paragraphOf(container).textContent).not.toBe(defaultMessage);
    },
  );

  it('treats a whitespace-only message as a message rather than as absent', () => {
    const container = renderStateMessage('error', { message: '   ' });

    // Only the empty string triggers the fallback: a message the caller passed is
    // rendered as it was written.
    expect(paragraphOf(container).textContent).toBe('   ');
  });
});

describe('StateMessage palette and typography', () => {
  it.each(KIND_CASES)('$name: paints the marker in the state accent', ({ kind, accent }) => {
    const marker = markerOf(renderStateMessage(kind));

    expect(marker.getAttribute('aria-hidden')).toBe('true');
    expect(marker.style.backgroundColor).toBe(rgbOf(accent));
  });

  it.each(KIND_CASES)('$name: paints the message in the kind text tone', ({
    kind,
    messageColor,
  }) => {
    const paragraph = paragraphOf(renderStateMessage(kind));

    expect(paragraph.style.color).toBe(rgbOf(messageColor));
  });

  it('draws the marker as a static rounded square on the space and radius scales', () => {
    const marker = markerOf(renderStateMessage('empty'));

    expect(marker.style.display).toBe('inline-block');
    expect(marker.style.inlineSize).toBe(space[2]);
    expect(marker.style.blockSize).toBe(space[2]);
    expect(marker.style.borderRadius).toBe(radii.lg);
    // `flex: none` keeps the marker from squeezing when the message is long.
    expect(marker.style.getPropertyValue('flex')).toBe(
      storedDeclaration('flex', (style) => {
        style.flex = 'none';
      }),
    );
  });

  it.each(KIND_CASES)('$name: sits on the surface tokens', ({ kind }) => {
    const { style } = rootOf(renderStateMessage(kind));

    expect(style.display).toBe('flex');
    expect(style.flexDirection).toBe('column');
    expect(style.alignItems).toBe('center');
    expect(style.justifyContent).toBe('center');
    expect(style.gap).toBe(space[3]);
    expect(style.backgroundColor).toBe(rgbOf(colors.surface));
    expect(style.color).toBe(rgbOf(colors.text));
    expect(style.borderRadius).toBe(radii.md);
    expect(style.boxShadow).toBe(
      storedDeclaration('box-shadow', (style_) => {
        style_.boxShadow = shadows[1];
      }),
    );
    expect(style.textAlign).toBe('center');
    // The only length the declaration writes without a token is the `0` floor
    // AAP 0.6.5 exempts.
    expect(style.minWidth).toBe('0px');
  });

  it('pads the surface on the space scale: 24px block, 16px inline', () => {
    const { style } = rootOf(renderStateMessage('empty'));

    // Logical properties: React writes them through `setProperty`, so they are
    // read back by their CSS names.
    expect(style.getPropertyValue('padding-block')).toBe(space[5]);
    expect(style.getPropertyValue('padding-inline')).toBe(space[4]);
  });

  it('draws the message paragraph on the body type scale', () => {
    const { style } = paragraphOf(renderStateMessage('loading'));

    // The paragraph reset is `0`, the one exemption AAP 0.6.5 allows.
    expect(style.margin).toBe('0px');
    expect(style.fontFamily).toBe(FONT_FAMILY_WITHOUT_QUOTES);
    expect(style.fontSize).toBe(fontSizes.sm);
    expect(style.lineHeight).toBe(String(lineHeight.normal));
    expect(style.maxWidth).toBe('100%');
    expect(style.overflowWrap).toBe('break-word');
  });
});

describe('StateMessage detail content', () => {
  it('renders children in a wrapper beneath the message, in the order given', () => {
    const container = renderStateMessage('error', {
      message: 'Host unreachable',
      children: (
        <>
          <span>last report 4m ago</span>
          <strong>agent offline</strong>
        </>
      ),
    });
    const root = rootOf(container);
    const detail = detailOf(container);

    expect(childTagsOf(root)).toEqual(['SPAN', 'P', 'DIV']);
    expect(paragraphOf(container).textContent).toBe('Host unreachable');
    expect(Array.from(detail.children).map((child) => child.tagName)).toEqual(['SPAN', 'STRONG']);
    expect(detail.textContent).toBe('last report 4m agoagent offline');
    // Layout only: the caller's own typography is not restyled by the wrapper.
    expect(detail.style.minWidth).toBe('0px');
    expect(detail.style.maxWidth).toBe('100%');
  });

  it.each(ABSENT_CHILDREN)('renders no detail wrapper for $name', ({ value }) => {
    const container = renderStateMessage('empty', { children: value });

    expect(container.querySelectorAll('div')).toHaveLength(1);
    expect(childTagsOf(rootOf(container))).toEqual(['SPAN', 'P']);
  });

  it('renders a numeric zero child as content rather than treating it as absent', () => {
    const container = renderStateMessage('empty', { children: 0 });

    expect(childTagsOf(rootOf(container))).toEqual(['SPAN', 'P', 'DIV']);
    expect(detailOf(container).textContent).toBe('0');
  });
});

describe('StateMessage retry action', () => {
  it('renders no retry action without onRetry', () => {
    const container = renderStateMessage('error');

    expect(container.querySelector('button')).toBeNull();
    // Only the marker is a span: nothing else stands in for a button.
    expect(container.querySelectorAll('span')).toHaveLength(1);
    expect(childTagsOf(rootOf(container))).toEqual(['SPAN', 'P']);
  });

  it('renders the retry action as the Button primitive labelled Retry', () => {
    const container = renderStateMessage('error', { onRetry: () => undefined });
    const button = retryButtonOf(container);

    expect(button.tagName).toBe('BUTTON');
    expect(button.type).toBe('button');
    expect(button.textContent).toBe('Retry');
    expect(button.childElementCount).toBe(0);
    expect(button.disabled).toBe(false);

    // `size="sm"` and `variant="secondary"`: the dense type step, and the
    // `control` fill with a `borderWidth` edge rather than the primary action's
    // brand colour — the panel behind it is `colors.surface`, so a surface fill
    // would leave the control with no visible boundary.
    expect(button.style.backgroundColor).toBe(rgbOf(colors.control));
    expect(button.style.border).toBe(`${borderWidth} solid ${rgbOf(colors.border)}`);
    expect(button.style.color).toBe(rgbOf(colors.text));
    expect(button.style.fontSize).toBe(fontSizes.sm);
    expect(button.style.borderRadius).toBe(radii.sm);
    expect(button.style.getPropertyValue('padding-block')).toBe(space[1]);
    expect(button.style.getPropertyValue('padding-inline')).toBe(space[3]);
    expect(button.style.cursor).toBe('pointer');
  });

  it('calls onRetry once per activation', () => {
    const onRetry = vi.fn<() => void>();
    const container = renderStateMessage('error', { onRetry });
    const button = retryButtonOf(container);

    fireEvent.click(button);
    expect(onRetry).toHaveBeenCalledTimes(1);

    fireEvent.click(button);
    expect(onRetry).toHaveBeenCalledTimes(2);
  });

  it('places the retry action last, beneath the caller detail', () => {
    const container = renderStateMessage('loading', {
      onRetry: () => undefined,
      children: <span>retrying in 5s</span>,
    });
    const root = rootOf(container);

    expect(childTagsOf(root)).toEqual(['SPAN', 'P', 'DIV', 'BUTTON']);
    expect(retryButtonOf(container)).toBe(root.lastElementChild);
    expect(detailOf(container).textContent).toBe('retrying in 5s');
  });
});

describe('StateMessage exports', () => {
  it('exposes the same component as a named and as a default export', () => {
    expect(DefaultStateMessage).toBe(StateMessage);
  });
});
