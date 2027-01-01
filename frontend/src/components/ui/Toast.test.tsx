/**
 * Behavioural tests for the transient feedback primitive (AAP 0.6.2, 0.6.3,
 * 0.6.5, 0.7.5).
 *
 * A toast is the one surface that reports what an action just did without taking
 * focus, so what is asserted here is the contract every screen that renders a
 * result inherits: the message sits in a `role="status"` / `aria-live="polite"`
 * live region and is the node the caller passed, the leading accent block is
 * decorative (`aria-hidden`) and carries its tone's colour from `theme.ts`, the
 * surface is anchored to the bottom-end corner at the toast layer, and both
 * controls are the `Button` primitive — the optional action, then `Dismiss`.
 *
 * The auto-dismiss effect is pinned in full because only a clock makes it
 * observable: 5000 ms when the caller names no interval, no timer at all for a
 * non-positive one, exactly one dismissal when the timer and the Dismiss button
 * race, a fresh full interval when the message or the tone changes (the stale
 * timer must never dismiss the content now on screen), and a timer that keeps
 * running across a re-render with a fresh `onDismiss` while calling the newest
 * callback.
 *
 * Inline declarations are read through `element.style` rather than
 * `toHaveStyle`, as `Badge.test.tsx` does: jsdom's CSSOM normalises what it
 * stores — hex colours become `rgb(...)`, `box-shadow` layers come back with the
 * colour first and every length in `px`, and a `calc()` is folded — so every
 * expectation is derived from the imported token, never from a literal copy.
 *
 * The surface is portalled into `document.body` (the same pattern `Modal` uses),
 * so every query below is scoped there: Testing Library's render container stays
 * empty, and the portal placement suite pins that the surface sits directly under
 * `document.body` even when the caller renders the toast inside a table cell or
 * a form.
 */
import { fireEvent, render } from '@testing-library/react';
import type { ReactElement } from 'react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { colors, fonts, fontSizes, lineHeight, radii, shadows, space, zIndex } from '../../theme';
import DefaultToast, { Toast } from './Toast';
import type { ToastProps, ToastTone } from './Toast';

/** Every tone the primitive claims, so a new one cannot skip the accent assertions. */
const TONES: readonly ToastTone[] = ['success', 'error', 'info'];

/** The accent each tone must resolve to from the design tokens (AAP 0.6.3). */
const EXPECTED_ACCENTS: Record<ToastTone, string> = {
  success: colors.success,
  error: colors.critical,
  info: colors.primary,
};

/** The interval the component uses when its caller names none. */
const DEFAULT_AUTO_DISMISS_MS = 5000;

/** Intervals the component documents as scheduling no timer at all. */
const NO_TIMER_INTERVALS: readonly number[] = [0, -1, -5000];

/** Custom intervals a caller may name, spanning a tick, a short wait and a long one. */
const CUSTOM_INTERVALS: readonly number[] = [1, 2500, 10_000];

/** Long enough that any timer the component could have scheduled would have fired. */
const LONG_WAIT_MS = 60_000;

/**
 * `fontFamily` as jsdom stores it: the CSSOM drops the quotes around the family
 * names, so the token reads back unquoted. Comparing the stripped token keeps
 * the assertion tied to `theme.ts` rather than to a copy of the stack.
 */
const FONT_FAMILY_WITHOUT_QUOTES = fonts.body.replaceAll("'", '');

/** One change of content that starts a new life for the auto-dismiss timer. */
interface RelifeCase {
  /** The prop that changes, named as the case reads. */
  readonly name: string;
  readonly message: string;
  readonly tone: ToastTone;
}

/**
 * The two content props the timer is keyed on. Each case changes exactly one of
 * them, so a suite that keyed on the wrong one fails one of the two.
 */
const RELIFE_CASES: readonly RelifeCase[] = [
  { name: 'message', message: 'Deploy finished', tone: 'info' },
  { name: 'tone', message: 'Deploy started', tone: 'error' },
];

beforeEach(() => {
  // The dismissal contract is a clock's, so every case drives its own timers.
  vi.useFakeTimers();
});

afterEach(() => {
  // Fake timers are the test's own responsibility: a leak would stop the next
  // suite's real-clock waits from ever resolving.
  vi.useRealTimers();
});

/**
 * The value jsdom's CSSOM stores for a declaration, produced by handing the
 * token itself to a detached element: `box-shadow` comes back with each layer's
 * colour first and every length in `px`, and `calc(100% - 2 * 24px)` folds to
 * `calc(100% - 48px)`. Deriving the expectation that way keeps it tied to
 * `theme.ts` instead of repeating the normalised spelling here.
 */
function cssomValue(property: 'maxWidth' | 'boxShadow', value: string): string {
  const probe = document.createElement('div');
  probe.style[property] = value;
  const stored = probe.style[property];
  if (stored === '') {
    throw new Error(`jsdom stored nothing for ${property}: ${value}`);
  }
  return stored;
}

/** The toast's message container: the one `role="status"` live region the toast renders. */
function queryMessage(root: ParentNode = document.body): HTMLElement {
  const message = root.querySelector('[role="status"]');
  if (!(message instanceof HTMLElement)) {
    throw new Error('the toast rendered no role="status" message container');
  }
  return message;
}

/**
 * The toast's surface: the element wrapping the live region. It is located
 * through the message rather than through the render container, which stays
 * empty once the surface is portalled into `document.body` — and locating it
 * this way keeps the surface's own ancestry observable.
 */
function querySurface(root: ParentNode = document.body): HTMLElement {
  const surface = queryMessage(root).parentElement;
  if (!(surface instanceof HTMLElement)) {
    throw new Error('the toast rendered no surface element');
  }
  return surface;
}

/** The accent block: the one decorative span the surface renders. */
function queryAccent(root: ParentNode = document.body): HTMLElement {
  const accent = root.querySelector('span[aria-hidden="true"]');
  if (!(accent instanceof HTMLElement)) {
    throw new Error('the toast rendered no aria-hidden accent block');
  }
  return accent;
}

/** Every `<button>` in the tree, in document order. */
function queryButtons(root: ParentNode = document.body): HTMLButtonElement[] {
  return Array.from(root.querySelectorAll('button'));
}

/** The one button whose visible label is exactly `label`. */
function queryButton(label: string, root: ParentNode = document.body): HTMLButtonElement {
  const button = queryButtons(root).find((candidate) => candidate.textContent === label);
  if (button === undefined) {
    throw new Error(`the toast rendered no button labelled "${label}"`);
  }
  return button;
}

describe('Toast announcement', () => {
  it.each(TONES)('announces the %s message in a polite status region', (tone) => {
    const { getByRole } = render(<Toast tone={tone} message="Deploy finished" onDismiss={vi.fn()} />);

    const message = queryMessage();

    expect(message.tagName).toBe('DIV');
    expect(message.getAttribute('role')).toBe('status');
    expect(message.getAttribute('aria-live')).toBe('polite');
    expect(message.textContent).toBe('Deploy finished');
    // One live region, and it is the element the accessibility tree exposes:
    // the outcome is announced once, without taking focus.
    expect(getByRole('status')).toBe(message);
    expect(document.body.querySelectorAll('[role="status"]')).toHaveLength(1);
    // The controls stay outside the live region, so re-announcing the message
    // never re-reads a button label.
    expect(message.querySelector('button')).toBeNull();
  });

  it('renders a non-string message node as given', () => {
    render(
      <Toast
        tone="success"
        message={
          <span>
            Deploy finished on <strong>sim-a</strong>
          </span>
        }
        onDismiss={vi.fn()}
      />,
    );

    const message = queryMessage();
    const emphasis = message.querySelector('strong');

    expect(message.textContent).toBe('Deploy finished on sim-a');
    expect(message.firstElementChild?.tagName).toBe('SPAN');
    if (!(emphasis instanceof HTMLElement)) {
      throw new Error('the toast did not render the message node it was given');
    }
    expect(emphasis.textContent).toBe('sim-a');
  });
});

describe('Toast tone accent', () => {
  it.each(TONES)('paints the %s accent block from its tone token and hides it', (tone) => {
    render(<Toast tone={tone} message="Saved" onDismiss={vi.fn()} />);

    const accent = queryAccent();

    expect(accent.tagName).toBe('SPAN');
    // Decorative: the message text states the outcome, so colour is never the
    // sole cue and the block carries nothing for a screen reader to read.
    expect(accent.getAttribute('aria-hidden')).toBe('true');
    expect(accent.textContent).toBe('');
    expect(accent.style.backgroundColor).toBe(rgbOf(EXPECTED_ACCENTS[tone]));
    expect(accent.style.getPropertyValue('inline-size')).toBe(space[1]);
    expect(accent.style.borderRadius).toBe(radii.sm);
    // It spans the message's height, so a wrapped message keeps a full marker.
    expect(accent.style.alignSelf).toBe('stretch');
  });
});

describe('Toast surface', () => {
  /**
   * Renders one toast and returns the surface it drew. The surface's tokens are
   * the same for every tone — the tone reaches only the accent block — so one
   * render of it is the whole contract.
   */
  function surfaceOf(): HTMLElement {
    render(<Toast tone="info" message="Stream reconnected" onDismiss={vi.fn()} />);
    return querySurface();
  }

  it('anchors the surface to the bottom-end corner at the toast layer', () => {
    const surface = surfaceOf();

    expect(surface.style.position).toBe('fixed');
    expect(surface.style.getPropertyValue('inset-block-end')).toBe(space[5]);
    expect(surface.style.getPropertyValue('inset-inline-end')).toBe(space[5]);
    expect(surface.style.zIndex).toBe(String(zIndex.toast));
    // The opposite corner inset mirrors this one, so a long message wraps
    // inside the viewport instead of running past its edge.
    expect(surface.style.maxWidth).toBe(cssomValue('maxWidth', `calc(100% - 2 * ${space[5]})`));
  });

  it('paints the surface, its text and its elevation from the tokens', () => {
    const surface = surfaceOf();

    expect(surface.style.backgroundColor).toBe(rgbOf(colors.surface));
    expect(surface.style.color).toBe(rgbOf(colors.text));
    expect(surface.style.borderRadius).toBe(radii.md);
    expect(surface.style.boxShadow).toBe(cssomValue('boxShadow', shadows[2]));
    expect(surface.style.fontFamily).toBe(FONT_FAMILY_WITHOUT_QUOTES);
    expect(surface.style.fontSize).toBe(fontSizes.sm);
    expect(surface.style.lineHeight).toBe(String(lineHeight.normal));
  });

  it('lays the accent, message and controls out in one flex row on the space scale', () => {
    const surface = surfaceOf();

    expect(surface.style.display).toBe('flex');
    expect(surface.style.alignItems).toBe('center');
    expect(surface.style.gap).toBe(space[3]);
    // Logical properties: React writes them through `setProperty`, so they are
    // read back by their CSS names.
    expect(surface.style.getPropertyValue('padding-block')).toBe(space[3]);
    expect(surface.style.getPropertyValue('padding-inline')).toBe(space[4]);

    // The message is the row's wrapping cell, on the body type scale.
    const message = queryMessage(surface);
    expect(message.style.overflowWrap).toBe('break-word');
    expect(message.style.color).toBe(rgbOf(colors.text));
    expect(message.style.fontFamily).toBe(FONT_FAMILY_WITHOUT_QUOTES);
    expect(message.style.fontSize).toBe(fontSizes.sm);
    expect(message.style.lineHeight).toBe(String(lineHeight.normal));
  });

  it('renders the accent, then the message, then the Dismiss control', () => {
    render(<Toast tone="info" message="Saved" onDismiss={vi.fn()} />);
    const surface = querySurface();

    const children = Array.from(surface.children);
    expect(children).toHaveLength(3);
    expect(children[0]).toBe(queryAccent());
    expect(children[1]).toBe(queryMessage());
    expect(children[2]).toBe(queryButton('Dismiss'));
  });
});

describe('Toast controls', () => {
  it('labels the dismiss control Dismiss and reports one dismissal when it is clicked', () => {
    const onDismiss = vi.fn();
    render(<Toast tone="success" message="Deploy finished" onDismiss={onDismiss} />);

    const dismiss = queryButton('Dismiss');

    // The Button primitive's own <button type="button">: keyboard activation is
    // the native button's, and a toast inside a form never submits it.
    expect(dismiss.tagName).toBe('BUTTON');
    expect(dismiss.type).toBe('button');
    expect(dismiss.textContent).toBe('Dismiss');

    fireEvent.click(dismiss);
    expect(onDismiss).toHaveBeenCalledTimes(1);
  });

  it('renders Dismiss as the only button when no action is supplied', () => {
    render(<Toast tone="info" message="Stream reconnected" onDismiss={vi.fn()} />);

    expect(queryButtons().map((button) => button.textContent)).toEqual(['Dismiss']);
  });

  it('renders the action beside Dismiss, runs it, and leaves dismissal to the caller', () => {
    const onDismiss = vi.fn();
    const onAction = vi.fn();
    render(
      <Toast
        tone="error"
        message="Deploy failed"
        onDismiss={onDismiss}
        action={{ label: 'View log', onClick: onAction }}
      />,
    );

    expect(queryButtons().map((button) => button.textContent)).toEqual(['View log', 'Dismiss']);

    fireEvent.click(queryButton('View log'));

    expect(onAction).toHaveBeenCalledTimes(1);
    // Whether the toast then dismisses is the caller's choice, so activating the
    // action reports nothing on the toast's behalf.
    expect(onDismiss).not.toHaveBeenCalled();
  });
});

describe('Toast auto-dismiss', () => {
  it('dismisses itself once at the default 5000 ms', () => {
    const onDismiss = vi.fn();
    render(<Toast tone="info" message="Stream reconnected" onDismiss={onDismiss} />);

    vi.advanceTimersByTime(DEFAULT_AUTO_DISMISS_MS - 1);
    expect(onDismiss).not.toHaveBeenCalled();

    vi.advanceTimersByTime(1);
    expect(onDismiss).toHaveBeenCalledTimes(1);

    // The timer is spent: nothing further is scheduled, however long it stays.
    vi.advanceTimersByTime(DEFAULT_AUTO_DISMISS_MS * 4);
    expect(onDismiss).toHaveBeenCalledTimes(1);
  });

  it.each(CUSTOM_INTERVALS)('waits exactly the custom %i ms it was given', (autoDismissMs) => {
    const onDismiss = vi.fn();
    render(
      <Toast tone="success" message="Saved" onDismiss={onDismiss} autoDismissMs={autoDismissMs} />,
    );

    vi.advanceTimersByTime(autoDismissMs - 1);
    expect(onDismiss).not.toHaveBeenCalled();

    vi.advanceTimersByTime(1);
    expect(onDismiss).toHaveBeenCalledTimes(1);
  });

  it.each(NO_TIMER_INTERVALS)('schedules no timer at all for autoDismissMs %i', (autoDismissMs) => {
    const onDismiss = vi.fn();
    render(
      <Toast
        tone="info"
        message="Rollback needs confirmation"
        onDismiss={onDismiss}
        autoDismissMs={autoDismissMs}
        action={{ label: 'Roll back', onClick: vi.fn() }}
      />,
    );

    // A toast carrying an action stays on screen until the operator acts on it.
    expect(vi.getTimerCount()).toBe(0);

    vi.advanceTimersByTime(LONG_WAIT_MS);
    expect(onDismiss).not.toHaveBeenCalled();
  });

  it('reports one dismissal when Dismiss is clicked and the timer would have run out', () => {
    const onDismiss = vi.fn();
    render(<Toast tone="success" message="Saved" onDismiss={onDismiss} />);

    vi.advanceTimersByTime(1000);
    fireEvent.click(queryButton('Dismiss'));
    expect(onDismiss).toHaveBeenCalledTimes(1);

    // Clicking clears the pending timer, so its deadline passes in silence.
    vi.advanceTimersByTime(DEFAULT_AUTO_DISMISS_MS);
    expect(onDismiss).toHaveBeenCalledTimes(1);
  });

  it('reports one dismissal when the timer runs out and Dismiss is then clicked', () => {
    const onDismiss = vi.fn();
    render(<Toast tone="success" message="Saved" onDismiss={onDismiss} />);

    vi.advanceTimersByTime(DEFAULT_AUTO_DISMISS_MS);
    expect(onDismiss).toHaveBeenCalledTimes(1);

    // Every click after that tick is a no-op: the dismissal was already reported.
    fireEvent.click(queryButton('Dismiss'));
    fireEvent.click(queryButton('Dismiss'));
    expect(onDismiss).toHaveBeenCalledTimes(1);
  });

  it.each(RELIFE_CASES)(
    'restarts the full interval when the $name changes, so the stale timer dismisses nothing',
    ({ message: nextMessage, tone: nextTone }) => {
      const onDismiss = vi.fn();
      const { rerender } = render(
        <Toast tone="info" message="Deploy started" onDismiss={onDismiss} />,
      );

      vi.advanceTimersByTime(3000);
      rerender(<Toast tone={nextTone} message={nextMessage} onDismiss={onDismiss} />);

      // The first render's deadline falls inside this span: its timer is gone,
      // so nothing fires when it would have.
      vi.advanceTimersByTime(DEFAULT_AUTO_DISMISS_MS - 1);
      expect(onDismiss).not.toHaveBeenCalled();

      // The new content gets the whole interval, counted from the change.
      vi.advanceTimersByTime(1);
      expect(onDismiss).toHaveBeenCalledTimes(1);
    },
  );

  it('keeps the running timer when a re-render hands in a fresh onDismiss and calls the newest', () => {
    const first = vi.fn();
    const second = vi.fn();
    const { rerender } = render(
      <Toast tone="info" message="Stream reconnected" onDismiss={first} />,
    );

    vi.advanceTimersByTime(3000);
    rerender(<Toast tone="info" message="Stream reconnected" onDismiss={second} />);

    // 2000 ms remain of the original interval: a fresh inline callback neither
    // restarts the timer nor is the one the timer calls.
    vi.advanceTimersByTime(DEFAULT_AUTO_DISMISS_MS - 3000 - 1);
    expect(first).not.toHaveBeenCalled();
    expect(second).not.toHaveBeenCalled();

    vi.advanceTimersByTime(1);
    expect(first).not.toHaveBeenCalled();
    expect(second).toHaveBeenCalledTimes(1);
  });

  it('calls nothing when the toast unmounts before the deadline', () => {
    const onDismiss = vi.fn();
    const { unmount } = render(<Toast tone="success" message="Saved" onDismiss={onDismiss} />);

    vi.advanceTimersByTime(2000);
    unmount();
    // The effect's cleanup cleared the timer: nothing is left to fire.
    expect(vi.getTimerCount()).toBe(0);

    vi.advanceTimersByTime(LONG_WAIT_MS);
    expect(onDismiss).not.toHaveBeenCalled();
  });

  it('calls nothing further when the toast unmounts after a dismissal click', () => {
    const onDismiss = vi.fn();
    const { unmount } = render(<Toast tone="success" message="Saved" onDismiss={onDismiss} />);

    fireEvent.click(queryButton('Dismiss'));
    expect(onDismiss).toHaveBeenCalledTimes(1);

    unmount();
    vi.advanceTimersByTime(LONG_WAIT_MS);
    expect(onDismiss).toHaveBeenCalledTimes(1);
  });
});

describe('Toast exports', () => {
  it('exposes the same component as its named and default export', () => {
    expect(DefaultToast).toBe(Toast);

    render(<DefaultToast tone="info" message="Stream reconnected" onDismiss={vi.fn()} />);

    expect(queryMessage().textContent).toBe('Stream reconnected');
  });
});

/** A component under test: the two import forms the file exports. */
type ToastComponent = (props: ToastProps) => ReactElement;

/** One mount context a caller renders a toast from, wrapping the toast element. */
interface PortalCase {
  readonly name: string;
  readonly Component: ToastComponent;
  readonly wrap: (toast: ReactElement) => ReactElement;
}

/** The two exports the file carries, so neither import form can skip the portal. */
const TOAST_EXPORTS: readonly { readonly label: string; readonly Component: ToastComponent }[] = [
  { label: 'named', Component: Toast },
  { label: 'default', Component: DefaultToast },
];

/**
 * The two DOM positions a caller renders a toast from: a row's ACTIONS cell,
 * which unmounts with its row, and a form, which a fixed surface rendered in
 * place would sit inside.
 */
const PORTAL_MOUNTS: readonly {
  readonly label: string;
  readonly wrap: (toast: ReactElement) => ReactElement;
}[] = [
  {
    label: 'a table row cell',
    wrap: (toast) => (
      <table>
        <tbody>
          <tr>
            <td>{toast}</td>
          </tr>
        </tbody>
      </table>
    ),
  },
  {
    label: 'a form',
    wrap: (toast) => <form onSubmit={(event) => event.preventDefault()}>{toast}</form>,
  },
];

/** The cross product: each export mounted inside each caller position. */
const PORTAL_CASES: readonly PortalCase[] = TOAST_EXPORTS.flatMap(({ label, Component }) =>
  PORTAL_MOUNTS.map((mount) => ({
    name: `mounts the ${label} export rendered inside ${mount.label} directly under document.body`,
    Component,
    wrap: mount.wrap,
  })),
);

describe('Toast portal placement', () => {
  it.each(PORTAL_CASES)('$name', ({ Component, wrap }) => {
    const { container } = render(
      wrap(<Component tone="success" message="Container stopped" onDismiss={vi.fn()} />),
    );

    const surface = querySurface();

    // The surface is a direct child of body — never a descendant of the cell or
    // form that rendered it — so no row unmount can take the toast with it and
    // no stacking context inside the page sits over it.
    expect(surface.parentElement).toBe(document.body);
    expect(document.body.contains(surface)).toBe(true);
    expect(container.contains(surface)).toBe(false);
    expect(surface.closest('td, form')).toBeNull();
    // The mounting node is still in the page: the toast is a sibling of it, not
    // part of its subtree.
    expect(container.firstElementChild).not.toBeNull();
    expect(queryMessage().textContent).toBe('Container stopped');
  });

  it('removes the portalled surface from document.body when it unmounts', () => {
    const { unmount } = render(
      <Toast tone="success" message="Container stopped" onDismiss={vi.fn()} />,
    );

    const surface = querySurface();
    expect(surface.parentElement).toBe(document.body);

    unmount();

    // React removes a portalled node with the component that owns it, so a
    // screen that clears its toast leaves nothing behind in body.
    expect(surface.isConnected).toBe(false);
    expect(document.body.querySelector('[role="status"]')).toBeNull();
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
