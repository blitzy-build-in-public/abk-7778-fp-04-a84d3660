/**
 * Behavioural tests for the dialog primitives (AAP 0.6.2, 0.6.5, 0.7.5, 0.14.2).
 *
 * `Modal.tsx` exports both primitives this suite covers: `Modal`, the portalled
 * surface a screen composes directly, and `ConfirmDialog`, the one confirmation
 * shape the destructive host actions use — container stop and restart, deploy,
 * rollback. Composing the second on the first is the point of the design, so
 * the cases below pin the contract each export carries: the dialog is named by
 * its title, focus moves in on open and returns to the opener on close, Tab
 * wraps at both ends and is otherwise the browser's own, Escape dismisses, and
 * a closed dialog leaves neither DOM nor a document listener behind.
 *
 * Three behaviours belong to the composition alone and are pinned as such: a
 * scrim click never abandons a destructive confirmation, while `pending` both
 * actions are disabled, Escape is ignored and the focus trap holds with no
 * focusable control left to hold it, and the confirm action wears the
 * destructive `danger` tone unless the caller asks for `primary`.
 *
 * The dialog portals into `document.body`, outside the render container, so
 * every query goes through Testing Library's `screen` — a container-scoped
 * query would never find it. The dialog role sits on the panel, not on the
 * full-viewport overlay that centres it, so `getByRole('dialog')` resolves the
 * panel, the overlay is its parent and the scrim — which carries no test id —
 * is located inside the overlay by the one marker the component documents on
 * it: `aria-hidden="true"`. While a dialog is open every other direct child of
 * `document.body` is `inert` and `aria-hidden="true"`, so the assertions about
 * the page behind the scrim read the render container itself: a role query
 * would not see a hidden subtree at all.
 *
 * The cases below also pin what that scaffolding guarantees: the panel is the
 * dialog element, the background is hidden and unclickable while the dialog is
 * open and put back exactly as it was when it closes, the body cannot scroll
 * behind the scrim, focus is claimed with `preventScroll` and the panel's own
 * scroll offset reset so its title and the first field's label stay in view,
 * and a dialog stacked on another one hides the outer dialog's overlay and
 * hands it back — with Escape still belonging to the dialog on top — when it
 * closes.
 *
 * Determinism (AAP 0.14.2): each case creates its own spies and its own harness
 * state, renders through `renderWithProviders` so no query cache or route
 * outlives the case, runs on real timers so `waitFor` settles on the component's
 * own effects, and touches neither network nor console. Nothing below the
 * constants is written at module scope, so `--sequence.shuffle` cannot change a
 * result.
 */
import { fireEvent, screen, waitFor, within } from '@testing-library/react';
import { useState } from 'react';
import type { MouseEvent as ReactMouseEvent, ReactElement, ReactNode } from 'react';
import { describe, expect, it, vi } from 'vitest';
import type { Mock } from 'vitest';

import { renderWithProviders } from '../../test/render';
import { colors, spacePx } from '../../theme';
import { Button } from './Button';
import { Field, TextInput } from './Field';
import { ConfirmDialog, Modal } from './Modal';
import type { ConfirmDialogVariant } from './Modal';

/** The label of the button a case clicks to open the dialog it is testing. */
const TRIGGER_LABEL = 'Open';

/** Content of the plain dialog cases, matching the deploy target a host detail screen opens. */
const MODAL_TITLE = 'Deploy to web-1';
const MODAL_BODY = 'Deploys the configured branch head and restarts the API service.';

/** Id of the element a `describedBy` case wires to the dialog's `aria-describedby`. */
const DESCRIBED_BY_ID = 'deploy-consequence';

/** The confirmation the destructive host actions put in front of an operator. */
const CONFIRM_TITLE = 'Stop api-gateway';
const CONFIRM_BODY = 'Stopping api-gateway takes it out of the load balancer.';
const CONFIRM_LABEL = 'Stop container';

/** `ConfirmDialog`'s default cancel label, asserted as a default rather than passed in. */
const CANCEL_LABEL = 'Cancel';

/** One footer value the component documents as absent rather than as content. */
interface AbsentFooterCase {
  readonly label: string;
  readonly footer: ReactNode;
}

/**
 * Footer values that are conditional-render results rather than content, so
 * neither may leave an empty footer row holding a gap open below the body.
 */
const ABSENT_FOOTER_CASES: readonly AbsentFooterCase[] = [
  { label: 'the empty string', footer: '' },
  { label: 'false', footer: false },
];

/* ============================================================================
 * Harnesses
 * ========================================================================== */

/**
 * A screen that owns one dialog: a trigger that opens it and an `onClose` that
 * closes it, exactly as the fleet and host screens do. Reporting to the spy
 * before closing is what lets a case assert both the call and the result.
 */
interface ModalHarnessProps {
  readonly onClose: () => void;
  readonly title?: string;
  readonly footer?: ReactNode;
  readonly describedBy?: string;
  readonly dismissOnScrimClick?: boolean;
  readonly children?: ReactNode;
}

function ModalHarness({
  onClose,
  title = MODAL_TITLE,
  footer,
  describedBy,
  dismissOnScrimClick,
  children,
}: ModalHarnessProps): ReactElement {
  const [open, setOpen] = useState(false);

  // A real click focuses the trigger before the dialog mounts; jsdom's
  // dispatchEvent leaves focus where it was, so the opener is focused here and
  // "focus returns to the opener" is assertable rather than accidental.
  const handleOpen = (event: ReactMouseEvent<HTMLButtonElement>): void => {
    event.currentTarget.focus();
    setOpen(true);
  };

  const handleClose = (): void => {
    onClose();
    setOpen(false);
  };

  return (
    <>
      <Button onClick={handleOpen}>{TRIGGER_LABEL}</Button>
      <Modal
        open={open}
        title={title}
        footer={footer}
        describedBy={describedBy}
        dismissOnScrimClick={dismissOnScrimClick}
        onClose={handleClose}
      >
        {children ?? MODAL_BODY}
      </Modal>
    </>
  );
}

interface ConfirmHarnessProps {
  readonly onConfirm: () => void;
  readonly onCancel: () => void;
  readonly pending?: boolean;
  readonly variant?: ConfirmDialogVariant;
}

/** The same screen shape for `ConfirmDialog`, which has no children or footer of its own. */
function ConfirmHarness({
  onConfirm,
  onCancel,
  pending = false,
  variant,
}: ConfirmHarnessProps): ReactElement {
  const [open, setOpen] = useState(false);

  const handleOpen = (event: ReactMouseEvent<HTMLButtonElement>): void => {
    event.currentTarget.focus();
    setOpen(true);
  };

  const handleConfirm = (): void => {
    onConfirm();
    setOpen(false);
  };

  const handleCancel = (): void => {
    onCancel();
    setOpen(false);
  };

  return (
    <>
      <Button onClick={handleOpen}>{TRIGGER_LABEL}</Button>
      <ConfirmDialog
        open={open}
        title={CONFIRM_TITLE}
        body={CONFIRM_BODY}
        confirmLabel={CONFIRM_LABEL}
        variant={variant}
        pending={pending}
        onConfirm={handleConfirm}
        onCancel={handleCancel}
      />
    </>
  );
}

/** Three actions in one footer: the first, middle and last of the dialog's tab order. */
function ThreeActionFooter(): ReactElement {
  const noop = (): void => undefined;
  return (
    <>
      <Button variant="ghost" onClick={noop}>
        Details
      </Button>
      <Button variant="secondary" onClick={noop}>
        Back
      </Button>
      <Button variant="danger" onClick={noop}>
        Deploy
      </Button>
    </>
  );
}

/** The titles of the two dialogs a stacked case opens, outer first. */
const OUTER_TITLE = 'Deploy to web-1';
const INNER_TITLE = 'Stop api-gateway';

/**
 * A screen that opens a dialog from inside another dialog: the shape the
 * background stack has to keep sane. While the inner dialog is open the outer
 * dialog's overlay is hidden and inert like the rest of the page; closing the
 * inner one hands the outer dialog back its interactivity.
 */
function StackedHarness(): ReactElement {
  const [outerOpen, setOuterOpen] = useState(false);
  const [innerOpen, setInnerOpen] = useState(false);

  return (
    <>
      <Button onClick={() => setOuterOpen(true)}>Open outer</Button>
      <Modal
        open={outerOpen}
        title={OUTER_TITLE}
        onClose={() => setOuterOpen(false)}
        footer={<Button onClick={() => setInnerOpen(true)}>Open inner</Button>}
      >
        Outer body
      </Modal>
      <Modal open={innerOpen} title={INNER_TITLE} onClose={() => setInnerOpen(false)}>
        Inner body
      </Modal>
    </>
  );
}

/* ============================================================================
 * Render and query helpers
 * ========================================================================== */

/**
 * Renders the `Modal` harness with a fresh `onClose` spy for one case. The
 * container the harness renders into — a direct child of `document.body` — is
 * returned with it, because that is the element the open dialog must hide from
 * the rest of the page and hand back on close.
 */
function renderModal(
  options: Omit<ModalHarnessProps, 'onClose'> = {},
): { readonly onClose: Mock<() => void>; readonly container: HTMLElement } {
  const onClose = vi.fn<() => void>();
  const { container } = renderWithProviders(<ModalHarness onClose={onClose} {...options} />);
  return { onClose, container };
}

/** Renders the `ConfirmDialog` harness with fresh spies for one case. */
function renderConfirm(
  options: { readonly pending?: boolean; readonly variant?: ConfirmDialogVariant } = {},
): { readonly onConfirm: Mock<() => void>; readonly onCancel: Mock<() => void> } {
  const onConfirm = vi.fn<() => void>();
  const onCancel = vi.fn<() => void>();
  renderWithProviders(
    <ConfirmHarness
      onConfirm={onConfirm}
      onCancel={onCancel}
      pending={options.pending}
      variant={options.variant}
    />,
  );
  return { onConfirm, onCancel };
}

/** The trigger every harness renders. */
function trigger(): HTMLElement {
  return screen.getByRole('button', { name: TRIGGER_LABEL });
}

/** Opens the dialog from its trigger and returns the dialog it rendered. */
function openFrom(openTrigger: HTMLElement): HTMLElement {
  fireEvent.click(openTrigger);
  return screen.getByRole('dialog');
}

/**
 * The overlay: the fixed, full-viewport direct child of `document.body` that
 * centres the panel and carries the scrim. The dialog role is on the panel, so
 * the overlay is that panel's parent and carries no role of its own.
 */
function overlayOf(dialog: HTMLElement): HTMLElement {
  const overlay = dialog.parentElement;
  if (overlay === null || overlay === document.body) {
    throw new Error('Modal rendered its dialog panel outside a full-viewport overlay');
  }
  return overlay;
}

/**
 * The scrim: the `aria-hidden` layer inside the overlay the panel sits above,
 * and the only element of the overlay carrying that attribute.
 */
function scrimOf(dialog: HTMLElement): HTMLElement {
  const scrim = overlayOf(dialog).querySelector<HTMLElement>('[aria-hidden="true"]');
  if (scrim === null) {
    throw new Error('Modal rendered no aria-hidden scrim layer');
  }
  return scrim;
}

/** The n-th button inside the dialog, in DOM order — which is its tab order. */
function buttonAt(dialog: HTMLElement, index: number): HTMLElement {
  const buttons = within(dialog).getAllByRole('button');
  const button = buttons.at(index);
  if (button === undefined) {
    throw new Error(`the dialog has no button at index ${index} (it has ${buttons.length})`);
  }
  return button;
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

/* ============================================================================
 * Modal
 * ========================================================================== */

describe('Modal', () => {
  it('renders a modal dialog named by its title', () => {
    renderModal();
    const dialog = openFrom(trigger());

    expect(dialog).toHaveAttribute('aria-modal', 'true');
    expect(dialog).toHaveAccessibleName(MODAL_TITLE);
    expect(within(dialog).getByRole('heading', { name: MODAL_TITLE })).toBeInTheDocument();
  });

  it('puts the dialog role on the 576 px panel, not on the overlay that centres it', () => {
    renderModal();
    const dialog = openFrom(trigger());
    const overlay = overlayOf(dialog);

    expect(dialog).toHaveAttribute('role', 'dialog');
    expect(dialog).toHaveAttribute('aria-modal', 'true');
    expect(dialog).toHaveAttribute('tabindex', '-1');
    expect(dialog.style.maxInlineSize).toBe(`${spacePx[8] * 9}px`);
    // The full-viewport overlay is presentational: it carries no role, no
    // modal flag and nothing for the tab order to land on.
    expect(overlay).not.toHaveAttribute('role');
    expect(overlay).not.toHaveAttribute('aria-modal');
    expect(overlay).not.toHaveAttribute('tabindex');
    expect(overlay.parentElement).toBe(document.body);
    expect(scrimOf(dialog)).toHaveAttribute('aria-hidden', 'true');
  });

  it('wires aria-describedby to the element named by describedBy', () => {
    renderModal({
      describedBy: DESCRIBED_BY_ID,
      children: <p id={DESCRIBED_BY_ID}>{MODAL_BODY}</p>,
    });
    const dialog = openFrom(trigger());

    expect(dialog).toHaveAttribute('aria-describedby', DESCRIBED_BY_ID);
    expect(dialog).toHaveAccessibleDescription(MODAL_BODY);
  });

  it('omits aria-describedby when no describing element is named', () => {
    renderModal();
    const dialog = openFrom(trigger());

    expect(dialog).not.toHaveAttribute('aria-describedby');
  });

  it.each(ABSENT_FOOTER_CASES)(
    'omits the footer row when the footer is $label',
    ({ footer }) => {
      renderModal({ footer });
      const dialog = openFrom(trigger());

      // The heading and the body are the panel's only children: a rendered
      // footer row would be a third, even with nothing in it.
      expect(Array.from(dialog.children).map((child) => child.tagName)).toEqual(['H2', 'DIV']);
    },
  );

  it('moves focus to the first focusable control inside the dialog on open', async () => {
    renderModal({ footer: <Button>Close</Button> });
    const dialog = openFrom(trigger());
    const close = within(dialog).getByRole('button', { name: 'Close' });

    await waitFor(() => {
      expect(close).toHaveFocus();
    });
  });

  it('focuses the dialog container when the dialog holds no focusable control', async () => {
    renderModal();
    const dialog = openFrom(trigger());

    expect(dialog).toHaveAttribute('tabindex', '-1');
    await waitFor(() => {
      expect(dialog).toHaveFocus();
    });
  });

  it('marks the rest of the body inert and aria-hidden while open and restores it on close', () => {
    const { onClose, container } = renderModal();
    expect(container).not.toHaveAttribute('inert');
    expect(container).not.toHaveAttribute('aria-hidden');

    const dialog = openFrom(trigger());
    const overlay = overlayOf(dialog);
    expect(container).toHaveAttribute('inert');
    expect(container).toHaveAttribute('aria-hidden', 'true');
    // The overlay the dialog lives in is the one child of the body left
    // reachable, so the dialog itself is announced and operable.
    expect(overlay).not.toHaveAttribute('inert');
    expect(overlay).not.toHaveAttribute('aria-hidden');

    fireEvent.keyDown(dialog, { key: 'Escape' });
    expect(onClose).toHaveBeenCalledTimes(1);

    expect(container).not.toHaveAttribute('inert');
    expect(container).not.toHaveAttribute('aria-hidden');
    // Nothing the component touched is left behind on any child of the body.
    const touched = Array.from(document.body.children).filter(
      (child) => child.hasAttribute('inert') || child.getAttribute('aria-hidden') === 'true',
    );
    expect(touched).toEqual([]);
  });

  it('restores a background element to the attribute values it already carried', () => {
    const { container } = renderModal();
    container.setAttribute('aria-hidden', 'false');
    container.setAttribute('inert', '');

    const dialog = openFrom(trigger());
    expect(container).toHaveAttribute('aria-hidden', 'true');
    expect(container).toHaveAttribute('inert');

    fireEvent.keyDown(dialog, { key: 'Escape' });
    // Values that existed before the dialog opened come back verbatim rather
    // than being removed along with the ones the component added.
    expect(container).toHaveAttribute('aria-hidden', 'false');
    expect(container).toHaveAttribute('inert');
  });

  it('locks body scroll while open and restores the earlier inline overflow on close', () => {
    document.body.style.overflow = 'scroll';
    try {
      renderModal();
      const dialog = openFrom(trigger());
      expect(document.body.style.overflow).toBe('hidden');

      fireEvent.keyDown(dialog, { key: 'Escape' });
      expect(document.body.style.overflow).toBe('scroll');
    } finally {
      document.body.style.removeProperty('overflow');
    }
  });

  it('leaves the body with no inline overflow once a dialog closes where none was set', () => {
    renderModal();
    const dialog = openFrom(trigger());
    expect(document.body.style.overflow).toBe('hidden');

    fireEvent.keyDown(dialog, { key: 'Escape' });
    expect(document.body.style.overflow).toBe('');
  });

  it('claims focus with preventScroll and opens the panel at its top', () => {
    // Stand in for the browser scrolling the panel as the focused control comes
    // into view: the component must ask for no scrolling and reset the panel's
    // own offset afterwards, so the title and the field's label stay in view.
    const focusSpy = vi.spyOn(HTMLElement.prototype, 'focus').mockImplementation(() => {
      const panel = document.querySelector<HTMLElement>('[role="dialog"]');
      if (panel !== null) {
        panel.scrollTop = 96;
      }
    });

    renderModal({
      children: (
        <Field label="Name">
          <TextInput value="" onChange={() => undefined} />
        </Field>
      ),
    });
    const dialog = openFrom(trigger());

    expect(focusSpy).toHaveBeenCalledWith({ preventScroll: true });
    expect(dialog.scrollTop).toBe(0);
  });

  it('stacks nested dialogs: the inner one hides the outer overlay and hands it back on close', () => {
    const { container } = renderWithProviders(<StackedHarness />);
    fireEvent.click(screen.getByRole('button', { name: 'Open outer' }));

    const outerDialog = screen.getByRole('dialog', { name: OUTER_TITLE });
    const outerOverlay = overlayOf(outerDialog);
    expect(container).toHaveAttribute('inert');
    expect(container).toHaveAttribute('aria-hidden', 'true');
    expect(outerOverlay).not.toHaveAttribute('inert');

    fireEvent.click(within(outerDialog).getByRole('button', { name: 'Open inner' }));
    const innerDialog = screen.getByRole('dialog', { name: INNER_TITLE });

    // The outer dialog sits beneath the inner one, so its overlay is part of
    // the background the inner dialog hides.
    expect(outerOverlay).toHaveAttribute('inert');
    expect(outerOverlay).toHaveAttribute('aria-hidden', 'true');
    expect(container).toHaveAttribute('inert');
    expect(document.body.style.overflow).toBe('hidden');

    // Escape belongs to the dialog on top: the outer dialog stays open.
    fireEvent.keyDown(innerDialog, { key: 'Escape' });
    expect(screen.queryByRole('dialog', { name: INNER_TITLE })).not.toBeInTheDocument();

    const reopenedOuter = screen.getByRole('dialog', { name: OUTER_TITLE });
    expect(outerOverlay).not.toHaveAttribute('inert');
    expect(outerOverlay).not.toHaveAttribute('aria-hidden');
    // The page behind the outer dialog stays inert while the outer dialog is
    // still open, and its scroll stays locked.
    expect(container).toHaveAttribute('inert');
    expect(container).toHaveAttribute('aria-hidden', 'true');
    expect(document.body.style.overflow).toBe('hidden');

    fireEvent.keyDown(reopenedOuter, { key: 'Escape' });
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    expect(container).not.toHaveAttribute('inert');
    expect(container).not.toHaveAttribute('aria-hidden');
    expect(document.body.style.overflow).toBe('');
  });

  it('closes on Escape and reports the dismissal exactly once', () => {
    const { onClose } = renderModal();
    const dialog = openFrom(trigger());

    fireEvent.keyDown(dialog, { key: 'Escape' });

    expect(onClose).toHaveBeenCalledTimes(1);
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
  });

  it('leaves an ordinary key press to the browser without dismissing', () => {
    const { onClose } = renderModal();
    const dialog = openFrom(trigger());

    const notCancelled = fireEvent.keyDown(dialog, { key: 'a' });

    // Neither Escape nor Tab, so the listener returns without preventing the
    // event or closing the dialog.
    expect(notCancelled).toBe(true);
    expect(onClose).not.toHaveBeenCalled();
    expect(screen.getByRole('dialog')).toBeInTheDocument();
  });

  it('dismisses on a click on the scrim and not on a click inside the surface', () => {
    const { onClose } = renderModal();
    const dialog = openFrom(trigger());

    fireEvent.click(within(dialog).getByText(MODAL_BODY));
    expect(onClose).not.toHaveBeenCalled();
    expect(screen.getByRole('dialog')).toBeInTheDocument();

    fireEvent.click(scrimOf(dialog));
    expect(onClose).toHaveBeenCalledTimes(1);
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
  });

  it('returns focus to the opener when it closes', async () => {
    const { onClose } = renderModal();
    const openTrigger = trigger();
    const dialog = openFrom(openTrigger);
    await waitFor(() => {
      expect(dialog).toHaveFocus();
    });

    fireEvent.keyDown(dialog, { key: 'Escape' });

    expect(onClose).toHaveBeenCalledTimes(1);
    await waitFor(() => {
      expect(openTrigger).toHaveFocus();
    });
  });

  it('wraps Tab from the last focusable control to the first', () => {
    renderModal({ footer: <ThreeActionFooter /> });
    const dialog = openFrom(trigger());
    const last = buttonAt(dialog, 2);
    last.focus();
    expect(last).toHaveFocus();

    fireEvent.keyDown(last, { key: 'Tab' });

    expect(buttonAt(dialog, 0)).toHaveFocus();
  });

  it('wraps Shift+Tab from the first focusable control to the last', () => {
    renderModal({ footer: <ThreeActionFooter /> });
    const dialog = openFrom(trigger());
    const first = buttonAt(dialog, 0);
    first.focus();
    expect(first).toHaveFocus();

    fireEvent.keyDown(first, { key: 'Tab', shiftKey: true });

    expect(buttonAt(dialog, 2)).toHaveFocus();
  });

  it('leaves a Tab press between inner controls to the browser', () => {
    renderModal({ footer: <ThreeActionFooter /> });
    const dialog = openFrom(trigger());
    const middle = buttonAt(dialog, 1);
    middle.focus();

    const notCancelled = fireEvent.keyDown(middle, { key: 'Tab' });

    // Not prevented, so the browser moves focus to the next control itself;
    // jsdom has no native tabbing, which is why focus is still where it was.
    expect(notCancelled).toBe(true);
    expect(middle).toHaveFocus();
  });

  it('pulls focus back inside when Tab starts from the dialog container', () => {
    renderModal({ footer: <ThreeActionFooter /> });
    const dialog = openFrom(trigger());

    dialog.focus();
    expect(dialog).toHaveFocus();
    fireEvent.keyDown(dialog, { key: 'Tab' });
    expect(buttonAt(dialog, 0)).toHaveFocus();

    dialog.focus();
    fireEvent.keyDown(dialog, { key: 'Tab', shiftKey: true });
    expect(buttonAt(dialog, 2)).toHaveFocus();
  });

  it('renders nothing and installs no listener while closed', () => {
    const onClose = vi.fn<() => void>();
    renderWithProviders(
      <Modal open={false} title={MODAL_TITLE} onClose={onClose}>
        {MODAL_BODY}
      </Modal>,
    );

    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    expect(screen.queryByText(MODAL_BODY)).not.toBeInTheDocument();

    fireEvent.keyDown(document, { key: 'Escape' });
    expect(onClose).not.toHaveBeenCalled();
  });

  it('removes its document listener each time it closes', () => {
    const { onClose } = renderModal();
    const openTrigger = trigger();

    for (let cycle = 0; cycle < 5; cycle += 1) {
      fireEvent.click(openTrigger);
      fireEvent.click(scrimOf(screen.getByRole('dialog')));
    }
    expect(onClose).toHaveBeenCalledTimes(5);

    // Nothing is listening while the dialog is closed.
    fireEvent.keyDown(document, { key: 'Escape' });
    expect(onClose).toHaveBeenCalledTimes(5);

    // The reopened dialog installs one listener, not one per past cycle.
    fireEvent.click(openTrigger);
    fireEvent.keyDown(screen.getByRole('dialog'), { key: 'Escape' });
    expect(onClose).toHaveBeenCalledTimes(6);
  });
});

/* ============================================================================
 * ConfirmDialog
 * ========================================================================== */

describe('ConfirmDialog', () => {
  it('reports a confirmation without cancelling', () => {
    const { onConfirm, onCancel } = renderConfirm();
    openFrom(trigger());

    fireEvent.click(screen.getByRole('button', { name: CONFIRM_LABEL }));

    expect(onConfirm).toHaveBeenCalledTimes(1);
    expect(onCancel).not.toHaveBeenCalled();
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
  });

  it('reports a cancellation without confirming', () => {
    const { onConfirm, onCancel } = renderConfirm();
    openFrom(trigger());

    fireEvent.click(screen.getByRole('button', { name: CANCEL_LABEL }));

    expect(onCancel).toHaveBeenCalledTimes(1);
    expect(onConfirm).not.toHaveBeenCalled();
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
  });

  it('dismisses on Escape through onCancel exactly once', () => {
    const { onConfirm, onCancel } = renderConfirm();
    const dialog = openFrom(trigger());

    fireEvent.keyDown(dialog, { key: 'Escape' });

    expect(onCancel).toHaveBeenCalledTimes(1);
    expect(onConfirm).not.toHaveBeenCalled();
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
  });

  it('ignores a scrim click so a destructive choice is never abandoned', () => {
    const { onConfirm, onCancel } = renderConfirm();
    const dialog = openFrom(trigger());

    fireEvent.click(scrimOf(dialog));

    expect(onCancel).not.toHaveBeenCalled();
    expect(onConfirm).not.toHaveBeenCalled();
    expect(screen.getByRole('dialog')).toBeInTheDocument();
  });

  it('describes the dialog with the consequence in its body', () => {
    renderConfirm();
    const dialog = openFrom(trigger());

    expect(dialog).toHaveAccessibleDescription(CONFIRM_BODY);
    expect(within(dialog).getByText(CONFIRM_BODY)).toBeInTheDocument();
  });

  it('gives the confirm action the danger tone by default', () => {
    renderConfirm();
    const dialog = openFrom(trigger());
    const confirm = buttonAt(dialog, 1);

    expect(confirm.style.backgroundColor).toBe(rgbOf(colors.critical));
    expect(confirm.style.color).toBe(rgbOf(colors.text));
  });

  it('gives the confirm action the primary tone when the caller asks for it', () => {
    renderConfirm({ variant: 'primary' });
    const dialog = openFrom(trigger());
    const confirm = buttonAt(dialog, 1);

    expect(confirm.style.backgroundColor).toBe(rgbOf(colors.primary));
    expect(confirm.style.color).toBe(rgbOf(colors.text));
  });

  it('puts the safe choice first in the tab order and focuses it on open', async () => {
    renderConfirm();
    const dialog = openFrom(trigger());

    expect(within(dialog).getAllByRole('button')).toHaveLength(2);
    expect(buttonAt(dialog, 0)).toHaveAccessibleName(CANCEL_LABEL);
    expect(buttonAt(dialog, 1)).toHaveAccessibleName(CONFIRM_LABEL);
    await waitFor(() => {
      expect(buttonAt(dialog, 0)).toHaveFocus();
    });
  });

  it('wraps Tab from the confirm action back to the cancel action', () => {
    renderConfirm();
    const dialog = openFrom(trigger());
    const cancel = buttonAt(dialog, 0);
    const confirm = buttonAt(dialog, 1);
    confirm.focus();
    expect(confirm).toHaveFocus();

    fireEvent.keyDown(confirm, { key: 'Tab' });

    expect(cancel).toHaveFocus();
  });

  it('disables both actions, ignores Escape and keeps focus trapped while pending', async () => {
    const { onConfirm, onCancel } = renderConfirm({ pending: true });
    const dialog = openFrom(trigger());
    const cancel = buttonAt(dialog, 0);
    const confirm = buttonAt(dialog, 1);

    expect(confirm).toBeDisabled();
    expect(cancel).toBeDisabled();

    // Both controls leave the tab order, so focus falls to the container and a
    // Tab press has nowhere else to go.
    await waitFor(() => {
      expect(dialog).toHaveFocus();
    });
    fireEvent.keyDown(dialog, { key: 'Tab' });
    expect(dialog).toHaveFocus();

    // The same two clicks report a confirmation and a cancellation while the
    // dialog is idle; here the disabled attribute is what stops them, and
    // ConfirmDialog's `pending` guard is what swallows Escape.
    fireEvent.click(confirm);
    fireEvent.click(cancel);
    fireEvent.keyDown(dialog, { key: 'Escape' });

    expect(onConfirm).not.toHaveBeenCalled();
    expect(onCancel).not.toHaveBeenCalled();
    expect(screen.getByRole('dialog')).toBeInTheDocument();
  });
});
