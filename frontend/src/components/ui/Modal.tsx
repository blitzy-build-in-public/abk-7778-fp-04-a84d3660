/**
 * Modal and ConfirmDialog — the dialog primitives of the dashboard (plan 0.6.2,
 * 0.6.5, 0.7.5).
 *
 * `Modal` portals its tree into `document.body`, so a dialog is never clipped
 * by a panel's overflow or stranded inside a stacking context below the sticky
 * header. `ConfirmDialog` is composed on top of `Modal` and is the one
 * confirmation shape the destructive host actions use — container stop and
 * restart, deploy and rollback (plan 0.6.2) — which is why it is exported from
 * this file and from nowhere else.
 *
 * Most of this file exists for the keyboard and focus contract plan 0.6.5
 * requires:
 *
 * - The dialog role sits on the dialog panel — the 576 px surface, not the
 *   full-viewport overlay that centres it: `role="dialog"` with
 *   `aria-modal="true"`, named by its title heading through `aria-labelledby`,
 *   and described by an element inside it through `aria-describedby` where one
 *   is supplied. The overlay carries no role of its own and the scrim stays
 *   `aria-hidden`.
 * - While a dialog is open, every other direct child of `document.body` that
 *   does not contain its overlay — the application root, and the overlay of a
 *   dialog stacked beneath it — is marked `inert` and `aria-hidden="true"`, so
 *   nothing behind the scrim can be focused, clicked or reached by a screen
 *   reader, and the body's inline `overflow` is locked to `hidden`, so the page
 *   behind the scrim cannot scroll. What each element carried is saved before
 *   it is changed and put back exactly when the dialog closes, which is what
 *   lets dialogs stack: an inner dialog inerts the outer dialog's overlay, and
 *   closing it hands the outer dialog its interactivity back while the page
 *   itself stays inert under the outer dialog.
 * - Opening remembers `document.activeElement` and moves focus to the first
 *   focusable descendant, or to the dialog panel itself when the dialog holds
 *   none, with `preventScroll`. The panel is its own scroll container, so its
 *   `scrollTop` is reset right after focus lands: the dialog opens at its top
 *   with its title and the first field's label in view, instead of scrolled
 *   past them. Closing restores focus to the opener if that element is still
 *   in the document.
 * - A capture-phase `keydown` listener on `document`, installed while the
 *   dialog is open, traps Tab and Shift-Tab inside the dialog and dismisses on
 *   Escape. Capture means this dialog sees Escape before a parent dialog's or
 *   the router's handler does, and the handler stops propagation so nothing
 *   else reacts to the same key press. A dialog stacked beneath another one
 *   ignores both keys so the dialog on top owns them, and the listener is
 *   removed with the effect's cleanup, so a closed or unmounted dialog leaves
 *   nothing behind.
 * - The global `*:focus-visible` ring in `styles/tokens.css` is the focus
 *   indicator inside the dialog too: this file sets no `outline` at all.
 *
 * Styling obeys the design-layer contract (plan 0.6.5): every colour, length,
 * radius, shadow and font below is a `theme.ts` token, and no `border` is
 * drawn anywhere in the dialog. The scrim dims the page by painting
 * `colors.bg` at a unitless opacity on a layer of its own — the theme carries
 * no translucent colour token and a literal is forbidden — which keeps the
 * dialog surface above it fully opaque.
 */
import { useEffect, useId, useRef } from 'react';
import type { CSSProperties, MouseEvent as ReactMouseEvent, ReactElement, ReactNode } from 'react';
import { createPortal } from 'react-dom';

import { colors, fonts, fontSizes, lineHeight, radii, shadows, space, spacePx, zIndex } from '../../theme';
import { Button } from './Button';

/* ============================================================================
 * Focus helpers
 * ========================================================================== */

/**
 * Everything inside the dialog a browser would tab through. The list is
 * computed at event time because the body and the footer are caller-supplied,
 * so the set of controls changes between renders — and, while a `ConfirmDialog`
 * is pending, shrinks to none because both of its buttons become disabled.
 */
const FOCUSABLE_SELECTOR =
  'a[href], button:not([disabled]), input:not([disabled]), select:not([disabled]), textarea:not([disabled]), [tabindex]:not([tabindex="-1"])';

/** An element that owns `focus()` on both the HTML and SVG sides of the DOM. */
type FocusTarget = HTMLElement | SVGElement;

function getFocusableElements(container: HTMLElement): FocusTarget[] {
  return Array.from(container.querySelectorAll<FocusTarget>(FOCUSABLE_SELECTOR));
}

function isFocusTarget(value: Element | null): value is FocusTarget {
  return value instanceof HTMLElement || value instanceof SVGElement;
}

/**
 * Moves focus into the dialog: the first focusable descendant, else the panel
 * itself. Focus is asked for with `preventScroll` because the panel is its own
 * scroll container — the browser would otherwise scroll the panel far enough to
 * bring the focused control to its top, carrying the dialog's title and the
 * control's own label out of view — and the panel's scroll offset is then reset
 * so the dialog always opens at its top.
 */
function focusIntoDialog(dialog: HTMLElement): void {
  const first = getFocusableElements(dialog)[0];
  (first ?? dialog).focus({ preventScroll: true });
  dialog.scrollTop = 0;
}

/* ============================================================================
 * Background inertness and scroll lock
 * ========================================================================== */

/** What one direct child of `document.body` carried before the open dialog hid it. */
interface SavedBackgroundState {
  readonly ariaHidden: string | null;
  readonly inert: string | null;
}

/**
 * The open dialog overlays, oldest first. The last entry is the dialog the
 * operator is working in: its overlay is the one child of `document.body` left
 * reachable, while the application root and the overlay of every dialog stacked
 * beneath it are marked `inert` and `aria-hidden="true"`.
 */
const overlayStack: HTMLElement[] = [];

/** Prior attributes of every element the stack has hidden, restored verbatim on close. */
const savedBackground = new Map<Element, SavedBackgroundState>();

/** The body's inline `overflow` from before the first dialog locked scroll, `null` while unlocked. */
let savedBodyOverflow: string | null = null;

/**
 * Hides one body child from pointer, keyboard and assistive technology,
 * remembering the attribute values it carried so they can be put back verbatim.
 */
function hideInBackground(element: Element): void {
  if (!savedBackground.has(element)) {
    savedBackground.set(element, {
      ariaHidden: element.getAttribute('aria-hidden'),
      inert: element.getAttribute('inert'),
    });
  }
  element.setAttribute('aria-hidden', 'true');
  element.setAttribute('inert', '');
}

/** Puts one hidden body child back: removes an attribute that was absent, restores one that was there. */
function restoreBackground(element: Element): void {
  const saved = savedBackground.get(element);
  if (saved === undefined) {
    return;
  }
  savedBackground.delete(element);
  if (saved.ariaHidden === null) {
    element.removeAttribute('aria-hidden');
  } else {
    element.setAttribute('aria-hidden', saved.ariaHidden);
  }
  if (saved.inert === null) {
    element.removeAttribute('inert');
  } else {
    element.setAttribute('inert', saved.inert);
  }
}

/**
 * Brings `document.body` in line with the dialog stack. With a dialog open, the
 * topmost overlay is the only reachable child of the body and the body does not
 * scroll; with the stack empty, every attribute the stack changed is put back
 * and the inline overflow is restored. Reconciling against the whole stack —
 * rather than each dialog restoring what it found — is what makes an arbitrary
 * close order safe: two dialogs unmounting together leave nothing behind.
 */
function syncDialogBackground(): void {
  const top = overlayStack[overlayStack.length - 1] ?? null;
  const hidden = new Set<Element>();
  if (top !== null) {
    for (const child of Array.from(document.body.children)) {
      if (!child.contains(top)) {
        hidden.add(child);
      }
    }
  }
  for (const element of Array.from(savedBackground.keys())) {
    if (!hidden.has(element)) {
      restoreBackground(element);
    }
  }
  for (const element of hidden) {
    hideInBackground(element);
  }
  if (top === null) {
    if (savedBodyOverflow !== null) {
      document.body.style.overflow = savedBodyOverflow;
      savedBodyOverflow = null;
    }
    return;
  }
  if (savedBodyOverflow === null) {
    savedBodyOverflow = document.body.style.overflow;
  }
  document.body.style.overflow = 'hidden';
}

/** Registers a dialog overlay as the top of the stack and updates the document to match. */
function openOverlay(overlay: HTMLElement): void {
  if (!overlayStack.includes(overlay)) {
    overlayStack.push(overlay);
  }
  syncDialogBackground();
}

/** Removes a dialog overlay from the stack and updates the document to match. */
function closeOverlay(overlay: HTMLElement): void {
  const index = overlayStack.lastIndexOf(overlay);
  if (index !== -1) {
    overlayStack.splice(index, 1);
  }
  syncDialogBackground();
}

/** True while `overlay` is the dialog the operator is working in — the top of the stack. */
function isTopOverlay(overlay: HTMLElement): boolean {
  return overlayStack[overlayStack.length - 1] === overlay;
}

/* ============================================================================
 * Styles — theme.ts tokens only (plan 0.6.5)
 * ========================================================================== */

const styles = {
  /**
   * The overlay: a fixed, full-viewport flex box that centres the surface.
   * `padding` keeps a tall dialog off the viewport edges; `colors.bg` itself
   * lives on the scrim layer below rather than here so the surface above it is
   * not dimmed with it. It carries no role of its own: the dialog role sits on
   * the panel below, so assistive technology announces the dialog rather than
   * the full viewport.
   */
  root: {
    position: 'fixed',
    inset: 0,
    zIndex: zIndex.dialog,
    display: 'flex',
    alignItems: 'center',
    justifyContent: 'center',
    padding: space[5],
  },
  /**
   * The dimming layer. Its opacity is a unitless scalar: plan 0.6.5 permits the
   * scalar itself because it is neither a colour, a length, a radius nor a
   * shadow, and it is the only way to dim a page from the token set. It is a
   * sibling behind the surface rather than an ancestor of it, so the dialog's
   * own text stays at full strength.
   */
  scrim: {
    position: 'absolute',
    inset: 0,
    backgroundColor: colors.bg,
    opacity: 0.75,
  },
  /**
   * The dialog panel — the element that carries `role="dialog"`. `position:
   * relative` is what places it above the absolutely positioned scrim sibling;
   * `maxInlineSize` is nine spacing steps of `spacePx` arithmetic rather than a
   * bare length, so the width stays tied to the token scale. `overflowY` lets a
   * long body scroll inside the dialog instead of overflowing the viewport,
   * which is also why the panel's scroll offset is reset on open.
   */
  surface: {
    position: 'relative',
    display: 'flex',
    flexDirection: 'column',
    gap: space[4],
    inlineSize: '100%',
    maxInlineSize: spacePx[8] * 9,
    maxBlockSize: '100%',
    overflowY: 'auto',
    padding: space[5],
    backgroundColor: colors.surface,
    color: colors.text,
    borderRadius: radii.lg,
    boxShadow: shadows[2],
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
    minWidth: 0,
  },
  title: {
    margin: 0,
    fontFamily: fonts.body,
    fontSize: fontSizes.lg,
    lineHeight: lineHeight.tight,
    color: colors.text,
    overflowWrap: 'break-word',
  },
  body: {
    minWidth: 0,
    margin: 0,
    color: colors.text,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
    overflowWrap: 'break-word',
  },
  /**
   * Actions are trailing-aligned. The order the caller passes them in is the
   * tab order, so `ConfirmDialog` puts the safe choice first.
   */
  footer: {
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'center',
    justifyContent: 'flex-end',
    gap: space[2],
    minWidth: 0,
  },
} as const satisfies Record<string, CSSProperties>;

/** A `<p>` starts from the body style with the browser's paragraph margin reset. */
const confirmBodyStyle: CSSProperties = { ...styles.body, margin: 0 };

/**
 * `false`, `null`, `''` and `undefined` are conditional-render results rather
 * than content: treating them as absent keeps an empty footer row from
 * rendering and holding a gap open below the body.
 */
function isPresent(node: ReactNode): boolean {
  return node !== null && node !== undefined && node !== '' && typeof node !== 'boolean';
}

/* ============================================================================
 * Modal
 * ========================================================================== */

/**
 * Props of {@link Modal}: the dialog's open state, title, body, dismissal
 * callback and optional footer and description.
 */
export interface ModalProps {
  /** Whether the dialog is in the document. While false the component renders nothing at all. */
  open: boolean;
  /** Title, rendered as the heading that gives the dialog its accessible name. */
  title: string;
  /** Dialog content. */
  children: ReactNode;
  /** Dismissal: called by Escape and — unless `dismissOnScrimClick` is false — by a click on the scrim. */
  onClose: () => void;
  /** Trailing action row; the row is omitted when absent. */
  footer?: ReactNode;
  /**
   * Id of the element inside `children` that describes the dialog, wired to
   * `aria-describedby`. `ConfirmDialog` passes its body id so the consequence
   * is announced together with the dialog's name.
   */
  describedBy?: string;
  /**
   * Whether a click on the scrim calls `onClose`. Defaults to `true`.
   * `ConfirmDialog` turns it off: a destructive confirmation is dismissed only
   * by an explicit choice or Escape.
   */
  dismissOnScrimClick?: boolean;
}

/**
 * Modal dialog: a portalled, modal surface with a title heading, a content
 * body and an optional footer action row. Renders nothing while `open` is
 * false, so a closed dialog leaves no hidden DOM and no focus trap behind.
 */
export function Modal({
  open,
  title,
  children,
  onClose,
  footer,
  describedBy,
  dismissOnScrimClick = true,
}: ModalProps): ReactElement | null {
  const titleId = useId();
  const overlayRef = useRef<HTMLDivElement | null>(null);
  const surfaceRef = useRef<HTMLDivElement | null>(null);
  const openerRef = useRef<FocusTarget | null>(null);

  // Callers pass inline closures, so the listener reads the current `onClose`
  // and `dismissOnScrimClick` through a ref instead of re-subscribing — and
  // re-capturing the opener — on every render. Declared before the effect
  // below so the ref is current by the time that effect installs.
  const latestRef = useRef<{ onClose: () => void; dismissOnScrimClick: boolean }>({
    onClose,
    dismissOnScrimClick,
  });
  useEffect(() => {
    latestRef.current = { onClose, dismissOnScrimClick };
  });

  useEffect(() => {
    if (!open) {
      return undefined;
    }
    const overlay = overlayRef.current;
    const surface = surfaceRef.current;
    if (overlay === null || surface === null) {
      return undefined;
    }

    const active = document.activeElement;
    openerRef.current = isFocusTarget(active) ? active : null;
    // The page is made inert before focus moves: an opener inside an inert
    // subtree cannot hold focus, so the dialog claims it straight afterwards.
    openOverlay(overlay);
    focusIntoDialog(surface);

    const handleKeyDown = (event: KeyboardEvent): void => {
      // A dialog stacked beneath another one owns neither Escape nor Tab: the
      // dialog on top handles the key, and a lower dialog that reacted too
      // would close itself or drag focus out of the dialog above it.
      if (!isTopOverlay(overlay)) {
        return;
      }
      if (event.key === 'Escape') {
        // Stopped in the capture phase so a parent dialog or a router key
        // handler never reacts to a dismissal this dialog owns.
        event.preventDefault();
        event.stopPropagation();
        latestRef.current.onClose();
        return;
      }
      if (event.key !== 'Tab') {
        return;
      }

      const focusables = getFocusableElements(surface);
      const first = focusables[0];
      const last = focusables[focusables.length - 1];
      if (first === undefined || last === undefined) {
        // Nothing to tab to — every control is disabled while an action is
        // pending — so Tab is swallowed and focus stays on the panel.
        event.preventDefault();
        surface.focus();
        return;
      }

      const focused = document.activeElement;
      const insideDialog = focused !== null && focused !== surface && surface.contains(focused);
      if (!insideDialog) {
        event.preventDefault();
        (event.shiftKey ? last : first).focus();
        return;
      }
      if (event.shiftKey) {
        if (focused === first) {
          event.preventDefault();
          last.focus();
        }
        return;
      }
      if (focused === last) {
        event.preventDefault();
        first.focus();
      }
    };

    document.addEventListener('keydown', handleKeyDown, true);

    return () => {
      document.removeEventListener('keydown', handleKeyDown, true);
      // The background is handed back before focus returns: an inert opener
      // cannot take focus, so the stack is updated first.
      closeOverlay(overlay);
      const opener = openerRef.current;
      openerRef.current = null;
      // The opener may have been removed from a screen that re-rendered while
      // the dialog was open; restoring focus to a detached node does nothing.
      if (opener !== null && opener.isConnected) {
        opener.focus();
      }
    };
  }, [open]);

  if (!open) {
    return null;
  }

  const handleOverlayClick = (event: ReactMouseEvent<HTMLDivElement>): void => {
    // Only a click that lands on the overlay or the scrim itself dismisses the
    // dialog; anything inside the surface bubbles through untouched.
    const surface = surfaceRef.current;
    const target = event.target;
    if (surface !== null && target instanceof Node && surface.contains(target)) {
      return;
    }
    if (!latestRef.current.dismissOnScrimClick) {
      return;
    }
    latestRef.current.onClose();
  };

  return createPortal(
    <div ref={overlayRef} style={styles.root} onClick={handleOverlayClick}>
      <div aria-hidden="true" style={styles.scrim} />
      <div
        ref={surfaceRef}
        role="dialog"
        aria-modal="true"
        aria-labelledby={titleId}
        aria-describedby={describedBy}
        tabIndex={-1}
        style={styles.surface}
      >
        <h2 id={titleId} style={styles.title}>
          {title}
        </h2>
        <div style={styles.body}>{children}</div>
        {isPresent(footer) ? <div style={styles.footer}>{footer}</div> : null}
      </div>
    </div>,
    document.body,
  );
}

/* ============================================================================
 * ConfirmDialog
 * ========================================================================== */

/**
 * The tone of a {@link ConfirmDialog}'s confirm action: `danger` for an
 * irreversible action, `primary` otherwise.
 */
export type ConfirmDialogVariant = 'danger' | 'primary';

/**
 * Props of {@link ConfirmDialog}: the question it asks, the two actions and the
 * pending state that keeps it open.
 */
export interface ConfirmDialogProps {
  open: boolean;
  title: string;
  /** What is about to happen, in words: a destructive dialog names its consequence here, never by colour alone. */
  body: ReactNode;
  confirmLabel: string;
  /** Defaults to `"Cancel"`. */
  cancelLabel?: string;
  /** Defaults to `'danger'`, the purpose this dialog exists for (plan 0.6.2). */
  variant?: ConfirmDialogVariant;
  /** While true both actions are disabled, focus stays inside and Escape is ignored. */
  pending?: boolean;
  onConfirm: () => void;
  onCancel: () => void;
}

/**
 * Confirmation dialog for actions that cannot be taken back — container stop
 * and restart, deploy, rollback. Composed on `Modal`, so the portal, focus
 * trap and focus restore are the same code the rest of the dashboard uses.
 *
 * The cancel action precedes the confirm action in the DOM, which puts the
 * safe choice first in the tab order. While `pending` the dialog is not
 * dismissible: both buttons are disabled and Escape is ignored, so an
 * in-flight action cannot be restarted or abandoned halfway.
 */
export function ConfirmDialog({
  open,
  title,
  body,
  confirmLabel,
  cancelLabel = 'Cancel',
  variant = 'danger',
  pending = false,
  onConfirm,
  onCancel,
}: ConfirmDialogProps): ReactElement {
  const bodyId = useId();

  // Escape reaches Modal as `onClose`; while the action is in flight it is
  // swallowed rather than cancelling a request the operator cannot take back.
  const handleDismiss = (): void => {
    if (!pending) {
      onCancel();
    }
  };

  return (
    <Modal
      open={open}
      title={title}
      onClose={handleDismiss}
      describedBy={bodyId}
      // A destructive confirmation is dismissed only by an explicit choice or
      // Escape: a stray click on the scrim must never be able to abandon it.
      dismissOnScrimClick={false}
      footer={
        <>
          <Button variant="secondary" onClick={onCancel} disabled={pending}>
            {cancelLabel}
          </Button>
          <Button
            variant={variant === 'danger' ? 'danger' : 'primary'}
            onClick={onConfirm}
            disabled={pending}
            loading={pending}
          >
            {confirmLabel}
          </Button>
        </>
      }
    >
      <p id={bodyId} style={confirmBodyStyle}>
        {body}
      </p>
    </Modal>
  );
}

/**
 * Default export alongside the named ones: `Button` and `Card` resolve the
 * same way, so a default import of this module is the `Modal` primitive.
 */
export default Modal;
