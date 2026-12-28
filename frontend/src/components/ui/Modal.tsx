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
 * - The dialog is `role="dialog"` with `aria-modal="true"`, named by its title
 *   heading through `aria-labelledby`, and described by an element inside it
 *   through `aria-describedby` where one is supplied.
 * - Opening remembers `document.activeElement` and moves focus to the first
 *   focusable descendant, or to the dialog container itself when the dialog
 *   holds none; closing restores focus to the opener if that element is still
 *   in the document.
 * - A capture-phase `keydown` listener on `document`, installed while the
 *   dialog is open, traps Tab and Shift-Tab inside the dialog and dismisses on
 *   Escape. Capture means this dialog sees Escape before a parent dialog's or
 *   the router's handler does, and the handler stops propagation so nothing
 *   else reacts to the same key press. The listener is removed with the
 *   effect's cleanup, so a closed or unmounted dialog leaves nothing behind.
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

/** Moves focus into the dialog: the first focusable descendant, else the container. */
function focusIntoDialog(dialog: HTMLElement): void {
  const first = getFocusableElements(dialog)[0];
  if (first !== undefined) {
    first.focus();
    return;
  }
  dialog.focus();
}

/* ============================================================================
 * Styles — theme.ts tokens only (plan 0.6.5)
 * ========================================================================== */

const styles = {
  /**
   * The overlay: a fixed, full-viewport flex box that centres the surface and
   * carries the dialog role. `padding` keeps a tall dialog off the viewport
   * edges; `colors.bg` itself lives on the scrim layer below rather than here
   * so the surface above it is not dimmed with it.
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
   * The dialog surface. `position: relative` is what places it above the
   * absolutely positioned scrim sibling; `maxInlineSize` is nine spacing steps
   * of `spacePx` arithmetic rather than a bare length, so the width stays tied
   * to the token scale. `overflowY` lets a long body scroll inside the dialog
   * instead of overflowing the viewport.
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
  const dialogRef = useRef<HTMLDivElement | null>(null);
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
    const dialog = dialogRef.current;
    if (dialog === null) {
      return undefined;
    }

    const active = document.activeElement;
    openerRef.current = isFocusTarget(active) ? active : null;
    focusIntoDialog(dialog);

    const handleKeyDown = (event: KeyboardEvent): void => {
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

      const focusables = getFocusableElements(dialog);
      const first = focusables[0];
      const last = focusables[focusables.length - 1];
      if (first === undefined || last === undefined) {
        // Nothing to tab to — every control is disabled while an action is
        // pending — so Tab is swallowed and focus stays on the container.
        event.preventDefault();
        dialog.focus();
        return;
      }

      const focused = document.activeElement;
      const insideDialog = focused !== null && focused !== dialog && dialog.contains(focused);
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
    <div
      ref={dialogRef}
      role="dialog"
      aria-modal="true"
      aria-labelledby={titleId}
      aria-describedby={describedBy}
      tabIndex={-1}
      style={styles.root}
      onClick={handleOverlayClick}
    >
      <div aria-hidden="true" style={styles.scrim} />
      <div ref={surfaceRef} style={styles.surface}>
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

export type ConfirmDialogVariant = 'danger' | 'primary';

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
