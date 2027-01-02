/**
 * Toast — transient feedback for what an action just did (plan 0.6.2, 0.7.5).
 *
 * Plan 0.6.2 maps `Toast` to this file with the props `tone`, `message` and
 * `onDismiss` for "Action results, stream disconnects"; plan 0.7.5 makes an
 * action's outcome visible and plan 0.14.1 leaves no failure silent. The screen
 * that ran the action owns its outcome and renders its own `Toast`, clearing it
 * when `onDismiss` fires: there is deliberately no provider, no `useToast()`
 * hook and no module-level queue (plan 0.9.2), because a shared queue is state
 * across screens that no test can keep order-independent.
 *
 * Four properties shape the code:
 *
 * - The surface is portalled into `document.body`, the same pattern `Modal`
 *   uses, so a fixed layer is never a descendant of a table cell or a form: it
 *   cannot unmount with the row that triggered it, and it paints above the rest
 *   of the page at the toast layer rather than inside a row's stacking context.
 *   React removes the portalled node from `document.body` when the component
 *   unmounts or its screen clears it.
 * - `role="status"` with `aria-live="polite"` on the message container, so the
 *   outcome is announced without taking focus. `role="alert"` belongs to
 *   `StateMessage`: a toast reports something that happened rather than
 *   blocking the operator.
 * - One effect owns the auto-dismiss timer and its cleanup clears it, so
 *   unmounting the toast or its screen can never dismiss a component that is
 *   gone. `onDismiss` is guarded to fire once, which keeps a click that races
 *   the timer from reporting the same dismissal twice.
 * - Both controls are `Button` primitives, so keyboard activation and the
 *   global `:focus-visible` ring of `styles/tokens.css` are the button's own
 *   and are never restated or suppressed here.
 *
 * Styling obeys the design-layer contract (plan 0.6.5): every colour, length,
 * radius, shadow and layering value comes from `theme.ts`, and the file defines
 * no entrance animation because the design layer has no keyframes (plan 0.6.3)
 * — the toast appears at once.
 */
import { useEffect, useRef } from 'react';
import type { CSSProperties, ReactElement, ReactNode } from 'react';
import { createPortal } from 'react-dom';

import { colors, fonts, fontSizes, lineHeight, radii, shadows, space, zIndex } from '../../theme';
import { Button } from './Button';

/**
 * The three outcomes a toast reports. `success` and `error` are action results;
 * `info` is a neutral notice such as a stream that reconnected.
 */
export type ToastTone = 'success' | 'error' | 'info';

/** An optional follow-up control rendered beside the message. */
export interface ToastAction {
  /** Visible label and accessible name of the action's button. */
  label: string;
  /** Runs on activation. Whether the toast then dismisses is the caller's choice. */
  onClick: () => void;
}

/** Props of {@link Toast}. */
export interface ToastProps {
  /** Outcome the message reports; resolves to the accent block's colour. */
  tone: ToastTone;
  /** The message itself: text in practice, any node in principle. */
  message: ReactNode;
  /** Called once when the toast dismisses, by its timer or by the Dismiss button. */
  onDismiss: () => void;
  /**
   * Milliseconds before the toast dismisses itself; defaults to 5000. `0` or a
   * negative value schedules no timer at all, which is how a toast carrying an
   * `action` stays on screen until the operator acts.
   */
  autoDismissMs?: number;
  /** Optional follow-up control; activating it does not call `onDismiss`. */
  action?: ToastAction;
}

/** The auto-dismiss interval a toast uses when its caller names none. */
const DEFAULT_AUTO_DISMISS_MS = 5000;

/**
 * The accent each tone puts on its leading block. `colors.critical` is reserved
 * for `error` so that red keeps meaning "something is wrong" (plan 0.7.5).
 */
const TONE_ACCENTS: Record<ToastTone, string> = {
  success: colors.success,
  error: colors.critical,
  info: colors.primary,
};

/*
 * DESIGN_SYSTEM_GAP: theme.ts exports one surface tone, so the toast paints
 * `colors.surface` and the ghost dismiss button's hover fill is that same
 * `colors.surface` — the label and the global focus ring are what carry it; a
 * raised-control tone in the token file would be what separates them. The
 * secondary action rests on the `colors.control` well with a `borderWidth` edge
 * of its own, so it reads as a control on this surface.
 */
const styles = {
  surface: {
    position: 'fixed',
    // Bottom-inline-end: clear of the shell header and the sidebar.
    insetBlockEnd: space[5],
    insetInlineEnd: space[5],
    // The layering contract's top layer (--fv-z-toast).
    zIndex: zIndex.toast,
    display: 'flex',
    alignItems: 'center',
    gap: space[3],
    paddingBlock: space[3],
    paddingInline: space[4],
    // Mirrors the corner inset on the opposite side, so a long message wraps
    // instead of running past the edge of the viewport.
    maxWidth: `calc(100% - 2 * ${space[5]})`,
    backgroundColor: colors.surface,
    color: colors.text,
    borderRadius: radii.md,
    boxShadow: shadows[2],
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
  },
  accent: {
    flex: 'none',
    // Spans the message's height, so a wrapped message carries a full marker.
    alignSelf: 'stretch',
    inlineSize: space[1],
    borderRadius: radii.sm,
    // The block's corners round as far as a 4px box allows, the same way
    // Button's busy marker shapes a circle.
  },
  message: {
    flex: '1 1 auto',
    // Lets the message wrap inside the flex row instead of forcing it wider.
    minWidth: 0,
    overflowWrap: 'break-word',
    color: colors.text,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
  },
} as const satisfies Record<string, CSSProperties>;

/** The accent block's style for a tone: the shared shape plus the tone's colour. */
function accentStyle(tone: ToastTone): CSSProperties {
  return { ...styles.accent, backgroundColor: TONE_ACCENTS[tone] };
}

/**
 * A transient toast: an accent block, a message in a polite live region, an
 * optional action button and the dismiss button, anchored to the bottom-end
 * corner of the viewport. The surface is portalled into `document.body`, so it
 * sits at the toast layer whatever DOM position its caller renders it from.
 */
export function Toast({
  tone,
  message,
  onDismiss,
  autoDismissMs = DEFAULT_AUTO_DISMISS_MS,
  action,
}: ToastProps): ReactElement {
  // The callback lives in a ref so a parent that re-renders with a fresh inline
  // `onDismiss` does not restart the timer, while the timer still calls the
  // callback the parent handed in last.
  const onDismissRef = useRef(onDismiss);
  const timeoutRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const dismissedRef = useRef(false);
  // What the running timer was scheduled for, so one that fires after the
  // content changed cannot dismiss the toast now on screen.
  const scheduledForRef = useRef<{ message: ReactNode; tone: ToastTone } | null>(null);

  useEffect(() => {
    onDismissRef.current = onDismiss;
  }, [onDismiss]);

  useEffect(() => {
    // A new message or tone is a new life: the full interval starts again and
    // any dismissal already reported belonged to the previous content.
    dismissedRef.current = false;

    if (autoDismissMs <= 0) {
      scheduledForRef.current = null;
      return undefined;
    }

    const scheduledFor = { message, tone };
    scheduledForRef.current = scheduledFor;

    const id = setTimeout(() => {
      timeoutRef.current = null;
      if (scheduledForRef.current !== scheduledFor || dismissedRef.current) {
        return;
      }
      dismissedRef.current = true;
      onDismissRef.current();
    }, autoDismissMs);
    timeoutRef.current = id;

    return () => {
      clearTimeout(id);
      if (timeoutRef.current === id) {
        timeoutRef.current = null;
      }
      if (scheduledForRef.current === scheduledFor) {
        scheduledForRef.current = null;
      }
    };
  }, [autoDismissMs, message, tone]);

  /**
   * Dismisses once. Clearing the timer before calling is what makes a click
   * that races the timer report the dismissal a single time, and the guard
   * covers the tick where the timer has already fired and cleared itself.
   */
  const dismiss = (): void => {
    if (timeoutRef.current !== null) {
      clearTimeout(timeoutRef.current);
      timeoutRef.current = null;
    }
    if (dismissedRef.current) {
      return;
    }
    dismissedRef.current = true;
    onDismissRef.current();
  };

  /*
   * A11Y: the tone is carried by the accent block's colour, which is a
   * supplementary cue only — the message text states the outcome, so colour is
   * never the sole indicator (plan 0.6.5). The three accents measure 2.9:1
   * (success), 2.3:1 (critical) and 2.8:1 (primary) against `colors.surface`,
   * under the 3:1 UI-component guidance; the pairs are the design layer's own
   * (plan 0.6.3) and are rendered as specified for designer review.
   */
  return createPortal(
    <div style={styles.surface}>
      <span aria-hidden="true" style={accentStyle(tone)} />
      <div role="status" aria-live="polite" style={styles.message}>
        {message}
      </div>
      {action !== undefined ? (
        <Button variant="secondary" size="sm" onClick={action.onClick}>
          {action.label}
        </Button>
      ) : null}
      <Button variant="ghost" size="sm" onClick={dismiss}>
        Dismiss
      </Button>
    </div>,
    document.body,
  );
}

/**
 * Default export alongside the named one, as `Button` and `Card` carry: the
 * folder's primitives are named exports, and a default import resolves to the
 * same component.
 */
export default Toast;
