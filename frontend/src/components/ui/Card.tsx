/**
 * Panel container used by every dashboard screen (plan 0.6.2, plan 0.7.5).
 *
 * A `Card` is a landmark and a layout surface, never a control: it carries no
 * click handler, no focusable state of its own, and no `overflow: hidden`, so
 * the global `:focus-visible` ring of a button or link inside it never gets
 * clipped.
 *
 * Styling contract (plan 0.6.5): every value below comes from `theme.ts`. The
 * design layer's border-width token is spent on form controls (`controlStyle`
 * in `Field`), so the panel is defined by `colors.surface` over the page's
 * `colors.bg` plus a `shadows` elevation rather than by a hairline border; the
 * header and footer rows are separated from the body by spacing alone.
 */
import { isValidElement, useId } from 'react';
import type { CSSProperties, ReactElement, ReactNode } from 'react';

import { colors, fonts, fontSizes, lineHeight, radii, shadows, space } from '../../theme';

/** A caller-supplied heading element this component renders instead of its own `<h2>`. */
const HEADING_TAG = /^h[1-6]$/;

/**
 * Props of {@link Card}: an optional heading, an actions slot, a footer and the
 * panel content.
 */
export interface CardProps {
  /**
   * Heading content. Rendered as an `<h2>` so every panel is reachable by
   * heading navigation, unless the caller passes a heading element (`<h2>`,
   * `<h3>`, ...) of its own, which is rendered untouched at its own level.
   */
  title?: ReactNode;
  /** Trailing header slot: buttons, a time range picker, links. Rendered as given. */
  actions?: ReactNode;
  /** Footer row, set in muted small text. The footer row is omitted when absent. */
  footer?: ReactNode;
  /** Panel content. */
  children: ReactNode;
}

const styles = {
  root: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[4],
    padding: space[5],
    backgroundColor: colors.surface,
    color: colors.text,
    borderRadius: radii.md,
    boxShadow: shadows[1],
    fontFamily: fonts.body,
    fontSize: fontSizes.md,
    lineHeight: lineHeight.normal,
    // Lets the card shrink inside a grid or flex parent instead of forcing it wider.
    minWidth: 0,
  },
  header: {
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'center',
    justifyContent: 'space-between',
    gap: space[3],
    minWidth: 0,
  },
  title: {
    margin: 0,
    fontFamily: fonts.body,
    fontSize: fontSizes.md,
    lineHeight: lineHeight.tight,
    color: colors.text,
    minWidth: 0,
    overflowWrap: 'break-word',
  },
  actions: {
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'center',
    gap: space[2],
    // Pins the slot to the trailing edge even when there is no title beside it,
    // which pairs with `space-between` to sit title and actions at opposite ends.
    marginInlineStart: 'auto',
  },
  body: {
    flex: '1 1 auto',
    minWidth: 0,
  },
  footer: {
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'center',
    justifyContent: 'space-between',
    gap: space[3],
    minWidth: 0,
    color: colors.textMuted,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
  },
} as const satisfies Record<string, CSSProperties>;

/**
 * `false`, `null`, `''` and `undefined` are conditional-render results rather
 * than content: treating them as absent keeps an empty header or footer strip
 * from rendering.
 */
function isPresent(node: ReactNode): boolean {
  return node !== null && node !== undefined && node !== '' && typeof node !== 'boolean';
}

/** True when `title` is already a heading element the caller owns. */
function isHeadingElement(node: ReactNode): boolean {
  return isValidElement(node) && typeof node.type === 'string' && HEADING_TAG.test(node.type);
}

/**
 * Panel container: a `<section>` holding an optional header row (heading plus
 * an actions slot), the content body and an optional footer row. A header row
 * renders only when `title` or `actions` is supplied, and a footer row only
 * when `footer` is supplied.
 */
export function Card({ title, actions, footer, children }: CardProps): ReactElement {
  const titleId = useId();
  const hasTitle = isPresent(title);
  const hasActions = isPresent(actions);
  const hasFooter = isPresent(footer);
  const callerHeading = hasTitle && isHeadingElement(title);

  return (
    <section
      data-fv-card=""
      style={styles.root}
      aria-labelledby={hasTitle && !callerHeading ? titleId : undefined}
    >
      {hasTitle || hasActions ? (
        <header style={styles.header}>
          {hasTitle ? (
            callerHeading ? (
              title
            ) : (
              <h2 id={titleId} style={styles.title}>
                {title}
              </h2>
            )
          ) : null}
          {hasActions ? <div style={styles.actions}>{actions}</div> : null}
        </header>
      ) : null}
      <div style={styles.body}>{children}</div>
      {hasFooter ? <footer style={styles.footer}>{footer}</footer> : null}
    </section>
  );
}

export default Card;
