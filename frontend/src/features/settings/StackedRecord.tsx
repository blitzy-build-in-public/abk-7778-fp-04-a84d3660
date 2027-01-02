/**
 * The Settings tables' cell presenters for the narrower density tiers
 * (see `useTableDensity.ts`).
 *
 * Two shapes let a table stay inside its card at every width without hiding a
 * value:
 *
 * - `TruncatedText` bounds one long value to a share of the row: the wide and
 *   medium tiers keep a host name, an email address, a mono verb or an argument
 *   summary on one line and truncate it with an ellipsis, and carry the whole
 *   value in `title` so the operator can still read it. The upper bound is
 *   composed from the spacing scale rather than written as a pixel literal
 *   (plan 0.6.5), and because a `max-inline-size` clamps a box's min-content
 *   contribution it also caps the width the column can force on the table.
 * - `StackedRecord` is the narrow tier's one-column cell: a `<dl>` whose
 *   `<dt>` names each field in muted x-small text and whose `<dd>` holds the
 *   value, wrapping anywhere so a long path or digest cannot widen the table.
 *   The `<dl>` grouping keeps the label/value relationship in the accessibility
 *   tree as well as on screen.
 * - `StackedLines` is the small stack the wide and medium tiers use to fold a
 *   lower-priority value beneath the primary one in the same cell (an email
 *   under a host name, a duration under a result badge).
 *
 * Every value comes from `theme.ts`; this file writes no colour, spacing,
 * radius, shadow or font literal of its own (plan 0.6.5).
 */
import type { CSSProperties, ReactElement, ReactNode } from 'react';

import { colors, fonts, fontSizes, lineHeight, space } from '../../theme';

/* ============================================================================
 * Stacked record — the narrow tier's cell
 * ========================================================================== */

/** One labelled value of a {@link StackedRecord}. */
export interface StackedField {
  /**
   * The field's name, in the wide table's own vocabulary so the record reads
   * as the same row. Unique within one record: it is also the group's React key.
   */
  label: string;
  /** The value: plain text, or the same badge, time, code or controls the wide row shows. */
  value: ReactNode;
}

/** Props of {@link StackedRecord}. */
export interface StackedRecordProps {
  /** The row's fields, in the order the wide table shows them. */
  fields: readonly StackedField[];
}

/** The description list: one column, one group per field, no indent. */
const RECORD_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[2],
  margin: 0,
  minWidth: 0,
};

/** One field's group: the term above its value. */
const PAIR_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[1],
  minWidth: 0,
};

/** The field name: muted x-small text, so the value reads as the content. */
const LABEL_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.tight,
  minWidth: 0,
};

/**
 * The field value: body text that may break anywhere, because a path, a
 * digest or an email has no space to break at and the cell is only as wide as
 * a phone allows.
 */
const VALUE_STYLE: CSSProperties = {
  margin: 0,
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  overflowWrap: 'anywhere',
  minWidth: 0,
};

/**
 * A row presented as labelled fields: the narrow tier's cell inside the
 * table's single column. Every field the wide row shows appears here in the
 * same order, with the row's own controls as the last field.
 */
export function StackedRecord({ fields }: StackedRecordProps): ReactElement {
  return (
    <dl style={RECORD_STYLE}>
      {fields.map((field) => (
        <div key={field.label} style={PAIR_STYLE}>
          <dt style={LABEL_STYLE}>{field.label}</dt>
          <dd style={VALUE_STYLE}>{field.value}</dd>
        </div>
      ))}
    </dl>
  );
}

/* ============================================================================
 * Stacked lines — the wide and medium tiers' two-line cell
 * ========================================================================== */

/** Props of {@link StackedLines}. */
export interface StackedLinesProps {
  /** The primary value first, then each lower-priority line beneath it. */
  children: ReactNode;
}

/** A column of lines inside one cell, each able to shrink below its content. */
const LINES_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[1],
  minWidth: 0,
};

/**
 * Folds several values into one cell, primary first. Used where the narrow
 * tiers drop a column: the dropped value moves under the one beside it instead
 * of leaving the screen.
 */
export function StackedLines({ children }: StackedLinesProps): ReactElement {
  return <div style={LINES_STYLE}>{children}</div>;
}

/* ============================================================================
 * Truncated text — a bounded one-line value
 * ========================================================================== */

/** Props of {@link TruncatedText}. */
export interface TruncatedTextProps {
  /** The whole value: rendered as the text and, unless `title` says more, as the tooltip. */
  text: string;
  /** Upper bound on the inline size, composed from the spacing scale (plan 0.6.5). */
  maxInlineSize: string;
  /** Tooltip when it must carry more than the text itself (e.g. a digest beside a summary). */
  title?: string;
  /** Colour or type overrides from `theme.ts` (monospace, muted, small, critical). */
  style?: CSSProperties;
}

/**
 * One line of text that never wraps, truncating with an ellipsis at
 * `maxInlineSize` and keeping the whole value in `title` so nothing is lost.
 * The block box's `max-inline-size` also bounds the min-content contribution
 * the cell passes to its column, which is what keeps the table inside its card.
 */
const TRUNCATED_TEXT_STYLE: CSSProperties = {
  display: 'block',
  overflow: 'hidden',
  textOverflow: 'ellipsis',
  whiteSpace: 'nowrap',
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  minWidth: 0,
};

/** A truncated value: the `title` carries the full text, or the caller's richer tooltip. */
export function TruncatedText({
  text,
  maxInlineSize,
  title,
  style,
}: TruncatedTextProps): ReactElement {
  return (
    <span title={title ?? text} style={{ ...TRUNCATED_TEXT_STYLE, maxInlineSize, ...style }}>
      {text}
    </span>
  );
}
