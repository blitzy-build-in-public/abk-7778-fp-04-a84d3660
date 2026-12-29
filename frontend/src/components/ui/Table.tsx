/**
 * Table — the dashboard's one <table> primitive (plan 0.6.2, 0.6.5, 0.7.5).
 *
 * Hosts, containers, alerts, deployments and the audit trail all draw through
 * this component, so real table semantics — a `<caption>`, a `<thead>` with
 * `scope="col"` headers and a `<tbody>` of cells — and the rule that a panel is
 * never blank are defined once here rather than on each screen.
 *
 * The contract its callers rely on:
 *
 * - A table with nothing to show says why. While `rows` is empty the body is
 *   one cell spanning every column that carries a `StateMessage`
 *   (`kind="loading"` while `loading` is true, `kind="empty"` otherwise), never
 *   an empty `<tbody>`. An `empty` string becomes the state message; any other
 *   `empty` node is rendered verbatim in that cell, so a screen can supply its
 *   own explanation (plan 0.7.5).
 *
 * - A table that already has rows never blanks on a refetch. While `loading` is
 *   true over a non-empty `rows`, the caller's rows stay rendered, in order,
 *   and the loading state is appended beneath them as one final row carrying a
 *   single cell spanning every column. A screen whose query keeps previous data
 *   therefore shows the data it has and the refresh in flight at once instead
 *   of choosing between the two (plan 0.7.5).
 *
 * - The column header row is drawn whenever the caller supplies columns, in
 *   the loading and empty states as well as the populated one: keeping it in
 *   place stops the panel jumping between states, and the state cell's
 *   `colSpan` then matches the columns actually drawn. The choice costs a
 *   header above an empty state and buys a stable layout and valid markup.
 *
 * - `rowKey` is React's `key` and nothing else, so reordering or refetching
 *   `rows` leaves each row's identity intact and its DOM node reused.
 *
 * - Supplying `onRowClick` makes a row operable by keyboard and pointer (plan
 *   0.6.5): the `<tr>` takes `tabIndex={0}` and `cursor: pointer`, and it
 *   activates on click, Enter and Space (Space calls `preventDefault` so the
 *   page does not scroll). The global `*:focus-visible` ring of
 *   `styles/tokens.css` is the focus indicator and is never restated or
 *   suppressed here. `role="button"` is deliberately not set on the row: that
 *   would erase the row semantics the columns depend on, so the visible cursor,
 *   the focus ring and the cell text carry the affordance. Without
 *   `onRowClick` a row takes no tab stop and no handler.
 *
 * - A click that starts inside an interactive descendant (a Link, a Button, a
 *   form field) does not also activate the row: the row's handler inspects the
 *   event target and returns when the target sits inside such a descendant, so
 *   callers never need to call `stopPropagation` themselves. A key pressed on a
 *   descendant likewise activates only the descendant, because the row's key
 *   handler fires only when the row itself is the event target.
 *
 * Styling contract (plan 0.6.5): every value below comes from `theme.ts`. The
 * design layer carries no border-width token for a table rule, so the header,
 * the body and one row to the next are separated by alternating
 * `colors.bg`/`colors.surface` fills and cell padding instead of hairlines, and
 * no `outline` is written anywhere. `align` and `width` belong to the caller
 * and are forwarded untouched; this file builds no length of its own.
 */
import type {
  CSSProperties,
  KeyboardEvent,
  MouseEvent,
  ReactElement,
  ReactNode,
} from 'react';

import { colors, fonts, fontSizes, lineHeight, space } from '../../theme';
import { StateMessage } from './StateMessage';

/** Horizontal alignment a column may ask for; defaults to `left` for header and cell alike. */
export type TableAlign = 'left' | 'center' | 'right';

/**
 * One column of {@link Table}. `key` is the column's stable identity and its
 * React key; `render` builds a cell's content from the row.
 */
export interface TableColumn<Row> {
  /** Stable column identifier, used as the React key of the header and body cells. */
  key: string;
  /** Header cell content, rendered inside a `scope="col"` `<th>`. */
  header: ReactNode;
  /** Cell content for one row, rendered inside a `<td>`. */
  render: (row: Row) => ReactNode;
  /** Alignment of the header and body cells. Defaults to `left`. */
  align?: TableAlign;
  /** Column width, forwarded verbatim to the cells' `style.width` as the caller wrote it. */
  width?: string;
}

/** Props of {@link Table}. */
export interface TableProps<Row> {
  /** Columns in display order. */
  columns: TableColumn<Row>[];
  /** Rows in display order; an empty array renders the empty state. */
  rows: Row[];
  /** Identifies a row for React's key. Used for the key and nothing else. */
  rowKey: (row: Row) => string;
  /** Empty-state message: a string becomes the `StateMessage` text, any other node is rendered as given. */
  empty?: ReactNode;
  /**
   * While true the table renders `StateMessage kind="loading"`: as the body's
   * only cell when `rows` is empty, or as a final spanning row appended beneath
   * the rows already on screen.
   */
  loading?: boolean;
  /** Makes each row a click and keyboard target (Enter/Space). Omitted: rows are inert. */
  onRowClick?: (row: Row) => void;
  /** Accessible name of the table, rendered as a `<caption>` inside the table itself. */
  caption?: string;
}

/**
 * The table is a full-width collapsed grid painted on `colors.bg`, so the
 * alternating `surface` rows and the state cell's `StateMessage` lift off it.
 */
const TABLE_STYLE: CSSProperties = {
  width: '100%',
  borderCollapse: 'collapse',
  backgroundColor: colors.bg,
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
};

/** Subtle caption: still read aloud as the table's name, visibly muted above it. */
const CAPTION_STYLE: CSSProperties = {
  captionSide: 'top',
  paddingBlock: space[2],
  paddingInline: space[3],
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.normal,
  textAlign: 'left',
};

/**
 * Header cells fill with `colors.bg` so the header band separates from the
 * first body row (which starts on `colors.surface`) without a rule.
 */
const HEADER_CELL_STYLE: CSSProperties = {
  paddingBlock: space[2],
  paddingInline: space[3],
  backgroundColor: colors.bg,
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  fontWeight: 600,
  lineHeight: lineHeight.tight,
  letterSpacing: '0.04em',
  textTransform: 'uppercase',
  whiteSpace: 'nowrap',
  verticalAlign: 'bottom',
};

/** Dense body cell: the smaller spacing steps, small text, wrapping long values. */
const BODY_CELL_STYLE: CSSProperties = {
  paddingBlock: space[2],
  paddingInline: space[3],
  color: colors.text,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  verticalAlign: 'middle',
  overflowWrap: 'break-word',
};

/** The single cell carrying `StateMessage`; it spans every column of the table. */
const STATE_CELL_STYLE: CSSProperties = {
  paddingBlock: space[3],
  paddingInline: space[3],
  backgroundColor: colors.bg,
};

/**
 * Hover would be an invented state here (no design variant defines one), so the
 * interactive affordance is the pointer cursor, the focus ring and the row's
 * own text.
 */
const INTERACTIVE_ROW_CURSOR = 'pointer';

/**
 * Elements inside a cell that own their own pointer and keyboard activation. A
 * click landing anywhere within one of them belongs to that widget, not to the
 * row's `onRowClick`.
 */
const INTERACTIVE_SELECTOR = [
  'a[href]',
  'button',
  'input',
  'select',
  'textarea',
  'summary',
  '[role="button"]',
  '[role="link"]',
  '[role="tab"]',
  '[role="menuitem"]',
  '[contenteditable="true"]',
].join(', ');

/**
 * `false`, `null`, `''` and `undefined` are conditional-render results rather
 * than content: treating them as absent lets the default empty message stand.
 */
function isPresent(node: ReactNode): boolean {
  return node !== null && node !== undefined && node !== '' && typeof node !== 'boolean';
}

/**
 * True when the event target sits inside an interactive descendant of `row`.
 * `closest` walks up through the cell to the row itself, so the row is excluded
 * explicitly — the row carries no widget role of its own.
 */
function isInteractiveDescendant(row: Element, target: EventTarget | null): boolean {
  if (!(target instanceof Element)) {
    return false;
  }
  const interactive = target.closest(INTERACTIVE_SELECTOR);
  return interactive !== null && interactive !== row && row.contains(interactive);
}

/**
 * Alignment of a column. `left` is the default because a `<th>` centers its
 * text natively while a `<td>` starts at the inline start: stating `left` on
 * both keeps the header over the cell it names.
 */
function alignOf<Row>(column: TableColumn<Row>): TableAlign {
  return column.align ?? 'left';
}

/** Per-column header geometry; `width` is the caller's string, forwarded as given. */
function headerCellStyle<Row>(column: TableColumn<Row>): CSSProperties {
  return { ...HEADER_CELL_STYLE, textAlign: alignOf(column), width: column.width };
}

/** Per-column body geometry, matching its header cell. */
function bodyCellStyle<Row>(column: TableColumn<Row>): CSSProperties {
  return { ...BODY_CELL_STYLE, textAlign: alignOf(column), width: column.width };
}

/**
 * Alternating row fill: index 0 is `surface`, so the first body row reads apart
 * from the `bg`-filled header directly above it, and each row differs from its
 * neighbours without a hairline (plan 0.6.5).
 */
function rowStyle(index: number, interactive: boolean): CSSProperties {
  return {
    backgroundColor: index % 2 === 1 ? colors.bg : colors.surface,
    cursor: interactive ? INTERACTIVE_ROW_CURSOR : undefined,
  };
}

/**
 * The body of the empty state: a string becomes the `StateMessage` sentence,
 * any other present node is drawn as the caller supplied it, and an absent
 * value falls back to the state default.
 */
function renderEmpty(empty: ReactNode): ReactElement {
  if (typeof empty === 'string') {
    return <StateMessage kind="empty" message={empty} />;
  }
  if (isPresent(empty)) {
    return <>{empty}</>;
  }
  return <StateMessage kind="empty" />;
}

/**
 * One body row holding the single spanning state cell: the shape both the
 * state-only body and the loading row appended beneath existing rows take.
 */
function renderStateRow(colSpan: number, content: ReactNode): ReactElement {
  return (
    <tr>
      <td colSpan={colSpan} style={STATE_CELL_STYLE}>
        {content}
      </td>
    </tr>
  );
}

/**
 * The dashboard's data table. Renders a header row whenever columns exist, one
 * spanning `StateMessage` cell when there are no rows to show, and — while a
 * refetch keeps the caller's rows on screen — those rows followed by one
 * spanning loading row.
 */
export function Table<Row>({
  columns,
  rows,
  rowKey,
  empty,
  loading = false,
  onRowClick,
  caption,
}: TableProps<Row>): ReactElement {
  const interactive = onRowClick !== undefined;
  const hasRows = rows.length > 0;
  // A row's `colSpan` must cover every rendered column; a degenerate call with
  // no columns still spans one cell so the state row stays valid markup.
  const stateColSpan = columns.length > 0 ? columns.length : 1;
  const hasCaption = caption !== undefined && caption !== '';

  const handleRowClick = (event: MouseEvent<HTMLTableRowElement>, row: Row): void => {
    if (onRowClick === undefined) {
      return;
    }
    // The click landed on a Link, Button or field inside the row: that widget
    // owns the activation, so the row stays quiet and callers need no
    // `stopPropagation` of their own.
    if (isInteractiveDescendant(event.currentTarget, event.target)) {
      return;
    }
    onRowClick(row);
  };

  const handleRowKeyDown = (event: KeyboardEvent<HTMLTableRowElement>, row: Row): void => {
    if (onRowClick === undefined) {
      return;
    }
    // Only the row's own keystrokes activate it; a widget inside a cell keeps
    // its native Enter and Space.
    if (event.target !== event.currentTarget) {
      return;
    }
    if (event.key === 'Enter') {
      onRowClick(row);
      return;
    }
    if (event.key === ' ' || event.key === 'Spacebar') {
      // Space would otherwise scroll the page, as it does on a native button.
      event.preventDefault();
      onRowClick(row);
    }
  };

  return (
    <table style={TABLE_STYLE} aria-busy={loading ? true : undefined}>
      {hasCaption ? <caption style={CAPTION_STYLE}>{caption}</caption> : null}
      {columns.length > 0 ? (
        <thead>
          <tr>
            {columns.map((column) => (
              <th key={column.key} scope="col" style={headerCellStyle(column)}>
                {column.header}
              </th>
            ))}
          </tr>
        </thead>
      ) : null}
      <tbody>
        {hasRows ? (
          rows.map((row, index) => (
            <tr
              key={rowKey(row)}
              tabIndex={interactive ? 0 : undefined}
              style={rowStyle(index, interactive)}
              onClick={
                interactive ? (event) => handleRowClick(event, row) : undefined
              }
              onKeyDown={
                interactive ? (event) => handleRowKeyDown(event, row) : undefined
              }
            >
              {columns.map((column) => (
                <td key={column.key} style={bodyCellStyle(column)}>
                  {column.render(row)}
                </td>
              ))}
            </tr>
          ))
        ) : (
          renderStateRow(
            stateColSpan,
            loading ? <StateMessage kind="loading" /> : renderEmpty(empty),
          )
        )}
        {hasRows && loading
          ? renderStateRow(stateColSpan, <StateMessage kind="loading" />)
          : null}
      </tbody>
    </table>
  );
}

/**
 * Default export alongside the named one: the folder's primitives are named
 * exports, and a default import resolves to the same component.
 */
export default Table;
