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
 * - A table with nothing to show says why. While `rows` is empty the table
 *   draws no `<tbody>` and a `StateMessage` block sits beneath the header row
 *   inside the scroll region (`kind="loading"` while `loading` is true,
 *   `kind="empty"` otherwise), never a blank panel. An `empty` string becomes
 *   the state message; any other `empty` node is rendered verbatim in that
 *   block, so a screen can supply its own explanation (plan 0.7.5).
 *
 * - A table that already has rows never blanks on a refetch. While `loading` is
 *   true over a non-empty `rows`, the caller's rows stay rendered, in order,
 *   and the loading state block is appended beneath the table inside the scroll
 *   region. A screen whose query keeps previous data therefore shows the data
 *   it has and the refresh in flight at once instead of choosing between the
 *   two (plan 0.7.5).
 *
 * - The column header row is drawn whenever the caller supplies columns, in
 *   the loading and empty states as well as the populated one: keeping it in
 *   place stops the panel jumping between states. The state message is a block
 *   child of the scroll region, not a cell of the table: a spanning cell is as
 *   wide as the table, so its centred text is clipped to a fragment at a narrow
 *   viewport, while a block is as wide as the visible region and wraps there.
 *   The block is sticky at `left: 0`, so it stays at the visible left edge
 *   while the table scrolls sideways.
 *
 * - `rowKey` is React's `key` and the key the hover state follows, so
 *   reordering or refetching `rows` leaves each row's identity intact, its DOM
 *   node reused and a hovered fill attached to the row it belongs to rather
 *   than to a position.
 *
 * - Supplying `onRowClick` makes a row operable by keyboard and pointer (plan
 *   0.6.5): the `<tr>` takes `tabIndex={0}` and `cursor: pointer`, it
 *   activates on click, Enter and Space (Space calls `preventDefault` so the
 *   page does not scroll), and while the pointer is over it the row paints a
 *   hover fill blended from `colors.border` and `colors.surface` in place of
 *   its alternating band, over the `transition` token's duration (plan 0.6.3).
 *   The global `*:focus-visible` ring of `styles/tokens.css` is the focus
 *   indicator and is never restated or suppressed here; as on the scroll region
 *   below, the row states only the `outlineOffset.inset` offset token, because a
 *   row spans the scroll box and that ring drawn outward loses its left and
 *   right sides to the box's clip.
 *   `role="button"` is deliberately not set on the row: that would erase the
 *   row semantics the columns depend on, so the visible cursor, the hovered
 *   fill, the focus ring and the cell text carry the affordance. Without
 *   `onRowClick` a row takes no tab stop, no handler and no hover state.
 *
 * - Supplying `selectedRowKey` makes the table selection-aware: the row whose
 *   `rowKey` equals it carries `aria-selected="true"` and a `color-mix()` fill
 *   of `colors.primary` over `colors.surface` that takes precedence over the
 *   hover fill, and every other row carries `aria-selected="false"`. Without
 *   the prop — the default — no `aria-selected` attribute is emitted and every
 *   row keeps the fill it had.
 *
 * - A click that starts inside an interactive descendant (a Link, a Button, a
 *   form field) does not also activate the row: the row's handler inspects the
 *   event target and returns when the target sits inside such a descendant, so
 *   callers never need to call `stopPropagation` themselves. A key pressed on a
 *   descendant likewise activates only the descendant, because the row's key
 *   handler fires only when the row itself is the event target.
 *
 * - The table owns its horizontal scroll region. A table wider than the space a
 *   screen gives it scrolls inside this primitive instead of by whichever
 *   ancestor happens to carry `overflow-x: auto`: the `<table>` sits in a
 *   `<div role="region" tabIndex={0}>` with `overflow-x: auto` and
 *   `min-width: 0` (plan 0.6.5), so a keyboard-only user tabs to the scroller
 *   and scrolls it with the arrow keys. Because the region is the innermost
 *   scroller, a screen adds no scroll wrapper of its own.
 *
 * - The caption is split by what each reader needs. The `<caption>` inside the
 *   table always names the table for assistive technology and is visually
 *   hidden (`.fv-visually-hidden`), because a caption box is as wide as the
 *   table: its wrapped lines run past a narrow viewport's visible edge and
 *   scroll out of view. For sighted readers the same words are drawn in a
 *   visible caption block above the table — a block child of the scroll region,
 *   so it is as wide as the visible scrollport and wraps there, sticky at
 *   `left: 0` so it stays at the visible left edge — and that block carries
 *   `aria-hidden` so the label is never read twice. The region itself is named
 *   from the caller's `caption` when one is supplied and generically otherwise,
 *   and `showCaption={false}` suppresses the visible block for a screen whose
 *   panel heading already names the table, leaving the accessible name intact.
 *
 * - The focus ring is the global `*:focus-visible` rule, as it is for the row,
 *   and no `outline` is written here; the region states only the
 *   `outlineOffset.inset` offset token, because that rule draws the ring
 *   outside the border box where a card's own scroll wrapper clips it away and
 *   the ring would compute but never paint.
 *
 * - A bounded table takes its vertical scroll and its header with it. When the
 *   caller supplies `maxHeight`, that same `role="region"` scroller is capped at
 *   the height and gains `overflow-y: auto`, and every header cell sticks to the
 *   top of the scroller on the `zIndex.sticky` layer of the plan's z-index
 *   contract (plan 0.6.3), so the rows pass beneath the column names instead of
 *   covering them. A long result set then scrolls inside the primitive rather
 *   than stretching the document and pushing every panel below it out of reach.
 *   Without `maxHeight` nothing here changes: no cap, no sticky header, the
 *   region scrolls horizontally only.
 *
 * Styling contract (plan 0.6.5): every value below comes from `theme.ts`. The
 * design layer carries no border-width token for a table rule, so the header,
 * the body and one row to the next are separated by alternating
 * `colors.bg`/`colors.surface` fills and cell padding instead of hairlines, and
 * no `outline` is written anywhere. The header band's tracking comes from
 * `tracking.wide`. A hovered interactive row swaps its band for a blend of
 * `colors.border` and `colors.surface` — a step lighter than both band fills,
 * so the row lifts rather than recesses — and transitions it over the
 * `transition` token's duration (plan 0.6.3). `align` and `width` belong to the
 * caller and are forwarded untouched; this file builds no length of its own.
 */
import { useState } from 'react';
import type {
  CSSProperties,
  KeyboardEvent,
  MouseEvent,
  ReactElement,
  ReactNode,
} from 'react';

import {
  borderWidth,
  colors,
  fonts,
  fontSizes,
  fontWeights,
  lineHeight,
  outlineOffset,
  space,
  tracking,
  transition,
  zIndex,
} from '../../theme';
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
  /**
   * Pins the column to the trailing edge of the horizontal scroll region
   * (`position: sticky; right: 0`), so a row's controls stay in reach while the
   * rest of the table scrolls sideways behind it. Both the header and the body
   * cells paint an opaque fill — the header band for the `<th>`, the row's own
   * band, selection or hover fill for the `<td>` — and a `colors.border` rule
   * marks the seam on their leading edge. An unpinned column renders exactly as
   * it does without this field.
   */
  pin?: 'end';
}

/** Props of {@link Table}. */
export interface TableProps<Row> {
  /** Columns in display order. */
  columns: TableColumn<Row>[];
  /** Rows in display order; an empty array renders the empty state. */
  rows: Row[];
  /** Identifies a row for React's key and for the hover state. */
  rowKey: (row: Row) => string;
  /** Empty-state message: a string becomes the `StateMessage` text, any other node is rendered as given. */
  empty?: ReactNode;
  /**
   * While true the table renders `StateMessage kind="loading"`: as the state
   * block beneath the header when `rows` is empty, or as a loading block
   * appended after the table while the rows already on screen stay.
   */
  loading?: boolean;
  /** Makes each row a click, hover and keyboard target (Enter/Space). Omitted: rows are inert. */
  onRowClick?: (row: Row) => void;
  /**
   * When provided, the table is selection-aware: the row whose `rowKey` equals
   * this value carries `aria-selected="true"` and the selection fill, every
   * other row carries `aria-selected="false"`, and `null` marks none selected.
   * When undefined (the default) no `aria-selected` attribute is emitted
   * anywhere and every existing table behaves exactly as before.
   */
  selectedRowKey?: string | null;
  /**
   * Accessible name of the table, always rendered as a visually hidden
   * `<caption>` inside the table itself and used to name the scroll region.
   */
  caption?: string;
  /**
   * Whether the caption is also drawn visibly above the table inside the scroll
   * region. The accessible name is rendered either way; the visible block is
   * `aria-hidden` so assistive technology never reads the label twice. Pass
   * `false` for a screen whose panel heading already names the table.
   */
  showCaption?: boolean;
  /**
   * Caps the height of the table's scroll region as a CSS length; the region
   * keeps its horizontal scroll and gains `max-height` and `overflow-y: auto`,
   * and the header cells stick to its top edge. Omitted: the table grows to its
   * content and scrolls horizontally only.
   */
  maxHeight?: string;
}

/**
 * Inset for the global `*:focus-visible` ring: `outlineOffset.inset`, the
 * `--fv-outline-offset-inset` token that is the inset twin of the 2px
 * `--fv-outline-offset` the global rule draws its ring at. Both focusable
 * things this primitive owns span the scroll box, and a ring drawn outward from
 * them is partly or wholly clipped away: a row loses its left and right sides
 * to the box's clip, and the region loses the whole ring under a card that
 * still wraps its table in `overflow-x: auto`. Drawing that same ring just
 * inside the box keeps it on screen without restating its colour or width —
 * `outline` itself is never written here.
 */
const FOCUS_RING_INSET_OFFSET = outlineOffset.inset;

/**
 * The table's own horizontal scroll region: a table wider than the space its
 * screen gives it scrolls here instead of pushing the screen sideways, and
 * `minWidth: 0` lets the box shrink below the table's content width as a flex
 * child. `auto` and `0` are exempt keywords, not design values (plan 0.6.5).
 */
const SCROLL_REGION_STYLE: CSSProperties = {
  minWidth: 0,
  overflowX: 'auto',
  // A platform with classic scrollbars paints a themed bar for this region as
  // soon as the table overflows it, in the design layer's border and background
  // tokens. A platform with zero-width overlay scrollbars — the headless Chrome
  // this dashboard is verified in — paints nothing and reserves nothing, so a
  // scrollbar can never be what keeps a row's controls in reach: the Containers
  // screen pins its ACTIONS column to the region's trailing edge instead.
  scrollbarColor: `${colors.border} ${colors.bg}`,
  scrollbarWidth: 'auto',
  outlineOffset: FOCUS_RING_INSET_OFFSET,
};

/**
 * The scroll region once it is bounded vertically by `maxHeight`: the same box,
 * plus the vertical cap and its scrollbar. The header cells painted over rows
 * that scroll under them sit on the `sticky` layer of the plan's z-index
 * contract (plan 0.6.3), so a body cell can never paint over the header band.
 */
function scrollRegionStyle(maxHeight: string | undefined): CSSProperties {
  if (maxHeight === undefined) {
    return SCROLL_REGION_STYLE;
  }
  return { ...SCROLL_REGION_STYLE, maxHeight, overflowY: 'auto' };
}

/** A header cell of a bounded table: pinned to the top of its scroll region. */
const STICKY_HEADER_CELL_STYLE: CSSProperties = {
  position: 'sticky',
  top: 0,
  zIndex: zIndex.sticky,
};

/**
 * The geometry a `pin: 'end'` column adds to its header cell and its body
 * cells: `right: 0` holds them against the trailing edge of
 * {@link SCROLL_REGION_STYLE}, `zIndex.sticky` lifts them over the data cells
 * that scroll behind them, and the leading rule in `colors.border` is the seam
 * where those cells pass under. A pinned cell has to be opaque to cover what
 * moves beneath it, so the header keeps its own `colors.bg` band and a body
 * cell takes the fill {@link rowFill} gives its row.
 */
const PINNED_CELL_STYLE: CSSProperties = {
  position: 'sticky',
  right: 0,
  zIndex: zIndex.sticky,
  borderLeftWidth: borderWidth,
  borderLeftStyle: 'solid',
  borderLeftColor: colors.border,
};

/**
 * The table is a full-width collapsed grid painted on `colors.bg`, so the
 * alternating `surface` rows, the caption block and the state block's
 * `StateMessage` lift off it.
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

/**
 * The visible caption block, a block child of the scroll region so its width is
 * the visible scrollport rather than the table's full width and the words wrap
 * where the reader can see them. `position: sticky` with `left: 0` keeps it at
 * the visible left edge while the table scrolls sideways; the words are
 * `aria-hidden` because the table's `<caption>` already names the table.
 */
const CAPTION_STYLE: CSSProperties = {
  position: 'sticky',
  left: 0,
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
  fontWeight: fontWeights.semibold,
  lineHeight: lineHeight.tight,
  letterSpacing: tracking.wide,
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

/**
 * The empty and loading state block, a block child of the scroll region after
 * the table: a spanning `<td>` is as wide as the table, so its centred message
 * is clipped to a middle fragment at a narrow viewport, while a block is as
 * wide as the visible region and wraps there. `position: sticky` with `left: 0`
 * keeps the message at the visible left edge while the table scrolls sideways,
 * and `colors.bg` matches the table's own fill so the block reads as part of
 * the panel.
 */
const STATE_BLOCK_STYLE: CSSProperties = {
  position: 'sticky',
  left: 0,
  paddingBlock: space[3],
  paddingInline: space[3],
  backgroundColor: colors.bg,
};

/**
 * Hover of an interactive row. Inline styles cannot express `:hover`, so the
 * pointer state lives in component state — the same technique `Button` and
 * `SidebarLink` use — and the hovered row takes a fill blended from two tokens
 * (plan 0.6.3): `colors.border` at `ROW_HOVER_BORDER_PERCENT` of the mix with
 * the rest drawn from `colors.surface`, which lands on about `#293548`.
 *
 * Blending is what makes the hover read as a highlight. The blend is a step
 * lighter than both band fills (`colors.bg` and `colors.surface`), so a hovered
 * row lifts off its neighbours instead of reading recessed — which is what the
 * control well the row used to take did, sitting below both bands. Text on the
 * blend clears the 4.5:1 floor item 6 of the design record in the headers of
 * `theme.ts` and `styles/tokens.css` sets: `colors.text` measures 10.05:1 and
 * `colors.textMuted` 4.83:1. A solid `colors.border` fill would drop muted text
 * to 4.04:1, and a solid `colors.neutral` fill to 2.96:1, so neither token may
 * stand in for the blend.
 *
 * `color-mix()` over tokens is the route `Button`, `Tabs` and `LogViewer`
 * already take, so no colour literal is written here. The fill transitions over
 * `transition`, the token plan 0.6.3 reserves for hover and state changes; the
 * pointer cursor and the focus ring remain the row's other affordances.
 */
const ROW_HOVER_BORDER_PERCENT = 50;
const INTERACTIVE_ROW_CURSOR = 'pointer';
const INTERACTIVE_ROW_HOVER_FILL = `color-mix(in srgb, ${colors.border} ${ROW_HOVER_BORDER_PERCENT}%, ${colors.surface})`;
const ROW_HOVER_TRANSITION = `background-color ${transition}`;

/**
 * Share of `--fv-color-primary` in a selected row's fill; the rest is
 * `surface`. This is the same blend `Tabs` derives its selected-tab fill from
 * (`SELECTED_FILL`) and `LogViewer` its search-hit fill (`HIGHLIGHT_FILL`),
 * which keeps `colors.text` on the fill at 9.7:1 — above the design layer's
 * 4.5:1 minimum — and writes no colour literal (plan 0.6.3, 0.6.5).
 */
const SELECTED_PRIMARY_PERCENT = 22;

/** The fill of the row whose `rowKey` matches `selectedRowKey`. */
const SELECTED_ROW_FILL = `color-mix(in srgb, ${colors.primary} ${SELECTED_PRIMARY_PERCENT}%, ${colors.surface})`;

/**
 * The fill of one body row: the selection fill on the row `selectedRowKey`
 * names, the hover fill on the interactive row under the pointer, and
 * otherwise the alternating band — index 0 is `surface` so the first row reads
 * apart from the `bg`-filled header above it (plan 0.6.5).
 *
 * The `<tr>` and a pinned cell inside it both ask this one function, so a
 * pinned cell always matches the band, the hover fill or the selection fill of
 * the row it belongs to.
 */
function rowFill(index: number, hovered: boolean, selected: boolean): string {
  if (selected) {
    return SELECTED_ROW_FILL;
  }
  if (hovered) {
    return INTERACTIVE_ROW_HOVER_FILL;
  }
  return index % 2 === 1 ? colors.bg : colors.surface;
}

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
 * Prefix of the scroll region's accessible name. The region wraps the table
 * and the caption and state blocks that belong to it, so the caption naming
 * that table follows the prefix and the region announces which table it
 * scrolls.
 */
const SCROLL_REGION_LABEL_PREFIX = 'Scrollable table: ';

/** Accessible name of the scroll region when the table carries no caption. */
const SCROLL_REGION_LABEL_FALLBACK = 'Scrollable table';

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
 * Accessible name of the scroll region around the table: the caller's
 * `caption` names the table the region scrolls, and a table carrying none
 * still names its region generically.
 */
function scrollRegionLabel(caption: string | undefined): string {
  return caption !== undefined && caption !== ''
    ? `${SCROLL_REGION_LABEL_PREFIX}${caption}`
    : SCROLL_REGION_LABEL_FALLBACK;
}

/**
 * Alignment of a column. `left` is the default because a `<th>` centers its
 * text natively while a `<td>` starts at the inline start: stating `left` on
 * both keeps the header over the cell it names.
 */
function alignOf<Row>(column: TableColumn<Row>): TableAlign {
  return column.align ?? 'left';
}

/**
 * Per-column header geometry; `width` is the caller's string, forwarded as
 * given. A bounded table adds the sticky placement and a `pin: 'end'` column
 * takes {@link PINNED_CELL_STYLE} on top of the opaque `colors.bg` band it
 * already carries, so the body cells scrolling under it never show through; a
 * header cell that is neither is exactly the object it always was.
 */
function headerCellStyle<Row>(
  column: TableColumn<Row>,
  bounded: boolean,
): CSSProperties {
  return {
    ...HEADER_CELL_STYLE,
    ...(bounded ? STICKY_HEADER_CELL_STYLE : {}),
    ...(column.pin === 'end' ? PINNED_CELL_STYLE : null),
    textAlign: alignOf(column),
    width: column.width,
  };
}

/**
 * Per-column body geometry, matching its header cell. A pinned cell is given
 * the fill of the row it sits in — {@link rowFill}'s own answer, selection and
 * hover included — so it stays opaque over the cells scrolling behind it; an
 * unpinned cell states no background at all.
 */
function bodyCellStyle<Row>(column: TableColumn<Row>, fill: string): CSSProperties {
  return {
    ...BODY_CELL_STYLE,
    ...(column.pin === 'end' ? { ...PINNED_CELL_STYLE, backgroundColor: fill } : null),
    textAlign: alignOf(column),
    width: column.width,
  };
}

/**
 * Alternating row fill: index 0 is `surface`, so the first body row reads apart
 * from the `bg`-filled header directly above it, and each row differs from its
 * neighbours without a hairline (plan 0.6.5).
 *
 * A hovered interactive row replaces its band with
 * {@link INTERACTIVE_ROW_HOVER_FILL} and transitions that fill over
 * {@link ROW_HOVER_TRANSITION}; only an interactive row ever receives hover,
 * so an inert row's style is exactly the band it always had.
 *
 * A selected row — the one whose `rowKey` matches `selectedRowKey` — paints
 * {@link SELECTED_ROW_FILL} in place of both its band and the hover fill, so
 * hovering a selected row does not read as deselected; every other row keeps
 * the fills above.
 *
 * An interactive row is a tab stop, so it carries the focus ring inset for the
 * reason stated on {@link FOCUS_RING_INSET_OFFSET}: the row spans the scroll
 * box, and the ring drawn outward would lose its left and right sides to the
 * box's clip.
 */
function rowStyle(
  index: number,
  interactive: boolean,
  hovered: boolean,
  selected: boolean,
): CSSProperties {
  return {
    backgroundColor: rowFill(index, hovered, selected),
    transition: interactive ? ROW_HOVER_TRANSITION : undefined,
    cursor: interactive ? INTERACTIVE_ROW_CURSOR : undefined,
    outlineOffset: interactive ? FOCUS_RING_INSET_OFFSET : undefined,
  };
}

/**
 * The empty state message: a string becomes the `StateMessage` sentence, any
 * other present node is drawn as the caller supplied it, and an absent value
 * falls back to the state default.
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
 * The dashboard's data table. Renders a header row whenever columns exist, names
 * the table with a visually hidden `<caption>`, draws that caption visibly
 * above the table inside the scroll region unless `showCaption` is `false`,
 * renders rows in a `<tbody>` only when there are rows to show, and draws the
 * empty or loading state as a block beneath the table inside the scroll region
 * so it wraps within the visible width.
 */
export function Table<Row>({
  columns,
  rows,
  rowKey,
  empty,
  loading = false,
  onRowClick,
  selectedRowKey,
  caption,
  showCaption = true,
  maxHeight,
}: TableProps<Row>): ReactElement {
  const interactive = onRowClick !== undefined;
  // Selection is a contract the caller opts into: without `selectedRowKey` no
  // row emits `aria-selected` and no row paints the selection fill.
  const selectionAware = selectedRowKey !== undefined;
  const bounded = maxHeight !== undefined;
  // Inline styles cannot express `:hover`, so the hovered row lives in state,
  // keyed by `rowKey` so the fill stays with the row it belongs to through a
  // reorder or a refetch instead of following a position. Only an interactive
  // table ever sets it.
  const [hoveredRowKey, setHoveredRowKey] = useState<string | null>(null);
  const hasRows = rows.length > 0;
  const hasCaption = caption !== undefined && caption !== '';
  // The loading state takes precedence over the empty state; a table that
  // already has rows shows the loading state beneath them instead of blanking.
  let stateContent: ReactNode = null;
  if (loading) {
    stateContent = <StateMessage kind="loading" />;
  } else if (!hasRows) {
    stateContent = renderEmpty(empty);
  }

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
    <div
      role="region"
      tabIndex={0}
      aria-label={scrollRegionLabel(caption)}
      style={scrollRegionStyle(maxHeight)}
    >
      {hasCaption && showCaption ? (
        <div aria-hidden="true" style={CAPTION_STYLE}>
          {caption}
        </div>
      ) : null}
      <table style={TABLE_STYLE} aria-busy={loading ? true : undefined}>
        {hasCaption ? <caption className="fv-visually-hidden">{caption}</caption> : null}
        {columns.length > 0 ? (
          <thead>
            <tr>
              {columns.map((column) => (
                <th key={column.key} scope="col" style={headerCellStyle(column, bounded)}>
                  {column.header}
                </th>
              ))}
            </tr>
          </thead>
        ) : null}
        {hasRows ? (
          <tbody>
            {rows.map((row, index) => {
              const key = rowKey(row);
              const hovered = interactive && hoveredRowKey === key;
              const selected = selectionAware && selectedRowKey === key;
              return (
                <tr
                  key={key}
                  aria-selected={selectionAware ? selected : undefined}
                  tabIndex={interactive ? 0 : undefined}
                  style={rowStyle(index, interactive, hovered, selected)}
                  onMouseEnter={
                    interactive
                      ? () => {
                          setHoveredRowKey(key);
                        }
                      : undefined
                  }
                  onMouseLeave={
                    interactive
                      ? () => {
                          // Only the row the pointer just left gives up the
                          // fill, so a leave arriving after the next row's
                          // enter cannot clear the row now under the pointer.
                          setHoveredRowKey((current) => (current === key ? null : current));
                        }
                      : undefined
                  }
                  onClick={
                    interactive ? (event) => handleRowClick(event, row) : undefined
                  }
                  onKeyDown={
                    interactive ? (event) => handleRowKeyDown(event, row) : undefined
                  }
                >
                  {columns.map((column) => (
                    <td
                      key={column.key}
                      style={bodyCellStyle(column, rowFill(index, hovered, selected))}
                    >
                      {column.render(row)}
                    </td>
                  ))}
                </tr>
              );
            })}
          </tbody>
        ) : null}
      </table>
      {stateContent !== null ? (
        <div style={STATE_BLOCK_STYLE}>{stateContent}</div>
      ) : null}
    </div>
  );
}

/**
 * Default export alongside the named one: the folder's primitives are named
 * exports, and a default import resolves to the same component.
 */
export default Table;
