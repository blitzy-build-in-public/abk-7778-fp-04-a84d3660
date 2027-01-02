/**
 * Behavioural tests for the dashboard's one data-table primitive (AAP 0.6.2,
 * 0.6.5, 0.7.5, 0.11.1, 0.14.2).
 *
 * `Table.tsx` makes the screens that draw through it six promises, and each is
 * pinned here against rendered DOM rather than against the source:
 *
 * - A table with nothing to show says why. An empty `rows` array draws no
 *   `<tbody>` and puts a `StateMessage` block beneath the header row inside the
 *   scroll region, so no panel in the dashboard ever shows a blank grid (plan
 *   0.7.5). A table that already has rows never blanks on a refetch either:
 *   `loading` keeps those rows in the `<tbody>` and appends the loading state
 *   block after the table, so a screen holding previous data shows both at
 *   once. The header row stays in place throughout so the panel does not jump
 *   between states.
 * - The state message is a block child of the scroll region, not a cell of the
 *   table: a block is as wide as the visible scrollport and sticky at the
 *   visible left edge, so the message wraps inside the visible width on a
 *   narrow screen instead of showing only a middle fragment of a table-wide
 *   spanning cell.
 * - `rowKey` is React's `key`, so a reorder or a refetch reuses each row's DOM
 *   node instead of rebuilding it.
 * - Supplying `onRowClick` makes a row operable by pointer and keyboard (Enter
 *   and Space), gives it a tab stop, paints a hover fill blended from
 *   `colors.border` and `colors.surface` — lighter than both band fills, so the
 *   row lifts rather than recesses — while the pointer is over it, transitions
 *   that fill over the `transition` token, and leaves activation to an
 *   interactive descendant inside a cell; without it a row is inert and keeps
 *   its alternating fill on hover.
 * - Supplying `selectedRowKey` makes the table selection-aware: the matching
 *   row carries `aria-selected="true"` and the `color-mix()` selection fill,
 *   which outranks the hover fill, and every other row carries
 *   `aria-selected="false"`; without it no row emits `aria-selected`.
 * - The `<caption>` always names the table for assistive technology and carries
 *   the visually-hidden utility class; the same words are drawn visibly above
 *   the table in a block child of the scroll region marked `aria-hidden`, and
 *   `showCaption={false}` removes that block while the accessible name remains.
 *   `align` and `width` reach the cells as the caller wrote them, and the header
 *   band's tracking and the focus-ring inset come from the theme tokens.
 * - A column marked `pin: 'end'` sticks to the trailing edge of the scroll
 *   region, its header and body cells carrying the sticky layer, the seam rule
 *   and — for a body cell — an opaque fill that matches its row's band, hover
 *   and selection fills included. A table with no pinned column renders exactly
 *   as before.
 * - The table owns the horizontal scroll region a table wider than its screen
 *   needs: the `<table>` sits inside a focusable `role="region"` carrying
 *   `overflow-x: auto` and `min-width: 0`, named from the `caption` when one is
 *   supplied and generically otherwise, with the caption block, the caption
 *   element, header and body, and the state block all inside it — so a
 *   keyboard-only user tabs to the scroller and scrolls it (plan 0.6.5).
 * - Supplying `maxHeight` bounds that same region vertically — `max-height`
 *   plus `overflow-y: auto` — and pins every header cell to its top edge on the
 *   sticky layer; without it the region and the header cells keep the unbounded
 *   styles they always had, so existing callers are untouched.
 *
 * The empty and loading assertions go through `StateMessage`'s accessible
 * output — `role="status"`, `aria-busy` only while loading, the message text —
 * rather than through its markup, because that is the contract the screens rely
 * on. The fixture's `TableColumn<Row>[]` is typed out so this file also proves
 * the generic `Table<Row>` infers from its `columns` and `rows`.
 *
 * Determinism (plan 0.14.2): every fixture is a module-level constant with no
 * clock, no randomness and no network; each spied callback is created inside the
 * case that uses it; every render goes through `renderWithProviders` so no query
 * cache or route outlives a case; cleanup comes from `test/setup.ts`. Nothing
 * here replaces a timer, a global or an application module, and every query is
 * scoped to a render's own container so two tables in one case cannot answer for
 * each other.
 */
import { fireEvent, within } from '@testing-library/react';
import { useState } from 'react';
import type { ReactElement, ReactNode } from 'react';
import { describe, expect, it, vi } from 'vitest';
import type { Mock } from 'vitest';

import { renderWithProviders } from '../../test/render';
import { borderWidth, colors, outlineOffset, space, tracking, transition, zIndex } from '../../theme';
import { Button } from './Button';
import { Table } from './Table';
import type { TableColumn } from './Table';

/** What a row needs for the fixture columns: a stable key, a name and a state. */
interface Row {
  readonly id: string;
  readonly name: string;
  readonly state: string;
}

/** The three hosts the populated cases render, in display order. */
const ROW_A: Row = { id: 'a', name: 'web-1', state: 'up' };
const ROW_B: Row = { id: 'b', name: 'db-1', state: 'degraded' };
const ROW_C: Row = { id: 'c', name: 'cache-1', state: 'down' };

/** Those rows in the order the fleet screen hands them to the table. */
const ROWS: readonly Row[] = [ROW_A, ROW_B, ROW_C];

/** Prefix of the per-row marker the identity assertions follow. */
const ROW_MARKER_PREFIX = 'row-';

/** Width the name column asks for, forwarded verbatim to its header and body cells. */
const NAME_COLUMN_WIDTH = '12rem';

/** Width the state column asks for. */
const STATE_COLUMN_WIDTH = '8rem';

/** Accessible name the caption cases give the table. */
const CAPTION = 'Monitored hosts';

/** Accessible name the scroll region carries when the table has no caption. */
const SCROLL_REGION_GENERIC_NAME = 'Scrollable table';

/** Accessible name the scroll region carries when a caption names the table inside it. */
const SCROLL_REGION_CAPTION_NAME = `Scrollable table: ${CAPTION}`;

/** Message `StateMessage` carries for an empty table given no `empty` prop. */
const DEFAULT_EMPTY_MESSAGE = 'No data in this window.';

/** Height the bounded-scroll cases cap the table's scroll region at. */
const BOUNDED_HEIGHT = '24rem';

/** Message `StateMessage` carries while the table is loading. */
const LOADING_MESSAGE = 'Loading…';

/** Empty sentence a caller supplies in place of the primitive's default. */
const CUSTOM_EMPTY_MESSAGE = 'No hosts match this label.';

/** Empty explanation a caller supplies when a sentence is not enough. */
const CUSTOM_EMPTY_DETAIL = 'Clear the label filter to see the whole fleet.';

/** Label of the control the rowKey cases use to replace a table's rows in place. */
const SWAP_LABEL = 'Apply rows';

/** Label of the control the rowKey cases use to start a refetch over the rows on screen. */
const REFRESH_LABEL = 'Start refresh';

/** The `rowKey` the fixture tables use: the row's own id and nothing else. */
const rowKeyOf = (row: Row): string => row.id;

/**
 * Columns shaped as the fleet and host screens declare them: the name column
 * carries the per-row marker the identity assertions follow, the state column
 * asks for `align: 'right'`, and both carry a `width`.
 */
const COLUMNS: TableColumn<Row>[] = [
  {
    key: 'name',
    header: 'Host',
    width: NAME_COLUMN_WIDTH,
    render: (row) => <span data-testid={`${ROW_MARKER_PREFIX}${row.id}`}>{row.name}</span>,
  },
  {
    key: 'state',
    header: 'State',
    align: 'right',
    width: STATE_COLUMN_WIDTH,
    render: (row) => row.state,
  },
];

/** The same columns plus a control inside a cell, for the descendant-activation case. */
const ACTION_COLUMNS: TableColumn<Row>[] = [
  ...COLUMNS,
  {
    key: 'open',
    header: 'Detail',
    render: (row) => <Button variant="ghost">{`Open ${row.name}`}</Button>,
  },
];

/** Header of the trailing action column the pinned-column cases render. */
const PINNED_HEADER = 'Actions';

/** `COLUMNS` plus a trailing action column pinned to the scroll region's end. */
const PINNED_COLUMNS: TableColumn<Row>[] = [
  ...COLUMNS,
  {
    key: 'actions',
    header: PINNED_HEADER,
    align: 'right',
    pin: 'end',
    render: (row) => <Button variant="ghost">{`Open ${row.name}`}</Button>,
  },
];

/* ============================================================================
 * Query helpers
 * ========================================================================== */

/** Every `<tr>` in the body; a table with no rows draws no `<tbody>` at all. */
function bodyRows(container: HTMLElement): HTMLTableRowElement[] {
  return Array.from(container.querySelectorAll<HTMLTableRowElement>('tbody tr'));
}

/** The body rows that came from `rows`, recognised by the markers the fixture cells carry. */
function dataRows(container: HTMLElement): HTMLTableRowElement[] {
  return bodyRows(container).filter(
    (row) => row.querySelector(`[data-testid^="${ROW_MARKER_PREFIX}"]`) !== null,
  );
}

/** The row markers in document order, so a reorder is assertable apart from node identity. */
function renderedMarkers(container: HTMLElement): (string | null | undefined)[] {
  return dataRows(container).map((row) =>
    row.querySelector('[data-testid]')?.getAttribute('data-testid'),
  );
}

/** The markers `rows` would render, in the order given. */
function markersInOrder(rows: readonly Row[]): string[] {
  return rows.map((row) => `${ROW_MARKER_PREFIX}${row.id}`);
}

/** One row's `<tr>`, located through the marker its name cell renders. */
function rowOf(container: HTMLElement, id: string): HTMLTableRowElement {
  const marker = container.querySelector(`[data-testid="${ROW_MARKER_PREFIX}${id}"]`);
  if (marker === null) {
    throw new Error(`Table rendered no cell content for row ${id}`);
  }
  const row = marker.closest('tr');
  if (row === null) {
    throw new Error(`Table rendered no <tr> for row ${id}`);
  }
  return row;
}

/** One row's pinned body cell, located through the control its render places. */
function pinnedCellOf(container: HTMLElement, row: Row): HTMLTableCellElement {
  const action = within(rowOf(container, row.id)).getByRole('button', {
    name: `Open ${row.name}`,
  });
  const cell = action.closest('td');
  if (cell === null) {
    throw new Error(`Table rendered the pinned action of row ${row.id} outside a <td>`);
  }
  return cell;
}

/** The scroll region the primitive owns, located by the accessible name it carries. */
function regionOf(
  container: HTMLElement,
  name: string = SCROLL_REGION_GENERIC_NAME,
): HTMLElement {
  return within(container).getByRole('region', { name });
}

/** The `<table>` inside the scroll region. */
function tableElement(container: HTMLElement): HTMLTableElement {
  const table = container.querySelector('table');
  if (table === null) {
    throw new Error('Table rendered no <table>');
  }
  return table;
}

/**
 * The scroll region's direct block children in document order: the visible
 * caption block (when drawn), the table, and the state block (when there is a
 * message to show). A block child is as wide as the scrollport, which is what
 * keeps the caption and the state message inside the visible width.
 */
function regionBlocks(
  container: HTMLElement,
  regionName: string = SCROLL_REGION_GENERIC_NAME,
): HTMLElement[] {
  return Array.from(regionOf(container, regionName).children).filter(
    (child): child is HTMLElement => child instanceof HTMLElement,
  );
}

/**
 * The state block: the block child of the scroll region that follows the table
 * and carries the empty or loading message.
 */
function stateBlock(container: HTMLElement, regionName?: string): HTMLElement {
  const blocks = regionBlocks(container, regionName);
  const tableIndex = blocks.findIndex((child) => child instanceof HTMLTableElement);
  const block = blocks[tableIndex + 1];
  if (block === undefined) {
    throw new Error('Table rendered no state block after the table');
  }
  return block;
}

/** The visible caption block: the block child of the scroll region ahead of the table. */
function visibleCaptionBlock(container: HTMLElement, regionName?: string): HTMLElement {
  const blocks = regionBlocks(container, regionName);
  const tableIndex = blocks.findIndex((child) => child instanceof HTMLTableElement);
  const block = blocks[tableIndex - 1];
  if (block === undefined) {
    throw new Error('Table rendered no visible caption block before the table');
  }
  return block;
}

/**
 * A `theme.ts` hex token as jsdom's CSSOM serialises it in `element.style`, so
 * each fill assertion compares the token the component painted rather than a
 * second colour literal.
 */
function rgbOf(hex: string): string {
  const value = hex.replace('#', '');
  const red = Number.parseInt(value.slice(0, 2), 16);
  const green = Number.parseInt(value.slice(2, 4), 16);
  const blue = Number.parseInt(value.slice(4, 6), 16);
  return `rgb(${red}, ${green}, ${blue})`;
}

/**
 * A hovered interactive row's fill as jsdom's CSSOM stores it. The component
 * writes `color-mix()` over the two hex tokens in an even split, and jsdom
 * serialises each token to `rgb()`, dropping the two shares an even split
 * leaves at their default. Building the expectation from the tokens keeps it
 * following `theme.ts` rather than repeating a rewritten string.
 */
function hoverFill(): string {
  return `color-mix(in srgb, ${rgbOf(colors.border)}, ${rgbOf(colors.surface)})`;
}

/** Share of `--fv-color-primary` in a selected row's fill (plan 0.6.3). */
const SELECTED_ROW_PRIMARY_PERCENT = 22;

/** The remaining share, which the selected row's fill takes from `surface`. */
const SELECTED_ROW_SURFACE_PERCENT = 100 - SELECTED_ROW_PRIMARY_PERCENT;

/**
 * A selected row's fill as jsdom's CSSOM stores it: the component writes
 * `color-mix()` over the hex tokens and jsdom serialises each token to `rgb()`,
 * spelling out the complementary percentage the component leaves implicit.
 */
function selectedRowFill(): string {
  const primary = `${rgbOf(colors.primary)} ${SELECTED_ROW_PRIMARY_PERCENT}%`;
  const surface = `${rgbOf(colors.surface)} ${SELECTED_ROW_SURFACE_PERCENT}%`;
  return `color-mix(in srgb, ${primary}, ${surface})`;
}

/* ============================================================================
 * Render helpers and harnesses
 * ========================================================================== */

/** The props of `renderTable`, all of them the primitive's own optional ones. */
interface PlainTableOptions {
  readonly empty?: ReactNode;
  readonly loading?: boolean;
}

/** Renders a table over `rows` with no interactive affordance and returns its container. */
function renderTable(rows: readonly Row[], options: PlainTableOptions = {}): HTMLElement {
  const { container } = renderWithProviders(
    <Table
      columns={COLUMNS}
      rows={[...rows]}
      rowKey={rowKeyOf}
      empty={options.empty}
      loading={options.loading}
    />,
  );
  return container;
}

/**
 * Renders an interactive table made selection-aware with `selectedRowKey`, and
 * returns its container.
 */
function renderSelectableTable(selectedRowKey: string | null): HTMLElement {
  const { container } = renderWithProviders(
    <Table
      columns={COLUMNS}
      rows={[...ROWS]}
      rowKey={rowKeyOf}
      onRowClick={() => undefined}
      selectedRowKey={selectedRowKey}
    />,
  );
  return container;
}

/** Renders a table that activates rows on click and key, with a fresh spy for `onRowClick`. */
function renderInteractiveTable(
  rows: readonly Row[],
  loading = false,
): {
  readonly container: HTMLElement;
  readonly onRowClick: Mock<(row: Row) => void>;
} {
  const onRowClick = vi.fn<(row: Row) => void>();
  const { container } = renderWithProviders(
    <Table
      columns={COLUMNS}
      rows={[...rows]}
      rowKey={rowKeyOf}
      loading={loading}
      onRowClick={onRowClick}
    />,
  );
  return { container, onRowClick };
}

/** The rows a {@link RowSwapHarness} starts with and the rows its control swaps in. */
interface RowSwapHarnessProps {
  readonly initialRows: readonly Row[];
  readonly nextRows: readonly Row[];
}

/**
 * A table whose rows are replaced in place when its first control is activated,
 * and over which a refetch starts when its second one is.
 *
 * The swap and the refetch are driven from state rather than from a second
 * render of the test's own element because "each row's DOM node is reused" is
 * only observable inside one React tree: a fresh root would recreate every node
 * and prove nothing.
 */
function RowSwapHarness({ initialRows, nextRows }: RowSwapHarnessProps): ReactElement {
  const [rows, setRows] = useState<Row[]>(() => [...initialRows]);
  const [loading, setLoading] = useState(false);

  return (
    <>
      <Button onClick={() => setRows([...nextRows])}>{SWAP_LABEL}</Button>
      <Button onClick={() => setLoading(true)}>{REFRESH_LABEL}</Button>
      <Table columns={COLUMNS} rows={rows} rowKey={rowKeyOf} loading={loading} />
    </>
  );
}

/** Renders the swap harness and returns its container. */
function renderSwapHarness(initialRows: readonly Row[], nextRows: readonly Row[]): HTMLElement {
  const { container } = renderWithProviders(
    <RowSwapHarness initialRows={initialRows} nextRows={nextRows} />,
  );
  return container;
}

/** Activates the swap harness's control, replacing the table's rows in place. */
function applySwappedRows(container: HTMLElement): void {
  fireEvent.click(within(container).getByRole('button', { name: SWAP_LABEL }));
}

/** Activates the swap harness's refresh control, starting a refetch over the rows on screen. */
function startRefresh(container: HTMLElement): void {
  fireEvent.click(within(container).getByRole('button', { name: REFRESH_LABEL }));
}

/* ============================================================================
 * Cases
 * ========================================================================== */

describe('Table', () => {
  describe('empty state', () => {
    it('renders the default empty state message with no data rows and no tbody', () => {
      const container = renderTable([]);
      const view = within(container);

      const status = view.getByRole('status');
      expect(status).toHaveTextContent(DEFAULT_EMPTY_MESSAGE);
      expect(status).not.toHaveAttribute('aria-busy');
      expect(view.getByRole('table')).not.toHaveAttribute('aria-busy');

      expect(dataRows(container)).toHaveLength(0);
      // No rows means no `<tbody>`: the table keeps its header row and the
      // state message is a block child of the scroll region beneath it.
      expect(bodyRows(container)).toHaveLength(0);
      expect(container.querySelector('tbody')).toBeNull();

      const region = regionOf(container);
      const table = tableElement(container);
      expect(regionBlocks(container)).toEqual([table, stateBlock(container)]);
      expect(region.contains(status)).toBe(true);
      expect(table.contains(status)).toBe(false);
      expect(stateBlock(container).contains(status)).toBe(true);
      // The block is as wide as the visible scrollport and stays at the visible
      // left edge while the table scrolls sideways.
      const block = stateBlock(container);
      expect(block.style.position).toBe('sticky');
      expect(block.style.left).toBe('0px');
      expect(block.style.backgroundColor).toBe(rgbOf(colors.bg));
      expect(block.style.getPropertyValue('padding-block')).toBe(space[3]);
      expect(block.style.getPropertyValue('padding-inline')).toBe(space[3]);
    });

    it("uses the string a caller passes as `empty` in place of the default message", () => {
      const container = renderTable([], { empty: CUSTOM_EMPTY_MESSAGE });
      const status = within(container).getByRole('status');

      expect(status).toHaveTextContent(CUSTOM_EMPTY_MESSAGE);
      expect(status).not.toHaveTextContent(DEFAULT_EMPTY_MESSAGE);
      expect(dataRows(container)).toHaveLength(0);
    });

    it('renders a non-string `empty` node verbatim in the state block', () => {
      const container = renderTable([], { empty: <p>{CUSTOM_EMPTY_DETAIL}</p> });
      const view = within(container);

      expect(view.queryByRole('status')).toBeNull();
      expect(stateBlock(container)).toHaveTextContent(CUSTOM_EMPTY_DETAIL);
      const detail = view.getByText(CUSTOM_EMPTY_DETAIL);
      expect(detail).toBeInTheDocument();
      expect(tableElement(container).contains(detail)).toBe(false);
      expect(dataRows(container)).toHaveLength(0);
    });
  });

  describe('loading state', () => {
    it('renders StateMessage loading with aria-busy and no data rows', () => {
      const container = renderTable([], { loading: true });
      const view = within(container);

      const status = view.getByRole('status');
      expect(status).toHaveTextContent(LOADING_MESSAGE);
      expect(status).toHaveAttribute('aria-busy', 'true');
      // The table itself announces the refresh to assistive technology too.
      expect(view.getByRole('table')).toHaveAttribute('aria-busy', 'true');

      expect(dataRows(container)).toHaveLength(0);
      expect(bodyRows(container)).toHaveLength(0);
      expect(container.querySelector('tbody')).toBeNull();
      expect(regionOf(container).contains(status)).toBe(true);
      expect(tableElement(container).contains(status)).toBe(false);
      expect(stateBlock(container).contains(status)).toBe(true);
    });

    it('keeps the rows on screen and appends the loading block after the table', () => {
      const container = renderTable(ROWS, { loading: true });
      const view = within(container);

      // `loading` over rows already on screen is a refetch in flight, so the rows
      // stay — in order, with their content — and the loading state is appended
      // beneath them instead of replacing them.
      expect(renderedMarkers(container)).toEqual(markersInOrder(ROWS));
      expect(dataRows(container)).toHaveLength(ROWS.length);
      for (const row of ROWS) {
        const rendered = within(rowOf(container, row.id));
        expect(rendered.getByText(row.name)).toHaveTextContent(row.name);
        expect(rendered.getByText(row.state)).toHaveTextContent(row.state);
      }

      const status = view.getByRole('status');
      expect(status).toHaveTextContent(LOADING_MESSAGE);
      expect(status).toHaveAttribute('aria-busy', 'true');
      expect(view.getByRole('table')).toHaveAttribute('aria-busy', 'true');
      // A table that has rows to show never falls back to its empty message.
      expect(view.queryByText(DEFAULT_EMPTY_MESSAGE)).toBeNull();

      // The caller's rows stay in the body; the loading message sits in the
      // state block after the table, not in a row of the table.
      expect(bodyRows(container)).toHaveLength(ROWS.length);
      const table = tableElement(container);
      const block = stateBlock(container);
      expect(regionBlocks(container)).toEqual([table, block]);
      expect(block).toHaveTextContent(LOADING_MESSAGE);
      expect(block.style.position).toBe('sticky');
      expect(block.style.left).toBe('0px');
      expect(table.contains(status)).toBe(false);
    });
  });

  describe('column headers', () => {
    it('keeps the header row in the empty, loading and loading-with-rows states', () => {
      const emptyContainer = renderTable([]);
      const emptyView = within(emptyContainer);
      expect(
        emptyView.getAllByRole('columnheader').map((cell) => cell.textContent),
      ).toEqual(['Host', 'State']);
      expect(tableElement(emptyContainer).contains(stateBlock(emptyContainer))).toBe(false);

      const loadingContainer = renderTable([], { loading: true });
      const loadingView = within(loadingContainer);
      expect(
        loadingView.getAllByRole('columnheader').map((cell) => cell.textContent),
      ).toEqual(['Host', 'State']);
      expect(stateBlock(loadingContainer)).toHaveTextContent(LOADING_MESSAGE);
      expect(tableElement(loadingContainer).contains(stateBlock(loadingContainer))).toBe(false);

      // The loading block appended beneath rows already on screen leaves the
      // header above them untouched.
      const refetchContainer = renderTable(ROWS, { loading: true });
      const refetchView = within(refetchContainer);
      expect(
        refetchView.getAllByRole('columnheader').map((cell) => cell.textContent),
      ).toEqual(['Host', 'State']);
      expect(stateBlock(refetchContainer)).toHaveTextContent(LOADING_MESSAGE);
    });

    it("draws the header band with the tracking token's letter spacing", () => {
      const container = renderTable(ROWS);
      const header = within(container).getByRole('columnheader', { name: 'Host' });

      expect(header.style.letterSpacing).toBe(tracking.wide);
      expect(tracking.wide).toBe('0.04em');
    });
  });

  describe('populated state', () => {
    it("renders one body row per row and each cell through its column's render", () => {
      const container = renderTable(ROWS);
      const view = within(container);

      expect(view.queryByRole('status')).toBeNull();
      expect(view.getByRole('table')).not.toHaveAttribute('aria-busy');
      expect(bodyRows(container)).toHaveLength(3);
      expect(dataRows(container)).toHaveLength(3);
      expect(renderedMarkers(container)).toEqual(markersInOrder(ROWS));

      for (const row of ROWS) {
        const rendered = within(rowOf(container, row.id));
        expect(rendered.getByText(row.name)).toHaveTextContent(row.name);
        expect(rendered.getByText(row.state)).toHaveTextContent(row.state);
      }
    });

    it("forwards each column's align and width to its header and body cells", () => {
      const container = renderTable(ROWS);
      const view = within(container);

      const nameHeader = view.getByRole('columnheader', { name: 'Host' });
      expect(nameHeader.style.width).toBe(NAME_COLUMN_WIDTH);
      // `left` is stated rather than left to the browser, so the header sits over
      // the cell it names (a `<th>` centers its text natively).
      expect(nameHeader.style.textAlign).toBe('left');

      const stateHeader = view.getByRole('columnheader', { name: 'State' });
      expect(stateHeader.style.width).toBe(STATE_COLUMN_WIDTH);
      expect(stateHeader.style.textAlign).toBe('right');

      const stateCellOfRow = within(rowOf(container, ROW_A.id)).getByText(ROW_A.state);
      expect(stateCellOfRow.style.width).toBe(STATE_COLUMN_WIDTH);
      expect(stateCellOfRow.style.textAlign).toBe('right');
    });
  });

  describe('rowKey stability', () => {
    it("reuses each row's DOM node when the rows are reordered", () => {
      const reordered: readonly Row[] = [ROW_C, ROW_A, ROW_B];
      const container = renderSwapHarness(ROWS, reordered);

      const beforeA = rowOf(container, ROW_A.id);
      const beforeB = rowOf(container, ROW_B.id);
      const beforeC = rowOf(container, ROW_C.id);

      applySwappedRows(container);

      // The rows moved, and each kept the node it had: the key, not the
      // position, is what React matched on.
      expect(renderedMarkers(container)).toEqual(markersInOrder(reordered));
      expect(rowOf(container, ROW_A.id)).toBe(beforeA);
      expect(rowOf(container, ROW_B.id)).toBe(beforeB);
      expect(rowOf(container, ROW_C.id)).toBe(beforeC);
    });

    it("reuses a row's DOM node and updates its cells when only its content changes", () => {
      const renamed: Row = { ...ROW_A, name: 'web-2' };
      const container = renderSwapHarness(ROWS, [renamed, ROW_B, ROW_C]);
      const before = rowOf(container, ROW_A.id);

      applySwappedRows(container);

      const after = rowOf(container, ROW_A.id);
      expect(after).toBe(before);
      expect(within(after).getByTestId(`${ROW_MARKER_PREFIX}${ROW_A.id}`)).toHaveTextContent(
        renamed.name,
      );
      expect(within(after).queryByText(ROW_A.name)).toBeNull();
    });

    it("reuses each row's DOM node when a refetch starts over rows already on screen", () => {
      const container = renderSwapHarness(ROWS, ROWS);
      const beforeA = rowOf(container, ROW_A.id);
      const beforeB = rowOf(container, ROW_B.id);
      const beforeC = rowOf(container, ROW_C.id);

      startRefresh(container);

      // The loading state arrives as a block after the table, so React matches
      // the rows it already rendered instead of rebuilding them.
      expect(rowOf(container, ROW_A.id)).toBe(beforeA);
      expect(rowOf(container, ROW_B.id)).toBe(beforeB);
      expect(rowOf(container, ROW_C.id)).toBe(beforeC);
      expect(renderedMarkers(container)).toEqual(markersInOrder(ROWS));
      expect(bodyRows(container)).toHaveLength(ROWS.length);
      const status = within(container).getByRole('status');
      expect(status).toHaveTextContent(LOADING_MESSAGE);
      expect(stateBlock(container).contains(status)).toBe(true);
    });
  });

  describe('onRowClick', () => {
    it('passes the row to the callback on a mouse click', () => {
      const { container, onRowClick } = renderInteractiveTable(ROWS);

      fireEvent.click(rowOf(container, ROW_B.id));

      expect(onRowClick).toHaveBeenCalledTimes(1);
      expect(onRowClick).toHaveBeenCalledWith(ROW_B);
    });

    it('draws the focus ring of an interactive row inside the row so the scroll box cannot clip it', () => {
      const { container } = renderInteractiveTable(ROWS);
      const interactiveRow = rowOf(container, ROW_A.id);

      // A row spans the scroll box, so the global ring's outward offset loses
      // the row's left and right sides to that box's clip; the inset offset
      // token the scroll region uses keeps the ring whole. `outline` itself is
      // never restated, and a row that carries no `onRowClick` has no ring to
      // draw.
      expect(interactiveRow.style.outlineOffset).toBe(outlineOffset.inset);
      expect(outlineOffset.inset).toBe('-2px');
      expect(interactiveRow.style.outline).toBe('');

      const plainRow = rowOf(renderTable(ROWS), ROW_A.id);
      expect(plainRow).not.toHaveAttribute('tabindex');
      expect(plainRow.style.outlineOffset).toBe('');
    });

    it('keeps rows clickable and keyboard-operable while the loading state is on screen', () => {
      const { container, onRowClick } = renderInteractiveTable(ROWS, true);
      const row = rowOf(container, ROW_A.id);

      // The refetch indicator sits in the state block beneath the table, so the
      // rows above it stay exactly as operable as they were before it arrived.
      expect(within(container).getByRole('status')).toHaveTextContent(LOADING_MESSAGE);
      expect(row).toHaveAttribute('tabindex', '0');

      fireEvent.click(row);
      expect(onRowClick).toHaveBeenCalledTimes(1);
      expect(onRowClick).toHaveBeenLastCalledWith(ROW_A);

      fireEvent.keyDown(row, { key: 'Enter' });
      expect(onRowClick).toHaveBeenCalledTimes(2);
      expect(onRowClick).toHaveBeenLastCalledWith(ROW_A);
    });

    it('activates the row on Enter and on Space but not on other keys', () => {
      const { container, onRowClick } = renderInteractiveTable(ROWS);
      const row = rowOf(container, ROW_A.id);

      fireEvent.keyDown(row, { key: 'Tab' });
      expect(onRowClick).not.toHaveBeenCalled();

      fireEvent.keyDown(row, { key: 'Enter' });
      expect(onRowClick).toHaveBeenCalledTimes(1);
      expect(onRowClick).toHaveBeenLastCalledWith(ROW_A);

      // Space activates the row and claims the key, so the page does not scroll
      // the way it would have without a handler.
      expect(fireEvent.keyDown(row, { key: ' ' })).toBe(false);
      expect(onRowClick).toHaveBeenCalledTimes(2);
      expect(onRowClick).toHaveBeenLastCalledWith(ROW_A);
    });

    it('gives every row a tab stop only while onRowClick is supplied', () => {
      const interactive = renderInteractiveTable(ROWS);
      expect(rowOf(interactive.container, ROW_A.id)).toHaveAttribute('tabindex', '0');

      const inert = renderTable(ROWS);
      expect(dataRows(inert)).toHaveLength(3);
      for (const row of dataRows(inert)) {
        expect(row).not.toHaveAttribute('tabindex');
        expect(row.tabIndex).toBe(-1);
      }
    });

    it('leaves a row inert when onRowClick is absent', () => {
      const container = renderTable(ROWS);
      const row = rowOf(container, ROW_A.id);

      fireEvent.click(row);
      fireEvent.keyDown(row, { key: 'Enter' });
      // Nothing claims Space either, so the key's default is left untouched.
      expect(fireEvent.keyDown(row, { key: ' ' })).toBe(true);

      // The table is exactly as it was: no selection, no reorder, no data change.
      expect(renderedMarkers(container)).toEqual(markersInOrder(ROWS));
    });

    it('leaves activation to a control inside a cell', () => {
      const onRowClick = vi.fn<(row: Row) => void>();
      const { container } = renderWithProviders(
        <Table
          columns={ACTION_COLUMNS}
          rows={[...ROWS]}
          rowKey={rowKeyOf}
          onRowClick={onRowClick}
        />,
      );
      const row = rowOf(container, ROW_A.id);
      const action = within(row).getByRole('button', { name: `Open ${ROW_A.name}` });

      fireEvent.click(action);
      fireEvent.keyDown(action, { key: 'Enter' });
      expect(onRowClick).not.toHaveBeenCalled();

      // The row itself is still operable, so the guard rejects only the
      // descendant's own activation and not the row's.
      fireEvent.click(row);
      expect(onRowClick).toHaveBeenCalledTimes(1);
      expect(onRowClick).toHaveBeenCalledWith(ROW_A);
    });
  });

  describe('row hover', () => {
    it('paints a hovered interactive row with the blended fill and restores its band on leave', () => {
      const { container } = renderInteractiveTable(ROWS);
      const firstRow = rowOf(container, ROW_A.id);
      const secondRow = rowOf(container, ROW_B.id);

      // The bands as they stand before the pointer arrives: index 0 is
      // `surface` and index 1 is `bg`.
      expect(firstRow.style.backgroundColor).toBe(rgbOf(colors.surface));
      expect(secondRow.style.backgroundColor).toBe(rgbOf(colors.bg));
      // The hover fill transitions over the token plan 0.6.3 reserves for
      // hover and state changes.
      expect(firstRow.style.transition).toBe(`background-color ${transition}`);

      fireEvent.mouseEnter(firstRow);
      // The hover fill is the `border`/`surface` blend rather than the control
      // well, which sits below both bands and so reads recessed (F22).
      expect(firstRow.style.backgroundColor).toBe(hoverFill());
      expect(firstRow.style.backgroundColor).not.toBe(rgbOf(colors.control));
      // Only the hovered row changes: the other rows keep their alternation.
      expect(secondRow.style.backgroundColor).toBe(rgbOf(colors.bg));

      fireEvent.mouseLeave(firstRow);
      expect(firstRow.style.backgroundColor).toBe(rgbOf(colors.surface));
    });

    it('keeps the alternating fills of a table with no onRowClick on hover', () => {
      const container = renderTable(ROWS);
      const firstRow = rowOf(container, ROW_A.id);
      const secondRow = rowOf(container, ROW_B.id);

      expect(firstRow.style.backgroundColor).toBe(rgbOf(colors.surface));
      expect(secondRow.style.backgroundColor).toBe(rgbOf(colors.bg));
      // An inert row carries no hover fill and no transition to animate one.
      expect(firstRow.style.transition).toBe('');
      expect(secondRow.style.transition).toBe('');

      fireEvent.mouseEnter(firstRow);
      fireEvent.mouseEnter(secondRow);
      expect(firstRow.style.backgroundColor).toBe(rgbOf(colors.surface));
      expect(secondRow.style.backgroundColor).toBe(rgbOf(colors.bg));
    });
  });

  describe('caption', () => {
    it('names the table from its caption and hides the caption element visually', () => {
      const { container } = renderWithProviders(
        <Table columns={COLUMNS} rows={[...ROWS]} rowKey={rowKeyOf} caption={CAPTION} />,
      );

      expect(within(container).getByRole('table')).toHaveAccessibleName(CAPTION);
      const caption = container.querySelector('caption');
      expect(caption).toHaveTextContent(CAPTION);
      // The caption element is the accessible name and nothing more: the
      // visible words are the block above the table, so the caption itself is
      // taken out of layout by the screen-reader-only utility class.
      expect(caption).toHaveClass('fv-visually-hidden');
    });

    it('draws the visible caption block above the table inside the region and never reads it twice', () => {
      const { container } = renderWithProviders(
        <Table columns={COLUMNS} rows={[...ROWS]} rowKey={rowKeyOf} caption={CAPTION} />,
      );
      const region = regionOf(container, SCROLL_REGION_CAPTION_NAME);
      const table = tableElement(container);
      const block = visibleCaptionBlock(container, SCROLL_REGION_CAPTION_NAME);

      // A block child of the scroll region is as wide as the visible scrollport
      // so the caption wraps there, and it comes before the table.
      expect(regionBlocks(container, SCROLL_REGION_CAPTION_NAME)).toEqual([block, table]);
      expect(block.tagName).toBe('DIV');
      expect(block).toHaveTextContent(CAPTION);
      expect(block).toHaveAttribute('aria-hidden', 'true');
      expect(block.style.position).toBe('sticky');
      expect(block.style.left).toBe('0px');
      expect(block.style.color).toBe(rgbOf(colors.textMuted));
      expect(block.style.getPropertyValue('padding-block')).toBe(space[2]);
      expect(block.style.getPropertyValue('padding-inline')).toBe(space[3]);
      expect(region.contains(block)).toBe(true);
      expect(table.contains(block)).toBe(false);
      // The `<caption>` inside the table still carries the accessible name, so
      // the visible block is hidden from assistive technology.
      expect(within(region).getByRole('table')).toHaveAccessibleName(CAPTION);
    });

    it('removes the visible caption block for showCaption={false} while keeping the accessible name', () => {
      const { container } = renderWithProviders(
        <Table
          columns={COLUMNS}
          rows={[...ROWS]}
          rowKey={rowKeyOf}
          caption={CAPTION}
          showCaption={false}
        />,
      );
      const region = regionOf(container, SCROLL_REGION_CAPTION_NAME);
      const table = tableElement(container);

      // The caller's panel heading already names the table, so the visible
      // block is gone; the `<caption>` and the region's name remain.
      expect(regionBlocks(container, SCROLL_REGION_CAPTION_NAME)).toEqual([table]);
      expect(container.querySelector('[aria-hidden="true"]')).toBeNull();
      expect(table).toHaveAccessibleName(CAPTION);
      const caption = container.querySelector('caption');
      expect(caption).toHaveTextContent(CAPTION);
      expect(caption).toHaveClass('fv-visually-hidden');
      expect(region).toHaveAttribute('aria-label', SCROLL_REGION_CAPTION_NAME);
    });

    it('leaves the table unnamed and renders no caption element when none is supplied', () => {
      const container = renderTable(ROWS);

      expect(within(container).getByRole('table')).not.toHaveAccessibleName();
      expect(container.querySelector('caption')).toBeNull();
      expect(container.querySelector('[aria-hidden="true"]')).toBeNull();
      expect(regionBlocks(container)).toEqual([tableElement(container)]);
    });
  });

  describe('scroll region', () => {
    it('puts the table in a keyboard-reachable horizontal scroll region of its own', () => {
      const container = renderTable(ROWS);
      const view = within(container);

      // A table wider than the space its screen gives it scrolls inside the
      // primitive, and a keyboard-only user reaches that scroller with Tab.
      const region = regionOf(container);
      expect(region).toHaveAttribute('tabindex', '0');
      expect(region.style.overflowX).toBe('auto');
      // `min-width: 0` is what lets the box shrink below the table's content
      // width; the CSSOM serialises the zero length as `0px`.
      expect(region.style.minWidth).toBe('0px');
      region.focus();
      expect(region).toHaveFocus();

      // The region wraps the table, so what scrolls sideways is the table's own
      // content rather than the table sitting in a scroller somewhere above it.
      expect(region.contains(view.getByRole('table'))).toBe(true);
    });

    it('names the region from its caption and keeps the caption, header and body inside it', () => {
      const { container } = renderWithProviders(
        <Table columns={COLUMNS} rows={[...ROWS]} rowKey={rowKeyOf} caption={CAPTION} />,
      );

      const region = regionOf(container, SCROLL_REGION_CAPTION_NAME);
      expect(region).toHaveAttribute('tabindex', '0');
      expect(region.style.overflowX).toBe('auto');
      expect(region.style.minWidth).toBe('0px');

      // Everything a keyboard user scrolls reads inside the region: the visible
      // caption block, the table with its caption, column headers and rows. The
      // caption still names the table itself rather than only the region.
      expect(within(region).getByRole('table')).toHaveAccessibleName(CAPTION);
      expect(region.querySelector('caption')).toHaveTextContent(CAPTION);
      expect(within(region).getAllByRole('columnheader')).toHaveLength(COLUMNS.length);
      expect(region.contains(container.querySelector('thead'))).toBe(true);
      expect(region.contains(container.querySelector('tbody'))).toBe(true);
      expect(bodyRows(region)).toHaveLength(ROWS.length);
      expect(region.contains(visibleCaptionBlock(container, SCROLL_REGION_CAPTION_NAME))).toBe(
        true,
      );
    });

    it('draws the global focus ring inside the region, where an ancestor scroller cannot clip it', () => {
      const container = renderTable(ROWS);
      const region = regionOf(container);

      // The ring's colour and width stay the `*:focus-visible` rule's: nothing
      // here restates or suppresses `outline`. Only the inset offset token is
      // stated, so the ring lands just inside this box — a screen that still
      // wraps its table in `overflow-x: auto` clips an outward-drawn ring away
      // entirely.
      expect(region.style.outlineOffset).toBe(outlineOffset.inset);
      expect(outlineOffset.inset).toBe('-2px');
      expect(region.style.outline).toBe('');
    });

    it('bounds the region and sticks the header cells to its top when maxHeight is supplied', () => {
      const { container } = renderWithProviders(
        <Table columns={COLUMNS} rows={[...ROWS]} rowKey={rowKeyOf} maxHeight={BOUNDED_HEIGHT} />,
      );
      const view = within(container);
      const region = view.getByRole('region', { name: SCROLL_REGION_GENERIC_NAME });

      // The bounded region is still the table's own scroller: it keeps its
      // sideways scroll and its shrinkability and gains the vertical cap, so a
      // long result set scrolls inside the primitive instead of stretching the
      // page.
      expect(region).toHaveAttribute('tabindex', '0');
      expect(region.style.overflowX).toBe('auto');
      expect(region.style.overflowY).toBe('auto');
      expect(region.style.maxHeight).toBe(BOUNDED_HEIGHT);
      expect(region.style.minWidth).toBe('0px');
      expect(region.contains(view.getByRole('table'))).toBe(true);

      // Every column header stays at the top of that box, on the sticky layer of
      // the z-index contract, so a body row scrolling under it cannot cover it.
      const headers = view.getAllByRole('columnheader');
      expect(headers).toHaveLength(COLUMNS.length);
      for (const header of headers) {
        expect(header.style.position).toBe('sticky');
        expect(header.style.top).toBe('0px');
        expect(header.style.zIndex).toBe(String(zIndex.sticky));
      }
    });

    it('leaves the region and the header cells unbounded when maxHeight is absent', () => {
      const container = renderTable(ROWS);
      const view = within(container);
      const region = view.getByRole('region', { name: SCROLL_REGION_GENERIC_NAME });

      // An unbounded caller's table is exactly what it was before the cap
      // existed: no height limit, no vertical scrollbar and no sticky header.
      expect(region.style.maxHeight).toBe('');
      expect(region.style.overflowY).toBe('');
      const headers = view.getAllByRole('columnheader');
      expect(headers).toHaveLength(COLUMNS.length);
      for (const header of headers) {
        expect(header.style.position).toBe('');
        expect(header.style.top).toBe('');
        expect(header.style.zIndex).toBe('');
      }
    });
  });

  describe('selectedRowKey', () => {
    it('marks the matching row selected with the selection fill and keeps it on hover', () => {
      const container = renderSelectableTable(ROW_B.id);
      const firstRow = rowOf(container, ROW_A.id);
      const selectedRow = rowOf(container, ROW_B.id);
      const thirdRow = rowOf(container, ROW_C.id);

      // The row whose key matches is the selected one; the others say they are
      // not, so assistive technology reads the same state the fill paints.
      expect(selectedRow).toHaveAttribute('aria-selected', 'true');
      expect(firstRow).toHaveAttribute('aria-selected', 'false');
      expect(thirdRow).toHaveAttribute('aria-selected', 'false');
      expect(selectedRow.style.backgroundColor).toBe(selectedRowFill());
      // The non-selected rows keep their alternating bands: index 0 and index 2
      // sit on `surface`, index 1 on `bg`.
      expect(firstRow.style.backgroundColor).toBe(rgbOf(colors.surface));
      expect(thirdRow.style.backgroundColor).toBe(rgbOf(colors.surface));

      // Hovering the selected row keeps the selection fill rather than swapping
      // to the hover fill, so it never reads as deselected.
      fireEvent.mouseEnter(selectedRow);
      expect(selectedRow.style.backgroundColor).toBe(selectedRowFill());
      fireEvent.mouseLeave(selectedRow);
      expect(selectedRow.style.backgroundColor).toBe(selectedRowFill());

      // A non-selected interactive row still takes the hover fill.
      fireEvent.mouseEnter(firstRow);
      expect(firstRow.style.backgroundColor).toBe(hoverFill());
      expect(selectedRow.style.backgroundColor).toBe(selectedRowFill());
    });

    it('emits no aria-selected when the prop is undefined and false on every row when null', () => {
      const plain = renderInteractiveTable(ROWS).container;
      for (const row of dataRows(plain)) {
        expect(row).not.toHaveAttribute('aria-selected');
      }

      // `null` is selection-aware with nothing selected: every row says so, and
      // no row paints the selection fill.
      const selectable = renderSelectableTable(null);
      const rows = dataRows(selectable);
      expect(rows).toHaveLength(ROWS.length);
      for (const row of rows) {
        expect(row).toHaveAttribute('aria-selected', 'false');
        expect(row.style.backgroundColor).not.toBe(selectedRowFill());
      }
      const firstRow = rowOf(selectable, ROW_A.id);
      expect(firstRow.style.backgroundColor).toBe(rgbOf(colors.surface));
    });
  });

  describe('pinned column', () => {
    it('sticks a pinned header and its body cells to the trailing edge with the seam tokens', () => {
      const { container } = renderWithProviders(
        <Table columns={PINNED_COLUMNS} rows={[...ROWS]} rowKey={rowKeyOf} />,
      );
      const view = within(container);

      const header = view.getByRole('columnheader', { name: PINNED_HEADER });
      // Held against the region's trailing edge, above the data cells that
      // scroll under it, with the design layer's rule as the seam.
      expect(header.style.position).toBe('sticky');
      expect(header.style.right).toBe('0px');
      expect(header.style.zIndex).toBe(String(zIndex.sticky));
      expect(header.style.borderLeftWidth).toBe(borderWidth);
      expect(header.style.borderLeftStyle).toBe('solid');
      expect(header.style.borderLeftColor).toBe(rgbOf(colors.border));
      // The header keeps its own opaque band so nothing shows through it.
      expect(header.style.backgroundColor).toBe(rgbOf(colors.bg));
      // The column's alignment reaches the pinned header like any other.
      expect(header.style.textAlign).toBe('right');

      for (const row of ROWS) {
        const cell = pinnedCellOf(container, row);
        expect(cell.style.position).toBe('sticky');
        expect(cell.style.right).toBe('0px');
        expect(cell.style.zIndex).toBe(String(zIndex.sticky));
        expect(cell.style.borderLeftWidth).toBe(borderWidth);
        expect(cell.style.borderLeftStyle).toBe('solid');
        expect(cell.style.borderLeftColor).toBe(rgbOf(colors.border));
      }
    });

    it("fills a pinned body cell with its row's band and, on an interactive table, the hover fill", () => {
      const onRowClick = vi.fn<(row: Row) => void>();
      const { container } = renderWithProviders(
        <Table
          columns={PINNED_COLUMNS}
          rows={[...ROWS]}
          rowKey={rowKeyOf}
          onRowClick={onRowClick}
        />,
      );
      const firstRow = rowOf(container, ROW_A.id);
      const secondRow = rowOf(container, ROW_B.id);
      const thirdRow = rowOf(container, ROW_C.id);

      // The same bands the rows themselves carry: index 0 is `surface`, index 1
      // is `bg` — so a pinned cell is opaque over the cells scrolling behind it
      // and still reads as part of its row.
      expect(pinnedCellOf(container, ROW_A).style.backgroundColor).toBe(rgbOf(colors.surface));
      expect(pinnedCellOf(container, ROW_B).style.backgroundColor).toBe(rgbOf(colors.bg));
      expect(pinnedCellOf(container, ROW_C).style.backgroundColor).toBe(rgbOf(colors.surface));

      fireEvent.mouseEnter(firstRow);
      // The hover fill the row itself takes reaches its pinned cell too, so the
      // cell never shows a band through the highlight.
      expect(pinnedCellOf(container, ROW_A).style.backgroundColor).toBe(hoverFill());
      expect(pinnedCellOf(container, ROW_B).style.backgroundColor).toBe(rgbOf(colors.bg));
      expect(secondRow.style.backgroundColor).toBe(rgbOf(colors.bg));
      expect(thirdRow.style.backgroundColor).toBe(rgbOf(colors.surface));

      fireEvent.mouseLeave(firstRow);
      expect(pinnedCellOf(container, ROW_A).style.backgroundColor).toBe(rgbOf(colors.surface));
    });

    it('leaves the cells of a table with no pinned column exactly as they were', () => {
      const container = renderTable(ROWS);
      const view = within(container);

      const dataCells = dataRows(container).flatMap((row) =>
        Array.from(row.querySelectorAll<HTMLTableCellElement>('td')),
      );
      expect(dataCells).toHaveLength(ROWS.length * COLUMNS.length);

      for (const header of view.getAllByRole('columnheader')) {
        expect(header.style.position).toBe('');
        expect(header.style.right).toBe('');
        expect(header.style.zIndex).toBe('');
        expect(header.style.borderLeftWidth).toBe('');
        expect(header.style.borderLeftColor).toBe('');
        // The header band it always had, and nothing added to it.
        expect(header.style.backgroundColor).toBe(rgbOf(colors.bg));
      }

      for (const cell of dataCells) {
        expect(cell.style.position).toBe('');
        expect(cell.style.right).toBe('');
        expect(cell.style.zIndex).toBe('');
        expect(cell.style.borderLeftWidth).toBe('');
        expect(cell.style.borderLeftColor).toBe('');
        // An unpinned body cell states no background at all; the row's band
        // shows through it.
        expect(cell.style.backgroundColor).toBe('');
      }
    });
  });
});
