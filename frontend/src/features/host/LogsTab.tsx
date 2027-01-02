/**
 * LogsTab — one host's configured log sources, their stored lines and a live
 * tail (plan 0.7.1 `features/host/*`, 0.7.3 log endpoints, 0.7.5 "Host detail
 * → Logs", 0.10.2 feature 6).
 *
 * The `logs` child route of `/hosts/:id`. It reads the host's configured
 * sources from `GET /api/v1/hosts/{id}/log-sources`, lets the operator pick a
 * source, searches its stored lines through `GET /api/v1/logs` (PostgreSQL
 * full-text search) narrowed by level and by a time window, and renders the
 * live tail over `WS /api/v1/logs/tail` — both by composing the sibling panels
 * `LogViewer` and `LiveTailPanel`, so this file opens no socket, mints no ticket
 * and issues no request of its own (plan 0.14.1).
 *
 * Four rules shape the screen:
 *
 * - **This tab does not administer log sources.** Creating, re-pathing,
 *   enabling or disabling a source is an administrator action on the guarded
 *   admin surface (plan 0.7.3 requires `admin`); the agent follows only paths
 *   an administrator configured (plan 0.9.2). This tab lists the sources and
 *   says they are administrator-configured: it renders no create, edit or
 *   toggle control and no action column.
 * - **Every state is visible (plan 0.7.5).** Sources loading is the table's
 *   own loading state, a failed read is an error with a retry, an empty source
 *   list explains why nothing is followed, a host with no enabled source says
 *   there is nothing to tail while stored lines stay searchable, and a viewer
 *   reads the role reason the tail's gate renders instead of a dead panel.
 * - **The live tail starts only when the operator asks (plan 0.7.5, 0.10.2
 *   row 6).** The tail card carries its own source picker and Start/Stop, the
 *   fleet Logs page's pattern, so opening the tab mints no ticket and opens no
 *   socket until Start is pressed; the Log sources table picks the stored-lines
 *   search only.
 * - **Search is on demand, filterable by level and window, and paged by an
 *   opaque cursor (plan 0.4.5, 0.7.3, 0.7.5).** The tab carries the screen's
 *   three search actions: search a term, filter by level and backfill a time
 *   window — the level and window choices are the fleet Logs page's own
 *   (`LOG_LEVEL_OPTIONS`, `RANGE_OPTIONS`) and the range-to-window mapping is
 *   the shared one (`rangeToWindow`, plan 0.6.4 gap 2). The window is measured
 *   once per submit rather than at render, so the query key never moves under
 *   the operator while they read or page through one result set. The query is
 *   submitted from the form and never polled; `next_cursor` is handed back
 *   verbatim and `Load older` appends the next page, keeping the lines already
 *   on screen while that page is in flight. The log line rows themselves are
 *   `LogViewer`'s — its card, its bounded window — and its `host` column
 *   carries this host's display name rather than the identifier. An empty
 *   answer is this tab's own card: `LogViewer`'s generic empty line would not
 *   say which query, level and window returned nothing, and this tab holds
 *   those filters.
 *
 * Styling obeys the design-layer contract (plan 0.6.5): every colour, spacing
 * and font value comes from `theme.ts`, paths and result counts use the
 * monospace token, and every control is a `Field`, `Button`, `Table`, `Card`
 * or `StateMessage` primitive. The one authored rule outside `theme.ts` is the
 * search input's `::placeholder` tone in `LogsTab.css` — an inline style cannot
 * paint a pseudo-element — and it references `tokens.css` custom properties
 * alone.
 */
import './LogsTab.css';

import { useState } from 'react';
import type { ChangeEvent, CSSProperties, FormEvent, ReactElement } from 'react';
import { useParams } from 'react-router';

import type { ApiRequestError } from '../../api/client';
import { useHost, useLogSearch, useLogSources } from '../../api/queries';
import type { LogEntry, LogSearchParams, LogSource } from '../../api/types';
import { StatusBadge } from '../../components/ui/Badge';
import { Button } from '../../components/ui/Button';
import { Card } from '../../components/ui/Card';
import { Field, Select, TextInput } from '../../components/ui/Field';
import { StateMessage } from '../../components/ui/StateMessage';
import { Table } from '../../components/ui/Table';
import type { TableColumn } from '../../components/ui/Table';
import { DEFAULT_RANGE, RANGE_OPTIONS, rangeToWindow } from '../../hooks/useMetricRange';
import type { TimeRange } from '../../hooks/useMetricRange';
import { colors, fonts, fontSizes, lineHeight, space } from '../../theme';
import { RoleGate } from '../auth/RoleGate';
import { LiveTailPanel } from '../logs/LiveTailPanel';
import { LOG_LEVEL_OPTIONS } from '../logs/LogSearch';
import type { LogLevelFilter } from '../logs/LogSearch';
import { LogViewer, toLogViewerRows } from '../logs/LogViewer';
import type { LogViewerRow } from '../logs/LogViewer';

/* ============================================================================
 * Wording — copy, not design: every visual value is a `theme.ts` token below.
 * ========================================================================== */

/** Panel headings; `Card` renders each as the section's `<h2>`. */
const SOURCES_TITLE = 'Log sources';
const TAIL_TITLE = 'Live tail';
/**
 * Heading of the empty result card: the one `LogViewer` gives its own card, so
 * the panel keeps its name whichever of the two renders it.
 */
const LOG_OUTPUT_TITLE = 'Log output';

/** Accessible name of the sources table. */
const SOURCES_CAPTION = 'Log sources';

/**
 * The footer that keeps the read-only boundary legible: a source is changed by
 * an administrator, not from this tab (plan 0.7.3, 0.9.2).
 */
const SOURCES_FOOTER =
  'Sources are configured by an administrator; the agent follows only configured paths.';

/** Column headers of the sources table. */
const SOURCE_HEADERS = {
  name: 'Name',
  path: 'Path',
  enabled: 'Enabled',
  lastSeenSize: 'Last seen size',
} as const;

/** Column widths, as percentages of the table: layout, not design values. */
const SOURCE_COLUMN_WIDTHS = {
  name: '24%',
  path: '44%',
  enabled: '14%',
  lastSeenSize: '18%',
} as const;

/** Shown in place of the tab when the route carries no host id. */
const NO_HOST_MESSAGE = 'No host selected.';

/**
 * Empty-state sentence of the tab (plan 0.7.5): a host with nothing configured
 * says so rather than showing an empty table and a dead tail panel.
 */
const NO_SOURCES_MESSAGE =
  'No log sources are configured on this host. An administrator configures log paths; the agent follows nothing else.';

/** Calm fallback for a failed sources read that carried no message of its own. */
const SOURCES_ERROR_FALLBACK = 'Could not load the log sources for this host.';

/**
 * The live tail card's explanation: the delivery model, and that the stream
 * starts on demand and never backfills. The fleet Logs page states the same
 * two facts for its own tail.
 */
const TAIL_LEDE =
  'Live and pushed: a tail follows one enabled source of this host and delivers lines over a WebSocket as they are written. It starts when you press Start live tail and does not backfill lines written earlier — the stored lines above read those.';

/**
 * Labelled apart from the stored-lines form's fields: this control names the
 * source a live stream follows, while the search above reads retained lines.
 */
const TAIL_SOURCE_LABEL = 'Tail source';
const TAIL_SOURCE_PLACEHOLDER = 'No source selected';
const START_TAIL_LABEL = 'Start live tail';
const STOP_TAIL_LABEL = 'Stop live tail';

/** The idle tail card: what Start does, before any stream exists. */
const TAIL_IDLE_MESSAGE =
  'Press Start live tail to follow the chosen source live; the tail does not backfill lines written earlier.';

/**
 * A host whose sources are all disabled has nothing to tail — the agent follows
 * no file — while the stored lines those sources already shipped stay
 * searchable.
 */
const TAIL_NO_ENABLED_MESSAGE =
  'This host has no enabled log sources, so there is nothing to tail. Stored lines remain searchable.';

/** Why Start is unavailable: nothing is picked yet, or nothing on this host can be picked. */
const TAIL_REASON_NO_SOURCE = 'Choose a source to tail.';
const TAIL_REASON_NO_ENABLED_SOURCES = 'This host has no enabled log sources.';

/** Labels of the stored-lines search form. */
const SEARCH_LABEL = 'Search stored lines';
const SEARCH_PLACEHOLDER = 'e.g. payment-gateway timeout';
const LEVEL_LABEL = 'Level';
const WINDOW_LABEL = 'Window';
const SEARCH_BUTTON = 'Search';

/** Label of the action that resets a narrowed search from the empty result. */
const CLEAR_SEARCH_LABEL = 'Clear search';

/** Names the source of a zero-result sentence when the source carries no name. */
const UNNAMED_SOURCE = 'this source';

/** The unfiltered level: the value that sends no `level` parameter at all. */
const ALL_LEVELS = 'all' as const satisfies LogLevelFilter;

/** The first load of the stored lines, before any page has arrived. */
const SEARCH_LOADING_MESSAGE = 'Loading stored lines…';

/** Calm fallback for a failed log search that carried no message of its own. */
const SEARCH_ERROR_FALLBACK = 'Could not load stored lines for this source.';

/** Label of the cursor pager's one control. */
const LOAD_OLDER_LABEL = 'Load older';

/** Nouns of the result-count line. */
const LINE_NOUN_SINGULAR = 'line';
const LINE_NOUN_PLURAL = 'lines';

/**
 * Page size the search requests: `GET /logs` bounds `limit` to 1-500 and refuses
 * a value outside that window, so 500 is the largest page the backend serves
 * (plan 0.7.3).
 */
const LOG_PAGE_LIMIT = 500;

/** Placeholder for an absent value: never a blank cell, never the word "null". */
const PLACEHOLDER = '—';

/** Byte units of the last-seen-size column, in binary multiples (1024). */
const BYTES_PER_KILOBYTE = 1024;
const BYTE_UNITS: readonly string[] = ['B', 'KB', 'MB', 'GB', 'TB', 'PB'];

/** One shared empty list, so a loading render does not hand a child a new identity. */
const EMPTY_SOURCES: LogSource[] = [];
const EMPTY_ENTRIES: LogEntry[] = [];

/* ============================================================================
 * Pure helpers
 * ========================================================================== */

/**
 * The sentence shown for a failed read: the server's own message when it sent
 * one, and a plain fallback when the error carries none, so an error state
 * never renders an empty box.
 */
function errorMessage(error: ApiRequestError | null, fallback: string): string {
  if (error !== null && error.message.trim() !== '') {
    return error.message;
  }
  return fallback;
}

/**
 * A byte count for display: whole bytes below one kilobyte, otherwise binary
 * multiples with one to three significant decimals — `512 B`, `1.50 KB`,
 * `14.2 MB`, `2 GB`. A non-finite or negative value renders the placeholder
 * rather than `NaN`.
 */
function formatBytes(bytes: number): string {
  if (!Number.isFinite(bytes) || bytes < 0) {
    return PLACEHOLDER;
  }
  if (bytes < BYTES_PER_KILOBYTE) {
    return `${String(Math.round(bytes))} B`;
  }
  let value = bytes;
  let unitIndex = 0;
  while (value >= BYTES_PER_KILOBYTE && unitIndex < BYTE_UNITS.length - 1) {
    value /= BYTES_PER_KILOBYTE;
    unitIndex += 1;
  }
  const decimals = value >= 100 ? 0 : value >= 10 ? 1 : 2;
  const unit = BYTE_UNITS[unitIndex] ?? 'B';
  return `${value.toFixed(decimals)} ${unit}`;
}

/** The last-seen-size cell: the formatted byte count, or `—` when never seen. */
function formatLastSeenSize(size: number | null): string {
  return size === null ? PLACEHOLDER : formatBytes(size);
}

/** `1 line` / `12 lines`. */
function lineCountLabel(count: number): string {
  return `${String(count)} ${count === 1 ? LINE_NOUN_SINGULAR : LINE_NOUN_PLURAL}`;
}

/** The level option a select value names, or `null` for a value the form does not offer. */
function parseLevelFilter(value: string): LogLevelFilter | null {
  for (const option of LOG_LEVEL_OPTIONS) {
    if (option.value === value) {
      return option.value;
    }
  }
  return null;
}

/** The range option a select value names, or `null` for a value the form does not offer. */
function parseTimeRange(value: string): TimeRange | null {
  for (const option of RANGE_OPTIONS) {
    if (option.value === value) {
      return option.value;
    }
  }
  return null;
}

/** The window phrase of a range option, lower-cased: `last hour`, `last 6 hours`, … */
function rangePhrase(range: TimeRange): string {
  const option = RANGE_OPTIONS.find((candidate) => candidate.value === range);
  return (option?.label ?? range).toLowerCase();
}

/** The level word of a level option, lower-cased: `error`, `warning`, … */
function levelWord(level: LogLevelFilter): string {
  const option = LOG_LEVEL_OPTIONS.find((candidate) => candidate.value === level);
  return (option?.label ?? level).toLowerCase();
}

/**
 * The sentence an empty search result renders: it names what was searched for —
 * the source, the quoted query when there was one, the level when one was
 * chosen, and the window — so an empty answer reads as the answer to this
 * query rather than as a source that has never logged (plan 0.7.5).
 *
 * Pure by construction: no clock, no network, no state (plan 0.14.2), so the
 * four filter combinations are testable without rendering the tab.
 */
export function zeroResultMessage(
  sourceName: string,
  query: string,
  level: LogLevelFilter,
  range: TimeRange,
): string {
  const name = sourceName.trim();
  const source = name === '' ? UNNAMED_SOURCE : name;
  const window = rangePhrase(range);
  const term = query.trim();
  const levelPart = level === ALL_LEVELS ? '' : `at ${levelWord(level)} level `;
  if (term !== '') {
    return `No stored lines match "${term}" ${levelPart}in the ${window} for ${source}.`;
  }
  if (level !== ALL_LEVELS) {
    return `No stored lines ${levelPart}in the ${window} for ${source}.`;
  }
  return `No stored lines for ${source} in the ${window}.`;
}

/**
 * The identity of one result set: the source, the submitted level, the window
 * frozen at submit and the submitted query. Paging is bound to one of these, so
 * a new source, level, window or query starts at the first page without an
 * effect resetting state.
 */
function scopeKeyFor(
  sourceId: number,
  level: LogLevelFilter,
  searchWindow: LogWindow,
  query: string,
): string {
  return `${String(sourceId)}:${level}:${searchWindow.from}:${searchWindow.to}:${query}`;
}

/* ============================================================================
 * Styles — `theme.ts` tokens only (plan 0.6.5)
 * ========================================================================== */

const styles = {
  /** The tab stacks its panels; `Card` carries its own padding. */
  root: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[4],
    minWidth: 0,
  },
  /** A card body that stacks its form, meta line and state message. */
  body: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[3],
    minWidth: 0,
  },
  /**
   * The search form: the field grows, the submit button sits at its end. The
   * bottom alignment pairs with the button's `md` size — the `Field` controls
   * beside it are 39 px tall, so a 44 px button bottom-aligned to them reads as
   * one row of controls, while the dense `sm` size (25.5 px) sat as a stub.
   */
  searchForm: {
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'flex-end',
    gap: space[3],
    minWidth: 0,
  },
  /** The field's own column; `Field` lays its label and control out inside it. */
  searchField: {
    flex: '1 1 auto',
    minWidth: 0,
  },
  /** Level and window selects: three spacing eighths at rest, shrinking to fit the row. */
  filterField: {
    flex: `0 1 calc(${space[8]} * 3)`,
    minWidth: 0,
  },
  /** Result count and the cursor pager, pinned to opposite ends. */
  metaRow: {
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'center',
    justifyContent: 'space-between',
    gap: space[3],
    minWidth: 0,
  },
  /** The result count: small monospace, like the line counts of the viewer. */
  count: {
    color: colors.textMuted,
    fontFamily: fonts.mono,
    fontSize: fontSizes.xs,
    lineHeight: lineHeight.tight,
    whiteSpace: 'nowrap',
  },
  /** Configured paths and sizes: the monospace stack. */
  mono: {
    color: colors.text,
    fontFamily: fonts.mono,
    overflowWrap: 'break-word',
  },
  /** Absent values and secondary text: muted body type. */
  muted: {
    color: colors.textMuted,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
    overflowWrap: 'break-word',
    minWidth: 0,
  },
  /**
   * Secondary prose: the tail card's explanation. Muted body text with no
   * paragraph margin, because `Card` already spaces its body's children.
   */
  prose: {
    margin: 0,
    maxWidth: '100%',
    color: colors.textMuted,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
    overflowWrap: 'break-word',
    minWidth: 0,
  },
  /** The tail card's action row: Start sits below its field. */
  tailActions: {
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'center',
    gap: space[2],
    minWidth: 0,
  },
} as const satisfies Record<string, CSSProperties>;

/* ============================================================================
 * Sources table columns
 * ========================================================================== */

/**
 * The four columns of the sources table: name, configured path, enabled state
 * and the size the agent last reported. There is deliberately no action
 * column — a source is administered elsewhere (plan 0.7.3, 0.9.2).
 */
const SOURCE_COLUMNS: TableColumn<LogSource>[] = [
  {
    key: 'name',
    header: SOURCE_HEADERS.name,
    width: SOURCE_COLUMN_WIDTHS.name,
    render: (source) => source.name,
  },
  {
    key: 'path',
    header: SOURCE_HEADERS.path,
    width: SOURCE_COLUMN_WIDTHS.path,
    render: (source) => <span style={styles.mono}>{source.path}</span>,
  },
  {
    key: 'enabled',
    header: SOURCE_HEADERS.enabled,
    width: SOURCE_COLUMN_WIDTHS.enabled,
    render: (source) => (
      <StatusBadge
        tone={source.enabled ? 'up' : 'neutral'}
        label={source.enabled ? 'enabled' : 'disabled'}
      />
    ),
  },
  {
    key: 'last-seen-size',
    header: SOURCE_HEADERS.lastSeenSize,
    width: SOURCE_COLUMN_WIDTHS.lastSeenSize,
    align: 'right',
    render: (source) => (
      <span style={source.last_seen_size === null ? styles.muted : styles.mono}>
        {formatLastSeenSize(source.last_seen_size)}
      </span>
    ),
  },
];

/* ============================================================================
 * Paging state
 * ========================================================================== */

/** The ISO-8601 bounds of a search, measured once at submit and kept until the next submit. */
interface LogWindow {
  readonly from: string;
  readonly to: string;
}

/**
 * The cursor pager's state. `scopeKey` binds the paging to one `(source,
 * submitted query, submitted level, submitted window)` tuple, so switching
 * source or submitting a new query, level or window starts at the first page
 * without an effect resetting state. `cursor` is the opaque `next_cursor` the
 * page on screen was read with; `olderEntries` are the lines of every page
 * already loaded.
 */
interface PagingState {
  readonly scopeKey: string;
  readonly cursor: string | null;
  readonly olderEntries: readonly LogEntry[];
}

/**
 * The source a live tail is following, with the host it belongs to: a source
 * belongs to exactly one host, so a change of host ends the tail rather than
 * leaving a stream pointed at another host's source.
 */
interface TailTarget {
  readonly hostId: string;
  readonly source: LogSource;
}

/* ============================================================================
 * LogsTab
 * ========================================================================== */

/**
 * The `logs` child route of `/hosts/:id`: the host's log sources, the stored
 * lines of the selected source, and its live tail.
 *
 * Hooks run unconditionally at the top — the route id may be absent for one
 * render, which disables the source, host and search reads rather than skipping
 * them — and every early return below them is a state the whole tab is in.
 */
export function LogsTab(): ReactElement {
  const { id } = useParams<{ id: string }>();
  const hostId = typeof id === 'string' ? id : '';

  const sources = useLogSources(hostId);
  const host = useHost(hostId);

  const [selectedSourceId, setSelectedSourceId] = useState<number | null>(null);
  const [draftQuery, setDraftQuery] = useState('');
  const [draftLevel, setDraftLevel] = useState<LogLevelFilter>(ALL_LEVELS);
  const [draftRange, setDraftRange] = useState<TimeRange>(DEFAULT_RANGE);
  const [submittedQuery, setSubmittedQuery] = useState('');
  const [submittedLevel, setSubmittedLevel] = useState<LogLevelFilter>(ALL_LEVELS);
  // The range the submitted window was measured from: the ISO bounds in
  // `searchWindow` are what the request carries, and this is the option the
  // zero-result sentence names them by.
  const [submittedRange, setSubmittedRange] = useState<TimeRange>(DEFAULT_RANGE);
  // The window is frozen at submit rather than at render: a window that moved
  // with the clock would change the query key under the operator and throw away
  // the cursor they are paging through (the fleet Logs page makes the same call).
  const [searchWindow, setSearchWindow] = useState<LogWindow>(() =>
    rangeToWindow(DEFAULT_RANGE, Date.now()),
  );
  const [paging, setPaging] = useState<PagingState | null>(null);
  // The tail's picker value and the source its stream follows. Both start
  // empty: opening the tab mints no ticket and opens no socket, and only the
  // operator's Start begins a stream (plan 0.7.5).
  const [tailPick, setTailPick] = useState('');
  const [tailTarget, setTailTarget] = useState<TailTarget | null>(null);

  const sourceRows = sources.data ?? EMPTY_SOURCES;
  // The first source is selected as soon as the list arrives, and a selection
  // that no longer exists (a source removed by an administrator) falls back to
  // the first one; both are derived rather than written by an effect.
  const selectedSource =
    sourceRows.find((source) => source.id === selectedSourceId) ?? sourceRows[0];
  // Only an enabled source is followed by the agent, so only an enabled source
  // can be tailed: the picker offers those and nothing else.
  const enabledSources = sourceRows.filter((source) => source.enabled);
  // The picker's value: the chosen source while it is still one of this host's
  // enabled sources, and the empty value otherwise, so the select never shows
  // an option its list no longer holds.
  const selectedTailPick = enabledSources.some((source) => String(source.id) === tailPick)
    ? tailPick
    : '';
  const tailSource =
    tailTarget !== null && tailTarget.hostId === hostId ? tailTarget.source : null;

  // A source belongs to exactly one host, so a change of host ends the tail and
  // drops its pick (the fleet Logs page's own rule). The state is adjusted
  // during render rather than in an effect, guarded so the pass after the update
  // is a no-op — the repository's react-hooks rule refuses a setState in an
  // effect.
  if (tailTarget !== null && tailTarget.hostId !== hostId) {
    setTailTarget(null);
    setTailPick('');
  }

  // Paging belongs to one source, one submitted level, one submitted window and
  // one submitted query: a paging record for another scope reads as "first page,
  // nothing loaded yet".
  const scopeKey =
    selectedSource === undefined
      ? ''
      : scopeKeyFor(selectedSource.id, submittedLevel, searchWindow, submittedQuery);
  const activePaging = paging !== null && paging.scopeKey === scopeKey ? paging : null;
  const cursor = activePaging?.cursor ?? null;
  const olderEntries = activePaging?.olderEntries ?? EMPTY_ENTRIES;

  // On demand only: `useLogSearch` carries no poll, and a null parameter keeps
  // it disabled until a source is selected. The unfiltered level is left out of
  // the request entirely rather than sent as `all`, and the window travels with
  // every page so a cursor pages through the same window it started in.
  const searchParams: LogSearchParams | null =
    selectedSource === undefined
      ? null
      : {
          host_id: hostId,
          source_id: selectedSource.id,
          q: submittedQuery,
          limit: LOG_PAGE_LIMIT,
          from: searchWindow.from,
          to: searchWindow.to,
          ...(submittedLevel === ALL_LEVELS ? {} : { level: submittedLevel }),
          ...(cursor === null ? {} : { cursor }),
        };
  const search = useLogSearch(searchParams);
  // `refetch` is a stable, already-bound callback on the query result; naming
  // the two retry actions keeps every retry site a plain function call.
  const retrySources = sources.refetch;
  const retrySearch = search.refetch;

  if (hostId === '') {
    return <StateMessage kind="error" message={NO_HOST_MESSAGE} />;
  }

  if (sources.isError) {
    return (
      <div style={styles.root}>
        <StateMessage
          kind="error"
          message={errorMessage(sources.error, SOURCES_ERROR_FALLBACK)}
          onRetry={() => {
            void retrySources();
          }}
        />
      </div>
    );
  }

  if (sources.data !== undefined && sourceRows.length === 0) {
    return (
      <div style={styles.root}>
        <StateMessage kind="empty" message={NO_SOURCES_MESSAGE} />
      </div>
    );
  }

  const pageItems = search.data?.items ?? EMPTY_ENTRIES;
  const nextCursor = search.data?.next_cursor ?? null;
  const hasNextCursor = nextCursor !== null && nextCursor !== '';

  // Older pages first, then the page on screen: the API orders newest first, so
  // appending a page keeps the rows already read above the ones it brings.
  const visibleEntries = olderEntries.length === 0 ? pageItems : [...olderEntries, ...pageItems];
  const initialLoading = search.isLoading && visibleEntries.length === 0;
  // While a later page is on the wire its data is absent; the button stays in
  // place in its loading state instead of disappearing mid-request.
  const loadingOlder = cursor !== null && (search.isFetching || search.isPending);
  const hasResult = search.data !== undefined || visibleEntries.length > 0;
  // A response has arrived and it carried no lines: the tab answers with its own
  // card naming the query, level and window it searched, because `LogViewer`'s
  // generic empty line would not say which filter returned nothing (plan 0.7.5).
  const noResults = search.data !== undefined && visibleEntries.length === 0;
  const showZeroResults = !initialLoading && noResults;
  // A failed read shows its error, and keeps any lines already visible — the
  // tab never replaces the page on screen with a blank viewer.
  const showViewer =
    !initialLoading && !noResults && (!search.isError || visibleEntries.length > 0);
  const showLoadOlder = hasNextCursor || loadingOlder;
  // Whether the search on screen filters anything out, which is what the empty
  // result's Clear search action resets.
  const searchNarrowed = submittedQuery !== '' || submittedLevel !== ALL_LEVELS;

  // The viewer's host column carries the host's display name instead of the
  // host_id `toLogViewerRows` maps through; before the host read settles the
  // identifier is kept so the lines stay attributable.
  const hostName = host.data?.host.name;
  const viewerRows: LogViewerRow[] = toLogViewerRows(visibleEntries).map((row) =>
    row.kind === 'dropped' || hostName === undefined || hostName === ''
      ? row
      : { ...row, host: hostName },
  );

  const handleSelectSource = (source: LogSource): void => {
    setSelectedSourceId(source.id);
    setPaging(null);
  };

  const handleQueryChange = (event: ChangeEvent<HTMLInputElement>): void => {
    setDraftQuery(event.target.value);
  };

  const handleLevelChange = (event: ChangeEvent<HTMLSelectElement>): void => {
    const nextLevel = parseLevelFilter(event.target.value);
    if (nextLevel === null) {
      return;
    }
    setDraftLevel(nextLevel);
  };

  const handleRangeChange = (event: ChangeEvent<HTMLSelectElement>): void => {
    const nextRange = parseTimeRange(event.target.value);
    if (nextRange === null) {
      return;
    }
    setDraftRange(nextRange);
  };

  const handleSearch = (event: FormEvent<HTMLFormElement>): void => {
    event.preventDefault();
    if (selectedSource === undefined) {
      return;
    }
    const nextQuery = draftQuery.trim();
    const nextWindow = rangeToWindow(draftRange, Date.now());
    const nextScopeKey = scopeKeyFor(selectedSource.id, draftLevel, nextWindow, nextQuery);
    // Submitting the same first-page search again changes no key, so the read is
    // refreshed explicitly; any other submission changes the key and refetches.
    const refreshInPlace = nextScopeKey === scopeKey && cursor === null;
    setDraftQuery(nextQuery);
    setSubmittedQuery(nextQuery);
    setSubmittedLevel(draftLevel);
    setSubmittedRange(draftRange);
    setSearchWindow(nextWindow);
    setPaging(null);
    if (refreshInPlace) {
      void retrySearch();
    }
  };

  /**
   * Resets a narrowed search from the empty result: the draft and the submitted
   * query, level and window all return to the unfiltered last hour, paging is
   * cleared and the read follows. The refresh shape is `handleSearch`'s own, so
   * a clear whose request the query key already names is still a real read.
   */
  const handleClearSearch = (): void => {
    if (selectedSource === undefined) {
      return;
    }
    const nextWindow = rangeToWindow(DEFAULT_RANGE, Date.now());
    const nextScopeKey = scopeKeyFor(selectedSource.id, ALL_LEVELS, nextWindow, '');
    const refreshInPlace = nextScopeKey === scopeKey && cursor === null;
    setDraftQuery('');
    setDraftLevel(ALL_LEVELS);
    setDraftRange(DEFAULT_RANGE);
    setSubmittedQuery('');
    setSubmittedLevel(ALL_LEVELS);
    setSubmittedRange(DEFAULT_RANGE);
    setSearchWindow(nextWindow);
    setPaging(null);
    if (refreshInPlace) {
      void retrySearch();
    }
  };

  const handleLoadOlder = (): void => {
    if (selectedSource === undefined || !hasNextCursor) {
      return;
    }
    setPaging({
      scopeKey,
      cursor: nextCursor,
      olderEntries: [...olderEntries, ...pageItems],
    });
  };

  const handleTailPickChange = (event: ChangeEvent<HTMLSelectElement>): void => {
    const nextPick = event.target.value;
    setTailPick(nextPick);
    if (tailTarget === null) {
      return;
    }
    // While a stream runs the picker names what it follows: a change of source
    // remounts the panel on the new one, so it never shows the previous
    // source's buffer under a new label (the fleet Logs page's own rule).
    const nextSource = enabledSources.find((source) => String(source.id) === nextPick);
    setTailTarget(nextSource === undefined ? null : { hostId, source: nextSource });
  };

  const handleStartTail = (): void => {
    const picked = enabledSources.find((source) => String(source.id) === selectedTailPick);
    if (picked === undefined) {
      return;
    }
    setTailTarget({ hostId, source: picked });
  };

  /** Stops the stream; the pick stays chosen so Start can resume the same source. */
  const handleStopTail = (): void => {
    setTailTarget(null);
  };

  // Why Start is unavailable, in the order the operator has to satisfy it. The
  // Button primitive wires the reason to `aria-describedby`, so a disabled
  // Start never reads as a dead control. A running tail needs no reason of its
  // own: the Stop action in the card's header and the panel's status line carry
  // that state.
  let startTailReason: string | undefined;
  if (tailSource === null) {
    if (enabledSources.length === 0) {
      startTailReason = TAIL_REASON_NO_ENABLED_SOURCES;
    } else if (selectedTailPick === '') {
      startTailReason = TAIL_REASON_NO_SOURCE;
    }
  }

  const tailStopAction =
    tailSource === null ? undefined : (
      <Button variant="secondary" size="sm" onClick={handleStopTail}>
        {STOP_TAIL_LABEL}
      </Button>
    );

  return (
    <div style={styles.root}>
      <Card title={SOURCES_TITLE} footer={SOURCES_FOOTER}>
        <Table<LogSource>
          columns={SOURCE_COLUMNS}
          rows={sourceRows}
          rowKey={(source) => String(source.id)}
          loading={sources.isPending}
          onRowClick={handleSelectSource}
          caption={SOURCES_CAPTION}
          /* The card heading already names the table; the caption is its accessible name. */
          showCaption={false}
          empty={NO_SOURCES_MESSAGE}
        />
      </Card>
      {selectedSource === undefined ? null : (
        <>
          <Card title={`Stored lines — ${selectedSource.name}`}>
            <div style={styles.body}>
              <form style={styles.searchForm} onSubmit={handleSearch}>
                <div style={styles.searchField}>
                  <Field label={SEARCH_LABEL}>
                    <TextInput
                      type="search"
                      className="fv-logs-search-input"
                      value={draftQuery}
                      onChange={handleQueryChange}
                      placeholder={SEARCH_PLACEHOLDER}
                      autoComplete="off"
                      spellCheck={false}
                    />
                  </Field>
                </div>
                <div style={styles.filterField}>
                  <Field label={LEVEL_LABEL}>
                    <Select name="level" value={draftLevel} onChange={handleLevelChange}>
                      {LOG_LEVEL_OPTIONS.map((option) => (
                        <option key={option.value} value={option.value}>
                          {option.label}
                        </option>
                      ))}
                    </Select>
                  </Field>
                </div>
                <div style={styles.filterField}>
                  <Field label={WINDOW_LABEL}>
                    <Select name="range" value={draftRange} onChange={handleRangeChange}>
                      {RANGE_OPTIONS.map((option) => (
                        <option key={option.value} value={option.value}>
                          {option.label}
                        </option>
                      ))}
                    </Select>
                  </Field>
                </div>
                {/*
                  `md` (the default) rather than the dense `sm`: the `Field`
                  controls beside it are 39 px tall and a `sm` button stands only
                  25.5 px, so it read as a misaligned stub against them. Drop
                  `size` and the tab keeps the full-size control, bottom-aligned
                  with the inputs by `searchForm`.
                */}
                <Button type="submit" variant="primary">
                  {SEARCH_BUTTON}
                </Button>
              </form>
              {hasResult || showLoadOlder ? (
                <div style={styles.metaRow}>
                  {hasResult ? (
                    <span data-testid="logs-result-count" style={styles.count}>
                      {lineCountLabel(visibleEntries.length)}
                    </span>
                  ) : null}
                  {showLoadOlder ? (
                    <Button
                      variant="secondary"
                      size="sm"
                      loading={loadingOlder}
                      onClick={handleLoadOlder}
                    >
                      {LOAD_OLDER_LABEL}
                    </Button>
                  ) : null}
                </div>
              ) : null}
              {search.isError ? (
                <StateMessage
                  kind="error"
                  message={errorMessage(search.error, SEARCH_ERROR_FALLBACK)}
                  onRetry={() => {
                    void retrySearch();
                  }}
                />
              ) : initialLoading ? (
                <StateMessage kind="loading" message={SEARCH_LOADING_MESSAGE} />
              ) : null}
            </div>
          </Card>
          {showZeroResults ? (
            // `LogViewer`'s generic "No lines yet" would not name the filter
            // that returned nothing, so the empty answer is the tab's own card
            // under the viewer's heading, with a way back to the unfiltered
            // window when the search was narrowed.
            <Card title={LOG_OUTPUT_TITLE}>
              <StateMessage
                kind="empty"
                message={zeroResultMessage(
                  selectedSource.name,
                  submittedQuery,
                  submittedLevel,
                  submittedRange,
                )}
              >
                {searchNarrowed ? (
                  <Button variant="secondary" size="sm" onClick={handleClearSearch}>
                    {CLEAR_SEARCH_LABEL}
                  </Button>
                ) : null}
              </StateMessage>
            </Card>
          ) : null}
          {showViewer ? (
            // `LogViewer` renders its own Card ("Log output"), so this tab wraps
            // it in no second card and adds none.
            <LogViewer
              lines={viewerRows}
              follow={false}
              onSearch={submittedQuery === '' ? undefined : { query: submittedQuery }}
            />
          ) : null}
          <Card title={TAIL_TITLE} actions={tailStopAction}>
            <div style={styles.body}>
              <p style={styles.prose}>{TAIL_LEDE}</p>
              {/*
                The tail's controls sit behind the operator gate (plan 0.7.3,
                0.7.5): a viewer reads why they may not start a stream instead of
                facing a dead control, and mounts nothing that could mint a
                ticket or open a socket. `LiveTailPanel` keeps its own gate as
                well, so the refusal is structural at both layers.
              */}
              <RoleGate required="operator">
                <Field label={TAIL_SOURCE_LABEL}>
                  <Select
                    name="tail-source"
                    value={selectedTailPick}
                    onChange={handleTailPickChange}
                    disabled={enabledSources.length === 0}
                  >
                    <option value="">{TAIL_SOURCE_PLACEHOLDER}</option>
                    {enabledSources.map((source) => (
                      <option key={source.id} value={String(source.id)}>
                        {source.name}
                      </option>
                    ))}
                  </Select>
                </Field>
                <div style={styles.tailActions}>
                  <Button
                    variant="secondary"
                    onClick={handleStartTail}
                    disabled={tailSource !== null}
                    disabledReason={startTailReason}
                  >
                    {START_TAIL_LABEL}
                  </Button>
                </div>
                {tailSource === null ? (
                  <StateMessage
                    kind="empty"
                    message={
                      enabledSources.length === 0 ? TAIL_NO_ENABLED_MESSAGE : TAIL_IDLE_MESSAGE
                    }
                  />
                ) : null}
              </RoleGate>
            </div>
          </Card>
          {tailSource === null ? null : (
            // The panel sits beside the card rather than inside it: it renders
            // `LogViewer`, which is a panel of its own (plan 0.6.2), and a card
            // inside a card would give the stream a second frame. The key makes
            // a source change a remount, so a new source never inherits the
            // previous one's buffer, pause state or stop reason.
            <LiveTailPanel
              key={`${hostId}:${String(tailSource.id)}`}
              hostId={hostId}
              sourceId={String(tailSource.id)}
              sourceName={tailSource.name}
            />
          )}
        </>
      )}
    </div>
  );
}

/**
 * Default export alongside the named one: the folder's modules are named
 * exports, and a default import resolves to the same component.
 */
export default LogsTab;

