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
 * Three rules shape the screen:
 *
 * - **This tab does not administer log sources.** Creating, re-pathing,
 *   enabling or disabling a source is an administrator action on the guarded
 *   admin surface (plan 0.7.3 requires `admin`); the agent follows only paths
 *   an administrator configured (plan 0.9.2). This tab lists the sources and
 *   says they are administrator-configured: it renders no create, edit or
 *   toggle control and no action column.
 * - **Every state is visible (plan 0.7.5).** Sources loading is the table's
 *   own loading state, a failed read is an error with a retry, an empty source
 *   list explains why nothing is followed, a disabled source says no new lines
 *   are collected while its stored lines stay searchable, and a viewer reads
 *   the role reason the tail's gate renders instead of a dead panel.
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
 *   `LogViewer`'s — its card, its bounded window, its empty state — and its
 *   `host` column carries this host's display name rather than the identifier.
 *
 * Styling obeys the design-layer contract (plan 0.6.5): every colour, spacing
 * and font value comes from `theme.ts`, paths and result counts use the
 * monospace token, and every control is a `Field`, `Button`, `Table`, `Card`
 * or `StateMessage` primitive.
 */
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
 * What stands in for the live tail when the selected source is disabled: the
 * agent is not following the file, so there are no new lines to stream, and the
 * stored lines above remain searchable.
 */
const DISABLED_SOURCE_MESSAGE =
  'This source is disabled, so no new lines are being collected. Stored lines remain searchable.';

/** Labels of the stored-lines search form. */
const SEARCH_LABEL = 'Search stored lines';
const SEARCH_PLACEHOLDER = 'e.g. payment-gateway timeout';
const LEVEL_LABEL = 'Level';
const WINDOW_LABEL = 'Window';
const SEARCH_BUTTON = 'Search';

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
 * Page size the search requests: `GET /logs` clamps `limit` to 1-500, so 500
 * is the largest page the backend serves (plan 0.7.3).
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
  /** The search form: the field grows, the submit button sits at its end. */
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
  // The window is frozen at submit rather than at render: a window that moved
  // with the clock would change the query key under the operator and throw away
  // the cursor they are paging through (the fleet Logs page makes the same call).
  const [searchWindow, setSearchWindow] = useState<LogWindow>(() =>
    rangeToWindow(DEFAULT_RANGE, Date.now()),
  );
  const [paging, setPaging] = useState<PagingState | null>(null);

  const sourceRows = sources.data ?? EMPTY_SOURCES;
  // The first source is selected as soon as the list arrives, and a selection
  // that no longer exists (a source removed by an administrator) falls back to
  // the first one; both are derived rather than written by an effect.
  const selectedSource =
    sourceRows.find((source) => source.id === selectedSourceId) ?? sourceRows[0];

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
  // A failed read shows its error, and keeps any lines already visible — the
  // tab never replaces the page on screen with a blank viewer.
  const showViewer = !initialLoading && (!search.isError || visibleEntries.length > 0);
  const showLoadOlder = hasNextCursor || loadingOlder;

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
                <Button type="submit" variant="primary" size="sm">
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
          {showViewer ? (
            // `LogViewer` renders its own Card ("Log output") and its own empty
            // state, so this tab wraps it in no second card and adds none.
            <LogViewer
              lines={viewerRows}
              follow={false}
              onSearch={submittedQuery === '' ? undefined : { query: submittedQuery }}
            />
          ) : null}
          <Card title={TAIL_TITLE}>
            {selectedSource.enabled ? (
              // `LiveTailPanel` owns its own `RoleGate required="operator"` and
              // its ticket, socket and buffer, so a viewer mounts nothing that
              // could open a stream and this tab adds no gate of its own.
              <LiveTailPanel
                key={String(selectedSource.id)}
                hostId={hostId}
                sourceId={String(selectedSource.id)}
                sourceName={selectedSource.name}
              />
            ) : (
              <StateMessage kind="empty" message={DISABLED_SOURCE_MESSAGE} />
            )}
          </Card>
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

