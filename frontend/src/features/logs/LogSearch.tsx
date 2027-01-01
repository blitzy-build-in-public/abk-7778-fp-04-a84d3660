/**
 * LogSearch — the filtered, cursor-paged log search panel (AAP 0.6.2, 0.7.3,
 * 0.7.5, 0.11.1).
 *
 * The fleet-wide Logs screen is the page that owns the `GET /logs` query: it
 * turns the chosen window into `from`/`to` with `rangeToWindow`, calls
 * `useLogSearch`, and keeps the cursor history that paging pops from. This
 * component is the presentational half — the filter form, the result chrome,
 * the pager and the results table — so it fetches nothing, holds no timer and
 * carries no result of its own: for the same props it renders the same tree
 * (AAP 0.14.2), which is what lets the screen be exercised without a network.
 *
 * Four decisions shape this file:
 *
 * - **Draft versus submitted filters.** What the operator is editing lives in
 *   `draft` and nothing is requested until the form is submitted; submitting
 *   hands the trimmed draft to `onSubmit` and lets the page own the filters.
 *   The draft resets whenever the submitted filters change from outside —
 *   compared field by field, never by object identity, because the page may
 *   build a fresh `filters` object on every render and an identity check would
 *   wipe what is being typed.
 * - **The cursor is opaque.** `next_cursor` is the token the API issued for
 *   the `(ts, id)` of the last row (AAP 0.7.2) and is handed back verbatim:
 *   never parsed, never built here, and an empty token is never sent as a
 *   page request. `Older results` waits while a page request is in flight:
 *   the page then still holds the previous page in `result` (its own
 *   `keepPrevious`), whose `next_cursor` is the cursor that request already
 *   carries, so offering it would push the same cursor twice.
 * - **Counts are per page, never fleet-wide.** `GET /logs` answers with one
 *   page and no aggregates, so the per-host, per-source and per-level counts
 *   are derived from the items of the current response alone and labelled "In
 *   this page" so they cannot be misread as totals for the window. That is also
 *   why the level distribution (AAP 0.7.5) is a count line rather than a chart:
 *   this screen has no histogram or aggregation chart (AAP 0.9.2).
 * - **Host identity is resolved, not assumed.** A `LogEntry` carries `host_id`
 *   and no display name, so the Host column and the per-host counts resolve
 *   the identifier through the `hosts` prop and fall back to the raw id when
 *   the fleet list does not carry it. The column renders that name as a link to
 *   `/hosts/{id}` — the screen's "open the host" action (AAP 0.7.5) — except for
 *   a blank id, which names no host and stays inert text.
 *
 * The results table is bounded and responds to the space it is given. It is
 * capped at nine steps of the spacing scale (`RESULTS_MAX_HEIGHT`), so the table
 * primitive scrolls the rows under a sticky header instead of stretching the
 * document and burying the Live tail card; and its wrapper is measured with a
 * `ResizeObserver` so a box narrower than `LOG_RESULTS_COMPACT_BREAKPOINT_PX`
 * gets one stacked `Log line` column — metadata above message — instead of a
 * five-column table whose MESSAGE column sits off-screen behind a horizontal
 * scroll. An unmeasured box stays wide, so the first paint renders the
 * five-column table unchanged.
 *
 * Every state a surface without content can be in has a message rather than a
 * blank panel (AAP 0.7.5): a loading table before the first response, the
 * retained table under a `Loading page…` status line while another page
 * loads, an empty answer that reads as an answer and never as an error, and
 * an error panel that keeps the previous page visible with a retry beside it.
 *
 * Styling obeys the design-layer contract (AAP 0.6.5): every colour, length
 * and font comes from `theme.ts`, every control is one of the `Field`
 * primitives and every button is `Button`, and the global `:focus-visible`
 * ring in `styles/tokens.css` stays the focus indicator.
 */
import { Fragment, useEffect, useId, useRef, useState } from 'react';
import type { ChangeEvent, CSSProperties, FormEvent, ReactElement } from 'react';
import { Link } from 'react-router';

import type { ApiRequestError } from '../../api/client';
import type { HostSummary, LogEntry, LogSearchResponse, LogSource } from '../../api/types';
import { StatusBadge } from '../../components/ui/Badge';
import { Button } from '../../components/ui/Button';
import { Card } from '../../components/ui/Card';
import { Field, Select, TextInput } from '../../components/ui/Field';
import { StateMessage } from '../../components/ui/StateMessage';
import { Table } from '../../components/ui/Table';
import type { TableColumn } from '../../components/ui/Table';
import { DEFAULT_RANGE, RANGE_OPTIONS } from '../../hooks/useMetricRange';
import type { TimeRange } from '../../hooks/useMetricRange';
import { colors, fonts, fontSizes, lineHeight, space, spacePx } from '../../theme';
import { formatLogTime, logLevelColor, logLevelTone, logLineKey, renderLogMessage } from './LogViewer';

/* ============================================================================
 * The public contract — what the Logs page builds its query from
 * ========================================================================== */

/** Level filter of the form: `all` sends no `level` parameter at all. */
export type LogLevelFilter = 'all' | 'debug' | 'info' | 'warn' | 'error';

/**
 * The page sizes the form offers. Every one sits inside the `limit` window
 * `GET /logs` accepts (1-500; the route refuses a value outside it with a 422
 * naming `limit`), and 500 is that ceiling: an operator who wants a large page
 * fetches it in one request instead of paging the same volume five times. The
 * tuple is the single source of the offered set, so the select's options and
 * the request's validation cannot drift apart.
 */
export const LOG_PAGE_SIZES = [100, 250, 500] as const;

/** One of the page sizes the form offers. */
export type LogPageSize = (typeof LOG_PAGE_SIZES)[number];

/**
 * Page size the screen requests until the operator chooses another: the
 * `GET /logs` default (`limit=100`, bounded to 1-500 by the route). The
 * server decides whether a page has a successor by returning `next_cursor`, so
 * the cursor — not a fixed size — is what bounds a search.
 */
export const LOG_PAGE_SIZE: LogPageSize = 100;

/**
 * One submitted filter set. `hostId` and `sourceId` are the empty string for
 * "any" (the option value no filter names); `q` is trimmed before it is
 * submitted.
 */
export interface LogSearchFilters {
  /** Host ULID, or `''` for all hosts. */
  hostId: string;
  /** `log_sources.id` as a string, or `''` for all sources. */
  sourceId: string;
  level: LogLevelFilter;
  range: TimeRange;
  /** Free-text query, trimmed on submit. */
  q: string;
  /**
   * Rows requested for a page: one of the sizes the form offers, so a request
   * never asks `GET /logs` for a limit the operator could not choose.
   */
  limit: LogPageSize;
}

/** The unfiltered search: every host, newest retained lines, last hour. */
export const DEFAULT_LOG_SEARCH_FILTERS: LogSearchFilters = {
  hostId: '',
  sourceId: '',
  level: 'all',
  range: DEFAULT_RANGE,
  q: '',
  limit: LOG_PAGE_SIZE,
};

/** The level choices, in the order `log_entries.level` stores them. */
export const LOG_LEVEL_OPTIONS: readonly { value: LogLevelFilter; label: string }[] = [
  { value: 'all', label: 'All levels' },
  { value: 'debug', label: 'Debug' },
  { value: 'info', label: 'Info' },
  { value: 'warn', label: 'Warning' },
  { value: 'error', label: 'Error' },
];

/**
 * The longest query the form submits. A free-text term longer than this is
 * almost always a paste of a log line rather than a search, so it is refused
 * with a message beside the field instead of being sent.
 */
export const LOG_QUERY_MAX_LENGTH = 200;

/**
 * Props of {@link LogSearch}. The page owns every value and every handler; the
 * four handlers are declared as function-typed properties rather than method
 * shorthands, the way every other primitive in the tree declares its
 * callbacks, so destructuring them off the props object is not an unbound
 * method reference.
 */
export interface LogSearchProps {
  /** The submitted filters the current result was fetched with. */
  filters: LogSearchFilters;
  /** A submitted filter set, with `q` already trimmed. */
  onSubmit: (filters: LogSearchFilters) => void;
  /** Fleet list used to resolve `host_id` to a display name. */
  hosts: readonly HostSummary[];
  /** The fleet list is loading for the first time. */
  hostsLoading?: boolean;
  /** Sources of the selected host only; ignored while no host is chosen. */
  sources: readonly LogSource[];
  /** The source list of the selected host is loading. */
  sourcesLoading?: boolean;
  /** The current page, or `null` before the first response. */
  result: LogSearchResponse | null;
  /** A page request is in flight. */
  searching: boolean;
  /** The last page request failed; a retained `result` stays visible. */
  error: ApiRequestError | null;
  /** Issues the same page request again. */
  onRetry: () => void;
  /** 1-based page number of `result`, for the pager label. */
  page: number;
  /** The page has a cursor to pop, so `Newer results` is available. */
  canGoBack: boolean;
  /** Receives the opaque `next_cursor` of the page on screen. */
  onNextPage: (nextCursor: string) => void;
  /** Pops the cursor stack and refetches the previous page. */
  onPreviousPage: () => void;
  /**
   * Receives the host the Host select names as the operator edits the draft,
   * before any submit. The page's live tail card loads the SUBMITTED host's
   * sources, so it needs a host picked in the form but not yet submitted told
   * apart from no host at all: it then asks for the Search that loads this
   * host's sources instead of claiming none is chosen.
   */
  onDraftHostIdChange?: (hostId: string) => void;
}

/* ============================================================================
 * Wording — the sentences the states render
 * ========================================================================== */

const MESSAGE_QUERY_TOO_LONG = `Enter ${String(LOG_QUERY_MAX_LENGTH)} characters or fewer.`;
const MESSAGE_EMPTY_RESULT = 'No log lines match this query';
const MESSAGE_IDLE = 'Choose Search to read the most recent retained lines.';
const MESSAGE_LOADING_PAGE = 'Loading page…';
const MESSAGE_MORE_RESULTS = 'More results match this query';
const MESSAGE_ERROR_FALLBACK = 'The log search failed and the server reported no reason.';
const MESSAGE_HOSTS_LOADING = 'Loading hosts…';
const MESSAGE_HOSTS_EMPTY = 'No hosts are registered yet.';
const MESSAGE_SOURCE_NEEDS_HOST = 'Select a host to filter by source';
const MESSAGE_SOURCES_LOADING = 'Loading sources…';
const MESSAGE_SOURCES_EMPTY = 'This host has no log sources.';
const MESSAGE_SOURCES_PENDING = "Choose Search to load this host's sources.";

const ALL_HOSTS_LABEL = 'All hosts';
const ALL_SOURCES_LABEL = 'All sources';

const QUERY_HINT =
  'Words are matched as full text; quoted phrases, a leading - to exclude and or between terms are understood. Up to 200 characters.';

/** The fallback for a value the row carries as empty text. */
const UNKNOWN = 'unknown';

/** The separator between the entries of one per-page count line. */
const COUNT_SEPARATOR = ' · ';

/** The lead-in of the per-level count line, beside the host and source lines. */
const LEVEL_COUNTS_PREFIX = 'By level, in this page: ';

/* ============================================================================
 * Pure helpers — filters, counts, labels
 * ========================================================================== */

/**
 * Field-by-field equality of two filter sets. The page may pass a fresh object
 * with the same values on every render, and an identity comparison would reset
 * the draft (and wipe what is being typed) each time it did.
 */
function sameFilters(left: LogSearchFilters, right: LogSearchFilters): boolean {
  return (
    left.hostId === right.hostId &&
    left.sourceId === right.sourceId &&
    left.level === right.level &&
    left.range === right.range &&
    left.q === right.q &&
    left.limit === right.limit
  );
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

/**
 * The page size a select value names, or `null` for a value the form does not
 * offer. The select carries every number as text, so the offered sizes are
 * compared in that form rather than the value being coerced to a number: a
 * value that is not one of them is refused instead of sent to `GET /logs`.
 */
function parsePageSize(value: string): LogPageSize | null {
  for (const size of LOG_PAGE_SIZES) {
    if (String(size) === value) {
      return size;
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
 * The host name for a `host_id`: from the fleet list when it carries the host,
 * otherwise the identifier itself. A deleted host, or one whose fleet list is
 * still loading, keeps its lines attributable rather than showing a blank.
 */
function resolveHostName(hostId: string, hostNames: ReadonlyMap<string, string>): string {
  const name = hostNames.get(hostId);
  if (name !== undefined && name.trim() !== '') {
    return name;
  }
  return hostId.trim() === '' ? UNKNOWN : hostId;
}

/**
 * The host a result row names: the resolved display name as a link to
 * `/hosts/{id}` — the screen's "open the host" action (AAP 0.7.5) — except for
 * a blank id, which names no host and stays inert text. A link rather than a row
 * click handler because an anchor is natively focusable and answers Enter,
 * which is this cell's keyboard path (AAP 0.6.5); `Link` comes from
 * `react-router` — `react-router-dom` is not a dependency (plan 0.2.3). The
 * wide Host column and the compact line's metadata row draw the same node,
 * each passing the styles its own layout needs.
 */
function renderHost(
  row: LogEntry,
  hostNames: ReadonlyMap<string, string>,
  linkStyle: CSSProperties,
  textStyle: CSSProperties,
): ReactElement {
  const label = resolveHostName(row.host_id, hostNames);
  // A blank id resolves to `unknown` and `/hosts/` names no host, so a row
  // without one stays inert text instead of a link to nowhere.
  if (row.host_id.trim() === '') {
    return <span style={textStyle}>{label}</span>;
  }
  return (
    <Link to={`/hosts/${encodeURIComponent(row.host_id)}`} style={linkStyle}>
      {label}
    </Link>
  );
}

/** A row's source name, with a blank rendered as `unknown` rather than as nothing. */
function sourceLabel(source: string): string {
  return source.trim() === '' ? UNKNOWN : source;
}

/** A row's level word, with a blank rendered as `unknown` rather than as nothing. */
function levelLabel(level: string): string {
  return level.trim() === '' ? UNKNOWN : level;
}

/** One entry of a per-page count line: a host, source or level and how many rows it owns. */
interface CountEntry {
  readonly label: string;
  readonly count: number;
}

interface PageCounts {
  readonly hosts: readonly CountEntry[];
  readonly sources: readonly CountEntry[];
  readonly levels: readonly CountEntry[];
}

const NO_COUNTS: PageCounts = { hosts: [], sources: [], levels: [] };

/**
 * Counts the current page's rows per host, per source and per level. Only the
 * items of the response on screen are folded in — the API returns no aggregates
 * (AAP 0.7.3) — so the numbers describe this page and nothing wider.
 *
 * The host tally is keyed by `host_id` before the label is resolved, so two
 * hosts can never be merged by a shared display name; the level tally is keyed
 * by the normalised label, so a level spelled in another case lands in the one
 * entry its tone names and a blank level is counted as `unknown`. The rows of
 * each tally come back ordered by count (largest first) then by label, which
 * makes the line independent of the order the rows arrived in.
 */
function buildPageCounts(
  result: LogSearchResponse | null,
  hostNames: ReadonlyMap<string, string>,
): PageCounts {
  if (result === null || result.items.length === 0) {
    return NO_COUNTS;
  }
  const hostTotals = new Map<string, { label: string; count: number }>();
  const sourceTotals = new Map<string, number>();
  const levelTotals = new Map<string, number>();
  for (const item of result.items) {
    const known = hostTotals.get(item.host_id);
    if (known === undefined) {
      hostTotals.set(item.host_id, {
        label: resolveHostName(item.host_id, hostNames),
        count: 1,
      });
    } else {
      known.count += 1;
    }
    sourceTotals.set(item.source, (sourceTotals.get(item.source) ?? 0) + 1);
    const level = levelLabel(item.level).toLowerCase();
    levelTotals.set(level, (levelTotals.get(level) ?? 0) + 1);
  }
  return {
    hosts: [...hostTotals.values()].sort(byCountThenLabel),
    sources: [...sourceTotals.entries()]
      .map(([source, count]) => ({ label: sourceLabel(source), count }))
      .sort(byCountThenLabel),
    levels: [...levelTotals.entries()]
      .map(([level, count]) => ({ label: level, count }))
      .sort(byCountThenLabel),
  };
}

/** Largest count first, then by label, so equal inputs always render one order. */
function byCountThenLabel(left: CountEntry, right: CountEntry): number {
  if (left.count !== right.count) {
    return right.count - left.count;
  }
  if (left.label < right.label) {
    return -1;
  }
  if (left.label > right.label) {
    return 1;
  }
  return 0;
}

/** `web-1 4 · web-2 2`. */
function describeCounts(entries: readonly CountEntry[]): string {
  return entries.map((entry) => `${entry.label} ${String(entry.count)}`).join(COUNT_SEPARATOR);
}

/**
 * The same `error 2 · info 1` wording for the level tally, each entry painted
 * in its level's tone so the distribution reads like the level column does. The
 * colour comes from `logLevelColor`, which returns theme tokens only (AAP
 * 0.6.5); the separators stay plain text in the muted span around them.
 */
function levelCountNodes(entries: readonly CountEntry[]): ReactElement[] {
  return entries.map((entry, index) => (
    <Fragment key={entry.label}>
      {index === 0 ? null : COUNT_SEPARATOR}
      <span style={{ color: logLevelColor(entry.label) }}>
        {`${entry.label} ${String(entry.count)}`}
      </span>
    </Fragment>
  ));
}

/** `1 line` / `6 lines`. */
function lineCountLabel(count: number): string {
  return `${String(count)} ${count === 1 ? 'line' : 'lines'}`;
}

/**
 * The sentence an error panel shows. A `429` names the wait the server asked
 * for, which is what makes the message actionable instead of merely red; any
 * other failure is the envelope's own message.
 */
function describeError(error: ApiRequestError): string {
  const message = error.message.trim();
  const base = message === '' ? MESSAGE_ERROR_FALLBACK : message;
  if (error.status !== 429) {
    return base;
  }
  // The envelope's message is its own sentence and not always punctuated, so
  // the wait the server asked for is joined as a sentence of its own rather
  // than running into the server's words.
  const sentence = endsWithSentencePunctuation(base) ? base : `${base}.`;
  const seconds = error.retryAfterSeconds;
  if (seconds === null) {
    return `${sentence} Try again shortly.`;
  }
  return `${sentence} Try again in ${String(seconds)} ${seconds === 1 ? 'second' : 'seconds'}.`;
}

/** True when the text already closes a sentence, so nothing has to add a stop. */
function endsWithSentencePunctuation(text: string): boolean {
  return text.endsWith('.') || text.endsWith('!') || text.endsWith('?');
}

/** One `<option>` of a filter select: the value is the filter's own string. */
interface SelectOption {
  readonly value: string;
  readonly label: string;
}

/**
 * Host options in the order the fleet list gave them. A selected id the list
 * does not carry — a host whose list is still loading, or one deleted while the
 * filter names it — keeps an option of its own, because dropping it would leave
 * the select displaying a value none of its options names.
 */
function buildHostOptions(hosts: readonly HostSummary[], selected: string): SelectOption[] {
  const options: SelectOption[] = hosts.map((host) => ({
    value: host.id,
    label: host.name.trim() === '' ? host.id : host.name,
  }));
  if (selected !== '' && !options.some((option) => option.value === selected)) {
    options.push({ value: selected, label: selected });
  }
  return options;
}

/** Source options of the selected host, under the same rule as the host options. */
function buildSourceOptions(sources: readonly LogSource[], selected: string): SelectOption[] {
  const options: SelectOption[] = sources.map((source) => ({
    value: String(source.id),
    label: source.name.trim() === '' ? String(source.id) : source.name,
  }));
  if (selected !== '' && !options.some((option) => option.value === selected)) {
    options.push({ value: selected, label: selected });
  }
  return options;
}

/* ============================================================================
 * Styles — theme.ts tokens only (AAP 0.6.5)
 * ========================================================================== */

/** Stacks the form, the state panels, the chrome and the table, `space[4]` apart. */
const BODY_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[4],
  minWidth: 0,
};

/**
 * The box the results observer measures: rendered whether or not a table is in
 * it, so the observer always has a live element to watch across the
 * error-without-answer state, and `minWidth: 0` lets it shrink below the
 * table's content width as a flex child of the card.
 */
const RESULTS_WRAPPER_STYLE: CSSProperties = {
  minWidth: 0,
};

const FORM_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[3],
  minWidth: 0,
};

/**
 * The five select filters wrap onto as many columns as the panel holds: each
 * field asks for three spacing eighths (192px) and shrinks to its column, so a
 * narrow panel stacks them and a wide one lays them side by side without a
 * breakpoint of its own. The query field sits outside this grid on its own
 * full-width row — spanning a track grid would have kept an empty sixth column
 * open on the right of these five.
 *
 * `alignItems: start` is what keeps the controls aligned: a field carrying a
 * hint (Source, once a host is chosen) is taller than its neighbours, and
 * bottom-aligning the cells would lift its label and its select above theirs.
 */
const FILTERS_STYLE: CSSProperties = {
  display: 'grid',
  gridTemplateColumns: `repeat(auto-fit, minmax(calc(${space[8]} * 3), 1fr))`,
  gap: space[3],
  alignItems: 'start',
  minWidth: 0,
};

const ACTIONS_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  gap: space[2],
};

const STATUS_STYLE: CSSProperties = {
  margin: 0,
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
};

/** Page label, row count, counts and the "more results" note: one muted line, pager trailing. */
const CHROME_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  gap: space[3],
  minWidth: 0,
};

const SUMMARY_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  gap: space[2],
  minWidth: 0,
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.normal,
};

const SUMMARY_ITEM_STYLE: CSSProperties = {
  whiteSpace: 'nowrap',
  maxWidth: '100%',
};

const PAGER_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  gap: space[2],
  marginInlineStart: 'auto',
};

/* ============================================================================
 * Table cell styles
 * ========================================================================== */

const TIME_CELL_STYLE: CSSProperties = {
  color: colors.textMuted,
  whiteSpace: 'nowrap',
  fontVariantNumeric: 'tabular-nums',
};

const HOST_CELL_STYLE: CSSProperties = {
  color: colors.text,
  overflowWrap: 'break-word',
};

/**
 * A host that names a real id is an anchor, so it is left without a colour of
 * its own: the global `a` rule in `styles/tokens.css` paints it with
 * `--fv-color-link` and underlines it on hover and focus, the same affordance
 * the alert table's host column has. Only the wrapping is kept, so a link still
 * cannot widen the column.
 */
const HOST_LINK_STYLE: CSSProperties = {
  overflowWrap: 'break-word',
};

const SOURCE_CELL_STYLE: CSSProperties = {
  color: colors.text,
  overflowWrap: 'break-word',
};

/**
 * How many lines of a message the cell paints. The stored line is capped at
 * 64 KiB by the backend, and a single multi-kilobyte line would otherwise set
 * the height of every row on the page; clamping hides the overflow visually
 * while the DOM keeps the whole text (and `title` carries it for the pointer).
 */
const MESSAGE_CLAMP_LINES = 4;

const MESSAGE_CELL_STYLE: CSSProperties = {
  display: '-webkit-box',
  WebkitBoxOrient: 'vertical',
  WebkitLineClamp: MESSAGE_CLAMP_LINES,
  overflow: 'hidden',
  color: colors.text,
  fontFamily: fonts.mono,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.normal,
  whiteSpace: 'pre-wrap',
  overflowWrap: 'anywhere',
};

/**
 * One line of the compact results table: the metadata row above the message,
 * one spacing step apart. Below the breakpoint the five columns cannot all fit
 * a phone-width card, so each line stacks and the message takes the full cell
 * width instead of sitting off-screen behind a horizontal scroll. `minWidth: 0`
 * lets the stack shrink to the card's content width rather than to its widest
 * unbreakable child.
 */
const COMPACT_LINE_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[1],
  minWidth: 0,
};

/**
 * The metadata of a compact line — time, host, source and level badge. It wraps
 * onto as many rows as the card needs rather than widening the table, which is
 * what keeps every part of a line on screen at 375px.
 */
const COMPACT_META_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  gap: space[2],
  minWidth: 0,
};

/** A compact line's message: the wide cell's monospace clamp, on a row of its own. */
const COMPACT_MESSAGE_STYLE: CSSProperties = {
  ...MESSAGE_CELL_STYLE,
  minWidth: 0,
};

/**
 * The host link and the inert host text inside a compact metadata row: the wide
 * styles' wrapping, and able to shrink rather than widen the row.
 */
const COMPACT_HOST_LINK_STYLE: CSSProperties = {
  ...HOST_LINK_STYLE,
  minWidth: 0,
  maxWidth: '100%',
};

const COMPACT_HOST_TEXT_STYLE: CSSProperties = {
  ...HOST_CELL_STYLE,
  minWidth: 0,
  maxWidth: '100%',
};

/** A compact line's source label, able to shrink and wrap inside the metadata row. */
const COMPACT_SOURCE_STYLE: CSSProperties = {
  ...SOURCE_CELL_STYLE,
  minWidth: 0,
};

/**
 * Column widths as shares of the table. The message column takes whatever the
 * four fixed columns leave, which is where a log line belongs.
 */
const COLUMN_WIDTHS = {
  time: '16%',
  host: '14%',
  source: '14%',
  level: '10%',
} as const;

/**
 * How tall the results well grows before it scrolls inside the table primitive.
 * Nine steps of the spacing scale (576px) is the same bounded well the log
 * viewer paints a stream in, so a 100-row page scrolls under a sticky header
 * instead of stretching the document and pushing the Live tail card below it
 * out of reach.
 */
const RESULTS_MAX_HEIGHT = `calc(${space[8]} * 9)`;

/**
 * Width, in px, below which the results table folds into one stacked column.
 * Seven steps of the spacing scale (448px) is layout geometry derived from the
 * token scale: it is the narrowest box in which the five columns plus their
 * cell padding still leave the message readable, so a box narrower than that —
 * the 279px a 375px viewport leaves inside the card — gets one full-width line
 * instead of a MESSAGE column scrolled off-screen.
 */
export const LOG_RESULTS_COMPACT_BREAKPOINT_PX = spacePx[8] * 7;

/* ============================================================================
 * LogSearch
 * ========================================================================== */

/**
 * The log search panel: the filter form over `GET /logs`, its result chrome,
 * the cursor pager and the results table. Every value comes from the props —
 * the page owns the query, the cursor history and the loaded page — so this
 * component fetches nothing, polls nothing and keeps no timers (AAP 0.4.5).
 */
export function LogSearch({
  filters,
  onSubmit,
  hosts,
  hostsLoading = false,
  sources,
  sourcesLoading = false,
  result,
  searching,
  error,
  onRetry,
  page,
  canGoBack,
  onNextPage,
  onPreviousPage,
  onDraftHostIdChange,
}: LogSearchProps): ReactElement {
  const idPrefix = useId();
  const controlId = (field: string): string => `${idPrefix}-${field}`;

  /*
   * `syncedFilters` is the submitted filter set the draft was last reset to.
   * The reset runs during render rather than in an effect, which is React's
   * pattern for adjusting state when a prop changes: an effect calling
   * setState synchronously is refused by the repository's
   * `react-hooks/set-state-in-effect` rule, and AAP 0.14.2 requires ESLint to
   * pass with zero warnings. The behaviour is the one the panel needs — the
   * draft follows a filter set submitted or changed from outside — with no
   * cascading render, and the comparison is by value, so a fresh `filters`
   * object with equal fields leaves typed input untouched.
   */
  const [syncedFilters, setSyncedFilters] = useState<LogSearchFilters>(() => ({ ...filters }));
  const [draft, setDraft] = useState<LogSearchFilters>(() => ({ ...filters }));
  const [queryError, setQueryError] = useState<string | undefined>(undefined);

  if (!sameFilters(syncedFilters, filters)) {
    setSyncedFilters({ ...filters });
    setDraft({ ...filters });
    setQueryError(undefined);
  }

  /*
   * The draft host is reported upward as the select changes, not only on
   * submit: the page's live tail card loads the submitted host's sources, so it
   * tells a host the operator has only just picked apart from no host at all
   * and points at Search instead of claiming none is chosen. The effect runs on
   * a host change and on a new callback identity, never on other draft fields.
   */
  useEffect(() => {
    onDraftHostIdChange?.(draft.hostId);
  }, [draft.hostId, onDraftHostIdChange]);

  /*
   * The width of the box the results table is drawn in, measured so a narrow
   * card can fold the five columns into one stacked column. A `null` or zero
   * width — the first paint before layout, a hidden panel, an environment with
   * no ResizeObserver — stays on the wide table, so the compact layout appears
   * only once a narrow box is actually known. The observer is disconnected on
   * unmount and nothing else is left running.
   */
  const resultsRef = useRef<HTMLDivElement | null>(null);
  const [resultsWidth, setResultsWidth] = useState<number | null>(null);

  useEffect(() => {
    const container = resultsRef.current;
    if (container === null || typeof ResizeObserver === 'undefined') {
      return undefined;
    }
    const observer = new ResizeObserver((entries) => {
      const entry = entries[0];
      if (entry === undefined) {
        return;
      }
      const { width } = entry.contentRect;
      setResultsWidth((previous) => (previous === width ? previous : width));
    });
    observer.observe(container);
    return () => {
      observer.disconnect();
    };
  }, []);

  const compactResults =
    resultsWidth !== null &&
    resultsWidth > 0 &&
    resultsWidth < LOG_RESULTS_COMPACT_BREAKPOINT_PX;

  const hostNames = new Map<string, string>();
  for (const host of hosts) {
    hostNames.set(host.id, host.name);
  }

  const items: LogEntry[] = result === null ? [] : result.items;
  const counts = buildPageCounts(result, hostNames);
  const nextCursor = result?.next_cursor ?? null;
  const hasNextCursor = nextCursor !== null && nextCursor !== '';
  // `nextCursor` names a page beyond the one on screen only while that page is
  // the answer to the current request. While a page request is in flight, and
  // after one failed, `result` is the retained earlier page whose `next_cursor`
  // is the cursor that request carries: offering it would push the same cursor a
  // second time and misnumber the page on screen.
  const pageUnanswered = searching || error !== null;

  const hostOptions = buildHostOptions(hosts, draft.hostId);
  const sourceOptions = buildSourceOptions(sources, draft.sourceId);
  const sourceDisabled = draft.hostId === '';

  let hostHint: string | undefined;
  if (hosts.length === 0) {
    hostHint = hostsLoading ? MESSAGE_HOSTS_LOADING : MESSAGE_HOSTS_EMPTY;
  }

  let sourceHint: string | undefined;
  if (sourceDisabled) {
    sourceHint = MESSAGE_SOURCE_NEEDS_HOST;
  } else if (draft.hostId !== filters.hostId) {
    // `sources` is the list the page loaded for the host it last submitted, so
    // it cannot speak for a host the operator has only just chosen: the hint
    // asks for the submit that fetches this host's sources instead of
    // reporting the previous host's list as this one's answer.
    sourceHint = MESSAGE_SOURCES_PENDING;
  } else if (sources.length === 0) {
    sourceHint = sourcesLoading ? MESSAGE_SOURCES_LOADING : MESSAGE_SOURCES_EMPTY;
  }

  const handleSubmit = (event: FormEvent<HTMLFormElement>): void => {
    event.preventDefault();
    const trimmedQuery = draft.q.trim();
    if (trimmedQuery.length > LOG_QUERY_MAX_LENGTH) {
      // Refused before anything is requested: the field carries the message and
      // no page request is issued.
      setQueryError(MESSAGE_QUERY_TOO_LONG);
      return;
    }
    setQueryError(undefined);
    onSubmit({ ...draft, q: trimmedQuery });
  };

  const handleReset = (): void => {
    const defaults: LogSearchFilters = { ...DEFAULT_LOG_SEARCH_FILTERS };
    // Only the draft is reset here: `syncedFilters` keeps tracking the filters
    // the page has actually submitted, so the reset below cannot mistake a
    // reset the page has not applied yet for an outside change and undo it.
    setDraft(defaults);
    setQueryError(undefined);
    onSubmit({ ...defaults });
  };

  const handleHostChange = (event: ChangeEvent<HTMLSelectElement>): void => {
    const nextHostId = event.target.value;
    // A source belongs to exactly one host, so switching hosts drops the source
    // filter instead of carrying an id that names another host's source.
    setDraft((current) => ({ ...current, hostId: nextHostId, sourceId: '' }));
  };

  const handleSourceChange = (event: ChangeEvent<HTMLSelectElement>): void => {
    const nextSourceId = event.target.value;
    setDraft((current) => ({ ...current, sourceId: nextSourceId }));
  };

  const handleLevelChange = (event: ChangeEvent<HTMLSelectElement>): void => {
    const nextLevel = parseLevelFilter(event.target.value);
    if (nextLevel === null) {
      return;
    }
    setDraft((current) => ({ ...current, level: nextLevel }));
  };

  const handleRangeChange = (event: ChangeEvent<HTMLSelectElement>): void => {
    const nextRange = parseTimeRange(event.target.value);
    if (nextRange === null) {
      return;
    }
    setDraft((current) => ({ ...current, range: nextRange }));
  };

  const handlePageSizeChange = (event: ChangeEvent<HTMLSelectElement>): void => {
    const nextPageSize = parsePageSize(event.target.value);
    if (nextPageSize === null) {
      return;
    }
    setDraft((current) => ({ ...current, limit: nextPageSize }));
  };

  const handleQueryChange = (event: ChangeEvent<HTMLInputElement>): void => {
    const nextQuery = event.target.value;
    setDraft((current) => ({ ...current, q: nextQuery }));
    if (queryError !== undefined) {
      setQueryError(undefined);
    }
  };

  const handleNextPage = (): void => {
    // The cursor is opaque and goes back exactly as the API issued it: an
    // absent or empty token is never turned into a page request.
    if (nextCursor === null || nextCursor === '') {
      return;
    }
    onNextPage(nextCursor);
  };

  const handlePreviousPage = (): void => {
    if (!canGoBack) {
      return;
    }
    onPreviousPage();
  };

  /*
   * The five-column table drawn whenever the results box is wide enough for it:
   * time, host, source, level and the message taking whatever the four fixed
   * columns leave.
   */
  const wideColumns: TableColumn<LogEntry>[] = [
    {
      key: 'ts',
      // The cell renders the server's `ts`, the receipt instant the line was
      // written to the store — which for a backfilled or agent-shipped line can
      // sit well away from the timestamp the message itself prints (ux-F12) — so
      // the heading names that instant rather than claiming to be event time.
      header: 'Received',
      width: COLUMN_WIDTHS.time,
      render: (row) => (
        <time dateTime={row.ts} title={row.ts} style={TIME_CELL_STYLE}>
          {formatLogTime(row.ts)}
        </time>
      ),
    },
    {
      key: 'host',
      header: 'Host',
      width: COLUMN_WIDTHS.host,
      render: (row) => renderHost(row, hostNames, HOST_LINK_STYLE, HOST_CELL_STYLE),
    },
    {
      key: 'source',
      header: 'Source',
      width: COLUMN_WIDTHS.source,
      render: (row) => <span style={SOURCE_CELL_STYLE}>{sourceLabel(row.source)}</span>,
    },
    {
      key: 'level',
      header: 'Level',
      width: COLUMN_WIDTHS.level,
      render: (row) => <StatusBadge tone={logLevelTone(row.level)} label={levelLabel(row.level)} />,
    },
    {
      key: 'message',
      header: 'Message',
      render: (row) => (
        <span title={row.message} style={MESSAGE_CELL_STYLE}>
          {renderLogMessage(row.message, filters.q.trim())}
        </span>
      ),
    },
  ];

  /*
   * The one-column table for a box narrower than the breakpoint: each line is a
   * metadata row (time, host, source, level) above its message, so the message
   * is never scrolled off-screen and a host name never breaks over three lines
   * in a column of its own. The caption and rowKey are the wide table's, so the
   * table keeps its accessible name and its row identity across the switch.
   */
  const compactColumns: TableColumn<LogEntry>[] = [
    {
      key: 'line',
      header: 'Log line',
      render: (row) => (
        <span style={COMPACT_LINE_STYLE}>
          <span style={COMPACT_META_STYLE}>
            <time dateTime={row.ts} title={row.ts} style={TIME_CELL_STYLE}>
              {formatLogTime(row.ts)}
            </time>
            {renderHost(row, hostNames, COMPACT_HOST_LINK_STYLE, COMPACT_HOST_TEXT_STYLE)}
            <span style={COMPACT_SOURCE_STYLE}>{sourceLabel(row.source)}</span>
            <StatusBadge tone={logLevelTone(row.level)} label={levelLabel(row.level)} />
          </span>
          <span title={row.message} style={COMPACT_MESSAGE_STYLE}>
            {renderLogMessage(row.message, filters.q.trim())}
          </span>
        </span>
      ),
    },
  ];

  const columns: TableColumn<LogEntry>[] = compactResults ? compactColumns : wideColumns;

  const hostSummary =
    counts.hosts.length === 0 ? '' : `In this page: ${describeCounts(counts.hosts)}`;
  const sourceSummary =
    counts.sources.length === 0 ? '' : `By source, in this page: ${describeCounts(counts.sources)}`;

  // The chrome describes a page, so it renders once there is one to describe —
  // and while the pager has somewhere to go, even if that page failed to load.
  const showChrome = result !== null || canGoBack || page > 1;
  // An error before any response leaves nothing to page over: the panel stands
  // on its own. An error over a retained page keeps that page and its pager.
  const showTable = result !== null || error === null;

  return (
    <Card title="Search">
      <div data-testid="log-search" style={BODY_STYLE}>
        {/*
          `noValidate` keeps this form's own validation the one that runs: a
          query over the length limit is refused with a message beside the
          field instead of a native tooltip, and Enter in a text field still
          submits because it is a real form.
        */}
        <form onSubmit={handleSubmit} noValidate style={FORM_STYLE}>
          <div style={FILTERS_STYLE}>
            <Field label="Filter by host" htmlFor={controlId('host')} hint={hostHint}>
              <Select
                id={controlId('host')}
                name="host"
                value={draft.hostId}
                onChange={handleHostChange}
                disabled={hostsLoading && hosts.length === 0}
              >
                <option value="">{ALL_HOSTS_LABEL}</option>
                {hostOptions.map((option) => (
                  <option key={option.value} value={option.value}>
                    {option.label}
                  </option>
                ))}
              </Select>
            </Field>

            <Field label="Source" htmlFor={controlId('source')} hint={sourceHint}>
              <Select
                id={controlId('source')}
                name="source"
                value={draft.sourceId}
                onChange={handleSourceChange}
                disabled={sourceDisabled}
              >
                <option value="">{ALL_SOURCES_LABEL}</option>
                {sourceOptions.map((option) => (
                  <option key={option.value} value={option.value}>
                    {option.label}
                  </option>
                ))}
              </Select>
            </Field>

            <Field label="Level" htmlFor={controlId('level')}>
              <Select
                id={controlId('level')}
                name="level"
                value={draft.level}
                onChange={handleLevelChange}
              >
                {LOG_LEVEL_OPTIONS.map((option) => (
                  <option key={option.value} value={option.value}>
                    {option.label}
                  </option>
                ))}
              </Select>
            </Field>

            <Field label="Window" htmlFor={controlId('range')}>
              <Select
                id={controlId('range')}
                name="range"
                value={draft.range}
                onChange={handleRangeChange}
              >
                {RANGE_OPTIONS.map((option) => (
                  <option key={option.value} value={option.value}>
                    {option.label}
                  </option>
                ))}
              </Select>
            </Field>

            {/*
              A draft field like the others: the chosen size travels with the
              submit, so a search is still one explicit request (AAP 0.4.5 puts
              log search on demand) and changing it never refetches under the
              operator. The options are the API's own 1-500 range, so a larger
              page is fetched in one request instead of five.
            */}
            <Field label="Page size" htmlFor={controlId('limit')}>
              <Select
                id={controlId('limit')}
                name="limit"
                value={String(draft.limit)}
                onChange={handlePageSizeChange}
              >
                {LOG_PAGE_SIZES.map((size) => (
                  <option key={size} value={String(size)}>
                    {lineCountLabel(size)}
                  </option>
                ))}
              </Select>
            </Field>
          </div>

          <Field label="Query" htmlFor={controlId('q')} hint={QUERY_HINT} error={queryError}>
            <TextInput
              id={controlId('q')}
              name="q"
              type="text"
              value={draft.q}
              onChange={handleQueryChange}
              autoComplete="off"
              spellCheck={false}
            />
          </Field>

          <div style={ACTIONS_STYLE}>
            <Button type="submit" variant="primary" loading={searching}>
              Search
            </Button>
            <Button type="button" variant="ghost" onClick={handleReset}>
              Reset
            </Button>
          </div>
        </form>

        {error === null ? null : (
          <StateMessage kind="error" message={describeError(error)} onRetry={onRetry} />
        )}

        {searching && result !== null ? (
          <p role="status" style={STATUS_STYLE}>
            {MESSAGE_LOADING_PAGE}
          </p>
        ) : null}

        {showChrome ? (
          <div data-testid="log-search-chrome" style={CHROME_STYLE}>
            <div data-testid="log-search-summary" style={SUMMARY_STYLE}>
              <span style={SUMMARY_ITEM_STYLE}>{`Page ${String(page)}`}</span>
              {result === null ? null : (
                <span style={SUMMARY_ITEM_STYLE}>{lineCountLabel(result.items.length)}</span>
              )}
              {hostSummary === '' ? null : (
                <span style={SUMMARY_ITEM_STYLE}>{hostSummary}</span>
              )}
              {sourceSummary === '' ? null : (
                <span style={SUMMARY_ITEM_STYLE}>{sourceSummary}</span>
              )}
              {counts.levels.length === 0 ? null : (
                <span style={SUMMARY_ITEM_STYLE}>
                  {LEVEL_COUNTS_PREFIX}
                  {levelCountNodes(counts.levels)}
                </span>
              )}
              {hasNextCursor ? (
                <span style={SUMMARY_ITEM_STYLE}>{MESSAGE_MORE_RESULTS}</span>
              ) : null}
            </div>
            {/*
              `Newer results` sits first so the pair reads as a pager: back on
              the left, forward on the right. Both name a direction in the log,
              not a page number, because the page number the operator sees is
              the one this screen's own cursor stack counted.
            */}
            <div data-testid="log-search-pager" style={PAGER_STYLE}>
              <Button
                variant="secondary"
                size="sm"
                onClick={handlePreviousPage}
                disabled={!canGoBack}
              >
                Newer results
              </Button>
              <Button
                variant="secondary"
                size="sm"
                onClick={handleNextPage}
                disabled={!hasNextCursor || pageUnanswered}
              >
                Older results
              </Button>
            </div>
          </div>
        ) : null}

        {/*
          The observer's element is rendered whether or not a table is in it,
          so the measurement survives the error-without-answer state; the table
          itself is the same primitive in both layouts, only its columns change.
        */}
        <div ref={resultsRef} style={RESULTS_WRAPPER_STYLE}>
          {showTable ? (
            <Table<LogEntry>
              columns={columns}
              rows={items}
              rowKey={(row) => logLineKey(row.ts, row.id)}
              loading={result === null && searching}
              empty={result === null ? MESSAGE_IDLE : MESSAGE_EMPTY_RESULT}
              caption="Log search results"
              maxHeight={RESULTS_MAX_HEIGHT}
            />
          ) : null}
        </div>
      </div>
    </Card>
  );
}

/**
 * Default export alongside the named one: the feature modules are named
 * exports, and a default import resolves to the same component.
 */
export default LogSearch;

