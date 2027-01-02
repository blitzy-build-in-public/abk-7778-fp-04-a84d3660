/**
 * LogsPage — the fleet-wide log screen at `/logs` (AAP 0.7.1 `features/logs/*`,
 * 0.7.3, 0.7.5, 0.10.2 row 6).
 *
 * This page is the only owner of the log query: the submitted filters, the
 * opaque cursor history, the time window frozen at submit, and the source the
 * live tail follows. `LogSearch` renders the form, the chrome, the pager and the
 * results table from props; `LiveTailPanel` renders the pushed stream. Neither
 * row on screen is copied out of the query cache — the search rows come from
 * `useLogSearch`, the last response it gave being the page kept beside a failed
 * request, and the tail rows from the socket that panel owns.
 *
 * Five decisions shape the file:
 *
 * - **The window is frozen at submit, not at render.** The range-to-window
 *   mapping is the shared one (`rangeToWindow`, AAP 0.6.4 gap 2), but it is
 *   applied once per submit with the moment of the submit. A window that moved
 *   with the clock would change the query key every report interval, refetch the
 *   page under the operator and throw away the cursor they are paging through.
 *   Between submits the same request stays on screen indefinitely: this page
 *   sets no poll interval of its own (AAP 0.4.5 puts log search on demand).
 * - **The cursor is opaque, and its history is the page number.** `next_cursor`
 *   is the token the API issued for the `(ts, id)` of the last row (AAP 0.7.2):
 *   it is pushed onto a stack and handed back verbatim. The stack's first entry
 *   is the `null` cursor of the first page, so the page number is the stack's
 *   length and `Newer results` is available only once the stack is deeper than
 *   one entry. Nothing here parses or rebuilds a cursor.
 * - **Cross-host is the default.** Leaving the host filter at its empty value
 *   sends no `host_id` at all, which is how `GET /logs` searches the whole fleet
 *   (AAP 0.7.3). The same is true for `source_id`, `q` and the `all` level: a
 *   filter the operator has not set is absent from the request rather than sent
 *   as an empty string, which is what `buildLogSearchParams` exists to keep
 *   true — and it is pure and exported so that mapping is testable without a
 *   network (AAP 0.14.2).
 * - **A source belongs to one host.** The tail's source list is the enabled
 *   sources of the host the search filters name, so a change of host filter ends
 *   the tail and drops its pick: the source it named is not on the new host.
 *   With no host chosen the card says why the tail is unavailable instead of
 *   showing a dead control (AAP 0.7.5), and a host picked in the form but not
 *   yet submitted is told apart so the card asks for the Search that loads its
 *   sources rather than claiming none is chosen.
 * - **Stopping keeps the buffer on screen.** Stop ends the stream but keeps the
 *   source and the panel mounted, so the lines that arrived stay readable under
 *   a stopped summary and Start can resume the same source; the pick or an
 *   idle state change clears the stopped panel.
 * - **A failed page keeps the page already read.** TanStack Query 5 applies
 *   `placeholderData` only while a request is pending, so a page request that
 *   fails leaves `data` absent for the key it asked for. The page therefore
 *   keeps the last response its current search produced — one search being its
 *   filters and frozen window, cursor excluded — and hands it to `LogSearch` as
 *   the retained `result` its contract promises beside the error and its Retry
 *   (AAP 0.7.5). Retention is display-only: the request's own data, loading and
 *   error stay TanStack Query's, and a first page that fails for a new search
 *   shows the error alone rather than the previous search's rows.
 *
 * The two delivery models are stated on screen in words, because they differ:
 * search is a one-off query of the retained window, the tail is live and
 * pushed. Every state a surface without content can be in has a sentence rather
 * than a blank panel: the idle search table, the empty result, a failed page
 * with a retry beside the retained rows, and the tail before it is started.
 *
 * Styling obeys the design-layer contract (AAP 0.6.5): every colour, length and
 * font comes from `theme.ts`, form controls are the `Field` primitives, every
 * button is `Button`, and the global `:focus-visible` ring in
 * `styles/tokens.css` stays the focus indicator.
 */
import { useCallback, useId, useMemo, useState } from 'react';
import type { ChangeEvent, CSSProperties, ReactElement } from 'react';

import { ApiRequestError } from '../../api/client';
import { useHosts, useLogSearch, useLogSources } from '../../api/queries';
import type {
  HostSummary,
  LogSearchParams,
  LogSearchResponse,
  LogSource,
} from '../../api/types';
import { Button } from '../../components/ui/Button';
import { Card } from '../../components/ui/Card';
import { Field, Select } from '../../components/ui/Field';
import { StateMessage } from '../../components/ui/StateMessage';
import { DEFAULT_RANGE, rangeToWindow } from '../../hooks/useMetricRange';
import { colors, fonts, fontSizes, lineHeight, space } from '../../theme';
import {
  DEFAULT_LOG_SEARCH_FILTERS,
  LOG_PAGE_SIZE,
  LOG_PAGE_SIZES,
  LogSearch,
} from './LogSearch';
import type { LogPageSize, LogSearchFilters } from './LogSearch';
import { LiveTailPanel } from './LiveTailPanel';

/* ============================================================================
 * The exported contract
 * ========================================================================== */

/**
 * The default rows requested per page: the `GET /logs` default of 100 (bounded
 * to 1-500 by the route). Taken from `LogSearch`'s own page size rather than
 * restated as a second literal, so a form left at its default and the request
 * it produces cannot disagree; a submitted page size replaces it.
 */
export const LOG_SEARCH_LIMIT = LOG_PAGE_SIZE;

/**
 * One submitted search: the filters, the window they were measured against and
 * the opaque cursor the page was requested with. `cursor === null` is the first
 * page.
 */
export interface LogSearchQueryState {
  filters: LogSearchFilters;
  /** ISO-8601 bounds, measured once at submit and kept until the next submit. */
  window: { from: string; to: string };
  /** Opaque `next_cursor` of the previous page, or `null` for the first page. */
  cursor: string | null;
}

/** The source the live tail follows: the host it belongs to, its id and its name. */
interface TailSource {
  /** Host the source belongs to: the ticket and the socket are scoped to it. */
  hostId: string;
  /** `log_sources.id` as text, the form the panel's props and the select use. */
  sourceId: string;
  /** Display name of the source, for the panel's label. */
  name: string;
}

/**
 * The page a search keeps on screen when a later request has no answer: the
 * last response a page request produced, with the request that produced it so
 * that retention stays inside that one search.
 */
interface RetainedPage {
  /** The request the response answered; its cursor is not part of the match. */
  search: LogSearchParams;
  /** The response, shown while the current request has no answer of its own. */
  response: LogSearchResponse;
}

/**
 * The wire parameters of one page request, built from the page's query state.
 *
 * `from`, `to` and `limit` are always sent, with `limit` the submitted page
 * size validated against the sizes the form offers ({@link pageSizeOf}). Every
 * filter the operator has not set is left out entirely — no `host_id` for "All
 * hosts", no `source_id` for "All sources", no `q` for an empty query, no
 * `level` for "All levels" — because the backend treats an absent parameter
 * and an empty one differently for `host_id` in particular (AAP 0.7.3).
 * `cursor` is sent only when there is one, exactly as the API issued it.
 *
 * Pure by construction: no clock, no network, no state (AAP 0.14.2).
 */
export function buildLogSearchParams(state: LogSearchQueryState): LogSearchParams {
  const params: LogSearchParams = {
    from: state.window.from,
    to: state.window.to,
    limit: pageSizeOf(state.filters.limit),
  };

  const hostId = state.filters.hostId.trim();
  if (hostId !== '') {
    params.host_id = hostId;
  }

  const sourceId = parseSourceId(state.filters.sourceId);
  if (sourceId !== null) {
    params.source_id = sourceId;
  }

  const query = state.filters.q.trim();
  if (query !== '') {
    params.q = query;
  }

  const level = state.filters.level;
  if (level !== 'all') {
    params.level = level;
  }

  if (state.cursor !== null && state.cursor !== '') {
    params.cursor = state.cursor;
  }

  return params;
}

/* ============================================================================
 * Wording — the sentences the states render (no design values live here)
 * ========================================================================== */

const PAGE_LABEL = 'Logs';
const PAGE_TITLE = 'Logs';
const PAGE_LEDE =
  'Search runs one query of the retained log window per request and never refreshes itself; leaving the host filter at All hosts searches every host in the fleet. The live tail below is the pushed counterpart: one source, lines delivered over a WebSocket as the host writes them.';

const TAIL_TITLE = 'Live tail';
const TAIL_LEDE =
  'Live and pushed: a tail follows one enabled source of the host selected in the search filters above and delivers lines over a WebSocket as they are written. It starts when you press Start live tail and does not backfill lines written earlier — the search above reads those.';

/**
 * Labelled apart from the search form's `Source` select: the two controls name
 * different things (the search filter narrows the retained window, this one
 * names the source a live stream follows), and two selects with the same
 * accessible name would be indistinguishable by label alone.
 */
const TAIL_SOURCE_LABEL = 'Tail source';
const TAIL_SOURCE_PLACEHOLDER = 'No source selected';
const START_TAIL_LABEL = 'Start live tail';
const STOP_TAIL_LABEL = 'Stop live tail';

const TAIL_EMPTY_MESSAGE = 'Select a host and a source to follow its log live.';
const TAIL_NO_HOST_DETAIL =
  'A log source belongs to one host, so the live tail needs a host chosen in the search filters above.';
const TAIL_AWAITING_SEARCH_DETAIL =
  "A log source belongs to one host: choose Search above to load this host's sources.";

const HINT_SOURCE_NEEDS_HOST =
  'Choose a host in the search filters above — a log source belongs to one host.';
const HINT_AWAITING_SEARCH = "Choose Search above to load this host's log sources.";
const HINT_SOURCES_LOADING = 'Loading sources…';
const HINT_SOURCES_FAILED = 'The source list of this host could not be loaded.';
const HINT_SOURCES_EMPTY = 'This host has no log sources.';
const HINT_SOURCES_NONE_ENABLED = 'This host has no enabled log sources.';

const REASON_NEEDS_HOST = 'Select a host in the search filters above first.';
const REASON_AWAITING_SEARCH =
  "Choose Search above to load this host's log sources, then pick a source.";
const REASON_NEEDS_SOURCE = 'Choose a source to tail.';

/** Shown when a failed search arrives as something other than an API error. */
const UNEXPECTED_SEARCH_ERROR = 'The log search failed and the server reported no reason.';

/**
 * The code attached to a failure that did not come from the API client. The
 * status is `0` — the client's own "the request never reached the server" — so
 * the rendered error still reads as a failed read rather than as a server reply.
 */
const CLIENT_ERROR_CODE = 'client_error';
const CLIENT_ERROR_STATUS = 0;

/* ============================================================================
 * Pure helpers
 * ========================================================================== */

/**
 * The page size a request actually sends: one of the sizes the form offers,
 * and the default for anything else. The filter type already keeps a well-typed
 * filter set inside the offered set; this check is what holds the wire contract
 * when a filter set arrives from outside the form (restored, hand-built, stale)
 * so no request asks `GET /logs` for a limit outside the 1-500 it accepts.
 */
function pageSizeOf(value: LogPageSize): LogPageSize {
  return LOG_PAGE_SIZES.includes(value) ? value : LOG_PAGE_SIZE;
}

/**
 * The positive integer a `log_sources.id` text names, or `null` for anything
 * that is not one. A source filter of `''` (and any malformed value) therefore
 * produces no `source_id` parameter at all.
 */
function parseSourceId(value: string): number | null {
  const trimmed = value.trim();
  if (!/^[0-9]+$/.test(trimmed)) {
    return null;
  }
  const parsed = Number(trimmed);
  return Number.isSafeInteger(parsed) && parsed > 0 ? parsed : null;
}

/**
 * Field-by-field equality of the search two requests name: every parameter that
 * selects the result set, with the cursor left out. Requests that agree on the
 * search are pages of one result, so the response one of them produced is the
 * page the other retains.
 */
function sameSearch(left: LogSearchParams, right: LogSearchParams): boolean {
  return (
    left.host_id === right.host_id &&
    left.source_id === right.source_id &&
    left.q === right.q &&
    left.level === right.level &&
    left.from === right.from &&
    left.to === right.to &&
    left.limit === right.limit
  );
}

/**
 * Field-by-field equality of two page requests, so a submit that produces the
 * request already on screen is recognised instead of being assumed — an object
 * identity check could never answer that, because every submit builds a fresh
 * object.
 */
function sameParams(left: LogSearchParams, right: LogSearchParams): boolean {
  return sameSearch(left, right) && left.cursor === right.cursor;
}

/**
 * The error `LogSearch` renders, whatever the query threw. An `ApiRequestError`
 * passes through with its own message and status; any other failure keeps its
 * message so the operator still sees what went wrong, and a failure with no
 * message gets a sentence rather than an empty panel (AAP 0.7.5). `null` and
 * `undefined` are the absence of a failure.
 */
function toSearchError(error: unknown): ApiRequestError | null {
  if (error === null || error === undefined) {
    return null;
  }
  if (error instanceof ApiRequestError) {
    return error;
  }
  const message = error instanceof Error ? error.message.trim() : '';
  return new ApiRequestError(message === '' ? UNEXPECTED_SEARCH_ERROR : message, {
    status: CLIENT_ERROR_STATUS,
    code: CLIENT_ERROR_CODE,
  });
}

/** The option label of a source: its name, or its id when the name is blank. */
function sourceOptionLabel(source: LogSource): string {
  const name = source.name.trim();
  return name === '' ? String(source.id) : name;
}

/** The option value of a source: its numeric id as the string a select carries. */
function sourceOptionValue(source: LogSource): string {
  return String(source.id);
}

/* ============================================================================
 * Styles — every value is a theme token (AAP 0.6.3, 0.6.5)
 * ========================================================================== */

/** The page column: header, search panel, tail card and tail panel, `space[5]` apart. */
const ROOT_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[5],
  minWidth: 0,
  color: colors.text,
  fontFamily: fonts.body,
};

const HEADER_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[2],
  minWidth: 0,
};

const TITLE_STYLE: CSSProperties = {
  margin: 0,
  fontFamily: fonts.body,
  fontSize: fontSizes.xl,
  lineHeight: lineHeight.tight,
  color: colors.text,
  minWidth: 0,
  overflowWrap: 'break-word',
};

/**
 * Secondary prose: the page lede, the tail card's explanation and the tail's
 * own reason for being unavailable. Muted body text rather than a status tone,
 * because none of these three sentences announces something going wrong.
 */
const MUTED_PROSE_STYLE: CSSProperties = {
  margin: 0,
  maxWidth: '100%',
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.sm,
  lineHeight: lineHeight.normal,
  overflowWrap: 'break-word',
  minWidth: 0,
};

/** The tail card's body: explanation, source field, actions and the idle state. */
const TAIL_BODY_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[3],
  minWidth: 0,
};

const TAIL_ACTIONS_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  gap: space[2],
};

/* ============================================================================
 * LogsPage
 * ========================================================================== */

/**
 * The `/logs` route: the fleet-wide log search over `GET /api/v1/logs` and the
 * live tail over `WS /api/v1/logs/tail`.
 *
 * Every server value on screen belongs to TanStack Query or to the tail's own
 * socket; this component keeps the query's parameters (submitted filters, frozen
 * window, cursor stack), the host picked in the form's Host select, the last
 * page that search answered with — shown while the current request has no answer
 * of its own and never ahead of `data` — the source picked in the tail's select,
 * the source the tail panel is mounted for and whether its stream is running.
 */
export function LogsPage(): ReactElement {
  const sourceSelectId = useId();

  const [query, setQuery] = useState<LogSearchQueryState>(() => ({
    filters: { ...DEFAULT_LOG_SEARCH_FILTERS },
    window: rangeToWindow(DEFAULT_RANGE, Date.now()),
    cursor: null,
  }));
  // The first page has no cursor to go back to, so the stack starts at the one
  // entry that names it; `page` is the stack's length and a previous page exists
  // exactly when the stack is deeper than that.
  const [cursorStack, setCursorStack] = useState<(string | null)[]>([null]);
  const [tailPick, setTailPick] = useState('');
  const [tailSource, setTailSource] = useState<TailSource | null>(null);
  // Whether the panel's stream is live. Stop keeps `tailSource` so the panel
  // stays mounted with its buffered lines and stopped summary; a host-filter
  // submit or a pick change clears both.
  const [tailRunning, setTailRunning] = useState(false);

  const { filters, window: searchWindow, cursor } = query;
  // The host the form's Host select names as the operator edits it, submitted
  // or not: `LogSearch` reports it through `onDraftHostIdChange`.
  const [draftHostId, setDraftHostId] = useState(filters.hostId);

  // Fleet list for the search form's host select (its own fallback poll lives
  // in the hook); sources of the SUBMITTED host only — `useLogSources` holds the
  // request back while no host is chosen, and the panel hints for a host the
  // operator has only just picked until the submit that loads its sources.
  const hostsQuery = useHosts();
  const hosts = useMemo<readonly HostSummary[]>(() => hostsQuery.data ?? [], [hostsQuery.data]);
  const sourcesQuery = useLogSources(filters.hostId);
  const sources = useMemo<readonly LogSource[]>(() => sourcesQuery.data ?? [], [sourcesQuery.data]);
  const enabledSources = useMemo(() => sources.filter((source) => source.enabled), [sources]);

  const params = useMemo(
    () => buildLogSearchParams({ filters, window: searchWindow, cursor }),
    [filters, searchWindow, cursor],
  );
  // `keepPrevious` is what lets `LogSearch` keep the page on screen under its
  // `Loading page…` line while the next cursor's page is on the wire: every
  // page is its own query key, so without it `data` is absent for the whole of
  // each page request and the table would empty on every press of the pager.
  const { data, error: queryError, isFetching, isPlaceholderData, refetch } = useLogSearch(params, {
    keepPrevious: true,
  });

  const page = cursorStack.length;
  const canGoBack = cursorStack.length > 1;

  /*
   * TanStack Query applies `placeholderData` only while a request is pending, so
   * `keepPrevious` cannot cover a page that fails: a key that never loaded has no
   * `data` at all once its request is an error. The page keeps the last response
   * its current search produced and hands it to `LogSearch` as the retained
   * `result` its contract promises beside the error and its Retry (AAP 0.7.5).
   *
   * Only a response that really answers this request is kept. While another page
   * loads, `data` is the placeholder — the page already on screen, which the
   * state below holds — and a page retained for another search does not match, so
   * a first page that fails for a new search shows the error alone rather than
   * rows those filters did not return.
   *
   * The state is adjusted during render rather than in an effect: the
   * repository's `react-hooks/set-state-in-effect` rule refuses a setState in an
   * effect (AAP 0.14.2 requires ESLint to pass with zero warnings), and this is
   * React's pattern for state derived from a changing value, guarded so the pass
   * after the update is a no-op.
   */
  const [retained, setRetained] = useState<RetainedPage | null>(null);
  /** Stable handler: `LogSearch` re-reports only when the draft host itself changes. */
  const handleDraftHostIdChange = useCallback((hostId: string): void => {
    setDraftHostId(hostId);
  }, []);
  const retainedForSearch =
    retained !== null && sameSearch(retained.search, params) ? retained.response : null;
  if (data !== undefined && !isPlaceholderData && retainedForSearch !== data) {
    setRetained({ search: params, response: data });
  }
  const result = data ?? retainedForSearch;

  /** A submit replaces the whole query: new filters, a freshly measured window, no cursor. */
  const handleSubmit = (nextFilters: LogSearchFilters): void => {
    const nextQuery: LogSearchQueryState = {
      filters: nextFilters,
      window: rangeToWindow(nextFilters.range, Date.now()),
      cursor: null,
    };
    // A source belongs to exactly one host, so a change of host filter ends the
    // tail and drops its pick: the source it named is not on the new host. The
    // stopped panel goes with it, since its buffered lines belong to that host.
    if (nextFilters.hostId !== filters.hostId) {
      setTailPick('');
      setTailSource(null);
      setTailRunning(false);
    }
    setQuery(nextQuery);
    setCursorStack([null]);
    if (sameParams(buildLogSearchParams(nextQuery), params)) {
      // The submitted filters and the freshly measured window produce the request
      // already on screen — a re-submit the query key cannot tell apart. Asking
      // for the page explicitly is what makes Search with unchanged filters an
      // actual read; when the key does move, this call is skipped so the page
      // request is issued once, by the new key.
      void refetch();
    }
  };

  /**
   * Pages forward: the opaque token is pushed onto the stack and sent verbatim.
   *
   * A cursor the stack already carries is refused. While a page request is in
   * flight `result` is the retained previous page (`keepPrevious`), so its
   * `next_cursor` is the cursor that request was made with — pushing it again
   * would make the stack count a page that does not exist.
   */
  const handleNextPage = (nextCursor: string): void => {
    if (cursorStack.includes(nextCursor)) {
      return;
    }
    setCursorStack((current) => [...current, nextCursor]);
    setQuery((current) => ({ ...current, cursor: nextCursor }));
  };

  /** Pops the stack; the cursor that comes back is the page before this one. */
  const handlePreviousPage = (): void => {
    if (cursorStack.length <= 1) {
      return;
    }
    const nextStack = cursorStack.slice(0, -1);
    setCursorStack(nextStack);
    setQuery((current) => ({ ...current, cursor: nextStack[nextStack.length - 1] ?? null }));
  };

  const handleRetry = (): void => {
    void refetch();
  };

  /**
   * The picker's value: the chosen source while it is still one of this host's
   * enabled sources, and the empty value otherwise, so the select never displays
   * an option its list no longer holds.
   */
  const selectedTailPick = enabledSources.some((source) => sourceOptionValue(source) === tailPick)
    ? tailPick
    : '';

  const sourcesFailed = sourcesQuery.error !== null;
  const tailHostId = filters.hostId;
  // A host picked in the Host select but not yet submitted: its sources are not
  // loaded, so the card asks for the Search instead of saying none is chosen.
  const draftHostPending = tailHostId === '' && draftHostId !== '';
  const tailSelectDisabled = tailHostId === '' || enabledSources.length === 0;

  const handleTailPickChange = (event: ChangeEvent<HTMLSelectElement>): void => {
    const nextPick = event.target.value;
    setTailPick(nextPick);
    if (tailSource === null) {
      return;
    }
    if (!tailRunning) {
      // The stopped panel belongs to the source it followed: a new pick clears
      // it so the buffered lines never appear under another source's label.
      setTailSource(null);
      return;
    }
    // While a stream is running the picker names what it follows: a change of
    // source remounts the panel on the new source, so it never shows the
    // previous source's buffer under a new label. Clearing the pick leaves
    // nothing to follow, so the stream stops with it.
    const nextSource = enabledSources.find((source) => sourceOptionValue(source) === nextPick);
    if (nextSource === undefined) {
      setTailSource(null);
      setTailRunning(false);
      return;
    }
    setTailSource({
      hostId: tailHostId,
      sourceId: sourceOptionValue(nextSource),
      name: nextSource.name,
    });
  };

  const handleStartTail = (): void => {
    const picked = enabledSources.find((source) => sourceOptionValue(source) === selectedTailPick);
    if (picked === undefined) {
      return;
    }
    setTailSource({
      hostId: tailHostId,
      sourceId: sourceOptionValue(picked),
      name: picked.name,
    });
    setTailRunning(true);
  };

  /**
   * Stops the stream but keeps the panel mounted for its source: the lines it
   * already received stay readable with a stopped summary, and the picked
   * source stays chosen so Start can resume or restart it.
   */
  const handleStopTail = (): void => {
    setTailRunning(false);
  };

  let sourceHint: string | undefined;
  if (tailHostId === '') {
    sourceHint = draftHostPending ? HINT_AWAITING_SEARCH : HINT_SOURCE_NEEDS_HOST;
  } else if (sourcesFailed) {
    sourceHint = HINT_SOURCES_FAILED;
  } else if (sourcesQuery.isLoading) {
    sourceHint = HINT_SOURCES_LOADING;
  } else if (sources.length === 0) {
    sourceHint = HINT_SOURCES_EMPTY;
  } else if (enabledSources.length === 0) {
    sourceHint = HINT_SOURCES_NONE_ENABLED;
  }

  // Why Start is unavailable, in the order the operator has to satisfy it. The
  // reason is rendered under the control (the `Button` primitive wires it to
  // `aria-describedby`), so a disabled Start never looks like a dead button.
  // A running tail needs no reason of its own: the Stop control beside the
  // card's title and the panel's own status line carry that state, and claiming
  // here that a tail is running would speak for a stream the panel may have
  // refused. Once stopped, the reason applies again: the panel is only a
  // summary of the lines it kept, and Start is the way back to a live stream.
  let startDisabledReason: string | undefined;
  if (!tailRunning) {
    if (tailHostId === '') {
      startDisabledReason = draftHostPending ? REASON_AWAITING_SEARCH : REASON_NEEDS_HOST;
    } else if (sourcesFailed) {
      startDisabledReason = HINT_SOURCES_FAILED;
    } else if (sourcesQuery.isLoading) {
      startDisabledReason = HINT_SOURCES_LOADING;
    } else if (enabledSources.length === 0) {
      startDisabledReason = HINT_SOURCES_NONE_ENABLED;
    } else if (selectedTailPick === '') {
      startDisabledReason = REASON_NEEDS_SOURCE;
    }
  }

  const tailActions = !tailRunning ? undefined : (
    <Button variant="secondary" size="sm" onClick={handleStopTail}>
      {STOP_TAIL_LABEL}
    </Button>
  );

  return (
    <section aria-label={PAGE_LABEL} style={ROOT_STYLE}>
      <header style={HEADER_STYLE}>
        <h1 style={TITLE_STYLE}>{PAGE_TITLE}</h1>
        <p style={MUTED_PROSE_STYLE}>{PAGE_LEDE}</p>
      </header>

      <LogSearch
        filters={filters}
        onSubmit={handleSubmit}
        hosts={hosts}
        hostsLoading={hostsQuery.isLoading}
        sources={sources}
        sourcesLoading={sourcesQuery.isLoading}
        result={result}
        searching={isFetching}
        error={toSearchError(queryError)}
        onRetry={handleRetry}
        page={page}
        canGoBack={canGoBack}
        onNextPage={handleNextPage}
        onPreviousPage={handlePreviousPage}
        onDraftHostIdChange={handleDraftHostIdChange}
      />

      <Card title={TAIL_TITLE} actions={tailActions}>
        <div style={TAIL_BODY_STYLE}>
          <p style={MUTED_PROSE_STYLE}>{TAIL_LEDE}</p>

          <Field label={TAIL_SOURCE_LABEL} htmlFor={sourceSelectId} hint={sourceHint}>
            <Select
              id={sourceSelectId}
              name="tail-source"
              value={selectedTailPick}
              onChange={handleTailPickChange}
              disabled={tailSelectDisabled}
            >
              <option value="">{TAIL_SOURCE_PLACEHOLDER}</option>
              {enabledSources.map((source) => (
                <option key={source.id} value={sourceOptionValue(source)}>
                  {sourceOptionLabel(source)}
                </option>
              ))}
            </Select>
          </Field>

          <div style={TAIL_ACTIONS_STYLE}>
            <Button
              variant="secondary"
              onClick={handleStartTail}
              disabled={tailRunning}
              disabledReason={startDisabledReason}
            >
              {START_TAIL_LABEL}
            </Button>
          </div>

          {tailSource === null ? (
            <StateMessage kind="empty" message={TAIL_EMPTY_MESSAGE}>
              {tailHostId === '' ? (
                <p style={MUTED_PROSE_STYLE}>
                  {draftHostPending ? TAIL_AWAITING_SEARCH_DETAIL : TAIL_NO_HOST_DETAIL}
                </p>
              ) : null}
            </StateMessage>
          ) : null}
        </div>
      </Card>

      {/*
        The panel sits beside the card rather than inside it: it renders
        `LogViewer`, which is a panel of its own (AAP 0.6.2), and a card inside a
        card would give the stream a second frame. The key makes a source change
        a remount, so a new source never inherits the previous one's buffer,
        pause state or stop reason. `running` flips the same panel between the
        live stream and the stopped summary of its buffer, so Stop never
        unmounts the lines the operator was reading.
      */}
      {tailSource === null ? null : (
        <LiveTailPanel
          key={`${tailSource.hostId}:${tailSource.sourceId}`}
          hostId={tailSource.hostId}
          sourceId={tailSource.sourceId}
          sourceName={tailSource.name}
          running={tailRunning}
        />
      )}
    </section>
  );
}

/**
 * Default export alongside the named one: `router.tsx` may import the route
 * element either way, as every other screen in the tree allows.
 */
export default LogsPage;

