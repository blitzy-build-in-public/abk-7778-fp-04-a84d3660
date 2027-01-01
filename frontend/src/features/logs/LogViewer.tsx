/**
 * LogViewer — the monospace log line renderer with follow/autoscroll and a
 * bounded window (AAP 0.6.2, 0.6.5, 0.7.5, 0.10.2 row 6, 0.11.1).
 *
 * One line is one wrapping flex row of time | level | source (+ host) |
 * message, so a row carries the host, source, level and timestamp AAP 0.11.1
 * requires and a live tail reads like a terminal at every viewport width: the
 * metadata keeps its measured positions and the message drops to a full-width
 * line of its own whenever the row is too narrow to hold both. The surface is a
 * `Card` — AAP 0.6.2 names this file as a consumer — the jump control is the
 * `Button` primitive, and an empty stream renders `StateMessage` rather than a
 * blank panel (AAP 0.7.5).
 *
 * Three behaviours the component owns:
 *
 * - Follow. While `follow` is set and the view is pinned to the bottom, every
 *   arriving line scrolls this region to its end — and only this region: the
 *   write is a `scrollTop` on the region itself, never a `scrollIntoView` on a
 *   child, which would also scroll every scrollable ancestor including the
 *   document and push the host header off-screen while a tail streams.
 *   Scrolling up pauses the follow without suppressing rendering — lines keep
 *   arriving while the operator reads — and `Jump to latest` returns to the
 *   bottom.
 * - Bounded window. At most `MAX_RENDERED_ROWS` line rows are in the DOM at
 *   once; older rows stay in the caller's buffer, which the dropped and
 *   truncated notices describe. The pin list carries no virtualisation
 *   dependency (AAP 0.5.4) and AAP 0.9.2 forbids adding one.
 * - Search highlight. `onSearch.query` matches each message
 *   case-insensitively and every occurrence is wrapped in a `<mark>` built
 *   from text nodes. React escapes the text, so a query of `.*` renders
 *   literally, and the file holds no raw-HTML injection path at all. The
 *   highlighter is exported as `renderLogMessage` so the fleet-wide search
 *   results table (LogSearch) marks a hit exactly as this viewer does.
 *
 * Every colour, spacing, radius, font family and font size below comes from
 * `theme.ts` (AAP 0.6.5); this file writes no colour, spacing, radius, shadow
 * or font literal of its own. The component is deterministic — no clock, no
 * timer, no randomness — so `formatLogTime` depends only on its argument
 * (AAP 0.14.2).
 */
import { useCallback, useEffect, useRef, useState } from 'react';
import type { CSSProperties, ReactElement, ReactNode, UIEvent } from 'react';

import type { LogEntry } from '../../api/types';
import { Button } from '../../components/ui/Button';
import { Card } from '../../components/ui/Card';
import { StateMessage } from '../../components/ui/StateMessage';
import { colors, fonts, fontSizes, lineHeight, radii, space } from '../../theme';

/**
 * The most line rows the DOM holds at once. 500 is a few screenfuls of context
 * around the newest line and small enough that a 500 ms tail batch can never
 * grow the document without bound; older lines remain in the store and stay
 * reachable through search.
 */
export const MAX_RENDERED_ROWS = 500;

/**
 * How close to the bottom still counts as "at the bottom". A sub-pixel scroll
 * position, a fractional line height or a browser's own rounding leaves the
 * distance a few pixels short of zero, so exact equality would unpin a view the
 * operator never scrolled.
 */
export const AUTOSCROLL_THRESHOLD_PX = 24;

/** One rendered log line. */
export interface LogViewerLine {
  /** Optional discriminant so a plain object builds a line row without it. */
  kind?: 'line';
  /** Stable identity, never an array index. */
  key: string;
  /** ISO-8601 instant from the backend. */
  ts: string;
  /** `info`, `warn`, `error`, `debug`, whatever the heuristic produced, or `''`. */
  level: string;
  /** Log source name. */
  source: string;
  /** Host display name when known. */
  host?: string;
  /** The line's text, rendered verbatim. */
  message: string;
}

/** The "N lines dropped" marker a bounded tail buffer emits in place of lines. */
export interface LogViewerDropped {
  kind: 'dropped';
  /** Stable identity for the marker; never rendered as a list row. */
  key: string;
  /** How many lines the marker stands for. */
  count: number;
}

/** A row of the viewer: a line, or the marker for lines that were dropped. */
export type LogViewerRow = LogViewerLine | LogViewerDropped;

/** The active search, used only to highlight matches inside each message. */
export interface LogViewerSearch {
  query: string;
}

/** Props of {@link LogViewer}. */
export interface LogViewerProps {
  /** Rows to render, oldest first. Dropped markers are folded into one notice. */
  lines: readonly LogViewerRow[];
  /** Keep the newest line in view until the operator scrolls up. Default `false`. */
  follow?: boolean;
  /** Active search; its `query` drives the message highlight (AAP 0.6.2). */
  onSearch?: LogViewerSearch;
}

/** How loud a level is, as one of the palette's status tones. */
export type LogLevelTone = 'critical' | 'warning' | 'neutral';

/**
 * The level vocabulary mapped to a tone. Lower-cased and trimmed before lookup;
 * anything absent from the map — including `''` — is `neutral`, because a line
 * in an unrecognised format must render rather than be classified by guess.
 */
const LEVEL_TONES: Readonly<Record<string, LogLevelTone>> = {
  error: 'critical',
  critical: 'critical',
  fatal: 'critical',
  panic: 'critical',
  warn: 'warning',
  warning: 'warning',
  info: 'neutral',
  notice: 'neutral',
  debug: 'neutral',
  trace: 'neutral',
};

/** Levels the palette sets in body colour rather than muted text. */
const BODY_TEXT_LEVELS: ReadonlySet<string> = new Set(['info', 'notice']);

function normalizeLevel(level: string): string {
  return level.trim().toLowerCase();
}

/**
 * Stable identity of one line: its instant plus its store id. The pair is
 * unique per stored line and survives a re-sort or a re-fetch, which an array
 * index does not.
 */
export function logLineKey(ts: string, id: number | string): string {
  return `${ts}:${id}`;
}

/**
 * Search results as viewer rows. `level`, `source` and the host identity map
 * straight through: a `LogEntry` carries `host_id` rather than a display name,
 * so the identifier is passed on untouched instead of replaced by a guess, and
 * a screen that holds the fleet's host names swaps it on the row it builds.
 */
export function toLogViewerRows(entries: readonly LogEntry[]): LogViewerRow[] {
  return entries.map((entry) => ({
    key: logLineKey(entry.ts, entry.id),
    ts: entry.ts,
    level: entry.level,
    source: entry.source,
    host: entry.host_id,
    message: entry.message,
  }));
}

/**
 * True when a scroll container sits within `threshold` pixels of its end:
 * `scrollHeight - scrollTop - clientHeight` is the distance still to scroll.
 */
export function isScrolledToBottom(
  el: Pick<HTMLElement, 'scrollTop' | 'scrollHeight' | 'clientHeight'>,
  threshold: number = AUTOSCROLL_THRESHOLD_PX,
): boolean {
  const distance = el.scrollHeight - el.scrollTop - el.clientHeight;
  return distance <= threshold;
}

/**
 * The time column: `HH:MM:SS.mmm` in UTC, so every host's lines read on one
 * clock. An instant the parser cannot read is returned unchanged rather than
 * throwing during a render.
 */
export function formatLogTime(ts: string): string {
  const parsed = new Date(ts);
  if (Number.isNaN(parsed.getTime())) {
    return ts;
  }
  return parsed.toISOString().slice(11, 23);
}

/**
 * The status tone of a level: one mapping, reused wherever a level is drawn
 * (the level column here, the level column of the search results).
 */
export function logLevelTone(level: string): LogLevelTone {
  return LEVEL_TONES[normalizeLevel(level)] ?? 'neutral';
}

/**
 * The level cell's colour, from `theme.colors` only. Errors and warnings take
 * the text tone of their status, info keeps body text, and debug, trace and
 * anything unrecognised stay muted.
 *
 * A11Y: the status fills measure below the WCAG AA 4.5:1 minimum for text
 * this size (`critical` 2.76:1 on `bg`, `warning` 3.56:1), so the level
 * column paints their text tones instead — `criticalText` at 6.45:1 on `bg`
 * and `warningText` at 10.69:1 — the substitution `theme.ts` documents and
 * `StateMessage` and `Field` follow. The status fills stay reserved for status
 * marks, so a red block still means something is wrong (AAP 0.7.5).
 */
export function logLevelColor(level: string): string {
  const normalized = normalizeLevel(level);
  const tone = logLevelTone(normalized);
  if (tone === 'critical') {
    return colors.criticalText;
  }
  if (tone === 'warning') {
    return colors.warningText;
  }
  return BODY_TEXT_LEVELS.has(normalized) ? colors.text : colors.textMuted;
}

const ROOT_STYLE: CSSProperties = {
  minWidth: 0,
};

const BODY_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[2],
  minWidth: 0,
};

const INDICATOR_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.tight,
  whiteSpace: 'nowrap',
};

const COUNT_STYLE: CSSProperties = {
  color: colors.textMuted,
  fontFamily: fonts.mono,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.tight,
  whiteSpace: 'nowrap',
};

const NOTICES_STYLE: CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: space[1],
};

const NOTICE_STYLE: CSSProperties = {
  margin: 0,
  color: colors.textMuted,
  fontFamily: fonts.body,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.normal,
  overflowWrap: 'break-word',
};

/**
 * The scroll region: a bounded well of monospace text. Nine steps of the
 * spacing scale (576px) holds roughly two dozen lines at the small type size
 * and keeps a long tail from stretching the page.
 */
const SCROLL_STYLE: CSSProperties = {
  overflowY: 'auto',
  maxHeight: `calc(${space[8]} * 9)`,
  paddingBlock: space[2],
  paddingInline: space[3],
  backgroundColor: colors.bg,
  color: colors.text,
  borderRadius: radii.md,
  fontFamily: fonts.mono,
  fontSize: fontSizes.xs,
  lineHeight: lineHeight.normal,
};

/**
 * One line: time, level, source and message as a wrapping flex row, so
 * consecutive rows still line up like a terminal while the message stays
 * readable at every width. The time and level cells keep a fixed flex basis —
 * never clipped, so their positions are identical on every row — the source
 * cell shrinks and ellipsises past its cap, and the message asks for a basis
 * wider than a narrow row can leave it (five steps of the spacing scale) so it
 * takes a line of its own at full row width there, growing to fill the space
 * its siblings leave once the row is wide enough to hold all four cells. The
 * wrap needs no breakpoint and no measurement: it follows the row's own width.
 */
const ROW_STYLE: CSSProperties = {
  display: 'flex',
  flexWrap: 'wrap',
  columnGap: space[3],
  rowGap: space[1],
  alignItems: 'baseline',
};

/** The time cell: a fixed 112px basis, so timestamps stay one aligned column. */
const TIME_STYLE: CSSProperties = {
  flexGrow: 0,
  flexShrink: 0,
  flexBasis: `calc(${space[8]} * 1.75)`,
  color: colors.textMuted,
  whiteSpace: 'nowrap',
};

/** The level cell: a fixed 80px basis beside the time, never clipped. */
const LEVEL_STYLE: CSSProperties = {
  flexGrow: 0,
  flexShrink: 0,
  flexBasis: `calc(${space[8]} * 1.25)`,
  whiteSpace: 'nowrap',
};

/**
 * The source (+ host) cell: sized by its content up to the 224px cap the column
 * has always had, shrinking and ellipsising inside that cap rather than pushing
 * the message off the row.
 */
const SOURCE_STYLE: CSSProperties = {
  flexGrow: 0,
  flexShrink: 1,
  flexBasis: 'auto',
  maxWidth: `calc(${space[8]} * 3.5)`,
  color: colors.text,
  whiteSpace: 'nowrap',
  overflow: 'hidden',
  textOverflow: 'ellipsis',
  minWidth: 0,
};

const HOST_STYLE: CSSProperties = {
  color: colors.textMuted,
};

const MESSAGE_STYLE: CSSProperties = {
  flexGrow: 1,
  flexShrink: 1,
  flexBasis: `calc(${space[8]} * 5)`,
  color: colors.text,
  whiteSpace: 'pre-wrap',
  overflowWrap: 'anywhere',
  minWidth: 0,
};

/**
 * Share of `--fv-color-primary` in a search hit's fill; the rest is `surface`.
 * A solid `primary` fill measures 4.19:1 against `colors.text`, below the
 * 4.5:1 AA minimum for the 12px message text, and painting the hit with
 * `colors.bg` instead measures 3.45:1, so the fill is blended the way `Tabs`
 * derives its selected fill: `color-mix()` over two tokens, which keeps
 * `colors.text` above 9:1 here and writes no colour literal.
 */
const HIGHLIGHT_PRIMARY_PERCENT = 22;

/** A search hit's fill: `surface` tinted with the brand token. */
const HIGHLIGHT_FILL = `color-mix(in srgb, ${colors.primary} ${HIGHLIGHT_PRIMARY_PERCENT}%, ${colors.surface})`;

const HIGHLIGHT_STYLE: CSSProperties = {
  color: colors.text,
  backgroundColor: HIGHLIGHT_FILL,
};

/** The matching-rows split of the passed rows: line rows in order, dropped total. */
interface PartitionedRows {
  readonly lineRows: readonly LogViewerLine[];
  readonly droppedTotal: number;
}

/**
 * Folds every dropped marker into one total and collects the line rows. The
 * total spans all rows passed in, including those the capped window will slice
 * away, so a dropped count can never be hidden by the window.
 */
function partitionRows(rows: readonly LogViewerRow[]): PartitionedRows {
  const lineRows: LogViewerLine[] = [];
  let droppedTotal = 0;
  for (const row of rows) {
    if (row.kind !== 'dropped') {
      lineRows.push(row);
      continue;
    }
    // The count comes from the tail buffer; a non-finite or negative value
    // would render as "-3 older lines dropped", so only whole positive counts
    // are added.
    if (Number.isFinite(row.count) && row.count > 0) {
      droppedTotal += Math.trunc(row.count);
    }
  }
  return { lineRows, droppedTotal };
}

/** Escapes a query for `RegExp` so `.*` and friends match literally. */
function escapeRegExp(literal: string): string {
  return literal.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

/**
 * A log message with every case-insensitive occurrence of `query` wrapped in a
 * `<mark>`: the viewer's message cell, and the one the fleet-wide search
 * results table calls so a search hit reads the same on both screens.
 * `split` with one capturing group puts the matches at the odd indices and the
 * surrounding text at the even ones, so the output is Text and `<mark>` nodes
 * only — never HTML. An empty query returns the message untouched, so a
 * caller need not branch on it.
 */
export function renderLogMessage(message: string, query: string): ReactNode {
  if (query === '') {
    return message;
  }
  const pattern = new RegExp(`(${escapeRegExp(query)})`, 'gi');
  const parts = message.split(pattern);
  if (parts.length < 2) {
    return message;
  }
  return parts.map((part, index) =>
    index % 2 === 1 ? (
      <mark key={`match-${String(index)}`} style={HIGHLIGHT_STYLE}>
        {part}
      </mark>
    ) : (
      part
    ),
  );
}

/** `1 line` / `3 lines`. */
function lineCountLabel(count: number): string {
  return `${String(count)} ${count === 1 ? 'line' : 'lines'}`;
}

/**
 * Monospace log output with follow-tail, a bounded window and search
 * highlighting. Presentational only: it holds the scroll pin, never the lines.
 */
export function LogViewer({ lines, follow = false, onSearch }: LogViewerProps): ReactElement {
  const [pinnedToBottom, setPinnedToBottom] = useState(true);
  const scrollRef = useRef<HTMLDivElement | null>(null);

  const { lineRows, droppedTotal } = partitionRows(lines);
  const totalLines = lineRows.length;
  const truncated = totalLines > MAX_RENDERED_ROWS;
  const visibleRows = truncated ? lineRows.slice(totalLines - MAX_RENDERED_ROWS) : lineRows;
  const isEmpty = totalLines === 0 && droppedTotal === 0;
  const query = onSearch?.query ?? '';

  // Writes the region's own `scrollTop` instead of calling `scrollIntoView` on
  // the end sentinel: `scrollIntoView` scrolls every scrollable ancestor up to
  // the document, so a live tail would push the page header and tab strip
  // off-screen on every arriving line. The write is an element property, so a
  // component test observes it directly; the bounded region is the same one
  // `ContainerLogDrawer` and `DeploymentProgress` keep at its end.
  const scrollToEnd = useCallback((): void => {
    const region = scrollRef.current;
    if (region === null) {
      return;
    }
    region.scrollTop = region.scrollHeight;
  }, []);

  const handleScroll = useCallback(
    (event: UIEvent<HTMLDivElement>): void => {
      const atBottom = isScrolledToBottom(event.currentTarget);
      setPinnedToBottom(atBottom);
      if (atBottom && follow) {
        scrollToEnd();
      }
    },
    [follow, scrollToEnd],
  );

  // New lines only move the view while the operator is following and pinned;
  // a paused view keeps its scroll position and still renders every line.
  useEffect(() => {
    if (!follow || !pinnedToBottom) {
      return;
    }
    scrollToEnd();
  }, [totalLines, follow, pinnedToBottom, scrollToEnd]);

  const handleJumpToLatest = useCallback((): void => {
    setPinnedToBottom(true);
    scrollToEnd();
  }, [scrollToEnd]);

  const followLabel = !follow
    ? 'Not following'
    : pinnedToBottom
      ? 'Following'
      : 'Paused — scrolled up';

  const actions = (
    <>
      <span data-testid="log-viewer-follow" style={INDICATOR_STYLE}>
        {followLabel}
      </span>
      {follow && !pinnedToBottom ? (
        <Button variant="secondary" size="sm" onClick={handleJumpToLatest}>
          Jump to latest
        </Button>
      ) : null}
      <span data-testid="log-viewer-count" style={COUNT_STYLE}>
        {lineCountLabel(totalLines)}
      </span>
    </>
  );

  const notices: ReactElement[] = [];
  if (droppedTotal > 0) {
    notices.push(
      <p key="dropped" data-testid="log-viewer-dropped" style={NOTICE_STYLE}>
        {`${String(droppedTotal)} older ${droppedTotal === 1 ? 'line' : 'lines'} dropped (bounded buffer)`}
      </p>,
    );
  }
  if (truncated) {
    notices.push(
      <p key="truncated" data-testid="log-viewer-truncated" style={NOTICE_STYLE}>
        {`Showing the last ${String(MAX_RENDERED_ROWS)} of ${String(totalLines)} lines`}
      </p>,
    );
  }

  // `aria-live` is off because a live tail can emit many lines per second and
  // announcing each one would flood a screen reader; the region is reachable
  // by its role and label when the operator wants to read it.
  return (
    <div data-testid="log-viewer" style={ROOT_STYLE}>
      <Card title={follow ? 'Log output — following' : 'Log output'} actions={actions}>
        <div style={BODY_STYLE}>
          {notices.length > 0 ? <div style={NOTICES_STYLE}>{notices}</div> : null}
          <div
            data-testid="log-viewer-scroll"
            role="log"
            tabIndex={0}
            aria-label="Log output"
            aria-live="off"
            onScroll={handleScroll}
            ref={scrollRef}
            style={SCROLL_STYLE}
          >
            {isEmpty ? (
              <StateMessage kind="empty" message="No lines yet" />
            ) : (
              visibleRows.map((row) => (
                <div key={row.key} data-testid="log-viewer-line" style={ROW_STYLE}>
                  <time dateTime={row.ts} title={row.ts} style={TIME_STYLE}>
                    {formatLogTime(row.ts)}
                  </time>
                  <span style={{ ...LEVEL_STYLE, color: logLevelColor(row.level) }}>
                    {row.level.toUpperCase()}
                  </span>
                  <span style={SOURCE_STYLE}>
                    {row.source}
                    {row.host === undefined || row.host === '' ? null : (
                      <>
                        {' '}
                        <span style={HOST_STYLE}>{row.host}</span>
                      </>
                    )}
                  </span>
                  <span style={MESSAGE_STYLE}>{renderLogMessage(row.message, query)}</span>
                </div>
              ))
            )}
            <div data-testid="log-viewer-end" aria-hidden="true" />
          </div>
        </div>
      </Card>
    </div>
  );
}

/**
 * Default export alongside the named one: consumers may import either form
 * (features/host/LogsTab.tsx, features/logs/LiveTailPanel.tsx, router.tsx).
 */
export default LogViewer;
