/**
 * LiveTailPanel — the pushed live log tail for one log source over
 * `WS /api/v1/logs/tail` (AAP 0.4.5, 0.7.3, 0.7.5, 0.10.2 row 6).
 *
 * One source, one socket, one bounded buffer. The server batches up to 200
 * lines or 500 ms into a `log` frame, so this panel never polls for lines and
 * never re-requests them over HTTP: every line it renders arrived on the
 * socket.
 *
 * Five rules shape the component:
 *
 * - Host names come from the fleet list, never from the line. A wire line
 *   names its host by `host_id` alone, so the socket owner reads the fleet
 *   list (`useHosts`) and resolves the display name onto each row it builds,
 *   as the stored rows on the same screen already do; a host the list does not
 *   carry keeps its identifier. The only HTTP this panel makes is the fleet
 *   read and the ticket mint — the lines themselves only ever arrive on the
 *   socket.
 * - The socket lives behind `RoleGate required="operator"` (AAP 0.7.3 gives the
 *   log tail the operator role). The gate wraps an inner component that owns
 *   every hook, so a `viewer` mounts nothing that could mint a ticket or open a
 *   socket — the refusal is structural rather than a check inside a handler.
 * - Single-use tickets (AAP 0.4.5). Every connection attempt, the first and
 *   each reconnect, mints its own 60-second ticket bound to `(host_id,
 *   source_id)`. The socket presents that pair on its query string, because the
 *   ticket's parameter digest is recomputed from the handshake's own query
 *   (backend `app/api/deps.py:log_tail_params`) and a mismatch is refused
 *   `4403`. No access token is ever placed in a URL and nothing is stored.
 * - Bounded buffering (AAP 0.4.5). The buffer holds at most `MAX_TAIL_LINES`
 *   lines; the oldest are discarded and counted, together with the frames the
 *   server itself coalesced (`LogTailFrame.dropped`), into the one
 *   `{ kind: 'dropped', count }` marker `LogViewer` renders as a notice. The
 *   viewer owns the DOM window and the scroll pin; this panel owns the buffer.
 * - Close codes are states, never swallowed. `4401`, `4403` and `4408` stop the
 *   stream for good and name their cause; an `end` frame whose reason is
 *   `source removed` is the distinct terminal state AAP 0.10.2 row 6 requires
 *   and never reconnects; `1001`, `1006`, `1011`, `1012`, `1000` and any other
 *   code schedule a reconnect from `TAIL_RECONNECT_DELAYS_MS` (last step
 *   repeating, ±20 % jitter) with a fresh ticket per attempt.
 * - A stopped stream is still shown. The page's Stop control flips the optional
 *   `running` prop to `false` instead of unmounting the panel: the connection
 *   effect opens nothing (no ticket, no socket), the buffered lines stay in
 *   `LogViewer` with `follow` off, and an empty `StateMessage` summarises how
 *   many lines were kept. With the prop absent or `true` the panel behaves
 *   exactly as a live tail.
 *
 * Accessibility: the one `role="status" aria-live="polite"` region on this
 * surface announces connection state changes only — minting, connecting, live,
 * paused, reconnecting with the close code, stopped with the reason, and the
 * page's own stop as `Stopped`. The log lines themselves are deliberately not
 * announced: `LogViewer` sets `aria-live="off"` on its scroll region because a
 * 500 ms batch would flood a screen reader. Two live regions for two different
 * facts, neither carrying the other's traffic.
 *
 * Determinism (AAP 0.14.2): the pure parts — the end-reason normaliser, the
 * frame decoder, the buffer append/drop reduction, the reconnect and stop
 * sentences and the delay table — are exported so they are testable without a
 * socket; the socket wiring stays thin and delegates to them.
 */
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import type { CSSProperties, ReactElement } from 'react';

import { ApiRequestError, mintTicket, wsUrl } from '../../api/client';
import { useHosts } from '../../api/queries';
import type { LogEntry, LogTailFrame, StreamTicket } from '../../api/types';
import { Button } from '../../components/ui/Button';
import { StateMessage } from '../../components/ui/StateMessage';
import { colors, fonts, fontSizes, lineHeight, space } from '../../theme';
import { RoleGate } from '../auth/RoleGate';
import { LogViewer, logLineKey } from './LogViewer';
import type { LogViewerRow } from './LogViewer';

/* ============================================================================
 * Exported contract (AAP 0.4.5, 0.7.3)
 * ========================================================================== */

/**
 * Hard cap on the lines the tail keeps. A busy source emits hundreds of lines a
 * second and the viewer renders every kept line as one DOM row (it windows the
 * DOM at `MAX_RENDERED_ROWS`, but the buffer is what a scroll-back reaches), so
 * the buffer is truncated to the newest lines and the discarded count is shown
 * rather than silently lost.
 */
export const MAX_TAIL_LINES = 2000;

/**
 * Reconnect delays in milliseconds. Each attempt takes the step at its index;
 * the last step repeats for every further attempt, so the operator sees
 * "Reconnecting — attempt N" instead of the panel going quiet, and the jitter
 * keeps a fleet of browsers from reconnecting in lockstep.
 */
export const TAIL_RECONNECT_DELAYS_MS: readonly number[] = [1000, 2000, 4000, 8000, 15000, 30000];

/**
 * Connection state of the tail (AAP 0.4.5). `paused` is the operator's own
 * pause; `stopped` is the page's own Stop, derived from `running` rather than
 * held in state so a stopped panel needs no state write to show it.
 */
export type TailStatus =
  | 'minting'
  | 'connecting'
  | 'open'
  | 'paused'
  | 'reconnecting'
  | 'closed'
  | 'stopped';

/**
 * Why the tail came to rest. `null` means no stream reason applies — the ticket
 * request itself failed, so there was never a socket to close.
 */
export type TailStopReason =
  | 'source_removed'
  | 'unauthorized'
  | 'forbidden'
  | 'expired'
  | 'closed_by_server'
  | 'unmounted'
  | null;

/** Props of {@link LiveTailPanel}. */
export interface LiveTailPanelProps {
  /** Host the source belongs to; part of the ticket scope and the socket query. */
  hostId: string;
  /** The `log_sources.id` to tail, as text: the ticket and the socket carry the number. */
  sourceId: string;
  /** Display only — the label this panel shows; the socket is keyed by ids. */
  sourceName?: string;
  /**
   * Whether the stream is live. Defaults to `true`, which is the panel a host's
   * Logs tab mounts. `false` is the page's Stop: no ticket is minted and no
   * socket opened, the status line reads `Stopped`, Pause is disabled, the
   * buffered lines stay readable without following, and a summary states how
   * many lines were kept.
   */
  running?: boolean;
}

/* ============================================================================
 * Frame decoding — the wire shape treated defensively (AAP 0.14.1)
 * ========================================================================== */

/**
 * A decoded inbound frame. `log` and `end` are the members `LogTailFrame`
 * declares (`api/types.ts`); `error` is the optional diagnostic frame a newer
 * server may send. Anything else — a ping, a pong, a malformed payload, a type
 * this union does not know — decodes to `null` so it leaves the panel exactly
 * as it was instead of tearing the stream down.
 */
export type TailFrame =
  | { type: 'log'; lines: LogEntry[]; dropped: number }
  | { type: 'end'; reason: string }
  | { type: 'error'; message: string };

/** The sentence an `error` frame with no usable message or code renders. */
const DEFAULT_ERROR_FRAME_MESSAGE = 'The log tail reported an error.';

/** The reason an `end` frame carries when the source was disabled or deleted. */
const SOURCE_REMOVED_NORMALISED = 'sourceremoved';

/**
 * The canonical form an `end` frame's reason is matched on: lower-cased with
 * every space, `_` and `-` removed, so `source removed`, `source_removed` and
 * `SOURCE-REMOVED` all read `sourceremoved`.
 */
export function normaliseEndReason(reason: string): string {
  return reason.toLowerCase().replace(/[\s_-]+/g, '');
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/**
 * The level of a wire line. `LogEntry.level` is the four-level union while the
 * backend's heuristic parse keeps a plain string with `info` as its documented
 * fallback (`app/schemas/logs.py`), so an unrecognised level lands on `info`
 * rather than being cast into the union.
 */
function wireLevel(value: unknown): LogEntry['level'] {
  if (value === 'debug' || value === 'info' || value === 'warn' || value === 'error') {
    return value;
  }
  return 'info';
}

/**
 * The store identity a wire line carries. `LogEntry.id` is the log store's
 * bigint identity; a line that arrives without a usable one is marked `NaN` so
 * `appendTailLines` falls back to its per-session counter instead of rendering
 * two lines under one key.
 */
function wireLineId(raw: Record<string, unknown>): number {
  const id = raw.id;
  return typeof id === 'number' && Number.isFinite(id) ? id : Number.NaN;
}

/** The usable lines of a frame's `lines` array; anything not a line is skipped. */
function decodeLogEntries(value: unknown): LogEntry[] {
  if (!Array.isArray(value)) {
    return [];
  }
  const entries: LogEntry[] = [];
  for (const raw of value) {
    if (!isRecord(raw)) {
      continue;
    }
    const { ts, message } = raw;
    // A line with no text and no instant has nothing the viewer can render.
    if (typeof ts !== 'string' || typeof message !== 'string') {
      continue;
    }
    entries.push({
      id: wireLineId(raw),
      ts,
      host_id: typeof raw.host_id === 'string' ? raw.host_id : '',
      source: typeof raw.source === 'string' ? raw.source : '',
      level: wireLevel(raw.level),
      message,
    });
  }
  return entries;
}

/** The coalesced-frame count of a `log` frame: whole, positive, or absent. */
function wireDropped(value: unknown): number | undefined {
  return typeof value === 'number' && Number.isFinite(value) && value > 0
    ? Math.trunc(value)
    : undefined;
}

/**
 * Rebuild the `log`/`end` members of `LogTailFrame` from a parsed JSON value,
 * or `null` when the value is neither. The result is held to the declared wire
 * contract, so a change to `LogTailFrame` in `api/types.ts` fails this file's
 * build rather than being silently dropped at runtime.
 */
function decodeLogTailFrame(parsed: Record<string, unknown>): LogTailFrame | null {
  if (parsed.type === 'log') {
    const lines = decodeLogEntries(parsed.lines);
    const dropped = wireDropped(parsed.dropped);
    if (lines.length === 0 && dropped === undefined) {
      // Neither a line nor a coalesced count: nothing to render.
      return null;
    }
    return { type: 'log', lines, dropped };
  }
  if (parsed.type === 'end') {
    return { type: 'end', reason: typeof parsed.reason === 'string' ? parsed.reason : '' };
  }
  return null;
}

/**
 * Decode one inbound socket frame, or `null` for anything this panel does not
 * act on (a heartbeat, a `pause`/`resume` echo, a payload that is not JSON).
 */
export function parseTailFrame(data: unknown): TailFrame | null {
  if (typeof data !== 'string') {
    return null;
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(data) as unknown;
  } catch {
    return null;
  }
  if (!isRecord(parsed) || typeof parsed.type !== 'string') {
    return null;
  }
  if (parsed.type === 'error') {
    const message = typeof parsed.message === 'string' ? parsed.message.trim() : '';
    const code = typeof parsed.code === 'string' ? parsed.code.trim() : '';
    return {
      type: 'error',
      message: message !== '' ? message : code !== '' ? code : DEFAULT_ERROR_FRAME_MESSAGE,
    };
  }
  const frame = decodeLogTailFrame(parsed);
  if (frame === null) {
    return null;
  }
  if (frame.type === 'end') {
    return { type: 'end', reason: frame.reason };
  }
  return { type: 'log', lines: frame.lines, dropped: frame.dropped ?? 0 };
}

/* ============================================================================
 * The bounded buffer (AAP 0.4.5)
 * ========================================================================== */

/** One buffered tail line: the entry as it arrived plus the key the viewer needs. */
export interface TailLine {
  /** Stable, never an array index: `${ts}:${id}`, or `${ts}#${seq}` without an id. */
  readonly key: string;
  /** The line itself. */
  readonly entry: LogEntry;
}

/**
 * The tail buffer and its drop tally. `dropped` counts both the lines this
 * buffer discarded to stay at `MAX_TAIL_LINES` and the lines the server
 * coalesced in its own bounded queue (`LogTailFrame.dropped`) — one tally, so
 * the operator reads a single count of everything that did not reach the
 * screen. `seq` is the monotonic per-session counter that keys lines which
 * arrived without a store identity.
 */
export interface TailBuffer {
  readonly lines: readonly TailLine[];
  readonly dropped: number;
  readonly seq: number;
}

/** The empty buffer a fresh session starts from. */
export const EMPTY_TAIL_BUFFER: TailBuffer = { lines: [], dropped: 0, seq: 0 };

/**
 * Append one batch and return the bounded result.
 *
 * The reduction is pure and returns the same object when the batch carries
 * nothing, so a heartbeat or a duplicate empty frame costs no render. Lines
 * past the cap drop the oldest and join the drop tally, which is what keeps a
 * chatty source from growing browser memory (AAP 0.4.5).
 */
export function appendTailLines(
  buffer: TailBuffer,
  incoming: readonly LogEntry[],
  coalesced = 0,
): TailBuffer {
  const serverDropped = Number.isFinite(coalesced) && coalesced > 0 ? Math.trunc(coalesced) : 0;
  if (incoming.length === 0 && serverDropped === 0) {
    return buffer;
  }

  let seq = buffer.seq;
  const lines: TailLine[] = [...buffer.lines];
  for (const entry of incoming) {
    let key: string;
    if (Number.isFinite(entry.id)) {
      key = logLineKey(entry.ts, entry.id);
    } else {
      seq += 1;
      key = `${entry.ts}#${String(seq)}`;
    }
    lines.push({ key, entry });
  }

  let dropped = buffer.dropped + serverDropped;
  const overflow = lines.length - MAX_TAIL_LINES;
  if (overflow > 0) {
    lines.splice(0, overflow);
    dropped += overflow;
  }
  return { lines, dropped, seq };
}

/**
 * The rows the viewer renders, oldest first: the one dropped-lines marker
 * (only while the tally is above zero) followed by the buffered lines.
 *
 * `host` is the fleet's display name for the line's `host_id` when `hostNames`
 * carries one: the wire line names its host by identifier only, so the panel —
 * which holds the fleet list — resolves the name onto the row it builds, the
 * way the stored rows do (LogViewer.tsx's `toLogViewerRows` contract). It falls
 * back to the identifier itself for a host the fleet list does not carry — a
 * loading or failed fleet read, or a host created since — so a line stays
 * attributable rather than losing its host (AAP 0.14.1), and a blank `host_id`
 * stays `''` so the viewer keeps omitting the host part of the cell.
 */
export function toTailRows(
  buffer: TailBuffer,
  hostNames?: ReadonlyMap<string, string>,
): LogViewerRow[] {
  const rows: LogViewerRow[] = [];
  if (buffer.dropped > 0) {
    rows.push({ kind: 'dropped', key: 'dropped', count: buffer.dropped });
  }
  for (const line of buffer.lines) {
    rows.push({
      key: line.key,
      ts: line.entry.ts,
      level: line.entry.level,
      source: line.entry.source,
      host: tailRowHost(line.entry.host_id, hostNames),
      message: line.entry.message,
    });
  }
  return rows;
}

/**
 * The host a tail row names in the SOURCE cell: the display name the fleet
 * list carries for `hostId`, else the identifier unchanged, and `''` for a line
 * that arrived without a host id — `LogViewer` omits the host cell for an empty
 * string, so a host-less line does not gain a placeholder.
 */
function tailRowHost(hostId: string, hostNames?: ReadonlyMap<string, string>): string {
  if (hostId === '') {
    return '';
  }
  const name = hostNames?.get(hostId);
  return name !== undefined && name.trim() !== '' ? name : hostId;
}

/* ============================================================================
 * Reconnect timing and the sentences the panel shows (AAP 0.7.5)
 * ========================================================================== */

/** ±20 % jitter, as a span around 1: a factor in [0.8, 1.2]. */
const JITTER_SPAN = 0.4;

/**
 * The un-jittered wait of reconnect attempt `attempt` (0-based): the step at
 * that index of `TAIL_RECONNECT_DELAYS_MS`, capped at the table's last step,
 * which every further attempt repeats.
 */
function baseDelayMs(attempt: number): number {
  const wanted = Math.max(0, Math.trunc(attempt));
  let delay = 0;
  let index = 0;
  for (const step of TAIL_RECONNECT_DELAYS_MS) {
    delay = step;
    if (index >= wanted) {
      break;
    }
    index += 1;
  }
  return delay;
}

/**
 * The wait before reconnect attempt `attempt` (0-based), with ±20 % jitter.
 * `random` is injected so a test can pin the jitter to either edge of the span
 * instead of asserting a range.
 */
export function reconnectDelayMs(attempt: number, random: number = Math.random()): number {
  const unit = Number.isFinite(random) ? Math.min(Math.max(random, 0), 1) : 0;
  const factor = 1 - JITTER_SPAN / 2 + unit * JITTER_SPAN;
  return Math.round(baseDelayMs(attempt) * factor);
}

/**
 * What the status region says while the tail reconnects: the attempt the
 * operator is on and the code the browser gave, with the browser's own reason
 * when it supplied one.
 */
export interface TailReconnectNotice {
  /** The close code, or `null` when the attempt failed before a socket opened. */
  readonly code: number | null;
  /** The reason the browser supplied, or the sentence of a failed ticket request. */
  readonly detail: string;
  /** 1-based attempt number. */
  readonly attempt: number;
}

/** The sentence for a close code the browser gave no reason for. */
export function defaultCloseReason(code: number): string {
  switch (code) {
    case 1000:
      return 'the server closed the stream';
    case 1001:
      return 'host or agent went away';
    case 1006:
      return 'the connection dropped';
    case 1011:
      return 'the server hit an internal error';
    case 1012:
      return 'the service is restarting';
    case 4401:
      return 'ticket expired or already used';
    case 4403:
      return 'ticket belongs to another session';
    case 4408:
      return 'session expired';
    default:
      return 'the connection closed';
  }
}

/** `Reconnecting — attempt N. Closed (CODE): reason.` — the code is always named. */
export function reconnectNoticeText(notice: TailReconnectNotice): string {
  const supplied = trimTrailingPeriod(notice.detail);
  const detail = supplied === '' ? defaultCloseReason(notice.code ?? 1006) : supplied;
  const closed = notice.code === null ? detail : `Closed (${String(notice.code)}): ${detail}`;
  return `Reconnecting — attempt ${String(notice.attempt)}. ${closed}.`;
}

/** Where the stream came to rest, and what the operator is shown about it. */
export interface TailStop {
  /** Why it stopped; `null` when no stream was established (a ticket failure). */
  readonly reason: TailStopReason;
  /** The browser's close code when a socket closed, else `null`. */
  readonly code: number | null;
  /** The end-frame reason, the close reason or the failure sentence, as received. */
  readonly detail: string | null;
}

function trimmed(value: string | null | undefined): string {
  return value === null || value === undefined ? '' : value.trim();
}

function trimTrailingPeriod(value: string): string {
  return value.trim().replace(/\.+$/, '');
}

/**
 * The sentence the terminal state renders. The `source_removed` wording is the
 * one AAP 0.10.2 row 6 requires; the code cases name their cause so an operator
 * knows whether to wait for the session or open a new tail.
 */
export function tailStopMessage(stop: TailStop): string {
  switch (stop.reason) {
    case 'source_removed':
      return 'This log source was removed. The live tail has stopped.';
    case 'unauthorized':
      return 'The stream ticket expired or was already used. The live tail has stopped.';
    case 'forbidden':
      return 'This ticket belongs to another session. The live tail has stopped.';
    case 'expired':
      return 'Your session expired. The live tail has stopped.';
    case 'closed_by_server': {
      const detail = trimmed(stop.detail);
      return detail === ''
        ? 'The server ended the live tail.'
        : `The server ended the live tail: ${detail}`;
    }
    case 'unmounted':
      return 'The live tail stopped.';
    case null: {
      const detail = trimmed(stop.detail);
      return detail === '' ? 'The live tail could not be opened.' : detail;
    }
  }
}

/**
 * The sentence the page's Stop leaves behind: how many lines the panel kept.
 * The count is the buffer's line count, whole and non-negative; one line reads
 * in the singular and zero or more in the plural.
 */
export function tailStoppedSummary(count: number): string {
  const buffered = Number.isFinite(count) && count > 0 ? Math.trunc(count) : 0;
  return `Live tail stopped — ${String(buffered)} ${buffered === 1 ? 'line' : 'lines'} buffered.`;
}

/**
 * The `role="status"` sentence for a stopped stream: the close code and the
 * reason the browser supplied, or the stop reason when the stream ended without
 * a code.
 */
export function tailStopStatusText(stop: TailStop): string {
  if (stop.code !== null) {
    const detail = trimmed(stop.detail);
    return `Closed (${String(stop.code)}): ${detail === '' ? defaultCloseReason(stop.code) : detail}`;
  }
  const detail = trimmed(stop.detail);
  switch (stop.reason) {
    case 'source_removed':
      return 'Closed: source removed';
    case 'unmounted':
      return 'Closed';
    case 'closed_by_server':
    case 'unauthorized':
    case 'forbidden':
    case 'expired':
      return detail === '' ? `Closed: ${stop.reason}` : `Closed: ${detail}`;
    case null:
      return detail === '' ? 'Stopped' : `Stopped: ${detail}`;
  }
}

/**
 * The one live region's text for every connection state. Kept pure and
 * exported so the exact wording — the `Paused` state and the numeric close code
 * included — is testable without a socket.
 */
export function tailStatusText(
  status: TailStatus,
  notice: TailReconnectNotice | null,
  stop: TailStop | null,
): string {
  switch (status) {
    case 'minting':
      return 'Requesting a stream ticket…';
    case 'connecting':
      return 'Connecting to the live tail…';
    case 'open':
      return 'Live';
    case 'paused':
      return 'Paused';
    case 'reconnecting':
      return notice === null ? 'Reconnecting…' : reconnectNoticeText(notice);
    case 'closed':
      return stop === null ? 'Closed' : tailStopStatusText(stop);
    case 'stopped':
      return 'Stopped';
  }
}


/* ============================================================================
 * Ticket failures
 * ========================================================================== */

/** What a failed ticket request means to the operator, and whether a retry could help. */
interface TicketFailure {
  readonly message: string;
  /** `true` when the same call returns the same refusal, so the tail stops. */
  readonly terminal: boolean;
}

/**
 * The sentence a failed `POST /api/v1/stream/tickets` renders.
 *
 * `429` names the `Retry-After` wait the server asked for (AAP 0.7.3 bounds the
 * ticket endpoint per user); `401` and `403` are refusals a retry cannot change,
 * so a reconnect attempt stops rather than looping against the handshake. A
 * transport failure or a `5xx` is worth another attempt.
 */
function ticketFailureFor(error: unknown): TicketFailure {
  if (error instanceof ApiRequestError) {
    if (error.status === 429) {
      const wait = error.retryAfterSeconds;
      return {
        message:
          wait === null
            ? 'Too many log tail requests — try again shortly.'
            : `Too many log tail requests — try again in ${String(wait)} s.`,
        terminal: false,
      };
    }
    if (error.status === 401) {
      return {
        message: 'Your session is not authorised to tail logs — sign in again.',
        terminal: true,
      };
    }
    if (error.status === 403) {
      return {
        message: 'Tailing a log source needs the operator role or above.',
        terminal: true,
      };
    }
    return {
      message: `The control plane could not issue a stream ticket: ${error.message}`,
      terminal: false,
    };
  }
  return { message: 'The live tail could not be opened: the ticket request failed.', terminal: false };
}

/* ============================================================================
 * The source id a ticket and the socket query carry
 * ========================================================================== */

/**
 * The positive integer `log_sources.id` the prop names, or `null` when it names
 * none. `TicketParams.source_id` is a number (`api/types.ts`) while the socket
 * handshake reads its parameters from the query string, so the id is parsed
 * once here and both ends spell the same decimal text.
 */
export function parseSourceId(sourceId: string): number | null {
  const trimmedId = sourceId.trim();
  if (!/^\d+$/.test(trimmedId)) {
    return null;
  }
  const value = Number(trimmedId);
  return Number.isSafeInteger(value) && value > 0 ? value : null;
}

/**
 * The close codes that end the tail for good: the ticket was spent or expired,
 * it belongs to another session, or the session itself expired. None of them
 * can be fixed by dialling again, so none reconnects (AAP 0.4.5, 0.7.3).
 */
const TERMINAL_CLOSE_CODES: Readonly<Record<number, Exclude<TailStopReason, null>>> = {
  4401: 'unauthorized',
  4403: 'forbidden',
  4408: 'expired',
};

/* ============================================================================
 * Styles — theme.ts tokens only (AAP 0.6.5)
 * ========================================================================== */

const styles = {
  root: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[3],
    minWidth: 0,
  },
  controls: {
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'center',
    gap: space[3],
    minWidth: 0,
  },
  /**
   * The connection state. Body colour and the small type size: the sentence
   * carries the state, and status colour stays reserved for status badges
   * (AAP 0.7.5).
   */
  status: {
    color: colors.text,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
    minWidth: 0,
    overflowWrap: 'break-word',
  },
  capacity: {
    color: colors.textMuted,
    fontFamily: fonts.mono,
    fontSize: fontSizes.xs,
    lineHeight: lineHeight.tight,
    whiteSpace: 'nowrap',
  },
} as const satisfies Record<string, CSSProperties>;

/* ============================================================================
 * LiveTailPanel
 * ========================================================================== */

/**
 * The live tail for one log source. The role gate wraps the whole stream, so a
 * `viewer` sees the reason they may not open it and nothing inside can mint a
 * ticket or open a socket (AAP 0.7.3).
 */
export function LiveTailPanel(props: LiveTailPanelProps): ReactElement {
  return (
    <RoleGate required="operator">
      <TailStream {...props} />
    </RoleGate>
  );
}

/**
 * The gate's child: settles the source id before any hook runs, so a value that
 * names no source opens nothing and asks the control plane for nothing.
 */
function TailStream({
  hostId,
  sourceId,
  sourceName,
  running = true,
}: LiveTailPanelProps): ReactElement {
  const sourceIdNumber = parseSourceId(sourceId);
  if (sourceIdNumber === null) {
    return (
      <StateMessage
        kind="error"
        message="This log source has no usable identifier, so there is nothing to tail."
      />
    );
  }
  // Keyed by the pair the stream is scoped to: a different source mounts a
  // fresh socket owner, so it can never inherit the previous source's buffered
  // lines, stop reason or pause state (AAP 0.4.5). A running flag that flips
  // keeps the owner mounted, so the buffer survives the stop.
  return (
    <TailSocket
      key={`${hostId}:${String(sourceIdNumber)}`}
      hostId={hostId}
      sourceId={sourceIdNumber}
      sourceName={sourceName}
      running={running}
    />
  );
}

/** The connection phases this component owns; `paused` is derived from the operator's pause. */
type ConnectionPhase = 'minting' | 'connecting' | 'open' | 'reconnecting' | 'closed';

/** Props of the inner socket owner. */
interface TailSocketProps {
  readonly hostId: string;
  readonly sourceId: number;
  readonly sourceName?: string;
  /** Whether the stream should connect; a flip to `false` closes it, keeping the buffer. */
  readonly running: boolean;
}

/**
 * The socket owner: mints a single-use ticket per attempt, keeps the bounded
 * buffer, sends `pause`/`resume` and turns every way the stream can end into a
 * visible state.
 */
function TailSocket({ hostId, sourceId, sourceName, running }: TailSocketProps): ReactElement {
  const [phase, setPhase] = useState<ConnectionPhase>('minting');
  const [paused, setPaused] = useState(false);
  const [buffer, setBuffer] = useState<TailBuffer>(EMPTY_TAIL_BUFFER);
  const [notice, setNotice] = useState<TailReconnectNotice | null>(null);
  const [stop, setStop] = useState<TailStop | null>(null);
  // Bumped by Retry: it re-runs the connection effect, which mints a fresh
  // ticket, because the previous one is single-use and already spent.
  const [generation, setGeneration] = useState(0);

  const socketRef = useRef<WebSocket | null>(null);
  const pausedRef = useRef(false);
  // True once this run's stream reached a terminal state, so the close event
  // of a socket the panel closed itself schedules no retry.
  const endedRef = useRef(false);

  // The fleet list, for the host names the SOURCE column prints: a tail line
  // carries `host_id` and no display name, so without this the column shows the
  // ULID while the stored rows beside it show the host's name. `useHosts` is
  // the fleet read every screen shares (AAP 0.7.1, 0.14.1) — the same
  // `['hosts', null]` entry the global Logs page already holds, at the fleet
  // fallback cadence AAP 0.4.5 sets, and the tail's own lines still arrive only
  // over the socket. It runs below the role gate, so a viewer fetches nothing.
  const hostsQuery = useHosts();
  const hostNames = useMemo(() => {
    const names = new Map<string, string>();
    // While the read is loading or has failed the map is empty, so every row
    // keeps the identifier it arrived with instead of a blank cell.
    for (const host of hostsQuery.data ?? []) {
      names.set(host.id, host.name);
    }
    return names;
  }, [hostsQuery.data]);

  useEffect(() => {
    pausedRef.current = paused;
  }, [paused]);

  /**
   * The connection lifecycle. `closing` belongs to this run of the effect: a
   * discarded run — React StrictMode's first invocation, a source change, a
   * Retry — can neither open a socket nor schedule a retry nor write state.
   */
  useEffect(() => {
    endedRef.current = false;
    if (!running) {
      // Stopped: no ticket is minted and no socket is created. Flipping to
      // `false` ran the previous run's cleanup, which closed its socket and
      // cleared its retry timer; the buffer stays for the stopped summary.
      return;
    }
    let closing = false;
    let socket: WebSocket | null = null;
    let retryTimer: ReturnType<typeof setTimeout> | null = null;
    let retryCount = 0;

    function clearRetry(): void {
      if (retryTimer !== null) {
        clearTimeout(retryTimer);
        retryTimer = null;
      }
    }

    function closeSocket(): void {
      const current = socket;
      socket = null;
      if (socketRef.current === current) {
        socketRef.current = null;
      }
      if (current !== null && current.readyState !== WebSocket.CLOSED) {
        current.close(1000);
      }
    }

    function stopStream(next: TailStop): void {
      endedRef.current = true;
      clearRetry();
      closeSocket();
      setNotice(null);
      setStop(next);
      setPhase('closed');
    }

    function scheduleReconnect(code: number | null, detail: string): void {
      retryCount += 1;
      const attempt = retryCount;
      const delay = reconnectDelayMs(attempt - 1, Math.random());
      setPhase('reconnecting');
      setNotice({ code, detail, attempt });
      retryTimer = setTimeout(() => {
        retryTimer = null;
        if (!closing) {
          connect();
        }
      }, delay);
    }

    function handleEndFrame(reason: string): void {
      if (normaliseEndReason(reason) === SOURCE_REMOVED_NORMALISED) {
        // The terminal state AAP 0.10.2 row 6 requires: the source is gone, so
        // nothing is left to reconnect to.
        stopStream({ reason: 'source_removed', code: null, detail: reason });
        return;
      }
      stopStream({ reason: 'closed_by_server', code: null, detail: reason });
    }

    function connect(): void {
      if (closing || endedRef.current) {
        return;
      }
      const isRetry = retryCount > 0;
      setPhase(isRetry ? 'reconnecting' : 'minting');

      void mintTicket({ resource: 'logs', params: { host_id: hostId, source_id: sourceId } })
        .then((ticket: StreamTicket) => {
          if (closing || endedRef.current) {
            return;
          }
          setPhase(isRetry ? 'reconnecting' : 'connecting');

          // The ticket is bound server-side to this `(host_id, source_id)` pair,
          // and the handshake recomputes that digest from its own query string,
          // so the pair travels with `?ticket=` — `wsUrl` keeps one separator
          // and exactly one ticket parameter. No access token is ever here.
          const url = wsUrl(
            `/logs/tail?host_id=${encodeURIComponent(hostId)}&source_id=${String(sourceId)}`,
            ticket.ticket,
          );

          const ws = new WebSocket(url);
          socket = ws;
          socketRef.current = ws;

          ws.onopen = () => {
            if (closing || endedRef.current) {
              return;
            }
            retryCount = 0;
            setNotice(null);
            // A restart from the page's Stop may begin from a terminal stop
            // reason left on screen; an open socket means the stream is live.
            setStop(null);
            setPhase('open');
            if (pausedRef.current && ws.readyState === WebSocket.OPEN) {
              // A new socket is unpaused on the server; the operator's pause is
              // re-sent so the state they chose survives the reconnect.
              ws.send(JSON.stringify({ type: 'pause' }));
            }
          };

          ws.onmessage = (event: MessageEvent<unknown>) => {
            if (closing || endedRef.current) {
              return;
            }
            const frame = parseTailFrame(event.data);
            if (frame === null) {
              return;
            }
            switch (frame.type) {
              case 'log':
                setBuffer((current) => appendTailLines(current, frame.lines, frame.dropped));
                break;
              case 'end':
                handleEndFrame(frame.reason);
                break;
              case 'error':
                stopStream({ reason: 'closed_by_server', code: null, detail: frame.message });
                break;
              default: {
                // `frame` is `never` here: a member added to `TailFrame` fails
                // the build until it has a case above (AAP 0.14.1).
                const exhaustiveCheck: never = frame;
                return exhaustiveCheck;
              }
            }
          };

          // A browser always follows a failed handshake with a close event that
          // carries the code (1006 for a refusal), so the close handler below is
          // the one place a lost connection is classified.
          ws.onerror = () => undefined;

          ws.onclose = (event: CloseEvent) => {
            if (closing || endedRef.current) {
              return;
            }
            if (socketRef.current === ws) {
              socketRef.current = null;
            }
            if (socket === ws) {
              socket = null;
            }
            const { code } = event;
            const reason = typeof event.reason === 'string' ? event.reason : '';
            const terminal = TERMINAL_CLOSE_CODES[code];
            if (terminal !== undefined) {
              stopStream({ reason: terminal, code, detail: reason });
              return;
            }
            // `1000` without an `end` frame, and `1001`, `1006`, `1011`, `1012`
            // and every other code: a fresh ticket and a new socket can recover,
            // so the tail retries with backoff instead of going quiet.
            scheduleReconnect(code, reason);
          };
        })
        .catch((error: unknown) => {
          if (closing || endedRef.current) {
            return;
          }
          const failure = ticketFailureFor(error);
          if (isRetry && !failure.terminal) {
            scheduleReconnect(null, failure.message);
            return;
          }
          stopStream({ reason: null, code: null, detail: failure.message });
        });
    }

    connect();

    return () => {
      // The "closing" flag the cleanup needs: it makes the socket events that
      // follow this teardown schedule no retry, and the timer is cleared here so
      // no attempt can fire after the panel is gone. An unmount is the
      // `unmounted` case — there is no surface left to show a message on — and a
      // source change mounts a fresh owner, so nothing carries over.
      closing = true;
      clearRetry();
      closeSocket();
      setNotice(null);
    };
  }, [generation, hostId, sourceId, running]);

  /** Pause or resume the pushed stream; the socket starts unpaused, so this is the only switch. */
  const togglePause = useCallback((): void => {
    const socket = socketRef.current;
    if (socket === null || socket.readyState !== WebSocket.OPEN) {
      return;
    }
    const next = !paused;
    socket.send(JSON.stringify({ type: next ? 'pause' : 'resume' }));
    setPaused(next);
  }, [paused]);

  /** Retry: start over on demand with a fresh ticket; the buffered lines stay readable. */
  const restart = useCallback((): void => {
    setStop(null);
    setNotice(null);
    setPaused(false);
    setPhase('minting');
    setGeneration((value) => value + 1);
  }, []);

  // The page's Stop is derived here rather than written into the phase state:
  // the effect body stays free of setState, and a stopped panel can never read
  // as paused or live.
  const status: TailStatus = !running ? 'stopped' : paused && phase === 'open' ? 'paused' : phase;
  const socketOpen = running && phase === 'open';
  const rows = toTailRows(buffer, hostNames);
  const label =
    sourceName !== undefined && sourceName.trim() !== ''
      ? sourceName.trim()
      : `source ${String(sourceId)}`;
  // Stopped always keeps the viewer mounted so the lines that arrived stay on
  // screen; otherwise the viewer waits until there is a buffer to show.
  const showViewer =
    !running || stop === null || buffer.lines.length > 0 || buffer.dropped > 0;

  return (
    <section aria-label={`Live tail for ${label}`} style={styles.root}>
      {/*
        The single polite live region of this surface: connection state only.
        The lines below are rendered by LogViewer, whose scroll region is
        `aria-live="off"` because a 500 ms batch would flood a screen reader.
      */}
      <div style={styles.controls}>
        <span role="status" aria-live="polite" data-testid="live-tail-status" style={styles.status}>
          {tailStatusText(status, notice, stop)}
        </span>
        <Button variant="secondary" size="sm" disabled={!socketOpen} onClick={togglePause}>
          {paused ? 'Resume live tail' : 'Pause live tail'}
        </Button>
        <span data-testid="live-tail-capacity" style={styles.capacity}>
          {`${String(buffer.lines.length)} lines buffered (cap ${String(MAX_TAIL_LINES)})`}
        </span>
      </div>
      {!running ? (
        <StateMessage kind="empty" message={tailStoppedSummary(buffer.lines.length)} />
      ) : stop === null ? null : (
        <StateMessage
          kind={stop.reason === null ? 'error' : 'empty'}
          message={tailStopMessage(stop)}
          onRetry={restart}
        />
      )}
      {/* Not wrapped in a Card: LogViewer renders its own (AAP 0.6.2). */}
      {showViewer ? <LogViewer lines={rows} follow={running && !paused} /> : null}
    </section>
  );
}

/**
 * Default export alongside the named one: consumers may import either form
 * (features/host/LogsTab.tsx, features/logs/LogsPage.tsx, router.tsx).
 */
export default LiveTailPanel;

