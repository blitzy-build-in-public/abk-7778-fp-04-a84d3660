/**
 * DeploymentProgress — one deployment's streamed output with a poll fallback
 * (plan 0.4.5, 0.7.1, 0.7.3, 0.7.5).
 *
 * The panel shows one deployment: the output the agent streams over
 * `WS /api/v1/deployments/{id}/stream`, the status that arrives with it, and
 * the terminal state the run ends in. Four plan rules shape the component:
 *
 * - The row is server state. `useDeployments` owns it and already carries the
 *   10 s poll while a deployment is `running` (plan 0.4.5), so this component
 *   wires no timer and no manual refetch — a second interval here would double
 *   the request rate and race the hook's cache. The push topic
 *   `deploy:<deployment_id>` only invalidates that query through
 *   `hooks/useStream.ts`; no envelope payload is stored here (plan 0.14.1).
 * - The output buffer is bounded (plan 0.4.5). At most `MAX_OUTPUT_LINES` lines
 *   are kept; the oldest are dropped and counted in a visible notice, and the
 *   buffer never grows without a cap.
 * - A socket that cannot be had degrades the panel instead of killing it
 *   (plan 0.4.5). The close code decides: `1000` ends the stream, `1001` and
 *   `1012` (host or backend restart) reconnect once, `4401` and `4403` (a
 *   rejected ticket) and `4404` (the id names no deployment) stop with a
 *   notice and never retry, and any other close retries with capped
 *   exponential backoff before falling back to poll-only mode, where the
 *   row's `output_excerpt` and the 10 s poll keep the operator informed. A
 *   socket still in its handshake is never aborted: closing a CONNECTING
 *   socket fails the handshake in the browser and throws away the replay the
 *   server would have delivered, so that close waits for the open.
 * - Single-use tickets (plan 0.4.5). Every connection — the first and each
 *   reconnect — mints its own ticket for `resource: 'stream'` and presents it
 *   as `?ticket=`; the access token never reaches a socket URL (plan 0.4.7).
 *
 * The lines are a local, bounded view of what the socket delivered and not a
 * cache of server state, so they live in component state. Every colour, length,
 * radius and font below is a `theme.ts` token and every control is a primitive
 * (plan 0.6.5).
 */
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import type { CSSProperties, ReactElement, UIEvent } from 'react';

import { ApiRequestError, mintTicket, wsUrl } from '../../api/client';
import { useDeployments } from '../../api/queries';
import type {
  Deployment,
  DeploymentFilters,
  DeploymentStatus,
  DeploymentStreamFrame,
} from '../../api/types';
import { StatusBadge } from '../../components/ui/Badge';
import type { StatusTone } from '../../components/ui/Badge';
import { Button } from '../../components/ui/Button';
import { Card } from '../../components/ui/Card';
import { StateMessage } from '../../components/ui/StateMessage';
import { Toast } from '../../components/ui/Toast';
import type { ToastTone } from '../../components/ui/Toast';
import { useStream } from '../../hooks/useStream';
import { colors, fonts, fontSizes, lineHeight, radii, space, spacePx } from '../../theme';

/* ============================================================================
 * Buffer, retry and layout constants
 * ========================================================================== */

/**
 * Hard cap on the lines the panel keeps. A chatty deploy step can print
 * thousands of lines and this list renders without a virtualisation library
 * (plan 0.9.2), so the buffer is truncated to the newest lines and the
 * discarded count is shown rather than silently lost (plan 0.4.5). Every line
 * kept is one DOM row, which is what makes this the number a later change must
 * not raise casually.
 */
const MAX_OUTPUT_LINES = 2000;

/**
 * Retry attempts after a dropped connection before the panel settles into
 * poll-only mode (plan 0.4.5). Five delays — 1 s, 2 s, 4 s, 8 s, 10 s — cover
 * about 25 s of outage, which outlasts a rolling backend restart without
 * hammering the handshake.
 */
const MAX_RETRY_ATTEMPTS = 5;

/** First retry delay, doubling per attempt up to `RETRY_CAP_MS`. */
const RETRY_BASE_MS = 1000;

/** Ceiling for one retry delay, before the jitter below is applied. */
const RETRY_CAP_MS = 10000;

/** Jitter applied to each retry delay: ±20 % of the capped value. */
const RETRY_JITTER = 0.2;

/**
 * How near the bottom, in pixels, the viewport must be for the panel to count
 * as following the newest line. A step of the spacing scale rather than a
 * literal length (plan 0.6.5).
 */
const FOLLOW_SLACK = spacePx[2];

/** Height ceiling of the output viewport: six steps of the largest spacing token. */
const OUTPUT_VIEWPORT_MAX_BLOCK = spacePx[8] * 6;

/* ============================================================================
 * Operator-facing sentences and labels
 * ========================================================================== */

/** Notice while the socket is unavailable and the 10 s poll carries the status. */
const POLL_ONLY_NOTICE = 'Live output unavailable — status is polling every 10 s.';

/** Notice when the handshake refused this caller's ticket (close 4401 or 4403). */
const TICKET_REJECTED_NOTICE =
  'Live output is unavailable (the stream ticket was rejected). Status keeps updating every 10 s.';

/**
 * Notice when the accepted socket names a deployment the server does not hold
 * (close 4404). No retry or reconnect can conjure the row, so the panel settles
 * here instead of polling.
 */
const DEPLOYMENT_NOT_FOUND_NOTICE = 'This deployment was not found — live output is unavailable.';

/** Label above output that came from the row's stored excerpt, not from a socket. */
const FALLBACK_LABEL = 'output so far (from status polling)';

/** Toast when the live stream is lost; the status poll still advances. */
const STREAM_LOST_TOAST = 'Live output disconnected — status still polling';

/** Toast when the deployment reaches `failed` (plan 0.6.2, 0.7.5). */
const FAILED_TOAST = 'Deployment failed';

/**
 * State message while the panel is waiting: for the first frame of a stream
 * that is still connecting, and for a row the list has not delivered yet.
 */
const WAITING_MESSAGE = 'Waiting for output…';

/** State message for a finished deployment that printed nothing at all. */
const EMPTY_MESSAGE = 'The deploy finished without output.';

/**
 * State message for a deployment id neither the list nor the caller's row
 * holds, shown only once a read that completed after this panel mounted found
 * no such row.
 */
const NOT_FOUND_MESSAGE = 'This deployment could not be loaded.';

/** Label of the manual reconnect that leaves poll-only mode. */
const RECONNECT_LABEL = 'Reconnect live output';

/** Label of the control that resumes auto-following the tail. */
const FOLLOW_LABEL = 'Follow output';

/* ============================================================================
 * Vocabulary
 * ========================================================================== */

/**
 * Lifecycle of the panel's live stream.
 *
 * `connecting` covers the first handshake and the backoff wait between
 * attempts; `live` is an open socket; `poll-only` is the settled fallback after
 * the attempts are exhausted; `rejected` is a ticket the server refused, which
 * no retry can fix (plan 0.4.5); `missing` is a deployment the progress socket
 * reported absent — a `4404` close — which no retry or reconnect can fix
 * either; `ended` is a stream that closed for good — the terminal status
 * arrived, or the server closed it with code 1000.
 */
type StreamPhase = 'connecting' | 'live' | 'poll-only' | 'rejected' | 'missing' | 'ended';

/**
 * A toast the panel owns. `Toast` has no provider and no global queue
 * (plan 0.9.2), so the screen that owns the event renders it.
 */
interface ToastState {
  readonly tone: ToastTone;
  readonly message: string;
}

/**
 * Badge tone and label per status (plan 0.7.5). `running` is neutral and never
 * `warning`, because warning means degraded.
 */
const STATUS_BADGES: Record<DeploymentStatus, { readonly tone: StatusTone; readonly label: string }> =
  {
    running: { tone: 'neutral', label: 'running' },
    succeeded: { tone: 'up', label: 'succeeded' },
    failed: { tone: 'critical', label: 'failed' },
  };

/**
 * The unfiltered deployment list, frozen at module scope: `useDeployments`
 * keys its cache on the filter object, so a fresh `{}` per render would create
 * a new query key on every render and refetch the list each time.
 */
const NO_FILTERS: DeploymentFilters = Object.freeze({});

/* ============================================================================
 * Frame decoding and formatting helpers
 * ========================================================================== */

/**
 * Decode one inbound frame of `WS /api/v1/deployments/{id}/stream`, or `null`
 * for anything that is not a frame that socket sends (plan 0.7.3).
 *
 * A non-string payload, a body that is not JSON, a JSON value that is not an
 * object and a `type` outside the published union all arrive as `null`, so a
 * malformed frame leaves the panel exactly as it was instead of tearing it
 * down (plan 0.14.1). An `output` frame without a string `line` is malformed;
 * a `status` frame whose `status` is outside `DeploymentStatus` is malformed;
 * a `to_sha` that is neither a string nor null is treated as absent rather than
 * discarding an otherwise usable status update.
 */
function parseDeploymentFrame(data: unknown): DeploymentStreamFrame | null {
  if (typeof data !== 'string') {
    return null;
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(data) as unknown;
  } catch {
    return null;
  }
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
    return null;
  }
  const type = 'type' in parsed ? parsed.type : undefined;
  if (type === 'output') {
    const line = 'line' in parsed ? parsed.line : undefined;
    if (typeof line !== 'string') {
      return null;
    }
    const stream = 'stream' in parsed ? parsed.stream : undefined;
    return { type: 'output', line, stream: stream === 'stderr' ? 'stderr' : 'stdout' };
  }
  if (type === 'status') {
    const status = 'status' in parsed ? parsed.status : undefined;
    if (status !== 'running' && status !== 'succeeded' && status !== 'failed') {
      return null;
    }
    const toSha = 'to_sha' in parsed ? parsed.to_sha : undefined;
    if (typeof toSha === 'string' || toSha === null) {
      return { type: 'status', status, to_sha: toSha };
    }
    return { type: 'status', status };
  }
  return null;
}

/**
 * True when a failed ticket mint is a refusal no retry can fix: a dead session
 * (`401`) or a caller below the `operator` role the socket requires (`403`).
 * A transport fault or a `5xx` is worth retrying with a fresh ticket.
 */
function isTicketRefusal(error: unknown): boolean {
  return error instanceof ApiRequestError && (error.status === 401 || error.status === 403);
}

/**
 * Split a stored `output_excerpt` into the lines the panel renders, capped at
 * `MAX_OUTPUT_LINES` so the fallback path obeys the same bound as the socket
 * path (plan 0.4.5). A trailing newline yields no extra empty row.
 */
function excerptLines(excerpt: string | null): { lines: string[]; dropped: number } {
  if (excerpt === null || excerpt === '') {
    return { lines: [], dropped: 0 };
  }
  const parts = excerpt.split(/\r?\n/);
  while (parts.length > 0 && parts[parts.length - 1] === '') {
    parts.pop();
  }
  if (parts.length <= MAX_OUTPUT_LINES) {
    return { lines: parts, dropped: 0 };
  }
  return {
    lines: parts.slice(parts.length - MAX_OUTPUT_LINES),
    dropped: parts.length - MAX_OUTPUT_LINES,
  };
}

/** The last line that carries text, or `null` when nothing printed (plan 0.7.5). */
function lastNonEmptyLine(lines: readonly string[]): string | null {
  for (let index = lines.length - 1; index >= 0; index -= 1) {
    const line = lines[index];
    if (line !== undefined && line.trim() !== '') {
      return line;
    }
  }
  return null;
}

/** The 7-character short form a commit sha is shown as; the full value is the tooltip. */
function shortSha(sha: string): string {
  return sha.slice(0, 7);
}

/**
 * The run's duration as `"1m 12s"`, or `null` while the run has no finish
 * timestamp or either timestamp is unparsable. Rounded to whole seconds,
 * clamped at zero so a clock step cannot print a negative duration.
 */
function formatDuration(startedAt: string, finishedAt: string | null): string | null {
  if (finishedAt === null) {
    return null;
  }
  const started = Date.parse(startedAt);
  const finished = Date.parse(finishedAt);
  if (Number.isNaN(started) || Number.isNaN(finished)) {
    return null;
  }
  const totalSeconds = Math.max(0, Math.round((finished - started) / 1000));
  const hours = Math.floor(totalSeconds / 3600);
  const minutes = Math.floor((totalSeconds % 3600) / 60);
  const seconds = totalSeconds % 60;
  if (hours > 0) {
    return `${String(hours)}h ${String(minutes)}m`;
  }
  if (minutes > 0) {
    return `${String(minutes)}m ${String(seconds)}s`;
  }
  return `${String(seconds)}s`;
}

/**
 * What a failed deployment leaves behind for the operator (plan 0.7.5): the
 * previous commit is still the rollback target, or there was none to roll back
 * to.
 */
function rollbackSentence(fromSha: string | null): string {
  if (fromSha === null || fromSha === '') {
    return 'No previous revision was recorded, so there is nothing to roll back to.';
  }
  return `The previous commit ${shortSha(fromSha)} is still the rollback target.`;
}

/* ============================================================================
 * Styles — theme.ts tokens only (plan 0.6.5)
 * ========================================================================== */

const styles = {
  body: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[3],
    minWidth: 0,
  },
  summary: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[1],
    minWidth: 0,
  },
  summaryLine: {
    margin: 0,
    color: colors.text,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
    overflowWrap: 'break-word',
    minWidth: 0,
  },
  /** A commit sha, a failing output line or any other machine value in the summary. */
  mono: {
    fontFamily: fonts.mono,
    fontSize: fontSizes.sm,
    color: colors.text,
  },
  /** A sha the run did not resolve: the word carries the absence, not a colour. */
  shaMissing: {
    fontFamily: fonts.mono,
    fontSize: fontSizes.sm,
    color: colors.textMuted,
  },
  /**
   * A notice sits above the output. Muted text rather than a status colour: the
   * sentence carries the meaning, and colour stays reserved for status badges
   * (plan 0.7.5).
   */
  notice: {
    margin: 0,
    color: colors.textMuted,
    fontFamily: fonts.body,
    fontSize: fontSizes.sm,
    lineHeight: lineHeight.normal,
    overflowWrap: 'break-word',
    minWidth: 0,
  },
  noticeRow: {
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'center',
    gap: space[3],
    minWidth: 0,
  },
  /**
   * The scroll viewport. `colors.control` is the fill one step below `surface`,
   * so the output well reads as a well inside the `Card` rather than as more of
   * the panel, and the height ceiling keeps a chatty deploy step from pushing
   * the rest of the screen off.
   */
  viewport: {
    display: 'flex',
    flexDirection: 'column',
    gap: space[1],
    padding: space[3],
    maxBlockSize: OUTPUT_VIEWPORT_MAX_BLOCK,
    overflowY: 'auto',
    backgroundColor: colors.control,
    color: colors.text,
    borderRadius: radii.md,
    fontFamily: fonts.mono,
    fontSize: fontSizes.xs,
    lineHeight: lineHeight.normal,
    minWidth: 0,
  },
  /** One output row: long lines wrap inside the viewport instead of scrolling sideways. */
  line: {
    whiteSpace: 'pre-wrap',
    overflowWrap: 'break-word',
    minWidth: 0,
  },
  trailingAction: {
    display: 'flex',
    justifyContent: 'flex-start',
    minWidth: 0,
  },
} as const satisfies Record<string, CSSProperties>;

/* ============================================================================
 * Small render helpers
 * ========================================================================== */

/** A commit sha shown short, with the full 40-character value as its tooltip. */
function ShaValue({ sha }: { readonly sha: string | null }): ReactElement {
  if (sha === null || sha === '') {
    return <span style={styles.shaMissing}>unknown</span>;
  }
  return (
    <span style={styles.mono} title={sha}>
      {shortSha(sha)}
    </span>
  );
}

/* ============================================================================
 * DeploymentProgress
 * ========================================================================== */

/** Props of {@link DeploymentProgress}. */
export interface DeploymentProgressProps {
  /**
   * The deployment to follow. Both forms are accepted: the number the API
   * returns (`Deployment.id`, `DeploymentAccepted.deployment_id`, plan 0.7.3)
   * and a pre-formatted string id. The component normalises it to a string
   * once, so either form resolves the same row and opens the same socket.
   */
  deploymentId: string | number;
  /** The row the caller already holds (from `DeploymentAccepted` + the list query), used until the list catches up. */
  initial?: Deployment;
  /** Called once when a terminal status (`succeeded` | `failed`) is observed. */
  onFinished?: (deployment: Deployment) => void;
}

/**
 * One deployment's progress: the row resolved from the deployment list (or the
 * caller's `initial` row until the list catches up), rendered by the stream
 * panel below once a row exists. Without a row there is nothing to stream and
 * nothing to show, so the panel names that state instead of drawing an empty
 * one (plan 0.7.5).
 *
 * A missing row is either a list that has not answered yet or a deployment the
 * list really does not hold, and the panel distinguishes the two from the
 * query's own lifecycle rather than from `isPending` alone (plan 0.14.1). The
 * unfiltered list this component reads is shared with whoever read it last: a
 * deploy or a rollback starts a new row and invalidates `['deployments']`, so a
 * panel mounted right afterwards can meet a cached list that does not hold the
 * new row yet while its refetch is in flight. `isPending` is false there —
 * data is cached — and reading that as "not found" showed the error card for a
 * deployment that was about to load. The loading state therefore holds while
 * the absent row is unproven: while the first read is pending, or while the
 * list has not completed a read since this observer mounted and is either
 * fetching or stale. `isStale` covers the render before the mount refetch has
 * started, and `isFetchedAfterMount` keeps a later background poll from
 * flipping a confirmed not-found back to loading.
 */
export function DeploymentProgress({
  deploymentId,
  initial,
  onFinished,
}: DeploymentProgressProps): ReactElement {
  // The 10 s poll fallback for an active run is this hook's own
  // `refetchInterval`: it polls while any row is `running` and stops the moment
  // none is. This component therefore owns no timer and no manual refetch —
  // one here would double the request rate and race the hook's cache
  // (plan 0.4.5).
  const { data, isPending, isFetching, isFetchedAfterMount, isStale } = useDeployments(NO_FILTERS);

  // `Deployment.id` and `DeploymentAccepted.deployment_id` are numbers on the
  // wire (plan 0.7.3) while the row match, the stream panel's React key and the
  // `deploy:<id>` topic are all strings, so the id is normalised once here and
  // every use below reads this one value. Comparing the raw prop against the
  // row's stringified id would miss a numeric id and land on the not-found
  // state instead of the deployment.
  const id = String(deploymentId);

  const row = useMemo<Deployment | null>(() => {
    const match = data?.find((candidate) => String(candidate.id) === id);
    return match ?? initial ?? null;
  }, [data, id, initial]);

  // The absent row is still unproven until a read completes after this
  // observer mounted: `isPending` is the first-load case, and the second clause
  // is the cached-but-not-yet-refetched list a deploy or a rollback leaves
  // behind. Once a post-mount read has finished, the row's absence is a fact —
  // a later background poll must not turn the error card back into the loading
  // one, which is what gating on `isFetchedAfterMount` holds.
  const awaitingRow = isPending || (!isFetchedAfterMount && (isFetching || isStale));

  if (row === null) {
    return (
      <Card title="Deployment output">
        <StateMessage
          kind={awaitingRow ? 'loading' : 'error'}
          message={awaitingRow ? WAITING_MESSAGE : NOT_FOUND_MESSAGE}
        />
      </Card>
    );
  }

  // Keyed on the deployment: a new id is a new run, so the buffer, the retry
  // counters and every ref below start fresh instead of inheriting the last
  // deployment's state.
  return (
    <DeploymentOutputStream
      key={id}
      deploymentId={id}
      row={row}
      onFinished={onFinished}
    />
  );
}

/* ============================================================================
 * The stream panel
 * ========================================================================== */

interface DeploymentOutputStreamProps {
  deploymentId: string;
  /** The freshest row the deployment list or the caller's `initial` prop holds. */
  row: Deployment;
  onFinished?: (deployment: Deployment) => void;
}

/**
 * One deployment's output and status: the socket that streams it, the bounded
 * buffer that renders it and the terminal state that ends both.
 */
function DeploymentOutputStream({
  deploymentId,
  row,
  onFinished,
}: DeploymentOutputStreamProps): ReactElement {
  const [lines, setLines] = useState<readonly string[]>([]);
  const [droppedCount, setDroppedCount] = useState(0);
  const [phase, setPhase] = useState<StreamPhase>('connecting');
  const [streamStatus, setStreamStatus] = useState<DeploymentStatus | null>(null);
  const [streamToSha, setStreamToSha] = useState<string | null | undefined>(undefined);
  const [socketDelivered, setSocketDelivered] = useState(false);
  const [following, setFollowing] = useState(true);
  const [reconnectNonce, setReconnectNonce] = useState(0);
  const [toast, setToast] = useState<ToastState | null>(null);

  // The mirrors of the buffer and the socket, kept beside the state because a
  // burst of frames is handled in one task and every append must see the buffer
  // the previous frame left (plan 0.4.5).
  const linesRef = useRef<readonly string[]>([]);
  const droppedRef = useRef(0);
  const socketRef = useRef<WebSocket | null>(null);
  const statusRef = useRef<DeploymentStatus>(row.status);
  const malformedRef = useRef(0);
  const finishedRef = useRef<DeploymentStatus | null>(null);
  const failedToastRef = useRef(false);
  const streamLostToastRef = useRef(false);
  const followingRef = useRef(true);
  const viewportRef = useRef<HTMLDivElement | null>(null);
  const onFinishedRef = useRef(onFinished);

  const status: DeploymentStatus = streamStatus ?? row.status;
  const resolvedToSha: string | null = streamToSha ?? row.to_sha;
  const currentRow = useMemo<Deployment>(
    () => ({ ...row, status, to_sha: resolvedToSha }),
    [row, status, resolvedToSha],
  );
  const terminal = status !== 'running';

  // `onFinished` lives in a ref so a parent re-rendering with a fresh arrow
  // does not re-run the terminal effect below.
  useEffect(() => {
    onFinishedRef.current = onFinished;
  }, [onFinished]);

  // The status the socket's callbacks read: they run outside React's render and
  // must see the status of the current commit, not the one the effect started
  // under. A run that reaches a terminal status ends its socket here as well, so
  // a status the 10 s poll observed closes a socket the stream has not closed
  // itself yet (plan 0.4.5). A socket still CONNECTING is left alone: aborting
  // the handshake makes the browser fail the connection and throws away the
  // excerpt and terminal status the server replays to every new socket (plan
  // 0.7.3), so the socket opens, delivers that replay and `handleFrame` ends it.
  useEffect(() => {
    statusRef.current = status;
    if (status === 'running') {
      return;
    }
    const socket = socketRef.current;
    if (socket === null) {
      return;
    }
    if (socket.readyState === WebSocket.CONNECTING) {
      return;
    }
    socketRef.current = null;
    socket.onopen = null;
    socket.onmessage = null;
    socket.onclose = null;
    socket.onerror = null;
    if (socket.readyState === WebSocket.OPEN) {
      socket.close(1000);
    }
    setPhase('ended');
  }, [status]);

  const { subscribe, unsubscribe } = useStream();
  const subscribeRef = useRef(subscribe);
  const unsubscribeRef = useRef(unsubscribe);

  useEffect(() => {
    subscribeRef.current = subscribe;
    unsubscribeRef.current = unsubscribe;
  }, [subscribe, unsubscribe]);

  // `deploy:<id>` is the topic the backend publishes `deployment.status` on
  // (plan 0.4.5). The stream hook turns that envelope into a query invalidation
  // and never hands the payload here (plan 0.14.1), so a `stream.lagged`
  // envelope needs nothing beyond the refetch the hook performs. The two
  // functions are read through refs, so this effect is keyed on the deployment
  // alone: a fresh identity per render would release and re-hold the topic on
  // every render, and a missing cleanup would leak the hold on unmount.
  useEffect(() => {
    const topic = `deploy:${deploymentId}`;
    subscribeRef.current([topic]);
    return () => {
      unsubscribeRef.current([topic]);
    };
  }, [deploymentId]);

  // The live output socket: one connection per attempt, its own single-use
  // ticket, the close-code policy and the poll-only fallback (plan 0.4.5).
  useEffect(() => {
    let cancelled = false;
    let socket: WebSocket | null = null;
    let retryTimer: ReturnType<typeof setTimeout> | null = null;
    let retryAttempts = 0;
    let restartReconnectUsed = false;
    let delivered = false;

    const resetBuffer = (): void => {
      linesRef.current = [];
      droppedRef.current = 0;
      delivered = false;
      setLines([]);
      setDroppedCount(0);
      setSocketDelivered(false);
    };

    const markDelivered = (): void => {
      if (delivered) {
        return;
      }
      delivered = true;
      setSocketDelivered(true);
    };

    /** Append one line, trimming the oldest past the cap and counting the drops. */
    const appendLine = (line: string): void => {
      markDelivered();
      const next = [...linesRef.current, line];
      let dropped = 0;
      if (next.length > MAX_OUTPUT_LINES) {
        dropped = next.length - MAX_OUTPUT_LINES;
        next.splice(0, dropped);
      }
      linesRef.current = next;
      if (dropped > 0) {
        droppedRef.current += dropped;
        setDroppedCount(droppedRef.current);
      }
      setLines(next);
    };

    /**
     * Settle into a degraded mode: poll-only when the attempts ran out or the
     * socket could not open, rejected when the handshake refused the ticket.
     * The toast fires once per panel, because the status poll keeps the screen
     * working and a repeat would be noise.
     */
    const degrade = (next: 'poll-only' | 'rejected'): void => {
      setPhase(next);
      if (streamLostToastRef.current) {
        return;
      }
      streamLostToastRef.current = true;
      setToast({ tone: 'info', message: STREAM_LOST_TOAST });
    };

    const detach = (target: WebSocket): void => {
      target.onopen = null;
      target.onmessage = null;
      target.onclose = null;
      target.onerror = null;
      if (socket === target) {
        socket = null;
      }
      if (socketRef.current === target) {
        socketRef.current = null;
      }
    };

    const closeSocket = (target: WebSocket, code: number): void => {
      detach(target);
      if (target.readyState === WebSocket.OPEN) {
        target.close(code);
        return;
      }
      if (target.readyState === WebSocket.CONNECTING) {
        // Closing a socket whose handshake is still in flight aborts the
        // connection and makes the browser log a handshake failure, so the close
        // waits for the open: the socket then closes cleanly with the same code
        // (plan 0.4.5).
        target.onopen = () => {
          target.onopen = null;
          target.close(code);
        };
      }
    };

    const scheduleRetry = (): void => {
      if (cancelled) {
        return;
      }
      if (statusRef.current !== 'running') {
        // A finished run has no further output to wait for.
        setPhase('ended');
        return;
      }
      if (retryAttempts >= MAX_RETRY_ATTEMPTS) {
        degrade('poll-only');
        return;
      }
      retryAttempts += 1;
      const capped = Math.min(RETRY_CAP_MS, RETRY_BASE_MS * 2 ** (retryAttempts - 1));
      const delay = Math.round(capped * (1 + (Math.random() * 2 - 1) * RETRY_JITTER));
      setPhase('connecting');
      retryTimer = setTimeout(() => {
        retryTimer = null;
        if (cancelled) {
          return;
        }
        if (statusRef.current !== 'running') {
          setPhase('ended');
          return;
        }
        connect();
      }, delay);
    };

    const handleFrame = (target: WebSocket, data: unknown): void => {
      const frame = parseDeploymentFrame(data);
      if (frame === null) {
        // A malformed frame leaves the panel exactly as it was: it is counted
        // and skipped, and nothing throws out of a socket handler.
        malformedRef.current += 1;
        return;
      }
      markDelivered();
      if (frame.type === 'output') {
        appendLine(frame.line);
        return;
      }
      setStreamStatus(frame.status);
      if (frame.to_sha !== undefined) {
        setStreamToSha(frame.to_sha);
      }
      if (frame.status !== 'running') {
        // The run ended: nothing more is coming, so the socket has served its
        // purpose and is closed from this side (plan 0.4.5).
        closeSocket(target, 1000);
        setPhase('ended');
      }
    };

    /**
     * The close-code policy (plan 0.4.5): `1000` ends the stream, `1001` and
     * `1012` say the host or the backend restarted and get one fresh-ticket
     * reconnect, `4401` and `4403` are a refused ticket that no retry can fix,
     * `4404` says the id names no deployment and ends the stream in a state of
     * its own with no retry, and every other code is a dropped connection that
     * backs off and retries.
     */
    const handleClose = (target: WebSocket, code: number): void => {
      if (cancelled || socket !== target) {
        return;
      }
      detach(target);
      if (code === 1000) {
        setPhase('ended');
        return;
      }
      if (code === 4401 || code === 4403) {
        degrade('rejected');
        return;
      }
      if (code === 4404) {
        // The accepted socket names a deployment the server does not hold: a
        // retry would mint another ticket for the same absent row and the
        // poll-only toast would claim a status that is not polling, so the
        // panel ends the stream here.
        setPhase('missing');
        return;
      }
      if (code === 1001 || code === 1012) {
        if (statusRef.current !== 'running') {
          setPhase('ended');
          return;
        }
        if (restartReconnectUsed) {
          degrade('poll-only');
          return;
        }
        restartReconnectUsed = true;
        connect();
        return;
      }
      scheduleRetry();
    };

    const connect = (): void => {
      if (cancelled) {
        return;
      }
      // The server replays the run's excerpt first on every connection, so the
      // buffer starts empty on each attempt: appending a replay to lines the
      // previous attempt already delivered would duplicate them.
      resetBuffer();
      void (async () => {
        let ticket: string;
        try {
          const minted = await mintTicket({ resource: 'stream', params: {} });
          ticket = minted.ticket;
        } catch (error: unknown) {
          if (cancelled) {
            return;
          }
          if (isTicketRefusal(error)) {
            degrade('rejected');
            return;
          }
          scheduleRetry();
          return;
        }
        if (cancelled) {
          return;
        }
        let ws: WebSocket;
        try {
          ws = new WebSocket(wsUrl(`/api/v1/deployments/${deploymentId}/stream`, ticket));
        } catch {
          // A URL the browser refuses is a connection that never opened; the
          // retry policy decides what follows.
          scheduleRetry();
          return;
        }
        socket = ws;
        socketRef.current = ws;
        ws.onopen = () => {
          if (cancelled || socket !== ws) {
            return;
          }
          setPhase('live');
        };
        ws.onmessage = (event: MessageEvent) => {
          if (cancelled || socket !== ws) {
            return;
          }
          handleFrame(ws, event.data);
        };
        ws.onclose = (event: CloseEvent) => {
          handleClose(ws, event.code);
        };
      })();
    };

    connect();

    return () => {
      cancelled = true;
      if (retryTimer !== null) {
        clearTimeout(retryTimer);
        retryTimer = null;
      }
      if (socket !== null) {
        closeSocket(socket, 1000);
      }
      // Nothing from this deployment's buffer may outlive its socket: the next
      // mount either replays the excerpt again or shows nothing at all.
      resetBuffer();
    };
    // `connect` reads the deployment id and the refs above; a fresh
    // `reconnectNonce` is the operator's manual retry, and nothing else re-runs
    // this effect — a refetch of the row must not tear down a healthy socket.
  }, [deploymentId, reconnectNonce]);

  // A terminal status is reported once: `finishedRef` makes a refetch, a
  // re-render or a duplicate `status` frame a no-op (plan 0.7.5).
  useEffect(() => {
    if (status === 'running') {
      return;
    }
    if (finishedRef.current === status) {
      return;
    }
    finishedRef.current = status;
    onFinishedRef.current?.(currentRow);
    if (status === 'failed' && !failedToastRef.current) {
      failedToastRef.current = true;
      setToast({ tone: 'error', message: FAILED_TOAST });
    }
  }, [currentRow, status]);

  /**
   * The stored excerpt, rendered only when the socket never delivered a single
   * frame (plan 0.4.5). While the socket is healthy the server's own replay is
   * the output, so seeding the buffer from the excerpt would duplicate it.
   */
  const fallback = useMemo(() => excerptLines(row.output_excerpt), [row.output_excerpt]);
  const socketSettled =
    phase === 'poll-only' || phase === 'rejected' || phase === 'missing' || phase === 'ended';
  const showFallback = !socketDelivered && socketSettled && fallback.lines.length > 0;
  const displayedLines: readonly string[] = showFallback ? fallback.lines : lines;
  const totalDropped = droppedCount + (showFallback ? fallback.dropped : 0);

  // Keep the newest line in view while following, and leave the scroll position
  // to the operator once they scroll away.
  useEffect(() => {
    if (!followingRef.current) {
      return;
    }
    const viewport = viewportRef.current;
    if (viewport === null) {
      return;
    }
    viewport.scrollTop = viewport.scrollHeight;
  }, [displayedLines]);

  const handleScroll = useCallback((event: UIEvent<HTMLDivElement>): void => {
    const viewport = event.currentTarget;
    const atBottom =
      viewport.scrollHeight - viewport.scrollTop - viewport.clientHeight <= FOLLOW_SLACK;
    followingRef.current = atBottom;
    setFollowing(atBottom);
  }, []);

  const handleFollow = useCallback((): void => {
    followingRef.current = true;
    setFollowing(true);
    const viewport = viewportRef.current;
    if (viewport !== null) {
      viewport.scrollTop = viewport.scrollHeight;
    }
  }, []);

  const handleReconnect = useCallback((): void => {
    setReconnectNonce((nonce) => nonce + 1);
  }, []);

  const handleDismissToast = useCallback((): void => {
    setToast(null);
  }, []);

  const badge = STATUS_BADGES[status];
  const failingStep = status === 'failed' ? lastNonEmptyLine(displayedLines) : null;
  const duration = terminal ? formatDuration(row.started_at, row.finished_at) : null;

  return (
    <>
      <Card title="Deployment output" actions={<StatusBadge tone={badge.tone} label={badge.label} />}>
        <div style={styles.body}>
          {status === 'succeeded' ? (
            <div style={styles.summary}>
              <p style={styles.summaryLine}>
                <span>Commit </span>
                <ShaValue sha={currentRow.from_sha} />
                <span aria-hidden="true"> → </span>
                <ShaValue sha={currentRow.to_sha} />
              </p>
              {duration === null ? null : (
                <p style={styles.summaryLine}>{`Duration ${duration}`}</p>
              )}
            </div>
          ) : null}
          {status === 'failed' ? (
            <div style={styles.summary}>
              {failingStep === null ? null : (
                <p style={styles.summaryLine}>
                  <span>Failing step: </span>
                  <span style={styles.mono}>{failingStep}</span>
                </p>
              )}
              <p style={styles.summaryLine}>{rollbackSentence(currentRow.from_sha)}</p>
            </div>
          ) : null}
          {totalDropped > 0 ? (
            <p role="status" style={styles.notice}>
              {`${String(totalDropped)} earlier lines dropped`}
            </p>
          ) : null}
          {phase === 'poll-only' ? (
            <div style={styles.noticeRow}>
              <p role="status" style={styles.notice}>
                {POLL_ONLY_NOTICE}
              </p>
              <Button variant="secondary" size="sm" onClick={handleReconnect}>
                {RECONNECT_LABEL}
              </Button>
            </div>
          ) : null}
          {phase === 'rejected' ? (
            <p role="status" style={styles.notice}>
              {TICKET_REJECTED_NOTICE}
            </p>
          ) : null}
          {phase === 'missing' ? (
            <p role="status" style={styles.notice}>
              {DEPLOYMENT_NOT_FOUND_NOTICE}
            </p>
          ) : null}
          {showFallback ? <p style={styles.notice}>{FALLBACK_LABEL}</p> : null}
          {displayedLines.length > 0 ? (
            <div
              ref={viewportRef}
              role="log"
              aria-live="off"
              aria-label="Deployment output"
              tabIndex={0}
              style={styles.viewport}
              onScroll={handleScroll}
            >
              {displayedLines.map((line, index) => (
                // The buffer is append-only plain text trimmed from the front,
                // so the row index is the only key a line has and no row holds
                // state that could stick to the wrong line.
                <div key={index} style={styles.line}>
                  {line === '' ? ' ' : line}
                </div>
              ))}
            </div>
          ) : terminal && phase !== 'connecting' ? (
            <StateMessage kind="empty" message={EMPTY_MESSAGE} />
          ) : (
            <StateMessage kind="loading" message={WAITING_MESSAGE} />
          )}
          {displayedLines.length > 0 && !following ? (
            <div style={styles.trailingAction}>
              <Button variant="secondary" size="sm" onClick={handleFollow}>
                {FOLLOW_LABEL}
              </Button>
            </div>
          ) : null}
        </div>
      </Card>
      {toast === null ? null : (
        <Toast tone={toast.tone} message={toast.message} onDismiss={handleDismissToast} />
      )}
    </>
  );
}


export default DeploymentProgress;

