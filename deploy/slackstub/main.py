#!/usr/bin/env python3
"""Slack incoming-webhook stand-in for the Fleetview local stack.

What this process is
--------------------
A standard-library-only HTTP receiver that stands in for a Slack incoming
webhook, so Fleetview's alert delivery is provable without a Slack workspace.
Every webhook POST is recorded for assertion, and a fail switch makes the
backend's retry, ``Retry-After``, circuit-breaker and
``notification_deliveries.status=failed`` behaviour reproducible.

How it runs
-----------
Compose starts it on the stock Python image with no dependencies installed:

    python /app/slackstub/main.py      # python:3.12.16-slim-trixie, port 8099

A reviewer can also run ``python3 deploy/slackstub/main.py`` from any
directory.  The process binds ``HOST`` (default ``0.0.0.0``) on ``PORT``
(default ``8099``), speaks plain HTTP (plan 0.9.2 keeps TLS termination out of
the local stack) and writes nothing to disk.  All state is process memory, so
a restart is a clean slate: no records, the fail switch back at 200, and the
sequence counter back at zero.

Plan items this file serves
---------------------------
* 0.5.5 - ``deploy/slackstub`` is "stdlib http.server, no dependencies"; the
  image table runs ``deploy/slackstub/main.py`` on ``python:3.12.16-slim-trixie``
  to record Slack webhook POSTs for assertions.
* 0.4.1 - component ``slackstub`` records Slack webhook POSTs for assertions
  and inspection, listens on 8099 and is called only by the backend.
* 0.3.3 - the backend POSTs JSON (``text`` + Block Kit section) to the Slack
  incoming webhook over its async HTTP client; a ``429`` honours
  ``Retry-After`` and the sender is serialised to stay under Slack's
  ~1 message/second.
* 0.4.6 - the delivery policy the fail switch exercises: 10 s per-attempt
  timeout, up to 3 attempts with 1s/2s/4s backoff, a circuit breaker opening
  after 5 consecutive failures for 60 s, and per-channel failure isolation.
* 0.10.1 - ``GET /_health`` answering is what proves the service healthy in
  ``make verify``'s eight-service preflight.
* 0.10.2 row 4 - the stub holds one POST carrying the alert facts
  (``GET /_recorded``); a stub answering 500 marks one delivery ``failed``
  while the email still arrives.
* 0.8.1 / 0.11.1 - this is the only file the tree and the file-creation plan
  list under ``deploy/slackstub/``.

HTTP surface
------------
Every path starting with ``/_`` is reserved for control, so no webhook URL can
collide with a control endpoint.  A POST to any other path is a webhook POST
(real Slack webhooks look like ``/services/T000/B000/XXXX``, so the whole path
is accepted and recorded verbatim).

    POST    any path not starting with /_   record it, answer the mode status
    GET     /_health                        200 ok, record count, mode status
    HEAD    /_health                        the GET headers, no body
    GET     /_recorded                      200 array of records, oldest first
    DELETE  /_recorded                      200 {"ok": true, "cleared": n}
    GET     /_mode                          200 the current fail switch
    POST    /_mode                          200 the fail switch after the change

    other method on a control path          405 with an Allow header
    any method on an unknown /_ path        404 {"ok": false, "error": "not_found"}
    non-POST on a non-control path          405 with Allow: POST

Every answer is JSON with ``Content-Type: application/json; charset=utf-8`` and
an accurate ``Content-Length``; no HTML error page is ever sent.  Error bodies
are ``{"ok": false, "error": "<code>"}`` with an optional ``"detail"``; the
codes are ``not_found``, ``method_not_allowed``, ``invalid_mode``,
``payload_too_large``, ``request_timeout``, ``forced_failure`` and
``ratelimited``.

Request framing is repaired before any answer goes out, whichever route answers
it: a route that does not read the request body - a 404, a 405, the control
reads and the delete, ``GET /_mode`` - drains that body first when a
``Content-Length`` within ``MAX_REQUEST_BYTES`` or a chunked
``Transfer-Encoding`` frames it, so the connection can carry the next request.
Where the body cannot be drained, the connection is closed after the answer with
``Connection: close``: a body larger than the cap, a ``Content-Length`` that is
not a plain digit count, two ``Content-Length`` headers, a ``Transfer-Encoding``
this receiver cannot frame (anything but chunked), both framings at once, or no
framing at all on a method that carries a body (``POST``, ``PUT``, ``PATCH``) -
the last of which a webhook POST and ``POST /_mode`` read as empty.  Body bytes
therefore never sit in a kept-alive connection's read buffer to be parsed as the
next request, and a body-less ``GET`` or ``HEAD`` keeps its connection alive.

A declared body must also arrive within ``BODY_READ_TIMEOUT_SECONDS``, a total
deadline for the whole body rather than an idle wait between reads: a client
that declares a length and then withholds the bytes, or trickles them too
slowly, cannot hold a handler thread.  The routes that read a body answer
``408`` with ``error: request_timeout`` when the deadline expires, a route that
only drains one answers with its own status, and the connection closes in both
cases.  A client that closes the connection with its body incomplete is
answered at once rather than at the deadline, exactly as before.

The fail switch (``POST /_mode``)
---------------------------------
``{"status": 200..599, "retry_after": int >= 0 | null, "fail_next": int >= 0 |
null}``.  ``status`` is required.  ``retry_after`` goes out as the
``Retry-After`` header of every forced non-2xx answer.  ``fail_next`` limits the
mode to the next N webhook POSTs (``null`` keeps it until changed, ``0``
behaves as 200), which is how "two failures then success" - the third attempt
of 0.4.6's retry policy - is made provable.  An optional ``body`` key is echoed
as ``"detail"`` in forced answers.

Caps
----
``MAX_RECORDS`` (500), ``MAX_RETAINED_BYTES`` (8 MiB of JSON-encoded records),
``MAX_REQUEST_BYTES`` (1 MiB, else 413 and nothing recorded) and
``MAX_RAW_BODY_CHARS`` (16 KiB kept of a body that failed to parse).  Oldest
records are dropped first and the drop count is reported in the
``X-Dropped-Count`` header of ``GET /_recorded``.

Output
------
One flushed ``key=value`` access-log line per request on stdout and nothing
else; the startup line and any handler error go to stderr.
"""

from __future__ import annotations

import json
import os
import signal
import sys
import threading
import time
import traceback
from collections import deque
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, NamedTuple

# Far more records than any one assertion needs - a handful of alerts times the
# three attempts of the 0.4.6 retry policy - while still bounding a retry storm.
MAX_RECORDS = 500

# A byte ceiling as well as a count ceiling: 500 records holding large bodies
# would still be hundreds of megabytes.  A record's size is the UTF-8 length of
# the JSON encoding GET /_recorded serves for it.
MAX_RETAINED_BYTES = 8 * 1024 * 1024

# A real Slack payload is a few kilobytes.  A larger declared body is answered
# with 413 before any of it is read, so the receiver never buffers an unbounded
# request.
MAX_REQUEST_BYTES = 1 * 1024 * 1024

# The only place an unparsed body is kept, and only when JSON parsing failed: a
# malformed webhook POST stays observable without keeping its whole length.
MAX_RAW_BODY_CHARS = 16384

# How long a declared request body has to arrive, as a total deadline for the
# whole body rather than an idle timeout between reads: a client that sends a
# Content-Length and then withholds the bytes, or trickles them too slowly,
# would otherwise hold this handler thread and its connection for as long as it
# liked.  The window is shorter than the backend's 10 s per-attempt delivery
# timeout (0.4.6), so a stalled sender reads this answer instead of timing out
# first, and long enough to move a MAX_REQUEST_BYTES body over the compose
# network.  Connections stay blocking between requests on purpose: the backend
# pools keep-alive connections to this receiver, and an idle timeout here would
# close one between two alerts that are minutes apart.
BODY_READ_TIMEOUT_SECONDS = 5.0

DEFAULT_HOST = "0.0.0.0"
DEFAULT_PORT = 8099

# One access-log line is written with a single stdout write while this lock is
# held, so concurrent handler threads can never interleave half a line each.
_STDOUT_LOCK = threading.Lock()

# Every path starting with "/_" is the control namespace, unreachable from a
# webhook URL.  Allowed methods per control path, in Allow-header order.
CONTROL_METHODS: dict[str, tuple[str, ...]] = {
    "/_health": ("GET", "HEAD"),
    "/_recorded": ("GET", "DELETE"),
    "/_mode": ("GET", "POST"),
}

# Methods whose request carries a body as a matter of course.  One of these sent
# with neither Content-Length nor a chunked Transfer-Encoding cannot be shown to
# be empty, so a route that answers without reading it closes the connection
# rather than leave bytes the client still sends to be parsed as a new request.
BODY_METHODS = frozenset({"POST", "PUT", "PATCH"})


def _iso_millis(moment: datetime) -> str:
    """Format a UTC instant as ISO 8601 at millisecond precision, Z suffixed."""
    return moment.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _strict_int(value: Any) -> int | None:
    """Return value when it is an integer; JSON booleans are not integers here."""
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value


def _log_token(value: str) -> str:
    """Percent-escape whitespace and control characters to keep a log line flat."""
    if not value:
        return "-"
    return "".join(
        char if char.isprintable() and not char.isspace() else f"%{ord(char):02X}"
        for char in value
    )


def _parse_mode_request(body: bytes) -> tuple[dict[str, Any] | None, str | None]:
    """Validate a POST /_mode body.  Returns (fields, None) or (None, detail)."""
    try:
        payload = json.loads(body.decode("utf-8", errors="replace"))
    except ValueError as exc:
        return None, f"mode body is not valid JSON: {exc}"
    if not isinstance(payload, dict):
        return None, "mode body must be a JSON object"

    status = _strict_int(payload.get("status"))
    if status is None or not 200 <= status <= 599:
        return None, "status is required and must be an integer in 200..599"

    retry_after: int | None = None
    if payload.get("retry_after") is not None:
        retry_after = _strict_int(payload["retry_after"])
        if retry_after is None or retry_after < 0:
            return None, "retry_after must be an integer >= 0 or null"

    fail_next: int | None = None
    if payload.get("fail_next") is not None:
        fail_next = _strict_int(payload["fail_next"])
        if fail_next is None or fail_next < 0:
            return None, "fail_next must be an integer >= 0 or null"

    detail_raw = payload.get("body")
    detail: str | None
    if detail_raw is None:
        detail = None
    elif isinstance(detail_raw, str):
        detail = detail_raw
    else:
        detail = json.dumps(detail_raw, ensure_ascii=False)

    fields = {
        "status": status,
        "retry_after": retry_after,
        "fail_next": fail_next,
        "detail": detail,
    }
    return fields, None


def _parse_webhook_body(body: bytes) -> tuple[Any, str | None, str | None, bool]:
    """Decode one webhook body into (parsed, parse_error, raw_body, truncated).

    A body that is not JSON is still answered with the mode status: a webhook
    receiver answers the status, it does not reject the sender's formatting.
    """
    text = body.decode("utf-8", errors="replace")
    try:
        return json.loads(text), None, None, False
    except ValueError as exc:
        truncated = len(text) > MAX_RAW_BODY_CHARS
        kept = text[:MAX_RAW_BODY_CHARS]
        return None, str(exc) or exc.__class__.__name__, kept, truncated


def _forced_payload(status: int, detail: str | None) -> dict[str, Any]:
    """Build the body of a forced non-2xx answer: Slack-shaped for 429, generic else."""
    if status == 429:
        payload: dict[str, Any] = {"ok": False, "error": "ratelimited"}
    else:
        payload = {"ok": False, "error": "forced_failure", "status": status}
    if detail:
        payload["detail"] = detail
    return payload


class _Stored(NamedTuple):
    """What storing one webhook POST decided: its seq and the answer to send."""

    seq: int
    status: int
    retry_after: int | None
    detail: str | None
    dropped: int


class _Result(NamedTuple):
    """What one request answered, for the access-log line."""

    status: int
    content_length: int
    record_seq: int | None = None
    mode_status: int | None = None
    dropped: int = 0


class StubState:
    """All mutable state of one stub process, guarded by one lock.

    Nothing is written to disk: a restart begins with an empty record list, the
    fail switch at 200 and the sequence counter at zero.
    """

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.records: deque[dict[str, Any]] = deque()
        self.record_sizes: deque[int] = deque()
        self.retained_bytes = 0
        self.seq = 0
        self.dropped = 0
        self.mode_status = 200
        self.mode_retry_after: int | None = None
        self.mode_detail: str | None = None
        self.fail_remaining: int | None = None
        self.webhook_posts = 0

    def health_snapshot(self) -> tuple[int, int]:
        """Return (record count, mode status) for GET /_health."""
        with self.lock:
            return len(self.records), self.mode_status

    def recorded_snapshot(self) -> tuple[list[dict[str, Any]], int]:
        """Return (records oldest first, dropped count) for GET /_recorded."""
        with self.lock:
            return list(self.records), self.dropped

    def clear_records(self) -> int:
        """Empty the store and return how many records were cleared.

        The sequence counter and webhook_posts survive on purpose: a record
        created after a clear must never reuse a seq an assertion already saw.
        """
        with self.lock:
            cleared = len(self.records)
            self.records.clear()
            self.record_sizes.clear()
            self.retained_bytes = 0
            self.dropped = 0
            return cleared

    def mode_snapshot(self) -> dict[str, Any]:
        """Return the current fail switch for GET /_mode without changing it."""
        with self.lock:
            return self._mode_snapshot_locked()

    def set_mode(
        self,
        status: int,
        retry_after: int | None,
        fail_next: int | None,
        detail: str | None,
    ) -> dict[str, Any]:
        """Replace the fail switch and return its new state."""
        with self.lock:
            self.mode_status = status
            self.mode_retry_after = retry_after
            self.fail_remaining = fail_next
            self.mode_detail = detail
            return self._mode_snapshot_locked()

    def _mode_snapshot_locked(self) -> dict[str, Any]:
        return {
            "status": self.mode_status,
            "retry_after": self.mode_retry_after,
            "fail_remaining": self.fail_remaining,
            "webhook_posts": self.webhook_posts,
        }

    def add_webhook_record(self, fields: dict[str, Any]) -> _Stored:
        """Resolve the mode, assign seq and store the record in one critical section.

        Every webhook POST is recorded before it is answered, whatever status the
        fail switch returns: how many attempts were answered 5xx or 429 is the
        evidence the end-to-end suite asserts on, and it exists only if the failed
        attempts are kept.  The record therefore carries ``status_returned``.
        """
        with self.lock:
            self.webhook_posts += 1
            status, retry_after, detail = self._resolve_status_locked()
            self.seq += 1
            record = {
                "seq": self.seq,
                **fields,
                "status_returned": status,
                "retry_after": retry_after,
            }
            size = len(json.dumps(record, ensure_ascii=False).encode("utf-8"))
            self.records.append(record)
            self.record_sizes.append(size)
            self.retained_bytes += size

            dropped = 0
            while len(self.records) > MAX_RECORDS or (
                self.retained_bytes > MAX_RETAINED_BYTES and len(self.records) > 1
            ):
                self.records.popleft()
                self.retained_bytes -= self.record_sizes.popleft()
                self.dropped += 1
                dropped += 1

            return _Stored(self.seq, status, retry_after, detail, dropped)

    def _resolve_status_locked(self) -> tuple[int, int | None, str | None]:
        """Pick the status this webhook POST is answered with, burning fail_next.

        A fail_next of 0 means no further failures; a positive fail_next is spent
        one webhook POST at a time and the mode_status stays readable as given.
        """
        if self.fail_remaining == 0:
            return 200, None, None
        status = self.mode_status
        if self.fail_remaining is not None:
            self.fail_remaining -= 1
        if 200 <= status < 300:
            return 200, None, None
        return status, self.mode_retry_after, self.mode_detail


class StubHandler(BaseHTTPRequestHandler):
    """One handler for the control namespace, for webhook POSTs and for errors."""

    protocol_version = "HTTP/1.1"
    server_version = "fleetview-slackstub/1.0"
    sys_version = ""
    server: StubServer

    # Lets an error path tell whether a response has already gone out.
    _response_started = False

    # Whether the body of the request in hand has been consumed or its removal
    # arranged: the routes that read a body set it through _read_body, and the
    # rest are drained by _discard_body before their answer goes out.
    _body_consumed = False

    @property
    def _state(self) -> StubState:
        return self.server.state

    # -- verbs -------------------------------------------------------------

    def do_GET(self) -> None:
        self._dispatch("GET")

    def do_HEAD(self) -> None:
        self._dispatch("HEAD")

    def do_POST(self) -> None:
        self._dispatch("POST")

    def do_PUT(self) -> None:
        self._dispatch("PUT")

    def do_PATCH(self) -> None:
        self._dispatch("PATCH")

    def do_DELETE(self) -> None:
        self._dispatch("DELETE")

    def do_OPTIONS(self) -> None:
        self._dispatch("OPTIONS")

    # -- routing -----------------------------------------------------------

    def _dispatch(self, method: str) -> None:
        """Route one request: control paths here, any other POST to the store."""
        started = time.perf_counter()
        raw_path = self.path
        path = raw_path.split("?", 1)[0]
        self._response_started = False
        self._body_consumed = False
        result = _Result(500, 0)

        try:
            if path.startswith("/_"):
                result = self._handle_control(method, path)
            elif method == "POST":
                result = self._handle_webhook(raw_path)
            else:
                length = self._send_json(
                    405,
                    {"ok": False, "error": "method_not_allowed"},
                    headers={"Allow": "POST"},
                )
                result = _Result(405, length)
        except (BrokenPipeError, ConnectionResetError):
            # The backend's 10 s per-attempt timeout (0.4.6) can close the socket
            # before the answer is written; nothing is left to answer to.
            self.close_connection = True
        except Exception:  # noqa: BLE001 - a handler must never take the receiver down
            # A defect here must not kill the receiver, and a traceback per request
            # is not a log: report one error on stderr, answer 500 when nothing has
            # gone out yet, and close the connection.
            sys.stderr.write(f"slackstub: error handling {method} {raw_path}\n")
            sys.stderr.write(traceback.format_exc())
            sys.stderr.flush()
            self.close_connection = True
            if not self._response_started:
                payload = {"ok": False, "error": "internal_error"}
                result = _Result(500, self._send_json(500, payload))

        self._log_request(method=method, path=raw_path, result=result, started=started)

    def _handle_control(self, method: str, path: str) -> _Result:
        """Answer a path under the reserved /_ namespace."""
        allowed = CONTROL_METHODS.get(path)
        if allowed is None:
            payload = {"ok": False, "error": "not_found"}
            return _Result(404, self._send_json(404, payload))
        if method not in allowed:
            length = self._send_json(
                405,
                {"ok": False, "error": "method_not_allowed"},
                headers={"Allow": ", ".join(allowed)},
            )
            return _Result(405, length)

        if path == "/_health":
            recorded, mode_status = self._state.health_snapshot()
            payload = {
                "ok": True,
                "status": "ok",
                "recorded": recorded,
                "mode_status": mode_status,
            }
            return _Result(200, self._send_json(200, payload))

        if path == "/_recorded":
            if method == "DELETE":
                cleared = self._state.clear_records()
                payload = {"ok": True, "cleared": cleared}
                return _Result(200, self._send_json(200, payload))
            records, dropped = self._state.recorded_snapshot()
            length = self._send_json(
                200,
                records,
                headers={
                    "X-Recorded-Count": str(len(records)),
                    "X-Dropped-Count": str(dropped),
                },
            )
            return _Result(200, length)

        # /_mode
        if method == "POST":
            body, failure = self._read_body()
            if failure is not None:
                status, payload = failure
                return _Result(status, self._send_json(status, payload))
            status, payload = self._apply_mode(body)
            return _Result(status, self._send_json(status, payload))
        return _Result(200, self._send_json(200, self._state.mode_snapshot()))

    def _handle_webhook(self, raw_path: str) -> _Result:
        """Record one webhook POST and answer the status the fail switch resolves."""
        body, failure = self._read_body()
        if failure is not None:
            failure_status, failure_payload = failure
            length = self._send_json(failure_status, failure_payload)
            return _Result(failure_status, length)

        parsed, parse_error, raw_body, truncated = _parse_webhook_body(body)
        text: str | None = None
        blocks: list[Any] | None = None
        if isinstance(parsed, dict):
            if isinstance(parsed.get("text"), str):
                text = parsed["text"]
            if isinstance(parsed.get("blocks"), list):
                blocks = parsed["blocks"]

        moment = datetime.now(UTC)
        fields: dict[str, Any] = {
            "received_at": _iso_millis(moment),
            "received_at_ms": int(moment.timestamp() * 1000),
            "method": "POST",
            "path": raw_path,
            "client": self._client_label(),
            "content_type": self.headers.get("Content-Type", ""),
            "content_length": len(body),
            "headers": {key.lower(): value for key, value in self.headers.items()},
            "body": parsed,
            "body_parse_error": parse_error,
            "raw_body": raw_body,
            "raw_body_truncated": truncated,
            "text": text,
            "blocks": blocks,
        }
        stored = self._state.add_webhook_record(fields)

        response_headers: dict[str, str] = {}
        if 200 <= stored.status < 300:
            payload: dict[str, Any] = {"ok": True}
        else:
            payload = _forced_payload(stored.status, stored.detail)
            if stored.retry_after is not None:
                response_headers["Retry-After"] = str(stored.retry_after)
        length = self._send_json(stored.status, payload, headers=response_headers)
        return _Result(
            status=stored.status,
            content_length=length,
            record_seq=stored.seq,
            mode_status=stored.status,
            dropped=stored.dropped,
        )

    def _apply_mode(self, body: bytes) -> tuple[int, dict[str, Any]]:
        """Validate a POST /_mode body and apply it, or answer 400 invalid_mode."""
        fields, error = _parse_mode_request(body)
        if fields is None:
            payload: dict[str, Any] = {
                "ok": False,
                "error": "invalid_mode",
                "detail": error,
            }
            return 400, payload
        snapshot = self._state.set_mode(
            fields["status"],
            fields["retry_after"],
            fields["fail_next"],
            fields["detail"],
        )
        return 200, snapshot

    # -- request bodies ----------------------------------------------------

    def _discard_body(self) -> None:
        """Leave the connection framed when a route answers without reading its body.

        Only two routes read a body (a webhook POST and ``POST /_mode``); every
        other answer - 404, 405, the control reads, ``GET /_mode`` - goes out
        with the request's body still in ``rfile``.  On an HTTP/1.1 keep-alive
        connection those bytes would be parsed as the next request, so the body
        is drained before the answer when its framing allows it, and the
        connection is closed when it does not.

        A connection already closing needs neither: the client gets no second
        request on it, and ``send_error``'s answers (a malformed request line,
        say) arrive here without a parsed header block to inspect.
        """
        if self.close_connection:
            return
        transfer_encoding = self.headers.get("Transfer-Encoding", "").lower()
        if (
            "chunked" in transfer_encoding
            or self.headers.get("Content-Length") is not None
        ):
            # A framed body is drained within MAX_REQUEST_BYTES - a length of zero
            # reads nothing - and _read_body closes the connection for every
            # framing it cannot read or bound.  The drained bytes are dropped.
            self._read_body()
            return
        if self.command in BODY_METHODS:
            # Nothing frames a body, and this method carries one: the framing is
            # missing rather than the body - close, because a client that did send
            # one leaves it where the next request line is read from.
            self.close_connection = True

    def _read_body(self) -> tuple[bytes, tuple[int, dict[str, Any]] | None]:
        """Read the request body, bounded by MAX_REQUEST_BYTES.

        Returns (body, None) on success, or (b"", (status, payload)) when the body
        cannot be read within the cap.  An oversized body is refused before a byte
        of it is read, which is what keeps this receiver's memory bounded.

        Every framing this method cannot read or bound closes the connection, the
        unframed case included: a body with neither Content-Length nor a chunked
        Transfer-Encoding is empty, and anything a client still sends after the
        header block would otherwise be parsed as the next request on a kept-alive
        connection.  Two Content-Length headers are refused as the smuggling
        shape they are: which of them frames this message is in dispute.

        The request's framing is accounted for from here on - its body is read or
        the connection is closing - so the answer that follows does not drain it
        again.

        The body itself must arrive within BODY_READ_TIMEOUT_SECONDS of the
        framing being settled: a body read that hits the deadline answers 408
        and closes the connection rather than holding this handler thread until
        the client decides to send or to close.
        """
        self._body_consumed = True
        declared_lengths = self.headers.get_all("Content-Length") or []
        raw_length = declared_lengths[0] if declared_lengths else None
        # Every Transfer-Encoding field counts, not just the first: which coding
        # frames the body is the peers' shared assumption about this message, and
        # reading only the first header could disagree with the sender's proxy.
        transfer_encoding = ", ".join(
            self.headers.get_all("Transfer-Encoding") or []
        ).lower()

        if len(declared_lengths) > 1:
            # Two Content-Length headers are the same smuggling shape as
            # Content-Length together with Transfer-Encoding: the two ends can
            # disagree about where this message ends.  Refuse it and close.
            self.close_connection = True
            return b"", (
                400,
                {
                    "ok": False,
                    "error": "bad_request",
                    "detail": "more than one Content-Length given",
                },
            )

        deadline = time.monotonic() + BODY_READ_TIMEOUT_SECONDS
        if "chunked" in transfer_encoding:
            if raw_length is not None:
                # Both headers present is a request-smuggling shape: refuse and close.
                self.close_connection = True
                return b"", (
                    400,
                    {
                        "ok": False,
                        "error": "bad_request",
                        "detail": "both Content-Length and Transfer-Encoding given",
                    },
                )
            try:
                return self._read_chunked(deadline)
            except TimeoutError:
                return self._body_timed_out()

        if transfer_encoding:
            # A Transfer-Encoding this receiver cannot frame a body with leaves it
            # unable to say where the message ends: refuse and close.
            self.close_connection = True
            return b"", (
                400,
                {
                    "ok": False,
                    "error": "bad_request",
                    "detail": "unsupported Transfer-Encoding",
                },
            )

        if raw_length is None:
            # Nothing frames this body, so it is empty - but closing after the
            # answer keeps any bytes the client still sends from being parsed as
            # the next request on this connection.
            self.close_connection = True
            return b"", None

        stripped_length = raw_length.strip()
        if stripped_length.startswith("-"):
            self.close_connection = True
            return b"", (
                400,
                {
                    "ok": False,
                    "error": "bad_request",
                    "detail": "negative Content-Length",
                },
            )
        # Content-Length is 1*DIGIT: "+5", "5_0" or a non-ASCII digit may read as a
        # number to int() while another peer reads the message differently.
        if not (stripped_length.isascii() and stripped_length.isdigit()):
            self.close_connection = True
            return b"", (
                400,
                {
                    "ok": False,
                    "error": "bad_request",
                    "detail": f"invalid Content-Length {raw_length!r}",
                },
            )
        length = int(stripped_length)
        if length > MAX_REQUEST_BYTES:
            # The body is left unread, so the connection cannot carry a second
            # request: answer 413 with Connection: close and stop reading.
            self.close_connection = True
            return b"", (413, {"ok": False, "error": "payload_too_large"})
        try:
            return self._read_exact(length, deadline), None
        except TimeoutError:
            return self._body_timed_out()

    def _body_timed_out(self) -> tuple[bytes, tuple[int, dict[str, Any]] | None]:
        """Refuse a body that missed the deadline: answer 408 and close.

        The connection cannot carry another request either way: whatever is left
        of the body would be parsed as one, and a read that was interrupted by
        the deadline leaves the buffered reader's own position in doubt.
        """
        self.close_connection = True
        return b"", (
            408,
            {
                "ok": False,
                "error": "request_timeout",
                "detail": "request body did not arrive in time",
            },
        )

    def _arm_body_deadline(self, deadline: float) -> float | None:
        """Arm the socket for one blocking body read; return the timeout it had.

        ``rfile`` sits on a blocking socket, so a read waits for the bytes a
        client declared and never returns while the client withholds them.
        Arming the socket with the time left before ``deadline`` makes that read
        raise ``TimeoutError`` instead; the previous timeout goes back afterwards,
        so only the body read is bounded and the connection keeps blocking
        between requests, as the pooled keep-alive connections expect.
        """
        left = deadline - time.monotonic()
        if left <= 0:
            raise TimeoutError("request body read deadline expired")
        previous = self.connection.gettimeout()
        self.connection.settimeout(left)
        return previous

    def _read_body_chunk(self, size: int, deadline: float) -> bytes:
        """Read up to size bytes, bounded by what is left of the body's deadline.

        ``rfile.read1`` returns after one raw read at most, so the caller's loop
        re-arms the deadline for every read it takes: the deadline bounds the
        whole body, not one blocking call.  ``rfile.read`` would keep waiting
        for as long as the client trickled bytes within the socket timeout.
        """
        previous = self._arm_body_deadline(deadline)
        try:
            return self.rfile.read1(size)
        finally:
            self.connection.settimeout(previous)

    def _read_body_line(self, limit: int, deadline: float) -> bytes:
        """Read one line, bounded by what is left of the body's deadline.

        The line is cut out of what ``rfile.peek`` shows is buffered, one raw
        read at a time instead of ``rfile.readline``, whose socket wait would be
        re-armed for as long as a client trickled bytes towards a newline.  Only
        the bytes up to the newline are consumed, so anything a raw read took in
        past it stays in the buffer for the reads that follow - including the
        first line of a pipelined next request.
        """
        parts: list[bytes] = []
        total = 0
        while total < limit:
            previous = self._arm_body_deadline(deadline)
            try:
                buffered = self.rfile.peek(1)
            finally:
                self.connection.settimeout(previous)
            if not buffered:
                break
            newline = buffered.find(b"\n")
            if 0 <= newline < limit - total:
                take = newline + 1
                parts.append(self.rfile.read(take))
                break
            take = min(len(buffered), limit - total)
            parts.append(self.rfile.read(take))
            total += take
        return b"".join(parts)

    def _read_exact(self, length: int, deadline: float) -> bytes:
        """Read length bytes, or what the client sent before it closed.

        Each read is bounded by what is left of the body's deadline, so a client
        that declares a length and then withholds the bytes raises TimeoutError
        instead of holding this handler thread.
        """
        remaining = length
        parts: list[bytes] = []
        while remaining > 0:
            chunk = self._read_body_chunk(remaining, deadline)
            if not chunk:
                break
            parts.append(chunk)
            remaining -= len(chunk)
        return b"".join(parts)

    def _read_chunked(
        self, deadline: float
    ) -> tuple[bytes, tuple[int, dict[str, Any]] | None]:
        """Read an HTTP/1.1 chunked body, still capped at MAX_REQUEST_BYTES."""
        chunks: list[bytes] = []
        total = 0
        while True:
            line = self._read_body_line(1024, deadline)
            if not line:
                self.close_connection = True
                return b"", (
                    400,
                    {
                        "ok": False,
                        "error": "bad_request",
                        "detail": "truncated chunked body",
                    },
                )
            try:
                size = int(line.split(b";", 1)[0].strip(), 16)
            except ValueError:
                self.close_connection = True
                return b"", (
                    400,
                    {
                        "ok": False,
                        "error": "bad_request",
                        "detail": "malformed chunk size",
                    },
                )
            if size == 0:
                # Consume the optional trailers up to the terminating blank line.
                while True:
                    trailer = self._read_body_line(1024, deadline)
                    if trailer in (b"", b"\r\n", b"\n"):
                        break
                return b"".join(chunks), None
            total += size
            if total > MAX_REQUEST_BYTES:
                self.close_connection = True
                return b"", (413, {"ok": False, "error": "payload_too_large"})
            chunks.append(self._read_exact(size, deadline))
            self._read_exact(2, deadline)  # the CRLF that ends the chunk

    # -- responses ---------------------------------------------------------

    def _send_json(
        self,
        status: int,
        payload: Any,
        *,
        headers: dict[str, str] | None = None,
    ) -> int:
        """Send one JSON response and return the Content-Length value it carried.

        Every response carries an accurate Content-Length: the backend's HTTP
        client pools keep-alive connections, and a response without a length
        leaves it waiting for a body that never comes.  A HEAD answer sends the
        GET headers and no body.

        A request whose body no route read is drained or its connection closed
        here, before the headers are written, so the decision reaches the
        Connection header this method emits.
        """
        if not self._body_consumed:
            self._discard_body()
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        include_body = getattr(self, "command", None) != "HEAD"
        self._response_started = True
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            if getattr(self, "close_connection", True):
                self.send_header("Connection", "close")
            for name, value in (headers or {}).items():
                self.send_header(name, value)
            self.end_headers()
            if include_body and body:
                self.wfile.write(body)
            self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            # A client that gave up mid-response leaves nothing to answer.
            self.close_connection = True
        return len(body)

    # -- logging -----------------------------------------------------------

    def _client_label(self) -> str:
        host, port = self.client_address[0], self.client_address[1]
        return f"{host}:{port}"

    def _log_request(
        self,
        *,
        method: str,
        path: str,
        result: _Result,
        started: float,
    ) -> None:
        """Write this request's one access-log line to stdout, flushed."""
        duration_ms = max(0, round((time.perf_counter() - started) * 1000))
        record = "-" if result.record_seq is None else str(result.record_seq)
        mode = "-" if result.mode_status is None else str(result.mode_status)
        parts = [
            f"ts={_iso_millis(datetime.now(UTC))}",
            f"client={self._client_label()}",
            f"method={_log_token(method)}",
            f"path={_log_token(path)}",
            f"status={result.status}",
            f"bytes={result.content_length}",
            f"dur_ms={duration_ms}",
            f"record={record}",
            f"mode_status={mode}",
        ]
        if result.dropped:
            parts.append(f"dropped={result.dropped}")
        with _STDOUT_LOCK:
            sys.stdout.write(" ".join(parts) + "\n")
            sys.stdout.flush()

    def log_message(self, message_format: str, *args: Any) -> None:
        """Silence the base class's stderr access log; this class logs its own line."""

    def log_error(self, message_format: str, *args: Any) -> None:
        """Errors are answered as JSON responses; nothing goes to stderr per request."""

    def send_error(
        self,
        code: int,
        message: str | None = None,
        explain: str | None = None,
    ) -> None:
        """Always answer as JSON; the base class would send an HTML error page."""
        self.close_connection = True
        if code == 501:
            # A verb with no do_<METHOD> handler is an unsupported method like any
            # other: answer 405 with the Allow header the known verbs get.
            self._send_json(
                405,
                {"ok": False, "error": "method_not_allowed"},
                headers={"Allow": "POST"},
            )
            return
        error = {400: "bad_request", 414: "uri_too_long"}.get(code, "http_error")
        payload: dict[str, Any] = {"ok": False, "error": error}
        detail = message or explain
        if detail:
            payload["detail"] = detail
        self._send_json(code, payload)


class StubServer(ThreadingHTTPServer):
    """Threaded server: a control read never waits behind a webhook POST."""

    daemon_threads = True

    # server_close() joins every request thread when block_on_close is left on,
    # and an idle keep-alive connection would hold that join - and so `docker
    # stop` - open.  These threads are daemons, so not joining them lets a
    # SIGTERM exit within about a second.
    block_on_close = False

    allow_reuse_address = True

    def __init__(self, address: tuple[str, int], state: StubState) -> None:
        super().__init__(address, StubHandler)
        self.state = state


def _parse_port(port_text: str) -> int | None:
    """Return the port PORT names, or None when it is not an integer in 1..65535."""
    try:
        port = int(port_text)
    except ValueError:
        return None
    if not 1 <= port <= 65535:
        return None
    return port


def main() -> int:
    """Bind HOST:PORT, serve until SIGTERM or SIGINT, and return the exit code."""
    host = os.environ.get("HOST") or DEFAULT_HOST
    port_text = os.environ.get("PORT", "")
    if port_text == "":
        port = DEFAULT_PORT
    else:
        parsed_port = _parse_port(port_text)
        if parsed_port is None:
            message = (
                "slackstub: PORT must be an integer between 1 and 65535, "
                f"got {port_text!r}\n"
            )
            sys.stderr.write(message)
            sys.stderr.flush()
            return 2
        port = parsed_port

    try:
        server = StubServer((host, port), StubState())
    except OSError as exc:
        sys.stderr.write(f"slackstub: cannot bind {host}:{port}: {exc}\n")
        sys.stderr.flush()
        return 1

    stop = threading.Event()

    def request_stop(signum: int, frame: Any) -> None:
        # Only the event is set here: calling server.shutdown() from a signal
        # handler would deadlock against the serve_forever() loop in its thread.
        stop.set()

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)

    serving = threading.Thread(
        target=server.serve_forever,
        kwargs={"poll_interval": 0.1},
        name="slackstub-http",
        daemon=True,
    )
    serving.start()
    sys.stderr.write(f"slackstub: listening on http://{host}:{port}\n")
    sys.stderr.flush()

    while not stop.is_set():
        stop.wait(0.5)

    server.shutdown()
    server.server_close()
    serving.join(timeout=5.0)
    return 0


if __name__ == "__main__":
    sys.exit(main())
