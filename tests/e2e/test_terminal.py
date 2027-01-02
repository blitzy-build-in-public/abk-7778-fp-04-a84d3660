"""Acceptance row 2 — the browser terminal backed by a real PTY on the host (plan 0.10.2).

Reviewer action: open Host -> Terminal and run ``echo $HOSTNAME; tty; stty size``.
Observable result: the host's own hostname, a ``/dev/pts/N`` device path and the rows and
columns the session was opened with; a resize changes what ``stty size`` answers.
Evidence: a ``host_actions`` row with action ``terminal.session``, written when the
session opens and completed with its duration when it ends (plan 0.4.3).

The negatives the row names: a ``viewer`` gets ``403`` on session creation, a third
concurrent session on one host is refused, and closing the session ends it (SIGHUP) and
closes the audit row. Two more refusals guard the session against another caller: a spent
ticket is refused ``4401`` and a ticket that is not this session's own — another user's,
or a generic ``stream`` ticket with no session binding — is refused ``4403`` (plan 0.4.5).

What "SSH" means in this product (plan 0.1.2)
---------------------------------------------
A real PTY on the host, spawned by the agent under ``pty.shell`` and reached over the
single outbound control channel the host already holds. There is no SSH protocol
handshake and no inbound port on the managed host; the browser experience and the
privilege are those of a shell on the box. ``POST /api/v1/hosts/{id}/terminal/sessions``
opens the session and mints the single-use ticket its socket presents,
``WS /api/v1/terminals/{session_id}?ticket=...`` carries the frames, and the ticket is
bound to the session and to the user who created it.

Reading the shell's answer out of a PTY
---------------------------------------
A PTY echoes what is typed, so a command's output arrives beside its own command line and
a plain search for a word finds the echo first. Every command here is therefore bracketed
by two printed sentinels — ``printf 'FVBEGIN<token>\\n'`` before the body and
``printf 'FVEND<token>\\n'`` after it — and the answer is the lines strictly between the
two sentinel lines. A line equal to a sentinel can only be that sentinel's own output: the
echoed command line contains the word inside a longer line, never as a line of its own.
``<token>`` is fresh for every command, so an earlier command's output can never satisfy a
later command's marker either. The escape sequences a login shell's prompt emits are
stripped before the lines are compared.

What is measured rather than asserted (plan 0.10.2, plan N5): the input-to-output round
trip, from the ``input`` frame to the first ``data`` frame carrying the command's answer,
printed with its mean and p95 beside the bounds; the resize, by counting the probes it
took for the PTY to report the new geometry; and the audit row's ``duration_ms``.

What this module deliberately does not cover: keystroke logging (the plan records who,
where and how long and never what was typed — plan 0.4.3 — so the audit case asserts the
typed word is absent rather than present), the 15-minute idle timeout, which no run of
this suite can afford, and SSH protocol behaviour, which this transport does not use.
"""

from __future__ import annotations

import contextlib
import json
import re
import secrets
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from datetime import timedelta
from typing import Any

import pytest
from support import (
    Api,
    WsClient,
    WsClosed,
    WsTimeout,
    iso,
    parse_iso,
    print_measurement,
    utc_now,
    wait_for,
)
from websockets.exceptions import ConnectionClosed

# The suite's conftest marks every case it collects under tests/e2e with ``e2e``; the
# module states its own marker as well, so ``-m e2e`` selects this module and
# ``-m "not e2e"`` excludes it even when the module is collected from outside the suite.
pytestmark = pytest.mark.e2e

# The geometry the row types at and the one it resizes to (plan 0.4.8 feature 2).
INITIAL_COLS, INITIAL_ROWS = 80, 24
RESIZED_COLS, RESIZED_ROWS = 160, 40

# The published close codes of the terminal socket (plan 0.7.3): ``1000`` when the session
# ends normally — the shell exits, the operator closes it, the idle timeout fires —
# ``4401`` for a missing, spent or expired ticket, and ``4403`` for a ticket minted for
# another user, another surface or another session.
CLOSE_NORMAL = 1000
CLOSE_UNAUTHORIZED = 4401
CLOSE_FORBIDDEN = 4403

# How long a session may live and how long its ticket does (plan 0.4.3, 0.4.5). The
# creation response's ``expires_at`` is the session's hard maximum —
# ``app.services.actions.PTY_MAX_SESSION_SECONDS`` — while the ticket that joins it is
# single use and dies after ``app.security.tickets.TICKET_TTL``.
SESSION_LIFETIME = timedelta(seconds=28_800)
TICKET_TTL_SECONDS = 60

# How far a computed expiry may differ from the client's own reading of the same instant:
# the client and the control plane read one host clock, and a request takes a moment.
EXPIRY_SLACK = timedelta(seconds=5)

# How far past ``expires_at`` the expired-ticket case waits before it connects, so the
# refusal it asserts is the ticket store's expiry and not a rounding of the client clock.
EXPIRED_MARGIN = timedelta(seconds=2)

# A local PTY answers in milliseconds. The mean and the p95 are asserted separately: one
# stalled command should not fail a hop that is otherwise immediate, while a relay that
# adds delay to every keystroke has to fail (plan N5, one WebSocket hop).
ROUND_TRIP_PROBES = 5
ROUND_TRIP_MEAN_BOUND_SECONDS = 0.5
ROUND_TRIP_P95_BOUND_SECONDS = 2.0

# Deadlines on events. Nothing in this module sleeps for a fixed time: a resize, a close
# and an audit row are polled for until the observed state arrives or the bound passes.
ANSWER_TIMEOUT_SECONDS = 20.0
CLOSE_TIMEOUT_SECONDS = 15.0
RESIZE_TIMEOUT_SECONDS = 15.0
AUDIT_TIMEOUT_SECONDS = 20.0

# The session id the expired-ticket case presents its dead ticket against. The ticket is
# consumed before the route looks the session up, so any id shows the refusal, and a real
# session opened for the wait would hold one of the host's two slots with a PTY and no
# socket ever joined to close it.
UNKNOWN_SESSION_ID = "01JQ8Z6T9K4M2X5V7B1C3D5E7F"

# The escape sequences a login shell, its readline and its prompt may emit: CSI (cursor,
# colour and the DECRQM mode report xterm.js answers), OSC (titles), the charset
# designation a shell sends once at start, and the keypad and mode switches.
_ESCAPES = re.compile(
    r"\x1b\[[0-9;?]*[ -/]*[@-~]"
    r"|\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)"
    r"|\x1b[()][0-9A-Za-z]"
    r"|\x1b[=>NOPZ\\]"
)
_PTY_DEVICE = re.compile(r"^/dev/pts/\d+$")
_ULID = re.compile(r"^[0-9A-HJKMNP-TV-Z]{26}$")


def _strip_escapes(text: str) -> str:
    """Return ``text`` without terminal escape sequences and with ``\\r`` removed."""
    return _ESCAPES.sub("", text).replace("\r", "")


def _line_index(lines: Sequence[str], wanted: str, *, start: int = 0) -> int | None:
    """Return the index of the first line equal to ``wanted`` at or after ``start``."""
    for index in range(start, len(lines)):
        if lines[index] == wanted:
            return index
    return None


def _answer_between(text: str, begin: str, end: str) -> list[str] | None:
    """Return the lines strictly between the ``begin`` and ``end`` sentinel lines.

    ``None`` means the closing sentinel has not arrived as a line of its own yet: a frame
    boundary may fall anywhere in the output, so a caller reads until it has. Exact line
    matching is what separates the shell's answer from the echoed command line, which
    carries both sentinels inside a longer line and is therefore never equal to either.
    """
    lines = _strip_escapes(text).split("\n")
    first = _line_index(lines, begin)
    if first is None:
        return None
    last = _line_index(lines, end, start=first + 1)
    if last is None:
        return None
    return list(lines[first + 1 : last])


class _Terminal:
    """One open session: its socket, its creation response and the output read so far."""

    def __init__(self, socket: WsClient, session: Mapping[str, Any]) -> None:
        self._socket = socket
        self.session = dict(session)
        self._text = ""
        self._close_code: int | None = None
        self._closed = False

    def probe(self, body: str, *, timeout: float = ANSWER_TIMEOUT_SECONDS) -> list[str]:
        """Type ``body`` between sentinels and return the lines the shell printed for it."""
        token = secrets.token_hex(3)
        begin, end = f"FVBEGIN{token}", f"FVEND{token}"
        self.send({"type": "input", "data": f"printf '{begin}\\n'; {body}; printf '{end}\\n'\n"})
        deadline = time.monotonic() + timeout
        while True:
            lines = _answer_between(self._text, begin, end)
            if lines is not None:
                return lines
            self._read_frame(deadline, timeout, f"the shell's answer to {body!r}")

    def measure_answer(self, word: str, *, timeout: float = ANSWER_TIMEOUT_SECONDS) -> float:
        """Type a command that prints ``word`` and return the seconds until it answers.

        The format string carries the pieces of the word rather than the word itself, so
        the echoed command line — ``printf '%s%s\\\\n' <word> <token>`` — never contains
        the answer: only the shell's own output reads ``<word><token>``.
        """
        token = secrets.token_hex(3)
        answer = f"{word}{token}"
        started = time.monotonic()
        self.send({"type": "input", "data": f"printf '%s%s\\n' {word} {token}\n"})
        deadline = started + timeout
        while True:
            if answer in _strip_escapes(self._text):
                return time.monotonic() - started
            self._read_frame(deadline, timeout, f"a data frame carrying {answer!r}")

    def send(self, frame: Mapping[str, Any]) -> None:
        """Send one browser frame: ``input``, ``resize``, ``pause``, ``resume`` or ``close``."""
        self._socket.send(frame)

    def _read_frame(self, deadline: float, timeout: float, what: str) -> None:
        """Read one frame into the buffer, or fail naming what was awaited."""
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise AssertionError(
                f"waited {timeout:.0f}s for {what}; output so far: "
                f"{_strip_escapes(self._text)[-600:]!r}"
            )
        frame = self._socket.recv(remaining)
        kind = frame.get("type")
        if kind == "data" and frame.get("data"):
            self._text += str(frame["data"])
        elif kind in ("exit", "closed"):
            raise AssertionError(
                f"the session ended ({kind}, reason={frame.get('reason')!r}) before {what}; "
                f"output so far: {_strip_escapes(self._text)[-600:]!r}"
            )

    def close(self) -> int | None:
        """Close the session from the browser side and return the server's close code.

        What a caller asserts on is the code the server closed with, so this reads until
        the close frame arrives rather than reporting the client's own: a socket the
        server never closed answers ``None`` instead of a code the client chose.
        """
        if self._closed:
            return self._close_code
        self._closed = True
        try:
            with contextlib.suppress(ConnectionClosed):
                self._socket.send({"type": "close"})
            self._read_until_closed()
        except WsClosed as closed:
            self._close_code = closed.code
        except WsTimeout:
            self._close_code = None
        finally:
            self._socket.close()
        return self._close_code

    def _read_until_closed(self) -> None:
        """Read and discard frames until the server closes the socket."""
        deadline = time.monotonic() + CLOSE_TIMEOUT_SECONDS
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise WsTimeout(
                    f"the terminal socket stayed open for {CLOSE_TIMEOUT_SECONDS:.0f}s after "
                    "the close frame"
                )
            self._socket.recv(remaining)


def _refusal_code(socket: WsClient, *, timeout: float = CLOSE_TIMEOUT_SECONDS) -> int | None:
    """Read one socket until the server closes it and return the code it closed with.

    A refused browser handshake is accepted and then closed with the documented code
    (plan 0.7.3), so the refusal is that close frame and never an HTTP status. Any frame
    the server sends first — ``closed`` on a session that is already gone — is read past.
    """
    deadline = time.monotonic() + timeout
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise AssertionError(
                f"the socket stayed open for {timeout:.0f}s instead of being refused"
            )
        try:
            socket.recv(remaining)
        except WsClosed as closed:
            return closed.code


def _refused(socket: WsClient) -> int | None:
    """Close one refusing socket and return the code the server closed it with."""
    try:
        return _refusal_code(socket)
    finally:
        socket.close()


def _seeded_host(api: Api, name: str = "sim-host-a") -> dict[str, Any]:
    """Return the named seeded host's fleet row."""
    for host in api.get("/hosts"):
        if host["name"] == name:
            return dict(host)
    raise AssertionError(f"GET /api/v1/hosts holds no host named {name!r}")


def _create_session(api: Api, host_id: str, *, cols: int, rows: int) -> dict[str, Any]:
    """Create one terminal session and return the server's answer.

    Nothing here reads the ticket's value into a message: it is a bearer credential for
    the minute it lives, so the assertions name the response's members and never print it.
    """
    session = api.post(f"/hosts/{host_id}/terminal/sessions", payload={"cols": cols, "rows": rows})
    assert session["session_id"], "session creation answered no session_id"
    assert session["ticket"], "session creation answered no ticket"
    return dict(session)


def _connect(api: Api, session: Mapping[str, Any]) -> _Terminal:
    """Join one session's socket with the ticket in the query string and the account's cookie."""
    socket = api.ws(f"/terminals/{session['session_id']}", {"ticket": str(session["ticket"])})
    return _Terminal(socket, session)


def _terminal_audit_rows(api: Api, host_id: str, *, since: str) -> list[dict[str, Any]]:
    """Return the host's ``terminal.session`` audit rows started at or after ``since``."""
    rows = api.get(
        "/host-actions",
        params={"host_id": host_id, "action": "terminal.session", "from": since},
    )
    return [dict(row) for row in rows]


@pytest.fixture
def terminal_session(admin: Api) -> Iterator[Callable[..., _Terminal]]:
    """Open terminal sessions for one test and close every one of them when it ends.

    The two-sessions-per-host ceiling lives in the control plane's own process (plan
    0.4.3), so a socket this module left open would still hold a slot for the next test
    and for the next module. Closing here — after a pass and after a failure alike — is
    what keeps the module's promise that it leaves the fleet holding no shell of its own.
    """
    opened: list[_Terminal] = []

    def open_session(
        host_id: str,
        *,
        api: Api | None = None,
        cols: int = INITIAL_COLS,
        rows: int = INITIAL_ROWS,
    ) -> _Terminal:
        client = admin if api is None else api
        session = _create_session(client, host_id, cols=cols, rows=rows)
        terminal = _connect(client, session)
        opened.append(terminal)
        return terminal

    try:
        yield open_session
    finally:
        for terminal in reversed(opened):
            terminal.close()


def test_session_creation_returns_ticket_ws_url_and_expiry(
    admin: Api, terminal_session: Callable[..., _Terminal]
) -> None:
    """Session creation answers the four published members and the session's expiry.

    ``expires_at`` is the session's hard maximum — eight hours from opening, the
    ``PTY_MAX_SESSION_SECONDS`` ceiling the service applies — and not the ticket's life:
    the ticket joins the socket once and dies sixty seconds later, which the
    expired-ticket case below proves, while the shell itself may run for those eight hours.
    """
    host = _seeded_host(admin)
    before = utc_now()
    terminal = terminal_session(host["id"], cols=INITIAL_COLS, rows=INITIAL_ROWS)
    after = utc_now()
    session = terminal.session

    assert set(session) == {"session_id", "ws_url", "ticket", "expires_at"}, (
        f"session creation answered the members {sorted(session)}, not the four published ones"
    )
    assert _ULID.match(session["session_id"]), (
        f"the session id {session['session_id']!r} is not a 26-character ULID"
    )
    assert session["ws_url"] == f"/api/v1/terminals/{session['session_id']}", (
        f"ws_url {session['ws_url']!r} does not name the session it was returned with"
    )
    assert isinstance(session["ticket"], str) and len(session["ticket"]) >= 32, (
        "the session's ticket is shorter than the 256-bit single-use value the store mints"
    )

    expires_at = parse_iso(session["expires_at"])
    lifetime = (expires_at - before).total_seconds()
    assert expires_at.utcoffset() is not None, "expires_at carries no UTC offset"
    assert (
        before + SESSION_LIFETIME - EXPIRY_SLACK
        <= expires_at
        <= (after + SESSION_LIFETIME + EXPIRY_SLACK)
    ), (
        f"expires_at {session['expires_at']} is {lifetime:.0f}s after creation, not the "
        f"session's {SESSION_LIFETIME.total_seconds():.0f}s hard maximum"
    )
    print(
        f"MEASURE terminal session opened {INITIAL_ROWS}x{INITIAL_COLS}; "
        f"expires_at is {lifetime:.0f}s after creation"
    )


def test_shell_reports_host_identity_device_and_size(
    admin: Api, terminal_session: Callable[..., _Terminal]
) -> None:
    """``echo $HOSTNAME; tty; stty size`` returns the host's name, a pts path and ``24 80``."""
    host = _seeded_host(admin)
    terminal = terminal_session(host["id"], cols=INITIAL_COLS, rows=INITIAL_ROWS)
    lines = terminal.probe('echo "$HOSTNAME"; tty; stty size')

    assert len(lines) == 3, (
        f"the shell answered {len(lines)} lines between the sentinels, not the three the "
        f"row reads — hostname, tty device, geometry: {lines!r}"
    )
    hostname, device, size = lines
    # The composed stack names each simulated host's container after the fleet row its
    # agent enrolled as (deploy/compose/docker-compose.yml sets hostname: sim-host-a), so
    # the shell's own $HOSTNAME is that row's name: read from the host, never assumed here.
    assert hostname == host["name"], (
        f"the shell reports hostname {hostname!r}, not the host's own {host['name']!r}"
    )
    assert _PTY_DEVICE.match(device), (
        f"``tty`` answered {device!r}, not a /dev/pts/N device: the shell is not running on a PTY"
    )
    assert size == f"{INITIAL_ROWS} {INITIAL_COLS}", (
        f"``stty size`` answered {size!r}; the session was opened {INITIAL_ROWS} rows by "
        f"{INITIAL_COLS} columns, and stty prints rows before columns"
    )
    print(f"MEASURE terminal shell on {hostname}: tty={device} stty size={size}")


def test_resize_changes_pty_dimensions(
    admin: Api, terminal_session: Callable[..., _Terminal]
) -> None:
    """A ``resize`` frame reaches the PTY: ``stty size`` then reports the new geometry."""
    host = _seeded_host(admin)
    terminal = terminal_session(host["id"], cols=INITIAL_COLS, rows=INITIAL_ROWS)
    opened = terminal.probe("stty size")
    assert opened == [f"{INITIAL_ROWS} {INITIAL_COLS}"], (
        f"the PTY opened at {opened!r}, not {INITIAL_ROWS} {INITIAL_COLS}"
    )

    terminal.send({"type": "resize", "cols": RESIZED_COLS, "rows": RESIZED_ROWS})
    # The frame and the window-size ioctl it causes are asynchronous with the shell, so the
    # PTY is asked again until it reports the new geometry rather than after a fixed pause.
    answers: list[list[str]] = []

    def resized() -> list[str] | None:
        answer = terminal.probe("stty size")
        answers.append(answer)
        return answer if answer == [f"{RESIZED_ROWS} {RESIZED_COLS}"] else None

    wait_for(
        resized,
        timeout=RESIZE_TIMEOUT_SECONDS,
        interval=0.25,
        what=f"the PTY to report {RESIZED_ROWS} {RESIZED_COLS} after the resize frame",
    )
    print(
        f"MEASURE terminal resize {INITIAL_ROWS}x{INITIAL_COLS} -> "
        f"{RESIZED_ROWS}x{RESIZED_COLS} reached the PTY: probes={answers}"
    )


def test_input_round_trip_latency_is_measured(
    admin: Api, terminal_session: Callable[..., _Terminal]
) -> None:
    """Keystrokes round-trip in one WebSocket hop: the mean and p95 are printed and bounded."""
    host = _seeded_host(admin)
    terminal = terminal_session(host["id"], cols=INITIAL_COLS, rows=INITIAL_ROWS)
    samples = [terminal.measure_answer(f"FVPING{index}") for index in range(ROUND_TRIP_PROBES)]

    mean, p95 = print_measurement(
        "terminal input->data round trip",
        samples,
        bound=(
            f"mean <= {ROUND_TRIP_MEAN_BOUND_SECONDS * 1000:.0f}ms, "
            f"p95 <= {ROUND_TRIP_P95_BOUND_SECONDS * 1000:.0f}ms"
        ),
    )
    assert mean <= ROUND_TRIP_MEAN_BOUND_SECONDS, (
        f"the terminal's mean round trip is {mean * 1000:.0f}ms over {len(samples)} commands "
        f"(p95 {p95 * 1000:.0f}ms), past the "
        f"{ROUND_TRIP_MEAN_BOUND_SECONDS * 1000:.0f}ms bound"
    )
    assert p95 <= ROUND_TRIP_P95_BOUND_SECONDS, (
        f"the terminal's p95 round trip is {p95 * 1000:.0f}ms (mean {mean * 1000:.0f}ms), "
        f"past the {ROUND_TRIP_P95_BOUND_SECONDS * 1000:.0f}ms bound"
    )


def test_close_frame_ends_session_and_writes_a_terminal_session_audit_row(
    admin: Api, terminal_session: Callable[..., _Terminal]
) -> None:
    """Closing the session closes the socket ``1000`` and completes one audit row."""
    host = _seeded_host(admin)
    started = iso(utc_now())
    before = {row["id"] for row in _terminal_audit_rows(admin, host["id"], since=started)}
    terminal = terminal_session(host["id"], cols=INITIAL_COLS, rows=INITIAL_ROWS)

    # Something typed that the audit row must never carry: the plan records who, where and
    # how long, and deliberately not what was typed (plan 0.4.3).
    typed = f"FVPRIVATE{secrets.token_hex(4)}"
    terminal.measure_answer(typed)

    close_code = terminal.close()
    assert close_code == CLOSE_NORMAL, (
        f"closing the session from the browser closed the socket with {close_code}, not the "
        f"published {CLOSE_NORMAL}"
    )

    rows = wait_for(
        lambda: [
            row
            for row in _terminal_audit_rows(admin, host["id"], since=started)
            if row["duration_ms"] is not None
        ],
        timeout=AUDIT_TIMEOUT_SECONDS,
        interval=0.5,
        what="the session's terminal.session audit row to close with a duration",
    )
    closed = [row for row in rows if row["id"] not in before]
    assert len(closed) == 1, (
        f"the session closed {len(closed)} terminal.session audit rows, not one: "
        f"{[row['id'] for row in closed]}"
    )
    row = closed[0]
    assert row["result"] == "ok", f"the session's audit row records {row['result']!r}"
    assert row["duration_ms"] > 0, (
        f"the session's audit row records duration_ms={row['duration_ms']} for a session that "
        "ran a command before it closed"
    )
    assert row["user_email"] == admin.settings.admin_email, (
        f"the audit row names {row['user_email']!r}, not the operator who opened the session"
    )
    assert row["host_id"] == host["id"] and row["host_name"] == host["name"], (
        f"the audit row names host {row['host_name']!r} ({row['host_id']}), not {host['name']!r}"
    )
    assert "session_id=" in row["args_summary"], (
        f"the audit row's summary {row['args_summary']!r} does not name the session"
    )
    assert typed not in json.dumps(row), (
        "the audit row carries the typed text; a terminal session is audited by its actor, "
        "host, duration and outcome, never by its keystrokes"
    )
    print(
        f"MEASURE terminal.session audit row closed: duration_ms={row['duration_ms']} "
        f"summary={row['args_summary']!r}"
    )


def test_viewer_cannot_create_terminal_session(viewer: Api, admin: Api) -> None:
    """A read-only account is refused ``403 forbidden``, and nothing is created or audited."""
    host = _seeded_host(admin)
    started = iso(utc_now())
    before = {row["id"] for row in _terminal_audit_rows(admin, host["id"], since=started)}

    exchange = viewer.call(
        "POST",
        f"/hosts/{host['id']}/terminal/sessions",
        payload={"cols": INITIAL_COLS, "rows": INITIAL_ROWS},
    )
    assert exchange.status == 403, (
        f"a viewer's session creation answered {exchange.status}: {exchange.body!r}"
    )
    error = exchange.body.get("error") if isinstance(exchange.body, Mapping) else None
    assert isinstance(error, Mapping), (
        f"the refusal is not the uniform error envelope: {exchange.body!r}"
    )
    assert exchange.error_code == "forbidden", (
        f"a viewer's refusal carries code {exchange.error_code!r}, not the published 'forbidden'"
    )
    assert isinstance(error.get("message"), str) and error["message"], (
        "the refusal's envelope carries no message"
    )

    # A session that had opened would have written its audit row in the same locked section
    # that registered it, so a row is the proof a shell was opened and no row the proof
    # none was: the refusal came before any PTY existed.
    after = {row["id"] for row in _terminal_audit_rows(admin, host["id"], since=started)}
    assert after == before, (
        f"a refused viewer session left {len(after - before)} audit row(s) behind: "
        f"{sorted(after - before)}"
    )


def test_third_concurrent_session_on_a_host_is_refused(
    admin: Api, terminal_session: Callable[..., _Terminal]
) -> None:
    """Two sessions per host are allowed; the third is refused ``409 conflict`` naming the cap.

    The refusal is an HTTP ``409`` before any shell is spawned — the ceiling is enforced
    when the session is created (plan 0.4.3), so no socket exists for the third attempt —
    and the status and code the backend answered are printed either way. The fixture closes
    both live sessions when the test ends, which releases the host's two slots: the cases
    that follow open sessions on the same host, so a slot leaked here would fail them.
    """
    host = _seeded_host(admin)
    first = terminal_session(host["id"], cols=INITIAL_COLS, rows=INITIAL_ROWS)
    second = terminal_session(host["id"], cols=INITIAL_COLS, rows=INITIAL_ROWS)
    # Both are live shells rather than rows: each answers a command from the PTY.
    for index, terminal in enumerate((first, second), start=1):
        assert terminal.probe("stty size") == [f"{INITIAL_ROWS} {INITIAL_COLS}"], (
            f"session {index} of the two the host allows did not answer from its PTY"
        )

    exchange = admin.call(
        "POST",
        f"/hosts/{host['id']}/terminal/sessions",
        payload={"cols": INITIAL_COLS, "rows": INITIAL_ROWS},
    )
    print(
        f"MEASURE third concurrent session on {host['name']} refused over HTTP: "
        f"status={exchange.status} code={exchange.error_code}"
    )
    assert exchange.status == 409, (
        f"a third concurrent session answered {exchange.status} "
        f"({exchange.error_code!r}), not the published 409 conflict"
    )
    assert exchange.error_code == "conflict", (
        f"the third session's refusal carries code {exchange.error_code!r}, not 'conflict'"
    )
    error = exchange.body.get("error") if isinstance(exchange.body, Mapping) else None
    details = error.get("details") if isinstance(error, Mapping) else None
    assert isinstance(details, Mapping) and details.get("max_sessions") == 2, (
        f"the refusal does not name the two-session cap: {exchange.body!r}"
    )


def test_reused_ticket_is_rejected_with_4401(
    admin: Api, terminal_session: Callable[..., _Terminal]
) -> None:
    """The ticket is single use: replaying it after the socket opened is refused ``4401``."""
    host = _seeded_host(admin)
    terminal = terminal_session(host["id"], cols=INITIAL_COLS, rows=INITIAL_ROWS)
    session_id = terminal.session["session_id"]

    replay = admin.ws(f"/terminals/{session_id}", {"ticket": str(terminal.session["ticket"])})
    code = _refused(replay)
    assert code == CLOSE_UNAUTHORIZED, (
        f"replaying a spent ticket closed the socket with {code}, not the published "
        f"{CLOSE_UNAUTHORIZED}"
    )


def test_foreign_session_ticket_is_rejected_with_4403(
    admin: Api, viewer: Api, terminal_session: Callable[..., _Terminal]
) -> None:
    """A ticket that is not this session's own cannot join it: both paths close ``4403``.

    Two tickets that are each valid for something else are presented against the
    operator's session: another signed-in identity's own ``stream`` ticket, and the
    session owner's own generic ``stream`` ticket, which carries no session binding. The
    session path binds the two halves the ticket store cannot — the ticket's session id
    and the live session's owner (plan 0.4.5) — so neither joins the shell.
    """
    host = _seeded_host(admin)
    terminal = terminal_session(host["id"], cols=INITIAL_COLS, rows=INITIAL_ROWS)
    session_id = terminal.session["session_id"]

    foreign = viewer.post("/stream/tickets", payload={"resource": "stream", "params": {}})
    assert foreign["ticket"], f"minting a stream ticket answered the members {sorted(foreign)}"
    foreign_code = _refused(
        viewer.ws(f"/terminals/{session_id}", {"ticket": str(foreign["ticket"])})
    )

    unbound = admin.post("/stream/tickets", payload={"resource": "stream", "params": {}})
    assert unbound["ticket"], f"minting a stream ticket answered the members {sorted(unbound)}"
    unbound_code = _refused(
        admin.ws(f"/terminals/{session_id}", {"ticket": str(unbound["ticket"])})
    )

    assert foreign_code == CLOSE_FORBIDDEN, (
        f"another identity's own stream ticket closed the socket with {foreign_code}, not the "
        f"published {CLOSE_FORBIDDEN}"
    )
    assert unbound_code == CLOSE_FORBIDDEN, (
        f"a generic stream ticket with no session binding closed the socket with "
        f"{unbound_code}, not the published {CLOSE_FORBIDDEN}"
    )


def test_expired_ticket_is_rejected_with_4401(admin: Api) -> None:
    """An expired ticket is refused ``4401`` — a case that costs the ticket's 60 seconds.

    A ticket lives sixty seconds from minting (``app.security.tickets.TICKET_TTL``) and is
    single use. It is minted through ``POST /api/v1/stream/tickets`` rather than by
    creating a terminal session: a session opened for the wait would hold one of the
    host's two slots with its PTY running and no socket ever joined to close it. Expiry
    belongs to the ticket store, which the terminal socket consults before it looks the
    session up, so the refusal below is the one an expired terminal ticket gets.
    """
    before = utc_now()
    minted = admin.post("/stream/tickets", payload={"resource": "stream", "params": {}})
    ticket = str(minted["ticket"])
    assert ticket, f"minting a stream ticket answered the members {sorted(minted)}"
    expires_at = parse_iso(minted["expires_at"])
    lifetime = (expires_at - before).total_seconds()
    assert TICKET_TTL_SECONDS - 5 <= lifetime <= TICKET_TTL_SECONDS + 5, (
        f"the minted ticket lives {lifetime:.0f}s, not the published {TICKET_TTL_SECONDS}s"
    )

    started = time.monotonic()
    print(
        f"MEASURE ticket minted at {iso(before)} expires at {iso(expires_at)}; waiting for it "
        f"(this case costs ~{TICKET_TTL_SECONDS}s of run time)"
    )
    wait_for(
        lambda: utc_now() >= expires_at + EXPIRED_MARGIN,
        timeout=TICKET_TTL_SECONDS + 60,
        interval=5.0,
        what=f"the ticket's expires_at ({iso(expires_at)}) to pass",
    )
    print(f"MEASURE waited {time.monotonic() - started:.1f}s for the ticket to expire")

    code = _refused(admin.ws(f"/terminals/{UNKNOWN_SESSION_ID}", {"ticket": ticket}))
    assert code == CLOSE_UNAUTHORIZED, (
        f"an expired ticket closed the socket with {code}, not the published {CLOSE_UNAUTHORIZED}"
    )
