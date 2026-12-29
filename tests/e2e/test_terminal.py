"""Acceptance row 2 — the browser terminal backed by a real PTY (plan 0.10.2).

Reviewer action: open Host -> Terminal and run ``echo $HOSTNAME; tty; stty size``.
Observable result: the host's own hostname, a ``/dev/pts/N`` device path and the current
rows/cols, and a resize changes what ``stty size`` answers. Evidence: ``host_actions``
carries a ``terminal.session`` row.

The negatives the row names: a ``viewer`` gets ``403`` on session creation, a third
concurrent session on one host is refused, and closing the session ends it (SIGHUP) and
closes the audit row.

How the suite drives it: ``POST /api/v1/hosts/{id}/terminal/sessions`` mints the session
and the single-use ticket bound to it, the socket is ``WS /api/v1/terminals/{session_id}``
with ``?ticket=`` *and* the account's refresh cookie, and the frames are the published
``input``/``resize``/``close`` and ``data``/``exit``/``closed`` union.

The identity command is wrapped in a marker built from a random token rather than typed
with its answer: a PTY echoes what is typed, so a marker that appeared in the command
text would be matched by the echo instead of by the shell. ``printf 'E2E%s\\n' <token>``
contains the pieces but never the marker, and the answer is a line equal to it. Only the
output after that line is read for the host's name, so a shell prompt that happens to
carry the hostname cannot satisfy the assertion either.

Timing: every command records the round trip from its ``input`` frame to the first
``data`` frame that came back, and the p95 of those round trips is printed beside the
bound that is asserted (plan 0.10.2).
"""

from __future__ import annotations

import re
import secrets
import time
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from support import (
    WsClient,
    WsClosed,
    WsTimeout,
    print_measurement,
    utc_now,
    wait_for,
)

# The geometry the row types at and the one it resizes to (plan 0.4.8 feature 2).
INITIAL_COLS, INITIAL_ROWS = 80, 24
RESIZED_COLS, RESIZED_ROWS = 160, 40

# A local PTY answers in milliseconds; two seconds leaves room for a loaded host while
# still failing on a relay that stalls or a PTY that never receives the input.
ROUND_TRIP_BOUND_SECONDS = 2.0

_ANSI = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]|\x1b\][^\x07]*\x07")


def _clean(text: str) -> str:
    """Strip terminal escape sequences and carriage returns from accumulated output."""
    return _ANSI.sub("", text).replace("\r", "")


def _marker_offset(text: str, marker: str) -> int | None:
    """Return the offset just past the line equal to ``marker``, or ``None`` when absent.

    The offset is where the shell's own answer starts: everything before it is the echoed
    command line and the earlier output, so a later search of the text after it reads the
    command's answer and nothing else.
    """
    cleaned = _clean(text)
    for line in cleaned.splitlines(keepends=True):
        if line.strip() == marker:
            index = cleaned.find(line)
            return index + len(line)
    return None


def _marker_command(token: str, body: str) -> tuple[str, str]:
    """Return ``(command, marker)`` for a command whose answer opens with a marker line."""
    marker = f"E2E{token}"
    return f"printf 'E2E%s\\n' {token}; {body}", marker


class _Terminal:
    """One open session: its socket, the output accumulated so far and its measured trips."""

    def __init__(self, socket: WsClient, session: Mapping[str, Any]) -> None:
        self._socket = socket
        self.session = dict(session)
        self.text = ""
        self.round_trips: list[float] = []

    def run(self, command: str, *, marker: str, timeout: float = 20.0) -> int:
        """Type one command and return the offset where the shell's answer begins."""
        started = time.monotonic()
        self._socket.send({"type": "input", "data": f"{command}\n"})
        self._read_until(lambda: _marker_offset(self.text, marker) is not None, started, timeout)
        offset = _marker_offset(self.text, marker)
        assert offset is not None  # the condition above just proved it
        return offset

    def send(self, frame: Mapping[str, Any]) -> None:
        """Send one browser frame (``resize``, ``pause``, ``resume``, ``close``)."""
        self._socket.send(frame)

    def collect(self, patterns: Sequence[str], *, offset: int = 0, timeout: float = 15.0) -> None:
        """Read frames until every pattern appears in the output written after ``offset``."""
        started = time.monotonic()
        self._read_until(
            lambda: all(pattern in _clean(self.text[offset:]) for pattern in patterns),
            started,
            timeout,
        )

    def _read_until(self, ready: Callable[[], bool], started: float, timeout: float) -> None:
        deadline = started + timeout
        recorded = False
        while not ready():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise AssertionError(
                    f"terminal output did not reach the expected text within {timeout:.0f}s; "
                    f"output so far: {_clean(self.text)[-800:]!r}"
                )
            frame = self._socket.recv(remaining)
            if frame.get("type") == "data" and frame.get("data"):
                if not recorded:
                    self.round_trips.append(time.monotonic() - started)
                    recorded = True
                self.text += str(frame["data"])
            elif frame.get("type") in ("exit", "closed"):
                raise AssertionError(
                    f"the session ended before the command answered: {frame!r}; "
                    f"output so far: {_clean(self.text)[-800:]!r}"
                )

    def close(self) -> int | None:
        """Close the session from the browser side and return the socket's close code."""
        try:
            self._socket.send({"type": "close"})
            self._socket.recv_until(
                lambda frame: frame.get("type") in ("closed", "exit"), timeout=10.0
            )
        except (WsClosed, WsTimeout):
            # The server may close the socket with the terminal frame already sent; the
            # close code below is what the assertion reads either way.
            pass
        finally:
            self._socket.close()
        return self._socket.close_code


def _seeded_host(api: Any, name: str = "sim-host-a") -> dict[str, Any]:
    """Return the named seeded host's fleet row."""
    for host in api.get("/hosts"):
        if host["name"] == name:
            return dict(host)
    raise AssertionError(f"GET /api/v1/hosts holds no host named {name!r}")


def _open_session(api: Any, host_id: str, *, cols: int, rows: int) -> dict[str, Any]:
    """Create one terminal session and return the server's answer."""
    session = api.post(f"/hosts/{host_id}/terminal/sessions", payload={"cols": cols, "rows": rows})
    assert session["session_id"], f"session creation answered no session_id: {session!r}"
    assert session["ticket"], f"session creation answered no ticket: {session!r}"
    assert session["ws_url"].endswith(f"/api/v1/terminals/{session['session_id']}"), (
        f"ws_url {session['ws_url']!r} does not name the created session"
    )
    return dict(session)


def _connect(api: Any, session: Mapping[str, Any]) -> _Terminal:
    """Join one session's socket with the ticket and cookie a browser sends."""
    socket = api.ws(f"/terminals/{session['session_id']}", {"ticket": str(session["ticket"])})
    return _Terminal(socket, session)


def _terminal_audit_rows(api: Any, host_id: str, *, since: str) -> list[dict[str, Any]]:
    """Return the ``terminal.session`` audit rows of one host since ``since``."""
    rows = api.get(
        "/host-actions",
        params={"host_id": host_id, "action": "terminal.session", "from": since},
    )
    return [dict(row) for row in rows]


def test_shell_answers_with_the_hosts_identity_and_geometry(admin: Any) -> None:
    """``echo $HOSTNAME; tty; stty size`` returns the host's name, a pts path and 24 80."""
    host = _seeded_host(admin)
    started = utc_now().isoformat().replace("+00:00", "Z")
    session = _open_session(admin, host["id"], cols=INITIAL_COLS, rows=INITIAL_ROWS)
    terminal = _connect(admin, session)
    try:
        command, marker = _marker_command(secrets.token_hex(4), "echo $HOSTNAME; tty; stty size")
        offset = terminal.run(command, marker=marker)
        terminal.collect(
            [host["name"], "/dev/pts/", f"{INITIAL_ROWS} {INITIAL_COLS}"], offset=offset
        )

        # The resize is what the dashboard's fit addon sends; the PTY answers the new size.
        terminal.send({"type": "resize", "cols": RESIZED_COLS, "rows": RESIZED_ROWS})
        time.sleep(0.5)
        command, marker = _marker_command(secrets.token_hex(4), "stty size")
        offset = terminal.run(command, marker=marker)
        terminal.collect([f"{RESIZED_ROWS} {RESIZED_COLS}"], offset=offset)

        command, marker = _marker_command(secrets.token_hex(4), "echo still-here")
        offset = terminal.run(command, marker=marker)
        terminal.collect(["still-here"], offset=offset)

        mean, p95 = print_measurement(
            "terminal input->data round trip",
            terminal.round_trips,
            bound=f"p95 <= {ROUND_TRIP_BOUND_SECONDS:.1f}s",
        )
        assert p95 <= ROUND_TRIP_BOUND_SECONDS, (
            f"the terminal's p95 round trip is {p95:.3f}s (mean {mean:.3f}s), past the "
            f"{ROUND_TRIP_BOUND_SECONDS:.1f}s bound"
        )
    finally:
        close_code = terminal.close()

    assert close_code == 1000, (
        f"closing the session from the browser ended the socket with {close_code}, not "
        "the published 1000"
    )

    # The row opens when the session starts and closes when it ends, so its duration is
    # what proves the close reached the control plane.
    rows = wait_for(
        lambda: [
            row
            for row in _terminal_audit_rows(admin, host["id"], since=started)
            if row["duration_ms"] is not None
        ],
        timeout=20.0,
        what="the terminal.session audit row to close with a duration",
    )
    assert rows[-1]["result"] == "ok", f"the session's audit row records {rows[-1]['result']!r}"
    assert rows[-1]["duration_ms"] >= 0
    assert rows[-1]["user_email"] == admin.settings.admin_email, (
        f"the audit row names {rows[-1]['user_email']!r}, not the operator who opened it"
    )
    print(f"MEASURE terminal.session audit row closed with duration_ms={rows[-1]['duration_ms']}")


def test_viewer_cannot_open_a_terminal_session(viewer: Any) -> None:
    """A read-only account is refused with the published ``forbidden`` envelope."""
    host = _seeded_host(viewer)
    exchange = viewer.call(
        "POST",
        f"/hosts/{host['id']}/terminal/sessions",
        payload={"cols": INITIAL_COLS, "rows": INITIAL_ROWS},
    )
    assert exchange.status == 403, (
        f"a viewer's session creation answered {exchange.status}: {exchange.body!r}"
    )
    assert exchange.error_code == "forbidden", (
        f"a viewer's refusal carries code {exchange.error_code!r}, not 'forbidden'"
    )


def test_third_concurrent_session_on_a_host_is_refused(admin: Any) -> None:
    """Two sessions per host are allowed; the third is a ``409 conflict``."""
    host = _seeded_host(admin)
    sessions = [
        _open_session(admin, host["id"], cols=INITIAL_COLS, rows=INITIAL_ROWS) for _ in range(2)
    ]
    terminals = [_connect(admin, session) for session in sessions]
    try:
        exchange = admin.call(
            "POST",
            f"/hosts/{host['id']}/terminal/sessions",
            payload={"cols": INITIAL_COLS, "rows": INITIAL_ROWS},
        )
        assert exchange.status == 409, (
            f"a third concurrent session answered {exchange.status}: {exchange.body!r}"
        )
        assert exchange.error_code == "conflict", (
            f"the third session's refusal carries code {exchange.error_code!r}, not 'conflict'"
        )
    finally:
        for terminal in terminals:
            terminal.close()

    # Closing both sockets releases the host's two slots, so a new session is accepted
    # again: that is what "closing the tab ends the session" means to the API.
    reopened = _open_session(admin, host["id"], cols=INITIAL_COLS, rows=INITIAL_ROWS)
    reopened_terminal = _connect(admin, reopened)
    reopened_terminal.close()


def test_a_spent_ticket_cannot_open_a_second_socket(admin: Any) -> None:
    """The ticket is single use: replaying it is refused ``4401``."""
    host = _seeded_host(admin)
    session = _open_session(admin, host["id"], cols=INITIAL_COLS, rows=INITIAL_ROWS)
    ticket = str(session["ticket"])
    first = _connect(admin, session)
    second: WsClient | None = None
    try:
        second = admin.ws(f"/terminals/{session['session_id']}", {"ticket": ticket})
        try:
            second.recv_until(lambda frame: frame.get("type") in ("closed", "exit"), timeout=10.0)
        except WsClosed as refusal:
            assert refusal.code == 4401, (
                f"a spent ticket was refused with {refusal.code}; the published code is 4401"
            )
            return
        except WsTimeout as stalled:
            raise AssertionError(
                "a spent ticket opened a second terminal socket that stayed open"
            ) from stalled
        raise AssertionError("a spent ticket opened a second terminal socket")
    finally:
        first.close()
        if second is not None:
            second.close()
