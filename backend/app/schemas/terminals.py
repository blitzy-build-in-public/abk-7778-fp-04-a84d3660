"""Session contract and browser frame models for the interactive host terminal.

``POST /api/v1/hosts/{id}/terminal/sessions`` opens a shell on a host and
returns a session id, the socket path to join it on and a single-use ticket;
the socket at ``/api/v1/terminals/{session_id}`` then exchanges the two frame
models below. Those four shapes are the whole API surface of the terminal, so
this module owns them: the socket ticket model itself lives with the other
auth schemas in :mod:`app.schemas.auth`, and the session's audit record in
:mod:`app.schemas.audit` (plan 0.7.3).
"""

from __future__ import annotations

from typing import Final, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.schemas.common import UtcDatetime

__all__ = [
    "TerminalClientFrame",
    "TerminalServerFrame",
    "TerminalSessionRequest",
    "TerminalSessionResponse",
]

#: The largest single browser input frame the relay accepts, in characters. One paste
#: past this bound is refused by :class:`TerminalClientFrame` — a debug record, and the
#: relay keeps running — rather than relayed; 65,536 characters is far more than any
#: terminal paste, and its JSON is still well inside uvicorn's 16 MiB receive limit.
MAX_TERMINAL_INPUT_CHARS: Final[int] = 65_536

#: How much of one input frame's text travels in a single ``pty.input`` operation. A
#: worst-case JSON-escaped character is six bytes (``\uXXXX``), so one chunk encodes to
#: at most 98,304 bytes of data plus the envelope — far under the agent channel's
#: 262,144-byte frame bound (``app.agent_hub.protocol.MAX_FRAME_BYTES``), which every
#: frame this control plane writes must respect.
TERMINAL_INPUT_CHUNK_CHARS: Final[int] = 16_384


class TerminalSessionRequest(BaseModel):
    """Body of ``POST /api/v1/hosts/{id}/terminal/sessions``.

    The geometry the PTY starts with; later changes arrive as ``resize``
    frames on the session's socket.
    """

    model_config = ConfigDict(extra="forbid")

    # The bounds are the range every terminal the dashboard can produce fits:
    # the xterm.js fit addon sizes the viewport inside a resizable panel, so
    # columns stay well under 500 and rows under 200. Enforcing the range at
    # the schema keeps a pathological resize request from ever reaching the
    # PTY's window-size ioctl.
    cols: int = Field(ge=20, le=500)
    rows: int = Field(ge=5, le=200)


class TerminalSessionResponse(BaseModel):
    """Session returned to the operator who opened it.

    ``ticket`` is the single-use browser socket ticket bound to this
    ``session_id`` and to the user who created the session (plan 0.4.5). The
    socket consumes it on connect, so ``/api/v1/terminals/{session_id}``
    cannot be joined by another user even with a valid ticket of their own.
    ``ws_url`` is the absolute or root-relative socket path
    ``app/services/actions.py`` returns for the session.
    """

    model_config = ConfigDict(extra="forbid")

    session_id: str
    ws_url: str
    ticket: str
    expires_at: UtcDatetime


class TerminalClientFrame(BaseModel):
    """One browser-to-server frame on ``WS /api/v1/terminals/{session_id}``.

    Each of the five frame types carries exactly its own payload: ``input``
    carries ``data``, ``resize`` carries ``cols`` and ``rows``, and ``pause``,
    ``resume`` and ``close`` carry nothing. ``data`` is the operator's
    keystrokes and may contain anything at all, including text that looks
    like a shell command, because it goes only into the PTY's stdin and never
    onto a command line (plan 0.4.3); the router must never log it. It is
    bounded at :data:`MAX_TERMINAL_INPUT_CHARS` characters so a single browser
    frame can never become an over-size frame on the agent channel: a longer
    paste fails validation here, which the router logs at debug and ignores
    while the relay keeps running.
    """

    model_config = ConfigDict(extra="forbid")

    type: Literal["input", "resize", "pause", "resume", "close"]
    data: str | None = Field(default=None, max_length=MAX_TERMINAL_INPUT_CHARS)
    cols: int | None = Field(default=None, ge=20, le=500)
    rows: int | None = Field(default=None, ge=5, le=200)

    @model_validator(mode="after")
    def _require_payload_for_type(self) -> Self:
        """Reject a frame whose payload does not match its declared type."""
        if self.type == "input":
            if self.data is None:
                raise ValueError("an input frame requires data (an empty string is allowed)")
            if self.cols is not None or self.rows is not None:
                raise ValueError("an input frame carries only data, never cols or rows")
        elif self.type == "resize":
            if self.cols is None or self.rows is None:
                raise ValueError("a resize frame requires both cols and rows")
            if self.data is not None:
                raise ValueError("a resize frame carries cols and rows, not data")
        elif self.data is not None or self.cols is not None or self.rows is not None:
            raise ValueError(f"a {self.type} frame carries no payload")
        return self


class TerminalServerFrame(BaseModel):
    """One server-to-browser frame on ``WS /api/v1/terminals/{session_id}``.

    Three shapes share the envelope, told apart by ``type``:

    ``data``
        PTY output. ``seq`` is monotonic per stream, so a gap between two
        frames is the dropped-frame signal the client surfaces instead of
        repairing. ``data`` holds the bytes.
    ``exit``
        The shell process ended, with ``exit_code``.
    ``closed``
        The session is gone for a reason other than the shell exiting, given
        in ``reason``: ``host_restarted``, ``agent_restarted``,
        ``idle_timeout``, ``session_expired``, ``closed_by_operator`` or
        ``backend_restarted``. ``reason`` stays a plain ``str`` rather than a
        ``Literal`` so a reason a newer backend adds still reaches an older
        browser as text it can display.
    """

    model_config = ConfigDict(extra="forbid")

    type: Literal["data", "exit", "closed"]
    seq: int | None = None
    data: str | None = None
    exit_code: int | None = None
    reason: str | None = None
