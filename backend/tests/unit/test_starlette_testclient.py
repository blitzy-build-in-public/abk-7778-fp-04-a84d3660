"""Unit tests for the suite's Starlette test client: ``httpx2`` is installed for it.

``starlette.testclient`` imports ``httpx2`` first and falls back to ``httpx`` with a
``StarletteDeprecationWarning`` when it is missing (``starlette/testclient.py``). This
project runs pytest with ``filterwarnings = ["error"]`` (``backend/pyproject.toml``, whose
comment states the reason: a warning that would become a failure later is a failure now), so
that fallback warning fails any test importing the client — which is what ``httpx2`` in
``backend/requirements-dev.txt`` exists to prevent. No other test in the tree imports
``starlette.testclient`` (the WebSocket tests drive the ASGI protocol directly), so nothing
else fails if the pin is dropped. This suite is that guard, and it pins both halves of the
contract the pin buys:

* **The import is quiet.** Importing ``starlette.testclient`` here raises no warning under
  the suite's warnings-as-errors policy.
* **The client drives both surfaces it is kept for.** An HTTP request and a WebSocket round
  trip against a FastAPI application built in the test — a ``GET`` answering a JSON body and
  a socket that accepts, sends one frame and closes — both complete through
  ``TestClient``.

The application is defined in this module and the client runs the app in-process, so no
socket, database, server or network call is involved.
"""

from __future__ import annotations

from fastapi import FastAPI, WebSocket
from starlette.testclient import TestClient

app = FastAPI()


@app.get("/ping")
def ping() -> dict[str, bool]:
    """Answer a fixed body the test client must read back unchanged."""
    return {"pong": True}


@app.websocket("/echo")
async def echo(socket: WebSocket) -> None:
    """Accept, send one JSON frame and close, so a round trip needs no server."""
    await socket.accept()
    await socket.send_json({"echo": "hello"})
    await socket.close()


def test_the_test_client_imports_without_a_warning() -> None:
    """Importing the client must not warn, which the suite's error filter would fail."""
    assert TestClient is not None


def test_an_http_request_round_trips() -> None:
    """A GET through the client answers the application's status, body and JSON."""
    with TestClient(app) as client:
        response = client.get("/ping")

    assert response.status_code == 200
    assert response.json() == {"pong": True}


def test_a_websocket_round_trips() -> None:
    """The client opens a socket, reads the frame the route sent and sees it close."""
    with TestClient(app) as client, client.websocket_connect("/echo") as socket:
        assert socket.receive_json() == {"echo": "hello"}
