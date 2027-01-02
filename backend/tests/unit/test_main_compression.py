"""Unit tests for the response compression layer of ``app.main``.

The application is driven over ``httpx.ASGITransport`` — no socket is opened and no
server is started — with the database dependency overridden and the dashboard bundle
pointed at a temporary directory, so nothing here touches PostgreSQL, InfluxDB or the
network. What is asserted is the wire contract the QA probe measured: a large JSON
answer and a bundle asset offered gzip travel with ``Content-Encoding: gzip`` and
decode to the identity body byte for byte, the security headers, ``Cache-Control`` and
``X-Request-Id`` survive around the compressed body, an answer under the threshold
stays identity, and the identity HEAD/GET content-length contract is untouched.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from pathlib import Path

import httpx
import pytest
from fastapi import FastAPI

from app.db import session as db_session
from app.main import (
    API_CACHE_CONTROL,
    DOCUMENT_CACHE_CONTROL,
    GZIP_MINIMUM_SIZE,
    IMMUTABLE_CACHE_CONTROL,
    INDEX_DOCUMENT,
    SECURITY_HEADERS,
    create_app,
)
from app.services import health as health_module

# ------------------------------------------------------------------------------- fixtures


#: The bundle file the compression tests fetch. Sixteen minified component lines put it
#: at 1.2 KB — over the 1 KB the probe asked for and well over the compression threshold.
_ASSET_NAME = "index-abc123.js"
_ASSET_BYTES = b"".join(
    b"export const host%d = { id: %d, name: 'host-%04d', status: 'up', labels: [] };\n"
    % (index, index, index)
    for index in range(16)
)

#: The dashboard document, also over the threshold: the probe starts with ``index.html``
#: and the document must be compressed like every other large response.
_INDEX_DOCUMENT = (
    "<!doctype html>\n"
    '<html lang="en">\n'
    "  <head>\n"
    '    <meta charset="utf-8">\n'
    '    <meta name="viewport" content="width=device-width, initial-scale=1">\n'
    "    <title>Fleetview</title>\n"
    f'    <script type="module" crossorigin src="/assets/{_ASSET_NAME}"></script>\n'
    '    <link rel="stylesheet" crossorigin href="/assets/index-abc123.css">\n'
    "  </head>\n"
    "  <body>\n"
    '    <div id="root"></div>\n'
    "    <noscript>Fleetview needs JavaScript enabled to show the fleet overview, the "
    "host detail, log search, alerts, topology, uptime and settings screens.</noscript>\n"
    "  </body>\n"
    "</html>\n"
)
_INDEX_DOCUMENT_BYTES = _INDEX_DOCUMENT.encode("utf-8")

#: A bundle file under the threshold: the favicon the browser requests beside the bundle.
_FAVICON_BYTES = b"icon-bytes"

#: A JSON answer comfortably over :data:`GZIP_MINIMUM_SIZE`, standing in for the large API
#: payloads the probe measured — the alerts list travels at 816 KB.
_LARGE_JSON: dict[str, object] = {
    "items": [{"id": index, "name": f"host-{index:04d}", "state": "up"} for index in range(64)]
}

#: A JSON answer under the threshold, standing in for the readiness probe and the small
#: answers the dashboard polls.
_SMALL_JSON: dict[str, object] = {"ok": True, "detail": "ready"}


async def _large_json() -> dict[str, object]:
    """Answer with the large JSON probe: more than the compression threshold."""
    return _LARGE_JSON


async def _small_json() -> dict[str, object]:
    """Answer with the small JSON probe: less than the compression threshold."""
    return _SMALL_JSON


@pytest.fixture
def bundle(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A built dashboard in a temporary directory, standing in for ``/app/static``.

    ``STATIC_DIR`` is the first candidate the SPA searches, so pointing it at a real
    directory keeps the test independent of whether the checkout holds a ``frontend/dist``
    build of its own. The asset and the document are both larger than the compression
    threshold, so requesting either exercises the gzip layer rather than the small-body
    bypass, and the favicon is the small bundle file the layer must leave identity.
    """
    root = tmp_path / "static"
    (root / "assets").mkdir(parents=True)
    (root / INDEX_DOCUMENT).write_text(_INDEX_DOCUMENT, encoding="utf-8")
    (root / "assets" / _ASSET_NAME).write_bytes(_ASSET_BYTES)
    (root / "favicon.ico").write_bytes(_FAVICON_BYTES)
    monkeypatch.setattr(health_module, "STATIC_DIR", root)
    return root


# ------------------------------------------------------------------------------- helpers


async def _no_session() -> None:
    """Stand in for ``get_session`` so no probe route opens a database session."""
    return None


def _app() -> FastAPI:
    """Build the application with the database dependency overridden."""
    app = create_app()
    app.dependency_overrides[db_session.get_session] = _no_session
    return app


def _add_probe_route(app: FastAPI, path: str, endpoint: Callable[..., Awaitable[object]]) -> None:
    """Add a probe route ahead of the SPA catch-all, which is always registered last."""
    app.add_api_route(path, endpoint, methods=["GET"])
    app.router.routes.insert(0, app.router.routes.pop())


async def _request(
    app: FastAPI, method: str, path: str, *, accept_encoding: str | None = "identity"
) -> httpx.Response:
    """Issue one request against ``app`` over ASGI, opening no socket.

    ``accept_encoding`` is sent verbatim as the ``Accept-Encoding`` header, and ``None``
    omits the header altogether — a plain ``httpx`` client adds its own ``gzip, deflate``
    default, so a request that offers no coding at all has to remove it. Every case names
    the header explicitly and none inherits whatever the client would have offered, so a
    test could not pass on the client's defaults alone.
    """
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        if accept_encoding is None:
            client.headers.pop("accept-encoding", None)
        else:
            client.headers["Accept-Encoding"] = accept_encoding
        return await client.request(method, path)


# --------------------------------------------------------------------------- API responses


@pytest.mark.parametrize(
    ("accept_encoding", "content_encoding"),
    [
        pytest.param("gzip", "gzip", id="gzip-offered"),
        pytest.param("gzip, deflate, br", "gzip", id="browser-offer"),
        pytest.param("identity", None, id="identity-requested"),
        pytest.param(None, None, id="no-accept-encoding"),
    ],
)
async def test_a_large_json_response_is_gzipped_only_when_gzip_is_offered(
    accept_encoding: str | None, content_encoding: str | None
) -> None:
    """A JSON body over the threshold travels gzipped exactly when gzip is offered.

    The probe route answers like any large API response: a client that offers gzip — the
    browser's ``gzip, deflate, br`` included — receives ``Content-Encoding: gzip`` and
    ``Vary: Accept-Encoding`` so a shared cache cannot hand the compressed body to a
    client that asked for identity. A client that offers nothing or asks for identity
    receives the uncompressed body with no ``Content-Encoding`` and the original length.
    In every case the decoded body is the identity body and the response keeps its
    request id, the four security headers every response carries and
    ``Cache-Control: no-store``: the API's header policy is the same around a compressed
    body as around an identity one.
    """
    app = _app()
    _add_probe_route(app, "/api/v1/__probe__/large", _large_json)
    identity = await _request(app, "GET", "/api/v1/__probe__/large", accept_encoding="identity")
    response = await _request(
        app, "GET", "/api/v1/__probe__/large", accept_encoding=accept_encoding
    )

    assert len(identity.content) > GZIP_MINIMUM_SIZE
    assert "content-encoding" not in identity.headers
    assert response.status_code == identity.status_code == 200
    assert response.content == identity.content
    assert response.json() == identity.json()
    assert response.headers["content-type"] == identity.headers["content-type"]
    assert response.headers["x-request-id"]
    for name, value in SECURITY_HEADERS:
        assert response.headers[name.lower()] == value, name
    assert response.headers["cache-control"] == API_CACHE_CONTROL
    if content_encoding is None:
        assert "content-encoding" not in response.headers
        assert response.headers["content-length"] == str(len(identity.content))
    else:
        assert response.headers["content-encoding"] == content_encoding
        assert "Accept-Encoding" in response.headers["vary"]
        assert int(response.headers["content-length"]) < len(identity.content)


@pytest.mark.parametrize(
    "path",
    [
        pytest.param("/api/v1/__probe__/small", id="small-json"),
        pytest.param("/favicon.ico", id="small-asset"),
    ],
)
async def test_a_small_response_stays_identity_even_when_gzip_is_offered(
    bundle: Path, path: str
) -> None:
    """An answer under the threshold is never compressed, whatever the client offers.

    The readiness probe and the small JSON the dashboard polls are smaller than the gzip
    header and trailer would add; ``minimum_size`` keeps them identity with their exact
    length, for a small API answer and a small bundle file alike.
    """
    app = _app()
    _add_probe_route(app, "/api/v1/__probe__/small", _small_json)

    identity = await _request(app, "GET", path, accept_encoding="identity")
    offered = await _request(app, "GET", path, accept_encoding="gzip, deflate, br")

    assert len(identity.content) < GZIP_MINIMUM_SIZE
    assert offered.status_code == identity.status_code == 200
    assert "content-encoding" not in offered.headers
    assert offered.content == identity.content
    assert offered.headers["content-length"] == str(len(identity.content))


# ----------------------------------------------------------------------- dashboard bundle


@pytest.mark.parametrize(
    ("path", "payload", "cache_control"),
    [
        pytest.param(
            f"/assets/{_ASSET_NAME}", _ASSET_BYTES, IMMUTABLE_CACHE_CONTROL, id="hashed-asset"
        ),
        pytest.param("/", _INDEX_DOCUMENT_BYTES, DOCUMENT_CACHE_CONTROL, id="index-document"),
        pytest.param(
            "/alerts", _INDEX_DOCUMENT_BYTES, DOCUMENT_CACHE_CONTROL, id="client-side-route"
        ),
    ],
)
async def test_a_bundle_response_is_gzipped_and_keeps_its_cache_and_security_headers(
    bundle: Path, path: str, payload: bytes, cache_control: str
) -> None:
    """A compressed bundle response keeps every header the uncompressed one carries.

    The hashed asset is immutable for a year and the document revalidates on every load;
    both travel under the four security headers, and the access log still stamps the
    request id. Compression is the innermost layer, so all of them are written onto the
    response start message the compressed body travels under, and the decoded body is the
    file's exact bytes.
    """
    app = _app()

    identity = await _request(app, "GET", path, accept_encoding="identity")
    response = await _request(app, "GET", path, accept_encoding="gzip, deflate, br")

    assert identity.status_code == response.status_code == 200
    assert identity.content == payload
    assert len(payload) > GZIP_MINIMUM_SIZE
    assert "content-encoding" not in identity.headers
    assert response.headers["content-encoding"] == "gzip"
    assert "Accept-Encoding" in response.headers["vary"]
    assert response.content == payload
    assert response.headers["cache-control"] == cache_control
    for name, value in SECURITY_HEADERS:
        assert response.headers[name.lower()] == value, name
    assert response.headers["x-request-id"]


@pytest.mark.parametrize(
    "path",
    [
        pytest.param("/", id="root-document"),
        pytest.param("/alerts", id="client-side-route"),
        pytest.param(f"/assets/{_ASSET_NAME}", id="hashed-asset"),
        pytest.param("/favicon.ico", id="small-asset"),
    ],
)
async def test_a_head_request_keeps_the_identity_content_length_of_its_get(
    bundle: Path, path: str
) -> None:
    """An identity HEAD reports the content-length of the matching identity GET.

    Compression must not disturb the contract the SPA catch-all holds: ``curl -sI`` on an
    identity request reports the size a client downloading without compression would
    receive, with an empty body and the same cache policy.
    """
    app = _app()
    get = await _request(app, "GET", path, accept_encoding="identity")
    head = await _request(app, "HEAD", path, accept_encoding="identity")

    assert head.status_code == get.status_code == 200
    assert head.content == b""
    assert "content-encoding" not in get.headers
    assert "content-encoding" not in head.headers
    assert head.headers["content-length"] == get.headers["content-length"]
    assert head.headers["cache-control"] == get.headers["cache-control"]
