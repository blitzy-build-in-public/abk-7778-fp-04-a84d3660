"""Integration tests for the role-gated API reference surface of ``app.main``.

QA finding QA-O002-F01: ``GET /api/openapi.json`` answered 200 anonymously with the whole
schema — 44 paths, every request and response model and the agent ingest contract — and
``GET /api/docs`` rendered Swagger UI anonymously, pulling ``swagger-ui-bundle.js`` and
``swagger-ui.css`` from a public CDN with no integrity metadata. ``app.main.create_app``
now switches FastAPI's own schema and documentation routes off and mounts one route,
``GET /api/openapi.json``, behind :data:`app.api.deps.AdminDep`, so the schema is
published to the admin role like every other administrative endpoint and no interactive
docs page exists to load third-party script.

What is pinned here over the real application — its own routers, dependencies, exception
handlers and middleware, driven through ``httpx.ASGITransport`` inside its lifespan:

* **The gate.** An anonymous call answers ``401 unauthorized`` in the uniform envelope;
  the viewer and operator roles answer ``403 forbidden``; only the admin role reads the
  document.
* **The document.** The admin response is the application's own OpenAPI document: it
  lists the ``/api/v1/...`` dashboard routes, and it does not list the schema route
  itself (``include_in_schema=False``) nor the SPA catch-all.
* **No interactive docs page.** ``GET /api/docs`` and the other built-in docs paths answer
  the 404 ``not_found`` envelope for an anonymous caller and for an admin alike: they fall
  through to the SPA catch-all, which refuses every path under ``/api`` with the JSON
  envelope rather than serving the dashboard document.
* **The response headers.** Every answer — the 401 and 403 refusals, the admin's 200 and
  the 404 of the docs paths — carries the four security headers and
  ``Cache-Control: no-store``: the API header policy applies to every path under ``/api``
  (QA finding QA-O002-F02).

The harness is the shared one in ``tests/conftest.py``: the schema is truncated around
every test, the application is ``app.main.create_app`` with the request-scoped session
dependency pointed at the test session, and the bearer headers come from the real
``create_access_token`` through the ``auth_headers``/``admin_headers`` fixtures. No store
other than PostgreSQL is contacted.
"""

from __future__ import annotations

from typing import Any

import httpx
import pytest

from app.main import API_CACHE_CONTROL, OPENAPI_URL, SECURITY_HEADERS

pytestmark = pytest.mark.integration

#: The built-in documentation paths FastAPI would have served had the factory left its
#: defaults on: the Swagger page, the ReDoc page and the Swagger OAuth2 redirect.
DOCS_PATHS: tuple[str, ...] = ("/api/docs", "/api/redoc", "/api/docs/oauth2-redirect")


def _error(response: httpx.Response, status: int, code: str) -> dict[str, Any]:
    """Assert ``response`` is ``status`` in the uniform envelope, and return its error.

    The envelope of plan 0.7.3 is ``{"error": {"code", "message", "details"}}``, so no
    assertion here accepts a bare status code.
    """
    assert response.status_code == status, (
        f"expected HTTP {status}, got {response.status_code}: {response.text}"
    )
    body = response.json()
    assert set(body) == {"error"}, f"the error body carries one envelope key: {body}"
    error = body["error"]
    assert set(error) == {"code", "message", "details"}, f"unexpected envelope shape: {error}"
    assert error["code"] == code, f"expected code {code!r}, got {error['code']!r}"
    assert isinstance(error["message"], str) and error["message"], "message must be non-empty"
    assert isinstance(error["details"], dict), "details must be an object"
    return error


def _assert_hardened(response: httpx.Response) -> None:
    """Assert the API header policy: the four security headers and ``Cache-Control: no-store``."""
    for name, value in SECURITY_HEADERS:
        assert response.headers[name.lower()] == value, name
    assert response.headers["cache-control"] == API_CACHE_CONTROL == "no-store"


# ------------------------------------------------------------------- authentication


async def test_the_schema_answers_401_unauthorized_to_an_anonymous_caller(
    client: httpx.AsyncClient,
) -> None:
    """``GET /api/openapi.json`` with no credential is ``401`` and publishes no schema."""
    client.cookies.clear()

    response = await client.get(OPENAPI_URL)

    error = _error(response, 401, "unauthorized")
    assert error["details"] == {}
    _assert_hardened(response)


@pytest.mark.parametrize("role", ["viewer", "operator"])
async def test_the_schema_answers_403_forbidden_below_the_admin_role(
    client: httpx.AsyncClient, auth_headers: Any, role: str
) -> None:
    """An authenticated viewer or operator is ``403``: the schema is an admin surface."""
    headers = await auth_headers(role)

    response = await client.get(OPENAPI_URL, headers=headers)

    error = _error(response, 403, "forbidden")
    assert error["details"] == {}
    _assert_hardened(response)


# ----------------------------------------------------------------------- the document


async def test_an_admin_reads_the_application_openapi_document(
    client: httpx.AsyncClient, app_instance: Any, admin_headers: dict[str, str]
) -> None:
    """The admin's answer is the application's own schema, without the schema route itself."""
    response = await client.get(OPENAPI_URL, headers=admin_headers)

    assert response.status_code == 200, response.text
    assert response.headers["content-type"].startswith("application/json")
    document = response.json()
    assert document == app_instance.openapi()
    paths = set(document["paths"])
    assert "/api/v1/hosts" in paths
    assert all(path.startswith("/api/v1/") for path in paths)
    assert OPENAPI_URL not in paths
    assert "/{full_path:path}" not in paths
    _assert_hardened(response)


# ------------------------------------------------------------------ the docs surface


@pytest.mark.parametrize("path", DOCS_PATHS)
async def test_the_built_in_docs_paths_answer_the_not_found_envelope(
    client: httpx.AsyncClient, admin_headers: dict[str, str], path: str
) -> None:
    """No interactive docs page is served, anonymously or to an admin.

    Each built-in docs path matched no route and fell through to the SPA catch-all, which
    refuses a path under ``/api`` with the 404 ``not_found`` envelope — never the
    dashboard document and never a page that loads a script from a CDN.
    """
    anonymous = await client.get(path)
    authenticated = await client.get(path, headers=admin_headers)

    for response in (anonymous, authenticated):
        error = _error(response, 404, "not_found")
        assert error["details"] == {}
        assert response.headers["content-type"].startswith("application/json")
        _assert_hardened(response)
