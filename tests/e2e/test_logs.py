"""Acceptance row 6 — log tail and search with rotation handling (plan 0.10.2).

Reviewer action: search for ``payment-gateway`` on the Logs page, open live tail on one
source, and wait for a rotation cycle. Observable result: the fixed number of seeded lines
returns with host, source and level; new lines appear in the tail within 2 s; and after
``loggen`` renames and recreates the file the tail continues with no missing and no
duplicated lines.

The negatives the row names: a query with no matches is an empty result set rather than a
``500``, and a log source removed while its tail is open stops the stream and reports
``source removed``.

Where the expected numbers come from. ``deploy/simhost/loggen.sh`` seeds each simulated
host's two logs from ``fixtures/log-corpus.ndjson`` in ``seq`` order and then writes
follow-on lines numbered from ``evt=1001`` that share no word with the corpus, so the
seeded counts are fixed for the life of the container. Every number this module asserts
is derived from that corpus file with the standard library only — never written down
here — so a change to the corpus moves the expectation with it.

Two measurements are reported rather than assumed: the delay between an ingested line and
its arrival on the tail socket (the control plane's own path, driven from a host this
module enrols), and the sequence of ``evt`` numbers the tail delivered across a rotation
(``loggen`` numbers every follow-on line consecutively, so a lost or duplicated line is a
gap or a repeat in that sequence).
"""

from __future__ import annotations

import itertools
import json
import re
import secrets
import time
from collections import Counter
from typing import Any

import pytest
from support import (
    LOG_CORPUS,
    WsClosed,
    WsTimeout,
    ago,
    print_measurement,
    summarise,
    utc_now,
)

# The phrase the row searches for, and the phrase that narrows it further.
SEARCH_PHRASE = "payment-gateway"
CONTIGUOUS_PHRASE = "payment-gateway timeout"

# Absent from the corpus, so any match would mean the search is not filtering.
NO_MATCH_PHRASE = "e2e-no-such-phrase-0000"

# The delay between a line's own timestamp and its arrival on the tail socket. The agent
# polls its sources every 500 ms and ships a batch at most once a second
# (agent/internal/tailer: defaultPollInterval, defaultBatchInterval), so two seconds is
# the path's own budget with the transport on top.
TAIL_LATENCY_BOUND_SECONDS = 2.0

# The simulated host rotates its logs every 60 s from the entrypoint's forced cycle, so a
# tail held open this long has certainly lived through one.
ROTATION_WINDOW_SECONDS = 75.0

_EVT = re.compile(r"\bevt=(\d+)\b")


def _corpus() -> list[dict[str, Any]]:
    """Read fixtures/log-corpus.ndjson with the standard library only."""
    return [
        json.loads(line) for line in LOG_CORPUS.read_text(encoding="utf-8").splitlines() if line
    ]


def _seeded_host(api: Any, name: str = "sim-host-a") -> dict[str, Any]:
    """Return the named seeded host's fleet row."""
    for host in api.get("/hosts"):
        if host["name"] == name:
            return dict(host)
    raise AssertionError(f"GET /api/v1/hosts holds no host named {name!r}")


def _search(api: Any, **params: Any) -> dict[str, Any]:
    """Run one log search over a week's window and return the page."""
    query: dict[str, Any] = {"from": ago(7 * 24 * 3600), "limit": 500}
    query.update(params)
    return dict(api.get("/logs", params=query))


def _log_source(api: Any, host_id: str, path_suffix: str) -> dict[str, Any] | None:
    """Return the configured log source whose path ends with ``path_suffix``, if any.

    The source is found by the file it follows rather than by its configured name: the
    name is the seed job's choice, while ``deploy/simhost/loggen.sh`` fixes the paths.
    """
    for source in api.get(f"/hosts/{host_id}/log-sources"):
        if str(source["path"]).endswith(path_suffix):
            return dict(source)
    return None


def _tail_ticket(api: Any, host_id: str, source_id: int) -> str:
    """Mint the single-use ticket a log tail socket presents."""
    minted = api.post(
        "/stream/tickets",
        payload={"resource": "logs", "params": {"host_id": host_id, "source_id": str(source_id)}},
    )
    assert minted["ticket"], f"minting a logs ticket answered {minted!r}"
    return str(minted["ticket"])


def test_search_returns_the_seeded_corpus_lines(admin: Any) -> None:
    """``payment-gateway`` returns exactly the corpus's matching lines for each simulated host."""
    corpus = _corpus()
    matching = [record for record in corpus if SEARCH_PHRASE in record["line"]]
    expected_levels = Counter(record["level"] for record in matching)
    expected_sources = Counter(record["source"] for record in matching)
    contiguous = sum(1 for record in matching if CONTIGUOUS_PHRASE in record["line"])
    assert matching, "the corpus holds no record with the searched phrase; the fixture is wrong"

    for name in ("sim-host-a", "sim-host-b", "sim-host-c"):
        host = _seeded_host(admin, name)
        page = _search(admin, host_id=host["id"], q=SEARCH_PHRASE)
        items = page["items"]
        print(f"MEASURE {name} search {SEARCH_PHRASE!r}: {len(items)} lines")
        assert len(items) == len(matching), (
            f"{name} returned {len(items)} lines for {SEARCH_PHRASE!r}; the corpus holds "
            f"{len(matching)} and loggen's follow-on lines never carry the phrase"
        )
        assert Counter(item["level"] for item in items) == expected_levels, (
            f"{name}'s levels are {Counter(item['level'] for item in items)}, not {expected_levels}"
        )
        assert sorted(Counter(item["source"] for item in items).values()) == sorted(
            expected_sources.values()
        ), (
            f"{name}'s lines split across sources as "
            f"{Counter(item['source'] for item in items)}, not the corpus's "
            f"{dict(expected_sources)}"
        )
        for item in items:
            assert item["host_id"] == host["id"], f"a line names another host: {item!r}"
            assert item["source"], f"a line carries no source name: {item!r}"
            assert item["level"] in ("debug", "info", "warn", "error"), (
                f"a line carries level {item['level']!r}"
            )
            assert SEARCH_PHRASE in item["message"], f"a line does not carry the phrase: {item!r}"

        narrowed = _search(admin, host_id=host["id"], q=CONTIGUOUS_PHRASE)
        assert len(narrowed["items"]) == contiguous, (
            f"{name} returned {len(narrowed['items'])} lines for the contiguous phrase; the "
            f"corpus holds {contiguous}"
        )

        by_level = _search(admin, host_id=host["id"], q=SEARCH_PHRASE, level="error")
        assert len(by_level["items"]) == expected_levels["error"], (
            f"{name} returned {len(by_level['items'])} error lines; the corpus holds "
            f"{expected_levels['error']}"
        )


def test_a_query_with_no_matches_answers_an_empty_page(admin: Any) -> None:
    """A search that matches nothing is an empty result set, never a server error."""
    host = _seeded_host(admin)
    exchange = admin.call(
        "GET",
        "/logs",
        params={"host_id": host["id"], "q": NO_MATCH_PHRASE, "limit": 100, "from": ago(24 * 3600)},
    )
    assert exchange.status == 200, (
        f"a query with no matches answered {exchange.status}: {exchange.body!r}"
    )
    page = exchange.body
    assert isinstance(page, dict), f"the answer is not a page: {page!r}"
    assert page["items"] == [], f"a query with no matches returned {page['items']!r}"
    assert page["next_cursor"] is None, f"an empty page carries next_cursor {page['next_cursor']!r}"


def test_live_tail_delivers_new_lines_within_two_seconds(admin: Any, scripted_host: Any) -> None:
    """A line ingested for a source reaches its open tail within the two-second budget."""
    agent = scripted_host("e2e-tail")
    source = admin.post(
        f"/hosts/{agent.host_id}/log-sources",
        payload={
            "name": "e2e-app",
            "path": "/var/log/fleetview/e2e-app.log",
            "allowed_root": "/var/log/fleetview",
        },
    )["source"]
    source_id = int(source["id"])
    ticket = _tail_ticket(admin, agent.host_id, source_id)

    socket = admin.ws(
        "/logs/tail",
        {
            "host_id": agent.host_id,
            "source_id": str(source_id),
            "ticket": ticket,
        },
    )
    delays: list[float] = []
    try:
        for index in range(3):
            sent_at = utc_now()
            marker = f"e2e-tail-{secrets.token_hex(3)}-{index}"
            agent.batch_logs(source_id, [f"{marker} arrived"], level="info", sent_at=sent_at)
            frames = socket.recv_until(
                lambda frame, expected=marker: any(
                    expected in line["message"] for line in frame.get("lines", [])
                ),
                timeout=10.0,
            )
            received_at = utc_now()
            assert frames, "the tail answered no frame for the ingested line"
            delays.append((received_at - sent_at).total_seconds())
    finally:
        socket.close()

    mean, p95 = print_measurement(
        "log tail ingest->frame delay",
        delays,
        bound=f"p95 <= {TAIL_LATENCY_BOUND_SECONDS:.1f}s",
    )
    assert p95 <= TAIL_LATENCY_BOUND_SECONDS, (
        f"an ingested line reached the tail after a p95 of {p95:.2f}s (mean {mean:.2f}s), "
        f"past the {TAIL_LATENCY_BOUND_SECONDS:.1f}s the row allows"
    )


def test_live_tail_reports_source_removed(admin: Any, scripted_host: Any) -> None:
    """Disabling a source ends its open tail with an ``end`` frame naming the reason."""
    agent = scripted_host("e2e-tail-removed")
    source = admin.post(
        f"/hosts/{agent.host_id}/log-sources",
        payload={
            "name": "e2e-removable",
            "path": "/var/log/fleetview/e2e-removable.log",
            "allowed_root": "/var/log/fleetview",
        },
    )["source"]
    source_id = int(source["id"])
    ticket = _tail_ticket(admin, agent.host_id, source_id)
    socket = admin.ws(
        "/logs/tail",
        {"host_id": agent.host_id, "source_id": str(source_id), "ticket": ticket},
    )
    try:
        marker = f"e2e-removable-{secrets.token_hex(3)}"
        agent.batch_logs(source_id, [f"{marker} before removal"])
        socket.recv_until(
            lambda frame: any(marker in line["message"] for line in frame.get("lines", [])),
            timeout=10.0,
        )
        admin.patch(f"/hosts/{agent.host_id}/log-sources/{source_id}", payload={"enabled": False})
        try:
            frames = socket.recv_until(lambda frame: frame.get("type") == "end", timeout=20.0)
        except WsClosed as closed:
            raise AssertionError(
                f"the tail closed with {closed.code} before sending its end frame"
            ) from closed
        except WsTimeout as stalled:
            raise AssertionError("the tail never reported that its source was removed") from stalled
        assert frames[-1]["reason"] == "source removed", (
            f"the end frame carries reason {frames[-1]['reason']!r}, not 'source removed'"
        )
    finally:
        socket.close()


def test_live_tail_survives_a_rotation_without_loss_or_duplication(admin: Any) -> None:
    """Across one rotation the tail delivers every follow-on line of the source exactly once."""
    host = _seeded_host(admin)
    source = _log_source(admin, host["id"], "app.log")
    if source is None:
        pytest.skip("sim-host-a configures no source on /var/log/fleetview/app.log")
    source_name = str(source["name"])
    ticket = _tail_ticket(admin, host["id"], int(source["id"]))

    socket = admin.ws(
        "/logs/tail",
        {"host_id": host["id"], "source_id": str(source["id"]), "ticket": ticket},
    )
    sequences: list[int] = []
    arrivals: list[float] = []
    seen: set[int] = set()
    started = time.monotonic()
    try:
        while time.monotonic() - started < ROTATION_WINDOW_SECONDS:
            remaining = ROTATION_WINDOW_SECONDS - (time.monotonic() - started)
            try:
                frame = socket.recv(min(max(remaining, 0.1), 5.0))
            except WsTimeout:
                continue
            except WsClosed as closed:
                raise AssertionError(
                    f"the tail closed with {closed.code} during the rotation window: "
                    f"{closed.reason!r}"
                ) from closed
            received = time.monotonic()
            for line in frame.get("lines", []):
                assert line["host_id"] == host["id"], (
                    f"the tail delivered another host's line: {line!r}"
                )
                assert line["source"] == source_name, (
                    f"the tail delivered a line of source {line['source']!r}, not {source_name!r}"
                )
                match = _EVT.search(str(line["message"]))
                if not match:
                    continue
                number = int(match.group(1))
                if number < 1001:
                    continue  # a seeded corpus line, not a follow-on line
                sequences.append(number)
                arrivals.append(received - started)
                seen.add(number)
    finally:
        socket.close()

    assert len(sequences) >= 8, (
        f"the tail delivered only {len(sequences)} follow-on lines in "
        f"{ROTATION_WINDOW_SECONDS:.0f}s; loggen writes one every two seconds across the "
        "two sources, so its app log alone yields about one every four"
    )
    assert len(sequences) == len(seen), (
        f"the tail delivered {len(sequences)} follow-on lines carrying {len(seen)} distinct "
        "evt numbers: a line was duplicated across the rotation"
    )
    ordered = sorted(sequences)
    steps = [later - earlier for earlier, later in itertools.pairwise(ordered)]
    assert all(step == 2 for step in steps), (
        f"the evt numbers are not the consecutive even run loggen writes "
        f"(steps {sorted(set(steps))}): a line was lost across the rotation"
    )
    gaps = [later - earlier for earlier, later in itertools.pairwise(arrivals)]
    mean, p95 = summarise(gaps)
    print(
        f"MEASURE tail across rotation: {len(seen)} follow-on lines, evt "
        f"{ordered[0]}..{ordered[-1]}, arrival gap mean={mean:.2f}s p95={p95:.2f}s"
    )
    assert p95 <= 6.0, (
        f"the p95 gap between delivered lines is {p95:.2f}s; loggen writes one every four "
        "seconds per source, so a longer gap means the tail stalled"
    )
    elapsed = time.monotonic() - started
    assert elapsed >= 60.0, (
        f"the tail was held open only {elapsed:.0f}s, shorter than the 60s rotation cycle "
        "the fixture runs"
    )
