"""Acceptance row 6 — log tail and search with rotation handling (plan 0.10.2).

Reviewer action: search for ``payment-gateway`` on the Logs page, open live tail on one
source, and wait for a rotation cycle. Observable result: the fixed number of seeded lines
returns with host, source and level; new lines appear in the tail within 2 s; and after
``loggen`` renames and recreates the file tailing continues with no missing and no
duplicated lines. The row's negatives: a query with no matches is an empty result set
rather than a ``500``, and a log source removed while its tail is open stops the stream and
reports ``source removed``.

Where the numbers come from. ``deploy/simhost/loggen.sh`` seeds each simulated host's two
logs from ``fixtures/log-corpus.ndjson`` in ``seq`` order and then writes follow-on lines
numbered from ``evt=1001`` that share no word with the corpus. Every expected count, level,
source and ``evt`` id this module asserts is derived from that file with the standard
library only — no corpus number is written down here — so a change to the corpus moves the
expectation with it.

How many corpus generations a host holds. A simulated host's container re-seeds the corpus
with fresh timestamps whenever it is recreated (``loggen`` seeds only an empty log), and the
store keeps every generation, so one host's ``log_entries`` holds k >= 1 complete copies of
the fixture rather than one. The assertions are therefore generation-aware: every seeded
``evt`` must appear exactly k times with its corpus level and source, k is read from the
response, and a line missing from a generation or duplicated beyond the common count fails.
On a freshly started stack k is 1.

The routing split the row is about: the agent follows the configured paths and ships what
it reads, the backend stores the lines and answers search, and the live tail is pushed.
Nothing here reads a log file on a host — proving the pipeline delivers on its own is the
point of the module.

Precondition: a host deleted from the fleet keeps its lines. ``log_entries.host_id``
carries no foreign key to ``hosts`` by design (plan 0.4.5), so ``DELETE /api/v1/hosts/{id}``
removes the host record and leaves every line it shipped in place until the day partition
is dropped by retention. On a retained stack — one whose database has had a host deleted and
re-seeded, which is what a second ``make verify`` run on the same volumes does — a fleet-wide
phrase search therefore returns those retained lines beside the seeded fleet's, and the
fleet-wide comparison tolerates them: each one is still checked line by line (its source,
level, ``evt`` and phrase must be the fixture's), the per-host walks stay exact for the
seeded hosts, and the fleet total is the seeded total plus the retained lines. Asserting
the fleet-wide count against the seeded fleet alone would fail a stack whose product
behaviour is exactly what the plan specifies.

Retention is not waited for. Dropping an expired day partition is a day-boundary behaviour
the suite cannot wait out, so the window is asserted to be documented and to match the
default the stack ships with instead of being observed.

Two claims are measured and printed rather than assumed: the delay between a line and its
arrival on the open tail, and the sequence of ``evt`` numbers the tail delivered across a
rotation (``loggen`` numbers every follow-on line consecutively, so a lost or duplicated
line is a gap or a repeat in that sequence).
"""

from __future__ import annotations

import itertools
import json
import re
import secrets
import time
from collections import Counter
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from support import (
    LOG_CORPUS,
    REPO_ROOT,
    SEEDED_HOSTS,
    WsClosed,
    WsTimeout,
    iso,
    parse_iso,
    print_measurement,
    seeded_hosts,
    summarise,
    utc_now,
)

pytestmark = pytest.mark.e2e

# The phrase the row searches for, and the same query narrowed to the records that carry
# both of its words — which is what the API's full-text AND answers.
SEARCH_PHRASE = "payment-gateway"
NARROW_TERMS = ("payment-gateway", "timeout")

# Absent from the corpus, so any match would mean the search is not filtering.
NO_MATCH_PHRASE = "e2e-no-such-phrase-0000"

# The delay a live line may take to reach its open tail (plan 0.10.2 row 6). A line the
# agent shipped carries its own stamp at one-second resolution, so a delay measured from
# that stamp can read up to one second longer than the write itself took.
TAIL_LATENCY_BOUND_SECONDS = 2.0
STAMP_GRANULARITY_SECONDS = 1.0

# deploy/simhost/entrypoint.sh forces a rename-and-create logrotate cycle on a one-minute
# loop, so a tail held open longer than that period has certainly lived through one.
ROTATION_CYCLE_SECONDS = timedelta(minutes=1).total_seconds()
ROTATION_WINDOW_SECONDS = 75.0

# loggen.sh writes one follow-on line every two seconds, alternating its two sources, so a
# single source's log grows every four seconds; an arrival gap of twice that means the
# tail stalled rather than that the fixture paused.
FOLLOW_ON_INTERVAL_SECONDS = 2.0
SOURCE_LINE_CADENCE_SECONDS = 2.0 * FOLLOW_ON_INTERVAL_SECONDS

# The first follow-on evt number loggen.sh writes; everything below it is corpus content.
LIVE_EVT_FLOOR = 1001

# How many follow-on lines a rotation window has to deliver to be evidence at all: the
# fixture's cadence promises about eighteen on one source, so a shortfall to half of them
# means the pipeline stalled rather than that the window was short.
MIN_FOLLOW_ON_LINES = 8

# Live-tail samples and their deadlines. Three lines of one source span about twelve
# seconds; the frame deadline is what a single ingested line may take to be pushed.
LIVE_LINE_SAMPLE = 3
LIVE_LINE_DEADLINE_SECONDS = 30.0
FRAME_DEADLINE_SECONDS = 10.0
SOURCE_REMOVED_DEADLINE_SECONDS = 20.0

# The bounded page walk of a search: the API answers at most 500 rows a page, and a cursor
# that never terminates is a defect this cap turns into a failure instead of a hang.
PAGE_ROWS = 500
PAGE_CAP = 40

# A seed block spans at most the corpus's worth of its 2s steps, so phrase-bearing lines
# further apart than this belong to different generations of the fixture, and a window
# this far either side of a generation's anchors covers the whole block.
GENERATION_GAP_SECONDS = 900.0
GENERATION_WINDOW_MARGIN_SECONDS = 180.0

# The corpus line shape: `<RFC3339 stamp> <LEVEL> <source> evt=<NNNN> <message>`.
_LINE_SHAPE = re.compile(
    r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z (?P<level>INFO|WARN|ERROR) "
    r"(?P<source>[a-z0-9-]+) evt=(?P<evt>\d{4,}) "
)
_EVT = re.compile(r"\bevt=(\d+)\b")


# ------------------------------------------------------------------------------ the fixture


@dataclass(frozen=True, slots=True)
class CorpusRecord:
    """One record of ``fixtures/log-corpus.ndjson``."""

    seq: int
    evt: int
    source: str
    level: str
    line: str


@dataclass(frozen=True, slots=True)
class Corpus:
    """``fixtures/log-corpus.ndjson`` as this module's expectations read it."""

    records: tuple[CorpusRecord, ...]
    by_evt: dict[int, CorpusRecord]
    evt_ids: frozenset[int]
    sources: frozenset[str]
    levels: frozenset[str]

    def matching(
        self,
        phrase: str = "",
        *,
        level: str | None = None,
        source: str | None = None,
    ) -> tuple[CorpusRecord, ...]:
        """Return the records one search with these filters answers with.

        The filters mirror the API's own: ``q`` is a full-text AND over the line's words
        (``websearch_to_tsquery``) and ``level`` and ``source`` are equality on the stored
        row. The corpus carries no inflected form of any term it holds, so matching a
        query's words as text reaches the same set a stemming dictionary does.
        """
        terms = phrase.split()
        return tuple(
            record
            for record in self.records
            if all(term in record.line for term in terms)
            and (level is None or record.level == level)
            and (source is None or record.source == source)
        )

    def counts_by(self, field: str) -> dict[str, int]:
        """Return how many records carry each value of ``source`` or ``level``."""
        counts = Counter(str(getattr(record, field)) for record in self.records)
        return dict(sorted(counts.items()))


def _load_corpus() -> Corpus:
    """Read the fixture once, deriving every expected number in this module."""
    records: list[CorpusRecord] = []
    for raw in LOG_CORPUS.read_text(encoding="utf-8").splitlines():
        if not raw.strip():
            continue
        entry = json.loads(raw)
        match = _EVT.search(str(entry["line"]))
        if match is None:
            raise ValueError(f"corpus record {entry['seq']} carries no evt= id")
        records.append(
            CorpusRecord(
                seq=int(entry["seq"]),
                evt=int(match.group(1)),
                source=str(entry["source"]),
                level=str(entry["level"]),
                line=str(entry["line"]),
            )
        )
    return Corpus(
        records=tuple(records),
        by_evt={record.evt: record for record in records},
        evt_ids=frozenset(record.evt for record in records),
        sources=frozenset(record.source for record in records),
        levels=frozenset(record.level for record in records),
    )


CORPUS = _load_corpus()


@dataclass(frozen=True, slots=True)
class Generations:
    """How many complete corpus generations a set of delivered lines amounts to."""

    k: int
    missing: frozenset[int]
    duplicated: dict[int, int]
    unexpected: frozenset[int]


def _generations(evts: Iterable[int], expected: frozenset[int]) -> Generations:
    """Count the seeded evt ids delivered and say how many whole generations they are.

    A recreated simulated host re-seeds the corpus and the store keeps both generations,
    so a host holds k >= 1 complete copies of the fixture. What stays true whatever k is:
    every seeded evt id appears exactly k times. So
      missing    = the seeded ids that arrived fewer times than the rarest of them,
      duplicated = the ids that arrived more often than that common count,
      unexpected = the ids the fixture does not hold at all.
    A partial generation, a re-shipped line and a match the corpus never carried each fall
    out of one of the three, and ``k == 1`` is the fresh-stack form.
    """
    counts = Counter(evts)
    unexpected = frozenset(set(counts) - expected)
    seeded = {evt: count for evt, count in counts.items() if evt in expected}
    missing = frozenset(expected - set(seeded))
    k = min(seeded.values()) if seeded and not missing else 0
    duplicated = {evt: count - k for evt, count in seeded.items() if count > k} if k else {}
    return Generations(k=k, missing=missing, duplicated=duplicated, unexpected=unexpected)


def _assert_whole_generations(seen: Generations, *, label: str) -> int:
    """Assert the lines are ``k >= 1`` whole generations and return that ``k``."""
    assert not seen.missing, (
        f"{label}: {len(seen.missing)} seeded evt ids never arrived "
        f"(missing {sorted(seen.missing)[:10]}); a line was lost"
    )
    assert not seen.duplicated, (
        f"{label}: {len(seen.duplicated)} seeded evt ids arrived more often than the "
        f"common k={seen.k} (duplicated {dict(sorted(seen.duplicated.items())[:10])}); a "
        "line was delivered twice"
    )
    assert not seen.unexpected, (
        f"{label}: {len(seen.unexpected)} lines carry an evt id the fixture does not hold "
        f"({sorted(seen.unexpected)[:10]}); the search matched something else"
    )
    assert seen.k >= 1, f"{label}: no complete corpus generation arrived"
    return seen.k


def _evt_id(message: str) -> int | None:
    """Return the ``evt=`` number a line carries, or ``None`` when it carries none."""
    match = _EVT.search(message)
    return int(match.group(1)) if match else None


def _evts(items: Iterable[dict[str, Any]]) -> list[int]:
    """Return every line's evt id, asserting each line carries one."""
    found: list[int] = []
    for item in items:
        evt = _evt_id(str(item["message"]))
        assert evt is not None, f"a line carries no evt= id: {item!r}"
        found.append(evt)
    return found


# --------------------------------------------------------------------------- the API and tab


def _seeded_hosts(api: Any) -> dict[str, dict[str, Any]]:
    """Return the seed job's hosts as ``GET /api/v1/hosts`` reports them, keyed by name."""
    found = seeded_hosts(api)
    absent = [name for name in SEEDED_HOSTS if name not in found]
    assert not absent, f"GET /api/v1/hosts holds no seeded host named {absent}"
    return found


def _sources_by_stem(api: Any, host_id: str) -> dict[str, dict[str, Any]]:
    """Map a host's log sources by the file each follows: ``app.log`` -> ``app``.

    The corpus names a source by its own token and the seed job names the row the same,
    and keying on the path's stem keeps the mapping right if an administrator renames the
    row.
    """
    sources: dict[str, dict[str, Any]] = {}
    for source in api.get(f"/hosts/{host_id}/log-sources"):
        sources[Path(str(source["path"])).stem] = dict(source)
    return sources


def _search(api: Any, **filters: Any) -> tuple[list[dict[str, Any]], int]:
    """Page one search to its end with the opaque cursor; return ``(items, pages)``.

    No window is defaulted: an absent ``from``/``to`` is unbounded in this API, which is
    what keeps a corpus count independent of when the stack started and of how many
    generations its store holds. ``next_cursor is None`` is the API's last-page signal, and
    the page cap turns a cursor that never ends into a failure instead of a hang.
    """
    query: dict[str, Any] = {"limit": PAGE_ROWS, **filters}
    items: list[dict[str, Any]] = []
    pages = 0
    while True:
        page = api.get("/logs", params=query)
        pages += 1
        items.extend(page["items"])
        cursor = page.get("next_cursor")
        if cursor is None:
            return items, pages
        assert pages < PAGE_CAP, (
            f"a search for {filters!r} was still answering a next_cursor after {pages} "
            f"pages of {PAGE_ROWS}"
        )
        query["cursor"] = cursor


def _create_source(api: Any, host_id: str, name: str, filename: str) -> dict[str, Any]:
    """Add one log source under the fixture root to an enrolled host and return its row."""
    created = api.post(
        f"/hosts/{host_id}/log-sources",
        payload={
            "name": name,
            "path": f"/var/log/fleetview/{filename}",
            "allowed_root": "/var/log/fleetview",
        },
    )
    return dict(created["source"])


def _tail_ticket(api: Any, host_id: str, source_id: int) -> str:
    """Mint the single-use ticket one log tail socket presents."""
    minted = api.post(
        "/stream/tickets",
        payload={
            "resource": "logs",
            "params": {"host_id": host_id, "source_id": str(source_id)},
        },
    )
    assert minted["ticket"], f"minting a logs ticket answered {minted!r}"
    return str(minted["ticket"])


def _open_tail(api: Any, host_id: str, source_id: int) -> Any:
    """Open the live tail socket of one source of one host."""
    return api.ws(
        "/logs/tail",
        {
            "host_id": host_id,
            "source_id": str(source_id),
            "ticket": _tail_ticket(api, host_id, source_id),
        },
    )


def _dotenv_value(path: Path, key: str) -> str:
    """Return the value ``key`` carries in a compose ``--env-file``, or an empty string."""
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        name, separator, value = line.partition("=")
        if separator and name.strip() == key:
            return value.strip()
    return ""


@pytest.fixture(scope="module", autouse=True)
def _seeded_sources_left_enabled(admin: Any) -> Iterator[None]:
    """Assert after the module that every seeded host still follows both of its logs.

    This module disables a source only on a host it enrolled and then deleted, so the
    promise that both seeded sources stay enabled is checked rather than trusted: a source
    left disabled would hide the seeded corpus from the rest of the suite and from the
    next run.
    """
    yield
    for name, host in _seeded_hosts(admin).items():
        sources = admin.get(f"/hosts/{host['id']}/log-sources")
        disabled = [source["name"] for source in sources if not source["enabled"]]
        assert not disabled, f"{name} is left with log sources disabled: {disabled}"
        print(f"MEASURE {name} log sources left enabled: {[s['name'] for s in sources]}")


def _assert_every_generation_is_complete(admin: Any, host: dict[str, Any]) -> None:
    """Assert every corpus generation the host's store holds is whole and unique.

    This is the rotation's evidence in the store rather than on the socket: a tailer that
    had re-read the rotated file, or abandoned the old inode before its last line, leaves
    a generation holding a seeded line twice or short of one. A generation is located by
    the timestamps of the corpus lines that carry the search phrase — the rest of the
    block is stamped within moments of them — and the window is widened either side of
    those anchors; every seeded ``evt`` must then appear exactly k times, with its corpus
    level and source.
    """
    anchors, anchor_pages = _search(admin, host_id=host["id"], q=SEARCH_PHRASE)
    assert anchors, (
        f"{host['name']} holds no line carrying {SEARCH_PHRASE!r}, so no corpus "
        "generation can be located in its store"
    )
    blocks: list[list[datetime]] = []
    for stamp in sorted(parse_iso(str(item["ts"])) for item in anchors):
        if blocks and (stamp - blocks[-1][-1]).total_seconds() <= GENERATION_GAP_SECONDS:
            blocks[-1].append(stamp)
        else:
            blocks.append([stamp])
    print(
        f"MEASURE {host['name']} corpus generations located in the store: {len(blocks)} "
        f"({len(anchors)} anchor lines over {anchor_pages} page(s))"
    )

    for index, block in enumerate(blocks, start=1):
        window_from = iso(block[0] - timedelta(seconds=GENERATION_WINDOW_MARGIN_SECONDS))
        window_to = iso(block[-1] + timedelta(seconds=GENERATION_WINDOW_MARGIN_SECONDS))
        items, pages = _search(
            admin,
            host_id=host["id"],
            **{"from": window_from, "to": window_to},
        )
        seeded: list[int] = []
        live = 0
        for item in items:
            evt = _evt_id(str(item["message"]))
            record = CORPUS.by_evt.get(evt) if evt is not None else None
            if record is None:
                live += 1
                continue
            assert item["source"] == record.source, (
                f"evt={evt} is stored under source {item['source']!r}; the corpus carries "
                f"{record.source!r}"
            )
            assert item["level"] == record.level, (
                f"evt={evt} is stored with level {item['level']!r}; the corpus carries "
                f"{record.level!r}"
            )
            seeded.append(evt)
        seen = _generations(seeded, CORPUS.evt_ids)
        k = _assert_whole_generations(
            seen,
            label=f"{host['name']} corpus lines in [{window_from}, {window_to})",
        )
        print(
            f"MEASURE {host['name']} generation window {index}: "
            f"seeded={len(CORPUS.evt_ids)} delivered={len(seeded)} k={k} "
            f"missing={len(seen.missing)} duplicated={len(seen.duplicated)} "
            f"live_lines={live} pages={pages}"
        )


# ------------------------------------------------------------------------------- the tests


def test_search_returns_the_exact_seeded_match_count(admin: Any) -> None:
    """``payment-gateway`` returns the fixture's own lines for every seeded host.

    The seeded hosts' counts are exact; a retained stack's lines of a deleted host
    come back beside them (see the module docstring) and are each held to the
    fixture's own level, source, ``evt`` and phrase without being counted against
    the seeded fleet.
    """
    hosts = _seeded_hosts(admin)
    phrase_records = CORPUS.matching(SEARCH_PHRASE)
    expected_evts = frozenset(record.evt for record in phrase_records)
    assert phrase_records, f"the fixture holds no record carrying {SEARCH_PHRASE!r}"
    print(
        f"FIXTURE log-corpus.ndjson: {len(CORPUS.records)} records, "
        f"sources={CORPUS.counts_by('source')}, levels={CORPUS.counts_by('level')}, "
        f"{SEARCH_PHRASE!r} in {len(phrase_records)} records (evt "
        f"{sorted(expected_evts)})"
    )

    fleet_items, fleet_pages = _search(admin, q=SEARCH_PHRASE)
    print(
        f"MEASURE fleet search {SEARCH_PHRASE!r}: {len(fleet_items)} lines over "
        f"{fleet_pages} page(s)"
    )

    expected_total = 0
    per_host: dict[str, list[int]] = {}
    for name in SEEDED_HOSTS:
        host = hosts[name]
        items, pages = _search(admin, host_id=host["id"], q=SEARCH_PHRASE)
        evts = _evts(items)
        k = _assert_whole_generations(
            _generations(evts, expected_evts),
            label=f"{name} search {SEARCH_PHRASE!r}",
        )
        expected_total += len(expected_evts) * k
        per_host[host["id"]] = evts
        print(
            f"MEASURE {name} search {SEARCH_PHRASE!r}: {len(items)} lines over {pages} "
            f"page(s), generations k={k}, expected {len(expected_evts) * k}"
        )
        for item, evt in zip(items, evts, strict=True):
            record = CORPUS.by_evt[evt]
            assert item["host_id"] == host["id"], f"another host's line: {item!r}"
            assert item["level"] == record.level, (
                f"evt={evt} came back with level {item['level']!r}; the corpus carries "
                f"{record.level!r}"
            )
            assert item["source"] == record.source, (
                f"evt={evt} came back under source {item['source']!r}; the corpus carries "
                f"{record.source!r}"
            )
            assert SEARCH_PHRASE in str(item["message"]), (
                f"evt={evt} does not carry the searched phrase: {item!r}"
            )
            assert isinstance(item["ts"], str) and item["ts"], (
                f"evt={evt} carries no timestamp: {item!r}"
            )

    retained_items = [item for item in fleet_items if item["host_id"] not in per_host]
    for item in fleet_items:
        if item["host_id"] in per_host:
            assert item["source"] in CORPUS.sources, f"unexpected source: {item!r}"
        else:
            # The deleted host took its log_sources rows with it, and the search
            # renders the source id as the name of a line whose source row is gone
            # (app.services.logs.search outer-joins log_sources for exactly that),
            # so a retained line carries a corpus source or a decimal id.
            assert item["source"] in CORPUS.sources or str(item["source"]).isdigit(), (
                f"unexpected source on a retained line: {item!r}"
            )
        assert item["level"] in CORPUS.levels, f"unexpected level: {item!r}"
        assert SEARCH_PHRASE in str(item["message"]), f"no phrase on the line: {item!r}"
        assert _evt_id(str(item["message"])) in expected_evts, (
            f"the fleet-wide search returned a line that is not one of the fixture's "
            f"phrase records: {item!r}"
        )
        assert isinstance(item["ts"], str) and item["ts"], (
            f"a fleet-wide line carries no timestamp: {item!r}"
        )

    for host_id, evts in per_host.items():
        fleet_evts = sorted(
            evt
            for item in fleet_items
            if item["host_id"] == host_id
            for evt in [_evt_id(str(item["message"])) or 0]
        )
        assert fleet_evts == sorted(evts), (
            f"the fleet-wide search returned {len(fleet_evts)} lines for host {host_id}; "
            f"its host-scoped search returned {len(evts)}"
        )

    assert len(fleet_items) == expected_total + len(retained_items), (
        f"the fleet-wide search returned {len(fleet_items)} lines; the fixture's "
        f"{len(expected_evts)} records per host per generation across {len(per_host)} "
        f"hosts is {expected_total}, plus {len(retained_items)} retained line(s) of "
        f"hosts no longer in the fleet"
    )
    print(
        f"MEASURE fleet total: expected {expected_total} = {len(expected_evts)} per host "
        f"per generation x {len(per_host)} hosts x k, plus {len(retained_items)} retained "
        f"line(s) of deleted hosts, actual {len(fleet_items)}"
    )


def test_search_returns_the_narrowed_phrase_records(admin: Any) -> None:
    """The two-word query answers the fixture's records that carry both words."""
    host = _seeded_hosts(admin)[SEEDED_HOSTS[0]]
    narrow = CORPUS.matching(" ".join(NARROW_TERMS))
    base = CORPUS.matching(SEARCH_PHRASE)
    assert narrow and len(narrow) < len(base), (
        f"the fixture gives no narrowing of {SEARCH_PHRASE!r} by {NARROW_TERMS!r}"
    )

    base_items, _ = _search(admin, host_id=host["id"], q=SEARCH_PHRASE)
    k = _assert_whole_generations(
        _generations(_evts(base_items), frozenset(record.evt for record in base)),
        label=f"{host['name']} search {SEARCH_PHRASE!r}",
    )

    items, pages = _search(admin, host_id=host["id"], q=" ".join(NARROW_TERMS))
    expected = len(narrow) * k
    assert len(items) == expected, (
        f"{host['name']} returned {len(items)} lines for {NARROW_TERMS!r} over {pages} "
        f"page(s); the fixture holds {len(narrow)} per generation x k={k} = {expected}"
    )
    assert sorted(_evts(items)) == sorted(record.evt for record in narrow for _ in range(k)), (
        "the narrowed search answered another set of lines than the fixture's records "
        "that carry both words"
    )
    print(
        f"MEASURE {host['name']} search {NARROW_TERMS!r}: {len(items)} lines over "
        f"{pages} page(s), fixture {len(narrow)} per generation x k={k} = {expected}"
    )


def test_search_filters_by_level_and_source(admin: Any) -> None:
    """``level`` and ``source_id`` each select exactly the fixture's own subset."""
    host = _seeded_hosts(admin)[SEEDED_HOSTS[0]]
    sources = _sources_by_stem(admin, host["id"])
    access = sources.get("access")
    assert access is not None, (
        f"{host['name']} configures no source following access.log: {sorted(sources)}"
    )
    access_id = int(access["id"])
    access_name = str(access["name"])

    base = CORPUS.matching(SEARCH_PHRASE)
    by_level = CORPUS.matching(SEARCH_PHRASE, level="error")
    by_source = CORPUS.matching(SEARCH_PHRASE, source="access")
    both = CORPUS.matching(SEARCH_PHRASE, level="error", source="access")
    assert by_level and by_source and both, (
        "the fixture gives no record for one of the level and source filters"
    )
    assert len(by_level) < len(base) and len(by_source) < len(base), (
        "the fixture's phrase records give no narrowing to prove a filter is applied"
    )
    assert len(both) < len(by_level), (
        "the fixture gives no intersection narrower than the level filter alone"
    )

    base_items, _ = _search(admin, host_id=host["id"], q=SEARCH_PHRASE)
    k = _assert_whole_generations(
        _generations(_evts(base_items), frozenset(record.evt for record in base)),
        label=f"{host['name']} base search {SEARCH_PHRASE!r}",
    )

    narrowed: dict[str, list[dict[str, Any]]] = {}
    cases = (
        ("level=error", by_level, {"level": "error"}),
        (f"source_id={access_id}", by_source, {"source_id": access_id}),
        (
            "level=error&source_id",
            both,
            {"level": "error", "source_id": access_id},
        ),
    )
    for label, records, filters in cases:
        items, pages = _search(admin, host_id=host["id"], q=SEARCH_PHRASE, **filters)
        expected = len(records) * k
        assert len(items) == expected, (
            f"{host['name']} search {SEARCH_PHRASE!r} with {label} returned {len(items)} "
            f"lines over {pages} page(s); the fixture holds {len(records)} per generation "
            f"x k={k} = {expected}"
        )
        assert sorted(_evts(items)) == sorted(record.evt for record in records for _ in range(k)), (
            f"{label} answered another set of lines than the fixture's own records"
        )
        print(
            f"MEASURE {host['name']} {SEARCH_PHRASE!r} + {label}: {len(items)} lines, "
            f"fixture {len(records)} per generation x k={k} = {expected}"
        )
        narrowed[label] = items

    assert all(item["level"] == "error" for item in narrowed["level=error"]), (
        "the level filter returned a line of another level"
    )
    for label in (f"source_id={access_id}", "level=error&source_id"):
        assert all(item["source"] == access_name for item in narrowed[label]), (
            f"the {label} filter returned a line of another source"
        )


def test_paging_with_the_opaque_cursor_returns_each_row_once(admin: Any) -> None:
    """A cursor walk visits every row once, in ``ts DESC, id DESC`` order."""
    host = _seeded_hosts(admin)[SEEDED_HOSTS[0]]
    phrase_records = CORPUS.matching(SEARCH_PHRASE)

    whole, whole_pages = _search(admin, host_id=host["id"], q=SEARCH_PHRASE)
    assert whole_pages >= 1
    page_limit = 2
    assert len(whole) >= 3 * page_limit, (
        f"only {len(whole)} lines matched {SEARCH_PHRASE!r}, too few to force three "
        f"pages of {page_limit}; the fixture holds {len(phrase_records)} per generation"
    )

    paged: list[dict[str, Any]] = []
    pages = 0
    cursor: str | None = None
    while True:
        params: dict[str, Any] = {
            "host_id": host["id"],
            "q": SEARCH_PHRASE,
            "limit": page_limit,
        }
        if cursor is not None:
            params["cursor"] = cursor
        page = admin.get("/logs", params=params)
        pages += 1
        paged.extend(page["items"])
        cursor = page.get("next_cursor")
        if cursor is None:
            break
        assert pages < PAGE_CAP, f"the cursor walk exceeded {PAGE_CAP} pages"

    assert pages >= 3, (
        f"a limit of {page_limit} over {len(whole)} rows took {pages} pages, too few to "
        "prove the cursor is followed"
    )
    ids = [int(item["id"]) for item in paged]
    assert len(ids) == len(set(ids)) == len(whole), (
        f"the walk returned {len(ids)} rows carrying {len(set(ids))} distinct ids; the "
        f"single-page answer holds {len(whole)}"
    )
    for earlier, later in itertools.pairwise(paged):
        assert (parse_iso(str(earlier["ts"])), int(earlier["id"])) > (
            parse_iso(str(later["ts"])),
            int(later["id"]),
        ), f"rows {earlier['id']} and {later['id']} are not in strictly descending ts, id order"
    assert [(item["id"], item["ts"]) for item in paged] == [
        (item["id"], item["ts"]) for item in whole
    ], "the paged walk and the single page hold different rows or a different order"
    print(
        f"MEASURE paging: {pages} pages of {page_limit} over {len(paged)} rows, "
        f"{len(set(ids))} distinct ids, identical to the single-page answer "
        f"({whole_pages} page(s))"
    )


def test_live_tail_delivers_new_lines_within_two_seconds(admin: Any, scripted_host: Any) -> None:
    """A new line reaches its open tail inside the two seconds the row allows.

    Two paths are measured. The first is the one the row names: a simulated host's agent
    follows ``app.log`` and ships what it reads, so a line's own stamp to its arrival on
    the tail socket is the whole pipeline — ``loggen`` writes a line every two seconds,
    the agent polls its sources every 500 ms and ships at least a second apart, and the
    backend batches the fan-out at 500 ms. The stamp has one-second resolution, so the
    delay measured from it carries up to one second of that. The second measurement drops
    the resolution: a line this module ingests itself carries a microsecond stamp, so its
    ingest-to-frame delay is the control plane's own hop and is held to the budget exactly.
    """
    host = _seeded_hosts(admin)[SEEDED_HOSTS[0]]
    app = _sources_by_stem(admin, host["id"]).get("app")
    assert app is not None, f"{host['name']} configures no source following app.log"
    app_name = str(app["name"])

    written_to_frame: list[float] = []
    socket = _open_tail(admin, host["id"], int(app["id"]))
    try:
        deadline = time.monotonic() + LIVE_LINE_DEADLINE_SECONDS
        while len(written_to_frame) < LIVE_LINE_SAMPLE and time.monotonic() < deadline:
            try:
                frame = socket.recv(timeout=max(deadline - time.monotonic(), 0.1))
            except WsTimeout:
                break
            except WsClosed as closed:
                raise AssertionError(
                    f"the tail closed with {closed.code} ({closed.reason!r}) while waiting "
                    "for a follow-on line"
                ) from closed
            arrived = utc_now()
            for line in frame.get("lines", []):
                assert line["host_id"] == host["id"], f"another host's line: {line!r}"
                assert line["source"] == app_name, (
                    f"the app tail delivered a line of source {line['source']!r}"
                )
                message = str(line["message"])
                shape = _LINE_SHAPE.match(message)
                assert shape is not None, (
                    f"a delivered line does not carry the corpus line shape: {message!r}"
                )
                assert shape["source"] in CORPUS.sources, (
                    f"a delivered line names source {shape['source']!r}, which the corpus "
                    "does not hold"
                )
                evt = int(shape["evt"])
                assert evt >= LIVE_EVT_FLOOR, (
                    f"the live tail delivered evt={evt}, which is corpus content the "
                    "fixture seeded before this socket opened"
                )
                written_to_frame.append((arrived - parse_iso(str(line["ts"]))).total_seconds())
    finally:
        socket.close()

    assert written_to_frame, (
        f"{host['name']}'s app tail delivered no follow-on line within "
        f"{LIVE_LINE_DEADLINE_SECONDS:.0f}s"
    )
    bound = TAIL_LATENCY_BOUND_SECONDS + STAMP_GRANULARITY_SECONDS
    mean, p95 = print_measurement(
        f"{host['name']} app log line write->tail frame",
        written_to_frame,
        bound=f"p95 <= {bound:.1f}s ({TAIL_LATENCY_BOUND_SECONDS:.1f}s + one-second stamp)",
    )
    assert p95 <= bound, (
        f"a follow-on line reached the tail {p95:.2f}s after its own stamp (mean "
        f"{mean:.2f}s), past the {TAIL_LATENCY_BOUND_SECONDS:.1f}s the row allows plus "
        f"{STAMP_GRANULARITY_SECONDS:.0f}s of stamp resolution"
    )

    # The control plane's own hop, measured from a stamp this module writes.
    agent = scripted_host("e2e-tail-latency")
    source = _create_source(admin, agent.host_id, "e2e-app", "e2e-app.log")
    source_id = int(source["id"])
    delays: list[float] = []
    socket = _open_tail(admin, agent.host_id, source_id)
    try:
        for index in range(LIVE_LINE_SAMPLE):
            sent_at = utc_now()
            marker = f"e2e-tail-{secrets.token_hex(3)}-{index}"
            agent.batch_logs(source_id, [f"{marker} arrived"], level="info", sent_at=sent_at)
            frames = socket.recv_until(
                lambda frame, expected=marker: any(
                    expected in str(line["message"]) for line in frame.get("lines", [])
                ),
                timeout=FRAME_DEADLINE_SECONDS,
            )
            received_at = utc_now()
            assert frames, "the tail answered no frame for the ingested line"
            delays.append((received_at - sent_at).total_seconds())
    finally:
        socket.close()

    ingest_mean, ingest_p95 = print_measurement(
        "log tail ingest->frame delay",
        delays,
        bound=f"p95 <= {TAIL_LATENCY_BOUND_SECONDS:.1f}s",
    )
    assert ingest_p95 <= TAIL_LATENCY_BOUND_SECONDS, (
        f"an ingested line reached the tail after a p95 of {ingest_p95:.2f}s (mean "
        f"{ingest_mean:.2f}s), past the {TAIL_LATENCY_BOUND_SECONDS:.1f}s the row allows"
    )


def test_a_rotation_cycle_loses_and_duplicates_no_line(admin: Any) -> None:
    """A forced logrotate cycle loses and duplicates nothing: live, and in the store."""
    host = _seeded_hosts(admin)[SEEDED_HOSTS[0]]
    app = _sources_by_stem(admin, host["id"]).get("app")
    assert app is not None, f"{host['name']} configures no source following app.log"
    app_name = str(app["name"])

    sequences: list[int] = []
    arrivals: list[float] = []
    written_to_frame: list[float] = []
    redelivered: list[int] = []
    socket = _open_tail(admin, host["id"], int(app["id"]))
    started = time.monotonic()
    try:
        while True:
            elapsed = time.monotonic() - started
            if elapsed >= ROTATION_WINDOW_SECONDS:
                break
            try:
                frame = socket.recv(timeout=min(ROTATION_WINDOW_SECONDS - elapsed, 5.0))
            except WsTimeout:
                continue
            except WsClosed as closed:
                raise AssertionError(
                    f"the tail closed with {closed.code} ({closed.reason!r}) during the "
                    f"{ROTATION_WINDOW_SECONDS:.0f}s rotation window"
                ) from closed
            received = time.monotonic()
            arrived = utc_now()
            for line in frame.get("lines", []):
                assert line["host_id"] == host["id"], f"another host's line: {line!r}"
                assert line["source"] == app_name, (
                    f"the app tail delivered a line of source {line['source']!r}"
                )
                evt = _evt_id(str(line["message"]))
                if evt is None or evt < LIVE_EVT_FLOOR:
                    # Corpus content, which the fixture seeded before this socket opened:
                    # shipping it again means a rotated file was read a second time.
                    redelivered.append(evt or 0)
                    continue
                sequences.append(evt)
                arrivals.append(received - started)
                written_to_frame.append((arrived - parse_iso(str(line["ts"]))).total_seconds())
    finally:
        socket.close()

    elapsed = time.monotonic() - started
    print(
        f"MEASURE rotation window: held the tail {elapsed:.1f}s, longer than the "
        f"{ROTATION_CYCLE_SECONDS:.0f}s rename-and-create cycle the fixture forces"
    )
    assert elapsed >= ROTATION_CYCLE_SECONDS, (
        f"the tail was held open only {elapsed:.0f}s, shorter than the "
        f"{ROTATION_CYCLE_SECONDS:.0f}s logrotate cycle, so no rotation was witnessed"
    )
    assert not redelivered, (
        f"the live tail delivered {len(redelivered)} corpus lines (evt "
        f"{sorted(redelivered)[:10]}) that the fixture seeded before this socket opened: "
        "a rotated file was read a second time"
    )
    assert len(sequences) >= MIN_FOLLOW_ON_LINES, (
        f"the tail delivered only {len(sequences)} follow-on lines in {elapsed:.0f}s; the "
        f"fixture writes one every {FOLLOW_ON_INTERVAL_SECONDS:.0f}s across its two "
        f"sources, so one source yields about one every "
        f"{SOURCE_LINE_CADENCE_SECONDS:.0f}s"
    )
    assert len(sequences) == len(set(sequences)), (
        f"the tail delivered {len(sequences)} follow-on lines carrying "
        f"{len(set(sequences))} distinct evt numbers: a line was duplicated across the "
        "rotation"
    )
    ordered = sorted(sequences)
    steps = [later - earlier for earlier, later in itertools.pairwise(ordered)]
    assert set(steps) == {2}, (
        f"the evt numbers are not the consecutive run loggen writes "
        f"(steps {sorted(set(steps))}): a line was lost across the rotation"
    )
    gap_mean, gap_p95 = summarise(
        [later - earlier for earlier, later in itertools.pairwise(arrivals)]
    )
    print(
        f"MEASURE tail across rotation: {len(ordered)} follow-on lines, evt "
        f"{ordered[0]}..{ordered[-1]}, arrival gap mean={gap_mean:.2f}s "
        f"p95={gap_p95:.2f}s"
    )
    stall_bound = 2.0 * SOURCE_LINE_CADENCE_SECONDS
    assert gap_p95 <= stall_bound, (
        f"the p95 gap between delivered lines is {gap_p95:.2f}s; the app log grows every "
        f"{SOURCE_LINE_CADENCE_SECONDS:.0f}s, so twice that means the tail stalled"
    )
    delay_mean, delay_p95 = print_measurement(
        f"{host['name']} app line write->tail frame across the rotation",
        written_to_frame,
        bound=f"p95 <= {stall_bound:.1f}s",
    )
    assert delay_p95 <= stall_bound, (
        f"across the rotation a line reached the tail {delay_p95:.2f}s after its own "
        f"stamp (mean {delay_mean:.2f}s), past the {stall_bound:.1f}s a rotation may add"
    )

    _assert_every_generation_is_complete(admin, host)


def test_no_match_query_returns_an_empty_result_not_an_error(admin: Any) -> None:
    """A search that matches nothing is an empty page, never a server error."""
    host = _seeded_hosts(admin)[SEEDED_HOSTS[0]]
    exchange = admin.call(
        "GET",
        "/logs",
        params={"host_id": host["id"], "q": NO_MATCH_PHRASE, "limit": 100},
    )
    assert exchange.status == 200, (
        f"a query with no matches answered {exchange.status} "
        f"({exchange.error_code or 'no code'}): {exchange.body!r}"
    )
    page = exchange.body
    assert isinstance(page, dict), f"the answer is not a page: {page!r}"
    assert page["items"] == [], f"a query with no matches returned {page['items']!r}"
    assert page.get("next_cursor") is None, (
        f"an empty page carries next_cursor {page.get('next_cursor')!r}"
    )
    print(
        f"MEASURE no-match search {NO_MATCH_PHRASE!r}: status {exchange.status}, "
        f"{len(page['items'])} items, next_cursor {page.get('next_cursor')!r}"
    )


def test_removing_a_log_source_stops_the_tail_stream(admin: Any, scripted_host: Any) -> None:
    """Disabling a source ends its open tail; enabling it again restores the flow."""
    agent = scripted_host("e2e-tail-removed")
    source = _create_source(admin, agent.host_id, "e2e-removable", "e2e-removable.log")
    source_id = int(source["id"])
    marker = f"e2e-removable-{secrets.token_hex(3)}"

    socket = _open_tail(admin, agent.host_id, source_id)
    try:
        agent.batch_logs(source_id, [f"{marker} before removal"], level="info")
        socket.recv_until(
            lambda frame: any(marker in str(line["message"]) for line in frame.get("lines", [])),
            timeout=FRAME_DEADLINE_SECONDS,
        )
        admin.patch(
            f"/hosts/{agent.host_id}/log-sources/{source_id}",
            payload={"enabled": False},
        )
        try:
            frames = socket.recv_until(
                lambda frame: frame.get("type") == "end",
                timeout=SOURCE_REMOVED_DEADLINE_SECONDS,
            )
        except WsClosed as closed:
            raise AssertionError(
                f"the tail closed with {closed.code} ({closed.reason!r}) before the end "
                "frame that names the removal"
            ) from closed
        except WsTimeout as stalled:
            raise AssertionError(
                f"the tail never reported its source removed within "
                f"{SOURCE_REMOVED_DEADLINE_SECONDS:.0f}s"
            ) from stalled
        end = frames[-1]
        assert end["reason"] == "source removed", (
            f"the end frame carries reason {end['reason']!r}, not 'source removed'"
        )
        print(
            f"MEASURE {agent.name} tail ended after the source was disabled: frame "
            f"{end!r}, close code {socket.close_code!r}"
        )
    finally:
        socket.close()

    # The disable is reversible, and nothing may be left disabled behind this module:
    # enable the source again and prove lines reach a fresh tail.
    admin.patch(f"/hosts/{agent.host_id}/log-sources/{source_id}", payload={"enabled": True})
    listed = {int(row["id"]): row for row in admin.get(f"/hosts/{agent.host_id}/log-sources")}
    assert listed[source_id]["enabled"] is True, (
        f"the re-enabled source is reported as {listed[source_id]!r}"
    )
    after = f"e2e-removable-{secrets.token_hex(3)}"
    socket = _open_tail(admin, agent.host_id, source_id)
    try:
        agent.batch_logs(source_id, [f"{after} after re-enable"], level="info")
        socket.recv_until(
            lambda frame: any(after in str(line["message"]) for line in frame.get("lines", [])),
            timeout=FRAME_DEADLINE_SECONDS,
        )
        print(f"MEASURE {agent.name} source re-enabled: {after!r} reached a fresh tail")
    finally:
        socket.close()


def test_log_retention_is_the_documented_default() -> None:
    """Retention is a day-partition drop the suite cannot wait out, so it is documented."""
    default_days = _dotenv_value(REPO_ROOT / ".env.example", "FLEETVIEW_LOG_RETENTION_DAYS")
    assert default_days.isdigit(), (
        f".env.example spells FLEETVIEW_LOG_RETENTION_DAYS as {default_days!r}"
    )
    operations = (REPO_ROOT / "docs" / "operations.md").read_text(encoding="utf-8")
    rows = [line for line in operations.splitlines() if line.startswith("| `log_entries`")]
    assert rows, "docs/operations.md states no retention window for log_entries"
    row = rows[0]
    assert "FLEETVIEW_LOG_RETENTION_DAYS" in row, (
        f"the log_entries retention row names no setting: {row!r}"
    )
    assert f"{default_days} days" in row, (
        f"the log_entries retention row does not state the {default_days} days "
        f".env.example ships: {row!r}"
    )
    assert "partition" in row.lower(), (
        f"the log_entries retention row does not name the day-partition mechanism: {row!r}"
    )
    print(
        f"MEASURE log retention: {default_days} days by default, documented in "
        "docs/operations.md as a whole-day partition drop"
    )
