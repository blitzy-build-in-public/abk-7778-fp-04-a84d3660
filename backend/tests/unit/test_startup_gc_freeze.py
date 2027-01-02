"""Unit tests for the startup garbage-collector freeze in ``app.main``.

A full (generation 2) collection walks every tracked object the process holds, and
almost all of those objects are created before the first request: the imported
modules, pydantic's schema caches, SQLAlchemy's registry, the settings, the pool. At
851 alert rows those long-lived objects were 173,102 of 175,559, and each full
collection cost 39-110 ms of event-loop time — a stall every concurrent request waits
behind. ``gc.freeze()`` moves them into CPython's permanent generation, which the
collector counts but never traverses. What is asserted here is the contract of that
step: it collects before freezing, it freezes exactly once per process, and it says so
in the log. The real ``gc.freeze`` is never called by these tests, because freezing a
pytest process would pin whatever that session had allocated.
"""

from __future__ import annotations

import logging

from _pytest.logging import LogCaptureFixture
from _pytest.monkeypatch import MonkeyPatch

from app import main as main_module


def _spy_on_gc(monkeypatch: MonkeyPatch, *, freeze_count: int = 7) -> list[str]:
    """Replace ``gc.collect``/``gc.freeze``/``gc.get_freeze_count`` with recorders."""
    calls: list[str] = []

    def collect() -> int:
        calls.append("collect")
        return 3

    def freeze() -> None:
        calls.append("freeze")

    monkeypatch.setattr(main_module.gc, "collect", collect)
    monkeypatch.setattr(main_module.gc, "freeze", freeze)
    monkeypatch.setattr(main_module.gc, "get_freeze_count", lambda: freeze_count)
    monkeypatch.setattr(main_module, "_gc_frozen", False)
    return calls


def test_the_startup_heap_is_collected_and_frozen_once(
    monkeypatch: MonkeyPatch, caplog: LogCaptureFixture
) -> None:
    calls = _spy_on_gc(monkeypatch)

    with caplog.at_level(logging.INFO, logger="app.main"):
        main_module._freeze_startup_heap()

    assert calls == ["collect", "freeze"], "garbage is collected before the freeze"

    _freeze_startup_heap_again = main_module._freeze_startup_heap
    _freeze_startup_heap_again()

    assert calls == ["collect", "freeze"], "a second call must not freeze a grown heap"
    records = [record for record in caplog.records if "Froze" in record.getMessage()]
    assert len(records) == 1
    assert "Froze 7 long-lived objects" in records[0].getMessage()
    assert "after 3 collected" in records[0].getMessage()


def test_the_frozen_flag_survives_a_second_call(monkeypatch: MonkeyPatch) -> None:
    _spy_on_gc(monkeypatch)

    main_module._freeze_startup_heap()
    assert main_module._gc_frozen is True

    main_module._freeze_startup_heap()
    assert main_module._gc_frozen is True
