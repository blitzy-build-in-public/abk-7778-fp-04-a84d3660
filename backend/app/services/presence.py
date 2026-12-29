"""Host presence from the agent control channel, recorded as uptime intervals (plan 0.4.6).

**Where the events come from.** :mod:`app.agent_hub.registry` owns the map from a
``host_id`` to its live control socket and publishes one seam out of it,
:class:`app.agent_hub.registry.PresenceListener`: ``on_connected(host_id)`` when a socket
is registered and ``on_disconnected(host_id, reason)`` when it is removed. That module
may not import ``app.services`` — the registry would close an import cycle with
``app.services.actions`` — so it declares the protocol and leaves the implementation to
this module, installed on the registry by ``app.main`` at startup and detached at
shutdown.

**The two transitions.** A control-channel connect marks the host ``up`` through
:func:`app.services.uptime.mark_up`, which is the second half of plan 0.3.2's step 2:
"The backend registers ``host_id → socket`` in the channel registry and marks the host
``up``". A control-channel disconnect opens a ``down`` interval through
:func:`app.services.uptime.mark_down` with the ``agent_disconnected`` reason
:mod:`app.services.uptime` documents (plan 0.4.6) — but only when the host's last report
is already at least :data:`DOWN_AFTER_INTERVALS` report intervals old: three intervals,
90 s at the default 30 s report interval. The registry's own reason token is logged
beside the host id and never stored, so the interval's cause stays inside the
vocabulary the uptime service publishes. A host in an admin-owned status — ``disabled``,
an administrator's decision, or ``auth_failed``, the mark the verifier leaves when five
failed agent authentications revoke the token (plan 0.4.2) — is left exactly as the
administrator or the verifier set it, and neither transition moves it: the
:data:`app.services.ingest.ADMIN_OWNED_STATUSES` set keeps both off the report path,
:mod:`app.workers.liveness`'s candidate query excludes them and
:mod:`app.services.uptime`'s reconciler repairs nothing against them, so the listener
neither lifts either status to ``up`` nor opens a ``down`` interval that would erase the
status an operator acts on and re-admit the refused agent credential. Only an
administrator action reverses either status.

**The synthetic ``host_down`` alert follows the interval.** Every ``down`` interval a
host carries is an outage the SLA report counts, and the incident of that outage is the
synthetic ``host_down`` alert instance plan 0.4.6 defines — the liveness sweep opens one
beside the interval it writes, and this listener does the same for the interval it opens
on an ``agent_disconnected`` disconnect, through
:func:`app.services.alerting.host_down`, with the instance ``started_at`` at the instant
the interval opened. The sweep cannot repair that omission afterwards: its candidate
query reads only ``up`` and ``degraded`` hosts, so a host this listener marked ``down``
is never classified again. In the other direction, a connect that marks the host ``up``
resolves the open instance through :func:`app.services.alerting.host_up`, one indexed
lookup that writes nothing when the host has no open host_down instance, so the alert
never stays firing over a host the same transaction just marked ``up``.

**The disconnect decision is taken on a locked row.** ``on_disconnected`` closes
availability only for a host already past the silence threshold, and that judgment is
made on the host row read under ``SELECT ... FOR UPDATE``. Ingest writes
``hosts.last_report_at`` under the same row lock, so a report arriving while the
disconnect transition is deciding either commits first — and the silence check sees its
fresh receipt time and leaves the host alone — or waits for the transition and lifts the
host back to ``up`` through :func:`app.services.uptime.mark_up` once the ``down``
interval is written. A plain read would let a report commit between the read and
:func:`app.services.uptime.mark_down`, marking a host down and opening a ``host_down``
alert just after it reported. The liveness sweep's down transition takes the same lock
for the same reason (:mod:`app.workers.liveness`).

**Lock order.** :func:`app.services.alerting.host_up` locks the alert instance it
resolves, and ingest takes its locks in the order *open alert instances, then host row*.
The connect transition therefore resolves the alert before :func:`uptime.mark_up` writes
the host row: both statements are in one transaction and commit together, and the
transaction takes the two rows in ingest's order, so a connect cannot deadlock against a
report arriving for the same host.

**Why a disconnect alone does not mark a host down.** Ingest is a second, independent
HTTPS channel (plan 0.3.2): an agent whose control socket dropped keeps reporting
metrics, so the host is still up and only its operator actions are unavailable. Marking
it down on the disconnect would open a ``down`` interval for an outage that did not
happen, overstate downtime in the SLA report, and disagree with the liveness sweep,
which owns silence: that sweep marks a host ``degraded`` past 1.5 report intervals and
``down`` at three (plan 0.4.6). A disconnect therefore closes availability only for a
host whose reports have already stopped past that threshold; anything fresher is left to
the sweep. A host that has never reported has no availability to close and is left alone
for the same reason.

**No failure escapes.** The registry runs a notification as a background task and logs
whatever escapes it without a host id, so every failure here is caught, logged as a
WARNING naming the host id with the message passed through :func:`app.settings.redact`,
and swallowed: a listener bug must never break an agent's channel.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Final

from app.agent_hub.registry import PresenceListener
from app.db import session as db_session
from app.db.models import Host
from app.services import alerting, uptime
from app.services.ingest import ADMIN_OWNED_STATUSES
from app.settings import redact

__all__ = [
    "AGENT_DISCONNECTED_REASON",
    "DOWN_AFTER_INTERVALS",
    "UptimePresenceListener",
]

logger = logging.getLogger(__name__)

#: How many report intervals of silence make a host down (plan 0.4.6): three, which is
#: 90 s at the default 30 s interval. The liveness sweep and this listener share the
#: number so a disconnect cannot call a host down before silence does.
DOWN_AFTER_INTERVALS: Final[int] = 3

#: The stored cause of a ``down`` interval opened by a control-channel disconnect. The
#: registry's own reason token describes the socket, not the host's availability, and is
#: only logged; this token is the one :func:`app.services.uptime.mark_down` documents
#: for the agent channel (plan 0.4.6).
AGENT_DISCONNECTED_REASON: Final[str] = "agent_disconnected"


def _utc_now() -> datetime:
    """Return the current instant in UTC; the listener's default clock."""
    return datetime.now(tz=UTC)


def _as_utc(moment: datetime) -> datetime:
    """Return ``moment`` as an aware UTC instant, reading a naive value as UTC.

    The rule :mod:`app.services.uptime` applies to every timestamp it stores and
    compares: a naive value — from a row or a fake in a unit test that forgot its zone —
    is UTC, never the server's local time.
    """
    if moment.tzinfo is None or moment.utcoffset() is None:
        return moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC)


class UptimePresenceListener(PresenceListener):
    """Turn agent control-channel presence into availability intervals (plan 0.4.6).

    One instance is installed on the process-wide registry by ``app.main`` for the life
    of the process. Nothing is cached here: every event opens its own
    ``app.db.session.session_scope()`` transaction and loads the host row, because the
    host may have been edited or deleted since the previous event and a socket can
    outlive the row it belongs to.

    Every transition is stamped with :meth:`_now`, the injected clock or the real UTC
    wall clock, and every log record carries the ``host_id`` as a structured field
    (plan 0.14.1). No exception propagates to the registry; each is logged as a WARNING
    naming the host id and swallowed.
    """

    def __init__(self, *, clock: Callable[[], datetime] | None = None) -> None:
        """Hold the clock every transition is stamped with.

        ``clock`` is injectable so a test drives silence without waiting for it; the
        default reads the real UTC wall clock.
        """
        self._clock: Callable[[], datetime] = _utc_now if clock is None else clock

    async def on_connected(self, host_id: str) -> None:
        """Mark the host up when its control channel connects (plan 0.3.2 step 2).

        An unknown host id is a no-op logged at INFO: a socket can outlive a deleted host
        row, and there is nothing to mark up for a host that does not exist. A host in an
        admin-owned status — ``disabled`` or ``auth_failed`` — is left exactly as the
        administrator or the verifier set it: no ``up`` interval opens, no status is
        written and nothing is published, because only an administrator action reverses
        either status. ``mark_up`` is idempotent, so a reconnect while the host is already
        up writes no second interval; an interval opened by this connect is logged at
        INFO. The open synthetic ``host_down`` alert, if any, is resolved in the same
        transaction — before ``mark_up``, so the alert instance row lock is taken before
        the host row lock, the order ingest takes.
        """
        try:
            now = self._now()
            async with db_session.session_scope() as session:
                host = await session.get(Host, host_id)
                if host is None:
                    logger.info(
                        "control channel connected for an unknown host; nothing to mark up",
                        extra={"host_id": host_id},
                    )
                    return
                # A host in an admin-owned status — disabled by an administrator, or
                # marked auth_failed when the verifier revoked its token — is left as it
                # was set: ``ADMIN_OWNED_STATUSES`` in app.services.ingest protects both
                # statuses on the report path, the liveness sweep's candidate query
                # excludes them and uptime repairs nothing against them, so the presence
                # listener must neither lift either to ``up`` nor open a ``down`` interval
                # that would erase the signal and re-admit the refused agent credential.
                if host.status in ADMIN_OWNED_STATUSES:
                    logger.info(
                        "control channel connected for an admin-owned host; "
                        "leaving its status to the administrator",
                        extra={"host_id": host_id, "status": host.status},
                    )
                    return
                # Resolved before ``mark_up`` writes the host row: the alert instance row
                # lock is taken first, the order ingest takes for the same two rows.
                await alerting.host_up(session, host, now=now)
                opened = await uptime.mark_up(session, host, now=now)
            if opened is not None:
                logger.info("host marked up by its control channel", extra={"host_id": host_id})
        except Exception as error:
            self._warn("up", host_id, error)

    async def on_disconnected(self, host_id: str, reason: str) -> None:
        """Mark the host down only when its reports are already silent past the threshold.

        A disconnect while reports are still current leaves the host alone and is logged
        at INFO: ingest is a separate channel that may keep delivering, and the liveness
        sweep owns the down transition for silence (plan 0.4.6). The host row is re-read
        under a ``FOR UPDATE`` lock before the silence threshold is judged, so a report
        committing concurrently cannot leave a stale ``last_report_at`` behind a down
        transition (module docstring, "The disconnect decision is taken on a locked row").
        A host in an admin-owned status — ``disabled`` or ``auth_failed`` — is left alone
        whatever its last report age: no ``down`` interval opens, no status is written and
        nothing is published,
        because replacing the status would erase the signal an operator acts on and
        re-admit the agent credential the verifier refuses. A host that never reported
        gets no down interval — there is no availability to close. When the host is
        already silent at or past :data:`DOWN_AFTER_INTERVALS` report intervals,
        :func:`app.services.uptime.mark_down` opens the ``down`` interval with the
        documented ``agent_disconnected`` cause, and the same transaction opens the
        synthetic ``host_down`` alert for that outage through
        :func:`app.services.alerting.host_down`, backdated to this instant so the incident
        begins where the interval does. The liveness sweep cannot supply that instance
        afterwards: its candidate query reads only ``up`` and ``degraded`` hosts, so a
        host marked down here is never classified again. An unknown host id is a no-op
        logged at INFO.
        """
        try:
            now = self._now()
            async with db_session.session_scope() as session:
                # Locked re-read, mirroring the liveness sweep's down transition: an
                # accepted report updates hosts.last_report_at under this same row lock,
                # so it either commits first — and the silence check below sees its fresh
                # receipt time — or waits for this transition and lifts the host back up
                # after the down interval opens. ``populate_existing`` makes the read go
                # to the database even if the session's identity map already holds the
                # row, so the decision is never taken on a cached snapshot.
                host = await session.get(
                    Host, host_id, with_for_update=True, populate_existing=True
                )
                if host is None:
                    logger.info(
                        "control channel disconnected for an unknown host; nothing to mark down",
                        extra={"host_id": host_id, "reason": reason},
                    )
                    return
                # The same admin-owned rule as on_connected: a disabled or auth_failed
                # host's status belongs to the administrator or the verifier, so a
                # disconnect must not open a ``down`` interval that would erase it and
                # re-admit a refused agent credential.
                if host.status in ADMIN_OWNED_STATUSES:
                    logger.info(
                        "control channel disconnected for an admin-owned host; "
                        "leaving its status to the administrator",
                        extra={"host_id": host_id, "reason": reason, "status": host.status},
                    )
                    return
                if not self._silent_past_threshold(host, now):
                    logger.info(
                        "control channel disconnected while reports are still current; "
                        "the liveness sweep owns the down transition",
                        extra={"host_id": host_id, "reason": reason},
                    )
                    return
                opened = await uptime.mark_down(session, host, AGENT_DISCONNECTED_REASON, now=now)
                if opened is not None:
                    # The interval opened at this instant, so the incident starts here too.
                    await alerting.host_down(session, host, opened_at=now, now=now)
            if opened is not None:
                logger.info(
                    "host marked down by its control channel after silence",
                    extra={"host_id": host_id, "reason": reason},
                )
        except Exception as error:
            self._warn("down", host_id, error, reason)

    def _now(self) -> datetime:
        """Return the current instant in UTC from the injected clock."""
        return _as_utc(self._clock())

    @staticmethod
    def _silent_past_threshold(host: Host, now: datetime) -> bool:
        """Whether ``host``'s last report is at or past the down threshold at ``now``.

        ``last_report_at`` is the backend receipt time of the last accepted report, so
        the comparison is against the backend's own clock and never the host's. A host
        that has never reported has no availability interval to close and answers
        ``False``.
        """
        if host.last_report_at is None:
            return False
        threshold = timedelta(seconds=host.report_interval_seconds * DOWN_AFTER_INTERVALS)
        return now - _as_utc(host.last_report_at) >= threshold

    def _warn(self, transition: str, host_id: str, error: Exception, reason: str = "") -> None:
        """Log a listener failure as a WARNING naming the host id and swallow it.

        The registry would log an escaping exception without the host id, and a failing
        listener must never break an agent's channel, so both the report and the
        containment happen here. The error text goes through
        :func:`app.settings.redact` before it reaches the log (plan 0.14.1).
        """
        extra: dict[str, str] = {"host_id": host_id}
        if reason:
            extra["reason"] = reason
        logger.warning(
            "presence listener could not mark host %s %s: %s: %s",
            host_id,
            transition,
            type(error).__name__,
            redact(str(error)),
            extra=extra,
        )
