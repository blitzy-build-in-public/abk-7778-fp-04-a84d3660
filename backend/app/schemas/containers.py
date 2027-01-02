"""Docker inventory, lifecycle-action and image-pull contracts for one host.

These are the four container endpoints of plan 0.7.3:

``GET /api/v1/hosts/{id}/containers?all=true``
    answers a list of :class:`ContainerRead`, built by the service from the
    inventory the host's agent listed over the control channel.
``POST /api/v1/hosts/{id}/containers/{cid}/actions``
    takes a :class:`ContainerActionRequest` and answers a
    :class:`ContainerActionResponse`, which carries the audited action's id.
``POST /api/v1/hosts/{id}/images/pull``
    takes an :class:`ImagePullRequest` and answers a stream of
    :class:`ImagePullFrame`.
``WS /api/v1/hosts/{id}/containers/{cid}/logs``
    sends :class:`ContainerLogFrame` frames.

A host whose daemon cannot be reached is never an empty container list: the
service raises ``AppError`` with code ``runtime_unavailable`` or ``agent_offline``
(plan 0.3.3), which is why this module declares no "unavailable" body — the
error goes out through the uniform envelope in :mod:`app.schemas.common`.

Nothing here executes anything. What these models accept are validated values,
not text (plan 0.4.3): a lifecycle action is one of three fixed verbs and an
image reference is checked against the grammar plan 0.4.3 fixes before it can
become a frame. That check is the pull service's (``app.services.actions``), which
records a refused reference ``denied``; :class:`ImagePullRequest` carries the
reference rather than pre-empting the gate, because a model-level refusal happens
inside request validation, where no audit row can be written. No model carries a
registry credential or an auth header, because the platform never manages
registry credentials (plan 0.4.8, feature 3).
"""

from __future__ import annotations

from typing import Annotated, Any, Final, Literal

from pydantic import BaseModel, ConfigDict, Field

__all__ = [
    "ContainerActionRequest",
    "ContainerActionResponse",
    "ContainerLogFrame",
    "ContainerPort",
    "ContainerRead",
    "ImagePullFrame",
    "ImagePullRequest",
]


class ContainerPort(BaseModel):
    """One port a container exposes or publishes.

    The four keys are the container-port contract the dashboard types as
    ``ContainerPort`` in ``frontend/src/api/types.ts`` and ``docs/api.md`` states,
    and the agent marshals under the same names (``docker.Port`` in
    ``agent/internal/docker/client.go``, ``collector.ContainerPort`` in
    ``agent/internal/collector/snapshot.go``), so one port object has one spelling
    from the host's daemon to the browser.

    The keys are closed while the values are not judged. A port object under any
    other spelling — a Go field name, say — is refused rather than dropped,
    because an ignored key would leave the dashboard's port list silently empty,
    which is the disagreement this declared shape exists to surface.
    """

    model_config = ConfigDict(extra="forbid")

    # The port inside the container, as the daemon reported it.
    private_port: int
    # The port published on the host. The agent sends 0 for a port that is
    # exposed but not published (its Go field is a uint16), and None stands for
    # a binding the daemon did not report; both read as "not published".
    public_port: int | None = None
    # The protocol the daemon reported: tcp, udp or sctp. A plain ``str`` for the
    # same reason ``ContainerRead.state`` is: the daemon's set can grow, and an
    # unknown protocol must render as text instead of failing the whole read.
    type: str
    # The host address the port is published on: an IPv4 or IPv6 literal, an
    # empty string, or None when the port is not published or the daemon named
    # no address.
    ip: str | None = None


class ContainerRead(BaseModel):
    """One container on a host, running or stopped.

    Built either from the agent's inventory entry (``ContainerInfo`` in
    :mod:`app.schemas.agent`) or from an object ``app.services.actions`` builds
    after a lifecycle action, which is why it reads attributes as well as
    mappings.
    """

    model_config = ConfigDict(extra="forbid", from_attributes=True)

    # The daemon's own id, read back from the host, so it is a plain string: the
    # allowlist's ``validate_container_id`` guards an id an operator *sends* —
    # the router applies it to the ``{cid}`` path parameter before any frame
    # reaches the agent — and the agent confirms the id exists on that host
    # (plan 0.4.3). Checking a response id here would only turn a daemon's
    # answer into a 500.
    id: str
    name: str
    image: str
    # Docker's state set grows with the daemon — ``created``, ``running``,
    # ``paused``, ``restarting``, ``removing``, ``exited`` and ``dead`` in the
    # Engine API versions the plan pins — so this stays a ``str`` rather than a
    # ``Literal``: a state a newer daemon introduces must still render as text
    # instead of failing the read.
    state: str
    # The daemon's human-readable status string: ``Up 3 hours``,
    # ``Exited (0) 5 minutes ago``. ``ContainerInfo.status`` in
    # ``app.schemas.agent`` is optional because a report may omit it, so the
    # service coalesces (``status or state``) before building this model: a
    # container the dashboard lists always carries a status to render.
    status: str
    # The ports the container exposes or publishes, each in the one shape
    # :class:`ContainerPort` declares. They are not the daemon's objects forwarded
    # as they came: the agent's client maps the daemon's bindings into its own
    # ``docker.Port`` and marshals them under these keys, which is the shape
    # ``docs/api.md`` publishes and the dashboard reads.
    ports: list[ContainerPort] = []
    labels: dict[str, str] = {}


class ContainerActionRequest(BaseModel):
    """Body of ``POST /api/v1/hosts/{id}/containers/{cid}/actions``.

    Exactly the three verbs plan 0.7.3 names. Creating, exec-ing into, pausing
    and removing a container are out of scope (plan 0.9.2), and the agent's
    Docker client compiles in no path to them either (plan 0.4.3), so a request
    naming one is refused here as a validation error and never becomes a frame
    on the host's channel.
    """

    model_config = ConfigDict(extra="forbid")

    action: Literal["start", "stop", "restart"]


class ContainerActionResponse(BaseModel):
    """Answer to a lifecycle action: the container as it now stands, plus its audit row.

    ``audit_id`` is the id of the ``host_actions`` row ``app/services/actions.py``
    writes for the action, which is how an operator's change to a host becomes
    traceable (plan 0.4.3).
    """

    model_config = ConfigDict(extra="forbid")

    container: ContainerRead
    audit_id: int


# The published shape of an image reference (plan 0.4.3), attached to the request
# model as a JSON-schema annotation and never as a ``Field`` constraint: pydantic
# enforces a declared constraint *before* the handler runs, so a reference outside
# the grammar would be refused inside request validation, where no audit row can be
# written, and ``app.services.actions.pull_image`` — the one gate before the pull's
# first frame, which records the refusal ``denied`` in ``host_actions`` — would never
# see it (docs/api.md, plan 0.10.2). ``tests/unit/test_schemas_containers.py`` holds
# this annotation equal to the allowlist's pattern and bound, so the OpenAPI document
# stays truthful while the allowlist alone validates.
_IMAGE_REFERENCE_SCHEMA: Final[dict[str, Any]] = {
    "pattern": r"^[a-z0-9][a-z0-9._/-]*(:[A-Za-z0-9._-]+)?(@sha256:[a-f0-9]{64})?$",
    "minLength": 1,
    "maxLength": 255,
}
_ImageReference = Annotated[str, Field(json_schema_extra=_IMAGE_REFERENCE_SCHEMA)]


class ImagePullRequest(BaseModel):
    """Body of ``POST /api/v1/hosts/{id}/images/pull``.

    The reference travels as the operator sent it. The grammar plan 0.4.3 fixes is
    applied by :func:`app.services.actions.pull_image`, the single gate before the
    pull's first frame: a reference the grammar refuses — whitespace, ``;``, ``$``, a
    backtick, a backslash, an empty or over-long string — never becomes a frame on the
    host's channel, is answered ``validation_error`` and is recorded ``denied`` in
    ``host_actions`` (plan 0.4.3, 0.4.8 feature 3). Judging it here would refuse the
    same references one layer earlier, inside request validation, where no audit row
    can be written and the refusal would leave the trail silent.

    What this model still decides is that the reference is a string and that the body
    carries no other member (the model is closed), so a request naming no reference at
    all is a ``422`` from request validation rather than a pull attempt.

    Which registry a reference may name is the *host's* configuration rather
    than this model's or the control plane's: ``docker.registry_allowlist``
    lives in the agent's ``agent.yaml`` (plan 0.4.2) and an administrator
    widens it per host, so the agent decides the registry and refuses one that
    is not on that list before it touches the daemon. Hard-coding ``docker.io``
    here — or at the API edge — would overrule a host configured for another
    registry.
    """

    model_config = ConfigDict(extra="forbid")

    # The pattern and the cap are the allowlist's own, restated as schema
    # annotations so the OpenAPI document tells a client the rule
    # ``app.security.allowlist.validate_image_reference`` enforces in the pull
    # service.
    reference: _ImageReference


class ContainerLogFrame(BaseModel):
    """One server-to-browser frame on ``WS /api/v1/hosts/{id}/containers/{cid}/logs``.

    A ``log`` frame carries one line of the container's output as the daemon
    emitted it, never interpreted. An ``end`` frame carries ``line=None`` and
    the ``reason`` the stream closed, and the socket closes with code ``1000``
    after it (plan 0.7.3).

    A ``log`` frame carrying ``dropped`` and no ``line`` is the coalesced notice
    plan 0.4.5 requires when the stream's bounded queue overflows: it says that
    many lines were discarded rather than queued, so a browser slower than the
    daemon cannot grow this process's memory per stream. The count is the delta
    since the previous notice, which the client renders as "N lines dropped".

    ``reason`` is additive to the frame shape plan 0.7.3 prints
    (``{type:"log", line}``), mirroring ``LogTailFrame`` in
    :mod:`app.schemas.logs`. It is what the dashboard's ``ContainerLogFrame``
    end variant declares and ``ContainerLogDrawer`` reads to word its close
    sentence, falling back to the generic sentence when a frame carries no
    reason.
    """

    model_config = ConfigDict(extra="forbid")

    type: Literal["log", "end"]
    line: str | None = None
    # The "N lines dropped" notice on a coalesced `log` frame; None when nothing
    # was dropped.
    dropped: int | None = Field(default=None, ge=0)
    # Why an `end` frame closed the stream, e.g. "container stopped"; None on
    # every `log` frame and on an `end` frame whose emitter named none.
    reason: str | None = None


class ImagePullFrame(BaseModel):
    """One frame of the progress stream ``POST .../images/pull`` answers with.

    Plan 0.7.3 defines the pull's response as a stream of progress frames, and
    this is the frame's declared shape, so the router can put a response model on
    the stream instead of leaving the wire format implied.

    ``progress`` carries the daemon's own progress string for the layer being
    pulled, with the daemon's layer ``id`` and phase ``status`` beside it;
    ``done`` carries the resolved ``digest`` (``sha256:…``); ``error`` carries
    the daemon's message and the action is audited as ``error``. There is
    exactly one ``done`` or ``error`` per stream.

    The ``error`` text comes from a host's daemon, so the service redacts it
    before it reaches a log — a daemon message can quote a registry URL that
    embeds a credential. It is safe to show the operator, who asked for the pull.
    """

    model_config = ConfigDict(extra="forbid")

    type: Literal["progress", "done", "error"]
    id: str | None = None
    status: str | None = None
    progress: str | None = None
    digest: str | None = None
    error: str | None = None
