"""Deployment-target, deploy, rollback and progress-stream contracts.

The four shapes plan 0.7.3 fixes for deployment automation live here:
``GET``/``POST /api/v1/hosts/{id}/deployment-targets`` carry
:class:`DeploymentTargetRead` and :class:`DeploymentTargetCreate`;
``POST /api/v1/deployments`` takes :class:`DeploymentCreate` and answers
:class:`DeploymentAccepted`; ``POST /api/v1/deployments/{id}/rollback`` takes
:class:`RollbackRequest` and answers :class:`RollbackResponse`;
``GET /api/v1/deployments`` returns :class:`DeploymentRead` rows; and
``WS /api/v1/deployments/{id}/stream`` pushes :class:`DeploymentStreamFrame`
frames. The filter fields of the history endpoint (``host_id``, ``status``,
``from``, ``to``) are query parameters, so this module declares no filter model.

Three rules shape every model below.

*A deploy request names a configured object, never a command.* The repository
path, the git remote, the branch, the unit or compose service and the compose
file are administrator configuration: they are stored on the target row, pushed
to the agent in a ``config.sync`` frame, and re-validated by the agent against
its own copy before it runs anything (plan 0.4.2, 0.4.3). A deploy request
carries a target id and at most one revision, and what reaches ``git`` is a
40-character sha the agent resolved from the remote. Git authority — a deploy
key, a credential embedded in a remote URL — belongs to the host's own git
configuration, so no field here can carry one and none is ever transported.

*Idempotency is per request id* (plan 0.4.2, 0.7.1): ``app.services.deployments``
records the id in ``job_runs`` (``job='deployment'``, ``run_key=<request_id>``),
so repeating a request returns the deployment already created instead of
restarting the service a second time. No request id is stored on the
``deployments`` row.

*The checkout path's shape is checked here, its existence on the host.* A
target's ``repo_path`` must be absolute, normalised and free of ``..`` segments
and NUL bytes, and that shape is all this module can enforce: the control plane
cannot see a managed host's filesystem and performs no operation on a host
(plan 0.4.3). The validation rule's existence half (plan 0.7.2) is the agent's —
its deploy runner (``agent/internal/channel/deploy.go``, plan 0.7.1) stats the
configured checkout before any ``git`` invocation and refuses before git runs.

*Every member is stored text.* A target's ``repo_path``, ``compose_file``,
``remote``, ``branch`` and ``service_name`` are written verbatim into
``deployment_targets`` and pushed to the agent in a ``config.sync`` frame
(plan 0.4.2, 0.7.2), so each is held to the characters PostgreSQL can store
(:func:`_validated_target_text`): a NUL byte or unpaired surrogate the driver
refuses, and the C0 controls and DEL, which the database would store and the
dashboard would render back, are refused at the boundary as a ``422`` naming the
member that carried them. That rule runs before any other check on every member,
so a NUL byte in any of the five answers ``422`` naming the member rather than
the allowlist's own ``400``; the allowlist's shape check for the two path members
(absolute, normalised, no ``..`` segment) then runs on text that has already
passed and stays the one definition of that shape.

The rule is stricter than the single-line stored-text rule the rest of the API
applies (``app.schemas.common.validated_text``), which lets TAB and ESC through
because a shipped log line carries a tab or an ANSI escape verbatim
(``app.schemas.hosts``). A target member is none of those things — it is a
checkout path, a git remote, a branch, a unit or compose service name stored as
configuration, pushed to the agent and echoed back on the dashboard — so every C0
control is refused here, TAB and ESC included.

The allowlist validators are imported inside the validators that call them
rather than at module top: ``app/security/allowlist.py`` imports ``AppError``
from ``app/schemas/common.py``, so a top-level import would put
``app.security`` in this package's import graph. Keeping the import
function-local leaves the schema package importable on its own.
"""

from __future__ import annotations

import re
from typing import Final, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from app.schemas.common import ULID, UtcDatetime

__all__ = [
    "MAX_OUTPUT_EXCERPT_LENGTH",
    "DeploymentAccepted",
    "DeploymentCreate",
    "DeploymentKind",
    "DeploymentRead",
    "DeploymentStatus",
    "DeploymentStreamFrame",
    "DeploymentTargetCreate",
    "DeploymentTargetRead",
    "DeploymentTargetResponse",
    "RollbackRequest",
    "RollbackResponse",
    "ServiceKind",
]

# The two restart paths an administrator can configure for a target (plan 0.4.3):
# `systemctl restart <unit>` for `systemd`, and
# `docker compose -f <compose_file> up -d --no-deps <service>` for `compose`. Both
# run through an argv array with no shell, which is what makes these the whole
# vocabulary rather than a value a request could extend.
ServiceKind = Literal["systemd", "compose"]

# A rollback is a new `deployments` row that names the reversed commits; the row
# it reverses keeps its own record and is never rewritten (plan 0.7.2, 0.4.8).
DeploymentKind = Literal["deploy", "rollback"]

# A run starts `running` when the agent accepts the work, and resolves to
# `succeeded` or `failed`. A failed restart marks the deployment `failed` and
# leaves the previous commit as the rollback target (plan 0.4.8).
DeploymentStatus = Literal["running", "succeeded", "failed"]

# The run's full output is not stored: it can be megabytes of build log, and the
# deployments table is read on every history page. What is kept is a bounded
# excerpt, and this is its ceiling — the value `app.services.deployments`
# truncates to when the run finishes and the one `DeploymentRead` enforces.
MAX_OUTPUT_EXCERPT_LENGTH: Final[int] = 8192

# The largest id ``deployment_targets.id`` can hold: the column is a signed 64-bit
# ``BIGINT`` identity, so an id at or below zero names no row an identity column assigned
# and a larger number cannot be bound for the lookup without a driver error. A body id
# outside the range is a caller's mistake, so it is refused at the contract as ``422``
# rather than reaching the query and answering ``500 internal_error``.
_MAX_TARGET_ID: Final[int] = 2**63 - 1

# A resolved commit sha, in the spelling git writes it and the deployments
# table's `from_sha_hex`/`to_sha_hex` CHECK constraints require: 40 lower-case
# hex characters.
_SHA_HEX_RE: Final[re.Pattern[str]] = re.compile(r"^[0-9a-f]{40}$")

# The idempotency key of a deploy or a rollback (plan 0.4.2, 0.7.1) is a ULID or
# a UUID v4 and nothing else: a free-form key would let two retries of one
# submit claim two identities and restart the service twice. The ULID pattern is
# the one `app.schemas.common.ULID` constrains `host_id` with; the UUID pattern
# pins the version-4 nibble and the RFC 4122 variant so a v1 or v7 value that
# carries a timestamp cannot stand in for a request id.
_ULID_RE: Final[re.Pattern[str]] = re.compile(r"^[0-9A-HJKMNP-TV-Z]{26}$")
_UUID4_RE: Final[re.Pattern[str]] = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-4[0-9a-fA-F]{3}-[89abAB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}$"
)

_SHA_RULE: Final[str] = "commit sha must be 40 lower-case hex characters"
_REQUEST_ID_RULE: Final[str] = "request_id must be a 26-character ULID or a UUID v4"
_COMPOSE_FILE_REQUIRED_RULE: Final[str] = (
    "compose_file is required when service_kind is 'compose': the restart argv is "
    "`docker compose -f <compose_file> up -d --no-deps <service>`"
)
_COMPOSE_FILE_REFUSED_RULE: Final[str] = "compose_file applies only when service_kind is 'compose'"

# Stored-text rule messages. Every member of a target is written verbatim into a
# ``deployment_targets`` text column and pushed to the agent in a ``config.sync``
# frame, so each is held to the characters such a column can carry
# (:func:`_validated_target_text`): a NUL byte or unpaired surrogate the driver
# refuses answered the generic 422 that names no member, and the C0 controls and
# DEL were stored and rendered back to the dashboard. Fixed text, like every rule
# in this module: none interpolates the refused value, which reaches both the
# response body and the log.
_REPO_PATH_TEXT_RULE: Final[str] = (
    "repo_path must not contain control characters or unpaired surrogates"
)
_COMPOSE_FILE_TEXT_RULE: Final[str] = (
    "compose_file must not contain control characters or unpaired surrogates"
)
_REMOTE_TEXT_RULE: Final[str] = "remote must not contain control characters or unpaired surrogates"
_BRANCH_TEXT_RULE: Final[str] = "branch must not contain control characters or unpaired surrogates"
_SERVICE_NAME_TEXT_RULE: Final[str] = (
    "service_name must not contain control characters or unpaired surrogates"
)

# The characters no member of a target may carry: every C0 control (``\x00``-``\x1f``,
# TAB and ESC included), DEL (``\x7f``) and the surrogate code points, which are not
# Unicode scalar values at all so no UTF-8 encoding can carry them. The shared
# single-line rule ``app.schemas.common.validated_text`` lets TAB and ESC through for
# the log lines that carry them; a target member is configuration rather than log
# text, so the whole C0 range is refused here. A NUL the driver refuses or a control
# the dashboard would render back is thus a ``422`` naming the member instead.
_FORBIDDEN_TARGET_TEXT_RE: Final[re.Pattern[str]] = re.compile(r"[\x00-\x1f\x7f\ud800-\udfff]")


def _validated_target_text(value: str, rule: str) -> str:
    """Return ``value`` when it carries no control character or lone surrogate, else raise.

    ``rule`` is the caller's own rule text — a module constant that names the member
    and never interpolates the rejected value, which can itself carry a secret-shaped
    string and reaches both the response body and the log. Raising :class:`ValueError`
    from a pydantic field validator is what turns the refusal into this API's ``422
    validation_error`` envelope naming that member in ``details["fields"]``.
    """
    if _FORBIDDEN_TARGET_TEXT_RE.search(value):
        raise ValueError(rule)
    return value


def _validate_commit_sha(value: str | None) -> str | None:
    """Return a 40-hex commit sha or ``None``, and raise on anything else.

    A sha in a response is read from the ``deployments`` row, whose CHECK
    constraints hold the same rule; enforcing it here too means a malformed
    value fails at the contract instead of reaching a browser as text. ``None``
    is legitimate: ``from_sha`` is unknown until the agent has read the
    checkout's current commit, and ``to_sha`` is unknown while a run is still
    ``running``.
    """
    if value is None:
        return None
    if not _SHA_HEX_RE.fullmatch(value):
        raise ValueError(_SHA_RULE)
    return value


def _validate_idempotency_key(value: str) -> str:
    """Return the canonical idempotency key, or raise.

    A ULID is returned verbatim, in its canonical upper-case Crockford spelling;
    a UUID is lower-cased, so the same key written in either case resolves to
    one ``job_runs.run_key`` and cannot be used to claim a second deployment.
    """
    if _ULID_RE.fullmatch(value):
        return value
    if _UUID4_RE.fullmatch(value):
        return value.lower()
    raise ValueError(_REQUEST_ID_RULE)


class DeploymentTargetCreate(BaseModel):
    """Body of ``POST /api/v1/hosts/{id}/deployment-targets``.

    Every field is administrator configuration that the backend stores on the
    ``deployment_targets`` row and pushes to the agent in a ``config.sync``
    frame (plan 0.4.2, 0.4.3): the agent re-validates each value against its own
    configuration before it runs anything, and no deploy request ever supplies
    these values again. What is checked here is the shape — an absolute,
    normalised checkout path, a remote and branch that name something, a
    non-empty unit or compose service, and a compose file only where the compose
    restart path is the one configured — so a malformed value is refused when
    the target is saved. Whether the checkout exists is not checkable from here:
    the agent's deploy runner stats the configured path before any git work
    (plan 0.7.2, 0.7.1, 0.4.3).

    Each member is also stored verbatim in a ``deployment_targets`` text column
    and pushed in a ``config.sync`` frame, so every one of them — ``repo_path``,
    ``compose_file``, ``remote``, ``branch`` and ``service_name`` — is held to
    the stored-text rule (:func:`_validated_target_text`) before any other check:
    a NUL byte, any C0 control (TAB and ESC included), a DEL or an unpaired
    surrogate answers ``422`` naming the member instead of reaching the row. The
    allowlist's shape check for the two path members runs after it, on text that
    has already passed.
    """

    model_config = ConfigDict(extra="forbid")

    repo_path: str
    # A git remote name ("origin", or a name the host's git config defines) and
    # the branch the target tracks. Neither is a credential: whatever the remote
    # authenticates with is the host's own configuration.
    remote: str = Field(default="origin", min_length=1, max_length=255)
    branch: str = Field(default="main", min_length=1, max_length=255)
    service_kind: ServiceKind = "systemd"
    # The systemd unit or the compose service the restart names. For a compose
    # target it reaches argv as one word after `up -d --no-deps`, and for a
    # systemd target it is validated as a unit name below; either way it is
    # passed through `exec.Command` and never through a shell.
    service_name: str = Field(min_length=1, max_length=255)
    compose_file: str | None = None

    @field_validator("repo_path")
    @classmethod
    def _validate_repo_path(cls, value: str) -> str:
        """Refuse a relative, traversal-shaped or unstorable checkout path.

        Declared before every other field so an unstorable or relative path is
        rejected before anything else is looked at: this is the value the agent
        passes to ``git -C``, and ``validate_repo_path`` is the one definition of
        its shape — absolute, normalised, no ``..`` segment, no NUL byte. The
        existence half of the rule is enforced on the host by the agent's deploy
        runner (``agent/internal/channel/deploy.go``) before any git invocation
        (plan 0.7.2, 0.7.1), not here: the control plane cannot see a managed
        host's filesystem and performs no operation on a host (plan 0.4.3).

        The stored-text rule (:func:`_validated_target_text`) runs first, so a
        NUL byte, any C0 control, a DEL or an unpaired surrogate PostgreSQL would
        refuse, store or render back answers ``422`` naming ``repo_path``.
        ``validate_repo_path`` then judges the shape of text that has already
        passed, which keeps the allowlist the one definition of an absolute,
        normalised path.
        """
        from app.security.allowlist import validate_repo_path

        return validate_repo_path(_validated_target_text(value, _REPO_PATH_TEXT_RULE))

    @field_validator("compose_file")
    @classmethod
    def _validate_compose_file(cls, value: str | None) -> str | None:
        """Hold the compose file to the stored-text rule first, then the checkout's path shape."""
        if value is None:
            return None
        from app.security.allowlist import validate_repo_path

        return validate_repo_path(_validated_target_text(value, _COMPOSE_FILE_TEXT_RULE))

    @field_validator("remote")
    @classmethod
    def _check_remote_text(cls, value: str) -> str:
        """Refuse a remote name carrying a control character or an unpaired surrogate."""
        return _validated_target_text(value, _REMOTE_TEXT_RULE)

    @field_validator("branch")
    @classmethod
    def _check_branch_text(cls, value: str) -> str:
        """Refuse a branch name carrying a control character or an unpaired surrogate."""
        return _validated_target_text(value, _BRANCH_TEXT_RULE)

    @field_validator("service_name")
    @classmethod
    def _check_service_name_text(cls, value: str) -> str:
        """Hold a service name to the stored-text rule, whichever restart path it names.

        A compose service name is one argv word the host's ``docker compose``
        receives and a systemd unit name is one ``systemctl restart`` argument,
        and either is stored verbatim in ``deployment_targets`` and pushed to the
        agent in a ``config.sync`` frame, so both carry the stored-text rule
        (:func:`_validated_target_text`) like every other member: a NUL byte, any
        C0 control (TAB and ESC included), a DEL or an unpaired surrogate answers
        ``422`` naming ``service_name``.

        A systemd target is still held to ``validate_unit_name`` in
        :meth:`_check_service_path`, whose closed alphabet refuses what the
        stored-text rule lets through — a space, a semicolon, a slash, a pipe or
        a non-ASCII character.
        """
        return _validated_target_text(value, _SERVICE_NAME_TEXT_RULE)

    @model_validator(mode="after")
    def _check_service_path(self) -> Self:
        """Match the restart path to the fields it needs.

        A compose target without a compose file could never build its restart
        argv, so it is refused at save time rather than failing on the host. A
        systemd target that carries a compose file is refused too, rather than
        silently ignoring it: a value the operator typed and the target then
        dropped is a typo they would only discover from a deploy that restarted
        the wrong thing.
        """
        from app.security.allowlist import validate_unit_name

        if self.service_kind == "compose":
            if self.compose_file is None:
                raise ValueError(_COMPOSE_FILE_REQUIRED_RULE)
            return self
        if self.compose_file is not None:
            raise ValueError(_COMPOSE_FILE_REFUSED_RULE)
        # `systemctl restart <unit>` takes this value as its one argument, so it
        # is held to the unit-name alphabet the allowlist defines.
        validate_unit_name(self.service_name)
        return self


class DeploymentTargetRead(BaseModel):
    """One deployment target of a host, as ``GET /api/v1/hosts/{id}/deployment-targets`` answers.

    The host itself is the path parameter of that endpoint, so the row carries
    no ``host_id``. ``compose_file`` is present only on a ``compose`` target.

    ``rejection_reason`` is the agent's refusal text when the host's last
    ``config.sync`` push refused this target — its ``repo_path`` or
    ``compose_file`` lies outside the deployable paths the host's local
    ``agent.yaml`` grants — and ``None`` when the agent refused nothing. The agent
    anchors pushed deployment paths exactly as it anchors log paths, so a target
    can be stored here and still be one the host will not deploy (plan 0.4.3).
    """

    model_config = ConfigDict(extra="forbid", from_attributes=True)

    id: int
    repo_path: str
    remote: str
    branch: str
    service_kind: ServiceKind
    service_name: str
    compose_file: str | None = None
    rejection_reason: str | None = None


class DeploymentTargetResponse(BaseModel):
    """Response of ``POST /api/v1/hosts/{id}/deployment-targets``: the target under ``target``.

    Plan 0.7.3 publishes the create as ``{target}`` — the wrapper the API's other
    single-object write responses use — so the stored target is nested under that
    key instead of returned flat. The wrapper adds no field: ``target`` is the same
    :class:`DeploymentTargetRead` the list route returns, so the created row reads
    back exactly as the next ``GET`` reports it.
    """

    model_config = ConfigDict(extra="forbid")

    target: DeploymentTargetRead


class DeploymentCreate(BaseModel):
    """Body of ``POST /api/v1/deployments``.

    ``target_id`` names a configured ``deployment_targets`` row, whose id is a
    signed 64-bit ``BIGINT`` identity: it is bounded to ``1`` through
    ``2**63 - 1`` so a value the column cannot hold is refused at the contract
    as ``422 validation_error`` instead of reaching the driver. An in-range id
    that names no target is the route's ``404 not_found``.

    ``ref`` is the revision to land on: a 40-character commit sha, or the
    branch-shaped name the agent resolves against its remote before passing a
    resolved sha to ``git`` (plan 0.4.3). ``None`` means the target's configured
    branch head, which is what the dashboard's one-click deploy sends.

    ``request_id`` is the idempotency key (plan 0.4.2, 0.7.1): repeating the same
    request returns the deployment the first call created instead of restarting
    the service a second time.
    """

    model_config = ConfigDict(extra="forbid")

    host_id: ULID
    target_id: int = Field(ge=1, le=_MAX_TARGET_ID)
    ref: str | None = None
    request_id: str = Field(min_length=1, max_length=64)

    @field_validator("ref")
    @classmethod
    def _validate_ref(cls, value: str | None) -> str | None:
        """Hold a revision to the allowlist's one definition of a legal ref.

        ``validate_revision`` refuses anything that is neither a 40-hex sha nor a
        branch name git would read as a ref — whitespace, ``;``, ``$``, a
        backtick, a leading ``-``, a ``..`` segment — and raises ``AppError``
        carrying the ``validation_error`` code and a message that does not echo
        the rejected value, which is the error contract of this API. Branch
        resolution happens on the host; nothing here reaches ``git`` as text.
        """
        if value is None:
            return None
        from app.security.allowlist import validate_revision

        return validate_revision(value)

    @field_validator("request_id")
    @classmethod
    def _validate_request_id(cls, value: str) -> str:
        """Require a ULID or a UUID v4, the idempotency key's only two shapes."""
        return _validate_idempotency_key(value)


class DeploymentRead(BaseModel):
    """One deployment record, as ``GET /api/v1/deployments`` answers.

    ``from_sha`` is the commit the checkout stood at before the run and
    ``to_sha`` the one it landed on; both are 40-hex or ``None``, the latter
    while the agent has not yet resolved them. A rollback is its own row with
    ``kind='rollback'`` that names the reversed commits — its ``from_sha`` is
    the reversed deployment's ``to_sha`` — and it never rewrites the deployment
    it reverses, so the record of what ran where stays append-only (plan 0.7.2,
    0.4.8), and a failed run leaves the previous commit as the rollback target.

    ``requested_by`` is the requesting user's id, or ``None`` when that user has
    since been deleted: ``deployments.requested_by`` is ``ON DELETE SET NULL``,
    because the record outlives the account that asked for it.

    ``output_excerpt`` is a bounded excerpt of the streamed output — the run's
    output is not stored whole. Its ceiling is
    :data:`MAX_OUTPUT_EXCERPT_LENGTH` characters; the full stream exists only on
    ``WS /api/v1/deployments/{id}/stream`` while the run is in progress.
    """

    model_config = ConfigDict(extra="forbid", from_attributes=True)

    id: int
    host_id: ULID
    target_id: int
    requested_by: int | None
    kind: DeploymentKind
    from_sha: str | None = None
    to_sha: str | None = None
    status: DeploymentStatus
    started_at: UtcDatetime
    finished_at: UtcDatetime | None = None
    output_excerpt: str | None = Field(default=None, max_length=MAX_OUTPUT_EXCERPT_LENGTH)

    @field_validator("from_sha", "to_sha")
    @classmethod
    def _validate_optional_sha(cls, value: str | None) -> str | None:
        """Refuse a sha that is neither 40 lower-case hex nor absent."""
        return _validate_commit_sha(value)


class DeploymentAccepted(BaseModel):
    """Response of ``POST /api/v1/deployments``.

    The deployment row exists and is ``running`` when this is sent: the work has
    been handed to the host's control channel, and its progress arrives on
    ``WS /api/v1/deployments/{id}/stream`` (plan 0.7.3). The rollback endpoint
    answers :class:`RollbackResponse`, which carries the same ``deployment_id``
    without the status.
    """

    model_config = ConfigDict(extra="forbid")

    deployment_id: int
    status: DeploymentStatus


class RollbackRequest(BaseModel):
    """Body of ``POST /api/v1/deployments/{id}/rollback``.

    Rollback is idempotent per request id exactly as a deploy is (plan 0.4.2),
    while the plan's endpoint table shows the call with no body at all
    (plan 0.7.3). Both hold because the key is optional here: when a client
    sends one, a retry with the same id cannot roll the same deployment back
    twice; when the body is omitted or empty, the handler supplies the key
    itself — the published API derives ``rollback:<deployment_id>``, which gives
    a bodyless call the same protection and collapses two clicks on one
    deployment into a single rollback. A key that is present is held to the
    deploy's ULID-or-UUID-v4 rule, so a free-form string cannot invent a second
    identity for a retry.
    """

    model_config = ConfigDict(extra="forbid")

    request_id: str | None = Field(default=None, min_length=1, max_length=64)

    @field_validator("request_id")
    @classmethod
    def _validate_request_id(cls, value: str | None) -> str | None:
        """Absent means the handler derives the key; present means it is valid."""
        if value is None:
            return None
        return _validate_idempotency_key(value)


class RollbackResponse(BaseModel):
    """Response of ``POST /api/v1/deployments/{id}/rollback``.

    The id of the new ``rollback`` row: the deployment it reverses is untouched,
    and the row it names is read back from ``GET /api/v1/deployments``.
    """

    model_config = ConfigDict(extra="forbid")

    deployment_id: int


class DeploymentStreamFrame(BaseModel):
    """One server-to-browser frame on ``WS /api/v1/deployments/{id}/stream``.

    Two shapes share the envelope, told apart by ``type``:

    ``output``
        One line of the agent's streamed stdout or stderr in ``line``, with
        ``stream`` naming which of the two it came from. The line is the host's
        own text and is shown to the operator as-is; it is redacted of any
        credential a build printed before it reaches a log, because the socket
        is the operator's view and a log is a wider audience.
    ``status``
        A lifecycle transition: ``running`` while the agent works, then
        ``succeeded`` or ``failed``, with ``to_sha`` the commit the checkout
        landed on once the agent has resolved one. The socket closes ``1000``
        when the deployment finishes.

    ``type``, ``line`` and ``status`` are the plan's frame shape (plan 0.7.3);
    ``stream`` and ``to_sha`` are the two members the dashboard's
    ``DeploymentStreamFrame`` type gives those frames, declared here so both
    ends of the socket share one contract.
    """

    model_config = ConfigDict(extra="forbid")

    type: Literal["output", "status"]
    line: str | None = None
    status: DeploymentStatus | None = None
    stream: Literal["stdout", "stderr"] | None = None
    to_sha: str | None = None

    @field_validator("to_sha")
    @classmethod
    def _validate_to_sha(cls, value: str | None) -> str | None:
        """A status frame's commit is a resolved 40-hex sha or absent."""
        return _validate_commit_sha(value)
