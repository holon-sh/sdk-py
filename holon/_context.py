from __future__ import annotations

import copy
import hashlib
import logging
import re
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any, Literal, NoReturn, TypeAlias, cast

import anyio
from mcp.server.auth.middleware.auth_context import get_access_token
from mcp.server.mcpserver.exceptions import ToolError
from pydantic import BaseModel, Field
from typing_extensions import TypedDict

_logger = logging.getLogger(__name__)

_SESSION_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
_APP_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,47}[a-z0-9])?")
_RESERVED_APPS = frozenset(
    {
        "api",
        "default",
        "auth",
        "connections",
        "mcp",
        "v2",
        "registry",
        ".well-known",
        "me",
        "upload-grants",
        "values",
        "config",
        "sessions",
        "platform",
        "egress",
        "identity",
        "mcpb",
        "v0.1",
        "llms.txt",
    }
)
_RESERVED_SESSIONS = frozenset({"dev", "admin", "console"})


def _valid_caller(app: str, session: str) -> bool:
    return (
        bool(_APP_LABEL.fullmatch(app))
        and app not in _RESERVED_APPS
        and bool(_SESSION_LABEL.fullmatch(session))
        and session not in _RESERVED_SESSIONS
    )


class AddressClaims(TypedDict, total=False):
    """The ``address`` of :class:`IdentityClaims`."""

    formatted: str
    street_address: str
    locality: str
    region: str
    postal_code: str
    country: str


class IdentityClaims(TypedDict, total=False):
    """The `standard claims <https://openid.net/specs/openid-connect-core-1_0.html#StandardClaims>`_ of
    OpenID Connect. Which of them are there depends on the identity provider and the granted scopes.
    """

    name: str
    given_name: str
    family_name: str
    middle_name: str
    nickname: str
    preferred_username: str
    profile: str
    picture: str
    website: str
    email: str
    email_verified: bool
    gender: str
    birthdate: str
    zoneinfo: str
    locale: str
    phone_number: str
    phone_number_verified: bool
    address: AddressClaims
    updated_at: float


@dataclass(frozen=True)
class Principal:
    """The person a request acts for, as Holon admitted them.

    Attributes:
        issuer: The identity provider that vouches for the person.
        subject: The person's id at ``issuer``. Another issuer may give the same id to someone else,
            so compare both.
        client_id: The OAuth client the person signed in through.
        scopes: The OAuth scopes the request was granted.
        claims: What the identity provider says of the person, such as ``claims.get("name")``.
        actor: The ``act`` claim of RFC 8693: who acts for the person, such as an app that called
            with ``act_as``.
    """

    issuer: str
    subject: str
    client_id: str
    scopes: list[str]
    claims: IdentityClaims
    actor: dict[str, Any] | None = None


@dataclass(frozen=True)
class Caller:
    """The app that made a request, within its session.

    Attributes:
        app: The app's name on its installation.
        session: The session it runs in: ``"production"``, or the name of a development session.
    """

    app: str
    session: str

    @property
    def identifier(self) -> str:
        """A name for the two in lowercase letters, digits and underscores, at most 63 of them, such as for a database."""
        if not _valid_caller(self.app, self.session):
            raise ValueError(f"Invalid caller: {self.session!r}/{self.app!r}")
        slug = self.app.replace("-", "_")
        if self.session == "production":
            return f"app_{slug}"
        digest = hashlib.sha256(f"{self.session}/{self.app}".encode()).hexdigest()[:8]
        sess = self.session.replace("-", "_")
        return f"dev_{slug[:24]}_{sess[:16]}_{digest}"


class EgressDestination(BaseModel):
    """An outbound TCP destination that a bound app may reach.

    Attributes:
        host: The host.
        ports: Its ports.
    """

    host: str
    ports: list[int]


class Binding(BaseModel):
    """What the ``bind`` tool of a binding provider returns.

    Attributes:
        env: The environment variables that the bound app gets.
        egress: The destinations that it may reach.
    """

    env: dict[str, str] = Field(default_factory=dict)
    egress: list[EgressDestination] = Field(default_factory=list)


@dataclass(frozen=True)
class RequestContext:
    """Who is calling, from :func:`context`.

    Attributes:
        principal: The person the request acts for, or ``None`` when nobody is signed in.
        caller: The app that made the request, or ``None`` when no app did. It is also ``None`` when
            an app whose ``server.json`` says ``reach: person`` acts for the person, with ``act_as``,
            on an app that it does not require. Then ``principal.actor`` names it.
    """

    principal: Principal | None
    caller: Caller | None

    @property
    def owner(self) -> str:
        """A stable key for data that belongs to the caller.

        It is ``user:<issuer>:<subject>`` for a person, or else the calling app's ``identifier``.
        Raises ``ToolError("Sign in first.")`` when the caller is neither.
        """
        if self.principal is not None:
            return f"user:{self.principal.issuer}:{self.principal.subject}"
        if self.caller is not None:
            return self.caller.identifier
        raise ToolError("Sign in first.")


def context() -> RequestContext:
    """Return who is calling: the person, and the app that made the request.

    It works inside a function, a task's or event's callback, a resource or a prompt, and in
    whatever these call. Outside a request both are ``None``. ``get_context`` is another name for it.
    """
    admitted = get_access_token()
    extra = (admitted.claims or {}) if admitted else {}
    caller: Caller | None = None
    match extra.get("caller"):
        case {"app": str(app), "session": str(session)} if _valid_caller(app, session):
            caller = Caller(app, session)
    iss = extra.get("iss")
    if admitted is None or not admitted.subject or not isinstance(iss, str) or not iss:
        return RequestContext(principal=None, caller=caller)
    raw_claims = extra.get("claims")
    raw_actor = extra.get("act")
    claims: IdentityClaims = (
        cast(IdentityClaims, copy.deepcopy(raw_claims))
        if isinstance(raw_claims, dict)
        else {}
    )
    actor: dict[str, Any] | None = (
        copy.deepcopy(raw_actor) if isinstance(raw_actor, dict) else None
    )
    return RequestContext(
        Principal(
            issuer=iss,
            subject=admitted.subject,
            client_id=admitted.client_id,
            scopes=list(admitted.scopes),
            claims=claims,
            actor=actor,
        ),
        caller,
    )


get_context = context


@dataclass
class _Request:
    """The MCP request being served. Tasks it spawns share it, and see when it ends."""

    token: str
    authenticated: bool = False
    expires_at: float | None = None
    ended: bool = False
    _calls: dict[anyio.CancelScope, bool] = field(default_factory=dict)

    @contextmanager
    def carrying(self, *, stream: bool) -> Iterator[None]:
        """End what runs inside when the request's caller hangs up. A ``stream`` ends with the request."""
        with anyio.CancelScope() as scope:
            self._calls[scope] = stream
            try:
                yield
            finally:
                del self._calls[scope]
        if scope.cancelled_caught:
            raise RuntimeError(
                "The request that this call was made for is over, so the call was ended. "
                "Work that outlives its request must call with act_as(...) or as_app()."
            )

    def end(self, *, hung_up: bool) -> None:
        self.ended = True
        for scope, stream in list(self._calls.items()):
            if hung_up or stream:
                scope.cancel()


_request: ContextVar[_Request | None] = ContextVar("holon_request", default=None)
_serving_on_platform: int = 0


_Effect: TypeAlias = Literal["read", "write", "destructive"]
_RANK: dict[_Effect, int] = {"read": 0, "write": 1, "destructive": 2}


def _refuse(refusal: str, error: type[Exception] = RuntimeError) -> NoReturn:
    _logger.error(refusal)
    raise error(refusal)


def _live(call: _Running | None) -> _Running | None:
    while call and call.ended:
        call = call.within
    return call


def _check_call(effect: _Effect, called: str) -> None:
    caller = _live(_running.get())
    if caller and _RANK[effect] > _RANK[caller.effect]:
        declared = "read" if caller.effect == "read" else "destructive=False"
        does = "is not read-only" if effect == "write" else "may be destructive"
        _refuse(
            f"{caller.name} is declared {declared} and called {called}, which {does}"
        )


@dataclass
class _Running:
    name: str
    effect: _Effect
    after: Callable[[], None] | None = None
    function: Callable[..., Any] | None = None
    ended: bool = False

    def __enter__(self) -> None:
        self.within = _live(_running.get())
        _running.set(self)

    def __exit__(self, *_: object) -> None:
        self.ended = True
        self.within = _live(self.within)
        if self.after is not None:
            self.after()


_running: ContextVar[_Running | None] = ContextVar("holon_running", default=None)
