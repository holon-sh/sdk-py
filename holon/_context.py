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
    formatted: str
    street_address: str
    locality: str
    region: str
    postal_code: str
    country: str


class IdentityClaims(TypedDict, total=False):
    """Standard OpenID Connect claims.

    https://openid.net/specs/openid-connect-core-1_0.html#StandardClaims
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
    """The user a request acts for."""

    issuer: str
    subject: str
    client_id: str
    scopes: list[str]
    claims: IdentityClaims
    actor: dict[str, Any] | None = None


@dataclass(frozen=True)
class Caller:
    """The app a request comes from or is bound for."""

    app: str
    session: str

    @property
    def identifier(self) -> str:
        """Deterministic lowercase identifier for this caller, at most 63 characters."""
        if not _valid_caller(self.app, self.session):
            raise ValueError(f"Invalid caller: {self.session!r}/{self.app!r}")
        slug = self.app.replace("-", "_")
        if self.session == "production":
            return f"app_{slug}"
        digest = hashlib.sha256(f"{self.session}/{self.app}".encode()).hexdigest()[:8]
        sess = self.session.replace("-", "_")
        return f"dev_{slug[:24]}_{sess[:16]}_{digest}"


class EgressDestination(BaseModel):
    """A host and port list that a bound app needs egress access to."""

    host: str
    ports: list[int]


class Binding(BaseModel):
    """Environment variables and egress rules returned by a service binding tool."""

    env: dict[str, str] = Field(default_factory=dict)
    egress: list[EgressDestination] = Field(default_factory=list)


@dataclass(frozen=True)
class RequestContext:
    principal: Principal | None
    caller: Caller | None

    @property
    def owner(self) -> str:
        """Stable key for data owned by the caller. Raises ``ToolError`` when signed out."""
        if self.principal is not None:
            return f"user:{self.principal.issuer}:{self.principal.subject}"
        if self.caller is not None:
            return self.caller.identifier
        raise ToolError("Sign in first.")


def context() -> RequestContext:
    """Who the current MCP request comes from: the person and the calling app."""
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
