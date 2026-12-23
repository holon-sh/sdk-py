from __future__ import annotations

import copy
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any, TypedDict, cast

from mcp.server.auth.middleware.auth_context import get_access_token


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
    """The app a request comes from. A lifecycle hook's job calls as its app."""

    app: str
    session: str


@dataclass(frozen=True)
class RequestContext:
    principal: Principal | None
    caller: Caller | None


def get_context() -> RequestContext:
    """Who the current MCP request comes from: the person and the calling app."""
    admitted = get_access_token()
    extra = (admitted.claims or {}) if admitted else {}
    caller: Caller | None = None
    match extra.get("caller"):
        case {"app": str(app), "session": str(session)}:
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


@dataclass
class _Request:
    """The MCP request being served. Tasks it spawns share it, and see when it ends."""

    token: str
    authenticated: bool = False
    expires_at: float | None = None
    ended: bool = False


_request: ContextVar[_Request | None] = ContextVar("holon_request", default=None)
_serving_on_platform: int = 0
