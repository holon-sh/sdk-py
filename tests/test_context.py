from mcp.server.auth.middleware.auth_context import auth_context_var, get_access_token
from mcp.server.auth.middleware.bearer_auth import AuthenticatedUser
from mcp.server.auth.provider import AccessToken

from holon.context import Caller, Principal, RequestContext, get_context


def test_get_context_isolates_principal_fields_from_access_token():
    admitted = AccessToken(
        token="",
        client_id="web",
        scopes=["read"],
        subject="ann",
        claims={
            "iss": "https://id.example",
            "sub": "ann",
            "claims": {
                "email": "ann@example.com",
                "address": {"country": "US"},
            },
            "act": {"sub": "agent", "act": {"sub": "scheduler"}},
            "caller": {"app": "reporter", "session": "session"},
        },
    )
    token = auth_context_var.set(AuthenticatedUser(admitted))
    try:
        first = get_context()
        assert first.principal is not None
        first.principal.scopes.append("admin")
        first.principal.claims["email"] = "eve@example.com"
        first.principal.claims["address"]["country"] = "XX"
        assert first.principal.actor is not None
        first.principal.actor["sub"] = "eve"
        first.principal.actor["act"]["sub"] = "evil"

        second = get_context()
        stored = get_access_token()
    finally:
        auth_context_var.reset(token)

    expected = RequestContext(
        Principal(
            issuer="https://id.example",
            subject="ann",
            client_id="web",
            scopes=["read"],
            claims={"email": "ann@example.com", "address": {"country": "US"}},
            actor={"sub": "agent", "act": {"sub": "scheduler"}},
        ),
        Caller("reporter", "session"),
    )
    assert second == expected
    assert stored is admitted
    assert admitted.scopes == ["read"]
    assert admitted.claims == {
        "iss": "https://id.example",
        "sub": "ann",
        "claims": {"email": "ann@example.com", "address": {"country": "US"}},
        "act": {"sub": "agent", "act": {"sub": "scheduler"}},
        "caller": {"app": "reporter", "session": "session"},
    }


def test_get_context_defaults_missing_or_null_claims_and_actor():
    admitted = AccessToken(
        token="",
        client_id="web",
        scopes=[],
        subject="ann",
        claims={"iss": "https://id.example", "sub": "ann", "claims": None, "act": None},
    )
    token = auth_context_var.set(AuthenticatedUser(admitted))
    try:
        first = get_context()
        assert first.principal is not None
        first.principal.claims["email"] = "mutated@example.com"
        second = get_context()
    finally:
        auth_context_var.reset(token)

    assert second == RequestContext(
        Principal(
            issuer="https://id.example",
            subject="ann",
            client_id="web",
            scopes=[],
            claims={},
            actor=None,
        ),
        None,
    )
