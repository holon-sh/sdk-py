from __future__ import annotations

import pytest
from mcp.server.auth.middleware.auth_context import auth_context_var
from mcp.server.auth.middleware.bearer_auth import AuthenticatedUser
from mcp.server.auth.provider import AccessToken

from holon.app import (
    Caller,
    Principal,
    RequestContext,
    ToolError,
    get_context,
)


def test_caller_identifier() -> None:
    longest_app, longest_session = "b" * 49, "a" * 63
    for app, session, identifier in [
        ("digest", "production", "app_digest"),
        ("excalidraw-chat", "production", "app_excalidraw_chat"),
        (longest_app, "production", f"app_{longest_app}"),
        ("my-app", "pr-42", "dev_my_app_pr_42_83a9c06f"),
        ("b", "a", "dev_b_a_c14cddc0"),
        ("orders", "dev-1", "dev_orders_dev_1_91f6dfb5"),
        (longest_app, longest_session, f"dev_{'b' * 24}_{'a' * 16}_596c9750"),
    ]:
        assert Caller(app, session).identifier == identifier


def test_request_context_owner() -> None:
    user = Principal("https://id.example", "ada", "web", [], {})
    caller = Caller("shop", "production")
    assert RequestContext(user, caller).owner == "user:https://id.example:ada"
    assert RequestContext(user, None).owner == "user:https://id.example:ada"
    assert RequestContext(None, caller).owner == "app_shop"
    with pytest.raises(ToolError, match="Sign in first."):
        _ = RequestContext(None, None).owner


@pytest.mark.parametrize(
    ("app", "session"),
    [
        ("../bad", "production"),
        ("UPPER", "production"),
        ("-bad", "production"),
        ("bad-", "production"),
        ("a" * 50, "production"),
        ("app", "a" * 64),
        ("app\n", "production"),
        ("app", "production\n"),
        ("", "production"),
        ("app", ""),
        ("mcp", "production"),
        ("tasks", "dev"),
    ],
)
def test_caller_identifier_and_get_context_reject_invalid_or_reserved_names(
    app: str, session: str
) -> None:
    with pytest.raises(ValueError):
        _ = Caller(app, session).identifier

    admitted = AuthenticatedUser(
        AccessToken(
            token="",
            client_id="",
            scopes=[],
            claims={"caller": {"app": app, "session": session}},
        )
    )
    token = auth_context_var.set(admitted)
    try:
        assert get_context().caller is None
    finally:
        auth_context_var.reset(token)
