from __future__ import annotations

import httpx2
import pytest
from helpers import asynchronous, mcp_request, served
from mcp.server import MCPServer
from mcp.server.auth.middleware.auth_context import auth_context_var
from mcp.server.auth.middleware.bearer_auth import AuthenticatedUser
from mcp.server.auth.provider import AccessToken

from holon.binding import Binding, EgressDestination, current_caller
from holon.context import Caller, get_context
from holon.serve import App, _asgi

RESERVED_APPS = (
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
)
RESERVED_SESSIONS = ("dev", "admin", "console")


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
        *((app, "production") for app in RESERVED_APPS),
        *(("tasks", session) for session in RESERVED_SESSIONS),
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


def test_binding_fields_are_optional() -> None:
    assert Binding().model_dump() == {"env": {}, "egress": []}


@asynchronous
async def test_binding_tool_round_trips_over_holon_serve(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("HOLON_PLATFORM", "1")
    server = MCPServer("postgres")

    @server.tool()
    def bind() -> Binding:
        caller = current_caller()
        return Binding(
            env={"DATABASE_NAME": caller.identifier},
            egress=[EgressDestination(host="postgres.internal", ports=[5432])],
        )

    request = mcp_request("tools/call", {"name": "bind", "arguments": {}})
    async with (
        served(_asgi(App(server))) as origin,
        httpx2.AsyncClient() as http,
    ):
        response = await http.post(
            origin + "/mcp",
            json=request["json"],
            headers={**request["headers"], "x-holon-caller": "production/tasks"},
        )
        assert response.status_code == 200
        result = response.json()["result"]
        assert not result.get("isError")
        assert result["structuredContent"] == {
            "env": {"DATABASE_NAME": "app_tasks"},
            "egress": [{"host": "postgres.internal", "ports": [5432]}],
        }

        missing = await http.post(
            origin + "/mcp",
            json=request["json"],
            headers=request["headers"],
        )
        assert missing.status_code == 200
        errored = missing.json()["result"]
        assert errored["isError"] is True
        assert (
            "Binding tools require a Holon caller context."
            in errored["content"][0]["text"]
        )
