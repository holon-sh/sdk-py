from __future__ import annotations

import hashlib

import httpx2
import pytest
from helpers import asynchronous, mcp_request, served
from mcp.server import MCPServer
from mcp.server.mcpserver.exceptions import ToolError

from holon.binding import Binding, EgressDestination, current_caller
from holon.context import Caller
from holon.serve import App, _asgi


def test_caller_identifier() -> None:
    assert Caller("digest", "production").identifier == "app_digest"
    assert Caller("excalidraw-chat", "production").identifier == "app_excalidraw_chat"

    dev_digest = hashlib.sha256(b"pr-42/my-app").hexdigest()[:8]
    assert Caller("my-app", "pr-42").identifier == f"dev_my_app_pr_42_{dev_digest}"

    max_session, max_app = "a" * 63, "b" * 49
    max_digest = hashlib.sha256(f"{max_session}/{max_app}".encode()).hexdigest()[:8]
    max_id = Caller(max_app, max_session).identifier
    assert max_id == f"dev_{'b' * 24}_{'a' * 16}_{max_digest}"
    assert len(max_id) == 54
    assert len(max_id) <= 63

    prod_max_id = Caller(max_app, "production").identifier
    assert len(prod_max_id) == 53
    assert len(prod_max_id) <= 63

    single_digest = hashlib.sha256(b"a/b").hexdigest()[:8]
    assert Caller("b", "a").identifier == f"dev_b_a_{single_digest}"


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
    ],
)
def test_caller_identifier_rejects_invalid_labels(app: str, session: str) -> None:
    with pytest.raises(ValueError):
        _ = Caller(app, session).identifier


def test_current_caller_raises_outside_request() -> None:
    with pytest.raises(ToolError):
        current_caller()


def test_binding_defaults_are_independent() -> None:
    first = Binding()
    second = Binding()
    first.env["KEY"] = "value"
    first.egress.append(EgressDestination(host="db.internal", ports=[5432]))
    assert second.model_dump() == {"env": {}, "egress": []}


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
        bound = Binding.model_validate(result["structuredContent"])
        assert bound == Binding(
            env={"DATABASE_NAME": "app_tasks"},
            egress=[EgressDestination(host="postgres.internal", ports=[5432])],
        )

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
