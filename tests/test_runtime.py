import json

import httpx2
import pytest
from generated import index
from helpers import asynchronous, served
from mcp.server import MCPServer
from mcp.types import CLIENT_INFO_META_KEY, CallToolResult, TextContent

from holon.client import App, Link, ToolCallError

READ = {
    "name": "read",
    "inputSchema": {
        "type": "object",
        "properties": {
            "id": {"type": "string"},
            "timeout": {"type": "integer"},
        },
        "required": ["id"],
    },
    "outputSchema": {
        "type": "object",
        "properties": {"total": {"type": "number"}},
        "required": ["total"],
    },
}


@asynchronous
async def test_clients_preserve_mcp_results_and_validate(monkeypatch):
    server = MCPServer("orders")

    @server.tool()
    async def read(id: str, timeout: int = 0) -> CallToolResult:
        text = [TextContent(type="text", text=id)]
        if id == "error":
            return CallToolResult(is_error=True, content=text)
        totals = {"good": {"total": 5}, "bad": {"total": "bad"}}
        return CallToolResult(content=text, structured_content=totals.get(id))

    requests, clients = [], []

    async def record(request):
        if request.method == "POST":
            requests.append(json.loads(await request.aread())["params"])

    def http_client():
        client = httpx2.AsyncClient(event_hooks={"request": [record]})
        clients.append(client)
        return client

    identity = {"name": "checkout", "version": "1"}
    servers = {"orders": [READ], "legacy-orders": [READ]}
    async with served(server.streamable_http_app(stateless_http=True)) as origin:
        endpoint = f"{origin}/mcp"
        bindings = {"orders": {"endpoint": endpoint, "http_client": http_client}}
        environment = index(Link(identity), servers)
        bound = index(Link(identity, bindings), servers)
        traced = bound.using(meta={"trace": "control"}).using(timeout=5)
        await traced.orders.read(id="good", timeout=7)
        [sent] = requests
        assert sent["arguments"] == {"id": "good", "timeout": 7}
        assert sent["_meta"]["trace"] == "control"
        assert sent["_meta"][CLIENT_INFO_META_KEY]["name"] == "checkout"

        failed = await bound.orders.tools.call("read", {"id": "error"})
        with pytest.raises(ToolCallError) as error:
            await bound.orders.read(id="error")
        assert failed.is_error and error.value.result == failed
        for value in ["bad", "empty"]:
            with pytest.raises(ValueError):
                await bound.orders.read(id=value)

        monkeypatch.delenv("LEGACY_ORDERS_MCP_URL", raising=False)
        with pytest.raises(RuntimeError):
            await environment.legacy_orders.read(id="good")
        monkeypatch.setenv("LEGACY_ORDERS_MCP_URL", endpoint)
        with pytest.raises(RuntimeError):  # Bindings replace the environment.
            await bound.legacy_orders.read(id="")
        assert await environment.legacy_orders.read(id="good") == {"total": 5}
    assert clients and all(client.is_closed for client in clients)


@asynchronous
async def test_a_tool_is_called_by_its_own_name_whether_or_not_it_has_a_method():
    names = ("tools", "tasks", "events", "get-order", "get_order")
    server, called = MCPServer("awkward"), []
    for name in names:

        @server.tool(name=name)
        async def answer(id: str, name: str = name) -> CallToolResult:
            called.append(name)
            total = {"good": 5}.get(id, "bad")
            return CallToolResult(content=[], structured_content={"total": total})

    tools = [{**READ, "name": name} for name in names]
    methods = ("tools", "tasks", "events", "get_order", "get_order2")
    async with served(server.streamable_http_app(stateless_http=True)) as origin:
        link = Link(
            {"name": "checkout", "version": "1"},
            {"awkward": {"endpoint": f"{origin}/mcp"}},
        )
        apps = index(link, {"awkward": tools}, omitted=methods)
        for name in names:
            result = await apps.awkward.tools.call(name, {"id": "good"})
            assert result.structured_content == {"total": 5}
            with pytest.raises(ValueError, match=f"output from awkward.{name}:"):
                await apps.awkward.tools.call(name, {"id": "bad"})
        assert called == [name for name in names for _ in range(2)]

        with pytest.raises(ValueError, match="awkward.added is not in the contract"):
            await apps.awkward.tools.call("added")
        with pytest.raises(AttributeError, match=r"awkward .* tools\.call"):
            await apps.awkward.get_order(id="good")
        assert len(called) == 2 * len(names)


def test_a_client_keeps_four_names_and_leaves_every_other_to_its_tools():
    link = Link({"name": "checkout", "version": "1"})
    kept = ["events", "resources", "tasks", "tools"]
    assert [name for name in dir(App(link, "any")) if name[0] != "_"] == kept

    for name in kept:
        listed = type("Generated", (), {name: lambda self: None})
        client = type("Client", (App, listed), {})
        with pytest.raises(TypeError, match=f"any: .* named {name}, "):
            client(link, "any", listed, {})
