import json

import httpx2
import pytest
from generated import generated
from helpers import ENDPOINT, asynchronous, served
from mcp.server import MCPServer
from mcp.types import CLIENT_INFO_META_KEY, CallToolResult, TextContent

from holon.client import App, ToolCallError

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

    app = server.streamable_http_app(stateless_http=True)
    requests, clients = [], []

    async def record(request):
        if request.method == "POST":
            requests.append(json.loads(await request.aread())["params"])

    def http_client():
        client = httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=app), event_hooks={"request": [record]}
        )
        clients.append(client)
        return client

    identity, tools = {"name": "checkout", "version": "1"}, generated(READ)
    bindings = {"orders": {"endpoint": ENDPOINT, "http_client": http_client}}
    orders = App(identity, "orders", tools, bindings)
    legacy = App(identity, "legacy-orders", tools)
    async with app.router.lifespan_context(app):
        options = {"timeout": 5, "meta": {"trace": "control"}}
        await orders.call_tool(orders.Tools.read, options, id="good", timeout=7)
        [sent] = requests
        assert sent["arguments"] == {"id": "good", "timeout": 7}
        assert sent["_meta"]["trace"] == "control"
        assert sent["_meta"][CLIENT_INFO_META_KEY]["name"] == "checkout"

        failed = await orders.call_tool(orders.Tools.read, id="error")
        with pytest.raises(ToolCallError) as error:
            await orders.tools.read(id="error")
        assert failed.is_error and error.value.result == failed
        for value in ["bad", "empty"]:
            with pytest.raises(ValueError):
                await orders.tools.read(id=value)

        monkeypatch.delenv("LEGACY_ORDERS_MCP_URL", raising=False)
        with pytest.raises(RuntimeError):
            await legacy.tools.read(id="good")
        async with served(app, lifespan="off") as origin:
            monkeypatch.setenv("LEGACY_ORDERS_MCP_URL", f"{origin}/mcp")
            with pytest.raises(RuntimeError):  # Bindings replace the environment.
                await App(identity, "legacy-orders", tools, bindings).tools.read(id="")
            assert await legacy.tools.read(id="good") == {"total": 5}
    assert clients and all(client.is_closed for client in clients)
