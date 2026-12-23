import json

import httpx2
import pytest
from generated import generated
from helpers import ENDPOINT, asynchronous, served
from mcp.server import MCPServer
from mcp.types import (
    CLIENT_INFO_META_KEY,
    CallToolResult,
    InputRequiredResult,
    TextContent,
)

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
    async def read(id: str, timeout: int = 0) -> CallToolResult | InputRequiredResult:
        if id == "input":
            return InputRequiredResult(
                request_state="opaque", _meta={"preserved": True}
            )
        text = [TextContent(type="text", text=id)]
        if id == "error":
            return CallToolResult(
                is_error=True, content=text, _meta={"preserved": True}
            )
        totals = {"good": {"total": 5}, "bad": {"total": "bad"}}
        return CallToolResult(content=text, structured_content=totals.get(id))

    app = server.streamable_http_app(stateless_http=True)
    requests, clients, authorizations = [], [], set()

    async def record(request):
        if request.method == "POST":
            requests.append(json.loads(await request.aread())["params"])

    async def listen(scope, receive, send):
        if scope["type"] == "http":
            authorizations.add(dict(scope["headers"]).get(b"authorization"))
        await app(scope, receive, send)

    def http_client():
        client = httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=listen),
            headers={"Authorization": "Bearer external"},
            event_hooks={"request": [record]},
        )
        clients.append(client)
        return client

    identity, tools = {"name": "checkout", "version": "1"}, generated(READ)
    bindings = {"orders": {"endpoint": ENDPOINT, "http_client": http_client}}
    orders = App(identity, "orders", tools, bindings)
    legacy = App(identity, "legacy-orders", tools)
    monkeypatch.setenv("ORDERS_MCP_TOKEN", "unused")
    async with app.router.lifespan_context(app):
        options = {"timeout": 5, "meta": {"trace": "control"}}
        await orders.call_tool(orders.Tools.read, options, id="good", timeout=7)
        [sent] = requests
        assert sent["arguments"] == {"id": "good", "timeout": 7}
        assert sent["_meta"]["trace"] == "control"
        assert sent["_meta"][CLIENT_INFO_META_KEY]["name"] == "checkout"

        for value in ["error", "input"]:
            raw = await orders.call_tool(orders.Tools.read, id=value)
            with pytest.raises(ToolCallError) as error:
                await orders.tools.read(id=value)
            assert type(error.value.result) is type(raw)
            assert error.value.result.meta["preserved"] is True
        for value in ["bad", "empty"]:
            with pytest.raises(ValueError):
                await orders.tools.read(id=value)
        assert authorizations == {b"Bearer external"}

        monkeypatch.delenv("LEGACY_ORDERS_MCP_URL", raising=False)
        with pytest.raises(RuntimeError):
            await legacy.tools.read(id="good")
        async with served(listen, lifespan="off") as origin:
            monkeypatch.setenv("LEGACY_ORDERS_MCP_URL", f"{origin}/mcp")
            with pytest.raises(RuntimeError):  # Bindings replace the environment.
                await App(identity, "legacy-orders", tools, bindings).tools.read(id="")
            for token, authorization in [("secret", b"Bearer secret"), ("", None)]:
                monkeypatch.setenv("LEGACY_ORDERS_MCP_TOKEN", token)
                authorizations.clear()
                assert await legacy.tools.read(id="good") == {"total": 5}
                assert authorizations == {authorization}
    assert clients and all(client.is_closed for client in clients)
