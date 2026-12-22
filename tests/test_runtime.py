import asyncio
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

from holon.client import App, NoEvents, ToolCallError

READ = {
    "name": "read",
    "inputSchema": {
        "type": "object",
        "properties": {
            "id": {"type": "string"},
            "limit": {"type": "integer", "default": 5},
            "name": {"type": "string"},
            "timeout": {"type": "integer"},
        },
        "required": ["id"],
        "additionalProperties": False,
    },
}
TOTAL = {
    "type": "object",
    "properties": {"total": {"type": "number"}},
    "required": ["total"],
}
TYPED = generated({**READ, "outputSchema": TOTAL})


@asynchronous
async def test_clients_preserve_mcp_results_and_validate(monkeypatch):
    server = MCPServer("orders")

    @server.tool()
    async def read(
        id: str, limit: int = 5, name: str = "", timeout: int = 0
    ) -> CallToolResult | InputRequiredResult:
        if id == "error":
            return CallToolResult(
                is_error=True,
                content=[TextContent(type="text", text="Unavailable")],
                _meta={"preserved": True},
            )
        if id == "input":
            return InputRequiredResult(
                request_state="opaque", _meta={"preserved": True}
            )
        if id == "empty":
            return CallToolResult(content=[])
        return CallToolResult(
            content=[TextContent(type="text", text="Order")],
            structured_content={"total": "bad" if id == "bad" else limit},
        )

    app = server.streamable_http_app(stateless_http=True)
    requests = []
    clients = []
    headers = []

    async def record(request):
        if request.method == "POST":
            requests.append(json.loads(await request.aread()))

    async def listen(scope, receive, send):
        if scope["type"] == "http":
            headers.append(dict(scope["headers"]).get(b"authorization"))
        await app(scope, receive, send)

    def http_client():
        client = httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=listen),
            headers={"Authorization": "Bearer external"},
            event_hooks={"request": [record]},
        )
        clients.append(client)
        return client

    monkeypatch.delenv("MISSING_MCP_URL", raising=False)
    monkeypatch.setenv("LEGACY_ORDERS_MCP_URL", ENDPOINT)
    monkeypatch.setenv("LEGACY_ORDERS_MCP_TOKEN", "secret")
    monkeypatch.setenv("ORDERS_MCP_TOKEN", "secret")
    binding = {"endpoint": ENDPOINT, "http_client": http_client}

    def dependency(bindings, name="orders", tools=TYPED, caller="checkout"):
        identity = {"name": caller, "version": "1"}
        return App(identity, name, tools, NoEvents, bindings)

    bindings = {"orders": binding}
    orders = dependency(bindings)
    other = dependency(bindings, caller="other")
    async with app.router.lifespan_context(app):
        await asyncio.gather(
            orders.tools.read(id="good"),
            other.call_tool(
                other.Tools.read,
                {"timeout": 5, "meta": {"trace": "control"}},
                id="good",
                limit=2,
                name="field",
                timeout=7,
            ),
        )
        request = next(
            request["params"]
            for request in requests
            if request["method"] == "tools/call"
            and request["params"]["arguments"].get("name") == "field"
        )
        assert request["arguments"] == {
            "id": "good",
            "limit": 2,
            "name": "field",
            "timeout": 7,
        }
        assert request["_meta"]["trace"] == "control"
        callers = [
            request["params"]["_meta"][CLIENT_INFO_META_KEY]["name"]
            for request in requests
            if request["method"] == "tools/call"
        ]
        assert set(callers) == {"checkout", "other"}
        for value in ["error", "input"]:
            raw = await orders.call_tool(orders.Tools.read, id=value)
            with pytest.raises(ToolCallError) as error:
                await orders.tools.read(id=value)
            assert type(error.value.result) is type(raw)
            assert error.value.result.meta["preserved"] is True
            if value == "error":
                assert error.value.result == raw
        for value in ["bad", "empty"]:
            with pytest.raises(ValueError):
                await orders.tools.read(id=value)
        plain = dependency(bindings, tools=generated(READ))
        assert (await plain.tools.read(id="good")).content[0].text == "Order"
        for given, name in [(None, "missing"), (bindings, "legacy-orders")]:
            with pytest.raises(RuntimeError):
                await dependency(given, name=name).tools.read(id="good")
        assert set(headers) == {b"Bearer external"}
        async with served(listen, lifespan="off") as origin:
            monkeypatch.setenv("LEGACY_ORDERS_MCP_URL", f"{origin}/mcp")
            orders = dependency(None, name="legacy-orders")
            headers.clear()
            assert await orders.tools.read(id="good") == {"total": 5}
            assert set(headers) == {b"Bearer secret"}
            monkeypatch.delenv("LEGACY_ORDERS_MCP_TOKEN")
            headers.clear()
            await orders.tools.read(id="good")
            assert set(headers) == {None}
    assert all(client.is_closed for client in clients)
