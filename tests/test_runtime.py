import json

import httpx2
import pytest
from generated import index
from helpers import asynchronous, behind_holon, served, served_apps
from mcp.server import MCPServer
from mcp.types import CLIENT_INFO_META_KEY, CallToolResult, TextContent
from typing_extensions import TypedDict

from holon._client import App, Link
from holon.app import App as ServerApp
from holon.app import Completed, File, ToolCallError

READ = {
    "name": "read",
    "inputSchema": {
        "type": "object",
        "properties": {"id": {"type": "string"}, "timeout": {"type": "integer"}},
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
        if id in ("error", " "):
            return CallToolResult(is_error=True, content=text * 2)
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

    id_ = {"name": "checkout", "version": "1"}
    servers = {"orders": [READ], "legacy-orders": [READ]}
    async with served(server.streamable_http_app(stateless_http=True)) as origin:
        url = f"{origin}/mcp"
        bindings = {"orders": {"endpoint": url, "http_client": http_client}}
        env, bound = index(Link(id_), servers), index(Link(id_, bindings), servers)
        traced = bound.using(meta={"trace": "control"}).using(timeout=5)
        await traced.orders.read(id="good", timeout=7)
        [sent] = requests
        assert sent["arguments"] == {"id": "good", "timeout": 7}
        assert sent["_meta"]["trace"] == "control"
        assert sent["_meta"][CLIENT_INFO_META_KEY]["name"] == "checkout"

        failed = await bound.orders.tools.call("read", {"id": "error"})
        with pytest.raises(ToolCallError, match=r"^error\nerror$") as error:
            await bound.orders.read(id="error")
        assert failed.is_error and error.value.result == failed
        with pytest.raises(ToolCallError, match=r"^orders\.read: tool failed$"):
            await bound.orders.read(id=" ")
        for value in ["bad", "empty"]:
            with pytest.raises(ValueError):
                await bound.orders.read(id=value)

        monkeypatch.delenv("LEGACY_ORDERS_MCP_URL", raising=False)
        with pytest.raises(RuntimeError):
            await env.legacy_orders.read(id="good")
        monkeypatch.setenv("LEGACY_ORDERS_MCP_URL", url)
        with pytest.raises(RuntimeError):
            await bound.legacy_orders.read(id="")
        assert await env.legacy_orders.read(id="good") == {"total": 5}
    assert clients and all(c.is_closed for c in clients)


@asynchronous
async def test_client_unwraps_value_void_text_and_file_outputs(monkeypatch):
    class Order(TypedDict):
        id: int
        item: str

    app = ServerApp("com.example/shop", version="1", description="Shop")

    @app.fn.read
    def orders() -> list[Order]:
        """List orders."""
        return [{"id": 1, "item": "tea"}]

    @app.fn.write(destructive=False)
    def note(text: str) -> None:
        """Record a note."""

    @app.fn.read
    async def receipt() -> File:
        """Download receipt."""
        return File(b"Paid", name="receipt.pdf", mime_type="application/pdf")

    async with behind_holon(monkeypatch, shop=app) as (apps, _):
        assert await apps.shop.orders() == [{"id": 1, "item": "tea"}]
        assert await apps.shop.note(text="ok") is None
        got = await apps.shop.receipt()
        assert isinstance(got, File)
        assert (got.name, got.mime_type, await got.read()) == (
            "receipt.pdf",
            "application/pdf",
            b"Paid",
        )

    # Also verify a server sending output="text" and output="void" with no structuredContent.
    plain = MCPServer("plain")

    @plain.tool()
    def say() -> CallToolResult:
        return CallToolResult(content=[TextContent(type="text", text="hello")])

    @plain.tool()
    def noop() -> CallToolResult:
        return CallToolResult(content=[])

    tools = [
        {
            "name": "say",
            "inputSchema": {"type": "object", "properties": {}},
            "annotations": {"sh.holon/fn": {"effect": "read", "output": "text", "task": True}},
        },
        {
            "name": "noop",
            "inputSchema": {"type": "object", "properties": {}},
            "annotations": {"sh.holon/fn": {"effect": "write", "output": "void"}},
        },
    ]
    serving = plain.streamable_http_app(stateless_http=True)
    async with served_apps(serving, {"plain": tools}) as apps:
        assert await apps.plain.say() == "hello"
        said = await apps.plain.say.start()
        assert (await said.status(), await said.result()) == (Completed("hello"), "hello")
        async with apps.plain.say.watch() as words:
            assert await anext(words) == "hello"
        assert await apps.plain.noop() is None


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

    tools = [{**READ, "name": n} for n in names]
    serving = server.streamable_http_app(stateless_http=True)
    async with served_apps(serving, {"awkward": tools}) as apps:
        awkward = apps.awkward
        for name in names:
            res = await awkward.tools.call(name, {"id": "good"})
            assert res.structured_content == {"total": 5}
            with pytest.raises(ValueError, match=f"output from awkward.{name}:"):
                await awkward.tools.call(name, {"id": "bad"})
        assert called == [n for n in names for _ in range(2)]
        with pytest.raises(ValueError, match="awkward.added is not in the contract"):
            await awkward.tools.call("added")
        with pytest.raises(AttributeError, match=r"awkward .* tools\.call"):
            await awkward.get_order(id="good")


def test_a_client_leaves_every_name_but_its_namespaces_to_its_tools():
    link = Link({"name": "checkout", "version": "1"})
    kept = ["events", "tasks", "tools"]
    assert [name for name in dir(App(link, "any")) if name[0] != "_"] == kept
