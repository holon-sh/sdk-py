import asyncio

import pytest
from generated import generated, index
from helpers import asgi_binding, asynchronous
from mcp import RequestTimeoutError
from mcp.server.lowlevel import Server
from pydantic import RootModel
from pydantic.dataclasses import dataclass

from holon.client import (
    App,
    Apps,
    Link,
    Own,
    ToolCall,
    ToolCallError,
    Unread,
    prepare,
)
from holon.ext.files import File
from holon.testing import decline

IDENTITY = {"name": "planner", "version": "1"}
FILES = "io.modelcontextprotocol/files"


class Scans(RootModel[list[File]]):
    def __iter__(self):
        return iter(self.root)


@dataclass(slots=True)
class Memo:
    scans: Scans


def answering(middleware):
    server = Server("peer")
    server.extensions[FILES] = {"maxInlineBytes": 1024}
    server.middleware.insert(0, middleware)
    return server.streamable_http_app(stateless_http=True, json_response=True)


@asynchronous
async def test_a_prepared_call_travels_as_data_and_the_app_that_receives_it_runs_it():
    received = []

    async def record(ctx, call_next):
        received.append((ctx.params["name"], ctx.params["arguments"]))
        return {"resultType": "complete", "content": []}

    app = answering(record)
    bindings = dict.fromkeys(("approvals", "planner"), asgi_binding(app))
    request = {"name": "request", "inputSchema": {"type": "object"}}
    apps = index(Link(IDENTITY, bindings), {"approvals": [request]})
    plan_week = {"name": "plan.week", "inputSchema": {"type": "object"}}
    week = generated(plan_week)
    own = type("Client", (Own, week), {})("planner", week)
    planner = App(Link(IDENTITY, bindings), "planner")
    arguments = dict.fromkeys(("listed", "method", "name", "self", "tool"), 12)
    wire = {"id": "x", "mimeType": "text/plain", "size": 1, "data": "eA=="}
    arguments["file"] = wire

    async with app.router.lifespan_context(app):
        prepared = prepare(own.plan_week, **arguments)
        await apps.approvals.request(calls=[prepared])
        [(_, sent)] = received
        [carried] = sent["calls"]
        assert carried == {
            "app": "planner",
            "name": "plan.week",
            "arguments": arguments,
        }
        await planner.tools.call(ToolCall(carried))
        assert received[1:] == [("plan.week", arguments)]

        with pytest.raises(ValueError, match="targets app 'planner'"):
            await apps.approvals.tools.call(prepared)
        with pytest.raises(TypeError, match="carries its own arguments"):
            await planner.tools.call(prepared, {"week": 13})
        file = File(b"x")
        for held in (file, {"all": [wire, (file,)]}, Memo(Scans([file]))):
            with pytest.raises(TypeError, match="plan.week: notes holds a File"):
                prepare(own.plan_week, file=wire, notes=held)
        with pytest.raises(ValueError, match="takes no file"):
            await apps.approvals.request(calls=[file])
        with pytest.raises(TypeError, match="call the function itself"):
            await own.plan_week(week=12)
    assert len(received) == 2


def test_only_a_tool_of_a_client_is_prepared():
    listed = {"name": "ping", "inputSchema": {"type": "object"}}
    peer = index(Link(IDENTITY), {"peer": [listed]}).peer

    async def ping():
        """Ping."""

    for other in (
        ping,
        peer.tools.call,
        peer.__getattr__,
        peer.__repr__,
        type(peer).ping,
        "ping",
    ):
        with pytest.raises(TypeError, match="not a method of a client"):
            prepare(other)
    assert isinstance(prepare(Unread().ping, week=12), ToolCall)


@asynchronous
async def test_a_list_reads_every_page_a_file_call_up_to_its_tool_and_none_forever():
    calls, table = [], {"file": {"type": "object", "x-mcp-file": {}}}

    def page(name, properties, **more):
        schema = {"type": "object", "properties": properties}
        tools = [{"name": name, "inputSchema": schema}]
        cached = {"ttlMs": 0, "cacheScope": "public"}
        return {"resultType": "complete", "tools": tools, **cached, **more}

    async def paged(cursor):
        if cursor is None:
            return page("health", {}, nextCursor="")
        return page("save", table)

    async def looping(cursor):
        return page("health", {}, nextCursor="again")

    async def looping_after(cursor):
        return page("save", table, nextCursor="again")

    listing, stalled = paged, False

    async def handle(ctx, call_next):
        if stalled:
            await asyncio.Event().wait()
        if ctx.method == "tools/list":
            return await listing((ctx.params or {}).get("cursor"))
        if ctx.method == "tools/call":
            calls.append(ctx.params["arguments"])
            return {"resultType": "complete", "content": []}
        return await call_next(ctx)

    app = answering(handle)

    class Unlisted(Apps):
        def __init__(self, link):
            super().__init__(link)
            self.files = App(link, "files")

    apps = Unlisted(Link(IDENTITY, {"files": asgi_binding(app)}))
    save = "save", {"file": File(b"hi", name="a.txt")}

    async with app.router.lifespan_context(app):
        listed = await apps.files.tools.list()
        assert [tool.name for tool in listed] == ["health", "save"]
        await apps.files.tools.call(*save)
        listing = looping
        with pytest.raises(RuntimeError, match="repeated cursor 'again'"):
            await apps.files.tools.list()
        with pytest.raises(RuntimeError, match="repeated cursor 'again'"):
            await apps.files.tools.call(*save)
        listing = looping_after
        await apps.files.tools.call(*save)
        stalled, hurried = True, apps.using(timeout=0.05).files
        for waiting in (
            hurried.tools.list(),
            hurried.tools.call("health"),
            hurried.tasks.start("health"),
            hurried.tasks.get("1"),
        ):
            with pytest.raises(RequestTimeoutError):
                await waiting

    assert [sent["file"]["name"] for sent in calls] == ["a.txt", "a.txt"]


@asynchronous
async def test_a_server_that_keeps_asking_raises_the_question():
    question = {
        "mode": "form",
        "message": "Allow checkout to use refund?",
        "requestedSchema": {"type": "object", "properties": {}},
    }
    asks = {"choice": {"method": "elicitation/create", "params": question}}

    async def ask(ctx, call_next):
        return {
            "resultType": "input_required",
            "inputRequests": asks,
            "requestState": "asked",
        }

    app = answering(ask)
    refund = {"name": "refund", "inputSchema": {"type": "object"}}
    link = Link(IDENTITY, {"orders": asgi_binding(app)})
    apps = index(link, {"orders": [refund]})

    async with app.router.lifespan_context(app):
        with pytest.raises(ToolCallError) as refused:
            await apps.using(elicit=decline).orders.refund()
    assert refused.value.result.input_requests
    assert refused.value.result.request_state == "asked"
