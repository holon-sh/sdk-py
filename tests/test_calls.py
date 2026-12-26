import asyncio

import pytest
from generated import generated, index
from helpers import asgi_binding, asynchronous
from mcp import RequestTimeoutError, types
from mcp.server.lowlevel import Server
from mcp.shared.exceptions import MCPError
from starlette.requests import Request
from starlette.responses import JSONResponse

from holon._errors import Rejected, passing
from holon.client import App, Link, Own, ToolCall, ToolCallError, Unread, prepare
from holon.ext.files import File
from holon.testing import decline

IDENTITY, FILES = {"name": "planner", "version": "1"}, "io.modelcontextprotocol/files"


def tool(name, props=None):
    return {"name": name, "inputSchema": {"type": "object", "properties": props or {}}}


def page(name, props=None, **more):
    base = {"resultType": "complete", "ttlMs": 0, "cacheScope": "public"}
    return {**base, "tools": [tool(name, props)], **more}


def answering(middleware):
    server = Server("peer")
    server.extensions[FILES] = {"maxInlineBytes": 1024}
    server.middleware.insert(0, middleware)
    return server.streamable_http_app(stateless_http=True, json_response=True)


@asynchronous
async def test_prepared_calls_travel_as_data_and_reject_misuse():
    received = []

    async def record(ctx, call_next):
        received.append((ctx.params["name"], ctx.params["arguments"]))
        return {"resultType": "complete", "content": []}

    app = answering(record)
    bindings = dict.fromkeys(("approvals", "planner"), asgi_binding(app))
    apps = index(Link(IDENTITY, bindings), {"approvals": [tool("request")]})
    week = generated(tool("plan.week"))
    own = type("Client", (Own, week), {})("planner", week)
    planner = App(Link(IDENTITY, bindings), "planner")
    args = dict.fromkeys(("listed", "method", "name", "self", "tool"), 12)

    async with app.router.lifespan_context(app):
        prepared = prepare(own.plan_week, **args)
        await apps.approvals.request(calls=[prepared])
        [carried] = received[0][1]["calls"]
        assert carried == {"app": "planner", "name": "plan.week", "arguments": args}
        await planner.tools.call(ToolCall(carried))
        assert received[1:] == [("plan.week", args)]
        with pytest.raises(ValueError, match="targets app 'planner'"):
            await apps.approvals.tools.call(prepared)
        with pytest.raises(TypeError, match="carries its own arguments"):
            await planner.tools.call(prepared, {"week": 13})
        with pytest.raises(TypeError, match="call the function itself"):
            await own.plan_week(week=12)

    p = apps.approvals

    async def ping(): ...

    bad = (ping, p.tools.call, p.__getattr__, p.__repr__, type(p).request, "ping")
    for other in bad:
        with pytest.raises(TypeError, match="not a method of a client"):
            prepare(other)
    assert isinstance(prepare(Unread().ping, week=12), ToolCall) and len(received) == 2


@asynchronous
async def test_pagination_file_calls_and_timeouts():
    calls, table = [], {"file": {"type": "object", "x-mcp-file": {}}}
    looping, stalled = False, False

    async def handle(ctx, call_next):
        if stalled:
            await asyncio.Event().wait()
        if ctx.method == "tools/list":
            if looping:
                return page("health", nextCursor="again")
            cur = (ctx.params or {}).get("cursor")
            return page("health", nextCursor="") if cur is None else page("save", table)
        if ctx.method == "events/list":
            ev = [{"name": "e", "delivery": ["stream"]}]
            return {"resultType": "complete", "events": ev, "nextCursor": "again"}
        if ctx.method == "tools/call":
            calls.append(ctx.params["arguments"])
            return {"resultType": "complete", "content": []}
        return await call_next(ctx)

    app = answering(handle)
    link = Link(IDENTITY, {"files": asgi_binding(app)})
    files = App(link, "files")
    slow = index(link, {"files": [tool("health")]}).using(timeout=0.05).files
    save = "save", {"file": File(b"hi", name="a.txt")}
    async with app.router.lifespan_context(app):
        assert [t.name for t in await files.tools.list()] == ["health", "save"]
        await files.tools.call(*save)
        looping = True
        for method, call in (
            ("tools/list", files.tools.list),
            ("events/list", files.events.list),
        ):
            with pytest.raises(RuntimeError, match=f"{method} .* cursor 'again'"):
                await call()
        await files.tools.call(*save)
        stalled = True
        waits = (
            slow.tools.list(),
            slow.tools.call("health"),
            slow.tasks.start("health"),
            slow.tasks.get("1"),
        )
        for waiting in waits:
            with pytest.raises(RequestTimeoutError):
                await waiting
    assert [sent["file"]["name"] for sent in calls] == ["a.txt", "a.txt"]


@asynchronous
async def test_elicitation_cap_and_http_status_classification():
    replies = []

    async def asgi(scope, receive, send):
        req_id = (await Request(scope, receive).json())["id"]
        status, payload = replies.pop(0)
        body = {"jsonrpc": "2.0", "id": req_id, **payload}
        await JSONResponse(body, status_code=status)(scope, receive, send)

    def err(code):
        return {"error": {"code": code, "message": "err"}}

    schema = {"type": "object", "properties": {}}
    prompt = {"mode": "form", "message": "Allow?", "requestedSchema": schema}
    asks = {"c": {"method": "elicitation/create", "params": prompt}}
    asking = {
        "resultType": "input_required",
        "inputRequests": asks,
        "requestState": "asked",
    }
    link = Link(IDENTITY, {"orders": asgi_binding(asgi)})
    apps = index(link, {"orders": [tool("refund")]})
    replies[:] = [(200, {"result": asking})] * 11
    with pytest.raises(ToolCallError) as capped:
        await apps.using(elicit=decline).orders.refund()
    assert (
        capped.value.result.input_requests
        and capped.value.result.request_state == "asked"
    )
    assert not replies

    peer = App(link, "orders")
    # Stale HTTP 400 HEADER_MISMATCH followed by HTTP 200 INTERNAL_ERROR stays transient.
    replies[:] = [
        (400, err(types.HEADER_MISMATCH)),
        (200, {"result": page("ping")}),
        (200, err(types.INTERNAL_ERROR)),
    ]
    with pytest.raises(MCPError) as transient:
        await peer.tools.call("ping")
    assert not isinstance(transient.value, Rejected) and passing(transient.value)

    matrix = ((403, types.CONNECTION_CLOSED, False), (502, types.INVALID_REQUEST, True))
    for status, code, expected in matrix:
        replies[:] = [(status, err(code))]
        with pytest.raises(Rejected) as got:
            await peer.tools.call("ping")
        seen = (got.value.status, got.value.error.code, passing(got.value))
        assert seen == (status, code, expected)
