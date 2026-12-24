import asyncio

import pytest
from generated import generated
from helpers import asgi_binding, asynchronous
from mcp.server.lowlevel import Server
from mcp.types import ElicitResult

from holon.client import App, Own, ToolCall, ToolCallError
from holon.ext.files import EXTENSION, File, file_input_schema

IDENTITY = {"name": "planner", "version": "1"}


def answering(middleware):
    server = Server("peer")
    server.extensions[EXTENSION] = {"maxInlineBytes": 1024}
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
    approvals = App(IDENTITY, "approvals", generated(request), bindings)
    plan_week = {"name": "plan.week", "inputSchema": {"type": "object"}}
    own = Own("planner", generated(plan_week))
    planner = App(IDENTITY, "planner", bindings=bindings)

    async with app.router.lifespan_context(app):
        prepared = own.prepare(own.Tools.plan_week, week=12)
        await approvals.tools.request(calls=[prepared])
        [(_, arguments)] = received
        [carried] = arguments["calls"]
        assert carried == {
            "app": "planner",
            "name": "plan.week",
            "arguments": {"week": 12},
        }
        await planner.call_tool(ToolCall(carried))
        assert received[1:] == [("plan.week", {"week": 12})]

        with pytest.raises(ValueError):
            await approvals.call_tool(prepared)
        with pytest.raises(TypeError):
            await planner.call_tool(prepared, None, week=13)
        with pytest.raises(ValueError):
            unsendable = own.prepare(own.Tools.plan_week, notes=File(b"x"))
            await approvals.tools.request(calls=[unsendable])
    assert len(received) == 2


@asynchronous
async def test_a_dynamic_app_pages_to_the_tool_that_takes_a_file_and_never_hangs():
    calls = []

    def page(name, properties, **more):
        schema = {"type": "object", "properties": properties}
        tools = [{"name": name, "inputSchema": schema}]
        cached = {"ttlMs": 0, "cacheScope": "public"}
        return {"resultType": "complete", "tools": tools, **cached, **more}

    async def paged(cursor):
        if cursor is None:
            return page("health", {}, nextCursor="")
        return page("save", {"file": file_input_schema()})

    async def looping(cursor):
        return page("health", {}, nextCursor="again")

    async def stalled(cursor):
        await asyncio.Event().wait()

    listing = paged

    async def handle(ctx, call_next):
        if ctx.method == "tools/list":
            return await listing((ctx.params or {}).get("cursor"))
        if ctx.method == "tools/call":
            calls.append(ctx.params["arguments"])
            return {"resultType": "complete", "content": []}
        return await call_next(ctx)

    app = answering(handle)
    files = App(IDENTITY, "files", bindings={"files": asgi_binding(app)})
    arguments = {"file": File(b"hi", name="a.txt")}
    save = ToolCall(app="files", name="save", arguments=arguments)

    async with app.router.lifespan_context(app):
        await files.call_tool(save)
        listing = looping
        with pytest.raises(RuntimeError):
            await files.call_tool(save)
        listing = stalled
        with pytest.raises(TimeoutError):
            await files.call_tool(save, {"timeout": 0.05})

    [sent] = calls
    assert sent["file"]["name"] == "a.txt"


@asynchronous
async def test_elicit_answers_in_place_and_a_server_that_keeps_asking_raises():
    question = "Allow checkout to use refund?"
    form = {
        "mode": "form",
        "message": question,
        "requestedSchema": {"type": "object", "properties": {}},
    }
    asks = {"choice": {"method": "elicitation/create", "params": form}}

    async def refund(ctx, call_next):
        answer = (ctx.params.get("inputResponses") or {}).get("choice", {})
        if answer.get("action") == "accept":
            return {
                "resultType": "complete",
                "content": [],
                "structuredContent": answer["content"],
            }
        return {
            "resultType": "input_required",
            "content": [],
            "inputRequests": asks,
            "requestState": "asked",
        }

    asked = []

    async def accept(params):
        asked.append(params.message)
        return ElicitResult(action="accept", content={"approved": True})

    async def decline(params):
        return ElicitResult(action="decline")

    app = answering(refund)
    schema = {"type": "object"}
    listed = {"name": "refund", "inputSchema": schema, "outputSchema": schema}
    orders = App(IDENTITY, "orders", generated(listed), {"orders": asgi_binding(app)})

    async with app.router.lifespan_context(app):
        approved = await orders.using({"elicit": accept}).refund()
        assert approved == {"approved": True}
        assert asked == [question]
        with pytest.raises(ToolCallError) as refused:
            await orders.using({"elicit": decline}).refund()
        assert refused.value.result.input_requests
        # Without a handler, the caller gets the question and the state to continue with.
        with pytest.raises(ToolCallError) as unanswered:
            await orders.tools.refund()
        assert unanswered.value.result.request_state == "asked"
