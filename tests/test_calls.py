import asyncio

import httpx2
import pytest
from generated import generated
from mcp.server.lowlevel import Server

from holon.client import App, Own
from holon.ext.files import File

IDENTITY = {"name": "planner", "version": "1"}


def test_prepared_calls_are_sent_as_the_wire_object():
    received = []

    async def record(ctx, call_next):
        if ctx.method == "tools/call":
            received.append(ctx.params["arguments"])
        return {"resultType": "complete", "content": []}

    server = Server("approvals")
    server.middleware.insert(0, record)
    app = server.streamable_http_app(stateless_http=True, json_response=True)
    binding = {
        "endpoint": "http://127.0.0.1:8000/mcp",
        "http_client": lambda: httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=app)
        ),
    }
    bindings = {"approvals": binding}

    def dependency(name, tool):
        tools = generated({"name": tool, "inputSchema": {"type": "object"}})
        return App(IDENTITY, name, tools, bindings)

    approvals = dependency("approvals", "request")
    reports = dependency("reports", "digest.send")
    plan_week = {"name": "plan_week", "inputSchema": {"type": "object"}}
    planner = Own("planner", generated(plan_week))

    async def main():
        async with app.router.lifespan_context(app):
            send = reports.Tools.digest_send
            await approvals.tools.request(
                calls=[reports.prepare(send, channel="C1")],
                then={"own": planner.prepare(planner.Tools.plan_week)},
            )
            with pytest.raises(ValueError):
                await approvals.tools.request(
                    calls=[reports.prepare(send, body=File(b"x"))]
                )

    asyncio.run(main())
    assert received == [
        {
            "calls": [
                {
                    "app": "reports",
                    "name": "digest.send",
                    "arguments": {"channel": "C1"},
                }
            ],
            "then": {"own": {"app": "planner", "name": "plan_week", "arguments": {}}},
        }
    ]


def test_dynamic_app_executes_prepared_tool_call_with_act_as(monkeypatch):
    seen: list[tuple[str, dict[str, object], dict[str, str]]] = []

    async def capture_tool(ctx, call_next):
        if ctx.method == "tools/call":
            seen.append(
                (
                    ctx.params["name"],
                    ctx.params.get("arguments", {}),
                    dict(ctx.request_context.headers)
                    if getattr(ctx, "request_context", None) is not None
                    else {},
                )
            )
            return {
                "resultType": "complete",
                "content": [{"type": "text", "text": "planned"}],
            }
        return await call_next(ctx)

    server = Server("planner")
    server.middleware.insert(0, capture_tool)
    app = server.streamable_http_app(stateless_http=True, json_response=True)

    captured_headers: list[dict[str, str]] = []

    async def capture_http(scope, receive, send):
        if scope["type"] == "http":
            captured_headers.append(
                {k.decode().lower(): v.decode() for k, v in scope["headers"]}
            )
        await app(scope, receive, send)

    plan_week = {
        "name": "plan.week",
        "inputSchema": {"type": "object", "properties": {"week": {"type": "integer"}}},
    }
    planner_own = Own("planner", generated(plan_week))
    call = planner_own.prepare(planner_own.Tools.plan_week, week=12)

    monkeypatch.setenv("PLANNER_MCP_URL", "http://127.0.0.1:8000/mcp")
    monkeypatch.setenv("PLANNER_MCP_TOKEN", "svc-token")

    orig_client = httpx2.AsyncClient
    monkeypatch.setattr(
        httpx2,
        "AsyncClient",
        lambda *a, **kw: orig_client(
            *a, transport=httpx2.ASGITransport(app=capture_http), **kw
        ),
    )

    async def main():
        async with app.router.lifespan_context(app):
            target = App(IDENTITY, "planner")
            result = await target.act_as("alice", actor="planner").call_tool(call)
            assert result.result_type == "complete"
            assert not result.is_error
            with pytest.raises(ValueError, match="targets app"):
                await App(IDENTITY, "other").call_tool(call)
            with pytest.raises(TypeError, match="carries its own arguments"):
                await target.call_tool(call, None, extra=1)  # type: ignore[call-overload]

    asyncio.run(main())
    assert [(name, args) for name, args, _ in seen] == [("plan.week", {"week": 12})]
    assert any(
        h.get("x-holon-subject") == "alice" and h.get("x-holon-actor") == "planner"
        for h in captured_headers
    )
