import asyncio

import httpx2
import pytest
from generated import generated
from mcp.server.lowlevel import Server

from holon.client import App, NoEvents, Own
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
        return App(IDENTITY, name, tools, NoEvents, bindings)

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
