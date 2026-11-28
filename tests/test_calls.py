import asyncio

import httpx2
import pytest
from mcp.server.lowlevel import Server

from holon.client import Apps
from holon.ext.files import File

IDENTITY = {"name": "planner", "version": "1", "requires": {}}
CONTRACTS = {
    "approvals": {"tools": [{"name": "request", "inputSchema": {}}]},
    "reports": {"tools": [{"name": "send_digest", "inputSchema": {}}]},
}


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
    apps = Apps(IDENTITY, CONTRACTS, dict.fromkeys(CONTRACTS, binding), own="planner")
    with pytest.raises(TypeError):
        apps.planner.tools.plan_week()

    async def main():
        async with app.router.lifespan_context(app):
            await apps.approvals.tools.request(
                calls=[apps.reports.tools.send_digest.prepare(channel="C1")],
                then={"own": apps.planner.tools.plan_week.prepare()},
            )
            with pytest.raises(ValueError, match="takes no file"):
                await apps.approvals.tools.request(
                    calls=[apps.reports.tools.send_digest.prepare(body=File(b"x"))]
                )

    asyncio.run(main())
    assert received == [
        {
            "calls": [
                {
                    "app": "reports",
                    "name": "send_digest",
                    "arguments": {"channel": "C1"},
                }
            ],
            "then": {"own": {"app": "planner", "name": "plan_week", "arguments": {}}},
        }
    ]
