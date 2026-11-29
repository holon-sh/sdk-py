import asyncio

import httpx2
import pytest
from mcp.server.lowlevel import Server
from mcp.types import ElicitResult

from holon.client import Apps, ToolCallError

QUESTION = "Allow checkout to use refund?"
CONTRACT = {
    "tools": [
        {
            "name": "refund",
            "inputSchema": {"type": "object"},
            "outputSchema": {
                "type": "object",
                "properties": {"approved": {"type": "string"}},
                "required": ["approved"],
            },
        }
    ]
}
ASKED = {
    "resultType": "input_required",
    "content": [],
    "inputRequests": {
        "choice": {
            "method": "elicitation/create",
            "params": {
                "mode": "form",
                "message": QUESTION,
                "requestedSchema": {"type": "object", "properties": {}},
            },
        }
    },
    "requestState": "asked",
}


async def refund(ctx, call_next):
    answer = (ctx.params.get("inputResponses") or {}).get("choice", {})
    if ctx.params.get("requestState") != "asked" or answer.get("action") != "accept":
        return ASKED
    return {
        "resultType": "complete",
        "content": [],
        "structuredContent": {"approved": answer["content"]["choice"]},
    }


def exercise(body):
    server = Server("orders")
    server.middleware.insert(0, refund)
    app = server.streamable_http_app(stateless_http=True, json_response=True)
    apps = Apps(
        {"name": "checkout", "version": "1", "requires": {}},
        {"orders": CONTRACT},
        {
            "orders": {
                "endpoint": "http://127.0.0.1:8000/mcp",
                "http_client": lambda: httpx2.AsyncClient(
                    transport=httpx2.ASGITransport(app=app)
                ),
            }
        },
    )

    async def run():
        async with app.router.lifespan_context(app):
            await body(apps.orders)

    asyncio.run(asyncio.wait_for(run(), timeout=15))


def test_elicit_answers_in_place_and_the_call_returns_typed_output():
    asked = []

    async def elicit(params):
        asked.append(params.message)
        return ElicitResult(action="accept", content={"choice": "ALLOW_ONCE"})

    async def body(orders):
        assert await orders.tools.refund({"elicit": elicit}) == {
            "approved": "ALLOW_ONCE"
        }

    exercise(body)
    assert asked == [QUESTION]


def test_a_server_that_keeps_asking_stops_and_the_call_raises():
    async def elicit(params):
        return ElicitResult(action="decline")

    async def body(orders):
        with pytest.raises(ToolCallError):
            await orders.tools.refund({"elicit": elicit})

    exercise(body)


def test_without_elicit_the_question_reaches_the_caller_who_continues():
    async def body(orders):
        with pytest.raises(ToolCallError) as error:
            await orders.tools.refund()
        result = error.value.result
        [key] = result.input_requests
        answer = ElicitResult(action="accept", content={"choice": "ALLOW_ONCE"})
        continued = await orders.call_tool(
            "refund",
            {"input_responses": {key: answer}, "request_state": result.request_state},
        )
        assert continued.structured_content == {"approved": "ALLOW_ONCE"}

    exercise(body)
