from contextlib import asynccontextmanager

import pytest
from generated import generated
from helpers import asgi_binding, asynchronous
from mcp.server.lowlevel import Server
from mcp.types import ElicitResult

from holon.client import App, ToolCallError

QUESTION = "Allow checkout to use refund?"
REFUND = {
    "name": "refund",
    "inputSchema": {"type": "object"},
    "outputSchema": {
        "type": "object",
        "properties": {"approved": {"type": "string"}},
        "required": ["approved"],
    },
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


@asynccontextmanager
async def orders_app():
    server = Server("orders")
    server.middleware.insert(0, refund)
    app = server.streamable_http_app(stateless_http=True, json_response=True)
    orders = App(
        {"name": "checkout", "version": "1"},
        "orders",
        generated(REFUND),
        {"orders": asgi_binding(app)},
    )
    async with app.router.lifespan_context(app):
        yield orders


@asynchronous
async def test_elicit_answers_in_place_and_the_call_returns_typed_output():
    asked = []

    async def elicit(params):
        asked.append(params.message)
        return ElicitResult(action="accept", content={"choice": "ALLOW_ONCE"})

    async with orders_app() as orders:
        assert await orders.using({"elicit": elicit}).refund() == {
            "approved": "ALLOW_ONCE"
        }
    assert asked == [QUESTION]


@asynchronous
async def test_a_server_that_keeps_asking_stops_and_the_call_raises():
    async def elicit(params):
        return ElicitResult(action="decline")

    async with orders_app() as orders:
        with pytest.raises(ToolCallError):
            await orders.using({"elicit": elicit}).refund()


@asynchronous
async def test_without_elicit_the_question_reaches_the_caller_who_continues():
    async with orders_app() as orders:
        with pytest.raises(ToolCallError) as error:
            await orders.tools.refund()
        result = error.value.result
        [key] = result.input_requests
        answer = ElicitResult(action="accept", content={"choice": "ALLOW_ONCE"})
        continued = await orders.call_tool(
            orders.Tools.refund,
            {"input_responses": {key: answer}, "request_state": result.request_state},
        )
        assert continued.structured_content == {"approved": "ALLOW_ONCE"}
