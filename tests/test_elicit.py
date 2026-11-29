import asyncio
from typing import Annotated

import httpx2
import pytest
from mcp.server import MCPServer
from mcp.server.mcpserver import Elicit, Resolve
from mcp.types import (
    CallToolResult,
    ElicitRequest,
    ElicitRequestFormParams,
    ElicitResult,
    InputRequiredResult,
)
from pydantic import BaseModel

from holon.client import Apps, ToolCallError

QUESTION = "Which size should I ship?"
APPROVAL = "Allow checkout to use refund?"
ID_ONLY = {
    "type": "object",
    "properties": {"id": {"type": "string"}},
    "required": ["id"],
}
CONTRACT = {
    "tools": [
        {
            "name": "ship",
            "inputSchema": ID_ONLY,
            "outputSchema": {
                "type": "object",
                "properties": {"shipped": {"type": "string"}},
                "required": ["shipped"],
            },
        },
        {"name": "nag", "inputSchema": ID_ONLY},
        {
            "name": "refund",
            "inputSchema": ID_ONLY,
            "outputSchema": {
                "type": "object",
                "properties": {"approved": {"type": "string"}},
                "required": ["approved"],
            },
        },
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
                "message": APPROVAL,
                "requestedSchema": {"type": "object", "properties": {}},
            },
        }
    },
    "requestState": "asked",
}


class Choice(BaseModel):
    size: str


class Shipped(BaseModel):
    shipped: str


def ask_size() -> Elicit[Choice]:
    return Elicit(QUESTION, Choice)


async def refund(ctx, call_next):
    if ctx.method != "tools/call" or ctx.params["name"] != "refund":
        return await call_next(ctx)
    answer = (ctx.params.get("inputResponses") or {}).get("choice")
    if ctx.params.get("requestState") != "asked" or answer is None:
        return ASKED
    return {
        "resultType": "complete",
        "content": [],
        "structuredContent": {"approved": answer["content"]["choice"]},
    }


def exercise(body):
    async def run():
        server = MCPServer("orders")
        server.middleware.insert(0, refund)

        @server.tool()
        async def ship(
            id: str, choice: Annotated[Choice, Resolve(ask_size)]
        ) -> Shipped:
            return Shipped(shipped=choice.size)

        @server.tool()
        async def nag(id: str) -> CallToolResult | InputRequiredResult:
            form = ElicitRequestFormParams(
                message=QUESTION,
                requested_schema={"type": "object", "properties": {}},
            )
            return InputRequiredResult(input_requests={"q": ElicitRequest(params=form)})

        app = server.streamable_http_app(stateless_http=True)

        def http_client():
            return httpx2.AsyncClient(transport=httpx2.ASGITransport(app=app))

        apps = Apps(
            {"name": "checkout", "version": "1", "requires": {}},
            {"orders": CONTRACT},
            {
                "orders": {
                    "endpoint": "http://127.0.0.1:8000/mcp",
                    "http_client": http_client,
                }
            },
        )
        async with app.router.lifespan_context(app):
            await body(apps.orders)

    asyncio.run(asyncio.wait_for(run(), timeout=15))


def test_elicit_answers_in_place_and_the_call_returns_typed_output():
    asked = []

    async def elicit(params):
        asked.append(params.message)
        return ElicitResult(action="accept", content={"choice": "ALLOW_ONCE"})

    async def body(orders):
        assert await orders.tools.refund({"elicit": elicit}, id="A-1") == {
            "approved": "ALLOW_ONCE"
        }

    exercise(body)
    assert asked == [APPROVAL]


def test_a_server_that_keeps_asking_stops_and_the_call_raises():
    async def elicit(params):
        return ElicitResult(action="decline")

    async def body(orders):
        with pytest.raises(ToolCallError):
            await orders.tools.nag({"elicit": elicit}, id="A-1")

    exercise(body)


def test_without_elicit_the_question_reaches_the_caller_who_continues():
    async def body(orders):
        with pytest.raises(ToolCallError) as error:
            await orders.tools.ship(id="A-1")
        result = error.value.result
        [key] = result.input_requests
        answer = ElicitResult(action="accept", content={"size": "small"})
        continued = await orders.call_tool(
            "ship",
            {"input_responses": {key: answer}, "request_state": result.request_state},
            id="A-1",
        )
        assert continued.structured_content == {"shipped": "small"}

    exercise(body)


def test_an_error_while_answering_reaches_the_caller_unwrapped():
    async def elicit(params):
        raise LookupError("no answer")

    async def body(orders):
        with pytest.raises(LookupError, match="no answer"):
            await orders.tools.ship({"elicit": elicit}, id="A-1")

    exercise(body)
