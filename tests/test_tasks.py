import pytest
from generated import index
from helpers import asgi_binding, asynchronous
from mcp.server.lowlevel import Server
from mcp.types import CLIENT_CAPABILITIES_META_KEY, INVALID_PARAMS

from holon.client import Link

TASKS, ID = "io.modelcontextprotocol/tasks", "786512e2-9e0d-44bd-8f29-789f320fe840"
SHIPPED = {"content": [{"type": "text", "text": "Ok"}], "structuredContent": {"ok": 1}}
RETURNED = {"resultType": "complete", "isError": False, **SHIPPED}
PROMPT = {"mode": "form", "message": "Size?", "requestedSchema": {"type": "object"}}
ASKED = {"q": {"method": "elicitation/create", "params": PROMPT}}
QUESTION = {"inputRequests": ASKED, "requestState": "asked"}
ANSWER = {"q": {"action": "accept", "content": {"size": "large"}}}
UNKNOWN = {"code": INVALID_PARAMS, "message": "Task not found"}
CALLED, NAMED = {"name": "ship", "arguments": {"id": "A-1"}}, {"taskId": ID}
DONE = {"resultType": "complete"}


def task(status, **fields):
    at = "2026-11-26T15:04:05Z"
    base = {"taskId": ID, "createdAt": at, "lastUpdatedAt": at, "ttlMs": 7200000}
    return {**base, "status": status, "pollIntervalMs": 2000, **fields}


WORKING = {**task("working"), "resultType": "task"}
ASKING = {"resultType": "input_required", **QUESTION}
CALL_IN = ("tools/call", "ship", True, CALLED)
GET_IN = ("tasks/get", ID, True, NAMED)
ACTIONS = {
    "call": lambda o: o.tools.call("ship", {"id": "A-1"}),
    "start": lambda o: o.tasks.start("ship", {"id": "A-1"}),
    "get": lambda o: o.tasks.get(ID),
    "update": lambda o: o.tasks.update(ID, ANSWER),
    "cancel": lambda o: o.tasks.cancel(ID),
}
GET_CASES = [
    ("working", "WorkingTask", {"statusMessage": "Round 1"}, None),
    ("input_required", "InputRequiredTask", {"inputRequests": ASKED}, None),
    ("completed", "CompletedTask", {"result": SHIPPED}, {"result": RETURNED}),
    ("failed", "FailedTask", {"error": UNKNOWN}, None),
    ("cancelled", "CancelledTask", {}, None),
]
CASES = {
    "tools.call": (
        "call",
        {**DONE, **SHIPPED},
        ("CallToolResult", RETURNED),
        ("tools/call", "ship", False, CALLED),
    ),
    "start/task": ("start", WORKING, ("CreateTaskResult", WORKING), CALL_IN),
    "start/done": (
        "start",
        {**DONE, **SHIPPED},
        ("CallToolResult", RETURNED),
        CALL_IN,
    ),
    "start/ask": (
        "start",
        {"content": [], **ASKING},
        ("InputRequiredResult", ASKING),
        CALL_IN,
    ),
    **{
        f"get/{st}": (
            "get",
            {**DONE, **task(st, **w)},
            (k, task(st, **(w if o is None else o))),
            GET_IN,
        )
        for st, k, w, o in GET_CASES
    },
    "update": (
        "update",
        DONE,
        None,
        ("tasks/update", ID, True, {**NAMED, "inputResponses": ANSWER}),
    ),
    "cancel": ("cancel", DONE, None, ("tasks/cancel", ID, True, NAMED)),
}


@pytest.mark.parametrize("op, reply, expected, sent", CASES.values(), ids=CASES)
@asynchronous
async def test_each_call_sends_one_request_and_returns_the_answer_unchanged(
    op, reply, expected, sent
):
    log = []

    async def answer(ctx, call_next):
        params = dict(ctx.params)
        caps = params.pop("_meta")[CLIENT_CAPABILITIES_META_KEY]
        ext = TASKS in caps.get("extensions", {})
        log.append((ctx.method, ctx.request.headers.get("mcp-name"), ext, params))
        return reply

    server = Server("orders")
    server.middleware.insert(0, answer)
    app = server.streamable_http_app(stateless_http=True, json_response=True)
    link = Link({"name": "checkout", "version": "1"}, {"orders": asgi_binding(app)})
    ship = {"name": "ship", "inputSchema": {"type": "object"}}
    apps = index(link, {"orders": [ship]})
    async with app.router.lifespan_context(app):
        outcome = await ACTIONS[op](apps.orders)
    dumped = outcome and outcome.model_dump(by_alias=True, exclude_none=True)
    assert (outcome and (type(outcome).__name__, dumped)) == expected
    assert log == [sent]
