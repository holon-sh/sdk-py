import pytest
from generated import index
from helpers import asgi_binding, asynchronous
from mcp.server.lowlevel import Server
from mcp.types import CLIENT_CAPABILITIES_META_KEY, INVALID_PARAMS

from holon.client import Link

TASKS = "io.modelcontextprotocol/tasks"
ID = "786512e2-9e0d-44bd-8f29-789f320fe840"
SHIPPED = {
    "content": [{"type": "text", "text": "Shipped large."}],
    "structuredContent": {"shipped": "large"},
}
RETURNED = {"resultType": "complete", "isError": False, **SHIPPED}
ASKED = {
    "q": {
        "method": "elicitation/create",
        "params": {
            "mode": "form",
            "message": "Which size?",
            "requestedSchema": {"type": "object", "properties": {}},
        },
    }
}
QUESTION = {"inputRequests": ASKED, "requestState": "asked"}
ANSWER = {"q": {"action": "accept", "content": {"size": "large"}}}
UNKNOWN = {"code": INVALID_PARAMS, "message": "Failed to retrieve task: Task not found"}
CALLED = {"name": "ship", "arguments": {"id": "A-1"}}
NAMED = {"taskId": ID}


def task(status, **fields):
    return {
        "taskId": ID,
        "status": status,
        "createdAt": "2026-11-26T15:04:05Z",
        "lastUpdatedAt": "2026-11-26T15:11:42Z",
        "ttlMs": 7200000,
        "pollIntervalMs": 2000,
        **fields,
    }


def shape(outcome):
    return outcome and (
        type(outcome).__name__,
        outcome.model_dump(by_alias=True, exclude_none=True),
    )


def get(orders):
    return orders.tasks.get(ID)


def start(orders):
    return orders.tasks.start("ship", {"id": "A-1"})


CASES = {
    "an ordinary call declares nothing and gets the direct answer": (
        lambda orders: orders.tools.call("ship", {"id": "A-1"}),
        {"resultType": "complete", **SHIPPED},
        ("CallToolResult", RETURNED),
        ("tools/call", "ship", False, CALLED),
    ),
    "tasks.start declares tasks and returns the task unchanged": (
        start,
        {**task("working"), "resultType": "task"},
        ("CreateTaskResult", {**task("working"), "resultType": "task"}),
        ("tools/call", "ship", True, CALLED),
    ),
    "tasks.start returns a direct answer unchanged": (
        start,
        {"resultType": "complete", **SHIPPED},
        ("CallToolResult", RETURNED),
        ("tools/call", "ship", True, CALLED),
    ),
    "tasks.start returns a question sent beside content as the question": (
        start,
        {"resultType": "input_required", "content": [], **QUESTION},
        ("InputRequiredResult", {"resultType": "input_required", **QUESTION}),
        ("tools/call", "ship", True, CALLED),
    ),
    "tasks.get returns a working task": (
        get,
        {"resultType": "complete", **task("working", statusMessage="Round 1")},
        ("WorkingTask", task("working", statusMessage="Round 1")),
        ("tasks/get", ID, True, NAMED),
    ),
    "tasks.get returns a task's questions": (
        get,
        {"resultType": "complete", **task("input_required", inputRequests=ASKED)},
        ("InputRequiredTask", task("input_required", inputRequests=ASKED)),
        ("tasks/get", ID, True, NAMED),
    ),
    "tasks.get returns a completed task's result": (
        get,
        {"resultType": "complete", **task("completed", result=SHIPPED)},
        ("CompletedTask", task("completed", result=RETURNED)),
        ("tasks/get", ID, True, NAMED),
    ),
    "tasks.get returns a failed task's error": (
        get,
        {"resultType": "complete", **task("failed", error=UNKNOWN)},
        ("FailedTask", task("failed", error=UNKNOWN)),
        ("tasks/get", ID, True, NAMED),
    ),
    "tasks.get returns a cancelled task": (
        get,
        {"resultType": "complete", **task("cancelled")},
        ("CancelledTask", task("cancelled")),
        ("tasks/get", ID, True, NAMED),
    ),
    "tasks.update sends the answers": (
        lambda orders: orders.tasks.update(ID, ANSWER),
        {"resultType": "complete"},
        None,
        ("tasks/update", ID, True, {**NAMED, "inputResponses": ANSWER}),
    ),
    "tasks.cancel sends the cancel": (
        lambda orders: orders.tasks.cancel(ID),
        {"resultType": "complete"},
        None,
        ("tasks/cancel", ID, True, NAMED),
    ),
}


@pytest.mark.parametrize("act, reply, expected, sent", CASES.values(), ids=CASES.keys())
@asynchronous
async def test_each_call_sends_one_request_and_returns_the_answer_unchanged(
    act, reply, expected, sent
):
    log = []

    async def answer(ctx, call_next):
        params = dict(ctx.params)
        meta = params.pop("_meta")[CLIENT_CAPABILITIES_META_KEY]
        declared = TASKS in meta.get("extensions", {})
        log.append((ctx.method, ctx.request.headers.get("mcp-name"), declared, params))
        return reply

    server = Server("orders")
    server.middleware.insert(0, answer)
    app = server.streamable_http_app(stateless_http=True, json_response=True)
    link = Link({"name": "checkout", "version": "1"}, {"orders": asgi_binding(app)})
    ship = {"name": "ship", "inputSchema": {"type": "object"}}
    apps = index(link, {"orders": [ship]})
    async with app.router.lifespan_context(app):
        outcome = await act(apps.orders)

    assert shape(outcome) == expected
    assert log == [sent]
