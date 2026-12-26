"""Tasks: a function declared with ``task=True``, and what starts it from another app."""

import asyncio
import random

import pytest
from generated import generated, index
from helpers import asgi_binding, asynchronous, behind_holon
from mcp import Client
from mcp.server.lowlevel import Server
from mcp.shared.exceptions import MCPError
from mcp.types import INTERNAL_ERROR, ElicitResult
from typing_extensions import TypedDict

from holon.app import App, Question, ToolError
from holon.client import (
    Done,
    Link,
    NotATask,
    Own,
    TaskCancelled,
    TaskGone,
    TaskInterrupted,
    TaskLimitError,
    TaskTimedOut,
    ToolCallError,
    Working,
    start,
    task,
)


class Export(TypedDict):
    url: str


def reports():
    app = App("com.example/reports", version="1", description="Reports")
    app.began, app.go, app.log = asyncio.Event(), asyncio.Event(), []
    app.tidied = asyncio.Event()

    @app.fn.write(destructive=False, task=True)
    async def export_orders(store: str) -> Export:
        """Export a store's orders."""
        if store == "none":
            raise ToolError("No such store.")
        app.began.set()
        try:
            await app.go.wait()
        except asyncio.CancelledError:
            app.log.append(f"stopping {store}")
            await app.tidied.wait()
            app.log.append(f"stopped {store}")
            raise
        if store == "late":
            raise ToolError("The store closed.")
        app.log.append(f"exported {store}")
        return {"url": f"https://files.test/{store}"}

    @app.fn.write(destructive=False)
    async def pack(store: str) -> Export:
        """Pack."""
        app.log.append("packed")
        return {"url": ""}

    @app.fn.write(task=True, confirm=lambda ctx, store: Question(f"Clear {store}?"))
    async def clear(store: str) -> None:
        """Clear a store's orders."""
        app.log.append(f"cleared {store}")

    return app


@asynchronous
async def test_a_started_task_is_found_again_by_its_id_and_gives_its_value(monkeypatch):
    app = reports()
    async with behind_holon(monkeypatch, reports=app) as (apps, holon):
        monkeypatch.setenv("REPORTS_MCP_TOKEN", "for the app itself")
        ada = apps.act_as("ada")
        run = await start(ada.reports.export_orders, store="sf")
        sent = holon.seen[-1][2]
        assert sent["x-holon-subject"] == "ada"
        assert "authorization" not in sent
        assert await run.status() == Working(None)
        later = task(apps.reports.export_orders, run.id)
        assert later == run
        waiting = asyncio.create_task(later.result())
        app.go.set()
        assert await waiting == {"url": "https://files.test/sf"}
        assert await run.status() == Done({"url": "https://files.test/sf"})
        assert await apps.reports.export_orders(store="la") == {
            "url": "https://files.test/la"
        }
    assert app.log == ["exported sf", "exported la"]
    assert {(method, name) for method, name, _ in holon.seen} == {
        ("tools/call", "reports"),
        ("tasks/get", "reports"),
    }


@asynchronous
async def test_a_task_ends_as_cancelled_once_its_function_has_returned(monkeypatch):
    app = reports()
    async with behind_holon(monkeypatch, reports=app) as (apps, _):
        run = await start(apps.reports.export_orders, store="sf")
        await app.began.wait()
        await run.cancel()
        # The function awaits what it cleans up, and cancelling it again does not cut that short.
        await run.cancel()
        assert await run.status() == Working(None)
        assert app.log == ["stopping sf"]
        app.tidied.set()
        with pytest.raises(TaskCancelled, match="reports.export_orders"):
            await run.result()
    assert app.log == ["stopping sf", "stopped sf"]


@asynchronous
async def test_a_refusal_is_raised_by_the_task_it_ends(monkeypatch):
    app = reports()
    async with behind_holon(monkeypatch, reports=app) as (apps, _):
        run = await start(apps.reports.export_orders, store="none")
        with pytest.raises(ToolCallError, match="No such store"):
            await run.result()
        run = await start(apps.reports.export_orders, store="late")
        app.go.set()
        with pytest.raises(ToolCallError, match="The store closed"):
            await run.result()
        gone = task(apps.reports.export_orders, "unknown")
        for ask in (gone.status, gone.result, gone.cancel):
            with pytest.raises(TaskGone, match="Task not found"):
                await ask()


@asynchronous
async def test_a_start_that_its_function_does_not_begin_raises_as_a_call_does(
    monkeypatch,
):
    app = reports()
    async with behind_holon(monkeypatch, reports=app) as (apps, holon):
        with pytest.raises(ToolCallError, match="store"):
            await start(apps.reports.export_orders, store=3)
        with pytest.raises(ToolCallError, match="asks its caller to confirm first"):
            await start(apps.reports.clear, store="sf")
        assert holon.tasks == {}
    assert app.log == []


@asynchronous
async def test_a_task_begins_once_its_caller_has_confirmed():
    app, told = reports(), []

    async def tell(notice):
        told.append((notice.params.progress_token, notice.params.meta, *app.log))

    for action, text, begins in [
        ("decline", "clear was not confirmed, so it did nothing.", []),
        ("accept", "null", [("run-1", {"sh.holon/began": True})]),
    ]:

        async def answer(ctx, params, action=action):
            return ElicitResult(action=action)

        async with Client(
            app.server, message_handler=tell, elicitation_callback=answer
        ) as client:
            arguments, meta = {"store": "sf"}, {"sh.holon/run": "run-1"}
            result = await client.call_tool("clear", arguments, meta=meta)
        assert result.content[0].text == text
        assert told == begins
    assert app.log == ["cleared sf"]


@asynchronous
async def test_what_is_not_a_task_is_not_started_and_does_not_run(monkeypatch):
    app = reports()
    async with behind_holon(monkeypatch, reports=app) as (apps, _):
        with pytest.raises(TypeError, match="not declared with task=True"):
            await start(apps.reports.pack, store="sf")

        # The contract is older than the app, which has since dropped the mark.
        marks = apps.reports._peer.annotations["pack"]
        marks["sh.holon/fn"] = {"effect": "write", "task": True}
        with pytest.raises(NotATask, match="reports.pack"):
            await start(apps.reports.pack, store="sf")

        # With no Holon in front, the app itself refuses.
        monkeypatch.delenv("HOLON_APPS_URL")
        with pytest.raises(NotATask, match="Only Holon starts tasks"):
            await start(apps.reports.export_orders, store="sf")
        with pytest.raises(MCPError, match="not found"):
            await apps.reports.tasks.cancel("unknown")
    assert app.log == []


ID = "signed.task.id"
FAILURE = "It broke."


def told(status, **more):
    at = "2026-12-25T19:00:00Z"
    held = {"taskId": ID, "createdAt": at, "lastUpdatedAt": at, "ttlMs": 3600000}
    answer = {**held, "status": status, "pollIntervalMs": 1, **more}
    return {"resultType": "complete", **answer}


def failed(code, **data):
    return told("failed", error={"code": code, "message": FAILURE, "data": data})


QUESTION = {
    "method": "elicitation/create",
    "params": {"message": "Sure?", "requestedSchema": {"type": "object"}},
}
ENDINGS = {
    "interrupted": (failed(-32603, reason="interrupted"), TaskInterrupted),
    "timed out": (failed(-32603, reason="timed_out"), TaskTimedOut),
    "too large": (failed(-32025, limit="result"), TaskLimitError),
    "refused by the app": (failed(-32603, reason="refused", status=403), MCPError),
    "an error of the app": (failed(-32002), MCPError),
    "a question": (
        told("input_required", inputRequests={"q": QUESTION}),
        ToolCallError,
    ),
    "an answer that the contract does not allow": (
        told("completed", result={"content": [], "structuredContent": {"url": 1}}),
        ValueError,
    ),
}


def scripted(*replies):
    """An app's client whose server answers each request with the next of ``replies``."""
    left = list(replies)

    async def reply(ctx, call_next):
        answer = left.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    server = Server("holon")
    server.middleware.insert(0, reply)
    app = server.streamable_http_app(stateless_http=True, json_response=True)
    link = Link({"name": "caller", "version": "1"}, {"reports": asgi_binding(app)})
    export = {
        "name": "export_orders",
        "inputSchema": {"type": "object"},
        "outputSchema": {
            "type": "object",
            "properties": {"url": {"type": "string"}},
            "required": ["url"],
        },
        "annotations": {"sh.holon/fn": {"effect": "write", "task": True}},
    }
    return app.router.lifespan_context(app), index(link, {"reports": [export]}).reports


@pytest.mark.parametrize("ending, raised", ENDINGS.values(), ids=ENDINGS.keys())
@asynchronous
async def test_each_way_a_task_can_end_has_its_own_error(ending, raised):
    serving, reports = scripted(told("working", statusMessage="Half way"), ending)
    async with serving:
        run = task(reports.export_orders, ID)
        assert await run.status() == Working("Half way")
        with pytest.raises(raised) as error:
            await run.result()
    assert type(error.value) is raised
    if raised is TaskLimitError:
        assert error.value.limit == "result"
    if raised is MCPError:
        assert error.value.error.model_dump() == ending["error"]


@asynchronous
async def test_a_start_that_finds_too_many_running_is_refused():
    serving, reports = scripted(MCPError(-32025, FAILURE, {"limit": "tasks"}))
    async with serving:
        with pytest.raises(TaskLimitError) as error:
            await start(reports.export_orders)
    assert error.value.limit == "tasks"


@asynchronous
async def test_waiting_goes_on_while_the_task_is_out_of_reach(monkeypatch):
    monkeypatch.setattr(random, "uniform", lambda *_: 0)
    result = {"content": [], "structuredContent": {"url": "u"}}
    unreachable = [MCPError(INTERNAL_ERROR, "Restarting")] * 3
    done = told("completed", result=result)
    serving, reports = scripted(*unreachable, told("working"), *unreachable, done)
    async with serving:
        assert await task(reports.export_orders, ID).result() == {"url": "u"}

    serving, reports = scripted(*[MCPError(INTERNAL_ERROR, "Down")] * 11)
    async with serving:
        with pytest.raises(MCPError, match="Down"):
            await task(reports.export_orders, ID).result()


def test_only_a_function_of_another_app_is_started():
    listed = {"name": "export_orders", "inputSchema": {"type": "object"}}
    module = generated(listed)
    own = type("Client", (Own, module), {})("reports", module)
    with pytest.raises(TypeError, match=r"reports.export_orders is this app's own"):
        task(own.export_orders, ID)
    with pytest.raises(TypeError, match="is not a method of a client"):
        task(told, ID)
