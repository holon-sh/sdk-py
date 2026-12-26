"""Tasks: a function declared with ``task=True``, and what starts it from another app."""

import asyncio
import random

import pytest
from generated import generated, index
from helpers import asgi_binding, asynchronous, behind_holon
from mcp.server.lowlevel import Server
from mcp.shared.exceptions import MCPError
from mcp.types import INTERNAL_ERROR
from typing_extensions import TypedDict

from holon.app import App, ToolError
from holon.client import (
    Done,
    Link,
    NotATask,
    Own,
    TaskEnded,
    TaskLimitError,
    ToolCallError,
    Working,
    start,
    task,
)
from holon.testing import connect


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
        with pytest.raises(TaskEnded, match="reports.export_orders") as ended:
            await run.result()
        assert ended.value.cancelled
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
        for run, why in {"unknown": "Task not found", "": "empty id"}.items():
            gone = task(apps.reports.export_orders, run)
            for ask in (gone.status, gone.result, gone.cancel):
                with pytest.raises(TaskEnded, match=why) as ended:
                    await ask()
                assert not ended.value.cancelled


@asynchronous
async def test_why_a_task_has_no_answer_reaches_the_caller_of_a_function_between(
    monkeypatch,
):
    app = reports()
    shop = App("com.example/shop", version="1", description="Shop")
    async with behind_holon(monkeypatch, reports=app) as (apps, _):

        @shop.fn.read
        async def get_export(run: str) -> str | None:
            """The file of an export, or null while it still runs."""
            state = await task(apps.reports.export_orders, run).status()
            return None if isinstance(state, Working) else state.value["url"]

        run = await start(apps.reports.export_orders, store="sf")
        await run.cancel()
        app.tidied.set()
        with pytest.raises(TaskEnded):
            await run.result()
        whys = {run.id: "the task was cancelled", "unknown": "Task not found"}
        async with connect(shop) as person:
            for run_id, why in whys.items():
                told = await person.tools.call("get_export", {"run": run_id})
                assert told.is_error
                assert f"reports.export_orders: {why}" in told.content[0].text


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


ENDINGS = {
    "cancelled": (told("cancelled"), TaskEnded),
    "interrupted": (failed(-32603, reason="interrupted"), TaskEnded),
    "timed out": (failed(-32603, reason="timed_out"), TaskEnded),
    "too large": (failed(-32603, reason="too_large"), TaskEnded),
    "a reason of a later Holon": (failed(-32603, reason="new"), TaskEnded),
    "an error of the app": (failed(-32002), MCPError),
    "an internal error of the app": (failed(-32603), MCPError),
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
async def test_a_task_without_an_answer_is_ended_and_one_that_failed_raises_as_a_call(
    ending, raised
):
    serving, reports = scripted(told("working", statusMessage="Half way"), ending)
    async with serving:
        run = task(reports.export_orders, ID)
        assert await run.status() == Working("Half way")
        with pytest.raises(raised) as error:
            await run.result()
    assert type(error.value) is raised
    if raised is TaskEnded:
        assert error.value.cancelled == (ending["status"] == "cancelled")
    if raised is MCPError:
        assert error.value.error.model_dump() == ending["error"]


@asynchronous
async def test_a_start_that_finds_too_many_running_is_refused():
    serving, reports = scripted(MCPError(-32025, FAILURE, {"limit": "tasks"}))
    async with serving:
        with pytest.raises(TaskLimitError, match=FAILURE):
            await start(reports.export_orders)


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
