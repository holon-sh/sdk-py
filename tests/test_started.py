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

import holon.client as hc
from holon.app import App, ToolError


class Export(TypedDict):
    url: str


def reports():
    app = App("com.example/reports", version="1", description="Reports")
    app.began, app.go, app.tidied = asyncio.Event(), asyncio.Event(), asyncio.Event()
    app.log = []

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
async def test_started_task_lifecycle_cancellation_refusals_and_holon_routing(
    monkeypatch,
):
    app = reports()
    async with behind_holon(monkeypatch, reports=app) as (apps, holon):
        monkeypatch.setenv("REPORTS_MCP_TOKEN", "for the app itself")
        # Holon-routed calls work via HOLON_APPS_URL even without <NAME>_MCP_URL.
        with monkeypatch.context() as env:
            env.delenv("REPORTS_MCP_URL")
            ada = apps.act_as("ada")
            run = await hc.start(ada.reports.export_orders, store="sf")
            sent = holon.seen[-1][2]
            assert sent["x-holon-subject"] == "ada" and "authorization" not in sent
            assert await run.status() == hc.Working(None)
            assert await apps.reports.tasks.get(run.id)
            assert await apps.reports.events.list() == []
            later = hc.task(apps.reports.export_orders, run.id)
            assert later == run
            waiting = asyncio.create_task(later.result())
            app.go.set()
            sf = {"url": "https://files.test/sf"}
            assert await waiting == sf and await run.status() == hc.Done(sf)
            with pytest.raises(RuntimeError, match="REPORTS_MCP_URL"):
                await apps.reports.export_orders(store="la")
        la = await apps.reports.export_orders(store="la")
        assert la == {"url": "https://files.test/la"}

        # Repeat cancel does not cut cleanup short.
        app.began.clear()
        app.go.clear()
        run = await hc.start(apps.reports.export_orders, store="nyc")
        await app.began.wait()
        await run.cancel()
        await run.cancel()
        assert await run.status() == hc.Working(None) and app.log[-1] == "stopping nyc"
        app.tidied.set()
        with pytest.raises(hc.TaskCancelled, match="reports.export_orders"):
            await run.result()

        for store, msg in (("none", "No such store"), ("late", "The store closed")):
            run = await hc.start(apps.reports.export_orders, store=store)
            app.go.set()
            with pytest.raises(hc.ToolCallError, match=msg):
                await run.result()
        gone = hc.task(apps.reports.export_orders, "unknown")
        for ask in (gone.status, gone.result, gone.cancel):
            with pytest.raises(hc.TaskGone, match="Task not found"):
                await ask()
    assert app.log == ["exported sf", "exported la", "stopping nyc", "stopped nyc"]
    methods = {(m, n) for m, n, _ in holon.seen}
    assert methods == {
        (m, "reports")
        for m in ("tools/call", "tasks/get", "tasks/cancel", "events/list")
    }


@asynchronous
async def test_what_is_not_a_task_is_not_started_and_does_not_run(monkeypatch):
    app = reports()
    async with behind_holon(monkeypatch, reports=app) as (apps, _):
        with pytest.raises(TypeError, match="not declared with task=True"):
            await hc.start(apps.reports.pack, store="sf")

        module = generated({"name": "export_orders", "inputSchema": {"type": "object"}})
        own = type("Client", (hc.Own, module), {})("reports", module)
        with pytest.raises(TypeError, match=r"reports.export_orders is this app's own"):
            hc.task(own.export_orders, ID)
        with pytest.raises(TypeError, match="is not a method of a client"):
            hc.task(told, ID)

        # Contract is older than the app, which has since dropped the mark.
        marks = apps.reports._peer.annotations["pack"]
        marks["sh.holon/fn"] = {"effect": "write", "task": True}
        with pytest.raises(hc.NotATask, match="reports.pack"):
            await hc.start(apps.reports.pack, store="sf")

        monkeypatch.delenv("HOLON_APPS_URL")
        with pytest.raises(hc.NotATask, match="Only Holon starts tasks"):
            await hc.start(apps.reports.export_orders, store="sf")
        with pytest.raises(MCPError, match="not found"):
            await apps.reports.tasks.cancel("unknown")
    assert app.log == []


ID, FAILURE = "signed.task.id", "It broke."


def told(status, **more):
    at = "2026-12-25T19:00:00Z"
    held = {"taskId": ID, "createdAt": at, "lastUpdatedAt": at, "ttlMs": 3600000}
    meta = {"resultType": "complete", "status": status, "pollIntervalMs": 1}
    return {**held, **meta, **more}


def failed(code, **data):
    return told("failed", error={"code": code, "message": FAILURE, "data": data})


Q = {
    "method": "elicitation/create",
    "params": {"message": "Sure?", "requestedSchema": {"type": "object"}},
}
ENDINGS = {
    "interrupted": (failed(-32603, reason="interrupted"), hc.TaskInterrupted),
    "timed out": (failed(-32603, reason="timed_out"), hc.TaskTimedOut),
    "too large": (failed(-32025, limit="result"), hc.TaskLimitError),
    "refused by the app": (failed(-32603, reason="refused", status=403), MCPError),
    "an error of the app": (failed(-32002), MCPError),
    "a question": (told("input_required", inputRequests={"q": Q}), hc.ToolCallError),
    "invalid output": (
        told("completed", result={"content": [], "structuredContent": {"url": 1}}),
        ValueError,
    ),
}


def scripted(*replies):
    left = list(replies)

    async def reply(ctx, call_next):
        ans = left.pop(0)
        if isinstance(ans, Exception):
            raise ans
        return ans

    server = Server("holon")
    server.middleware.insert(0, reply)
    app = server.streamable_http_app(stateless_http=True, json_response=True)
    link = hc.Link({"name": "caller", "version": "1"}, {"reports": asgi_binding(app)})
    out = {
        "type": "object",
        "properties": {"url": {"type": "string"}},
        "required": ["url"],
    }
    export = {
        "name": "export_orders",
        "inputSchema": {"type": "object"},
        "outputSchema": out,
        "annotations": {"sh.holon/fn": {"effect": "write", "task": True}},
    }
    return app.router.lifespan_context(app), index(link, {"reports": [export]}).reports


@pytest.mark.parametrize("ending, raised", ENDINGS.values(), ids=ENDINGS)
@asynchronous
async def test_each_way_a_task_can_end_has_its_own_error(ending, raised):
    serving, reports = scripted(told("working", statusMessage="Half way"), ending)
    async with serving:
        run = hc.task(reports.export_orders, ID)
        assert await run.status() == hc.Working("Half way")
        with pytest.raises(raised) as error:
            await run.result()
    assert type(error.value) is raised
    if raised is hc.TaskLimitError:
        assert error.value.limit == "result"
    if raised is MCPError:
        assert error.value.error.model_dump() == ending["error"]


@asynchronous
async def test_task_start_limit_retries_and_poll_interval(monkeypatch):
    monkeypatch.setattr(random, "uniform", lambda *_: 0)
    done = told("completed", result={"content": [], "structuredContent": {"url": "u"}})
    restarting = [MCPError(INTERNAL_ERROR, "Restarting")] * 3
    sleeps = []

    async def record_sleep(seconds):
        sleeps.append(seconds)

    serving, reports = scripted(
        MCPError(-32025, FAILURE, {"limit": "tasks"}),
        *restarting,
        told("working", pollIntervalMs=0),
        told("working", pollIntervalMs=250),
        *restarting,
        done,
        *[MCPError(INTERNAL_ERROR, "Down")] * 11,
    )
    async with serving:
        with pytest.raises(hc.TaskLimitError) as limited:
            await hc.start(reports.export_orders)
        assert limited.value.limit == "tasks"
        with monkeypatch.context() as env:
            env.setattr(asyncio, "sleep", record_sleep)
            assert await hc.task(reports.export_orders, ID).result() == {"url": "u"}
            with pytest.raises(MCPError, match="Down"):
                await hc.task(reports.export_orders, ID).result()
    assert sleeps[:8] == [0, 0, 0, 1.0, 0.25, 0, 0, 0]
