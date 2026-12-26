"""Tasks: a function declared with ``task``, and what starts it from another app."""

import asyncio
import random
import re

import pytest
from generated import generated
from helpers import asynchronous, behind_holon, peer_apps, tool_def
from mcp.shared.exceptions import MCPError
from mcp.types import INTERNAL_ERROR, INVALID_PARAMS, MISSING_REQUIRED_CLIENT_CAPABILITY
from typing_extensions import TypeAliasType, TypedDict

import holon.client as hc
import holon.tasks as ht
from holon.app import App, ToolError
from holon.context import Context
from holon.files import File
from holon.tasks import Completed, Task, Working, start, task
from holon.testing import connect

TASKS = "io.modelcontextprotocol/tasks"


class Export(TypedDict):
    url: str


def reports():
    app = App("com.example/reports", version="1", description="Reports")
    app.jobs = {}
    Exported = TypeAliasType("Exported", Completed[Export])
    States = TypeAliasType("States", Working | Exported | ht.Failed | ht.Cancelled)

    async def export_state(ctx: Context, id: str) -> States | None:
        if id == "locked":
            raise ToolError(f"{ctx.principal.subject} may not see it.")
        return app.jobs.get(id)

    @app.fn.write
    def drop(ctx: Context, id: str) -> None:
        """Drop an export."""
        app.jobs[id] = ht.Cancelled()

    export_task = task(get=export_state, cancel=drop)

    @export_task
    @app.fn.write(destructive=False)
    async def export_orders(store: str) -> str:
        """Export a store's orders."""
        if store == "none":
            raise ToolError("No such store.")
        quick = Completed({"url": "quick"})
        app.jobs[store] = quick if store == "quick" else Working()
        return store

    async def rows(id: str):
        if id == "dropping":
            drop(None, id)
        yield b"a,b"

    def file_state(ctx: Context, id: str) -> Completed[File]:
        return Completed(File(rows(id), name=f"{id}.csv", size=3))

    @export_task
    @app.fn.read
    def audit(store: str) -> str:
        """Audit a store's orders."""
        app.jobs[store] = Working()
        return store

    @task(get=file_state)
    @app.fn.write(confirm=lambda ctx, id: "Print it?")
    def print_orders(id: str) -> str:
        """Print orders."""
        return id

    @app.fn.write(destructive=False)
    async def pack(store: str) -> Export:
        """Pack."""
        return {"url": store}

    app.export_orders, app.print_orders = export_orders, print_orders
    return app


@asynchronous
async def test_a_function_starts_work_that_its_caller_follows_by_its_id(monkeypatch):
    app, heard = reports(), []
    # The functions have the real one already, so this hears only the cancel.
    monkeypatch.setattr(app._changes, "tell", lambda: heard.append("changed"))
    async with behind_holon(monkeypatch, reports=app) as (apps, holon):
        export = apps.reports.export_orders
        run = await start(export, store="são:1")
        assert re.fullmatch(r"export_orders:\d{13}:são:1", run.id)
        assert await run.status() == Working(None)
        app.jobs["são:1"] = Working("Reading orders")
        later = Task(export, run.id)
        assert await later.status() == Working("Reading orders")

        # Leaving the wait leaves the work.
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(later.result(), 0.1)
        app.jobs["são:1"] = Completed({"url": "file"})
        assert await later.result() == {"url": "file"}
        await later.cancel()  # which finds nothing to stop
        assert await later.status() == Completed({"url": "file"})
        assert await export(store="quick") == {"url": "quick"}

        # A read can start work too.
        for function in (export, apps.reports.audit):
            run = await start(function, store="la")
            assert await run.status() == Working(None)
            await run.cancel()
            for ask in (run.status, run.result):
                with pytest.raises(ht.TaskCancelled, match=f"{function.__name__} was"):
                    await ask()
        assert heard == ["changed"] * 2
        with pytest.raises(TypeError, match="app.fn.read alone"):
            hc.watch(apps.reports.audit, store="ny")
    # Tasks go to the app itself.
    assert holon.seen == []


@asynchronous
async def test_what_a_task_does_not_come_to_is_raised(monkeypatch):
    app = reports()
    async with behind_holon(monkeypatch, reports=app) as (apps, _):
        export, pack = apps.reports.export_orders, apps.reports.pack
        with pytest.raises(hc.ToolCallError, match="No such store"):
            await start(export, store="none")
        run = await start(export, store="sf")
        app.jobs["sf"] = ht.Failed("The store closed.")
        for ask in (run.status, run.result):
            with pytest.raises(hc.ToolCallError, match="The store closed"):
                await ask()

        # A crash is logged by the app, and its caller hears where to look.
        app.jobs["sf"] = "done"
        with pytest.raises(MCPError, match="logs have the cause") as crash:
            await run.status()
        assert crash.value.error.code == INTERNAL_ERROR

        began = run.id.removesuffix("sf")
        for bad in (f"{began}la", began, run.id.replace("export_orders", "pack"), "sf"):
            for ask in (Task(export, bad).result, Task(export, bad).cancel):
                with pytest.raises(MCPError, match="Task not found") as gone:
                    await ask()
                assert gone.value.error.code == INVALID_PARAMS

        with pytest.raises(TypeError, match="not declared with task"):
            await start(pack, store="sf")

        module = generated(tool_def("export_orders"))
        own = type("Client", (hc.Own, module), {})("reports", module)
        with pytest.raises(TypeError, match=r"reports.export_orders is this app's own"):
            Task(own.export_orders, ID)
        with pytest.raises(TypeError, match="is not a method of a client"):
            Task(told, ID)

        # Contract is older than the app, which has since dropped the mark.
        marks = apps.reports._peer.annotations["pack"]
        marks["sh.holon/fn"] = {"effect": "write", "task": True}
        assert await pack(store="sf") == {"url": "sf"}
        with pytest.raises(RuntimeError, match="pack ran, but not as a task"):
            await start(pack, store="sf")


@asynchronous
async def test_a_task_is_answered_as_the_mcp_extension_says():
    app = reports()
    async with connect(app, principal={"subject": "ada"}) as ada:
        async with ada.client() as plain:
            assert plain.server_capabilities.extensions == {TASKS: {}}
            for name in ("export_orders", "print_orders"):
                with pytest.raises(MCPError, match=f"{name} answers with a task") as no:
                    await plain.call_tool(name, {"store": "sf"})
                assert no.value.error.code == MISSING_REQUIRED_CLIENT_CAPABILITY
                required = {"requiredCapabilities": {"extensions": {TASKS: {}}}}
                assert no.value.error.data == required
        assert app.jobs == {}
        _, exporting, auditing, *_ = await ada.tools.list()
        for listed, effect in ((exporting, "write"), (auditing, "read")):
            told = {"effect": effect, "output": "object", "confirm": False}
            assert listed.meta["sh.holon/fn"] == {**told, "task": True}
            assert listed.annotations.read_only_hint is (effect == "read")
            assert listed.output_schema["required"] == ["url"]

        held = await ada.call(app.export_orders, store="sf")
        for state, status, more in [
            (Working(), "working", {}),
            (Working("Half way"), "working", {"statusMessage": "Half way"}),
            (ht.Cancelled(), "cancelled", {}),
        ]:
            app.jobs["sf"] = state
            told = await ada.tasks.get(held)
            wire = told.model_dump(by_alias=True, exclude_unset=True)
            created, updated = wire.pop("createdAt"), wire.pop("lastUpdatedAt")
            assert created <= updated
            wire.pop("_meta")
            assert wire == {"taskId": held, "status": status, "ttlMs": None, **more}
        with pytest.raises(MCPError, match="ada may not see it") as refused:
            await ada.tasks.get(held.replace(":sf", ":locked"))
        assert refused.value.error.code == INVALID_PARAMS

        asked = ada.confirm("Print it?")
        with pytest.raises(MCPError, match="print_orders failed"):
            await asked.call(app.print_orders, id="")
        printing = await asked.call(app.print_orders, id="sf")
        # Nothing stops it, and MCP asks only for this answer.
        await ada.tasks.cancel(printing)
        _, embedded = (await ada.tasks.get(printing)).result.content
        assert embedded.resource.uri == "file:///sf.csv"
        with pytest.raises(MCPError, match="print_orders's task failed"):
            await ada.tasks.get("print_orders:1:dropping")
        assert "dropping" not in app.jobs  # get only reads, also in the file it returns

    without = App("com.example/a", version="1", description="A")
    async with connect(without) as client, client.client() as plain:
        assert not plain.server_capabilities.extensions


ID = "signed.task.id"


def told(status, **more):
    at = "2026-12-25T19:00:00Z"
    held = {"taskId": ID, "createdAt": at, "lastUpdatedAt": at, "ttlMs": 3600000}
    meta = {"resultType": "complete", "status": status, "pollIntervalMs": 1}
    return {**held, **meta, **more}


@asynchronous
async def test_waiting_goes_on_until_the_server_says_how_the_task_ended(monkeypatch):
    monkeypatch.setattr(random, "uniform", lambda *_: 0)
    url = {"type": "object", "properties": {"url": {"type": "string"}}}
    export = tool_def("export_orders", outputSchema=url)
    form = {"message": "Sure?", "requestedSchema": {"type": "object"}}
    asked = {"q": {"method": "elicitation/create", "params": form}}
    done, wrong = ({"content": [], "structuredContent": {"url": it}} for it in ("u", 1))
    away = [MCPError(INTERNAL_ERROR, "Away")] * 3
    working = [told("working", pollIntervalMs=each) for each in (0, 250)]
    endings = [
        (told("failed", error={"code": -32002, "message": "Broke"}), MCPError, "Broke"),
        (told("input_required", inputRequests=asked), hc.ToolCallError, "Sure?"),
        (told("completed", result=wrong), ValueError, "Invalid structured output"),
        (MCPError(INTERNAL_ERROR, "Down"), MCPError, "Down"),
    ]
    replies = [*away, *working, *away, told("completed", result=done)]
    replies += [ending for ending, *_ in endings] + [endings[-1][0]] * 10
    sleeps = []

    async def reply(ctx, call_next):
        if isinstance(answer := replies.pop(0), Exception):
            raise answer
        return answer

    async def record_sleep(seconds):
        sleeps.append(seconds)

    async with peer_apps("reports", reply, [export]) as apps:
        run = Task(apps.reports.export_orders, ID)
        with monkeypatch.context() as env:
            env.setattr(asyncio, "sleep", record_sleep)
            assert await run.result() == {"url": "u"}
            assert sleeps == [0, 0, 0, 1.0, 0.25, 0, 0, 0]
            for _, raised, said in endings:
                with pytest.raises(raised, match=said):
                    await run.result()
    assert replies == []
