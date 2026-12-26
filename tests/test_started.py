"""Tasks: a function declared with ``task``, and what starts it from another app."""

import asyncio
import random
import re

import httpx2
import pytest
from generated import generated, index
from helpers import asgi_binding, asynchronous, behind_holon, mcp_request, served
from mcp.server.lowlevel import Server
from mcp.shared.exceptions import MCPError
from mcp.types import INTERNAL_ERROR, INVALID_PARAMS, MISSING_REQUIRED_CLIENT_CAPABILITY
from typing_extensions import TypedDict

from holon.app import (
    App,
    Cancelled,
    Completed,
    Context,
    Failed,
    ToolError,
    Working,
    task,
)
from holon.client import (
    Done,
    Link,
    Own,
    Task,
    TaskCancelled,
    ToolCallError,
    start,
    watch,
)
from holon.ext.files import File
from holon.serve import App as Serve
from holon.serve import _asgi
from holon.testing import connect

TASKS = "io.modelcontextprotocol/tasks"


class Export(TypedDict):
    url: str


def reports():
    app = App("com.example/reports", version="1", description="Reports")
    app.jobs, app.packed = {}, []

    async def export_state(
        ctx: Context, id: str
    ) -> Working | Completed[Export] | Failed | Cancelled | None:
        if id == "locked":
            raise ToolError(f"{ctx.principal.subject} may not see it.")
        return app.jobs.get(id)

    @app.fn.write
    def drop(ctx: Context, id: str) -> None:
        """Drop an export."""
        app.jobs[id] = Cancelled()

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
        app.packed.append(store)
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
        assert await later.status() == Done({"url": "file"})
        assert await export(store="quick") == {"url": "quick"}

        run = await start(export, store="la")
        await run.cancel()
        assert heard == ["changed"]
        for ask in (run.status, run.result):
            with pytest.raises(TaskCancelled, match="reports.export_orders"):
                await ask()

        # A read can start work too.
        run = await start(apps.reports.audit, store="ny")
        assert await run.status() == Working(None)
        await run.cancel()
        with pytest.raises(TaskCancelled):
            await run.result()
        with pytest.raises(TypeError, match="app.fn.read alone"):
            watch(apps.reports.audit, store="ny")
    # Tasks go to the app itself.
    assert holon.seen == []


@asynchronous
async def test_what_a_task_does_not_come_to_is_raised(monkeypatch):
    app = reports()
    async with behind_holon(monkeypatch, reports=app) as (apps, _):
        export = apps.reports.export_orders
        with pytest.raises(ToolCallError, match="No such store"):
            await start(export, store="none")
        run = await start(export, store="sf")
        app.jobs["sf"] = Failed("The store closed.")
        for ask in (run.status, run.result):
            with pytest.raises(ToolCallError, match="The store closed"):
                await ask()

        # A crash is logged by the app, and its caller hears where to look.
        app.jobs["sf"] = "done"
        with pytest.raises(MCPError, match="logs have the cause") as crash:
            await run.status()
        assert crash.value.error.code == INTERNAL_ERROR

        began = run.id.removesuffix("sf")
        other = began.replace("export_orders", "pack")
        for unknown in (f"{began}la", began, f"{other}sf", "sf"):
            for ask in (Task(export, unknown).result, Task(export, unknown).cancel):
                with pytest.raises(MCPError, match="Task not found") as gone:
                    await ask()
                assert gone.value.error.code == INVALID_PARAMS


@asynchronous
async def test_a_start_answered_with_the_value_itself_raises(monkeypatch):
    app = reports()
    async with behind_holon(monkeypatch, reports=app) as (apps, _):
        with pytest.raises(TypeError, match="not declared with task"):
            await start(apps.reports.pack, store="sf")
        assert app.packed == []

        # The contract is older than the app, which has since dropped the mark.
        marks = apps.reports._peer.annotations["pack"]
        marks["sh.holon/fn"] = {"effect": "write", "task": True}
        assert await apps.reports.pack(store="sf") == {"url": "sf"}
        with pytest.raises(RuntimeError, match="pack ran, but not as a task"):
            await start(apps.reports.pack, store="sf")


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
            (Cancelled(), "cancelled", {}),
        ]:
            app.jobs["sf"] = state
            told = await ada.tasks.get(held)
            wire = told.model_dump(by_alias=True, exclude_unset=True)
            created, updated = wire.pop("createdAt"), wire.pop("lastUpdatedAt")
            assert created <= updated
            wire.pop("_meta")
            expected = {"taskId": held, "status": status, "ttlMs": None}
            assert wire == {**expected, **more}
        locked = held.replace(":sf", ":locked")
        with pytest.raises(MCPError, match="ada may not see it") as refused:
            await ada.tasks.get(locked)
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


@asynchronous
async def test_a_header_that_names_another_function_is_refused():
    # Holon checks the access rule of the function that the header names.
    server, able = Serve(reports().server), {"extensions": {TASKS: {}}}
    held = {"taskId": "export_orders:1:locked"}
    async with served(_asgi(server)) as origin, httpx2.AsyncClient() as web:
        for method in ("tasks/get", "tasks/cancel"):
            request = mcp_request(method, held, capabilities=able)
            for name, status in ((held["taskId"], 200), ("print_orders:1:sf", 400)):
                request["headers"]["mcp-name"] = name
                answer = await web.post(f"{origin}/mcp", **request)
                assert answer.status_code == status, (method, name, answer.text)


ID = "signed.task.id"


def told(status, **more):
    at = "2026-12-25T19:00:00Z"
    task = {"taskId": ID, "createdAt": at, "lastUpdatedAt": at, "pollIntervalMs": 1}
    return {"resultType": "complete", "ttlMs": None, **task, "status": status, **more}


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
    url = {"url": {"type": "string"}}
    export = {
        "name": "export_orders",
        "inputSchema": {"type": "object"},
        "outputSchema": {"type": "object", "properties": url, "required": ["url"]},
        "annotations": {"sh.holon/fn": {"effect": "write", "task": True}},
    }
    return app.router.lifespan_context(app), index(link, {"reports": [export]}).reports


@asynchronous
async def test_what_another_server_may_answer_about_a_task_is_raised():
    form = {"message": "Sure?", "requestedSchema": {"type": "object"}}
    asked = {"q": {"method": "elicitation/create", "params": form}}
    wrong = {"content": [], "structuredContent": {"url": 1}}
    for ending, raised, said in [
        (told("failed", error={"code": -32002, "message": "Broke"}), MCPError, "Broke"),
        (told("input_required", inputRequests=asked), ToolCallError, "Sure?"),
        (told("completed", result=wrong), ValueError, "Invalid structured output"),
    ]:
        serving, reports = scripted(ending)
        async with serving:
            with pytest.raises(raised, match=said):
                await Task(reports.export_orders, ID).result()


@asynchronous
async def test_waiting_goes_on_while_the_task_is_out_of_reach(monkeypatch):
    monkeypatch.setattr(random, "uniform", lambda *_: 0)
    result = {"content": [], "structuredContent": {"url": "u"}}
    unreachable = [MCPError(INTERNAL_ERROR, "Restarting")] * 3
    done = told("completed", result=result)
    serving, reports = scripted(*unreachable, told("working"), *unreachable, done)
    async with serving:
        assert await Task(reports.export_orders, ID).result() == {"url": "u"}

    serving, reports = scripted(*[MCPError(INTERNAL_ERROR, "Down")] * 11)
    async with serving:
        with pytest.raises(MCPError, match="Down"):
            await Task(reports.export_orders, ID).result()


def test_only_a_function_of_another_app_is_started():
    listed = {"name": "export_orders", "inputSchema": {"type": "object"}}
    module = generated(listed)
    own = type("Client", (Own, module), {})("reports", module)
    with pytest.raises(TypeError, match=r"reports.export_orders is this app's own"):
        Task(own.export_orders, ID)
    with pytest.raises(TypeError, match="is not a method of a client"):
        Task(told, ID)
