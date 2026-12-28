"""Tasks: ``@app.task.{read,write}``, non-task holds, cancellation effects, and client tasks."""

import asyncio
import random
import re
import time
from dataclasses import replace

import anyio
import httpx2
import pytest
from helpers import asynchronous, behind_holon, peer_apps, served, tool_def
from mcp import Client, ClientSession
from mcp.client.sse import sse_client
from mcp.shared.exceptions import MCPError
from mcp.types import (
    INTERNAL_ERROR,
    INVALID_PARAMS,
    LATEST_PROTOCOL_VERSION,
    ElicitRequest,
    ElicitRequestFormParams,
    ElicitResult,
    InputResponses,
)
from typing_extensions import TypeAliasType, TypedDict

import holon._app as _app_mod
from holon.app import (
    App,
    Cancelled,
    Completed,
    Failed,
    File,
    InputRequired,
    TaskState,
    ToolCallError,
    ToolError,
    Working,
    context,
)
from holon.testing import connect

TASKS = "io.modelcontextprotocol/tasks"


class Export(TypedDict):
    url: str


def reports():
    app = App("com.example/reports", version="1", description="Reports")
    app.jobs = {}
    Exported = TypeAliasType("Exported", Completed[Export])
    States = TypeAliasType("States", Working | InputRequired | Exported | Failed | Cancelled)

    async def export_state(id: str) -> States | None:
        if id == "locked":
            raise ToolError(f"{context().principal.subject} may not see it.")
        return app.jobs.get(id)

    def stop_export(id: str) -> None:
        app.jobs[id] = Cancelled()

    @app.fn.write
    def wipe() -> None:
        """Destructive helper."""
        app.jobs.clear()

    def destructive_cancel(id: str) -> None:
        wipe()

    def answer_export(id: str, answers: InputResponses) -> None:
        app.jobs[id] = Completed(answers["drive"].content)

    @app.task.write(
        status=export_state, cancel=stop_export, update=answer_export, destructive=False
    )
    async def export_orders(store: str) -> str:
        """Export a store's orders."""
        if store == "none":
            raise ToolError("No such store.")
        quick = Completed({"url": "quick"})
        app.jobs[store] = quick if store == "quick" else Working()
        return store

    async def rows(id: str):
        if id == "dropping":
            wipe()
        yield b"a,b"

    def file_state(id: str) -> Completed[File]:
        return Completed(File(rows(id), name=f"{id}.csv", size=3))

    @app.task.read(status=export_state, cancel=stop_export)
    def audit(store: str) -> str:
        """Audit a store's orders."""
        app.jobs[store] = Working()
        return store

    @app.task.read(status=export_state, cancel=destructive_cancel)
    def bad_read_cancel(store: str) -> str:
        """A read task whose cancel tries to call a destructive tool."""
        app.jobs[store] = Working()
        return store

    @app.task(status=file_state, confirm=lambda id: "Print it?")
    def print_orders(id: str) -> str:
        """Print orders."""
        return id

    @app.fn.write(destructive=False)
    async def pack(store: str) -> Export:
        """Pack."""
        return {"url": store}

    app.export_orders = export_orders
    app.audit = audit
    app.bad_read_cancel = bad_read_cancel
    app.print_orders = print_orders
    return app


@asynchronous
async def test_a_task_starts_tracks_and_cancels_with_own_effect(monkeypatch):
    app, heard = reports(), []
    monkeypatch.setattr(app._changes, "tell", lambda: heard.append("changed"))
    async with behind_holon(monkeypatch, reports=app) as (apps, holon):
        export = apps.reports.export_orders
        run = await export.start(store="são:1")
        assert re.fullmatch(r"export_orders:\d{13}:são:1", run.id)
        assert await run.status() == Working(None)
        app.jobs["são:1"] = Working("Reading orders")
        later = export.task(run.id)
        assert await later.status() == Working("Reading orders")

        # Leaving the wait leaves the work.
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(later.result(), 0.1)
        app.jobs["são:1"] = Completed({"url": "file"})
        assert await later.result() == {"url": "file"}
        await later.cancel()  # already terminal: does nothing
        assert await later.status() == Completed({"url": "file"})
        assert await export(store="quick") == {"url": "quick"}

        # Cancelled status returns Cancelled(); result() raises ToolCallError (never CancelledError).
        for fn in (export, apps.reports.audit):
            run = await fn.start(store="la")
            assert await run.status() == Working(None)
            await run.cancel()
            assert await run.status() == Cancelled()
            with pytest.raises(ToolCallError, match=f"{fn._name} was cancelled"):
                await run.result()

        # Only write task cancel triggers app change notices (read cancel does not mutate).
        assert heard == ["changed"]
        assert not hasattr(apps.reports.audit, "watch")

        # Client-side effect check on tasks/cancel uses the task's own declared effect.
        caller = App("com.example/caller", version="1", description="Caller")

        @caller.fn.write(destructive=False)
        async def cancel_additive(task_id: str) -> None:
            """Non-destructive write cancelling a non-destructive write task."""
            await export.task(task_id).cancel()

        @caller.fn.read
        async def cancel_audit(task_id: str) -> None:
            """Read cancelling a task through the handle of a read task."""
            await apps.reports.audit.task(task_id).cancel()

        run_w = await export.start(store="w1")
        await cancel_additive(run_w.id)
        assert await run_w.status() == Cancelled()

        run_r = await apps.reports.audit.start(store="r1")
        await cancel_audit(run_r.id)
        assert await run_r.status() == Cancelled()

        run_w2 = await export.start(store="w2")
        with pytest.raises(RuntimeError, match="is declared read .* is not read-only"):
            await cancel_audit(run_w2.id)
    assert holon.seen == []


@asynchronous
async def test_what_a_task_does_not_come_to_is_raised(monkeypatch):
    app = reports()
    async with behind_holon(monkeypatch, reports=app) as (apps, _):
        export, pack = apps.reports.export_orders, apps.reports.pack
        with pytest.raises(ToolCallError, match="No such store"):
            await export.start(store="none")
        run = await export.start(store="sf")
        app.jobs["sf"] = Failed("The store closed.")
        assert await run.status() == Failed("The store closed.")
        with pytest.raises(ToolCallError, match="The store closed"):
            await run.result()

        # A crash is logged by the app, and its caller hears where to look.
        app.jobs["sf"] = "done"
        with pytest.raises(MCPError, match="logs have the cause") as crash:
            await run.status()
        assert crash.value.error.code == INTERNAL_ERROR

        began = run.id.removesuffix("sf")
        future = (time.time_ns() // 1_000_000) + 120_000
        bad_ids = (
            f"{began}la",
            began,
            run.id.replace("export_orders", "pack"),
            "sf",
            "export_orders:0:sf",
            f"export_orders:{future}:sf",
        )
        for bad in bad_ids:
            for ask in (export.task(bad).result, export.task(bad).cancel):
                with pytest.raises(MCPError, match="Task not found") as gone:
                    await ask()
                assert gone.value.error.code == INVALID_PARAMS

        assert not hasattr(pack, "start")

        # Contract is older than the app, which has since dropped the task mark.
        pack_tool = apps.reports._peer.annotations["pack"]
        pack_tool["sh.holon/fn"] = {"effect": "write", "output": "object", "task": True}
        assert await pack(store="sf") == {"url": "sf"}


@asynchronous
async def test_task_fn_local_and_testing_calls_and_server_cancel_effect():
    app = reports()

    # Local direct calls on TaskFn: await fn(...) polls status; await fn.start(...) returns raw id.
    assert await app.export_orders(store="quick") == {"url": "quick"}
    assert await app.export_orders.start(store="local") == "local"

    async with connect(app, principal={"subject": "ada"}) as ada:
        _, exporting, auditing, *_ = await ada.tools.list()
        for listed, effect in ((exporting, "write"), (auditing, "read")):
            told = {"effect": effect, "output": "object", "confirm": False}
            assert listed.meta["sh.holon/fn"] == {**told, "task": True}
            assert listed.annotations.read_only_hint is (effect == "read")
            assert listed.output_schema["required"] == ["url"]

        # Connected.call awaits task completion and returns Out; Connected.start returns task_id.
        assert await ada.call(app.export_orders, store="quick") == {"url": "quick"}

        held = await ada.start(app.export_orders, store="sf")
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
            assert wire == {"taskId": held, "status": status, "ttlMs": None, **more}

        with pytest.raises(MCPError, match="ada may not see it") as refused:
            await ada.tasks.get(held.replace(":sf", ":locked"))
        assert refused.value.error.code == INVALID_PARAMS

        # Server-side tasks/cancel enforces the task's own effect (read cannot run destructive).
        bad_id = await ada.start(app.bad_read_cancel, store="protect")
        with pytest.raises(MCPError, match="bad_read_cancel's task failed"):
            await ada.tasks.cancel(bad_id)
        assert "protect" in app.jobs

        with pytest.raises(RuntimeError, match="runs only as a tool call"):
            await app.print_orders(id="sf")
        asked = ada.confirm("Print it?")
        with pytest.raises(MCPError, match="print_orders failed"):
            await asked.start(app.print_orders, id="")
        printed = await asked.call(app.print_orders, id="sf")
        assert isinstance(printed, File) and await printed.read() == b"a,b"
        with pytest.raises(MCPError, match="print_orders's task failed"):
            await ada.tasks.get("print_orders:1:dropping")
        assert "dropping" not in app.jobs

    without = App("com.example/a", version="1", description="A")
    async with connect(without) as client, client.client() as plain:
        assert not plain.server_capabilities.extensions


@asynchronous
async def test_non_task_tools_call_holds_emits_progress_and_releases_on_shutdown(
    monkeypatch,
):
    monkeypatch.setattr(_app_mod, "_HOLD_POLL", 0.03)
    app = App("com.example/hold", version="1", description="Hold")
    jobs: dict[str, TaskState[Export] | None] = {}
    stuck = asyncio.Event()
    blocked_entered = asyncio.Event()

    async def status(task_id: str) -> TaskState[Export] | None:
        if task_id.startswith("blocked"):
            blocked_entered.set()
            # AnyIO shields a wait for a thread like this.
            with anyio.CancelScope(shield=True):
                await stuck.wait()
        return jobs.get(task_id)

    @app.task.write(status=status, destructive=False)
    async def run(mode: str) -> str:
        """Run work."""
        jobs[mode] = Working("Half way")
        return mode

    async def finish(mode: str, state: TaskState[Export]) -> None:
        await asyncio.sleep(0.06)
        jobs[mode] = state

    progress_seen: list[tuple[float, str | None]] = []

    async def on_progress(progress: float, total: float | None, message: str | None):
        progress_seen.append((progress, message))

    async with Client(app.server, mode=LATEST_PROTOCOL_VERSION) as plain:
        # 1. Completes within hold + emits progress.
        t = asyncio.create_task(finish("ok", Completed({"url": "done"})))
        res = await plain.call_tool("run", {"mode": "ok"}, progress_callback=on_progress)
        await t
        assert not res.is_error
        assert res.structured_content == {"url": "done"}
        assert progress_seen and progress_seen[0][1] == "Half way"

        # 2. Fails within hold.
        t = asyncio.create_task(finish("fail", Failed("Out of paper.")))
        res = await plain.call_tool("run", {"mode": "fail"})
        await t
        assert res.is_error and res.content[0].text == "Out of paper."

        # 3. Cancelled within hold.
        t = asyncio.create_task(finish("cancel", Cancelled()))
        res = await plain.call_tool("run", {"mode": "cancel"})
        await t
        assert res.is_error and res.content[0].text == "run was cancelled."

        # 4. Has a value while it works -> the value at once.
        t = asyncio.create_task(finish("so far", Working(value={"url": "so far"})))
        res = await plain.call_tool("run", {"mode": "so far"})
        await t
        assert res.structured_content == {"url": "so far"}

        # 5. Shutdown / draining triggers immediate release even while status is blocked in-flight.
        blocked_entered.clear()
        calling = asyncio.create_task(plain.call_tool("run", {"mode": "blocked-drain"}))
        await asyncio.wait_for(blocked_entered.wait(), timeout=1.0)
        app._draining.begin()
        res = await asyncio.wait_for(calling, timeout=0.5)
        assert res.is_error
        assert res.content[0].text == "Still running. It goes on; do not start it again."


def test_no_clock_ends_the_hold_of_a_call_without_tasks(monkeypatch):
    app = App("com.example/hold", version="1", description="Hold")
    asked = asyncio.Event()

    def status(id: str) -> TaskState[Export] | None:
        asked.set()
        return Working()

    @app.task.read(status=status)
    def run() -> str:
        """Run work."""
        return "slow"

    async def exercise():
        loop = asyncio.get_running_loop()
        async with Client(app.server, mode=LATEST_PROTOCOL_VERSION) as plain:
            holding = asyncio.create_task(plain.call_tool("run", {}))
            await asyncio.wait_for(asked.wait(), 5)
            monkeypatch.setattr(loop, "time", lambda now=loop.time: now() + 600)
            asked.clear()
            await asyncio.wait_for(asked.wait(), 5)
            assert not holding.done()
            holding.cancel()

    asyncio.run(exercise())


@pytest.mark.parametrize("json_response", [False, True])
@asynchronous
async def test_a_hold_ends_when_its_client_hangs_up(monkeypatch, json_response):
    monkeypatch.setattr(_app_mod, "_HOLD_POLL", 0.03)
    monkeypatch.setattr(_app_mod, "_HOLD_POLL_SLOWEST", 0.03)
    app = App("com.example/reports", version="1", description="Reports")
    asked, cancelled = [], []

    def status(id: str) -> TaskState[Export] | None:
        asked.append(id)
        return Working()

    @app.task.read(status=status, cancel=cancelled.append)
    def audit() -> str:
        """Audit the reports."""
        return "a1"

    serving = app.server.streamable_http_app(
        stateless_http=True, json_response=json_response
    )
    params = {"name": "audit", "arguments": {}}
    call = {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": params}
    accept = {"accept": "application/json, text/event-stream"}
    async with served(serving) as origin, httpx2.AsyncClient(headers=accept) as web:
        with pytest.raises(httpx2.ReadTimeout):
            await web.post(f"{origin}/mcp", json=call, timeout=0.5)
        await asyncio.sleep(0.2)
        before = len(asked)
        await asyncio.sleep(0.4)
        assert before == len(asked) > 0 and not cancelled


@asynchronous
async def test_a_hold_over_sse_lasts_until_the_task_ends(monkeypatch):
    monkeypatch.setattr(_app_mod, "_HOLD_POLL", 0.03)
    app = App("com.example/reports", version="1", description="Reports")
    states = [Working(), Working(), Completed({"url": "/audit"})]

    def status(id: str) -> TaskState[Export] | None:
        return states.pop(0)

    @app.task.read(status=status)
    def audit() -> str:
        """Audit the reports."""
        return "a1"

    async with (
        served(app.server.sse_app()) as origin,
        sse_client(f"{origin}/sse") as streams,
        ClientSession(*streams) as plain,
    ):
        await plain.initialize()
        audited = await plain.call_tool("audit", {})
        assert audited.structured_content == {"url": "/audit"}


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
    export = tool_def(
        "export_orders",
        outputSchema=url,
        annotations={"sh.holon/fn": {"effect": "write", "output": "object", "task": True}},
    )
    form = {"message": "Sure?", "requestedSchema": {"type": "object"}}
    asked = {"q": {"method": "elicitation/create", "params": form}}
    done, wrong = ({"content": [], "structuredContent": {"url": it}} for it in ("u", 1))
    away = [MCPError(INTERNAL_ERROR, "Away")] * 3
    working = [told("working", pollIntervalMs=each) for each in (0, 250)]
    failed_task = told("failed", error={"code": -32002, "message": "Broke"})
    endings = [
        (failed_task, ToolCallError, "Broke"),
        (told("input_required", inputRequests=asked), ToolCallError, "Sure?"),
        (told("completed", result=wrong), ValueError, "Invalid structured output"),
        (MCPError(INTERNAL_ERROR, "Down"), MCPError, "Down"),
    ]
    replies = [*away, *working, *away, told("completed", result=done), failed_task]
    replies += [ending for ending, *_ in endings] + [endings[-1][0]] * 10
    sleeps = []

    async def reply(ctx, call_next):
        if isinstance(answer := replies.pop(0), Exception):
            raise answer
        return answer

    async def record_sleep(seconds):
        sleeps.append(seconds)

    async with peer_apps("reports", reply, [export]) as apps:
        run = apps.reports.export_orders.task(ID)
        with monkeypatch.context() as env:
            env.setattr(asyncio, "sleep", record_sleep)
            assert await run.result() == {"url": "u"}
            assert sleeps == [0, 0, 0, 1.0, 0.25, 0, 0, 0]
            assert await run.status() == Failed("Broke")
            for _, raised, said in endings:
                with pytest.raises(raised, match=said):
                    await run.result()
    assert replies == []

    # Opaque peer task IDs containing colons keep their handle's effect without downgrading writes.
    audit_def = tool_def(
        "audit",
        outputSchema=url,
        annotations={
            "readOnlyHint": True,
            "sh.holon/fn": {"effect": "read", "output": "object", "task": True},
        },
    )
    cancelled: list[str] = []

    async def opaque_reply(ctx, call_next):
        if ctx.method == "tasks/cancel":
            cancelled.append(ctx.params["taskId"])
            return {}
        return await call_next(ctx)

    async with peer_apps("reports", opaque_reply, [export, audit_def]) as apps:
        caller = App("com.example/caller", version="1", description="Caller")

        @caller.fn.read
        async def cancel_opaque_read(task_id: str) -> None:
            """Read cancelling an opaque colon-bearing task ID from a read tool."""
            await apps.reports.audit.task(task_id).cancel()

        @caller.fn.read
        async def cancel_opaque_write(task_id: str) -> None:
            """Read attempting to cancel an opaque task ID from a write tool."""
            await apps.reports.export_orders.task(task_id).cancel()

        await cancel_opaque_read("jobs:7")
        await cancel_opaque_read("urn:task:7")
        with pytest.raises(RuntimeError, match="is declared read .* may be destructive"):
            await cancel_opaque_read("unlisted:1700000000000:sf")
        with pytest.raises(RuntimeError, match="is declared read .* is not read-only"):
            await cancel_opaque_write("audit:7")
    assert cancelled == ["jobs:7", "urn:task:7"]


QUESTION = ElicitRequestFormParams(message="Which drive?", requested_schema={"type": "object"})
ASKS = InputRequired({"drive": ElicitRequest(params=QUESTION)}, "Pick a drive")
ANSWER = ElicitResult(action="accept", content={"url": "drive"})


@asynchronous
async def test_a_client_without_tasks_gets_the_value_of_a_waiting_task_or_an_error():
    app = App("com.example/asking", version="1", description="Asks")

    def status(id: str) -> TaskState[Export]:
        return replace(ASKS, value={"url": id}) if id == "so far" else ASKS

    @app.task.read(status=status)
    def export(store: str) -> str:
        """Export."""
        return store

    async with Client(app.server, mode=LATEST_PROTOCOL_VERSION) as plain:
        held = await plain.call_tool("export", {"store": "so far"})
        assert held.structured_content == {"url": "so far"}
        held = await plain.call_tool("export", {"store": "sf"})
        assert held.is_error and held.content[0].text == (
            "Waiting for an answer that this client cannot give: Pick a drive\n"
            "It goes on; do not start it again."
        )


@asynchronous
async def test_a_task_that_waits_for_a_person_takes_the_answers_to_what_it_asks(monkeypatch):
    app = reports()
    async with behind_holon(monkeypatch, reports=app) as (apps, _):
        update = apps.reports.tasks.update
        run = await apps.reports.export_orders.start(store="sf")
        await update(run.id, {"drive": ANSWER})
        assert await run.status() == Working()

        app.jobs["sf"] = ASKS
        assert await run.status() == ASKS
        await update(run.id, {"earlier": ANSWER})
        with pytest.raises(ToolCallError) as asking:
            await run.result()
        assert asking.value.result.input_requests == ASKS.input_requests
        await update(run.id, {"drive": ANSWER})
        assert await run.result() == {"url": "drive"}

        app.jobs["sf"] = ASKS
        await run.cancel()
        assert await run.status() == Cancelled()

        audit = await apps.reports.audit.start(store="la")
        app.jobs["la"] = ASKS
        with pytest.raises(MCPError, match="audit takes no answers"):
            await update(audit.id, {"drive": ANSWER})
