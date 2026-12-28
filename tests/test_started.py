"""Tasks: functions declared with ``app.task``, and the tasks of other apps."""

import asyncio
import random
import re
import time
from contextlib import asynccontextmanager
from typing import Annotated

import pytest
from generated import contract, index
from helpers import (
    ENDPOINT,
    IDENTITY,
    asynchronous,
    peer_apps,
    tool_def,
)
from mcp import Client
from mcp.client.streamable_http import streamable_http_client
from mcp.server.auth.middleware.auth_context import auth_context_var
from mcp.server.auth.middleware.bearer_auth import AuthenticatedUser
from mcp.server.auth.provider import AccessToken
from mcp.shared.exceptions import MCPError
from mcp.types import (
    INTERNAL_ERROR,
    INVALID_PARAMS,
    LATEST_PROTOCOL_VERSION,
    ElicitationCapability,
    ElicitRequest,
    ElicitRequestFormParams,
    ElicitRequestURLParams,
    ElicitResult,
    FormElicitationCapability,
)
from pydantic import BaseModel, Field
from typing_extensions import TypedDict

from holon._client import Link
from holon._serving import Changes
from holon._tasks import DETAILED, TASKS, TaskParams, TaskRequest
from holon.app import (
    App,
    Cancelled,
    Completed,
    Failed,
    InputRequired,
    TaskCompleted,
    TaskId,
    TaskInputRequired,
    TaskState,
    ToolCallError,
    ToolError,
    Working,
)
from holon.testing import connect, decline

ADA, BOB = {"subject": "ada"}, {"subject": "bob"}


class Export(BaseModel):
    export_id: TaskId
    store: str
    state: TaskState = Working()
    drive: str | None = None


class Address(TypedDict):
    url: str


class Audit(BaseModel):
    audit_id: TaskId
    state: TaskState = Working()


def reports():
    app = App("com.example/reports", version="1", description="Reports")
    app.jobs = {}

    @app.fn.write
    def wipe() -> None:
        """Destructive helper."""
        app.jobs.clear()

    @app.fn.read
    async def get_export(export_id: TaskId) -> Export | None:
        """Look at an export."""
        export = app.jobs.get(export_id)
        if export and export.store == "forgetful":
            export.state = InputRequired("Which drive?")
        return export

    @app.task(get=get_export)
    @app.fn.write(
        destructive=False, confirm=lambda store: "All?" if store == "all" else None
    )
    async def export_orders(store: str) -> Export:
        """Export a store's orders."""
        if store == "none":
            raise ToolError("No such store.")
        export = Export(export_id=TaskId.new(), store=store)
        if store == "quick":
            export.state = Completed()
        if store != "unsaved":
            app.jobs[export.export_id] = export
        return export

    @export_orders.update
    def pick_drive(
        export: Export, drive: Annotated[str, Field(max_length=5)] | None
    ) -> None:
        """Pick the drive of an export."""
        export.drive = drive
        export.state = Completed()

    @export_orders.cancel
    async def stop_export(export: Export) -> None:
        """Stop an export."""
        export.state = Cancelled()

    @export_orders.result
    def find_export(export: Export) -> Address:
        """Get the address of an export that is ready."""
        if export.drive == "gone":
            raise ToolError("The drive is gone.")
        return {"url": export.drive or export.store}

    @app.fn.read
    def get_audit(audit_id: TaskId) -> Audit:
        """Look at an audit."""
        if audit_id not in app.jobs:
            raise ToolError("No such audit.")
        return app.jobs[audit_id]

    @app.task(get=get_audit)
    @app.fn.read
    def audit() -> Audit:
        """Audit the stores."""
        made = Audit(audit_id=TaskId.new())
        app.jobs[made.audit_id] = made
        return made

    @audit.cancel
    def stop_audit(audit: Audit) -> None:
        """Stop an audit."""
        if isinstance(audit.state, InputRequired):
            wipe()
        audit.state = Cancelled()

    app.export_orders, app.audit = export_orders, audit
    return app


@asynccontextmanager
async def called(app, elicit=None):
    """The app's client in another app, which calls as Ada."""
    async with connect(app, principal=ADA) as ada:
        link = Link(IDENTITY, {"reports": ada.binding}, elicit=elicit)
        yield index(link, {"reports": await contract(app)}).reports


def wire(connected, **options):
    http = streamable_http_client(ENDPOINT, http_client=connected._http())
    return Client(http, mode=LATEST_PROTOCOL_VERSION, **options)


def only(app):
    [job] = app.jobs.values()
    return job


@asynchronous
async def test_a_task_starts_tracks_and_cancels_with_own_effect(monkeypatch):
    heard = []
    monkeypatch.setattr(Changes, "tell", lambda _: heard.append("changed"))
    app = reports()
    async with called(app) as client:
        export = client.export_orders
        run = await export.start(store="são:1")
        job = only(app)
        assert re.fullmatch(rf"export_orders:\d{{13}}:{job.export_id}", run.id)
        assert await run.status() == Working(None)
        job.state = Working("Reading orders")
        later = export.task(run.id)
        assert await later.status() == Working("Reading orders")

        # Leaving the wait leaves the work.
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(later.result(), 0.1)
        job.state = Completed()
        assert await later.result() == {"url": "são:1"}
        await later.cancel()  # already at its end: does nothing
        assert await later.status() == TaskCompleted({"url": "são:1"})
        assert await export(store="quick") == {"url": "quick"}
        plain = await client.tools.call("export_orders", {"store": "ny"})
        assert plain.structured_content["store"] == "ny"

        heard.clear()
        for fn, arguments in ((export, {"store": "la"}), (client.audit, {})):
            run = await fn.start(**arguments)
            await run.cancel()
            assert await run.status() == Cancelled()
            with pytest.raises(ToolCallError, match=f"{fn._name} was cancelled"):
                await run.result()
        # A read task changes nothing, also when it is cancelled.
        assert heard == ["changed"] * 2

        # What a function may cancel depends on the effect of the task's own function.
        caller = App("com.example/caller", version="1", description="Caller")

        @caller.fn.write(destructive=False)
        async def cancel_additive(task_id: str) -> None:
            """Cancel a task that adds something."""
            await export.task(task_id).cancel()

        @caller.fn.read
        async def cancel_audit(task_id: str) -> None:
            """Cancel a task that only reads."""
            await client.audit.task(task_id).cancel()

        for cancel, fn, arguments in (
            (cancel_additive, export, {"store": "w1"}),
            (cancel_audit, client.audit, {}),
        ):
            run = await fn.start(**arguments)
            await cancel(run.id)
            assert await run.status() == Cancelled()
        run = await export.start(store="w2")
        with pytest.raises(RuntimeError, match="is declared read .* is not read-only"):
            await cancel_audit(run.id)


@asynchronous
async def test_what_a_task_does_not_come_to_is_raised(caplog):
    app = reports()
    async with called(app) as client:
        export = client.export_orders
        with pytest.raises(ToolCallError, match="No such store"):
            await export.start(store="none")
        for store, why in (
            ("unsaved", "You have no such export_id"),
            ("forgetful", "get_export asks a new question each time it is called"),
        ):
            with pytest.raises(MCPError, match="export_orders failed"):
                await export.start(store=store)
            assert why in caplog.text
        app.jobs.clear()
        run = await export.start(store="sf")
        job = only(app)
        job.state = Failed("The store closed.")
        assert await run.status() == Failed("The store closed.")
        with pytest.raises(ToolCallError, match="The store closed"):
            await run.result()
        job.state, job.drive = Completed(), "gone"
        assert await run.status() == Failed("The drive is gone.")

        # A crash is logged by the app, and its caller hears where to look.
        job.state = "done"
        with pytest.raises(MCPError, match="logs have the cause") as crash:
            await run.status()
        assert crash.value.error.code == INTERNAL_ERROR
        job.state = Working()

        # A read task cannot run what is destructive, and an author's own refusal reaches the caller.
        audit = await client.audit.start()
        checked = app.jobs[audit.id.split(":")[2]]
        checked.state = InputRequired("Go on?", url="https://example.com/audit")
        with pytest.raises(MCPError, match="stop_audit failed"):
            await audit.cancel()
        assert app.jobs
        del app.jobs[checked.audit_id]
        with pytest.raises(MCPError, match="No such audit") as refused:
            await audit.status()
        assert refused.value.error.code == INVALID_PARAMS

        name, began, id = run.id.split(":")
        future = (time.time_ns() // 1_000_000) + 120_000
        for bad in (
            f"{name}:{began}:{TaskId.new('user:https://issuer.test:ada')}",
            f"{name}:{began}:sf",
            f"{name}:{began}:",
            f"get_export:{began}:{id}",
            id,
            f"{name}:0:{id}",
            f"{name}:{future}:{id}",
        ):
            for ask in (export.task(bad).result, export.task(bad).cancel):
                with pytest.raises(MCPError, match="Task not found") as gone:
                    await ask()
                assert gone.value.error.code == INVALID_PARAMS

        looked = await client.get_export.start(export_id=id)
        assert looked.id == ""
        assert (await looked.result())["store"] == "sf"


@asynchronous
async def test_a_task_belongs_to_whoever_started_it():
    app = reports()
    async with connect(app) as nobody:
        with pytest.raises(ToolCallError, match="Sign in first"):
            await nobody.start(app.export_orders, store="sf")
        ada, bob = nobody.as_(ADA), nobody.as_(BOB)
        held = await ada.start(app.export_orders, store="sf")
        id = held.split(":")[2]
        for other in (bob, nobody):
            for ask in (other.tasks.get, other.tasks.cancel):
                with pytest.raises(MCPError, match="Task not found|Sign in first"):
                    await ask(held)
            for name in ("get_export", "stop_export", "find_export"):
                refused = await other.tools.call(name, {"export_id": id})
                assert refused.is_error, name
        assert only(app).state == Working()

        # A server without a caller makes an id for whoever will ask.
        made = TaskId.new("user:https://issuer.test:bob")
        app.jobs[made] = Export(export_id=made, store="la")
        assert not (await bob.tools.call("get_export", {"export_id": made})).is_error


@asynchronous
async def test_a_client_without_tasks_gets_the_job_and_goes_on_with_plain_functions():
    app = reports()
    async with connect(app, principal=ADA) as ada, wire(ada) as plain:
        listed = {each.name: each for each in (await plain.list_tools()).tools}
        starts = listed["export_orders"]
        assert "export_id" in starts.output_schema["properties"]
        assert starts.annotations.destructive_hint is False
        assert listed["audit"].annotations.read_only_hint is True
        for name in ("pick_drive", "stop_export"):
            assert listed[name].annotations.destructive_hint is False
        assert [*listed["pick_drive"].input_schema["properties"]] == [
            "export_id",
            "question_id",
            "question",
            "drive",
        ]

        async def call(name, **arguments):
            result = await plain.call_tool(name, arguments)
            return result, "\n".join(each.text for each in result.content)

        started, _ = await call("export_orders", store="sf")
        job = {"export_id": started.structured_content["export_id"]}
        assert started.structured_content["state"]["status"] == "working"
        only(app).state = Working("Half way")
        assert (await call("find_export", **job))[1] == "It is still running: Half way"

        only(app).state = asks = InputRequired("Which drive?")
        waits = "It waits for a person's answer: Which drive? Ask them, then call pick_drive."
        assert (await call("get_export", **job))[1].endswith(waits)
        assert (await call("find_export", **job))[1] == waits
        asked = {**job, "question_id": asks.id, "question": asks.question}
        for wrong in ({"question_id": "other"}, {"question": "Which car?"}):
            _, said = await call("pick_drive", **{**asked, **wrong}, drive="C")
            assert said.startswith("It asks another question now")
        _, said = await call("pick_drive", **asked, drive="too long")
        assert "at most 5 characters" in said
        answered, said = await call("pick_drive", **asked, drive="C")
        assert not answered.is_error and said.endswith("goes on with get_export.")
        _, said = await call("pick_drive", **asked, drive="D")
        assert said == "It waits for no answer."
        assert (await call("find_export", **job))[0].structured_content == {"url": "C"}
        assert (await call("stop_export", **job))[1] == "It has already ended."

        only(app).state = Working()
        await call("stop_export", **job)
        assert (await call("find_export", **job))[1] == "It was cancelled."
        app.jobs.clear()
        assert (await call("get_export", **job))[1] == "You have no such export_id."


@asynchronous
async def test_a_person_answers_what_a_task_asks():
    app = reports()
    async with called(app) as client:
        update = client.tasks.update
        run = await client.export_orders.start(store="sf")
        job = only(app)
        job.state = InputRequired("Which car?")
        [old] = (await run.status()).input_requests
        job.state = InputRequired("Which drive?", id=job.state.id)
        waiting = await run.status()
        [(key, asked)] = waiting.input_requests.items()
        form = {"drive": {"type": "string", "maxLength": 5, "title": "Drive"}}
        assert asked == ElicitRequest(
            params=ElicitRequestFormParams(
                message="Which drive?",
                requested_schema={
                    "type": "object",
                    "properties": form,
                    "required": ["drive"],
                },
            )
        )
        assert waiting == TaskInputRequired({key: asked}, "Which drive?")
        with pytest.raises(ToolCallError, match="Which drive"):
            await run.result()

        def said(action, **content):
            return ElicitResult(action=action, content=content or None)

        # An answer to an earlier question, and a question that was dismissed, change nothing.
        await update(run.id, {old: said("accept", drive="A")})
        await update(run.id, {key: said("cancel")})
        for wrong, why in (
            ({}, "drive: Field required"),
            ({"drive": None}, "drive: Field required"),
            ({"drive": "too long"}, "5 char"),
        ):
            with pytest.raises(MCPError, match=why) as refused:
                await update(run.id, {key: said("accept", **wrong)})
            assert refused.value.error.code == INVALID_PARAMS
        assert await run.status() == waiting
        await update(run.id, {key: said("accept", drive="C")})
        assert await run.result() == {"url": "C"}
        await update(run.id, {key: said("accept", drive="D")})
        assert job.drive == "C"

        job.state = InputRequired("Which drive?")
        [again] = (await run.status()).input_requests
        assert again != key
        await update(run.id, {again: said("decline")})
        assert (job.drive, job.state) == (None, Completed())


@asynchronous
async def test_the_clients_of_a_person_who_can_be_asked_put_the_question_to_them():
    app, asked = reports(), []

    async def answer(question):
        asked.append(question.message)
        return ElicitResult(action="accept", content={"drive": "C"})

    async def dismiss(question):
        return ElicitResult(action="cancel")

    async with connect(app, principal=ADA) as ada:
        person = ada.using(elicit=answer)
        held = await person.start(app.export_orders, store="sf")
        job = only(app)
        job.state = InputRequired("Which drive?")
        async with called(app, dismiss) as client:
            with pytest.raises(ToolCallError, match="Which drive"):
                await client.export_orders.task(held).result()
        async with called(app, answer) as client:
            assert await client.export_orders.task(held).result() == {"url": "C"}
        assert asked == ["Which drive?"]

        # Over the plain function, the person fills in what the agent can't.
        job.state = asks = InputRequired("Which drive?")
        listed = {each.name: each for each in await person.tools.list()}
        plain = {
            "export_id": job.export_id,
            "question_id": asks.id,
            "question": asks.question,
        }
        assert "drive" not in listed["pick_drive"].input_schema["properties"]
        sent = {**plain, "drive": "agent"}
        waiting = await ada.tools.call("pick_drive", sent)
        assert [*waiting.input_requests] == [asks.id]
        dismissed = {asks.id: await dismiss(asks)}
        still = await ada.tools.call("pick_drive", sent, input_responses=dismissed)
        assert still.content[0].text == "Nobody answered, so it still waits."
        assert job.state == asks
        await person.tools.call("pick_drive", sent)
        assert (job.drive, job.state) == ("C", Completed())
        assert await ada.call(app.export_orders, store="quick") == {"url": "quick"}
        with pytest.raises(ToolCallError, match="All"):
            await ada.start(app.export_orders, store="all")
        assert await ada.confirm("All?").start(app.export_orders, store="all")


@asynchronous
async def test_only_a_client_that_can_show_a_question_gets_it():
    app = reports()

    async def told(connected, **able):
        async with wire(connected, extensions=[TASKS], **able) as client:
            get = TaskRequest(method="tasks/get", params=TaskParams(task_id=held))
            return await client.session.send_request(get, DETAILED)

    async with connect(app, principal=ADA) as ada:
        held = await ada.start(app.export_orders, store="sf")
        job = only(app)
        page = InputRequired("Sign in.", url="https://example.com/drives")
        for question, words in (
            (InputRequired("Which drive?"), "Ask them, then call pick_drive."),
            (page, f"They do that at {page.url}"),
        ):
            job.state = question
            blind = await told(ada)
            assert blind.status == "working"
            assert blind.status_message.endswith(words)
        forms = ElicitationCapability(form=FormElicitationCapability())
        able = {"elicitation_callback": decline, "elicitation_capabilities": forms}
        assert (await told(ada, **able)).status == "working"

        [(key, asked)] = (await ada.tasks.get(held)).input_requests.items()
        assert asked.params == ElicitRequestURLParams(message="Sign in.", url=page.url)
        for action, then in (("accept", page), ("decline", Cancelled())):
            await ada.tasks.update(held, {key: ElicitResult(action=action)})
            assert job.state == then


@asynchronous
async def test_a_person_answers_through_a_client_of_an_earlier_version():
    app = reports()
    made = TaskId.new("user:https://issuer.test:ada")
    asks = InputRequired("Which drive?")
    job = app.jobs[made] = Export(export_id=made, store="sf", state=asks)

    async def answer(_, asked):
        return ElicitResult(action="accept", content={"drive": asked.message[-6:-1]})

    issuer = {"iss": "https://issuer.test"}
    token = AccessToken(token="", client_id="", scopes=[], subject="ada", claims=issuer)
    auth_context_var.set(AuthenticatedUser(token))
    async with Client(app.server, mode="legacy", elicitation_callback=answer) as client:
        asked = {"export_id": made, "question_id": asks.id, "question": asks.question}
        answered = await client.call_tool("pick_drive", asked)
    assert not answered.is_error
    assert (job.drive, job.state) == ("drive", Completed())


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
        annotations={"destructiveHint": False, "sh.holon/fn": {"task": True}},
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
        annotations={"readOnlyHint": True, "sh.holon/fn": {"task": True}},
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
        with pytest.raises(
            RuntimeError, match="is declared read .* may be destructive"
        ):
            await cancel_opaque_read("unlisted:1700000000000:sf")
        with pytest.raises(RuntimeError, match="is declared read .* is not read-only"):
            await cancel_opaque_write("audit:7")
    assert cancelled == ["jobs:7", "urn:task:7"]
