"""Error boundary contracts: ``FnError``, ``CallError``, trace correlation, and wire projections."""

import asyncio
import logging
from collections.abc import Iterator, Mapping
from typing import Any

import httpx2
import pytest
from generated import contract, index
from helpers import (
    IDENTITY,
    asynchronous,
    mcp_request,
    peer_apps,
    served,
    tool_def,
)
from mcp import Client, RequestTimeoutError
from mcp.server import MCPServer
from mcp.server.mcpserver.exceptions import (
    ResourceError,
    UnexpectedToolError,
)
from mcp.server.mcpserver.exceptions import ToolError as McpToolError
from mcp.shared.exceptions import MCPError
from mcp.types import (
    INTERNAL_ERROR,
    INVALID_PARAMS,
    LATEST_PROTOCOL_VERSION,
    CallToolResult,
    ElicitResult,
    ErrorData,
    InputRequiredResult,
    TextContent,
)
from pydantic import BaseModel, field_validator
from relay import POLL
from typing_extensions import TypedDict

import holon.app
import holon.testing
from holon._client import Link
from holon._errors import FN_ERROR_PROBLEM_TYPE, Rejected
from holon.app import (
    App,
    CallError,
    Completed,
    File,
    FnError,
    InputRequired,
    TaskId,
    TaskState,
    Working,
    ask,
)
from holon.serve import App as Served
from holon.serve import _asgi
from holon.testing import connect

TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
TRACEPARENT = f"00-{TRACE_ID}-00f067aa0ba902b7-01"


def shop() -> App:
    return App("com.example/shop", version="1", description="Shop")


def test_public_error_types_are_disjoint_and_decoupled_from_mcp():
    assert issubclass(FnError, Exception)
    assert issubclass(CallError, RuntimeError)
    assert not issubclass(FnError, (RuntimeError, CallError, McpToolError))
    assert not issubclass(CallError, (FnError, McpToolError))
    assert holon.testing.CallError is CallError
    assert not hasattr(holon.app, "ToolError")
    assert not hasattr(holon.app, "ToolCallError")
    assert not hasattr(holon.testing, "ToolCallError")

    blank = CallToolResult(
        content=[TextContent(type="text", text="   ")],
        structured_content={"code": "empty"},
        is_error=True,
    )
    err = CallError("shop", "price", blank)
    assert (err.app, err.tool, err.text, err.data, err.cancelled) == (
        "shop",
        "price",
        None,
        {"code": "empty"},
        False,
    )
    assert str(err) == "shop.price: tool failed"

    asking = InputRequiredResult(request_state="s")
    asked = CallError("shop", "price", asking)
    assert (asked.text, asked.data, asked.cancelled) == (None, None, False)
    assert str(asked) == "shop.price: additional input required"


@asynchronous
async def test_fn_error_data_cause_logging_and_invalid_data_crash(caplog):
    app = shop()
    huge_cause = RuntimeError("X" * 5000)

    class BrokenMapping(Mapping[str, Any]):
        def __getitem__(self, key: str) -> Any:
            raise KeyError(key)

        def __iter__(self) -> Iterator[str]:
            raise RuntimeError("BROKEN_MAPPING")

        def __len__(self) -> int:
            return 1

    @app.fn.read
    def fail(mode: str) -> str:
        """Fail in several ways."""
        if mode == "data":
            raise FnError(
                "Out of stock.", data={"code": "out_of_stock", "remaining": 0}
            )
        if mode == "cause":
            raise FnError("Database unavailable.") from RuntimeError(
                "SECRET_DB_PASSWORD"
            )
        if mode == "huge_cause":
            raise FnError("Too big.") from huge_cause
        if mode == "list_data":
            raise FnError("Bad.", data=["not", "an", "object"])  # type: ignore[arg-type]
        if mode == "nan_data":
            raise FnError("Bad.", data={"n": float("nan")})
        if mode == "inf_data":
            raise FnError("Bad.", data={"n": float("inf")})
        if mode == "unserializable":
            raise FnError("Bad.", data={"obj": object()})
        if mode == "broken_mapping":
            raise FnError("Bad.", data=BrokenMapping())
        return "ok"

    async with connect(app) as client:
        with pytest.raises(CallError, match="Out of stock.") as refused:
            await client.call(fail, mode="data")
        assert refused.value.app == "app"
        assert refused.value.tool == "fail"
        assert refused.value.text == "Out of stock."
        assert refused.value.data == {"code": "out_of_stock", "remaining": 0}
        assert refused.value.cancelled is False

        caplog.clear()
        with caplog.at_level(logging.WARNING, logger="holon"):
            result = await client.tools.call("fail", {"mode": "cause"})
        assert result.is_error
        assert result.content[0].text == "Database unavailable."
        assert result.structured_content is None
        assert "SECRET_DB_PASSWORD" not in result.model_dump_json()
        assert any(
            r.levelno == logging.WARNING and "SECRET_DB_PASSWORD" in r.message
            for r in caplog.records
        )

        caplog.clear()
        with caplog.at_level(logging.WARNING, logger="holon"):
            huge = await client.tools.call("fail", {"mode": "huge_cause"})
        assert huge.is_error and huge.content[0].text == "Too big."
        assert "XXXX" not in huge.model_dump_json()
        warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert any(
            "X" * 5000 not in r.message and r.message.endswith("...") for r in warnings
        )

        for bad in (
            "list_data",
            "nan_data",
            "inf_data",
            "unserializable",
            "broken_mapping",
        ):
            caplog.clear()
            with (
                caplog.at_level(logging.ERROR, logger="holon"),
                pytest.raises(MCPError, match="fail failed") as crash,
            ):
                await client.tools.call("fail", {"mode": bad})
            assert crash.value.error.code == INTERNAL_ERROR, bad
            assert crash.value.error.data is None, bad
            assert "Bad." not in crash.value.error.message, bad
            assert crash.value.error.message in caplog.text, bad


@asynchronous
async def test_active_traceparent_correlates_crashes_and_refusal_logs(caplog):
    app = shop()

    @app.fn.read
    def act(fail: bool) -> str:
        """Refuse or crash."""
        if fail:
            raise RuntimeError("SECRET_EXPLOSION")
        raise FnError("Nope.") from ValueError("private")

    async with (
        served(_asgi(Served(app.server))) as origin,
        httpx2.AsyncClient() as http,
    ):
        for fail in (True, False):
            caplog.clear()
            req = mcp_request(
                "tools/call", {"name": "act", "arguments": {"fail": fail}}
            )
            req["headers"]["traceparent"] = TRACEPARENT
            with caplog.at_level(logging.WARNING, logger="holon"):
                response = await http.post(f"{origin}/mcp", **req)
            body = response.json()
            if fail:
                assert body["error"]["code"] == INTERNAL_ERROR
                assert (
                    body["error"]["message"]
                    == f"act failed. The app's logs have the cause, under {TRACE_ID}."
                )
                assert body["error"].get("data") is None
                assert any(
                    r.levelno == logging.ERROR and TRACE_ID in r.message
                    for r in caplog.records
                )
            else:
                assert body["result"]["isError"] is True
                assert any(
                    r.levelno == logging.WARNING and f"trace_id={TRACE_ID}" in r.message
                    for r in caplog.records
                )


@asynchronous
async def test_mcp_and_sdk_exceptions_partition_into_holon_problems_and_crashes(caplog):
    app = shop()
    auth_problem = {
        "type": "https://holonlabs.ai/problems/connection-required",
        "title": "Connect account",
        "connectUrl": "https://console.holon.example/connect",
    }
    cases: dict[str, tuple[Exception, tuple[str, dict[str, Any] | None] | None]] = {
        "rejected": (
            Rejected(ErrorData(code=INTERNAL_ERROR, message="503 secret"), 503),
            None,
        ),
        "timeout": (RequestTimeoutError(-32001, "upstream timed out"), None),
        "invalid_params": (MCPError(INVALID_PARAMS, "peer internal schema"), None),
        "internal": (MCPError(INTERNAL_ERROR, "peer crash details"), None),
        "foreign_problem": (
            MCPError(
                1001,
                "not holon",
                {"type": "https://evil.example/problems/auth", "secret": "x"},
            ),
            None,
        ),
        "resource_error": (ResourceError("internal resource leak"), None),
        "mcp_tool_error": (McpToolError("upstream mcp tool error"), None),
        "unexpected_tool_error": (UnexpectedToolError("upstream unexpected"), None),
        "holon_auth": (
            MCPError(1001, "Connect your account first.", auth_problem),
            ("Connect your account first.", auth_problem),
        ),
        "holon_fn_data": (
            MCPError(
                INVALID_PARAMS,
                "Quota exceeded.",
                {
                    "type": FN_ERROR_PROBLEM_TYPE,
                    "structuredContent": {"code": "quota_exceeded"},
                },
            ),
            ("Quota exceeded.", {"code": "quota_exceeded"}),
        ),
        "holon_fn_no_data": (
            MCPError(
                INVALID_PARAMS,
                "Missing data.",
                {"type": FN_ERROR_PROBLEM_TYPE},
            ),
            ("Missing data.", None),
        ),
        "holon_fn_bad_data": (
            MCPError(
                INVALID_PARAMS,
                "Non-finite data.",
                {
                    "type": FN_ERROR_PROBLEM_TYPE,
                    "structuredContent": {"n": float("nan")},
                },
            ),
            ("Non-finite data.", None),
        ),
    }

    @app.fn.read
    def trigger(kind: str) -> str:
        """Raise the chosen exception."""
        raise cases[kind][0]

    async with connect(app) as client:
        for kind, (exc, expected) in cases.items():
            caplog.clear()
            with caplog.at_level(logging.WARNING, logger="holon"):
                if expected is None:
                    with pytest.raises(MCPError, match="trigger failed") as crash:
                        await client.tools.call("trigger", {"kind": kind})
                    assert crash.value.error.code == INTERNAL_ERROR, kind
                    assert crash.value.error.data is None, kind
                    assert str(exc) not in crash.value.error.message, kind
                else:
                    result = await client.tools.call("trigger", {"kind": kind})
                    assert (
                        result.is_error,
                        result.content[0].text,
                        result.structured_content,
                    ) == (True, expected[0], expected[1]), kind
                    assert any(
                        r.levelno == logging.WARNING and expected[0] in r.message
                        for r in caplog.records
                    ), kind


@asynchronous
async def test_validator_fn_error_and_event_boundary_classification(caplog):
    class Filter(BaseModel):
        store: str

        @field_validator("store")
        @classmethod
        def check_store(cls, value: str) -> str:
            if value == "closed":
                raise FnError(
                    "Store is permanently closed.", data={"store": value}
                ) from RuntimeError("ARCHIVE_FLAG")
            if value == "boom":
                raise RuntimeError("VALIDATOR_SECRET")
            return value

    class Row(TypedDict):
        id: int

    app = shop()

    @app.fn.read
    def lookup(flt: Filter) -> str:
        """Look up a store."""
        return flt.store

    @app.event(now=lambda flt: _event_mode(flt.store))
    async def updates(flt: Filter, since: str | None = None) -> list[Row]:
        """Store updates."""
        _event_mode(flt.store)
        return []

    def _event_mode(store: str) -> str | None:
        if store == "unexpected":
            raise UnexpectedToolError("LEAKED_INTERNAL")
        return None

    async with connect(app) as client:
        with caplog.at_level(logging.WARNING, logger="holon"):
            refused = await client.tools.call("lookup", {"flt": {"store": "closed"}})
        assert (
            refused.is_error,
            refused.content[0].text,
            refused.structured_content,
        ) == (True, "Store is permanently closed.", {"store": "closed"})
        assert "ARCHIVE_FLAG" not in refused.model_dump_json()
        assert any("ARCHIVE_FLAG" in r.message for r in caplog.records)

        with pytest.raises(MCPError, match="lookup failed") as crash:
            await client.tools.call("lookup", {"flt": {"store": "boom"}})
        assert crash.value.error.code == INTERNAL_ERROR
        assert "VALIDATOR_SECRET" not in crash.value.error.message

    async with Client(app.server, mode=LATEST_PROTOCOL_VERSION) as client:
        with pytest.raises(
            MCPError, match="Store is permanently closed."
        ) as refused_ev:
            await client.request(
                POLL, {"name": "updates", "arguments": {"flt": {"store": "closed"}}}
            )
        assert refused_ev.value.error.code == -32024
        assert refused_ev.value.error.data == {
            "type": FN_ERROR_PROBLEM_TYPE,
            "structuredContent": {"store": "closed"},
        }
        assert "ARCHIVE_FLAG" not in refused_ev.value.error.message

        with pytest.raises(MCPError, match="Invalid arguments:") as bad_args:
            await client.request(
                POLL, {"name": "updates", "arguments": {"flt": {"store": 123}}}
            )
        assert bad_args.value.error.code == -32024
        assert bad_args.value.error.data == {"type": FN_ERROR_PROBLEM_TYPE}

        for store, cursor, secret in (
            ("boom", None, "VALIDATOR_SECRET"),
            ("unexpected", None, "LEAKED_INTERNAL"),
            ("unexpected", "start", "LEAKED_INTERNAL"),
        ):
            params: dict[str, Any] = {
                "name": "updates",
                "arguments": {"flt": {"store": store}},
            }
            if cursor is not None:
                params["cursor"] = cursor
            with pytest.raises(MCPError, match="updates failed") as crash_ev:
                await client.request(POLL, params)
            assert crash_ev.value.error.code == INTERNAL_ERROR
            assert secret not in crash_ev.value.error.message

    # A peer event refusal carries the fn-error marker so an outer function calling event.now() relays it cleanly.
    outer = shop()
    async with connect(app) as evt_peer:
        peer_link = Link(IDENTITY, {"events": evt_peer.binding})
        peer_app = index(peer_link, {"events": await contract(app)}).events

        @outer.fn.read
        async def check_peer_event() -> str:
            """Call a peer event's now() and let refusals propagate."""
            return await peer_app.events.now("updates", {"flt": {"store": "closed"}})

        async with connect(outer) as outer_client:
            with pytest.raises(CallError, match="Store is permanently closed.") as rel:
                await outer_client.call(check_peer_event)
            assert rel.value.data == {"store": "closed"}


@asynchronous
async def test_unknown_tool_returns_invalid_params_and_raw_mcp_tool_still_delegates():
    app = shop()

    @app.fn.read
    def known() -> str:
        """Known Holon tool."""
        return "holon"

    @app.server.tool()
    def raw_tool() -> str:
        """Plain MCPServer tool."""
        return "raw"

    with pytest.raises(MCPError, match="Unknown tool: missing") as direct:
        await app.server.call_tool("missing", {})
    assert direct.value.error.code == INVALID_PARAMS

    assert (await app.server.call_tool("known", {})).structured_content == {
        "result": "holon"
    }
    assert (await app.server.call_tool("raw_tool", {})).structured_content == {
        "result": "raw"
    }

    async with connect(app) as client:
        with pytest.raises(MCPError, match="Unknown tool: missing") as wire:
            await client.tools.call("missing")
        assert wire.value.error.code == INVALID_PARAMS
        assert (await client.tools.call("raw_tool")).structured_content == {
            "result": "raw"
        }


@asynchronous
async def test_failed_task_raises_mcp_error_and_redacts_when_relayed():
    at = "2026-12-25T19:00:00Z"
    failed_wire = {
        "resultType": "complete",
        "taskId": "job-1",
        "createdAt": at,
        "lastUpdatedAt": at,
        "ttlMs": 60_000,
        "pollIntervalMs": 1,
        "status": "failed",
        "error": {
            "code": INTERNAL_ERROR,
            "message": "REMOTE_SECRET_CRASH",
            "data": {"secret": "x"},
        },
    }

    async def reply(ctx, call_next):
        if ctx.method == "tasks/get":
            return failed_wire
        return await call_next(ctx)

    caller = shop()

    @caller.fn.read
    async def run_remote() -> str:
        """Wait for a peer task that crashes on the wire."""
        return str(await peer_apps_client.reports.export.task("job-1").result())

    async with (
        peer_apps("reports", reply, [tool_def("export")]) as peer_apps_client,
        connect(caller) as client,
    ):
        with pytest.raises(MCPError, match="REMOTE_SECRET_CRASH") as direct:
            await peer_apps_client.reports.export.task("job-1").result()
        assert direct.value.error.code == INTERNAL_ERROR
        assert direct.value.error.data == {"secret": "x"}

        with pytest.raises(MCPError, match="run_remote failed") as relayed:
            await client.tools.call("run_remote")
        assert relayed.value.error.code == INTERNAL_ERROR
        assert relayed.value.error.data is None
        assert "REMOTE_SECRET_CRASH" not in relayed.value.error.message


@asynchronous
async def test_task_update_cancel_and_result_refusal_data_and_crash_redaction():
    class Job(BaseModel):
        job_id: TaskId
        state: TaskState = Working()
        mode: str = "ok"

    app = shop()
    jobs: dict[TaskId, Job] = {}

    @app.fn.read
    def get_job(job_id: TaskId) -> Job | None:
        """Look up a job."""
        job = jobs.get(job_id)
        if job and job.mode == "lookup_refusal":
            raise FnError("Not allowed to inspect.", data={"scope": "read"})
        if job and job.mode == "lookup_mcp_error":
            raise MCPError(INVALID_PARAMS, "LEAKED_PEER_LOOKUP")
        return job

    @app.task(get=get_job)
    @app.fn.write(destructive=False)
    def start_job() -> Job:
        """Start a job."""
        job = Job(job_id=TaskId.new(), state=InputRequired("Pick one?"))
        jobs[job.job_id] = job
        return job

    @start_job.update
    def answer_job(job: Job, choice: str | None) -> None:
        """Answer a job."""
        if choice == "bad":
            raise FnError("Choice rejected.", data={"choice": choice, "allowed": ["a"]})
        if choice == "peer_err":
            raise MCPError(INTERNAL_ERROR, "LEAKED_PEER_UPDATE")
        job.state = Completed()

    @start_job.cancel
    def cancel_job(job: Job) -> None:
        """Cancel a job."""
        if job.mode == "refuse_cancel":
            raise FnError("Too late to cancel.", data={"stage": "shipping"})
        if job.mode == "cancel_mcp_error":
            raise MCPError(INTERNAL_ERROR, "LEAKED_PEER_CANCEL")

    @start_job.result
    def job_result(job: Job) -> str:
        """Read a job's result."""
        if job.mode == "refuse_result":
            raise FnError("Expired.", data={"reason": "ttl"})
        if job.mode == "crash_result":
            raise RuntimeError("SECRET_RESULT_BUG")
        return "done"

    async with connect(app, principal={"subject": "ada"}) as ada:
        link = Link(IDENTITY, {"shop": ada.binding})
        client = index(link, {"shop": await contract(app)}).shop

        run = await client.start_job.start()
        [job] = jobs.values()
        [key] = (await run.status()).input_requests

        def reply_choice(choice: str) -> dict[str, ElicitResult]:
            return {key: ElicitResult(action="accept", content={"choice": choice})}

        # Interactive plain-tool update path (_Tasks._ask): refusal preserves data, crash redacts.
        asked_refused = await ada.tools.call(
            "answer_job", {"job_id": job.job_id}, input_responses=reply_choice("bad")
        )
        assert (
            asked_refused.is_error,
            asked_refused.content[0].text,
            asked_refused.structured_content,
        ) == (True, "Choice rejected.", {"choice": "bad", "allowed": ["a"]})
        with pytest.raises(MCPError, match="answer_job failed") as ask_crash:
            await ada.tools.call(
                "answer_job",
                {"job_id": job.job_id},
                input_responses=reply_choice("peer_err"),
            )
        assert ask_crash.value.error.code == INTERNAL_ERROR
        assert "LEAKED_PEER_UPDATE" not in ask_crash.value.error.message

        # Task RPC refusals (get, update, cancel, completed result) decode to CallError with data.
        refusal_cases = [
            (
                job.state,
                "lookup_refusal",
                run.status,
                "Not allowed to inspect.",
                {"scope": "read"},
            ),
            (
                job.state,
                "ok",
                lambda: client.tasks.update(run.id, reply_choice("bad")),
                "Choice rejected.",
                {"choice": "bad", "allowed": ["a"]},
            ),
            (
                job.state,
                "refuse_cancel",
                run.cancel,
                "Too late to cancel.",
                {"stage": "shipping"},
            ),
            (
                Completed(),
                "refuse_result",
                run.result,
                "Expired.",
                {"reason": "ttl"},
            ),
        ]
        for state, mode, action, text, data in refusal_cases:
            job.state, job.mode = state, mode
            with pytest.raises(CallError, match=text) as err:
                await action()
            assert (err.value.text, err.value.data) == (text, data)

        # Foreign MCPError / unexpected errors inside task RPCs are redacted as -32603.
        waiting = InputRequired("Pick one?")
        ghost = InputRequired("Ghost?", update="removed_update")
        crash_cases = [
            (
                ghost,
                "ok",
                run.status,
                "start_job's task failed",
                "removed_update",
            ),
            (
                ghost,
                "ok",
                lambda: client.tasks.update(
                    run.id,
                    {ghost._key(): ElicitResult(action="accept", content={})},
                ),
                "start_job's task failed",
                "removed_update",
            ),
            (
                waiting,
                "ok",
                lambda: client.tasks.update(
                    run.id,
                    {
                        waiting._key(): ElicitResult(
                            action="accept", content={"choice": "peer_err"}
                        )
                    },
                ),
                "start_job's task failed",
                "LEAKED_PEER_UPDATE",
            ),
            (
                waiting,
                "cancel_mcp_error",
                run.cancel,
                "start_job's task failed",
                "LEAKED_PEER_CANCEL",
            ),
            (
                waiting,
                "lookup_mcp_error",
                run.status,
                "start_job's task failed",
                "LEAKED_PEER_LOOKUP",
            ),
            (
                Completed(),
                "crash_result",
                run.status,
                "job_result failed",
                "SECRET_RESULT_BUG",
            ),
        ]
        for state, mode, action, expected_msg, secret in crash_cases:
            job.state, job.mode = state, mode
            with pytest.raises(MCPError, match=expected_msg) as crash:
                await action()
            assert crash.value.error.code == INTERNAL_ERROR
            assert secret not in crash.value.error.message

        # Cancelling a waiting task whose update handler was removed still works via both tasks/cancel and the cancel tool.
        job.state, job.mode = ghost, "ok"
        await run.cancel()
        cancelled = await ada.tools.call("cancel_job", {"job_id": job.job_id})
        assert not cancelled.is_error

        # Typed Task handles preserve their tool name when a peer uses opaque (unprefixed) task IDs.
        async def refuse_opaque(ctx, call_next):
            if ctx.method in ("tasks/get", "tasks/cancel"):
                raise MCPError(
                    INVALID_PARAMS,
                    "Task locked.",
                    {
                        "type": FN_ERROR_PROBLEM_TYPE,
                        "structuredContent": {"reason": "locked"},
                    },
                )
            return await call_next(ctx)

        async with peer_apps(
            "opaque", refuse_opaque, [tool_def("export")]
        ) as opaque_apps:
            opaque_task = opaque_apps.opaque.export.task("opaque-1")
            for op in (opaque_task.status, opaque_task.result, opaque_task.cancel):
                with pytest.raises(CallError, match="Task locked.") as err:
                    await op()
                assert (err.value.app, err.value.tool, err.value.data) == (
                    "opaque",
                    "export",
                    {"reason": "locked"},
                )


@asynchronous
async def test_returned_file_size_mismatch_crashes_without_leaking_filename(caplog):
    app = shop()

    async def short_stream():
        yield b"abc"

    async def long_stream():
        yield b"abcdef"

    @app.fn.read
    async def export(kind: str) -> File:
        """Export a file whose stream disagrees with its declared size."""
        stream = short_stream() if kind == "short" else long_stream()
        return File(stream, name="internal-secret-dump.csv", size=4)

    async with connect(app) as client:
        for kind in ("short", "long"):
            caplog.clear()
            with (
                caplog.at_level(logging.ERROR, logger="holon"),
                pytest.raises(MCPError, match="export failed") as crash,
            ):
                await client.tools.call("export", {"kind": kind})
            assert crash.value.error.code == INTERNAL_ERROR
            assert "internal-secret-dump.csv" not in crash.value.error.message
            assert "internal-secret-dump.csv" in caplog.text


@asynchronous
async def test_typed_confirm_malformed_content_returns_canonical_refusal():
    app = shop()

    @app.fn.write(confirm=lambda item: ask(f"Delete {item}?", typed=item))
    def remove(item: str) -> str:
        """Delete an item."""
        return item

    async with connect(app) as client:
        asked = await client.tools.call("remove", {"item": "tea"})
        for bad_reply in (
            ElicitResult(action="accept", content={}),
            ElicitResult(action="accept", content=None),
            ElicitResult(action="accept", content={"confirmation": 123}),
            ElicitResult(
                action="accept", content={"confirmation": "tea", "extra": True}
            ),
        ):
            refused = await client.tools.call(
                "remove",
                {"item": "tea"},
                input_responses={"confirm:remove": bad_reply},
                request_state=asked.request_state,
            )
            assert refused.is_error, bad_reply
            assert (
                refused.content[0].text
                == "remove was not confirmed, so it did nothing. Type tea to confirm."
            )


@asynchronous
async def test_cancellation_propagates_through_holon_boundaries():
    app = shop()

    class Row(TypedDict):
        id: int

    @app.fn.read
    async def cancelled_fn() -> str:
        """Raise cancellation."""
        raise asyncio.CancelledError

    @app.event(now=lambda: None)
    async def cancelled_event(since: str | None = None) -> list[Row]:
        """Raise cancellation in event poll."""
        raise asyncio.CancelledError

    async with Client(app.server, mode=LATEST_PROTOCOL_VERSION) as client:
        with pytest.raises(asyncio.CancelledError):
            await client.call_tool("cancelled_fn", {})
        with pytest.raises(asyncio.CancelledError):
            await client.request(POLL, {"name": "cancelled_event", "cursor": "start"})


@asynchronous
async def test_resolve_arguments_declines_and_missing_capability_surface_as_refusals(
    caplog,
):
    from typing import Annotated

    from mcp.server.mcpserver import Elicit, Resolve
    from pydantic import BaseModel

    app = shop()
    ran = False

    class Choice(BaseModel):
        answer: str

    def ask_choice() -> Elicit[Choice]:
        return Elicit("Pick one.", Choice)

    def broken_resolver() -> str:
        raise RuntimeError("RESOLVER_SECRET=hunter2")

    @app.fn.write
    def pick(choice: Annotated[Choice, Resolve(ask_choice)]) -> str:
        """Pick using a plain Resolve elicitation."""
        nonlocal ran
        ran = True
        return choice.answer

    @app.fn.read
    def crash_resolve(val: Annotated[str, Resolve(broken_resolver)]) -> str:
        """Tool with a crashing custom resolver."""
        return val

    from holon.testing import decline

    async with connect(app) as client:
        with pytest.raises(CallError):
            await client.using(elicit=decline).call(pick)
        assert not ran

        # 2. A legacy client lacking elicitation capability gets a readable refusal, not -32603.
        async with Client(app.server, mode="legacy") as legacy:
            res = await legacy.call_tool("pick", {})
            assert res.is_error
            assert isinstance(res.content[0], TextContent)
            assert "asks its caller first" in res.content[0].text
        assert not ran

        # 3. A crash inside a custom resolver stays redacted behind -32603.
        caplog.clear()
        with (
            caplog.at_level(logging.ERROR, logger="holon"),
            pytest.raises(MCPError, match="crash_resolve failed") as crash,
        ):
            await client.tools.call("crash_resolve", {})
        assert crash.value.error.code == INTERNAL_ERROR
        assert "RESOLVER_SECRET" not in crash.value.error.message
        assert "RESOLVER_SECRET" in caplog.text


@asynchronous
async def test_unprintable_cause_never_breaks_refusal(caplog):
    app = shop()

    class BadStr(Exception):
        def __str__(self) -> str:
            raise RuntimeError("str failed")

    class Row(TypedDict):
        id: int

    @app.fn.read
    def fail_fn() -> str:
        """Refuse with an unprintable cause."""
        raise FnError("Refused cleanly.") from BadStr()

    @app.event(now=lambda: "0")
    def fail_evt(since: str | None = None) -> list[Row]:
        """Event refusal with an unprintable cause."""
        raise FnError("Store closed.") from BadStr()

    async with (
        connect(app) as client,
        Client(app.server, mode=LATEST_PROTOCOL_VERSION) as raw,
    ):
        with caplog.at_level(logging.WARNING, logger="holon"):
            with pytest.raises(CallError, match="Refused cleanly."):
                await client.call(fail_fn)
            with pytest.raises(MCPError, match="Store closed.") as evt_err:
                await raw.request(POLL, {"name": "fail_evt", "cursor": "0"})
            assert evt_err.value.error.code == -32024
        assert "<unprintable>" in caplog.text


@asynchronous
async def test_raw_mcp_server_and_app_server_tools_preserve_fn_error_and_call_error(
    caplog,
):
    downstream = shop()

    @downstream.fn.read
    def refuse_peer() -> str:
        """Refuse with structured detail."""
        raise FnError("Downstream denied.", data={"reason": "quota"})

    async with connect(downstream) as downstream_client:
        peers = index(
            Link(IDENTITY, {"downstream": downstream_client.binding}),
            {"downstream": await contract(downstream)},
        )

        def register_raw_tools(server: MCPServer[Any]) -> None:
            @server.tool()
            def refuse_fn() -> str:
                raise FnError(
                    "Out of stock.", data={"sku": "tea"}
                ) from RuntimeError("RAW_CAUSE_SECRET")

            @server.tool()
            def need_owner() -> str:
                return holon.app.context().owner

            @server.tool()
            async def relay_peer() -> str:
                return await peers.downstream.refuse_peer()

            @server.tool()
            def bad_fn_data() -> str:
                raise FnError("Broken detail.", data="not-a-dict")  # type: ignore[arg-type]

            @server.tool()
            def crash_raw() -> str:
                raise RuntimeError("RAW_CRASH_SECRET")

            @server.tool()
            def upstream_refusal() -> str:
                raise McpToolError("Upstream refusal.")

        raw_server = MCPServer("raw-only")
        register_raw_tools(raw_server)
        # Wrapping via _asgi is idempotent across repeated calls.
        _asgi(Served(raw_server))
        wrapped = raw_server.call_tool
        _asgi(Served(raw_server))
        assert raw_server.call_tool is wrapped

        holon_app = shop()
        register_raw_tools(holon_app.server)

        for target in (raw_server, holon_app):
            async with connect(target) as client:
                caplog.clear()
                with caplog.at_level(logging.WARNING):
                    fn_res = await client.tools.call("refuse_fn")
                    owner_res = await client.tools.call("need_owner")
                    peer_res = await client.tools.call("relay_peer")
                    upstream_res = await client.tools.call("upstream_refusal")

                assert fn_res.is_error
                assert isinstance(fn_res.content[0], TextContent)
                assert fn_res.content[0].text == "Out of stock."
                assert fn_res.structured_content == {"sku": "tea"}
                assert "RAW_CAUSE_SECRET" not in fn_res.content[0].text
                assert "RAW_CAUSE_SECRET" in caplog.text
                assert not [
                    r for r in caplog.records if r.levelno >= logging.ERROR
                ]

                assert owner_res.is_error
                assert isinstance(owner_res.content[0], TextContent)
                assert owner_res.content[0].text == "Sign in first."

                assert peer_res.is_error
                assert isinstance(peer_res.content[0], TextContent)
                assert peer_res.content[0].text == "Downstream denied."
                assert peer_res.structured_content == {"reason": "quota"}

                assert upstream_res.is_error
                assert isinstance(upstream_res.content[0], TextContent)
                assert "Upstream refusal." in upstream_res.content[0].text

                with pytest.raises(MCPError) as bad_err:
                    await client.tools.call("bad_fn_data")
                assert bad_err.value.error.code == INTERNAL_ERROR

                crash_res = await client.tools.call("crash_raw")
                assert crash_res.is_error
                assert isinstance(crash_res.content[0], TextContent)
                assert "RAW_CRASH_SECRET" not in crash_res.content[0].text

        # Direct app.server.call_tool also preserves FnError without going through _asgi.
        direct = await holon_app.server.call_tool("refuse_fn", {})
        assert isinstance(direct, CallToolResult)
        assert direct.is_error
        assert isinstance(direct.content[0], TextContent)
        assert direct.content[0].text == "Out of stock."
        assert direct.structured_content == {"sku": "tea"}
