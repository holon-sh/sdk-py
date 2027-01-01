"""Error boundary contracts: ``FnError``, ``CallError``, trace correlation, and wire projections."""

import asyncio
import dataclasses
import logging
from collections.abc import Awaitable, Iterator, Mapping
from typing import Annotated, Any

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
from mcp.server import MCPServer, MethodMiddleware
from mcp.server.extension import Extension
from mcp.server.mcpserver import Context as McpContext
from mcp.server.mcpserver import Elicit, Resolve
from mcp.server.mcpserver.exceptions import ResourceError, UnexpectedToolError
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
from pydantic import BaseModel, computed_field, field_serializer, field_validator
from relay import POLL
from typing_extensions import TypedDict

import holon.app
import holon.testing
from holon._client import Link
from holon._errors import FN_ERROR_PROBLEM_TYPE, Rejected, tool_error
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
from holon.serve import _asgi, load
from holon.testing import connect, decline

TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
TRACEPARENT = f"00-{TRACE_ID}-00f067aa0ba902b7-01"


class _Row(TypedDict):
    id: int


def shop() -> App:
    return App("com.example/shop", version="1", description="Shop")


def _assert_refusal(
    result: CallToolResult | InputRequiredResult,
    text: str,
    data: dict[str, Any] | None = None,
    *,
    forbidden: tuple[str, ...] = (),
) -> None:
    assert isinstance(result, CallToolResult)
    assert result.is_error is True
    assert result.content and isinstance(result.content[0], TextContent)
    assert result.content[0].text == text
    assert result.structured_content == data
    dumped = result.model_dump_json()
    for secret in forbidden:
        assert secret not in dumped


async def _assert_crash(
    coro: Awaitable[Any],
    tool_name: str,
    *forbidden: str,
) -> MCPError:
    with pytest.raises(MCPError, match=f"{tool_name} failed") as crash:
        await coro
    assert crash.value.error.code == INTERNAL_ERROR
    assert crash.value.error.data is None
    for secret in forbidden:
        assert secret not in crash.value.error.message
    return crash.value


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

    asked = CallError("shop", "price", InputRequiredResult(request_state="s"))
    assert (asked.text, asked.data, asked.cancelled) == (None, None, False)
    assert str(asked) == "shop.price: additional input required"


@asynchronous
async def test_fn_error_data_cause_logging_and_invalid_data_crash(caplog):
    class BrokenMapping(Mapping[str, Any]):
        def __getitem__(self, key: str) -> Any:
            raise KeyError(key)

        def __iter__(self) -> Iterator[str]:
            raise RuntimeError("BROKEN_MAPPING")

        def __len__(self) -> int:
            return 1

    circular: dict[str, Any] = {}
    circular["self"] = circular
    bad_payloads: dict[str, Any] = {
        "str": "not-a-dict",
        "list": ["not", "an", "object"],
        "nan": {"n": float("nan")},
        "inf": {"n": float("inf")},
        "unserializable": {"obj": object()},
        "broken_mapping": BrokenMapping(),
        "surrogate_val": {"bad": "\ud800"},
        "surrogate_key": {"\udfff": "v"},
        "int_key": {"1": "orig", 1: "overwrite"},
        "none_key": {None: "x"},
        "bool_key": {False: "x"},
        "nested_non_str_key": {"outer": {1: "inner"}},
        "circular": circular,
    }

    raw = MCPServer("strict-raw")
    app = shop()

    @app.fn.read
    def fail(mode: str) -> str:
        """Fail in several ways."""
        if mode == "data":
            raise FnError(
                "Out of stock.", data={"code": "out_of_stock", "remaining": 0}
            )
        if mode == "unicode":
            raise FnError("Out of tea.", data={"emoji": "🍵"})
        if mode == "cause":
            raise FnError("Database unavailable.") from RuntimeError(
                "SECRET_DB_PASSWORD"
            )
        if mode == "huge_cause":
            raise FnError("Too big.") from RuntimeError("X" * 5000)
        raise FnError("BAD_DATA_SECRET", data=bad_payloads[mode])

    for server in (raw, app.server):

        @server.tool()
        def raw_fail(mode: str) -> str:
            if mode == "unicode":
                raise FnError("Out of tea.", data={"emoji": "🍵"})
            raise FnError("BAD_DATA_SECRET", data=bad_payloads[mode])

    async with connect(raw) as cr, connect(app) as ca:
        with pytest.raises(CallError, match="Out of stock.") as refused:
            await ca.call(fail, mode="data")
        assert (
            refused.value.app,
            refused.value.tool,
            refused.value.text,
            refused.value.data,
            refused.value.cancelled,
        ) == (
            "app",
            "fail",
            "Out of stock.",
            {"code": "out_of_stock", "remaining": 0},
            False,
        )

        caplog.clear()
        with caplog.at_level(logging.WARNING, logger="holon"):
            _assert_refusal(
                await ca.tools.call("fail", {"mode": "cause"}),
                "Database unavailable.",
                forbidden=("SECRET_DB_PASSWORD",),
            )
        assert any(
            r.levelno == logging.WARNING and "SECRET_DB_PASSWORD" in r.message
            for r in caplog.records
        )

        caplog.clear()
        with caplog.at_level(logging.WARNING, logger="holon"):
            _assert_refusal(
                await ca.tools.call("fail", {"mode": "huge_cause"}),
                "Too big.",
                forbidden=("XXXX",),
            )
        assert any(
            r.levelno == logging.WARNING
            and "X" * 5000 not in r.message
            and r.message.endswith("...")
            for r in caplog.records
        )

        for client, tool_name in ((cr, "raw_fail"), (ca, "raw_fail"), (ca, "fail")):
            _assert_refusal(
                await client.tools.call(tool_name, {"mode": "unicode"}),
                "Out of tea.",
                {"emoji": "🍵"},
            )
            for kind in bad_payloads:
                caplog.clear()
                with caplog.at_level(logging.WARNING, logger="holon"):
                    crash = await _assert_crash(
                        client.tools.call(tool_name, {"mode": kind}),
                        tool_name,
                        "BAD_DATA_SECRET",
                    )
                assert crash.error.message in caplog.text, kind
                assert any(r.levelno >= logging.ERROR for r in caplog.records), kind
                assert not any(r.levelno == logging.WARNING for r in caplog.records), (
                    kind
                )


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
                body = (await http.post(f"{origin}/mcp", **req)).json()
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
            MCPError(INVALID_PARAMS, "Missing data.", {"type": FN_ERROR_PROBLEM_TYPE}),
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
                    await _assert_crash(
                        client.tools.call("trigger", {"kind": kind}),
                        "trigger",
                        str(exc),
                    )
                else:
                    _assert_refusal(
                        await client.tools.call("trigger", {"kind": kind}),
                        expected[0],
                        expected[1],
                    )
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

    def _event_mode(store: str) -> str | None:
        if store == "unexpected":
            raise UnexpectedToolError("LEAKED_INTERNAL")
        return None

    app = shop()

    @app.fn.read
    def lookup(flt: Filter) -> str:
        """Look up a store."""
        return flt.store

    @app.event(now=lambda flt: _event_mode(flt.store))
    async def updates(flt: Filter, since: str | None = None) -> list[_Row]:
        """Store updates."""
        _event_mode(flt.store)
        return []

    async with connect(app) as client:
        with caplog.at_level(logging.WARNING, logger="holon"):
            _assert_refusal(
                await client.tools.call("lookup", {"flt": {"store": "closed"}}),
                "Store is permanently closed.",
                {"store": "closed"},
                forbidden=("ARCHIVE_FLAG",),
            )
        assert any("ARCHIVE_FLAG" in r.message for r in caplog.records)
        await _assert_crash(
            client.tools.call("lookup", {"flt": {"store": "boom"}}),
            "lookup",
            "VALIDATOR_SECRET",
        )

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
                **({"cursor": cursor} if cursor is not None else {}),
            }
            await _assert_crash(client.request(POLL, params), "updates", secret)

    # A peer event refusal carries the fn-error marker so an outer function calling event.now() relays it cleanly.
    outer = shop()
    async with connect(app) as evt_peer:
        peer_app = index(
            Link(IDENTITY, {"events": evt_peer.binding}),
            {"events": await contract(app)},
        ).events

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
        return failed_wire if ctx.method == "tasks/get" else await call_next(ctx)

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
        assert (direct.value.error.code, direct.value.error.data) == (
            INTERNAL_ERROR,
            {"secret": "x"},
        )
        await _assert_crash(
            client.tools.call("run_remote"), "run_remote", "REMOTE_SECRET_CRASH"
        )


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
        client = index(
            Link(IDENTITY, {"shop": ada.binding}), {"shop": await contract(app)}
        ).shop
        run = await client.start_job.start()
        [job] = jobs.values()
        [key] = (await run.status()).input_requests

        def reply_choice(choice: str) -> dict[str, ElicitResult]:
            return {key: ElicitResult(action="accept", content={"choice": choice})}

        # Interactive plain-tool update path (_Tasks._ask): refusal preserves data, crash redacts.
        _assert_refusal(
            await ada.tools.call(
                "answer_job",
                {"job_id": job.job_id},
                input_responses=reply_choice("bad"),
            ),
            "Choice rejected.",
            {"choice": "bad", "allowed": ["a"]},
        )
        await _assert_crash(
            ada.tools.call(
                "answer_job",
                {"job_id": job.job_id},
                input_responses=reply_choice("peer_err"),
            ),
            "answer_job",
            "LEAKED_PEER_UPDATE",
        )

        # Task RPC refusals (get, update, cancel, completed result) decode to CallError with data.
        for state, mode, action, text, data in (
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
            (Completed(), "refuse_result", run.result, "Expired.", {"reason": "ttl"}),
        ):
            job.state, job.mode = state, mode
            with pytest.raises(CallError, match=text) as err:
                await action()
            assert (err.value.text, err.value.data) == (text, data)

        # Foreign MCPError / unexpected errors inside task RPCs are redacted as -32603.
        waiting = InputRequired("Pick one?")
        ghost = InputRequired("Ghost?", update="removed_update")
        for state, mode, action, expected_name, secret in (
            (ghost, "ok", run.status, "start_job's task", "removed_update"),
            (
                ghost,
                "ok",
                lambda: client.tasks.update(
                    run.id, {ghost._key(): ElicitResult(action="accept", content={})}
                ),
                "start_job's task",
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
                "start_job's task",
                "LEAKED_PEER_UPDATE",
            ),
            (
                waiting,
                "cancel_mcp_error",
                run.cancel,
                "start_job's task",
                "LEAKED_PEER_CANCEL",
            ),
            (
                waiting,
                "lookup_mcp_error",
                run.status,
                "start_job's task",
                "LEAKED_PEER_LOOKUP",
            ),
            (
                Completed(),
                "crash_result",
                run.status,
                "job_result",
                "SECRET_RESULT_BUG",
            ),
        ):
            job.state, job.mode = state, mode
            await _assert_crash(action(), expected_name, secret)

        # Cancelling a waiting task whose update handler was removed still works via both tasks/cancel and the cancel tool.
        job.state, job.mode = ghost, "ok"
        await run.cancel()
        assert not (await ada.tools.call("cancel_job", {"job_id": job.job_id})).is_error

        # Explicit typed-handle tool_name wins over opaque task IDs (including colon-bearing ones);
        # untyped tasks.{get,update,cancel} falls back to task-ID prefix, then method name.
        async def refuse_opaque(ctx, call_next):
            if ctx.method in ("tasks/get", "tasks/update", "tasks/cancel"):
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
            for task_id in ("opaque-1", "urn:task:123"):
                opaque_task = opaque_apps.opaque.export.task(task_id)
                for op in (opaque_task.status, opaque_task.result, opaque_task.cancel):
                    with pytest.raises(CallError, match="Task locked.") as err:
                        await op()
                    assert (err.value.app, err.value.tool, err.value.data) == (
                        "opaque",
                        "export",
                        {"reason": "locked"},
                    )

            untyped = opaque_apps.opaque.tasks
            for call, expected_tool in (
                (untyped.get("export:job-1"), "export"),
                (untyped.update("export:job-1", {}), "export"),
                (untyped.cancel("export:job-1"), "export"),
                (untyped.get("opaque-1"), "tasks/get"),
                (untyped.update("opaque-1", {}), "tasks/update"),
                (untyped.cancel(":job-1"), "tasks/cancel"),
            ):
                with pytest.raises(CallError, match="Task locked.") as err:
                    await call
                assert (err.value.app, err.value.tool, err.value.data) == (
                    "opaque",
                    expected_tool,
                    {"reason": "locked"},
                )


@asynchronous
async def test_returned_file_size_mismatch_crashes_without_leaking_filename(caplog):
    app = shop()

    async def chunks(data: bytes):
        yield data

    @app.fn.read
    async def export(kind: str) -> File:
        """Export a file whose stream disagrees with its declared size."""
        return File(
            chunks(b"abc" if kind == "short" else b"abcdef"),
            name="internal-secret-dump.csv",
            size=4,
        )

    async with connect(app) as client:
        for kind in ("short", "long"):
            caplog.clear()
            with caplog.at_level(logging.ERROR, logger="holon"):
                await _assert_crash(
                    client.tools.call("export", {"kind": kind}),
                    "export",
                    "internal-secret-dump.csv",
                )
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
            _assert_refusal(
                await client.tools.call(
                    "remove",
                    {"item": "tea"},
                    input_responses={"confirm:remove": bad_reply},
                    request_state=asked.request_state,
                ),
                "remove was not confirmed, so it did nothing. Type tea to confirm.",
            )


@asynchronous
async def test_cancellation_propagates_through_holon_boundaries():
    app = shop()

    @app.fn.read
    async def cancelled_fn() -> str:
        """Raise cancellation."""
        raise asyncio.CancelledError

    @app.event(now=lambda: None)
    async def cancelled_event(since: str | None = None) -> list[_Row]:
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

    async with connect(app) as client:
        caplog.clear()
        with (
            caplog.at_level(logging.WARNING, logger="holon"),
            pytest.raises(
                CallError,
                match="Resolver for parameter 'choice' could not resolve: elicitation was decline",
            ),
        ):
            await client.using(elicit=decline).call(pick)
        assert not ran
        assert not [r for r in caplog.records if r.levelno >= logging.ERROR]

        # A legacy client lacking elicitation capability gets a readable refusal, not -32603.
        async with Client(app.server, mode="legacy") as legacy:
            res = await legacy.call_tool("pick", {})
            assert res.is_error and isinstance(res.content[0], TextContent)
            assert "asks its caller first" in res.content[0].text
        assert not ran

        # A crash inside a custom resolver stays redacted behind -32603.
        caplog.clear()
        with caplog.at_level(logging.ERROR, logger="holon"):
            await _assert_crash(
                client.tools.call("crash_resolve", {}),
                "crash_resolve",
                "RESOLVER_SECRET",
            )
        assert "RESOLVER_SECRET" in caplog.text


@asynchronous
async def test_unprintable_cause_never_breaks_refusal(caplog):
    app = shop()

    class BadStr(Exception):
        def __str__(self) -> str:
            raise RuntimeError("str failed")

    @app.fn.read
    def fail_fn() -> str:
        """Refuse with an unprintable cause."""
        raise FnError("Refused cleanly.") from BadStr()

    @app.event(now=lambda: "0")
    def fail_evt(since: str | None = None) -> list[_Row]:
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
async def test_raw_mcp_server_and_app_server_tools_project_holon_errors(caplog):
    downstream = shop()

    @downstream.fn.read
    def refuse_peer() -> str:
        """Refuse with structured detail."""
        raise FnError("Downstream denied.", data={"reason": "quota"})

    def closed_now() -> str | None:
        raise FnError("Store closed.", data={"store": "sf"})

    @downstream.event(now=closed_now)
    def updates(since: str | None = None) -> list[_Row]:
        """Store updates."""
        return []

    auth_problem = {
        "type": "https://holonlabs.ai/problems/connection-required",
        "title": "Connect account",
        "connectUrl": "https://console.holon.example/connect",
    }
    foreign_problem = {
        "type": "https://evil.example/problems/custom",
        "detail": "untouched",
    }

    async with connect(downstream) as downstream_client:
        peer = index(
            Link(IDENTITY, {"downstream": downstream_client.binding}),
            {"downstream": await contract(downstream)},
        ).downstream

        raw_server = MCPServer("raw-only")
        holon_app = shop()
        for server in (raw_server, holon_app.server):

            @server.tool()
            def refuse_fn() -> str:
                raise FnError("Out of stock.", data={"sku": "tea"}) from RuntimeError(
                    "RAW_CAUSE_SECRET"
                )

            @server.tool()
            def need_owner() -> str:
                return holon.app.context().owner

            @server.tool()
            async def relay_peer() -> str:
                return await peer.refuse_peer()

            @server.tool()
            async def peer_event() -> str:
                return await peer.events.now("updates")

            @server.tool()
            def holon_auth() -> str:
                raise MCPError(1001, "Connect account.", auth_problem)

            @server.tool()
            def plain_mcp_err() -> str:
                raise MCPError(INVALID_PARAMS, "Plain invalid params.")

            @server.tool()
            def foreign_mcp_err() -> str:
                raise MCPError(1001, "Foreign problem.", foreign_problem)

            @server.tool()
            def crash_raw() -> str:
                raise RuntimeError("RAW_CRASH_SECRET")

            @server.tool()
            def upstream_refusal() -> str:
                raise McpToolError("Upstream refusal.")

        # Boundary installation is idempotent and leaves server.call_tool untouched.
        _asgi(Served(raw_server))
        installed_handler = raw_server._handle_call_tool
        middleware_count = len(raw_server.middleware)
        _asgi(Served(raw_server))
        assert "call_tool" not in vars(raw_server)
        assert raw_server._handle_call_tool is installed_handler
        assert len(raw_server.middleware) == middleware_count

        for target in (raw_server, holon_app):
            async with connect(target) as client:
                caplog.clear()
                with caplog.at_level(logging.WARNING):
                    _assert_refusal(
                        await client.tools.call("refuse_fn"),
                        "Out of stock.",
                        {"sku": "tea"},
                        forbidden=("RAW_CAUSE_SECRET",),
                    )
                    _assert_refusal(
                        await client.tools.call("need_owner"), "Sign in first."
                    )
                    _assert_refusal(
                        await client.tools.call("relay_peer"),
                        "Downstream denied.",
                        {"reason": "quota"},
                    )
                    _assert_refusal(
                        await client.tools.call("peer_event"),
                        "Store closed.",
                        {"store": "sf"},
                    )
                    _assert_refusal(
                        await client.tools.call("holon_auth"),
                        "Connect account.",
                        auth_problem,
                    )
                    upstream_res = await client.tools.call("upstream_refusal")

                assert "RAW_CAUSE_SECRET" in caplog.text
                assert not [r for r in caplog.records if r.levelno >= logging.ERROR]
                assert upstream_res.is_error and isinstance(
                    upstream_res.content[0], TextContent
                )
                assert "Upstream refusal." in upstream_res.content[0].text

                with pytest.raises(MCPError, match="Plain invalid params.") as plain:
                    await client.tools.call("plain_mcp_err")
                assert plain.value.error.code == INVALID_PARAMS

                with pytest.raises(MCPError, match="Foreign problem.") as foreign:
                    await client.tools.call("foreign_mcp_err")
                assert (foreign.value.error.code, foreign.value.error.data) == (
                    1001,
                    foreign_problem,
                )

                crash_res = await client.tools.call("crash_raw")
                assert crash_res.is_error and isinstance(
                    crash_res.content[0], TextContent
                )
                assert "RAW_CRASH_SECRET" not in crash_res.content[0].text

        # Direct server.call_tool preserves upstream's raising contract (McpToolError, not UnexpectedToolError).
        for srv in (raw_server, holon_app.server):
            with pytest.raises(McpToolError, match="Out of stock.") as direct:
                await srv.call_tool("refuse_fn", {})
            assert not isinstance(direct.value, UnexpectedToolError)


@asynchronous
async def test_nested_call_tool_aborts_outer_tool_and_preserves_raising_contract():
    shipped: list[str] = []
    for target in (MCPServer("nested-raw"), shop()):
        server = target.server if isinstance(target, App) else target
        shipped.clear()

        @server.tool()
        def charge_fn() -> dict[str, str]:
            raise FnError("Card declined.", data={"reason": "insufficient_funds"})

        @server.tool()
        def charge_peer() -> dict[str, str]:
            raise CallError(
                "payments",
                "charge",
                tool_error("Peer declined.", data={"reason": "limit"}),
            )

        @server.tool()
        async def checkout_fn(ctx: McpContext[Any, Any]) -> str:
            await ctx.mcp_server.call_tool("charge_fn", {}, ctx._nested_invocation())
            shipped.append("fn")
            return "shipped"

        @server.tool()
        async def checkout_peer(ctx: McpContext[Any, Any]) -> str:
            await ctx.mcp_server.call_tool("charge_peer", {}, ctx._nested_invocation())
            shipped.append("peer")
            return "shipped"

        async with connect(target) as client:
            _assert_refusal(
                await client.tools.call("checkout_fn"),
                "Card declined.",
                {"reason": "insufficient_funds"},
            )
            _assert_refusal(
                await client.tools.call("checkout_peer"),
                "Peer declined.",
                {"reason": "limit"},
            )
            assert shipped == []

            for tool_name in ("charge_fn", "charge_peer"):
                with pytest.raises(McpToolError) as direct:
                    await server.call_tool(tool_name, {})
                assert not isinstance(direct.value, UnexpectedToolError)

    # @app.fn calling an @app.server.tool() guard aborts cleanly too.
    bank = shop()
    transferred: list[str] = []

    @bank.fn.write
    async def transfer() -> str:
        """Transfer after calling a raw auth guard."""
        await bank.server.call_tool("guard", {})
        transferred.append("done")
        return "transferred"

    @bank.server.tool()
    def guard() -> str:
        raise FnError("Sign in first.", data={"required": "owner"})

    async with connect(bank) as client:
        _assert_refusal(
            await client.tools.call("transfer"), "Sign in first.", {"required": "owner"}
        )
        assert transferred == []


@asynchronous
async def test_custom_mcp_server_subclasses_and_identity_tracking(caplog):
    @dataclasses.dataclass(init=False)
    class DataclassServer(MCPServer[Any]):
        tenant: str = "acme"

        def __init__(self, name: str, tenant: str = "acme") -> None:
            super().__init__(name)
            self.tenant = tenant

    class ValueEqualServer(MCPServer[Any]):
        def __eq__(self, other: object) -> bool:
            return isinstance(other, ValueEqualServer) and self.name == other.name

        def __hash__(self) -> int:
            return hash(self.name)

    class GuardedServer(MCPServer[Any]):
        async def call_tool(
            self,
            name: str,
            arguments: dict[str, Any],
            context: McpContext[Any, Any] | None = None,
            *,
            audit: bool = True,
        ) -> CallToolResult | InputRequiredResult:
            if name == "bad_gate":
                raise FnError("GATE_SECRET", data="not-a-dict")  # type: ignore[arg-type]
            if name == "denied_gate":
                raise FnError("Gate denied.", data={"audit": audit}) from RuntimeError(
                    "PRIVATE_GATE_CAUSE"
                )
            try:
                return await super().call_tool(name, arguments, context)
            except UnexpectedToolError as err:
                raise UnexpectedToolError(f"[{self.name}] {err}") from err

    # Unhashable @dataclass subclass installs cleanly.
    dc = DataclassServer("dc")

    @dc.tool()
    def refuse_dc() -> str:
        raise FnError("DC refused.", data={"tenant": dc.tenant})

    async with connect(dc) as client:
        _assert_refusal(
            await client.tools.call("refuse_dc"), "DC refused.", {"tenant": "acme"}
        )

    # Distinct value-equal instances both install independently.
    s1, s2 = ValueEqualServer("same"), ValueEqualServer("same")
    assert s1 == s2 and s1 is not s2

    @s1.tool()
    def refuse() -> str:
        raise FnError("S1.", data={"n": 1})

    @s2.tool()
    def refuse() -> str:  # noqa: F811
        raise FnError("S2.", data={"n": 2})

    async with connect(s1) as c1, connect(s2) as c2:
        _assert_refusal(await c1.tools.call("refuse"), "S1.", {"n": 1})
        _assert_refusal(await c2.tools.call("refuse"), "S2.", {"n": 2})

    # Subclass overriding call_tool: direct FnError/invalid data + delegated refusal + custom kwargs.
    guarded = GuardedServer("guarded")
    for name in ("denied_gate", "bad_gate", "ok_tool"):
        guarded.add_tool(lambda: "ok", name=name)

    @guarded.tool()
    def inner_gate() -> str:
        raise FnError("Inner gate.", data={"step": 2})

    async with connect(guarded) as client:
        caplog.clear()
        with caplog.at_level(logging.WARNING):
            _assert_refusal(
                await client.tools.call("denied_gate"),
                "Gate denied.",
                {"audit": True},
                forbidden=("PRIVATE_GATE_CAUSE",),
            )
            _assert_refusal(
                await client.tools.call("inner_gate"), "Inner gate.", {"step": 2}
            )
        assert not [r for r in caplog.records if r.levelno >= logging.ERROR]
        await _assert_crash(client.tools.call("bad_gate"), "bad_gate", "GATE_SECRET")

    kw_res = await guarded.call_tool("ok_tool", {}, audit=False)
    assert isinstance(kw_res, CallToolResult) and not kw_res.is_error


@asynchronous
async def test_multi_hop_cause_chains_resources_tool_manager_and_serializers():
    class Receipt(BaseModel):
        mode: str

        @computed_field
        @property
        def total(self) -> int:
            if self.mode == "refuse":
                raise FnError("Discount expired.", data={"code": "EXPIRED"})
            if self.mode == "bad":
                raise FnError("SER_SECRET", data="not-a-dict")  # type: ignore[arg-type]
            return 100

    class Tagged(BaseModel):
        mode: str
        label: str = "x"

        @field_serializer("label")
        def ser_label(self, value: str) -> str:
            if self.mode == "refuse":
                raise FnError("Label blocked.", data={"field": "label"})
            return value

    raw = MCPServer("chain-raw")
    app = shop()

    @app.fn.read
    async def fn_resource(ctx: McpContext[Any, Any], which: str) -> str:
        """Read resource from @app.fn."""
        return str(next(iter(await ctx.read_resource(f"resource://{which}"))).content)

    @app.fn.read
    def fn_receipt(mode: str) -> Receipt:
        """Return receipt whose computed_field raises FnError."""
        return Receipt(mode=mode)

    @app.fn.read
    def fn_tagged(mode: str) -> Tagged:
        """Return model whose field_serializer raises FnError."""
        return Tagged(mode=mode)

    @app.fn.read
    def fn_runtime_from_fn_error() -> str:
        """Non-wrapper RuntimeError chained from FnError stays a crash."""
        try:
            raise FnError("Inner refusal.")
        except FnError as inner:
            raise RuntimeError("INTERNAL_BUG_SECRET") from inner

    for server in (raw, app.server):

        @server.resource("resource://owner")
        def owner_res() -> str:
            return holon.app.context().owner

        @server.resource("resource://bad")
        def bad_res() -> str:
            raise FnError("BAD_RES_SECRET", data="not-a-dict")  # type: ignore[arg-type]

        @server.tool()
        def inner_refuse() -> str:
            raise FnError("Out of stock.", data={"sku": "tea"})

        @server.tool()
        async def via_resource(ctx: McpContext[Any, Any], which: str) -> str:
            return str(
                next(iter(await ctx.read_resource(f"resource://{which}"))).content
            )

        @server.tool()
        async def via_tool_manager(ctx: McpContext[Any, Any]) -> str:
            return str(
                await ctx.mcp_server._tool_manager.call_tool(
                    "inner_refuse", {}, ctx._nested_invocation()
                )
            )

        @server.tool()
        def raw_receipt(mode: str) -> Receipt:
            return Receipt(mode=mode)

        @server.tool()
        def raw_tagged(mode: str) -> Tagged:
            return Tagged(mode=mode)

    for target in (raw, app):
        async with connect(target) as client:
            for tool_name, args, text, data in (
                ("via_resource", {"which": "owner"}, "Sign in first.", None),
                ("via_tool_manager", None, "Out of stock.", {"sku": "tea"}),
                (
                    "raw_receipt",
                    {"mode": "refuse"},
                    "Discount expired.",
                    {"code": "EXPIRED"},
                ),
                (
                    "raw_tagged",
                    {"mode": "refuse"},
                    "Label blocked.",
                    {"field": "label"},
                ),
            ):
                _assert_refusal(await client.tools.call(tool_name, args), text, data)
            await _assert_crash(
                client.tools.call("via_resource", {"which": "bad"}),
                "via_resource",
                "BAD_RES_SECRET",
            )
            await _assert_crash(
                client.tools.call("raw_receipt", {"mode": "bad"}),
                "raw_receipt",
                "SER_SECRET",
            )

    async with connect(app) as client:
        for tool_name, args, text, data in (
            ("fn_resource", {"which": "owner"}, "Sign in first.", None),
            (
                "fn_receipt",
                {"mode": "refuse"},
                "Discount expired.",
                {"code": "EXPIRED"},
            ),
            ("fn_tagged", {"mode": "refuse"}, "Label blocked.", {"field": "label"}),
        ):
            _assert_refusal(await client.tools.call(tool_name, args), text, data)
        await _assert_crash(
            client.tools.call("fn_runtime_from_fn_error"),
            "fn_runtime_from_fn_error",
            "INTERNAL_BUG_SECRET",
            "Inner refusal.",
        )


@asynchronous
async def test_serve_load_and_app_install_boundary_immediately(tmp_path):
    entry = tmp_path / "raw_entry.py"
    entry.write_text(
        "from mcp.server import MCPServer\n"
        "from holon.app import FnError\n"
        "server = MCPServer('raw-loaded')\n"
        "@server.tool()\n"
        "def refuse_fn() -> str:\n"
        "    raise FnError('Out of stock.', data={'sku': 'tea'})\n"
        "@server.tool()\n"
        "def bad_fn_data() -> str:\n"
        "    raise FnError('LOAD_SECRET', data='not-a-dict')\n",
        encoding="utf-8",
    )
    loaded = load(str(entry))
    async with Client(loaded.server, mode=LATEST_PROTOCOL_VERSION) as client:
        _assert_refusal(
            await client.call_tool("refuse_fn", {}), "Out of stock.", {"sku": "tea"}
        )
        await _assert_crash(
            client.call_tool("bad_fn_data", {}), "bad_fn_data", "LOAD_SECRET"
        )


@asynchronous
async def test_extension_and_method_middleware_project_holon_refusals_and_bad_data():
    class GuardExtension(Extension):
        identifier = "com.example/guard-ext"

        async def intercept_tool_call(self, params, ctx, call_next):
            if params.name == "ext_owner":
                _ = holon.app.context().owner
            if params.name == "ext_data":
                raise FnError("Quota exceeded.", data={"limit": 10})
            if params.name == "ext_bad":
                raise FnError("EXT_SECRET", data="not-a-dict")  # type: ignore[arg-type]
            return await call_next(ctx)

    class GuardMiddleware(MethodMiddleware):
        async def on_call_tool(self, ctx, params, call_next):
            if params.name == "mw_owner":
                _ = holon.app.context().owner
            if params.name == "mw_data":
                raise FnError("Rate limited.", data={"retryAfter": 30})
            if params.name == "mw_call":
                raise CallError(
                    "auth", "check", tool_error("Session expired.", data={"s": 1})
                )
            if params.name == "mw_bad":
                raise FnError("MW_SECRET", data="not-a-dict")  # type: ignore[arg-type]
            return await call_next(ctx, params)

    mw_tools = ("mw_owner", "mw_data", "mw_call", "mw_bad")
    raw = MCPServer(
        "raw-mw", extensions=[GuardExtension()], middleware=[GuardMiddleware()]
    )
    for name in ("ext_owner", "ext_data", "ext_bad", *mw_tools):
        raw.add_tool(lambda: "ok", name=name)

    app = shop()
    app.server.middleware.append(GuardMiddleware())
    for name in mw_tools:
        app.server.add_tool(lambda: "ok", name=name)

    async with connect(raw) as client:
        for tool_name, text, data in (
            ("ext_owner", "Sign in first.", None),
            ("ext_data", "Quota exceeded.", {"limit": 10}),
            ("mw_owner", "Sign in first.", None),
            ("mw_data", "Rate limited.", {"retryAfter": 30}),
            ("mw_call", "Session expired.", {"s": 1}),
        ):
            _assert_refusal(await client.tools.call(tool_name), text, data)
        await _assert_crash(client.tools.call("ext_bad"), "ext_bad", "EXT_SECRET")
        await _assert_crash(client.tools.call("mw_bad"), "mw_bad", "MW_SECRET")

    async with Client(raw, mode="legacy") as legacy:
        _assert_refusal(
            await legacy.call_tool("ext_data", {}), "Quota exceeded.", {"limit": 10}
        )
        _assert_refusal(
            await legacy.call_tool("mw_data", {}), "Rate limited.", {"retryAfter": 30}
        )

    async with connect(app) as client:
        _assert_refusal(
            await client.tools.call("mw_data"), "Rate limited.", {"retryAfter": 30}
        )
        await _assert_crash(client.tools.call("mw_bad"), "mw_bad", "MW_SECRET")


@asynchronous
async def test_broken_fn_error_and_call_error_subclasses_redact_without_leaking():
    class BrokenDataFnError(FnError):
        def __init__(self, message: str) -> None:
            Exception.__init__(self, message)

        @property
        def data(self) -> Any:  # type: ignore[override]
            raise RuntimeError("SECRET_FN_DATA")

    class BrokenStrFnError(FnError):
        def __str__(self) -> str:
            raise RuntimeError("SECRET_FN_STR")

    class BrokenDataCallError(CallError):
        @property
        def data(self) -> Any:  # type: ignore[override]
            raise RuntimeError("SECRET_CALL_DATA")

        @data.setter
        def data(self, _value: Any) -> None:
            pass

    class BrokenStrCallError(CallError):
        def __str__(self) -> str:
            raise RuntimeError("SECRET_CALL_STR")

    cases: dict[str, tuple[Exception, str]] = {
        "fn_data": (BrokenDataFnError("Refused."), "SECRET_FN_DATA"),
        "fn_str": (BrokenStrFnError("Refused."), "SECRET_FN_STR"),
        "call_data": (
            BrokenDataCallError("p", "t", tool_error("Refused.")),
            "SECRET_CALL_DATA",
        ),
        "call_str": (
            BrokenStrCallError("p", "t", tool_error("Refused.")),
            "SECRET_CALL_STR",
        ),
    }

    raw = MCPServer("broken-raw")
    app = shop()

    @app.fn.read
    def fn_broken(kind: str) -> str:
        """Raise broken error subclass."""
        raise cases[kind][0]

    for server in (raw, app.server):

        @server.tool()
        def raw_broken(kind: str) -> str:
            raise cases[kind][0]

    async with connect(raw) as cr, connect(app) as ca:
        for client, tool_name in (
            (cr, "raw_broken"),
            (ca, "raw_broken"),
            (ca, "fn_broken"),
        ):
            for kind, (_, secret) in cases.items():
                await _assert_crash(
                    client.tools.call(tool_name, {"kind": kind}),
                    tool_name,
                    secret,
                    "Refused.",
                )
