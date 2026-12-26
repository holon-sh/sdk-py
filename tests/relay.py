"""Stands in for Holon: keeps tasks and serves events for the apps behind it, as the shared contract says."""

import asyncio
from contextlib import suppress
from itertools import count
from typing import Any

from mcp import Client
from mcp.server.lowlevel import Server
from mcp.shared.exceptions import MCPError
from mcp.types import (
    INVALID_PARAMS,
    LATEST_PROTOCOL_VERSION,
    CallToolRequest,
    CallToolRequestParams,
    CallToolResult,
    EmptyResult,
    Notification,
    ProgressNotification,
)

from holon._tasks import TaskParams, TaskRequest

TASK, RUN, NOW = "sh.holon/task", "sh.holon/run", "sh.holon/now"
BEGAN = "sh.holon/began"
FAILED = "sh.holon/failed"
CHANGES = "holon://changes"


class Happened(Notification[dict[str, Any], str]):
    pass


class Relay:
    """An ASGI app with every app of ``urls`` at ``/<app>/mcp``."""

    def __init__(self, urls):
        self.urls, self.tasks, self.seen, self._ids = urls, {}, [], count(1)
        self.server = Server("holon")
        self.server.middleware.insert(0, self._relay)
        self._app = self.server.streamable_http_app(stateless_http=True)

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            _, app, rest = scope["path"].split("/", 2)
            scope = {
                **scope,
                "path": f"/{rest}",
                "raw_path": f"/{rest}".encode(),
                "app_name": app,
            }
        await self._app(scope, receive, send)

    def _client(self, app, **options):
        return Client(self.urls[app], mode=LATEST_PROTOCOL_VERSION, **options)

    async def _call(self, app, name, arguments, noticed=None, **marks):
        params = CallToolRequestParams(name=name, arguments=arguments, _meta=marks)
        async with self._client(app, message_handler=noticed) as client:
            return await client.session.send_request(
                CallToolRequest(params=params), CallToolResult
            )

    async def _relay(self, ctx, call_next):
        app = ctx.request.scope["app_name"]
        params = {key: value for key, value in ctx.params.items() if key != "_meta"}
        self.seen.append((ctx.method, app, dict(ctx.request.headers)))
        if ctx.method == "tools/call":
            return await self._start(app, params["name"], params.get("arguments"), ctx)
        if ctx.method == "tasks/get":
            return self._state(self._held(params))
        if ctx.method == "tasks/cancel":
            await self._cancel(self._held(params), params["taskId"])
            return {"resultType": "complete"}
        if ctx.method == "events/stream":
            try:
                return await self._stream(app, params, ctx)
            except ExceptionGroup as group:
                error = group
                while isinstance(error, ExceptionGroup):
                    [error] = error.exceptions
                raise error from None
        return await call_next(ctx)

    async def _start(self, app, name, arguments, ctx):
        async with self._client(app) as client:
            listed = {tool.name: tool for tool in (await client.list_tools()).tools}
        marked = listed[name].meta["sh.holon/fn"].get("task")
        if not marked:
            assert ctx.meta[TASK]
            raise MCPError(INVALID_PARAMS, "Not a task", {"reason": "not_a_task"})
        run = f"run-{next(self._ids)}"
        began = asyncio.Event()

        async def noticed(notice):
            if isinstance(notice, ProgressNotification) and notice.params.meta.get(
                BEGAN
            ):
                began.set()

        marks = {RUN: run, "progressToken": run}
        call = asyncio.create_task(self._call(app, name, arguments, noticed, **marks))
        begins = asyncio.create_task(began.wait())
        await asyncio.wait([call, begins], return_when=asyncio.FIRST_COMPLETED)
        if not began.is_set():
            begins.cancel()
            return call.result()
        self.tasks[run] = {"app": app, "call": call, "cancelled": False}
        return {**self._told(run, "working"), "resultType": "task"}

    def _told(self, run, status, **more):
        at = "2026-12-25T19:00:00Z"
        told = {"taskId": run, "createdAt": at, "lastUpdatedAt": at, "ttlMs": None}
        return {**told, "status": status, "pollIntervalMs": 20, **more}

    def _held(self, params):
        if params["taskId"] not in self.tasks:
            raise MCPError(INVALID_PARAMS, "Task not found")
        return self.tasks[params["taskId"]] | {"run": params["taskId"]}

    def _state(self, held):
        run, call = held["run"], held["call"]
        if not call.done():
            return self._told(run, "working", resultType="complete")
        result = call.result()
        if held["cancelled"] and result.is_error:
            return self._told(run, "cancelled", resultType="complete")
        whole = result.model_dump(by_alias=True, exclude_none=True)
        return self._told(run, "completed", resultType="complete", result=whole)

    async def _cancel(self, held, run):
        self.tasks[run]["cancelled"] = True
        async with self._client(held["app"]) as client:
            params = TaskParams(task_id=run)
            request = TaskRequest(method="tasks/cancel", params=params)
            await client.session.send_request(request, EmptyResult)

    async def _stream(self, app, params, ctx):
        name, arguments = params["name"], params.get("arguments") or {}

        async def tell(method, **fields):
            sent = Happened(method=f"notifications/events/{method}", params=fields)
            await ctx.session.send_notification(sent, related_request_id=ctx.request_id)

        since = params.get("cursor")
        async with (
            self._client(app) as client,
            client.listen(resource_subscriptions=[CHANGES]) as notices,
        ):
            if since is None:
                asked = await self._call(app, name, arguments, **{NOW: True})
                if asked.is_error:
                    raise MCPError(-32024, asked.content[0].text)
                since = asked.meta[NOW]["position"] or "0"
            await tell("active", cursor=since, truncated=False, heartbeatMs=500)
            while True:
                read = await self._call(app, name, {**arguments, "since": since})
                if read.is_error and FAILED not in read.meta:
                    error = {"code": -32024, "message": read.content[0].text}
                    await tell("terminated", error=error)
                    return {"resultType": "complete"}
                [rows] = read.structured_content.values() if not read.is_error else [[]]
                for row in rows:
                    since = str(row["id"])
                    at = {"eventId": since, "timestamp": "2026-12-25T19:00:00Z"}
                    await tell("event", **at, name=name, data=row, cursor=since)
                if not rows:
                    await tell("heartbeat", cursor=since)
                    with suppress(TimeoutError):
                        await asyncio.wait_for(anext(notices), 0.4)
