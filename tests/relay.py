"""Stands in for Holon: keeps tasks and serves events for the apps behind it, as the shared contract says."""

import asyncio
from contextlib import suppress
from itertools import count
from typing import Any

from mcp import Client, types
from mcp.server.lowlevel import Server
from mcp.shared.exceptions import MCPError

from holon._tasks import TASK, TaskParams, TaskRequest
from holon._watch import CHANGES

RUN, NOW, AT = "sh.holon/run", "sh.holon/now", "2026-12-25T19:00:00Z"


class Happened(types.Notification[dict[str, Any], str]):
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
            path = f"/{rest}"
            scope = {**scope, "path": path, "raw_path": path.encode(), "app_name": app}
        await self._app(scope, receive, send)

    def _client(self, app):
        return Client(self.urls[app], mode=types.LATEST_PROTOCOL_VERSION)

    async def _call(self, app, name, arguments, **marks):
        params = types.CallToolRequestParams(
            name=name, arguments=arguments, _meta=marks
        )
        async with self._client(app) as client:
            req = types.CallToolRequest(params=params)
            return await client.session.send_request(req, types.CallToolResult)

    async def _relay(self, ctx, call_next):
        app, params = ctx.request.scope["app_name"], ctx.params
        self.seen.append((ctx.method, app, dict(ctx.request.headers)))
        if ctx.method == "tools/call":
            return await self._start(app, params["name"], params.get("arguments"), ctx)
        if ctx.method == "tasks/get":
            return self._state(params["taskId"])
        if ctx.method == "tasks/cancel":
            run = params["taskId"]
            held = self._held(run)
            held["cancelled"] = True
            req = TaskRequest(method="tasks/cancel", params=TaskParams(task_id=run))
            async with self._client(held["app"]) as client:
                await client.session.send_request(req, types.EmptyResult)
            return {"resultType": "complete"}
        if ctx.method == "events/list":
            return {"resultType": "complete", "events": []}
        if ctx.method == "events/stream":
            try:
                return await self._stream(app, params, ctx)
            except ExceptionGroup as error:
                while isinstance(error, ExceptionGroup):
                    [error] = error.exceptions
                raise error from None
        return await call_next(ctx)

    async def _start(self, app, name, arguments, ctx):
        async with self._client(app) as client:
            listed = {t.name: t for t in (await client.list_tools()).tools}
        if not listed[name].meta["sh.holon/fn"].get("task"):
            assert ctx.meta[TASK]
            raise MCPError(types.INVALID_PARAMS, "Not a task", {"reason": "not_a_task"})
        run = f"run-{next(self._ids)}"
        call = asyncio.create_task(self._call(app, name, arguments, **{RUN: run}))
        # An error or a question in this time is the answer to the start. A result is the task's, if it is an error too.
        await asyncio.wait([call], timeout=0.25)
        if call.done():
            call.result()
        self.tasks[run] = {"app": app, "call": call, "cancelled": False}
        return self._told(run, "working", resultType="task")

    def _told(self, run, status, **more):
        meta = {"taskId": run, "status": status, "createdAt": AT, "lastUpdatedAt": AT}
        rest = {"ttlMs": None, "pollIntervalMs": 20, "resultType": "complete"}
        return {**meta, **rest, **more}

    def _held(self, run):
        if run not in self.tasks:
            raise MCPError(types.INVALID_PARAMS, "Task not found")
        return self.tasks[run]

    def _state(self, run):
        held = self._held(run)
        if not held["call"].done():
            return self._told(run, "working")
        result = held["call"].result()
        if held["cancelled"] and result.is_error:
            return self._told(run, "cancelled")
        dumped = result.model_dump(by_alias=True, exclude_none=True)
        return self._told(run, "completed", result=dumped)

    async def _stream(self, app, params, ctx):
        name, args = params["name"], params.get("arguments") or {}
        since = params.get("cursor")

        async def tell(method, **fields):
            sent = Happened(method=f"notifications/events/{method}", params=fields)
            await ctx.session.send_notification(sent, related_request_id=ctx.request_id)

        async with (
            self._client(app) as client,
            client.listen(resource_subscriptions=[CHANGES]) as notices,
        ):
            if since is None:
                asked = await self._call(app, name, args, **{NOW: True})
                if asked.is_error:
                    raise MCPError(-32024, asked.content[0].text)
                since = asked.meta[NOW]["position"] or "0"
            await tell("active", cursor=since, truncated=False, heartbeatMs=500)
            while True:
                read = await self._call(app, name, {**args, "since": since})
                if read.is_error:
                    err = {"code": -32024, "message": read.content[0].text}
                    await tell("terminated", error=err)
                    return {"resultType": "complete"}
                [rows] = read.structured_content.values()
                for row in rows:
                    since = str(row["id"])
                    ev = {"eventId": since, "timestamp": AT, "name": name, "data": row}
                    await tell("event", **ev, cursor=since)
                if not rows:
                    await tell("heartbeat", cursor=since)
                    with suppress(TimeoutError):
                        await asyncio.wait_for(anext(notices), 0.4)
