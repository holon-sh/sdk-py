"""Stands in for Holon: serves events for the apps behind it, as the shared contract says."""

import asyncio
from contextlib import suppress
from typing import Any

from mcp import Client, types
from mcp.server.lowlevel import Server
from mcp.shared.exceptions import MCPError

from holon._watch import CHANGES


class Happened(types.Notification[dict[str, Any], str]):
    pass


class Poll(types.Request[dict[str, Any], str]):
    name_param = "name"


class Polled(types.Result):
    events: list[dict[str, Any]]
    cursor: str
    has_more: bool


class Relay:
    """An ASGI app with every app of ``urls`` at ``/<app>/mcp``."""

    def __init__(self, urls):
        self.urls, self.seen = urls, []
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

    async def _relay(self, ctx, call_next):
        app, params = ctx.request.scope["app_name"], ctx.params
        self.seen.append((ctx.method, app, dict(ctx.request.headers)))
        if ctx.method == "events/stream":
            try:
                return await self._stream(app, params, ctx)
            except ExceptionGroup as error:
                while isinstance(error, ExceptionGroup):
                    [error] = error.exceptions
                raise error from None
        return await call_next(ctx)

    async def _stream(self, app, params, ctx):
        async def tell(method, **fields):
            sent = Happened(method=f"notifications/events/{method}", params=fields)
            await ctx.session.send_notification(sent, related_request_id=ctx.request_id)

        async with (
            self._client(app) as client,
            client.listen(resource_subscriptions=[CHANGES]) as notices,
        ):

            async def poll():
                asked = Poll(method="events/poll", params=params)
                return await client.session.send_request(asked, Polled)

            read = await poll()
            await tell("active", cursor=read.cursor, truncated=False, heartbeatMs=500)
            while True:
                for event in read.events:
                    await tell("event", **event, cursor=event["eventId"])
                params["cursor"] = read.cursor
                if not read.has_more:
                    await tell("heartbeat", cursor=read.cursor)
                    with suppress(TimeoutError):
                        await asyncio.wait_for(anext(notices), 0.4)
                try:
                    read = await poll()
                except MCPError as error:
                    told = error.error.model_dump(exclude_none=True)
                    await tell("terminated", error=told)
                    return {"resultType": "complete"}
