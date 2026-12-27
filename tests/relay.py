"""Stands in for Holon: serves events for the apps behind it, as the shared contract says."""

import asyncio
from contextlib import asynccontextmanager, suppress
from typing import Any

import httpx2
from mcp import Client, types
from mcp.client.streamable_http import streamable_http_client
from mcp.server.lowlevel import Server
from mcp.shared.exceptions import MCPError

from holon._events import EventsListRequest, EventsPage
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

    @asynccontextmanager
    async def _client(self, app, headers=None):
        forwarded = {
            k: v
            for k, v in (headers or {}).items()
            if k.lower().startswith("x-holon-") or k.lower() == "txn-token"
        }
        async with (
            httpx2.AsyncClient(headers=forwarded) as http,
            Client(
                streamable_http_client(self.urls[app], http_client=http),
                mode=types.LATEST_PROTOCOL_VERSION,
            ) as client,
        ):
            yield client

    async def _relay(self, ctx, call_next):
        app, params = ctx.request.scope["app_name"], ctx.params
        self.seen.append((ctx.method, app, dict(ctx.request.headers)))
        if ctx.method == "events/list":
            async with self._client(app, ctx.request.headers) as client:
                page = await client.session.send_request(
                    EventsListRequest(params=types.PaginatedRequestParams()),
                    EventsPage,
                )
                return page.model_dump(by_alias=True, exclude_none=True)
        if ctx.method == "events/stream":
            try:
                return await self._stream(app, dict(params), ctx)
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
            self._client(app, ctx.request.headers) as client,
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
