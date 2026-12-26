"""The change notice of an app, and ``watch``, which reads again after it."""

import asyncio
import random
import time
from contextlib import asynccontextmanager
from itertools import pairwise
from typing import Annotated

import httpx2
import pytest
from generated import index
from helpers import (
    asynchronous,
    behind_holon,
    holon_context,
    mcp_request,
    served,
)
from mcp import Client
from mcp.server.lowlevel import Server
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.subscriptions import InMemorySubscriptionBus, ListenHandler
from mcp.shared.exceptions import MCPError
from mcp.types import LATEST_PROTOCOL_VERSION
from typing_extensions import TypedDict

import holon._watch
from holon.app import App, File
from holon.client import Link, ToolCallError, watch
from holon.context import _Request, _request
from holon.ext.files import MaxSize
from holon.serve import App as Served
from holon.serve import _asgi

CHANGES = "holon://changes"
CLOCK_TOOL = {
    "name": "clock",
    "inputSchema": {"type": "object"},
    "outputSchema": {"type": "object"},
    "annotations": {"readOnlyHint": True, "sh.holon/fn": {"effect": "read"}},
}


class Order(TypedDict):
    id: int


def shop():
    app = App("com.example/shop", version="1", description="Shop")
    app.placed, app.reads, app.closed = [], [], False

    @app.fn.read
    async def orders(store: str) -> list[Order]:
        """Open orders."""
        app.reads.append(store)
        if app.closed:
            raise ToolError("The store is closed.")
        if len(app.reads) == 2:
            raise ConnectionError
        return [{"id": each} for each in app.placed]

    @app.fn.write(destructive=False)
    def place(id: int) -> int:
        """Place an order."""
        app.placed.append(id)
        return id

    @app.fn.write
    async def fail() -> str:
        """Fail."""
        app.placed.append(-1)
        raise ValueError

    app.place, app.fail = place, fail
    return app


@asynchronous
async def test_a_watch_gives_the_answer_at_once_and_after_each_change_until_it_is_refused(
    monkeypatch,
):
    monkeypatch.setattr(random, "uniform", lambda *_: 0)
    app = shop()
    async with behind_holon(monkeypatch, shop=app) as (apps, holon):
        watching = watch(apps.shop.orders, store="sf")
        assert await anext(watching) == {"result": []}
        await apps.shop.place(id=1)
        # The second read crashes, so it is tried again.
        assert await anext(watching) == {"result": [{"id": 1}]}
        with pytest.raises(MCPError):
            await apps.shop.fail()
        assert await anext(watching) == {"result": [{"id": 1}, {"id": -1}]}
        app.placed.append(2)
        await app.changed()
        assert (await anext(watching))["result"][-1] == {"id": 2}

        # A change that leaves the answer as it was is read, and not given.
        reads = len(app.reads)
        following = asyncio.create_task(anext(watching))
        await app.changed()
        while len(app.reads) == reads:
            await asyncio.sleep(0.01)
        await asyncio.sleep(0.05)
        assert not following.done()

        app.closed = True
        await app.changed()
        with pytest.raises(ToolCallError, match="The store is closed"):
            await following
        with pytest.raises(StopAsyncIteration):
            await anext(watching)
        with pytest.raises(TypeError, match=r"not declared with app\.fn\.read"):
            watch(apps.shop.place, id=1)
    # A watch goes to the app itself.
    assert holon.seen == []


@asynchronous
async def test_a_watch_sends_the_same_arguments_each_time(monkeypatch):
    app = App("com.example/names", version="1", description="Names")
    app.read = []

    @app.fn.read
    async def matching(
        file: Annotated[File, MaxSize(9)], use: str, function: str, cls: str
    ) -> int:
        """Count what matches."""
        app.read.append((await file.read(), use, function, cls))
        return len(app.read)

    async def once():
        yield b"a"
        yield b"bc"

    class Once:
        opened = False

        def __aiter__(self):
            assert not self.opened
            self.opened = True
            return once()

    async with behind_holon(monkeypatch, names=app) as (apps, _):
        names = {"use": "u", "function": "f", "cls": "c"}
        for source in (once(), Once()):
            file = File(source, size=3)
            watching = watch(apps.names.matching, file=file, **names)
            await anext(watching)
            await app.changed()
            await anext(watching)
            await watching.aclose()
        # A file over the app's limit is refused before it is opened.
        source = Once()
        with pytest.raises(ToolError, match="over 9 bytes"):
            await anext(watch(apps.names.matching, file=File(source, size=10), **names))
        assert not source.opened
    assert app.read == [(b"abc", "u", "f", "c")] * 4


@asynccontextmanager
async def clock_server(on_subscriptions_listen=None):
    answers, listens = iter(range(100)), []

    async def answer(ctx, call_next):
        if ctx.method == "subscriptions/listen":
            listens.append(ctx.method)
            return await call_next(ctx)
        told = {"content": [], "structuredContent": {"at": next(answers)}}
        return {"resultType": "complete", **told}

    server = Server("shop", on_subscriptions_listen=on_subscriptions_listen)
    server.middleware.insert(0, answer)
    async with served(server.streamable_http_app(stateless_http=True)) as origin:
        yield f"{origin}/mcp", listens


@asynchronous
async def test_a_watch_reads_again_when_its_stream_is_lost_and_works_without_one(
    monkeypatch,
):
    monkeypatch.setattr(random, "uniform", lambda *_: 0.05)
    monkeypatch.setattr(holon._watch, "_LONGEST", 0.2)
    for handler, least in ((_ended, 3), (None, 1)):
        async with clock_server(handler) as (url, listens):
            bound = {"shop": {"endpoint": url}}
            apps = index(
                Link({"name": "c", "version": "1"}, bound), {"shop": [CLOCK_TOOL]}
            )
            watching = watch(apps.shop.clock)
            seen = [(await anext(watching))["at"] for _ in range(4)]
            await watching.aclose()
        assert seen == sorted(set(seen))
        assert len(listens) >= least
    assert len(listens) == 1


@asynchronous
async def test_a_watch_stops_listening_on_non_passing_error_after_open(monkeypatch):
    monkeypatch.setattr(random, "uniform", lambda *_: 0.01)
    monkeypatch.setattr(holon._watch, "_LONGEST", 60.0)
    async with clock_server(ListenHandler(InMemorySubscriptionBus())) as (url, listens):
        monkeypatch.setenv("SHOP_MCP_URL", url)
        apps = index(Link({"name": "c", "version": "1"}), {"shop": [CLOCK_TOOL]})
        request = _Request(token="", authenticated=False)
        token = _request.set(request)
        try:
            watching = watch(apps.shop.clock)
            assert (await anext(watching))["at"] == 0
            assert len(listens) == 1
            request.end(hung_up=False)
            assert await asyncio.wait_for(anext(watching), timeout=1.0) == {"at": 1}
            await asyncio.sleep(0.05)
            await watching.aclose()
        finally:
            _request.reset(token)
        assert len(listens) == 1


async def _ended(ctx, params):
    handler = ListenHandler(InMemorySubscriptionBus())
    ending = asyncio.get_running_loop().call_later(0.05, handler.close)
    try:
        return await handler(ctx, params)
    finally:
        ending.cancel()


@asynccontextmanager
async def listening(app, monkeypatch):
    monkeypatch.setenv("HOLON_PLATFORM", "1")
    async with served(_asgi(Served(app.server))) as origin:
        yield f"{origin}/mcp"


@asynchronous
async def test_notices_come_at_most_every_250_ms_the_first_at_once_and_the_last_always(
    monkeypatch,
):
    app, heard = shop(), []
    async with listening(app, monkeypatch) as url:

        async def hear(notices):
            async for notice in notices:
                heard.append((notice.uri, time.monotonic() - began))

        async with (
            Client(url, mode=LATEST_PROTOCOL_VERSION) as client,
            client.listen(resource_subscriptions=[CHANGES]) as notices,
        ):
            assert notices.honored.resource_subscriptions == [CHANGES]
            assert (await client.list_resources()).resources == []
            hearing = asyncio.create_task(hear(notices))
            began = time.monotonic()
            while time.monotonic() - began < 0.6:
                app.place(1)
                await asyncio.sleep(0.01)
            await asyncio.sleep(0.4)
            hearing.cancel()
    assert {uri for uri, _ in heard} == {CHANGES}
    first, *_, last = times = [at for _, at in heard]
    assert first < 0.1
    assert last > 0.6
    assert 3 <= len(times) <= 4
    assert all(after - at > 0.2 for at, after in pairwise(times))


@asynchronous
async def test_a_stream_ends_with_its_callers_context(monkeypatch):
    app = shop()
    async with listening(app, monkeypatch) as url:
        request = mcp_request(
            "subscriptions/listen",
            {"notifications": {"resourceSubscriptions": [CHANGES]}},
        )
        principal = {"iss": "https://issuer.test", "sub": "ada"}
        context = holon_context(principal=principal, exp=time.time() + 0.3)
        request["headers"]["x-holon-context"] = context
        async with httpx2.AsyncClient() as http:
            answered = await http.post(url, **request)
    acknowledged, ended = answered.text.strip().split("\r\n\r\n")
    assert "notifications/subscriptions/acknowledged" in acknowledged
    assert '"resultType":"complete"' in ended
