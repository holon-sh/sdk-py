"""Event sources: an ``app.fn.read`` with ``now``, and what subscribes to it from another app."""

import asyncio
import gc
import random
from contextlib import suppress
from typing import Annotated, NotRequired

import httpx2
import pytest
from generated import contract, index
from helpers import asynchronous, behind_holon, mcp_request, served
from mcp import Client, RequestTimeoutError
from mcp.server.lowlevel import Server
from mcp.shared.exceptions import MCPError
from mcp.types import (
    INTERNAL_ERROR,
    LATEST_PROTOCOL_VERSION,
    Notification,
    PaginatedRequestParams,
)
from relay import Poll, Polled
from typing_extensions import TypedDict

from holon._events import EventsListRequest, EventsPage
from holon._tasks import TASKS
from holon.app import App, Context, Cursor, File, ToolError
from holon.client import Event, Link, subscribe, watch
from holon.ext.files import MaxSize
from holon.serve import App as Serve
from holon.serve import _asgi
from holon.tasks import Completed, task
from holon.testing import connect


class Order(TypedDict):
    id: int
    item: str


class Page(TypedDict):
    orders: NotRequired[list[Order]]


def shop():
    app = App("com.example/shop", version="1", description="Shop")
    app.orders, app.closed, app.asked = [], False, []
    app.newest = ...

    async def newest(ctx: Context, store: str) -> int | None:
        app.asked.append((ctx.principal, store))
        if app.closed:
            raise ToolError(f"{store} is closed.")
        if app.newest is not ...:
            return app.newest
        return app.orders[-1]["id"] if app.orders else None

    @app.fn.read(now=newest)
    async def order_placed(store: str, since: Cursor | None = None) -> list[Order]:
        """Orders placed in a store, oldest first."""
        app.asked.append(since)
        if app.closed:
            raise ToolError(f"{store} is closed.")
        return [each for each in app.orders if each["id"] > int(since or 0)][:2]

    @app.fn.write(destructive=False)
    async def place(item: str) -> int:
        """Place an order."""
        app.orders.append({"id": len(app.orders) + 1, "item": item})
        return len(app.orders)

    return app


@asynchronous
async def test_a_subscription_starts_from_now_and_goes_on_from_a_stored_cursor(
    monkeypatch,
):
    app = shop()
    async with behind_holon(monkeypatch, shop=app) as (apps, holon):
        for item in ("old", "older"):
            await apps.shop.place(item=item)
        placed = await subscribe(apps.shop.order_placed, store="sf", since=None)
        assert placed.cursor == "2"
        # Asking from now does not run the function.
        assert app.asked[0] == (None, "sf")

        for item in ("tea", "milk", "jam"):
            await apps.shop.place(item=item)
        async with placed:
            event = await anext(placed)
            assert (event.id, event.name) == ("3", "order_placed")
            assert event.data == {"id": 3, "item": "tea"}
            # The cursor is where its caller is, not where the connection is.
            await asyncio.sleep(0.05)
            assert placed.cursor == "3"
        with pytest.raises(StopAsyncIteration):
            await anext(placed)

        again = await subscribe(
            apps.as_app().shop.order_placed, store="sf", since=placed.cursor
        )
        assert [(await anext(again)).data["item"] for _ in range(2)] == ["milk", "jam"]
        app.closed = True
        await app.changed()
        with pytest.raises(MCPError, match="sf is closed"):
            await anext(again)
        with pytest.raises(StopAsyncIteration):
            await anext(again)
        with pytest.raises(MCPError, match="sf is closed"):
            await subscribe(apps.shop.order_placed, store="sf")
        with pytest.raises(TypeError, match="not declared with now"):
            await subscribe(apps.shop.place, item="tea")
    streams = [sent for method, _, sent in holon.seen if method == "events/stream"]
    assert {sent["mcp-name"] for sent in streams} == {"order_placed"}


@asynchronous
async def test_an_event_source_is_called_and_watched_as_any_read(monkeypatch):
    async with behind_holon(monkeypatch, shop=shop()) as (apps, _):
        await apps.shop.place(item="tea")
        rows = {"result": [{"id": 1, "item": "tea"}]}
        assert await apps.shop.order_placed(store="sf", since=None) == rows
        watching = watch(apps.shop.order_placed, store="sf")
        assert await anext(watching) == rows
        await watching.aclose()


class Happened(Notification[dict, str]):
    pass


def scripted(*streams):
    """A server whose each ``events/stream`` tells the next of ``streams``, and what each was asked."""
    left, asked = list(streams), []

    async def reply(ctx, call_next):
        if ctx.method == "events/list":
            page = ctx.params.get("cursor")
            event = {"name": page or "first", "delivery": ["stream"]}
            more = {} if page else {"nextCursor": "second"}
            return {"resultType": "complete", "events": [event], **more}
        if ctx.method != "events/stream":
            return await call_next(ctx)
        asked.append({k: v for k, v in ctx.params.items() if k != "_meta"})
        for method, fields in left.pop(0):
            if method == "hold":
                await asyncio.sleep(60)
            if method == "wait":
                await asyncio.sleep(fields)
                continue
            if method == "fail":
                raise fields
            method = f"notifications/events/{method}"
            await ctx.session.send_notification(
                Happened(method=method, params=fields),
                related_request_id=ctx.request_id,
            )
        return {"resultType": "complete"}

    server = Server("shop")
    server.middleware.insert(0, reply)
    return server.streamable_http_app(stateless_http=True), asked


def active(cursor, **more):
    return "active", {"cursor": cursor, "truncated": False, **more}


def happened(at, data):
    when = "2026-12-25T19:00:00Z"
    told = {"eventId": at, "name": "order_placed", "timestamp": when}
    return "event", {**told, "data": data, "cursor": at}


HOLD = ("hold", None)


@asynchronous
async def test_a_lost_stream_is_opened_again_after_the_last_event(monkeypatch):
    monkeypatch.setattr(random, "uniform", lambda *_: 0)
    down = ("fail", MCPError(INTERNAL_ERROR, "Restarting"))
    app, asked = scripted(
        [down],  # The app is not up yet.
        [active("a", heartbeatMs=20), happened("b", 1), HOLD],
        [down],
        [active("b"), ("heartbeat", {"cursor": "c"})],
        [active("c"), ("error", {"error": {"code": -32603, "message": "Late"}}), HOLD],
    )
    async with served(app) as origin:
        bound = {"shop": {"endpoint": f"{origin}/mcp"}}
        shop = index(Link({"name": "c", "version": "1"}, bound), {"shop": []}).shop
        assert [event.name for event in await shop.events.list()] == ["first", "second"]
        placed = await shop.events.subscribe("order_placed", {"store": "sf"})
        assert await anext(placed) == Event(
            "b", "order_placed", "2026-12-25T19:00:00Z", 1
        )
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.5):
                await anext(placed)
        # A heartbeat moves the cursor past what did not match.
        assert placed.cursor == "c"
        await placed.aclose()
    called = {"name": "order_placed", "arguments": {"store": "sf"}}
    assert asked == [called, called, *[{**called, "cursor": at} for at in "bbc"]]


@asynchronous
async def test_a_subscription_that_cannot_begin_is_raised():
    late = ("error", {"error": {"code": -32603, "message": "Late"}})
    app, asked = scripted([("wait", 0.15), late, ("wait", 0.15), active("a"), HOLD])
    async with served(app) as origin:
        bound = {"shop": {"endpoint": f"{origin}/mcp"}}
        apps = index(Link({"name": "c", "version": "1"}, bound), {"shop": []})
        with pytest.raises(TypeError, match=r"shop\.order_placed .* no File"):
            await apps.shop.events.subscribe("order_placed", {"of": File(b"sf")})
        assert asked == []
        with pytest.raises(RequestTimeoutError, match=r"shop\.order_placed"):
            async with asyncio.timeout(5):
                await apps.using(timeout=0.2).shop.events.subscribe("order_placed")
        assert len(asked) == 1


@asynchronous
async def test_a_subscription_that_nothing_holds_is_closed(monkeypatch):
    app, _ = scripted([active("a"), HOLD])
    async with served(app) as origin:
        bound = {"shop": {"endpoint": f"{origin}/mcp"}}
        shop = index(Link({"name": "c", "version": "1"}, bound), {"shop": []}).shop
        placed = await shop.events.subscribe("order_placed")
        reading = placed._reading
        del placed
        gc.collect()
        with suppress(asyncio.CancelledError):
            await reading
        assert reading.cancelled()


@asynchronous
async def test_a_row_that_the_contract_does_not_allow_is_refused(monkeypatch):
    app, _ = scripted([active("a"), happened("1", {"id": "x"}), HOLD])
    async with served(app) as origin:
        bound = {"shop": {"endpoint": f"{origin}/mcp"}}
        tools = await contract(shop())
        apps = index(Link({"name": "c", "version": "1"}, bound), {"shop": tools})
        async with await subscribe(apps.shop.order_placed, store="sf") as placed:
            with pytest.raises(
                ValueError, match="Invalid event from shop.order_placed"
            ):
                await anext(placed)
            assert placed.cursor == "a"


@asynchronous
async def test_a_function_says_that_it_is_an_event_source():
    app = shop()
    async with connect(app) as client:
        listed = {tool.name: tool for tool in await client.tools.list()}
        marks = {name: tool.meta["sh.holon/fn"] for name, tool in listed.items()}
        assert marks["order_placed"] == {
            "effect": "read",
            "output": "value",
            "confirm": False,
            "now": True,
        }
        assert marks["place"].keys() == {"effect", "output", "confirm"}
        schema = listed["order_placed"].input_schema
        assert schema["properties"]["since"] == {"type": "string"}
        assert schema["required"] == ["store"]

    async with Client(app.server, mode=LATEST_PROTOCOL_VERSION) as client:
        asked = EventsListRequest(params=PaginatedRequestParams())
        [event] = (await client.session.send_request(asked, EventsPage)).events
        assert (event.name, event.delivery) == ("order_placed", ["poll"])
        assert event.description == "Orders placed in a store, oldest first."
        assert event.input_schema.pop("properties").keys() == {"store"}
        assert event.input_schema == {
            key: value for key, value in schema.items() if key != "properties"
        }
        assert event.payload_schema["$defs"]["Order"]["required"] == ["id", "item"]


@asynchronous
async def test_an_app_answers_a_poll_for_the_rows_after_a_cursor():
    app = shop()

    @app.fn.read(now=lambda: None)
    async def quiet(since: Cursor | None = None) -> Page:
        """Say nothing."""
        return {}

    async with Client(app.server, mode=LATEST_PROTOCOL_VERSION) as client:

        async def poll(name="order_placed", **params):
            params = {"name": name, "arguments": {"store": "sf"}, **params}
            asked = Poll(method="events/poll", params=params)
            read = await client.session.send_request(asked, Polled)
            return [each["eventId"] for each in read.events], read.cursor, read.has_more

        async def refused(**params):
            with pytest.raises(MCPError) as error:
                await poll(**params)
            return error.value.error.code

        for app.newest in (None, ""):
            assert await poll() == ([], "start", False)
        app.orders += [{"id": each, "item": "tea"} for each in (8, 9, 10)]
        app.newest = 8
        assert await poll(cursor=None) == ([], "8", False)
        assert await poll(cursor="start") == (["8", "9"], "9", True)
        assert await poll(cursor="start", maxEvents=1) == (["8"], "8", True)
        assert await poll(cursor="9") == (["10"], "10", True)
        assert await poll(cursor="10") == ([], "10", False)
        assert await poll("quiet", cursor="start", arguments={}) == ([], "start", False)

        app.closed = True
        assert [await refused(), await refused(cursor="8")] == [-32024, -32024]
        assert await refused(name="place") == -32023
        app.closed, app.newest = False, 1.5
        assert [await refused(), await refused(cursor="x")] == [-32603, -32603]


ROWS = list[Order]


def declare(app, hint, returns, now=lambda store: 1, store=str, **options):
    async def source(store, since=None):
        """Rows."""

    source.__annotations__ = {"store": store, "since": hint, "return": returns}
    app.fn.read(now=now, **options)(source)


class NoId(TypedDict):
    name: str


SMALL = Annotated[File, MaxSize(9)]


def named(*, ctx: Context, store: str) -> int:
    return 1


class Two(TypedDict):
    orders: list[Order]
    names: list[str]


def packed(ctx: Context, id: str) -> Completed[int]:
    return Completed(1)


@asynchronous
async def test_a_request_whose_header_names_another_function_is_refused():
    # Holon checks the access rule of the function that the header names.
    app = shop()

    @task(get=packed)
    @app.fn.write
    def pack() -> str:
        """Pack."""
        return "a"

    poll = {"name": "order_placed", "arguments": {"store": "sf"}}
    able, held = {"extensions": {TASKS.identifier: {}}}, {"taskId": "pack:1:a"}
    server = _asgi(Serve(app.server))
    async with served(server) as origin, httpx2.AsyncClient() as web:
        for method, params, named in (
            ("tasks/get", held, "pack:1:a"),
            ("tasks/cancel", held, "pack:1:a"),
            ("events/poll", poll, "order_placed"),
        ):
            request = mcp_request(method, params, capabilities=able)
            for name, status in ((named, 200), ("count", 400)):
                request["headers"]["mcp-name"] = name
                answer = await web.post(f"{origin}/mcp", **request)
                assert answer.status_code == status, (method, name, answer.text)
        del request["headers"]["mcp-protocol-version"]
        answer = await web.post(f"{origin}/mcp", **request)
        assert '"code":-32601' in answer.text, "an older version has no such header"


REFUSED = {
    "since: Cursor": (str | None, ROWS, {}),
    "exactly one list, and this one holds 2": (Cursor | None, Two, {}),
    "exactly one list, and this one holds 0": (Cursor | None, Order, {}),
    "rows that each have an id": (Cursor | None, list[NoId], {}),
    "by the same names": (Cursor | None, ROWS, {"now": lambda since: 1}),
    "a Context before them, by position": (Cursor | None, ROWS, {"now": named}),
    "a subscription carries no File": (Cursor | None, ROWS, {"store": SMALL}),
}


@pytest.mark.parametrize("said, declared", REFUSED.items(), ids=REFUSED.keys())
def test_an_event_source_that_cannot_work_is_refused(said, declared):
    app = App("com.example/shop", version="1", description="Shop")
    hint, returns, options = declared
    with pytest.raises(TypeError, match=f"source: .*{said}"):
        declare(app, hint, returns, **options)
