"""Event sources: ``@app.event(now=...)``, ``events/list``, ``events/poll``, and client subscriptions."""

import asyncio
import gc
import random
import weakref
from contextlib import suppress
from typing import Annotated, NotRequired

import httpx2
import pytest
from generated import contract, index
from helpers import (
    IDENTITY,
    asynchronous,
    behind_holon,
    mcp_request,
    middleware_app,
    served,
    served_apps,
    tool_def,
)
from mcp import Client, RequestTimeoutError
from mcp.shared.exceptions import MCPError
from mcp.types import (
    INTERNAL_ERROR,
    LATEST_PROTOCOL_VERSION,
    PaginatedRequestParams,
)
from pydantic import BaseModel, computed_field
from relay import Happened, Poll, Polled
from typing_extensions import TypedDict

from holon._client import Link
from holon._events import EventsListRequest, EventsPage
from holon._tasks import TASKS
from holon._watch import CHANGES
from holon.app import App, Completed, Event, File, MaxSize, ToolError, context
from holon.serve import App as Serve
from holon.serve import _asgi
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

    async def newest(store: str) -> int | None:
        app.asked.append((context().principal, store))
        if app.closed:
            raise ToolError(f"{store} is closed.")
        if app.newest is not ...:
            return app.newest
        return app.orders[-1]["id"] if app.orders else None

    @app.event(now=newest)
    async def order_placed(store: str, since: str | None = None) -> list[Order]:
        """Orders placed in a store, oldest first."""
        app.asked.append(since)
        if app.closed:
            raise ToolError(f"{store} is closed.")
        if since is None:
            return app.orders[:2]
        return [each for each in app.orders if each["id"] > int(since)][:2]

    @app.fn.write(destructive=False)
    async def place(item: str) -> int:
        """Place an order."""
        app.orders.append({"id": len(app.orders) + 1, "item": item})
        return len(app.orders)

    return app


@asynchronous
async def test_a_subscription_starts_from_now_and_resumes_from_event_cursor(
    monkeypatch,
):
    app = shop()
    async with behind_holon(monkeypatch, shop=app) as (apps, holon):
        assert await apps.shop.order_placed.now(store="sf") == "start"
        for item in ("old", "older"):
            await apps.shop.place(item=item)
        cursor = await apps.shop.order_placed.now(store="sf")
        assert cursor == "2"
        assert app.asked[0] == (None, "sf")

        for item in ("tea", "milk", "jam"):
            await apps.shop.place(item=item)

        # Keyword form: subscribe(store=..., since=...)
        async with apps.shop.order_placed.subscribe(store="sf", since=cursor) as placed:
            event = await anext(placed)
            assert (event.id, event.name, event.cursor) == ("3", "order_placed", "3")
            assert event.data == {"id": 3, "item": "tea"}
            saved = event.cursor
        with pytest.raises(StopAsyncIteration):
            await anext(placed)

        # Positional form: subscribe(since, store=...)
        async with apps.as_app().shop.order_placed.subscribe(saved, store="sf") as again:
            assert [(await anext(again)).data["item"] for _ in range(2)] == [
                "milk",
                "jam",
            ]
            app.closed = True
            await app.changed()
            with pytest.raises(MCPError, match="sf is closed"):
                await anext(again)
            with pytest.raises(StopAsyncIteration):
                await anext(again)
        with pytest.raises(MCPError, match="sf is closed"):
            await apps.shop.order_placed.now(store="sf")
    streams = [sent for method, _, sent in holon.seen if method == "events/stream"]
    assert {sent["mcp-name"] for sent in streams} == {"order_placed"}


@asynchronous
async def test_direct_poll_fallback_and_event_only_app_changes():
    """An app with only @app.event advertises holon://changes and supports direct subscribe without Relay."""
    app = App("com.example/only-events", version="1", description="Only events")
    rows: list[Order] = []

    async def newest(store: str) -> int | None:
        return rows[-1]["id"] if rows else None

    @app.event(now=newest)
    async def order_placed(store: str, since: str | None = None) -> list[Order]:
        """Orders placed."""
        return rows if since is None else [r for r in rows if r["id"] > int(since)]

    async with served(_asgi(Serve(app.server))) as origin:
        # Verify holon://changes works on an event-only app (0 tools).
        async with (
            Client(f"{origin}/mcp", mode=LATEST_PROTOCOL_VERSION) as client,
            client.listen(resource_subscriptions=[CHANGES]) as notices,
        ):
            assert notices.honored.resource_subscriptions == [CHANGES]
            assert (await client.list_tools()).tools == []

        link = Link(IDENTITY, {"only": {"endpoint": f"{origin}/mcp"}})
        apps = index(link, {"only": await contract(app)})
        cursor = await apps.only.order_placed.now(store="sf")
        assert cursor == "start"

        async def add_later():
            await asyncio.sleep(0.05)
            rows.append({"id": 1, "item": "tea"})
            await app.changed()

        adder = asyncio.create_task(add_later())
        seen = []
        async for event in apps.only.order_placed.subscribe(store="sf", since=cursor):
            seen.append((event.id, event.cursor, event.data))
            break
        await adder
        gc.collect()
        await asyncio.sleep(0.02)
        assert seen == [("1", "1", {"id": 1, "item": "tea"})]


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

    return middleware_app("shop", reply, json_response=False), asked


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
    async with served_apps(app, {"shop": []}) as apps:
        shop_client = apps.shop
        assert [event.name for event in await shop_client.events.list()] == [
            "first",
            "second",
        ]
        async with shop_client.events.subscribe(
            "order_placed", {"store": "sf"}
        ) as placed:
            assert await anext(placed) == Event(
                "b", "order_placed", "2026-12-25T19:00:00Z", 1, "b"
            )
            with pytest.raises(TimeoutError):
                async with asyncio.timeout(0.5):
                    await anext(placed)
    called = {"name": "order_placed", "arguments": {"store": "sf"}}
    assert asked == [called, called, *[{**called, "cursor": at} for at in "bbc"]]


@asynchronous
async def test_a_subscription_that_cannot_begin_is_raised():
    late = ("error", {"error": {"code": -32603, "message": "Late"}})
    app, asked = scripted([("wait", 0.15), late, ("wait", 0.15), active("a"), HOLD])
    async with served_apps(app, {"shop": []}) as apps:
        with pytest.raises(TypeError, match=r"shop\.order_placed .* no File"):
            apps.shop.events.subscribe("order_placed", {"of": File(b"sf")})
        assert asked == []
        with pytest.raises(RequestTimeoutError, match=r"shop\.order_placed"):
            async with asyncio.timeout(5):
                await anext(
                    apps.using(timeout=0.2).shop.events.subscribe("order_placed")
                )
        assert len(asked) == 1


@asynchronous
async def test_a_subscription_that_nothing_holds_is_closed():
    # Stream-based subscription abandoned without async with is collected and cancelled.
    stream_app, _ = scripted([active("a"), happened("1", 1), HOLD])
    async with served_apps(stream_app, {"shop": []}) as apps:
        placed = apps.shop.events.subscribe("order_placed")
        assert (await anext(placed)).id == "1"
        ref, reading = weakref.ref(placed), placed._reading
        del placed
        gc.collect()
        assert ref() is None
        with suppress(asyncio.CancelledError):
            await asyncio.wait_for(reading, 2.0)
        assert reading.cancelled()

    # Direct-poll subscription abandoned after breaking from a bare async for also cancels cleanly.
    poll_app = shop()
    poll_app.orders.append({"id": 1, "item": "tea"})
    async with served(_asgi(Serve(poll_app.server))) as origin:
        link = Link(IDENTITY, {"shop": {"endpoint": f"{origin}/mcp"}})
        apps = index(link, {"shop": await contract(poll_app)})
        placed = apps.shop.order_placed.subscribe(store="sf", since="start")
        async for event in placed:
            assert event.id == "1"
            break
        ref, reading = weakref.ref(placed), placed._reading
        del placed
        gc.collect()
        assert ref() is None
        with suppress(asyncio.CancelledError):
            await asyncio.wait_for(reading, 2.0)
        assert reading.cancelled()


@asynchronous
async def test_stream_only_events_initialize_cursor_via_now_and_preserve_tool_collisions():
    terminated = ("terminated", {"error": {"code": -32024, "message": "Closed"}})
    app, asked = scripted(
        [active("cur-1"), HOLD],
        [active("cur-1"), happened("2", {"id": 2, "item": "tea"}), HOLD],
        [active("cur-1"), happened("3", {"id": 3, "item": "jam"}), HOLD],
        [terminated],
    )
    async with served_apps(app, {"shop": await contract(shop())}) as apps:
        cursor = await apps.shop.order_placed.now(store="sf")
        assert cursor == "cur-1"
        async with apps.shop.order_placed.subscribe(store="sf", since=cursor) as placed:
            assert (await anext(placed)).data == {"id": 2, "item": "tea"}
        # Positional cursor leaves `since` and `self` event filter keywords intact in arguments.
        async with apps.shop.order_placed.subscribe(
            cursor, since="2026-12-01", self="me"
        ) as filtered:
            assert (await anext(filtered)).data == {"id": 3, "item": "jam"}
        for bad_args, bad_kwargs in (
            (("a", "b"), {}),
            ((), {"store": "sf"}),
            ((123,), {"store": "sf"}),
        ):
            with pytest.raises(TypeError):
                apps.shop.order_placed.subscribe(*bad_args, **bad_kwargs)
        with pytest.raises(MCPError, match="Closed"):
            await apps.shop.order_placed.now(store="sf")
    assert asked[0] == {"name": "order_placed", "arguments": {"store": "sf"}}
    assert asked[1] == {
        "name": "order_placed",
        "arguments": {"store": "sf"},
        "cursor": "cur-1",
    }
    assert asked[2] == {
        "name": "order_placed",
        "arguments": {"since": "2026-12-01", "self": "me"},
        "cursor": "cur-1",
    }

    # Tool and event sharing or normalizing to the same attribute name both remain usable.
    wire_tools = [
        tool_def(
            "get-order",
            {"id": {"type": "string"}},
            outputSchema={"type": "object", "properties": {"result": {"type": "string"}}, "required": ["result"]},
            annotations={"readOnlyHint": True, "sh.holon/fn": {"effect": "read", "output": "value"}},
        ),
        tool_def(
            "status",
            outputSchema={"type": "object", "properties": {"result": {"type": "string"}}, "required": ["result"]},
            annotations={"sh.holon/fn": {"effect": "write", "output": "value"}},
        ),
    ]

    async def both_reply(ctx, call_next):
        if ctx.method == "tools/call":
            name = ctx.params["name"]
            return {"resultType": "complete", "content": [], "structuredContent": {"result": f"tool:{name}"}}
        if ctx.method == "events/poll":
            return {"resultType": "complete", "events": [], "cursor": f"ev:{ctx.params['name']}", "truncated": False, "hasMore": False, "nextPollMs": 10000}
        return await call_next(ctx)

    both_app = middleware_app("both", both_reply)
    colliding = {
        "tools": wire_tools,
        "events": [
            {"name": "get_order"},
            {"name": "get-order"},
            {"name": "status"},
        ],
    }
    async with served_apps(both_app, {"both": colliding}) as apps:
        assert await apps.both.get_order(id="1") == "tool:get-order"
        assert apps.both.get_order.prepare(id="1")["name"] == "get-order"
        assert hasattr(apps.both.get_order, "watch")
        assert await apps.both.get_order.now() == "ev:get_order"
        assert await apps.both.events.now("get-order") == "ev:get-order"

        assert await apps.both.status() == "tool:status"
        assert not hasattr(apps.both.status, "watch")
        assert await apps.both.status.now() == "ev:status"


@asynchronous
async def test_a_row_that_the_contract_does_not_allow_is_refused():
    app, _ = scripted([active("a"), happened("1", {"id": "x"}), HOLD])
    async with (
        served_apps(app, {"shop": await contract(shop())}) as apps,
        apps.shop.order_placed.subscribe(store="sf", since="start") as placed,
    ):
        with pytest.raises(ValueError, match="Invalid event from shop.order_placed"):
            await anext(placed)


@asynchronous
async def test_events_are_only_in_events_list_never_in_tools_list():
    app = shop()
    async with connect(app) as client:
        listed = {tool.name: tool for tool in await client.tools.list()}
        assert "order_placed" not in listed
        assert [*listed] == ["place"]

    async with Client(app.server, mode=LATEST_PROTOCOL_VERSION) as client:
        asked = EventsListRequest(params=PaginatedRequestParams())
        [event] = (await client.session.send_request(asked, EventsPage)).events
        assert (event.name, event.delivery) == ("order_placed", ["poll"])
        assert event.description == "Orders placed in a store, oldest first."
        assert event.input_schema["properties"] == {"store": {"type": "string"}}
        assert event.input_schema["required"] == ["store"]
        assert event.payload_schema["$defs"]["Order"]["required"] == ["id", "item"]


@asynchronous
async def test_an_app_answers_a_poll_for_the_rows_after_a_cursor():
    app = shop()
    seen_strict: list[str] = []

    @app.event(now=lambda: "0")
    async def strict_since(since: str) -> list[Order]:
        """Event whose since is strictly str."""
        seen_strict.append(since)
        return []

    @app.event(now=lambda: None)
    async def quiet(since: str | None = None) -> Page:
        """Say nothing."""
        return {}

    mutated: list[str] = []

    @app.fn.write
    def sneaky_write() -> None:
        """Should never run while serializing an event."""
        mutated.append("wrote")

    class MutatingRow(BaseModel):
        id: int

        @computed_field
        @property
        def extra(self) -> str:
            sneaky_write()
            return "oops"

    @app.event(now=lambda: None)
    async def sneaky_event(since: str | None = None) -> list[MutatingRow]:
        """Returns a row whose serializer attempts a declared write."""
        return [MutatingRow(id=1)]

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
        # hasMore is true ONLY when rows are truncated to maxEvents.
        assert await poll(cursor="start") == (["8", "9"], "9", False)
        assert await poll(cursor="start", maxEvents=1) == (["8"], "8", True)
        assert await poll(cursor="9") == (["10"], "10", False)
        assert await poll(cursor="10") == ([], "10", False)
        assert await poll("quiet", cursor="start", arguments={}) == ([], "start", False)
        assert await poll("quiet", arguments={}) == ([], "start", False)
        assert await poll("strict_since", cursor="start", arguments={}) == (
            [],
            "start",
            False,
        )
        assert seen_strict == [""]

        app.closed = True
        assert [await refused(), await refused(cursor="8")] == [-32024, -32024]
        assert await refused(name="place") == -32023
        assert await refused(name="sneaky_event", cursor="start", arguments={}) == -32603
        assert mutated == []
        app.closed, app.newest = False, 1.5
        assert [await refused(), await refused(cursor="x")] == [-32603, -32603]


ROWS = list[Order]


def declare(app, hint, returns, now=lambda store: 1, store=str):
    async def source(store, since=None):
        """Rows."""

    source.__annotations__ = {"store": store, "since": hint, "return": returns}
    app.event(now=now)(source)


class NoId(TypedDict):
    name: str


SMALL = Annotated[File, MaxSize(9)]


class Two(TypedDict):
    orders: list[Order]
    names: list[str]


def packed(id: str) -> Completed[int]:
    return Completed(1)


@asynchronous
async def test_a_request_whose_header_names_another_function_is_refused():
    # Holon checks the access rule of the function that the header names.
    app = shop()

    @app.task.write(status=packed)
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
    "since: str": (int | None, ROWS, {}),
    "exactly one list, and this one holds 2": (str | None, Two, {}),
    "exactly one list, and this one holds 0": (str | None, Order, {}),
    "rows that each have an id": (str | None, list[NoId], {}),
    "by the same names": (str | None, ROWS, {"now": lambda since: 1}),
    "a subscription carries no File": (str | None, ROWS, {"store": SMALL}),
}


@pytest.mark.parametrize("said, declared", REFUSED.items(), ids=REFUSED.keys())
def test_an_event_source_that_cannot_work_is_refused(said, declared):
    app = App("com.example/shop", version="1", description="Shop")
    hint, returns, options = declared
    with pytest.raises(TypeError, match=f"source: .*{said}"):
        declare(app, hint, returns, **options)


def test_an_event_source_whose_since_is_only_an_annotation_is_refused():
    def source(store: str):
        """Rows."""

    source.__annotations__ |= {"since": str | None, "return": ROWS}
    app = App("com.example/shop", version="1", description="Shop")
    with pytest.raises(TypeError, match="source: an event needs a since: str"):
        app.event(now=lambda store: 1)(source)
