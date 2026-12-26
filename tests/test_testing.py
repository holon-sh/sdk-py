"""``holon.testing``: starting, watching and subscribing in a test, and serving an app to the one under test."""

import asyncio

import pytest
from generated import contract, index
from helpers import asynchronous
from mcp.shared.exceptions import MCPError
from typing_extensions import TypedDict

from holon.app import App, Context, Cursor, Question, ToolError
from holon.client import (
    Done,
    Link,
    NotATask,
    TaskCancelled,
    Working,
    start,
    task,
)
from holon.testing import ToolCallError, connect


class Export(TypedDict):
    store: str
    by: str | None


class Order(TypedDict):
    id: int
    store: str


def reports():
    app = App("com.example/reports", version="1", description="Reports")
    app.go, app.orders = asyncio.Event(), []

    @app.fn.write(task=True)
    async def export_orders(ctx: Context, store: str) -> Export:
        """Export a store's orders."""
        if store == "none":
            raise ToolError("No such store.")
        await app.go.wait()
        return {"store": store, "by": ctx.principal.subject if ctx.principal else None}

    @app.fn.write(task=True, confirm=lambda ctx, store: Question(f"Clear {store}?"))
    async def clear(store: str) -> str:
        """Clear a store."""
        return f"cleared {store}"

    @app.fn.write
    def place(store: str) -> int:
        """Place an order."""
        app.orders.append({"id": len(app.orders) + 1, "store": store})
        return len(app.orders)

    @app.fn.read
    def count(store: str) -> int:
        """Count a store's orders."""
        return sum(each["store"] == store for each in app.orders)

    def newest(ctx: Context, store: str) -> int | None:
        if store == "secret":
            raise ToolError("Not yours.")
        return app.orders[-1]["id"] if app.orders else None

    @app.fn.read(now=newest)
    def order_placed(store: str, since: Cursor | None = None) -> list[Order]:
        """Orders placed in a store."""
        if store == "closed":
            raise ToolError("The store is closed.")
        rows = [each for each in app.orders if each["id"] > int(since or 0)]
        return [each for each in rows if each["store"] == store]

    app.export_orders, app.clear, app.place = export_orders, clear, place
    app.count, app.order_placed = count, order_placed
    return app


@asynchronous
async def test_a_test_starts_a_task_as_its_principal_and_gets_how_it_ends():
    app = reports()
    async with connect(app, principal={"subject": "ada"}) as ada:
        run = await ada.start(app.export_orders, store="sf")
        assert await run.status() == Working()
        app.go.set()
        assert await run.result() == {"store": "sf", "by": "ada"}
        assert await run.status() == Done({"store": "sf", "by": "ada"})

        app.go.clear()
        cut = await ada.start(app.export_orders, store="sf")
        await cut.cancel()
        with pytest.raises(TaskCancelled):
            await cut.result()
        with pytest.raises(ToolCallError, match="No such store"):
            await (await ada.start(app.export_orders, store="none")).result()
        with pytest.raises(NotATask):
            await ada.start(app.place, store="sf")
    assert app.orders == []


@asynchronous
async def test_a_test_accepts_the_question_of_a_task_before_it_starts():
    app = reports()
    async with connect(app) as client:
        run = await client.confirm("Clear sf?").start(app.clear, store="sf")
        assert await run.result() == "cleared sf"
        with pytest.raises(AssertionError, match="'Clear all\\?', got 'Clear sf\\?'"):
            await client.confirm("Clear all?").start(app.clear, store="sf")
        app.go.set()
        with pytest.raises(AssertionError, match="completed without asking"):
            await client.confirm("Sure?").start(app.export_orders, store="sf")
        with pytest.raises(ToolCallError):
            await client.start(app.clear, store="sf")


@asynchronous
async def test_a_test_watches_a_read_and_subscribes_to_its_events():
    app = reports()
    async with connect(app) as client:
        seen = []
        async for counted in client.watch(app.count, store="sf"):
            seen.append(counted)
            if counted == 2:
                break
            await client.call(app.place, store="sf")
        assert seen == [0, 1, 2]

        async with await client.subscribe(app.order_placed, store="sf") as placed:
            assert placed.cursor == "2"
            await client.call(app.place, store="la")
            await client.call(app.place, store="sf")
            assert (await anext(placed)).data == {"id": 4, "store": "sf"}
        async with await client.subscribe(
            app.order_placed, store="sf", since="1"
        ) as later:
            assert [(await anext(later)).id for _ in range(2)] == ["2", "4"]
        with pytest.raises(MCPError, match="Not yours"):
            await client.subscribe(app.order_placed, store="secret")
        with pytest.raises(MCPError, match="The store is closed"):
            await anext(await client.subscribe(app.order_placed, store="closed"))


@asynchronous
async def test_a_subscription_to_a_source_without_rows_gets_the_first_one():
    app = reports()
    async with (
        connect(app) as client,
        await client.subscribe(app.order_placed, store="sf") as placed,
    ):
        await client.call(app.place, store="sf")
        assert (await anext(placed)).id == "1"


@asynchronous
async def test_an_app_under_test_starts_a_task_of_the_app_that_a_test_serves(
    monkeypatch,
):
    peer = reports()
    link = Link({"name": "shop", "version": "1"})
    apps = index(link, {"reports": await contract(peer)})
    shop = App("com.example/shop", version="1", description="Shop")

    @shop.fn.write
    async def start_export() -> str:
        """Start an export."""
        return (await start(apps.reports.export_orders, store="sf")).id

    @shop.fn.read
    async def get_export(run: str) -> Export:
        """Get an export."""
        return await task(apps.reports.export_orders, run).result()

    who = {"subject": "ada"}
    async with connect(peer) as served, connect(shop, principal=who) as ada:
        monkeypatch.setenv("REPORTS_MCP_URL", served.url)
        run = await ada.call(start_export)
        peer.go.set()
        assert await ada.call(get_export, run) == {"store": "sf", "by": "ada"}
        with pytest.raises(ToolCallError, match="Task not found"):
            await ada.as_({"subject": "bob"}).call(get_export, run)
