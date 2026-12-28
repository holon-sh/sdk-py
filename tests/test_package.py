"""Consumer contracts at the generated ``holon.apps`` and ``holon.app`` boundaries."""

import json
import os
import re
import subprocess
import sys
import textwrap
from functools import partial

from generated import generate

import holon.app

STRING, INTEGER = {"type": "string"}, {"type": "integer"}


def closed(*required, **properties):
    return {
        "type": "object",
        "properties": properties,
        "required": [*required],
        "additionalProperties": False,
    }


def tool(name, input, output=None):
    listed = {"name": name, "inputSchema": input}
    return listed if output is None else {**listed, "outputSchema": output}


NAMES = ["arguments", "class", "name", "options", "order-id", "self", "timeout"]
READ = closed("id", id=STRING, limit=INTEGER, **dict.fromkeys(NAMES, STRING))
FIND = {"type": "object", "anyOf": [READ, closed("email", email=STRING)]}
TOTAL = closed("total", total={"type": "number"})
ORDER_ITEM = closed("id", id=INTEGER)
ORDER_LIST = {"type": "array", "items": ORDER_ITEM}
LISTS = {
    "billing": [tool("charge", closed("amount", amount={"type": "number"}))],
    "orders": [
        tool("read", READ, TOTAL),
        tool("get-order", READ, TOTAL),
        tool("find", FIND),
        tool("ping", closed()),
    ],
    "planner": [tool("plan.week", closed("week", week=INTEGER))],
    "shop": [
        tool("open", closed("store", store=STRING), closed("result", result=ORDER_LIST)),
        tool("export", closed("store", store=STRING), closed("url", url=STRING)),
        tool("count", closed(), closed("result", result=INTEGER)),
        tool("clear", closed(), closed("result", result={"type": "null"})),
    ],
}

SHOP_PYI = """
from typing import TypeAlias, TypedDict, Unpack, overload
from holon.app import Event, Subscription, Task, ToolCall, WatchStream

class StoreInput(TypedDict):
    store: str

class EmptyInput(TypedDict):
    pass

class OrderRow(TypedDict):
    id: int

class ExportOutput(TypedDict):
    url: str

class Outputs:
    export: TypeAlias = ExportOutput
    open: TypeAlias = list[OrderRow]
    count: TypeAlias = int
    clear: TypeAlias = None

class _OpenTool:
    async def __call__(self, /, **arguments: Unpack[StoreInput]) -> list[OrderRow]: ...
    def prepare(self, /, **arguments: Unpack[StoreInput]) -> ToolCall[list[OrderRow]]: ...
    def watch(self, /, **arguments: Unpack[StoreInput]) -> WatchStream[list[OrderRow]]: ...

class _ExportTool:
    async def __call__(self, /, **arguments: Unpack[StoreInput]) -> ExportOutput: ...
    def prepare(self, /, **arguments: Unpack[StoreInput]) -> ToolCall[ExportOutput]: ...
    async def start(self, /, **arguments: Unpack[StoreInput]) -> Task[ExportOutput]: ...
    def task(self, id: str, /) -> Task[ExportOutput]: ...

class _CountTool:
    async def __call__(self, /, **arguments: Unpack[EmptyInput]) -> int: ...
    def prepare(self, /, **arguments: Unpack[EmptyInput]) -> ToolCall[int]: ...
    def watch(self, /, **arguments: Unpack[EmptyInput]) -> WatchStream[int]: ...

class _ClearTool:
    async def __call__(self, /, **arguments: Unpack[EmptyInput]) -> None: ...
    def prepare(self, /, **arguments: Unpack[EmptyInput]) -> ToolCall[None]: ...

class _PlacedEvent:
    async def now(self, /, **arguments: Unpack[StoreInput]) -> str: ...
    @overload
    def subscribe(self, since: str, /, **arguments: Unpack[StoreInput]) -> Subscription[OrderRow]: ...
    @overload
    def subscribe(self, /, *, since: str, **arguments: Unpack[StoreInput]) -> Subscription[OrderRow]: ...

class Shop:
    open: _OpenTool
    export: _ExportTool
    count: _CountTool
    clear: _ClearTool
    placed: _PlacedEvent
"""

ORDERS_PYI = """
from typing import NotRequired, TypeAlias, TypedDict, Unpack, overload
from mcp.types import CallToolResult
from holon.app import ToolCall, WatchStream

ReadInput = TypedDict(
    "ReadInput",
    {
        "id": str,
        "limit": NotRequired[int],
        "arguments": NotRequired[str],
        "class": NotRequired[str],
        "name": NotRequired[str],
        "options": NotRequired[str],
        "order-id": NotRequired[str],
        "self": NotRequired[str],
        "timeout": NotRequired[str],
    },
)

class EmailInput(TypedDict):
    email: str

class TotalOutput(TypedDict):
    total: float

class EmptyInput(TypedDict):
    pass

class Inputs:
    read: TypeAlias = ReadInput

class Outputs:
    read: TypeAlias = TotalOutput
    get_order: TypeAlias = TotalOutput

class _ReadTool:
    async def __call__(self, /, **arguments: Unpack[ReadInput]) -> TotalOutput: ...
    def prepare(self, /, **arguments: Unpack[ReadInput]) -> ToolCall[TotalOutput]: ...
    def watch(self, /, **arguments: Unpack[ReadInput]) -> WatchStream[TotalOutput]: ...

class _GetOrderTool:
    async def __call__(self, /, **arguments: Unpack[ReadInput]) -> TotalOutput: ...
    def prepare(self, /, **arguments: Unpack[ReadInput]) -> ToolCall[TotalOutput]: ...

class _FindTool:
    @overload
    async def __call__(self, /, **arguments: Unpack[ReadInput]) -> CallToolResult: ...
    @overload
    async def __call__(self, /, **arguments: Unpack[EmailInput]) -> CallToolResult: ...
    @overload
    def prepare(self, /, **arguments: Unpack[ReadInput]) -> ToolCall[CallToolResult]: ...
    @overload
    def prepare(self, /, **arguments: Unpack[EmailInput]) -> ToolCall[CallToolResult]: ...

class _PingTool:
    async def __call__(self, /, **arguments: Unpack[EmptyInput]) -> CallToolResult: ...
    def prepare(self, /, **arguments: Unpack[EmptyInput]) -> ToolCall[CallToolResult]: ...

class Orders:
    read: _ReadTool
    get_order: _GetOrderTool
    find: _FindTool
    ping: _PingTool
"""

PLANNER_PYI = """
from typing import TypedDict, Unpack
from mcp.types import CallToolResult
from holon.app import ToolCall

class PlanWeekInput(TypedDict):
    week: int

class _PlanWeekTool:
    def prepare(self, /, **arguments: Unpack[PlanWeekInput]) -> ToolCall[CallToolResult]: ...

class Planner:
    plan_week: _PlanWeekTool
"""

APPS = """
from collections.abc import Mapping as _Mapping
from holon._client import App as _App, Apps as _Base, Binding as _Binding, Link as _Link, Own as _Own
from . import billing as _billing, orders as _orders, planner as _planner, shop as _shop

class Apps:
    class billing(_App, _billing.Billing): ...
    class orders(_App, _orders.Orders): ...
    class planner(_Own, _planner.Planner): ...
    class shop(_App, _shop.Shop): ...

class _Apps(_Base):
    def __init__(self, link: _Link) -> None:
        super().__init__(link)
        self.billing = Apps.billing(link, "billing", _billing.Billing, {"charge": {}})
        self.orders = Apps.orders(
            link,
            "orders",
            _orders.Orders,
            {
                "read": {"readOnlyHint": True, "sh.holon/fn": {"effect": "read", "output": "object"}},
                "get-order": {"sh.holon/fn": {"effect": "write", "output": "object"}},
                "find": {},
                "ping": {},
            },
        )
        self.planner = Apps.planner("planner", _planner.Planner)
        self.shop = Apps.shop(
            link,
            "shop",
            _shop.Shop,
            {
                "open": {"readOnlyHint": True, "sh.holon/fn": {"effect": "read", "output": "value"}},
                "export": {"sh.holon/fn": {"effect": "write", "output": "object", "task": True}},
                "count": {"readOnlyHint": True, "sh.holon/fn": {"effect": "read", "output": "value"}},
                "clear": {"sh.holon/fn": {"effect": "destructive", "output": "void"}},
            },
            events=[{"name": "placed", "payloadSchema": {"type": "object", "properties": {"id": {"type": "integer"}}, "required": ["id"]}}],
        )

class _HolonApps(_Apps):
    def act_as(self, subject: str, *, actor: str | None = None) -> _Apps:
        return _Apps(self._link.act_as(subject, actor))
    def as_app(self) -> _Apps:
        return _Apps(self._link.as_app())

_LINK = _Link({"name": "example.com/planner", "version": "1.2.0"})
apps = _HolonApps(_LINK)

def create_apps(bindings: _Mapping[str, _Binding]) -> _Apps:
    return _Apps(_Link(_LINK.identity, bindings))
"""

CHECK = """from typing import Any

from mcp.types import CallToolResult, ElicitRequestParams, ElicitResult, InputRequiredResult, Tool

from holon.app import (
    Binding,
    Caller,
    Cancelled,
    Completed,
    EgressDestination,
    Event,
    Failed,
    Subscription,
    Task,
    ToolCall,
    WatchStream,
    Working,
    context,
)
from holon._client import App, Link, ToolResult
from holon._tasks import CreateTaskResult, DetailedTask
from holon.apps import apps, create_apps, shop
from holon.apps.orders import Inputs, Outputs

async def ask(asked: ElicitRequestParams) -> ElicitResult:
    return ElicitResult(action="decline")

async def run() -> float:
    arguments: Inputs.read = {
        "id": "order-1", "limit": 2, "name": "n", "timeout": "t", "options": "o",
        "self": "s", "arguments": "a", "class": "c", "order-id": "id",
    }
    output: Outputs.read = await apps.orders.read(**arguments)
    await apps.act_as("bob", actor="demo").orders.read(**arguments)
    await apps.as_app().using(timeout=5).orders.ping()
    await apps.using(meta={"example.com/person": "theo"}, elicit=ask).billing.charge(amount=1.5)
    whole: CallToolResult | InputRequiredResult = await apps.orders.tools.call("get-order", {"id": "1"})
    catalog: list[Tool] = await apps.orders.tools.list()
    result = await apps.orders.tools.call(apps.orders.read.prepare(**arguments))
    if result.result_type == "complete" and not result.is_error:
        total: float = result.structured_content["total"]
    untyped: ToolResult[object] = await apps.orders.tools.call(apps.orders.ping.prepare())
    started = await apps.orders.tasks.start("read", {"id": "order-1"})
    if isinstance(started, CreateTaskResult):
        task: DetailedTask = await apps.orders.tasks.get(started.task_id)
        await apps.orders.tasks.update(started.task_id, {})
        await apps.orders.tasks.cancel(started.task_id)
    begun = await apps.orders.tasks.start(apps.orders.get_order.prepare(id="order-1"))
    if not isinstance(begun, CreateTaskResult):
        answered: ToolResult[Outputs.get_order] = begun
    await create_apps({"orders": {"endpoint": "http://127.0.0.1:1"}}).orders.ping()
    return output["total"]

async def run_tasks(saved: str) -> str:
    started: Task[shop.Outputs.export] = await apps.shop.export.start(store="sf")
    found: Task[shop.Outputs.export] = apps.shop.export.task(started.id)
    match await found.status():
        case Completed(value=export):
            return export["url"]
        case Working(message=message):
            said: str | None = message
        case Failed(message=err):
            _err: str = err
        case Cancelled():
            pass
    opened: list[int] = [order["id"] for order in await apps.shop.open(store="sf")]
    await apps.shop.clear()
    stream: WatchStream[list[shop.OrderRow]] = apps.as_app().shop.open.watch(store="sf")
    async for now in stream:
        opened = [order["id"] for order in now]
    async with apps.shop.count.watch() as counts:
        async for counted in counts:
            _n: int = counted
    cursor: str = await apps.shop.placed.now(store="sf")
    sub: Subscription[shop.OrderRow] = apps.shop.placed.subscribe(store="sf", since=cursor)
    async for event in sub:
        seen: Event[shop.OrderRow] = event
        opened.append(event.data["id"])
        saved = event.cursor
    async with apps.shop.placed.subscribe(saved, store="sf") as pos:
        async for event in pos:
            saved = event.cursor
    call: ToolCall[shop.ExportOutput] = apps.shop.export.prepare(store="sf")
    typed_open: ToolCall[list[shop.OrderRow]] = open_call
    wrapped = await apps.shop.tools.call(typed_open)
    if wrapped.result_type == "complete" and not wrapped.is_error:
        wire: dict[str, Any] | None = wrapped.structured_content
    return (await started.result())["url"]

open_call = apps.shop.open.prepare(store="sf")
prepared: ToolCall[CallToolResult] = apps.planner.plan_week.prepare(week=1)
carried: list[ToolCall[CallToolResult]] = [prepared, apps.orders.find.prepare(email="user@example.com")]
dynamic = App(Link({"name": "example.com/scheduler", "version": "1"}), "planner")

async def dispatch() -> ToolResult[object]:
    return await dynamic.tools.call(prepared)

bound: Binding = Binding(
    env={"DB": Caller("tasks", "production").identifier},
    egress=[EgressDestination(host="db.internal", ports=[5432])],
)
_ = context
"""

REFUSED = {
    "await apps.orders.missing()": "attr-defined",
    "await apps.orders.tasks('read')": "operator",
    "await apps.orders.tools.call(prepared, {'week': 2})": "call-overload",
    "await apps.planner.tools.call('plan.week')": "attr-defined",
    "apps.orders.read.prepare(id=1)": "arg-type",
    "apps.using(timeout='soon')": "arg-type",
    "apps.as_app().act_as('bob')": "attr-defined",
    "create_apps({}).as_app()": "attr-defined",
    "create_apps({'orders': {'endpoint': 1}})": "typeddict-item",
    "apps.shop.export(store='sf')": "unused-coroutine",
    "await apps.shop.export.start()": "call-arg",
    "await apps.shop.export.start(store=1)": "arg-type",
    "await apps.shop.open.start(store='sf')": "attr-defined",
    "await apps.orders.ping.start()": "attr-defined",
    "apps.shop.open.task('id')": "attr-defined",
    "apps.shop.export.watch(store='sf')": "attr-defined",
    "apps.shop.open.subscribe(store='sf', since='1')": "attr-defined",
    "apps.shop.placed.subscribe(store='sf', since=1)": "call-overload",
    "apps.shop.placed.subscribe(store='sf')": "call-overload",
    "_bad_rows: ToolResult[list[shop.OrderRow]] = await apps.shop.tools.call(open_call)": "assignment",
}

MISUSE = """from check import open_call, prepared
from holon._client import ToolResult
from holon.apps import apps, create_apps, shop
async def refused() -> None:
"""


def test_generated_clients_combine_app_types_with_installed_runtime(tmp_path):
    apps_dir = tmp_path / "holon" / "apps"
    for name, tools in LISTS.items():
        (apps_dir / name).mkdir(parents=True)
        for file, text in generate(name, tools).items():
            (apps_dir / name / file).write_text(text)
    (apps_dir / "shop" / "__init__.pyi").write_text(SHOP_PYI)
    (apps_dir / "orders" / "__init__.pyi").write_text(ORDERS_PYI)
    (apps_dir / "planner" / "__init__.pyi").write_text(PLANNER_PYI)
    (apps_dir / "__init__.py").write_text(APPS)
    (tmp_path / "check.py").write_text(CHECK)
    (tmp_path / "misuse.py").write_text(
        MISUSE + "".join(f"    {line}\n" for line in REFUSED)
    )
    env = {k: v for k, v in os.environ.items() if k not in {"MYPYPATH", "PYTHONPATH"}}
    run = partial(subprocess.run, cwd=tmp_path, env=env, text=True)
    mypy = [sys.executable, "-m", "mypy", "--strict", "--enable-error-code", "unused-coroutine"]

    run([*mypy, "check.py"], check=True)
    run([sys.executable, "check.py"], check=True)

    refused = run([*mypy, "misuse.py"], capture_output=True).stdout
    errors = re.findall(r"^misuse.py:(\d+): error: .*\[(.+)\]$", refused, re.MULTILINE)
    first = MISUSE.count("\n") + 1
    assert errors == [
        (str(line), code) for line, code in enumerate(REFUSED.values(), first)
    ]


def test_the_documented_app_and_confirm_lambda_types_and_runs(tmp_path):
    documented = textwrap.dedent((holon.app.__doc__ or "").partition("::\n")[2])
    (tmp_path / "orders.py").write_text(documented)
    misuse = """from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from orders import app, price_of
from typing_extensions import TypedDict

from holon.app import App, Completed, TaskState, Working, context
from holon.testing import connect


class Sale(TypedDict):
    id: int


async def newest(item: str) -> int | None:
    return None


@app.event(now=lambda item: "1")
def sold(item: str, since: str | None = None) -> list[Sale]:
    \"\"\"What was sold.\"\"\"
    return [] if since else [{"id": 1}]


@app.event(now=newest)
async def sold_later(item: str, since: str | None = None) -> list[Sale]:
    \"\"\"What was sold.\"\"\"
    return []


async def arrived(id: str) -> TaskState[int] | None:
    return Completed(1) if id == "tea" else None


def give_up(id: str) -> None: ...


@app.task(status=arrived, cancel=give_up, destructive=False)
async def restock(item: str) -> str:
    \"\"\"Order more of an item.\"\"\"
    await app.changed()
    return item


# Passing an untyped lambda to confirm must NOT erase parameter types to Any.
@app.fn(confirm=lambda order_id: f"Cancel {order_id}?")
async def cancel_order(order_id: int) -> None:
    \"\"\"Cancel an order.\"\"\"
    _owner: str = context().owner


app.task.write(status=newest)  # type: ignore[arg-type]
app.task.write()  # type: ignore[call-arg]
app.fn.read(now=newest)  # type: ignore[call-overload]


@asynccontextmanager
async def lifespan(app: App) -> AsyncIterator[str]:
    yield app.server.name


App("com.example/stock", version="1", description="Stock", lifespan=lifespan)
App()


async def check_types() -> None:
    await cancel_order("not-an-int")  # type: ignore[arg-type]
    async with connect(app) as client:
        await client.call(price_of, item=1)  # type: ignore[call-overload]
        ordered: int = await client.call(restock, item="tea")
        raw_id: str = await client.start(restock, item="tea")
        print(ordered, (await client.tasks.get(raw_id)).status)
"""
    (tmp_path / "misuse.py").write_text(misuse)
    env = {k: v for k, v in os.environ.items() if k not in {"MYPYPATH", "PYTHONPATH"}}
    for command in (
        ["mypy", "--strict", "orders.py", "misuse.py"],
        ["pytest", "orders.py"],
    ):
        subprocess.run(
            [sys.executable, "-m", *command], cwd=tmp_path, env=env, check=True
        )


def test_canonical_reports_and_shop_example_typechecks_lints_and_runs(tmp_path):
    """Verify the exact reports/server.py and shop/client.py syntax end-to-end."""
    (tmp_path / "server.json").write_text(
        json.dumps(
            {
                "name": "com.example/reports",
                "version": "1.0.0",
                "description": "Order reports",
            }
        )
    )
    server_src = textwrap.dedent(
        """\
        import asyncio
        import sqlite3
        from collections.abc import AsyncIterator
        from contextlib import asynccontextmanager
        from typing import Annotated
        from uuid import uuid4

        from holon.app import (
            Accept,
            App,
            Cancelled,
            Completed,
            Failed,
            File,
            MaxSize,
            TaskState,
            ToolError,
            Working,
            context,
        )
        from pydantic import BaseModel

        db = sqlite3.connect("reports.db", isolation_level=None, check_same_thread=False)
        db.executescript(
            \"\"\"
            CREATE TABLE IF NOT EXISTS orders (
                id INTEGER PRIMARY KEY, store TEXT, owner TEXT, item TEXT, receipt BLOB
            );
            CREATE TABLE IF NOT EXISTS exports (
                id TEXT PRIMARY KEY, store TEXT, owner TEXT, status TEXT, detail TEXT
            );
            \"\"\"
        )


        class Order(BaseModel):
            id: int
            item: str


        class Export(BaseModel):
            csv: str


        def orders_of(store: str, owner: str) -> list[Order]:
            sql = "SELECT id, item FROM orders WHERE store = ? AND owner = ? ORDER BY id"
            rows = db.execute(sql, (store, owner)).fetchall()
            return [Order(id=row_id, item=item) for row_id, item in rows]


        async def export_waiting() -> None:
            while True:
                await asyncio.sleep(0.05)
                waiting = db.execute(
                    "SELECT id, store, owner FROM exports WHERE status = 'working'"
                ).fetchall()
                for task_id, store, owner in waiting:
                    lines = [f"{o.id},{o.item}" for o in orders_of(store, owner)]
                    done = (
                        ("completed", "\\n".join(lines))
                        if lines
                        else ("failed", f"You have no orders in {store}.")
                    )
                    db.execute(
                        "UPDATE exports SET status = ?, detail = ? "
                        "WHERE id = ? AND status = 'working'",
                        (*done, task_id),
                    )


        @asynccontextmanager
        async def worker(_: App) -> AsyncIterator[None]:
            working = asyncio.create_task(export_waiting())
            try:
                yield
            finally:
                working.cancel()


        app = App(lifespan=worker)

        Receipt = Annotated[File, Accept("image/*", ".pdf"), MaxSize(5_000_000)]


        @app.fn.read
        async def orders(store: str) -> list[Order]:
            \"\"\"List the caller's orders in a store.\"\"\"
            return orders_of(store, context().owner)


        @app.fn.write(destructive=False)
        async def attach_receipt(order_id: int, receipt: Receipt) -> None:
            \"\"\"Attach a receipt to one of the caller's orders.\"\"\"
            sql = "UPDATE orders SET receipt = ? WHERE id = ? AND owner = ?"
            updated = db.execute(sql, (await receipt.read(), order_id, context().owner))
            if not updated.rowcount:
                raise ToolError(f"You have no order {order_id}.")


        def confirm_cancel(order_id: int) -> str:
            return f"Cancel order {order_id}?"


        @app.fn.write(confirm=confirm_cancel)
        async def cancel_order(order_id: int) -> None:
            \"\"\"Cancel one of the caller's orders.\"\"\"
            db.execute(
                "DELETE FROM orders WHERE id = ? AND owner = ?",
                (order_id, context().owner),
            )


        async def export_status(task_id: str) -> TaskState[Export] | None:
            row = db.execute(
                "SELECT status, detail FROM exports WHERE id = ? AND owner = ?",
                (task_id, context().owner),
            ).fetchone()
            match row:
                case ("working", detail):
                    return Working(detail)
                case ("completed", detail):
                    return Completed(Export(csv=detail))
                case ("failed", detail):
                    return Failed(detail)
                case ("cancelled", _):
                    return Cancelled()
            return None


        async def stop_export(task_id: str) -> None:
            db.execute(
                "UPDATE exports SET status = 'cancelled' WHERE id = ? AND status = 'working'",
                (task_id,),
            )


        @app.task.write(status=export_status, cancel=stop_export, destructive=False)
        async def export_orders(store: str) -> str:
            \"\"\"Export the caller's orders in a store as CSV.\"\"\"
            task_id = str(uuid4())
            db.execute(
                "INSERT INTO exports VALUES (?, ?, ?, 'working', 'Waiting to start')",
                (task_id, store, context().owner),
            )
            return task_id


        async def newest_order(store: str) -> int | None:
            row = db.execute(
                "SELECT max(id) FROM orders WHERE store = ?", (store,)
            ).fetchone()
            return int(row[0]) if row is not None and row[0] is not None else None


        @app.event(now=newest_order)
        async def order_placed(store: str, since: str | None = None) -> list[Order]:
            \"\"\"An order was placed in a store.\"\"\"
            if since is None:
                rows = db.execute(
                    "SELECT id, item FROM orders WHERE store = ? ORDER BY id LIMIT 100",
                    (store,),
                ).fetchall()
            else:
                rows = db.execute(
                    "SELECT id, item FROM orders "
                    "WHERE store = ? AND id > ? ORDER BY id LIMIT 100",
                    (store, int(since)),
                ).fetchall()
            return [Order(id=row_id, item=item) for row_id, item in rows]
        """
    )
    (tmp_path / "server.py").write_text(server_src)

    client_src = textwrap.dedent(
        """\
        from pathlib import Path

        from holon.app import File, Working
        from mcp.types import ElicitRequestParams, ElicitResult

        from holon.apps import apps


        async def yes(_question: ElicitRequestParams) -> ElicitResult:
            return ElicitResult(action="accept")


        async def visit(customer: str, store: str) -> None:
            \"\"\"Go through one customer's orders.\"\"\"
            reports = apps.act_as(customer).using(elicit=yes).reports

            first, second, *_ = await reports.orders(store=store)
            await reports.attach_receipt(
                order_id=first["id"],
                receipt=File(b"Paid", name="receipt.pdf", mime_type="application/pdf"),
            )
            await reports.cancel_order(order_id=second["id"])

            export = await reports.export_orders(store=store)
            print(export["csv"])

            started = await reports.export_orders.start(store=store)
            task = reports.export_orders.task(started.id)
            if isinstance(await task.status(), Working):
                await task.cancel()

            async for current in reports.orders.watch(store=store):
                print(f"{customer} has {len(current)} orders")
                if len(current) <= 1:
                    break


        async def reserve_stock(store: str) -> None:
            \"\"\"Reserve stock for each new order, including orders placed while offline.\"\"\"
            order_placed = apps.as_app().reports.order_placed
            saved = Path(f"{store}.cursor")
            if not saved.exists():
                saved.write_text(await order_placed.now(store=store))
            async for event in order_placed.subscribe(store=store, since=saved.read_text()):
                print(f"Reserve {event.data['item']}")
                saved.write_text(event.cursor)
        """
    )
    reports_apps = tmp_path / "holon" / "apps"
    (reports_apps / "reports").mkdir(parents=True)
    reports_tools = [
        tool("orders", closed("store", store=STRING), closed("result", result={"type": "array", "items": closed("id", "item", id=INTEGER, item=STRING)})),
        tool("attach_receipt", closed("order_id", "receipt", order_id=INTEGER, receipt={"type": "object", "x-mcp-file": {}}), closed("result", result={"type": "null"})),
        tool("cancel_order", closed("order_id", order_id=INTEGER), closed("result", result={"type": "null"})),
        tool("export_orders", closed("store", store=STRING), closed("csv", csv=STRING)),
    ]
    for file, text in generate("reports", reports_tools).items():
        (reports_apps / "reports" / file).write_text(text)
    (reports_apps / "reports" / "__init__.pyi").write_text(
        textwrap.dedent(
            """\
            from typing import TypedDict, Unpack, overload
            from holon.app import File, Subscription, Task, ToolCall, WatchStream

            class StoreIn(TypedDict):
                store: str
            class AttachIn(TypedDict):
                order_id: int
                receipt: File
            class CancelIn(TypedDict):
                order_id: int
            class OrderDict(TypedDict):
                id: int
                item: str
            class ExportDict(TypedDict):
                csv: str
            class _Orders:
                async def __call__(self, /, **arguments: Unpack[StoreIn]) -> list[OrderDict]: ...
                def prepare(self, /, **arguments: Unpack[StoreIn]) -> ToolCall[list[OrderDict]]: ...
                def watch(self, /, **arguments: Unpack[StoreIn]) -> WatchStream[list[OrderDict]]: ...
            class _Attach:
                async def __call__(self, /, **arguments: Unpack[AttachIn]) -> None: ...
                def prepare(self, /, **arguments: Unpack[AttachIn]) -> ToolCall[None]: ...
            class _Cancel:
                async def __call__(self, /, **arguments: Unpack[CancelIn]) -> None: ...
                def prepare(self, /, **arguments: Unpack[CancelIn]) -> ToolCall[None]: ...
            class _Export:
                async def __call__(self, /, **arguments: Unpack[StoreIn]) -> ExportDict: ...
                def prepare(self, /, **arguments: Unpack[StoreIn]) -> ToolCall[ExportDict]: ...
                async def start(self, /, **arguments: Unpack[StoreIn]) -> Task[ExportDict]: ...
                def task(self, id: str, /) -> Task[ExportDict]: ...
            class _OrderPlaced:
                async def now(self, /, **arguments: Unpack[StoreIn]) -> str: ...
                @overload
                def subscribe(self, since: str, /, **arguments: Unpack[StoreIn]) -> Subscription[OrderDict]: ...
                @overload
                def subscribe(self, /, *, since: str, **arguments: Unpack[StoreIn]) -> Subscription[OrderDict]: ...
            class Reports:
                orders: _Orders
                attach_receipt: _Attach
                cancel_order: _Cancel
                export_orders: _Export
                order_placed: _OrderPlaced
            """
        )
    )
    (reports_apps / "__init__.py").write_text(
        textwrap.dedent(
            """\
            from holon._client import App as _App, Apps as _Base, Link as _Link
            from . import reports as _reports

            class Apps:
                class reports(_App, _reports.Reports): ...

            class _Apps(_Base):
                def __init__(self, link: _Link) -> None:
                    super().__init__(link)
                    self.reports = Apps.reports(
                        link,
                        "reports",
                        _reports.Reports,
                        {
                            "orders": {"readOnlyHint": True, "sh.holon/fn": {"effect": "read", "output": "value"}},
                            "attach_receipt": {"destructiveHint": False, "sh.holon/fn": {"effect": "write", "output": "void"}},
                            "cancel_order": {"destructiveHint": True, "sh.holon/fn": {"effect": "destructive", "output": "void"}},
                            "export_orders": {"destructiveHint": False, "sh.holon/fn": {"effect": "write", "output": "object", "task": True}},
                        },
                        events=[{"name": "order_placed", "payloadSchema": {"type": "object", "properties": {"id": {"type": "integer"}, "item": {"type": "string"}}, "required": ["id", "item"]}}],
                    )

            class _HolonApps(_Apps):
                def act_as(self, subject: str, *, actor: str | None = None) -> _Apps:
                    return _Apps(self._link.act_as(subject, actor))
                def as_app(self) -> _Apps:
                    return _Apps(self._link.as_app())

            apps = _HolonApps(_Link({"name": "com.example/shop", "version": "1.0.0"}))
            """
        )
    )
    (tmp_path / "client.py").write_text(client_src)

    env = {k: v for k, v in os.environ.items() if k not in {"MYPYPATH", "PYTHONPATH"}}
    subprocess.run(
        [
            sys.executable,
            "-m",
            "mypy",
            "--strict",
            "--enable-error-code",
            "unused-coroutine",
            "server.py",
            "client.py",
        ],
        cwd=tmp_path,
        env=env,
        check=True,
    )
    subprocess.run(
        [
            sys.executable,
            "-m",
            "ruff",
            "check",
            "--select",
            "F,E,W,N,B,UP,RUF,I,A",
            "server.py",
            "client.py",
        ],
        cwd=tmp_path,
        env=env,
        check=True,
    )

    # Exercise both reports/server.py and shop/client.py live over local HTTP with SQLite!
    exercise_src = textwrap.dedent(
        """\
        import asyncio
        from contextlib import suppress
        import os
        import socket
        import uvicorn
        from holon.app import Caller
        from holon.testing import waypoint
        import server
        import client
        from holon.apps import apps

        async def main() -> None:
            owner = "user:https://issuer.test:ada"
            server.db.execute(
                "INSERT INTO orders (id, store, owner, item) VALUES (1, 'sf', ?, 'tea')",
                (owner,),
            )
            server.db.execute(
                "INSERT INTO orders (id, store, owner, item) VALUES (2, 'sf', ?, 'milk')",
                (owner,),
            )
            sock = socket.create_server(("127.0.0.1", 0))
            port = sock.getsockname()[1]
            srv = uvicorn.Server(
                uvicorn.Config(
                    waypoint(server.app, caller=Caller("shop", "production")),
                    log_level="warning",
                    timeout_graceful_shutdown=0,
                )
            )
            serving = asyncio.create_task(srv.serve(sockets=[sock]))
            while not srv.started:
                await asyncio.sleep(0.01)
            os.environ["REPORTS_MCP_URL"] = f"http://127.0.0.1:{port}/mcp"
            try:
                await client.visit("ada", "sf")
                prepared = apps.reports.orders.prepare(store="sf")
                raw = await apps.act_as("ada").reports.tools.call(prepared)
                assert not raw.is_error and raw.structured_content == {
                    "result": [{"id": 1, "item": "tea"}]
                }
                # Also exercise reserve_stock via direct poll fallback with a new order arriving.
                reserving = asyncio.create_task(client.reserve_stock("sf"))
                await asyncio.sleep(0.15)
                server.db.execute(
                    "INSERT INTO orders (id, store, owner, item) VALUES (3, 'sf', ?, 'jam')",
                    (owner,),
                )
                await server.app.changed()
                await asyncio.sleep(0.2)
                reserving.cancel()
                with suppress(asyncio.CancelledError):
                    await reserving
                assert open("sf.cursor").read() == "3"
            finally:
                srv.should_exit = True
                await serving

        asyncio.run(asyncio.wait_for(main(), timeout=15))
        """
    )
    (tmp_path / "exercise.py").write_text(exercise_src)
    subprocess.run([sys.executable, "exercise.py"], cwd=tmp_path, env=env, check=True)
