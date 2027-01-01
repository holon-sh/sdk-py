"""Consumer contracts at the generated ``holon.apps`` and ``holon.app`` boundaries."""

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


STORE = closed("store", store=STRING)
LISTS = {
    "billing": [tool("charge", closed("amount", amount={"type": "number"}))],
    "planner": [tool("plan.week", closed("week", week=INTEGER))],
    "shop": [
        tool("open", STORE, closed("result", result={"type": "array", "items": STORE})),
        tool("export", STORE, closed("url", url=STRING)),
        tool("ping", closed()),
    ],
}

SHOP_PYI = """
from typing import TypedDict, Unpack
from mcp.types import CallToolResult
from holon.app import Subscription, Task, ToolCall, WatchStream

class StoreInput(TypedDict):
    store: str

class OrderRow(TypedDict):
    id: int

class ExportOutput(TypedDict):
    url: str

class _OpenTool:
    async def __call__(self, /, **arguments: Unpack[StoreInput]) -> list[OrderRow]: ...
    def prepare(self, /, **arguments: Unpack[StoreInput]) -> ToolCall[list[OrderRow]]: ...
    def watch(self, /, **arguments: Unpack[StoreInput]) -> WatchStream[list[OrderRow]]: ...

class _ExportTool:
    async def __call__(self, /, **arguments: Unpack[StoreInput]) -> ExportOutput: ...
    def prepare(self, /, **arguments: Unpack[StoreInput]) -> ToolCall[ExportOutput]: ...
    async def start(self, /, **arguments: Unpack[StoreInput]) -> Task[ExportOutput]: ...
    def task(self, id: str, /) -> Task[ExportOutput]: ...

class _PingTool:
    async def __call__(self, /) -> CallToolResult: ...
    def prepare(self, /) -> ToolCall[CallToolResult]: ...

class _PlacedEvent:
    async def now(self, /, **arguments: Unpack[StoreInput]) -> str: ...
    def subscribe(self, since: str, /, **arguments: Unpack[StoreInput]) -> Subscription[OrderRow]: ...

class Shop:
    open: _OpenTool
    export: _ExportTool
    ping: _PingTool
    placed: _PlacedEvent
"""

PLANNER_PYI = """
from mcp.types import CallToolResult
from holon.app import ToolCall

class _PlanWeekTool:
    def prepare(self, /, *, week: int) -> ToolCall[CallToolResult]: ...

class Planner:
    plan_week: _PlanWeekTool
"""

APPS = """
from collections.abc import Mapping as _Mapping
from typing import overload as _Overload
from holon._client import App as _App, Apps as _Base, Binding as _Binding, Link as _Link, Own as _Own
from . import billing as _billing, planner as _planner, shop as _shop

class Apps:
    class billing(_App, _billing.Billing): ...
    class planner(_Own, _planner.Planner): ...
    class shop(_App, _shop.Shop): ...

class _Apps(_Base):
    def __init__(self, link: _Link) -> None:
        super().__init__(link)
        self.billing = Apps.billing(link, "billing", _billing.Billing, {"charge": {}})
        self.planner = Apps.planner("planner", _planner.Planner)
        self.shop = Apps.shop(
            link,
            "shop",
            _shop.Shop,
            {
                "open": {"readOnlyHint": True},
                "export": {"destructiveHint": False},
                "ping": {},
            },
            events={"placed": {"name": "placed", "payloadSchema": {"type": "object"}}},
        )

class _HolonApps(_Apps):
    @_Overload
    def with_subject(self) -> _Apps: ...
    @_Overload
    def with_subject(self, subject: str, /, *, actor: str | None = None) -> _Apps: ...
    def with_subject(self, *subject: str, actor: str | None = None) -> _Apps:
        return _Apps(self._link.with_subject(*subject, actor=actor))

_LINK = _Link({"name": "example.com/planner", "version": "1.2.0"})
apps = _HolonApps(_LINK)

def create_apps(bindings: _Mapping[str, _Binding]) -> _HolonApps:
    return _HolonApps(_Link(_LINK.identity, bindings))
"""

CHECK = """from typing import Any

from mcp.types import CallToolResult, ElicitRequestParams, ElicitResult, InputRequiredResult, Tool

from holon.app import (
    Cancelled,
    Event,
    Failed,
    Subscription,
    Task,
    TaskCompleted,
    ToolCall,
    WatchStream,
    Working,
)
from holon._client import ToolResult
from holon._tasks import CreateTaskResult, DetailedTask
from holon.apps import apps, create_apps, shop

async def ask(asked: ElicitRequestParams) -> ElicitResult:
    return ElicitResult(action="decline")

async def run() -> None:
    opened: list[int] = [order["id"] for order in await apps.shop.open(store="sf")]
    await apps.with_subject("bob", actor="demo").shop.open(store="sf")
    await apps.with_subject().using(timeout=5).shop.ping()
    await apps.using(meta={"example.com/person": "theo"}, elicit=ask).billing.charge(amount=1.5)
    await create_apps({"shop": {"endpoint": "http://127.0.0.1:1"}}).shop.ping()
    await create_apps({"shop": {"endpoint": "http://127.0.0.1:1"}}).with_subject().shop.ping()
    await create_apps({"shop": {"endpoint": "http://127.0.0.1:1"}}).with_subject("bob", actor="demo").shop.open(store="sf")
    whole: CallToolResult | InputRequiredResult = await apps.shop.tools.call("export", {"store": "sf"})
    catalog: list[Tool] = await apps.shop.tools.list()
    wrapped = await apps.shop.tools.call(open_call)
    if wrapped.result_type == "complete" and not wrapped.is_error:
        wire: dict[str, Any] | None = wrapped.structured_content
    exported = await apps.shop.tools.call(apps.shop.export.prepare(store="sf"))
    if exported.result_type == "complete" and not exported.is_error:
        url: str = exported.structured_content["url"]
    untyped: ToolResult[object] = await apps.shop.tools.call(apps.shop.ping.prepare())
    started = await apps.shop.tasks.start("export", {"store": "sf"})
    if isinstance(started, CreateTaskResult):
        task: DetailedTask = await apps.shop.tasks.get(started.task_id)
        await apps.shop.tasks.update(started.task_id, {})
        await apps.shop.tasks.cancel(started.task_id)
    begun = await apps.shop.tasks.start(apps.shop.export.prepare(store="sf"))
    if not isinstance(begun, CreateTaskResult):
        answered: ToolResult[shop.ExportOutput] = begun

async def follow() -> str:
    started: Task[shop.ExportOutput] = await apps.shop.export.start(store="sf")
    match await apps.shop.export.task(started.id).status():
        case TaskCompleted(value=export):
            return export["url"]
        case Working(message=message):
            said: str | None = message
        case Failed(message=error):
            said = error
        case Cancelled():
            pass
    stream: WatchStream[list[shop.OrderRow]] = apps.with_subject().shop.open.watch(store="sf")
    async with stream as watching:
        async for now in watching:
            opened: list[int] = [order["id"] for order in now]
    saved: str = await apps.shop.placed.now(store="sf")
    placed: Subscription[shop.OrderRow] = apps.shop.placed.subscribe(saved, store="sf")
    async with placed as events:
        async for event in events:
            seen: Event[shop.OrderRow] = event
            opened.append(event.data["id"])
            saved = event.cursor
    return (await started.result())["url"]

open_call = apps.shop.open.prepare(store="sf")
prepared: ToolCall[CallToolResult] = apps.planner.plan_week.prepare(week=1)
carried: list[ToolCall[CallToolResult]] = [prepared, apps.shop.ping.prepare()]
dynamic = apps.with_subject()["planner"]

async def dispatch() -> ToolResult[object]:
    return await dynamic.tools.call(prepared)
"""

# What the types of this package refuse. What the generated ones refuse is the CLI's to test.
REFUSED = {
    "await apps.shop.missing()": "attr-defined",
    "await apps.shop.tasks('open')": "operator",
    "await apps.shop.tools.call(prepared, {'week': 2})": "call-overload",
    "await apps.planner.tools.call('plan.week')": "attr-defined",
    "apps.using(timeout='soon')": "arg-type",
    "apps.with_subject().with_subject('bob')": "attr-defined",
    "apps.with_subject(None)": "call-overload",
    "create_apps({'shop': {'endpoint': 'http://127.0.0.1:1'}}).with_subject().with_subject('bob')": "attr-defined",
    "create_apps({'shop': {'endpoint': 1}})": "typeddict-item",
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
    (apps_dir / "planner" / "__init__.pyi").write_text(PLANNER_PYI)
    (apps_dir / "__init__.py").write_text(APPS)
    (tmp_path / "check.py").write_text(CHECK)
    (tmp_path / "misuse.py").write_text(
        MISUSE + "".join(f"    {line}\n" for line in REFUSED)
    )
    env = {k: v for k, v in os.environ.items() if k not in {"MYPYPATH", "PYTHONPATH"}}
    run = partial(subprocess.run, cwd=tmp_path, env=env, text=True)
    mypy = [sys.executable, "-m", "mypy", "--strict"]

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
from typing import Annotated

from orders import app, price_of
from typing_extensions import TypedDict

from holon.app import (
    Accept, App, Cancelled, Completed, Failed, File, InputRequired, MaxSize, TaskId, TaskState,
    Working, context
)
from holon.testing import connect


class Sale(TypedDict):
    id: int


class Restock(TypedDict):
    id: TaskId
    state: TaskState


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


@app.fn.read
async def look(id: TaskId) -> Restock | None:
    \"\"\"Look at a restock.\"\"\"
    return None


@app.task(get=look)
@app.fn.write(destructive=False)
async def restock(item: str) -> Restock:
    \"\"\"Order more of an item.\"\"\"
    await app.changed()
    return Restock(id=TaskId.new(), state=InputRequired(f"Pay for {item}?"))


@restock.update
def pay(restock: Restock, paid: bool) -> None:
    \"\"\"Pay for a restock.\"\"\"
    restock["state"] = Completed() if paid else Failed("Nobody paid.")


@restock.cancel
async def give_up(restock: Restock) -> None:
    \"\"\"Give a restock up.\"\"\"
    restock["state"] = Working("Too late") if restock["id"] else Cancelled()


@restock.update  # type: ignore[type-var]
def returned(restock: Restock, paid: bool) -> Restock:
    return restock


@app.fn.write(destructive=False)
async def attach(receipt: Annotated[File, Accept("image/*", ".pdf"), MaxSize(9)]) -> None:
    \"\"\"Attach a receipt.\"\"\"
    _read: bytes = await receipt.read()


# Passing an untyped lambda to confirm must NOT erase parameter types to Any.
@app.fn(confirm=lambda order_id: f"Cancel {order_id}?")
async def cancel_order(order_id: int) -> None:
    \"\"\"Cancel an order.\"\"\"
    _owner: str = context().owner


app.task()  # type: ignore[call-overload]
app.fn.read(now=newest)  # type: ignore[call-overload]


@asynccontextmanager
async def lifespan(app: App) -> AsyncIterator[str]:
    yield app.server.name


App(
    "com.example/stock",
    version="1",
    description="Stock",
    settings=[{"name": "API_KEY", "isSecret": True}],
    requires={"shop": {}, "audit": {"mayAct": True}},
    lifespan=lifespan,
)
App(
    "com.example/stock",
    version="1",
    description="Stock",
    settings=[{"name": "API_KEY", "secret": True}],  # type: ignore[typeddict-item]
)
App("com.example/stock")  # type: ignore[call-arg]


async def check_types() -> None:
    await cancel_order("not-an-int")  # type: ignore[arg-type]
    async with connect(app) as client:
        await client.call(price_of, item=1)  # type: ignore[call-overload]
        await client.call(restock, item=1)  # type: ignore[call-overload]
        raw_id: str = await client.start(restock, item="tea")
        print((await client.tasks.get(raw_id)).status)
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
