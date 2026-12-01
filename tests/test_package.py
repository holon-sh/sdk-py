"""Consumer contracts at the generated namespace boundary."""

import os
import subprocess
import sys

from generated import generate

from holon.ext.files import file_input_schema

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
COVERS = {"type": "array", "items": file_input_schema()}
SIGNED = file_input_schema(digest=True)
UPLOAD = closed("signed", "covers", title=STRING, signed=SIGNED, covers=COVERS)
TOTAL = closed("total", total={"type": "number"})
SHIPPED = closed("order", order=STRING)
LISTS = {
    "billing": [tool("charge", closed("amount", amount={"type": "number"}))],
    "orders": [
        tool("read", READ, TOTAL),
        tool("get-order", READ, TOTAL),
        tool("find", FIND),
        tool("ping", closed()),
        tool("upload", UPLOAD),
    ],
    "orders_events": [tool("order.shipped", closed("region", region=STRING), SHIPPED)],
    "planner": [tool("plan.week", closed("week", week=INTEGER))],
}
APPS = """
from collections.abc import Mapping as _Mapping

from holon.client import App as _App
from holon.client import Binding as _Binding
from holon.client import NoEvents as _NoEvents
from holon.client import Own as _Own

from . import billing as _billing
from . import orders as _orders
from . import orders_events as _orders_events
from . import planner as _planner


class _Apps:
    def __init__(self, bindings: _Mapping[str, _Binding] | None = None) -> None:
        identity = {"name": "fixtures/planner", "version": "1"}
        self.billing = _App(identity, "billing", _billing.Billing, _NoEvents, bindings)
        self.orders = _App(identity, "orders", _orders.Orders, _orders_events.OrdersEvents, bindings)
        self.planner = _Own("planner", _planner.Planner)


apps = _Apps()


def create_apps(bindings: _Mapping[str, _Binding]) -> _Apps:
    return _Apps(bindings)
"""


def test_generated_namespace_combines_app_types_with_installed_runtime(tmp_path):
    apps = tmp_path / "holon/apps"
    for name, tools in LISTS.items():
        (apps / name).mkdir(parents=True)
        (apps / name / "__init__.py").write_text(generate(name, tools))
    (apps / "__init__.py").write_text(APPS)
    (tmp_path / "check.py").write_text("""from holon.apps import apps, create_apps
from holon.apps.orders import Inputs, Outputs
from holon.client import CreateTaskResult, DetailedTask, ToolCall, ToolResult
from holon.ext.events import Events, EventType
from holon.ext.files import File

billing, orders, planner = apps.billing, apps.orders, apps.planner
shipped = orders.Events.order_shipped

def emit() -> None:
    changed: EventType[dict[str, str], dict[str, str]] = Events().event(
        "board.changed", input_schema={"type": "object"},
        payload_schema={"type": "object", "additionalProperties": {"type": "string"}},
    )
    changed.emit({"text": "hello"})
    changed.emit("wrong")  # type: ignore[arg-type]

async def run() -> float:
    arguments: Inputs.read = {
        "id": "order-1", "limit": 2, "name": "n", "timeout": "t", "options": "o",
        "self": "s", "arguments": "a", "class": "c", "order-id": "id",
    }
    output: Outputs.read = await orders.tools.read(**arguments)
    await orders.using({"timeout": 5}).get_order(id="order-1")
    await billing.tools.charge(amount=1.5)
    result = await orders.call_tool(orders.Tools.read, {"timeout": 5}, **arguments)
    if result.result_type == "complete" and not result.is_error:
        total: float = result.structured_content["total"]
    untyped: ToolResult[object] = await orders.call_tool(orders.Tools.ping)
    await orders.call_tool(orders.Tools.find, email="user@example.com")
    started = await orders.start_task(orders.Tools.read, {"timeout": 5}, id="order-1")
    answered: ToolResult[Outputs.read] = started  # type: ignore[assignment]
    if isinstance(started, CreateTaskResult):
        task: DetailedTask = await orders.get_task(started.task_id)
    await create_apps({"orders": {"endpoint": "http://127.0.0.1:1"}}).orders.tools.ping()
    return output["total"]

async def files() -> None:
    cover = File("cover.png")
    await orders.tools.upload(signed=File(b"x"), covers=[cover, File(b"x")])
    await orders.call_tool(orders.Tools.upload, signed=File(b"x"), covers=[])
    await orders.tools.upload(signed=cover, covers=[])  # type: ignore[arg-type]
    await orders.tools.upload(signed=b"x", covers=[])  # type: ignore[arg-type]
    await orders.tools.upload(signed=File(b"x"), covers=File(b"x"))  # type: ignore[arg-type]
    await orders.tools.upload(title=File(b"x"), signed=File(b"x"), covers=[])  # type: ignore[arg-type]
    await orders.call_tool(orders.Tools.upload, title=File(b"x"), signed=File(b"x"), covers=[])  # type: ignore[call-overload]

async def events() -> None:
    listed: list[dict[str, object]] = await billing.ext.events.list()
    subscribe = orders.ext.events.subscribe(shipped, cursor="c", max_age=60, delivery="poll")
    async with subscribe(region="eu") as occurrences:
        async for occurrence in occurrences:
            order: str = occurrence.data["order"]
            occurrence.data["nope"]  # type: ignore[misc]
    subscribe(region=1)  # type: ignore[arg-type]
    orders.ext.events.subscribe("order.shipped")  # type: ignore[arg-type]
    orders.ext.events.subscribe(orders.Events.missing)  # type: ignore[attr-defined]
    billing.ext.events.subscribe(shipped)  # type: ignore[arg-type]

async def invalid() -> None:
    await orders.tools.read(id=1)  # type: ignore[arg-type]
    await orders.using({"timeout": "soon"}).ping()  # type: ignore[typeddict-item]
    await orders.call_tool(orders.Tools.read, id=1)  # type: ignore[call-overload]
    await orders.call_tool(orders.Tools.read)  # type: ignore[call-overload]
    await orders.call_tool(orders.Tools.find, id=1)  # type: ignore[call-overload]
    await orders.call_tool(orders.Tools.missing)  # type: ignore[attr-defined, call-overload]
    await orders.call_tool("read", id="order-1")  # type: ignore[call-overload]
    await orders.call_tool(orders.tools.read, id="order-1")  # type: ignore[call-overload]
    await orders.call_tool(billing.Tools.charge, amount=1.5)  # type: ignore[call-overload]
    await orders.start_task(orders.Tools.read, id=1)  # type: ignore[call-overload]
    orders.prepare(orders.Tools.read, id=1)  # type: ignore[arg-type]
    orders.prepare(billing.Tools.charge, amount=1.5)  # type: ignore[arg-type]
    planner.prepare(planner.Tools.plan_week, week="one")  # type: ignore[arg-type]
    planner.tools  # type: ignore[attr-defined]
    create_apps({"orders": {"url": "http://127.0.0.1:1"}})  # type: ignore[typeddict-item]

carried: list[dict[str, object]] = [
    orders.prepare(orders.Tools.get_order, id="order-1"),
    planner.prepare(planner.Tools.plan_week, week=1),
]
assert carried == [
    {"app": "orders", "name": "get-order", "arguments": {"id": "order-1"}},
    {"app": "planner", "name": "plan.week", "arguments": {"week": 1}},
]
""")
    # Runtime and typing must agree across the two namespace portions. No
    # MYPYPATH/PYTHONPATH override is allowed to hide packaging problems.
    env = os.environ.copy()
    env.pop("MYPYPATH", None)
    env.pop("PYTHONPATH", None)
    subprocess.run(
        [sys.executable, "-m", "mypy", "--strict", "check.py"],
        cwd=tmp_path,
        env=env,
        check=True,
    )
    subprocess.run([sys.executable, "check.py"], cwd=tmp_path, env=env, check=True)
