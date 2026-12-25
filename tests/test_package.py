"""Consumer contracts at the generated namespace boundary."""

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
LISTS = {
    "billing": [tool("charge", closed("amount", amount={"type": "number"}))],
    "orders": [
        tool("read", READ, TOTAL),
        tool("get-order", READ, TOTAL),
        tool("find", FIND),
        tool("ping", closed()),
    ],
    "planner": [tool("plan.week", closed("week", week=INTEGER))],
}
APPS = """
from collections.abc import Mapping as _Mapping
from holon.client import App as _App, Apps as _Base, Binding as _Binding, Link as _Link, Own as _Own
from . import billing as _billing, orders as _orders, planner as _planner

class Apps:
    class billing(_App, _billing.Billing): ...
    class orders(_App, _orders.Orders): ...
    class planner(_Own, _planner.Planner): ...

class _Apps(_Base):
    def __init__(self, link: _Link) -> None:
        super().__init__(link)
        self.billing = Apps.billing(link, "billing", _billing.Billing, {"charge": {}})
        self.orders = Apps.orders(link, "orders", _orders.Orders, {"read": {"readOnlyHint": True}, "get-order": {}, "find": {}, "ping": {}})
        self.planner = Apps.planner("planner", _planner.Planner)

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
CHECK = """from mcp.types import CallToolResult, ElicitRequestParams, ElicitResult, InputRequiredResult, Tool

from holon.apps import apps, create_apps
from holon.apps.orders import Inputs, Outputs
from holon.binding import Binding, EgressDestination, current_caller
from holon.client import App, CreateTaskResult, DetailedTask, Link, ToolCall, ToolResult, prepare
from holon.context import Caller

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
    result = await apps.orders.tools.call(prepare(apps.orders.read, **arguments))
    if result.result_type == "complete" and not result.is_error:
        total: float = result.structured_content["total"]
    untyped: ToolResult[object] = await apps.orders.tools.call(prepare(apps.orders.ping))
    started = await apps.orders.tasks.start("read", {"id": "order-1"})
    if isinstance(started, CreateTaskResult):
        task: DetailedTask = await apps.orders.tasks.get(started.task_id)
        await apps.orders.tasks.update(started.task_id, {})
        await apps.orders.tasks.cancel(started.task_id)
    begun = await apps.orders.tasks.start(prepare(apps.orders.get_order, id="order-1"))
    if not isinstance(begun, CreateTaskResult):
        answered: ToolResult[Outputs.get_order] = begun
    await create_apps({"orders": {"endpoint": "http://127.0.0.1:1"}}).orders.ping()
    return output["total"]

prepared: ToolCall = prepare(apps.planner.plan_week, week=1)
carried: list[ToolCall] = [prepared, prepare(apps.orders.find, email="user@example.com")]
dynamic = App(Link({"name": "example.com/scheduler", "version": "1"}), "planner")

async def dispatch() -> ToolResult[object]:
    return await dynamic.tools.call(prepared)

bound: Binding = Binding(
    env={"DB": Caller("tasks", "production").identifier},
    egress=[EgressDestination(host="db.internal", ports=[5432])],
)
_ = current_caller
"""
REFUSED = {
    "await apps.orders.read(id=1)": "arg-type",
    "await apps.orders.read()": "call-arg",
    "await apps.orders.find(id=1)": "call-overload",
    "await apps.orders.missing()": "attr-defined",
    "await apps.orders.tasks('read')": "operator",
    "await apps.orders.tools.call(prepared, {'week': 2})": "call-overload",
    "await apps.planner.tools.call('plan.week')": "attr-defined",
    "await dynamic.plan_week(week=1)": "attr-defined",
    "prepare(apps.orders.read, id=1)": "arg-type",
    "prepare(apps.orders.read, id='1', week=1)": "call-arg",
    "prepare(apps.orders.read)": "call-arg",
    "prepare(price_of, item='tea')": "arg-type",
    "apps.using(timeout='soon')": "arg-type",
    "apps.as_app().act_as('bob')": "attr-defined",
    "create_apps({}).as_app()": "attr-defined",
    "create_apps({'orders': {'endpoint': 1}})": "typeddict-item",
    "class Client(App, Clashing): pass": "misc",
}
MISUSE = """from check import dynamic, prepared
from holon.apps import apps, create_apps
from holon.client import App, prepare
class Clashing:
    async def tasks(self) -> None: pass
def price_of(item: str) -> int: return 450
async def refused() -> None:
"""


def test_generated_namespace_combines_app_types_with_installed_runtime(tmp_path):
    apps = tmp_path / "holon/apps"
    for name, tools in LISTS.items():
        (apps / name).mkdir(parents=True)
        for file, text in generate(name, tools).items():
            (apps / name / file).write_text(text)
    (apps / "__init__.py").write_text(APPS)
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


def test_the_documented_app_is_typed_and_runs(tmp_path):
    documented = textwrap.dedent((holon.app.__doc__ or "").partition("::\n")[2])
    (tmp_path / "orders.py").write_text(documented)
    misuse = """from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from orders import app, confirm_remove, price_of

from holon.app import App, Context
from holon.testing import connect


@app.fn.write(confirm=confirm_remove)  # type: ignore[arg-type]
def other_argument(ctx: Context, thing: str) -> str:
    return thing


@asynccontextmanager
async def lifespan(app: App) -> AsyncIterator[str]:
    yield app.server.name


App("com.example/stock", version="1", description="Stock", lifespan=lifespan)
App()


async def misuse() -> None:
    async with connect(app) as client:
        await client.call(price_of, item=1)  # type: ignore[call-overload]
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
