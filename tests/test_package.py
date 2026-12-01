"""Consumer contracts at the generated namespace boundary."""

import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
from typ import MODULE, SHA256, VERSION
from wasmtime import Engine, ExitTrap, Linker, Module, Store, WasiConfig


def generate(apps: Path) -> None:
    module = MODULE.read_bytes() if MODULE.is_file() else b""
    if hashlib.sha256(module).hexdigest() != SHA256:
        pytest.fail(f"{MODULE} is not typ {VERSION}: run uv run python tests/typ.py")
    engine = Engine()
    answer = bytearray()
    wasi = WasiConfig()
    wasi.stdin_file = Path(__file__).with_name("caller.json")
    wasi.stdout_custom = answer.extend
    store = Store(engine)
    store.set_wasi(wasi)
    linker = Linker(engine)
    linker.define_wasi()
    instance = linker.instantiate(store, Module(engine, module))
    try:
        instance.exports(store)["_start"](store)
    except ExitTrap as stopped:
        pytest.fail(f"typ exited {stopped.code}: {answer.decode()}")
    apps.mkdir(parents=True)
    for name, text in json.loads(answer).items():
        (apps / name).write_text(text)


def test_generated_namespace_combines_app_types_with_installed_runtime(tmp_path):
    generate(tmp_path / "holon/apps")
    (tmp_path / "check.py").write_text("""from holon.apps import apps, Inputs, Outputs
from holon.client import ToolCall
from holon.ext.events import Events, EventType

def emit() -> None:
    changed: EventType[dict[str, str], dict[str, str]] = Events().event(
        "board.changed", input_schema={"type": "object"},
        payload_schema={"type": "object", "additionalProperties": {"type": "string"}},
    )
    changed.emit({"text": "hello"})
    changed.emit("wrong")  # type: ignore[arg-type]

async def run() -> float:
    arguments: Inputs.orders.read = {
        "id": "order-1", "limit": 2, "name": "n", "timeout": "t", "options": "o",
        "self": "s", "arguments": "a", "class": "c", "order-id": "id",
    }
    output: Outputs.orders.read = await apps.orders.tools.read(**arguments)
    await apps.orders.call_tool("read", {"timeout": 5}, **arguments)
    await apps.orders.call_tool("get-order", id="order-1")
    await apps.orders.tools.ping()
    await apps.orders.tools.counts(apples=2, oranges=3)
    await apps.orders.tools.find(id="order-1")
    await apps.orders.call_tool("find", email="user@example.com")
    return output["total"]

async def invalid() -> None:
    await apps.orders.tools.read(id=1)  # type: ignore
    await apps.orders.tools.read()  # type: ignore
    await apps.orders.call_tool("read", id=1)  # type: ignore
    await apps.orders.call_tool("read")  # type: ignore
    await apps.orders.call_tool("missing", id="order-1")  # type: ignore
    await apps.orders.tools.read({"id": "old form"})  # type: ignore
    await apps.orders.tools.ping(unexpected=True)  # type: ignore
    await apps.orders.tools.counts(apples="two")  # type: ignore
    await apps.orders.tools.find()  # type: ignore
    await apps.orders.call_tool("find", id=1)  # type: ignore
    await apps.orders.tools.find(id="x", email="user@example.com")  # type: ignore
    apps.missing  # type: ignore
    apps.orders.missing  # type: ignore[attr-defined]

def hand_over(call: ToolCall) -> None:
    carried: list[dict[str, object]] = [call]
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
