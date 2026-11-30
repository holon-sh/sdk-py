"""Consumer contracts at the generated namespace boundary."""

import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
from wasmtime import Engine, ExitTrap, Linker, Module, Store, WasiConfig

TESTS = Path(__file__).parent
TYP_VERSION = "v0.0.4"
TYP_SHA256 = "e0a87de48d149f87da11b5e4d06b4c6706f1ad7a208be2ca8461c5732eb46193"


def generate(apps: Path) -> None:
    typ = TESTS / "typ/typ.wasm"
    module = typ.read_bytes() if typ.is_file() else b""
    if hashlib.sha256(module).hexdigest() != TYP_SHA256:
        pytest.fail(
            f"{typ} is not typ {TYP_VERSION}. Replace it with "
            f"https://github.com/holon-sh/typ/releases/download/{TYP_VERSION}/typ.wasm"
        )
    engine = Engine()
    answer = bytearray()
    wasi = WasiConfig()
    wasi.stdin_file = TESTS / "caller.json"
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
    apps.orders.missing

def hand_over(call: ToolCall) -> None:
    carried: list[dict[str, object]] = [call]
""")
    # Runtime and typing must agree across the two namespace portions. No
    # MYPYPATH/PYTHONPATH override is allowed to hide packaging problems.
    env = os.environ.copy()
    env.pop("MYPYPATH", None)
    env.pop("PYTHONPATH", None)
    result = subprocess.run(
        [sys.executable, "-m", "mypy", "--strict", "--no-error-summary", "check.py"],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 1
    assert len(result.stdout.splitlines()) == 1, result.stdout
    subprocess.run([sys.executable, "check.py"], cwd=tmp_path, env=env, check=True)
