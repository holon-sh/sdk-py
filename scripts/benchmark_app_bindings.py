"""Compare sparse Apps bindings with the same workload at a Git revision.

Run from the checkout with `uv run python scripts/benchmark_app_bindings.py BASE`.
BASE must differ only in holon/client.py or work with the checkout's other modules.
"""

import argparse
import asyncio
import gc
import logging
import runpy
import subprocess
import tracemalloc
from functools import partial
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter, process_time
from timeit import timeit

import httpx2
from mcp.server import MCPServer
from mcp.types import CallToolResult

from holon.client import Apps

REPEATS = 7
CONSTRUCTIONS = 100
CALLS = 5
EXPECTED = {"status": "ok"}
CONTRACT = {
    "tools": [
        {
            "name": "read",
            "inputSchema": {"type": "object"},
            "outputSchema": {
                "type": "object",
                "properties": {"status": {"type": "string"}},
                "required": ["status"],
            },
        }
    ]
}


def baseline_apps(revision):
    source = subprocess.check_output(
        ["git", "show", f"{revision}:holon/client.py"],
        cwd=Path(__file__).resolve().parents[1],
    )
    with TemporaryDirectory() as temp:
        path = Path(temp) / "client.py"
        path.write_bytes(source)
        return runpy.run_path(str(path))["Apps"]


def peak_bytes(construct):
    gc.collect()
    tracemalloc.start()
    try:
        apps = construct()
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    for name in ("contract-only", "overlap"):
        assert apps[name].tools.read.prepare() == {
            "app": name,
            "name": "read",
            "arguments": {},
        }
    assert not hasattr(apps["declared-only"].tools, "read")
    assert not hasattr(apps, "dependency-0")
    return peak


async def call(construct):
    result = await construct()["contract-only"].tools.read()
    assert result == EXPECTED, result


def summarize(samples):
    return f"{median(samples):.2f} [{min(samples):.2f}, {max(samples):.2f}]"


async def benchmark(baseline, sizes):
    server = MCPServer("benchmark")
    received = 0

    @server.tool()
    async def read() -> CallToolResult:
        nonlocal received
        received += 1
        return CallToolResult(content=[], structured_content=EXPECTED)

    app = server.streamable_http_app(stateless_http=True, json_response=True)
    binding = {
        "endpoint": "http://127.0.0.1:8000/mcp",
        "http_client": lambda: httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=app)
        ),
    }
    bindings = dict.fromkeys(("contract-only", "overlap", "declared-only"), binding)
    print(f"{REPEATS} interleaved samples per side, three explicit bindings")
    print(
        "Contracts  Version   Peak bytes  Construct CPU µs (median [min, max])"
        "  Construct + MCP ms (median [min, max])"
    )
    async with app.router.lifespan_context(app):
        for size in sizes:
            requires = {f"dependency-{i}": {} for i in range(size - 2)}
            requires.update({"overlap": {}, "declared-only": {}})
            contracts = dict.fromkeys(requires, CONTRACT)
            del contracts["declared-only"]
            contracts["contract-only"] = CONTRACT
            identity = {"name": "benchmark", "version": "1", "requires": requires}
            constructors = {
                "baseline": partial(baseline, identity, contracts, bindings),
                "changed": partial(Apps, identity, contracts, bindings),
            }
            for construct in constructors.values():
                await call(construct)
            peaks = {
                name: peak_bytes(construct) for name, construct in constructors.items()
            }
            construction = {name: [] for name in constructors}
            round_trips = {name: [] for name in constructors}
            order = tuple(constructors)
            for _ in range(REPEATS):
                for name in order:
                    construct = constructors[name]
                    gc.collect()
                    elapsed = timeit(
                        construct, number=CONSTRUCTIONS, timer=process_time
                    )
                    construction[name].append(elapsed * 1e6 / CONSTRUCTIONS)

                    gc.collect()
                    start = perf_counter()
                    for _ in range(CALLS):
                        await call(construct)
                    round_trips[name].append((perf_counter() - start) * 1e3 / CALLS)
                order = order[::-1]

            for name in constructors:
                print(
                    f"{size:>9}  {name:8}  {peaks[name]:>10,}  "
                    f"{summarize(construction[name]):37}  "
                    f"{summarize(round_trips[name])}"
                )

    assert received == len(sizes) * 2 * (1 + REPEATS * CALLS), received
    print(f"Verified {received} MCP results.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", help="Git revision to load holon/client.py from")
    parser.add_argument(
        "--sizes", nargs="+", type=int, default=[100, 1_000, 10_000, 50_000]
    )
    args = parser.parse_args()
    if min(args.sizes) < 3:
        parser.error("each size must be at least 3")
    logging.disable(logging.INFO)
    asyncio.run(benchmark(baseline_apps(args.baseline), args.sizes))
