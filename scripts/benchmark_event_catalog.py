"""Measure event catalog registration, paging, and opening a subscription.

Run with `uv run python scripts/benchmark_event_catalog.py`. To compare
revisions, run this same script with each revision's SDK on PYTHONPATH and
alternate revisions across repeated runs. Each output line is one catalog size.
"""

import argparse
import asyncio
import gc
import json
import tracemalloc
from time import perf_counter_ns, process_time_ns

import httpx2
from mcp.server import Server
from mcp.server.streamable_http_manager import StreamableHTTPSessionManager
from mcp.types import PaginatedRequestParams

from holon.client import Apps
from holon.ext.events import Events

PAGE_SIZE = 100
INPUT = {
    "type": "object",
    "properties": {"board": {"type": "string"}},
    "required": ["board"],
}
PAYLOAD = {
    "type": "object",
    "properties": {"board": {"type": "string"}, "text": {"type": "string"}},
    "required": ["board", "text"],
}


async def measure(operation, check, *, repeats=1, memory=False):
    wall = cpu = 0
    for _ in range(repeats):
        wall_start, cpu_start = perf_counter_ns(), process_time_ns()
        result = await operation()
        cpu += process_time_ns() - cpu_start
        wall += perf_counter_ns() - wall_start
        check(result)
    stats = {
        "cpu_us": round(cpu / repeats / 1_000, 2),
        "wall_us": round(wall / repeats / 1_000, 2),
    }
    if memory:
        gc.collect()
        tracemalloc.start()
        try:
            traced = await operation()
            retained, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        check(traced)
        stats.update(retained_bytes=retained, peak_bytes=peak)
    return result, stats


def equal_to(expected):
    def check(actual):
        assert actual == expected, "Unexpected benchmark output"

    return check


async def catalog(size, memory):
    expected = [
        {
            "name": f"board.changed.{number}",
            "inputSchema": INPUT,
            "payloadSchema": PAYLOAD,
            "delivery": ["push"] if number else ["poll"],
        }
        for number in range(size)
    ]

    async def register():
        events = Events()
        for number in range(size):
            events.event(
                f"board.changed.{number}",
                input_schema=INPUT,
                payload_schema=PAYLOAD,
                delivery=("push",) if number else ("poll",),
            )
        return events

    def check_registration(events):
        assert len(events._types) == size

    events, initialization = await measure(register, check_registration)

    async def page(cursor=None):
        return await events._list(None, PaginatedRequestParams(cursor=cursor))

    async def late_page():
        return await page(str(late_offset))

    async def all_pages():
        result = []
        cursor = None
        while True:
            listed = await page(cursor)
            result.extend(listed["events"])
            if not (cursor := listed.get("nextCursor")):
                return result

    late_offset = (size - 1) // PAGE_SIZE * PAGE_SIZE
    _, first = await measure(
        page,
        equal_to({"events": expected[:PAGE_SIZE], "nextCursor": str(PAGE_SIZE)}),
        repeats=100,
        memory=memory,
    )
    _, late = await measure(
        late_page,
        equal_to({"events": expected[late_offset:]}),
        repeats=100,
        memory=memory,
    )
    _, full = await measure(all_pages, equal_to(expected), repeats=5)

    # Use the public SDK client over a full MCP round trip without a socket.
    server = Server("boards")
    events.serve(server)
    manager = StreamableHTTPSessionManager(server, stateless=True, json_response=True)
    binding = {
        "endpoint": "http://boards.test/",
        "http_client": lambda: httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=manager.handle_request)
        ),
    }
    client = Apps(
        {"name": "benchmark", "version": "1", "requires": {"boards": {}}},
        {},
        {"boards": binding},
    ).boards.ext.events

    async def subscribe():
        async with client.subscribe("board.changed.0", {"board": "b1"}) as stream:
            return stream.delivery

    async with manager.run():
        _, subscription = await measure(subscribe, equal_to("poll"), memory=memory)

    return {
        "size": size,
        "initialize": initialization,
        "first_page": first,
        "late_page": late,
        "full_catalog": full,
        "open_subscription": subscription,
    }


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sizes", nargs="+", type=int, default=[200, 1_000, 5_000])
    parser.add_argument("--memory", action=argparse.BooleanOptionalAction, default=True)
    args = parser.parse_args()
    if any(size <= PAGE_SIZE for size in args.sizes):
        parser.error(f"each catalog size must exceed {PAGE_SIZE}")
    for size in args.sizes:
        print(json.dumps(await catalog(size, args.memory)), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
