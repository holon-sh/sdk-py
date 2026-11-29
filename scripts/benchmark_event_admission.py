"""Run with uv run python scripts/benchmark_event_admission.py.

Each row shows delivery mode, distinct callers, elapsed milliseconds, and CPU milliseconds.
With --count-work, report Counter.total calls and entries visited instead.
The workload uses the registered handlers with an in-memory notification sink.
"""

import argparse
import asyncio
from collections import Counter
from collections.abc import Callable
from time import perf_counter, process_time
from typing import Any, cast
from unittest.mock import patch

from mcp.server.auth.middleware.auth_context import auth_context_var
from mcp.server.auth.middleware.bearer_auth import AuthenticatedUser
from mcp.server.auth.provider import AccessToken
from mcp.server.context import ServerRequestContext
from mcp.server.session import ServerSession
from mcp.shared.subscriptions import SUBSCRIPTION_ID_META_KEY
from mcp.types import LATEST_PROTOCOL_VERSION, Notification

from holon.ext.events import Events


class NotificationSink:
    def __init__(self, callers: int, cursor: str) -> None:
        self.callers = callers
        self.cursor = cursor
        self.active: set[int] = set()
        self.ready = asyncio.Event()

    async def send_notification(
        self,
        notification: Notification[dict[str, Any], str],
        *,
        related_request_id: int,
    ) -> None:
        assert notification.method == "notifications/events/active"
        assert notification.params == {
            "cursor": self.cursor,
            "truncated": False,
            "_meta": {SUBSCRIPTION_ID_META_KEY: related_request_id},
        }
        assert related_request_id not in self.active
        self.active.add(related_request_id)
        if len(self.active) == self.callers:
            self.ready.set()


async def exercise(delivery: str, callers: int) -> None:
    events = Events()
    cleaned: set[str] = set()
    done = asyncio.Event()

    def on_subscribe(
        context: Any, arguments: Any, subscription_id: str
    ) -> Callable[[], None]:
        def cleanup() -> None:
            cleaned.add(subscription_id)
            if len(cleaned) == callers:
                done.set()

        return cleanup

    declared = events.event(
        "sample", input_schema={}, payload_schema={}, on_subscribe=on_subscribe
    )
    cursor = declared.cursor()
    sink = NotificationSink(callers, cursor)
    method = "events/poll" if delivery == "poll" else "events/stream"
    binding = next(binding for binding in events.methods() if binding.method == method)
    expected = (
        {
            "events": [],
            "cursor": cursor,
            "truncated": False,
            "hasMore": False,
            "nextPollMs": 1000,
        }
        if delivery == "poll"
        else {"_meta": {}}
    )

    async def subscribe(caller: int) -> None:
        principal = AccessToken(
            token="benchmark",
            client_id="benchmark",
            scopes=[],
            subject=str(caller),
            claims={"iss": "benchmark"},
        )
        auth = auth_context_var.set(AuthenticatedUser(principal))
        try:
            context = ServerRequestContext(
                session=cast(ServerSession, sink),
                lifespan_context={},
                protocol_version=LATEST_PROTOCOL_VERSION,
                method=method,
                request_id=caller,
            )
            result = await binding.handler(context, binding.params_type(name="sample"))
            assert result == expected
        finally:
            auth_context_var.reset(auth)

    async with asyncio.timeout(45):
        if delivery == "poll":
            for caller in range(callers):
                await subscribe(caller)
            declared.terminate()
        else:
            async with asyncio.TaskGroup() as tasks:
                for caller in range(callers):
                    tasks.create_task(subscribe(caller))
                await sink.ready.wait()
                assert sink.active == set(range(callers))
                events.close()
        await done.wait()


def count_work(delivery: str, callers: int) -> tuple[int, int]:
    total = Counter.total
    calls = entries = 0

    def count_total(counts: Counter[str]) -> int:
        nonlocal calls, entries
        calls += 1
        entries += len(counts)
        return total(counts)

    with patch.object(Counter, "total", count_total):
        asyncio.run(exercise(delivery, callers))
    return calls, entries


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("callers", type=int, nargs="*", default=[100, 1_000, 5_000])
    parser.add_argument("--count-work", action="store_true")
    args = parser.parse_args()
    if any(not 1 <= callers <= 10_000 for callers in args.callers):
        parser.error("caller counts must be between 1 and 10,000")

    for callers in args.callers:
        for delivery in ("poll", "push"):
            if args.count_work:
                calls, entries = count_work(delivery, callers)
                print(f"{delivery}\t{callers}\t{calls}\t{entries}", flush=True)
            else:
                started = perf_counter()
                started_cpu = process_time()
                asyncio.run(exercise(delivery, callers))
                elapsed_ms = (perf_counter() - started) * 1000
                cpu_ms = (process_time() - started_cpu) * 1000
                print(
                    f"{delivery}\t{callers}\t{elapsed_ms:.3f}\t{cpu_ms:.3f}", flush=True
                )


if __name__ == "__main__":
    main()
