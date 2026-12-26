"""Reading again whenever another app says that something in it changed."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, suppress
from typing import TypeVar

from mcp.types import CallToolResult

from holon._errors import Waits, passing

CHANGES = "holon://changes"
"""The resource whose update says that something in the app changed."""

_CONNECTING = 1.0
_LONGEST = 60.0

Output = TypeVar("Output")
Notices = AbstractAsyncContextManager[AsyncIterator[object]]


async def _listen(open_notices: Callable[[], Notices], woken: asyncio.Event) -> None:
    waits = Waits()
    while True:
        opened: float | None = None
        try:
            async with open_notices() as notices:
                opened = asyncio.get_running_loop().time()
                woken.set()
                async for _ in notices:
                    woken.set()
        except Exception as error:  # noqa: BLE001
            if opened is None and not passing(error):
                # The read says what is wrong, or works without notices.
                woken.set()
                return
        await waits.next(since=opened)


async def _wait(woken: asyncio.Event, longest: float) -> None:
    with suppress(TimeoutError):
        async with asyncio.timeout(longest):
            await woken.wait()


async def watching(
    read: Callable[[], Awaitable[CallToolResult]],
    open_notices: Callable[[], Notices],
    decode: Callable[[CallToolResult], Awaitable[Output]],
) -> AsyncGenerator[Output, None]:
    """Yield what ``read`` returns, each time it differs from the last."""
    woken = asyncio.Event()
    listening = asyncio.create_task(_listen(open_notices, woken))
    last: object = None
    waits = Waits()
    try:
        # A change after the notices are open is not missed, so they come before the first read.
        await _wait(woken, _CONNECTING)
        while True:
            woken.clear()
            try:
                result = await read()
            except Exception as error:
                if not passing(error):
                    raise
                await waits.next()
                continue
            waits.count = 0
            answer = (result.content, result.structured_content)
            if answer != last:
                last = answer
                yield await decode(result)
            await _wait(woken, _LONGEST)
    finally:
        listening.cancel()
        await asyncio.wait([listening])
