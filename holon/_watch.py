"""Reading again whenever another app says that something in it changed."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, suppress
from typing import TypeVar

from mcp.types import CallToolResult

from holon._errors import passing
from holon._waits import Waits

CHANGES = "holon://changes"
"""The resource whose update says that something in the app changed."""

_logger = logging.getLogger(__name__)
_CONNECTING = 1.0
_LONGEST = 60.0
_STEADY = 10.0
"""Seconds a stream stays open before its end counts as the first in a row."""

Output = TypeVar("Output")
Notices = AbstractAsyncContextManager[AsyncIterator[object]]


async def _listen(open_notices: Callable[[], Notices], woken: asyncio.Event) -> None:
    waits, now = Waits(), asyncio.get_running_loop().time
    while True:
        opened: float | None = None
        try:
            async with open_notices() as notices:
                opened = now()
                woken.set()
                async for _ in notices:
                    woken.set()
        except Exception as error:  # noqa: BLE001
            if opened is None and not passing(error):
                # The read says what is wrong, or works without notices.
                woken.set()
                return
        if opened is not None and now() - opened > _STEADY:
            waits = Waits()
        await waits.next()


async def _wait(woken: asyncio.Event, longest: float) -> None:
    with suppress(TimeoutError):
        async with asyncio.timeout(longest):
            await woken.wait()


async def watching(
    name: str,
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
                if not waits.count:
                    _logger.warning(
                        "%s failed and is tried again until it works: %r", name, error
                    )
                await waits.next()
                continue
            waits = Waits()
            answer = (result.content, result.structured_content)
            if answer != last:
                last = answer
                yield await decode(result)
            await _wait(woken, _LONGEST)
    finally:
        listening.cancel()
        await asyncio.wait([listening])
