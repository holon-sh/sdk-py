"""Reading again whenever another app says that something in it changed."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, suppress
from typing import Generic, Self, TypeVar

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


async def poll_changes(
    read: Callable[[], Awaitable[Output]],
    open_notices: Callable[[], Notices],
    wait: Callable[[Output], float] | None = None,
) -> AsyncGenerator[Output, None]:
    """Yield each answer of ``read``, asking again on change notices or after ``wait`` seconds."""
    woken = asyncio.Event()
    listening = asyncio.create_task(_listen(open_notices, woken))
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
            yield result
            if (delay := _LONGEST if wait is None else wait(result)) > 0:
                await _wait(woken, delay)
    finally:
        listening.cancel()
        await asyncio.wait([listening])


class WatchStream(Generic[Output]):
    """The answers of another app's read, to loop over with ``async for``.

    The first comes at once, and then each one that differs from the last. It asks again when the app
    says that something changed, and at least once a minute. While the app is away the loop waits, and it
    raises when the function refuses. Wrap it in ``async with`` to close it as soon as the loop is left.
    """

    def __init__(
        self,
        read: Callable[[], Awaitable[CallToolResult]],
        open_notices: Callable[[], Notices],
        decode: Callable[[CallToolResult], Output],
    ) -> None:
        self._gen = poll_changes(read, open_notices)
        self._decode = decode
        self._last: object = None

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> Output:
        try:
            async for result in self._gen:
                answer = (result.content, result.structured_content)
                if answer != self._last:
                    self._last = answer
                    return self._decode(result)
        except BaseException:
            await self.aclose()
            raise
        raise StopAsyncIteration

    async def aclose(self) -> None:
        """Stop watching."""
        self._last = None
        await self._gen.aclose()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()
