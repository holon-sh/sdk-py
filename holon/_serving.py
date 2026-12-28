"""What an app's own server answers, beside calling its functions."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager, suppress
from typing import Any

import anyio
from mcp import Method
from mcp.server.context import CallNext, HandlerResult, ServerRequestContext
from mcp.server.extension import MethodBinding
from mcp.server.subscriptions import (
    SUBSCRIPTION_ID_META_KEY,
    InMemorySubscriptionBus,
    ResourceUpdated,
    ServerEvent,
)
from mcp.types import RequestParams, Result
from mcp_types.version import MODERN_PROTOCOL_VERSIONS

from holon._context import _request
from holon._watch import CHANGES

_APART = 0.25


def named(
    method: str,
    params: type[RequestParams],
    param: str,
    handler: Callable[[ServerRequestContext[Any, Any], Any], Awaitable[Any]],
) -> MethodBinding:
    """Answers ``method``, and refuses a request whose ``Mcp-Name`` header does not hold its ``param``.

    Only the protocol versions that have the header reach it. Holon lets a caller in by the access rule of the
    function that the header names.
    """
    declared = Method(method, params, Result, name_param=param)
    versions = frozenset(MODERN_PROTOCOL_VERSIONS)
    return declared.server_binding(handler, protocol_versions=versions)


async def until_the_caller_expires(
    ctx: ServerRequestContext[Any, Any], call_next: CallNext
) -> HandlerResult:
    """Ends a subscription when the identity of its caller expires."""
    request = _request.get()
    listens = ctx.method == "subscriptions/listen"
    if not listens or request is None or request.expires_at is None:
        return await call_next(ctx)
    with anyio.move_on_after(max(0, request.expires_at - time.time())):
        return await call_next(ctx)
    meta = {SUBSCRIPTION_ID_META_KEY: ctx.request_id}
    return {"resultType": "complete", "_meta": meta}


class Draining:
    """Ends the holds of in-flight tasks cleanly when server shutdown begins."""

    def __init__(self) -> None:
        self._stopping = False
        self._holds: set[asyncio.Timeout] = set()

    def begin(self) -> None:
        self._stopping = True
        for hold in self._holds:
            if not hold.expired():
                hold.reschedule(0)

    @asynccontextmanager
    async def hold(self, longest: float) -> AsyncIterator[None]:
        """Cancel what runs inside after ``longest`` seconds, or once shutdown begins."""
        # Unlike a scope of AnyIO, this also ends what AnyIO shields, such as a wait for a thread.
        with suppress(TimeoutError):
            async with asyncio.timeout(0 if self._stopping else longest) as hold:
                self._holds.add(hold)
                try:
                    yield
                finally:
                    self._holds.remove(hold)


class Changes(InMemorySubscriptionBus):
    """Tells every open stream that something in the app changed, at once and then at most every 250 ms."""

    def __init__(self) -> None:
        super().__init__()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._resting: asyncio.TimerHandle | None = None
        self._again = False
        self._telling: asyncio.Task[None] | None = None

    def subscribe(self, listener: Callable[[ServerEvent], None]) -> Callable[[], None]:
        loop = asyncio.get_running_loop()
        if loop is not self._loop:
            self._loop, self._resting, self._again = loop, None, False
        return super().subscribe(listener)

    def tell(self) -> None:
        """Say that something changed, from any thread."""
        if self._loop is not None:
            # The loop is closed, and every stream with it.
            with suppress(RuntimeError):
                self._loop.call_soon_threadsafe(self._told)

    def _told(self) -> None:
        if self._resting is not None:
            self._again = True
            return
        loop = asyncio.get_running_loop()
        self._telling = loop.create_task(self.publish(ResourceUpdated(uri=CHANGES)))
        self._resting = loop.call_later(_APART, self._rested)

    def _rested(self) -> None:
        self._resting = None
        if self._again:
            self._again = False
            self._told()
