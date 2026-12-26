"""What Holon asks of an app's own server, beside calling its functions."""

from __future__ import annotations

import asyncio
import os
import time
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager, suppress
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any

import anyio
import httpx2
from mcp.server.context import CallNext, HandlerResult, ServerRequestContext
from mcp.server.subscriptions import (
    SUBSCRIPTION_ID_META_KEY,
    InMemorySubscriptionBus,
    ResourceUpdated,
    ServerEvent,
)
from mcp.shared.exceptions import MCPError
from mcp.types import INVALID_PARAMS, METHOD_NOT_FOUND

from holon._errors import FAILED
from holon._started import NOT_A_TASK, TASK
from holon._watch import CHANGES
from holon.context import _Request, _request

RUN = "sh.holon/run"
"""The task that Holon holds this call for, in the request's ``_meta``. Holon cancels the call by it."""

NOW = "sh.holon/now"
"""Asks, in a request's ``_meta``, where an event source stands, and answers it in the result's."""

_APART = 0.25


@dataclass
class Call:
    """The tool call being answered."""

    now: bool = False
    failed: bool = False
    cancelled: bool = False
    _running: asyncio.Task[Any] | None = None

    def cancel(self) -> None:
        """Cancel the function once. A cancel scope would also cancel each await that cleans up after it."""
        if not self.cancelled:
            self.cancelled = True
            if self._running is not None:
                self._running.cancel()

    @contextmanager
    def running(self) -> Iterator[None]:
        """Run the function inside. If :meth:`cancel` ends it, what follows runs."""
        task = asyncio.current_task()
        assert task is not None
        others = task.cancelling()
        self._running = task
        try:
            yield
        except asyncio.CancelledError:
            if not self.cancelled or task.cancelling() - 1 > others:
                raise
        finally:
            self._running = None
            if self.cancelled:
                task.uncancel()


call: ContextVar[Call | None] = ContextVar("holon_call", default=None)


class Calls:
    """Answers the server's requests as Holon expects it to."""

    def __init__(self) -> None:
        self._held: dict[str, Call] = {}

    async def __call__(
        self, ctx: ServerRequestContext[Any, Any], call_next: CallNext
    ) -> HandlerResult:
        if ctx.method == "tools/call":
            return await self._answer(ctx, call_next)
        if ctx.method == "tasks/cancel":
            return await self._cancel(ctx, call_next)
        if ctx.method == "subscriptions/listen":
            return await _until_the_caller_expires(ctx, call_next)
        return await call_next(ctx)

    async def _answer(
        self, ctx: ServerRequestContext[Any, Any], call_next: CallNext
    ) -> HandlerResult:
        meta: Mapping[str, Any] = ctx.meta or {}
        if meta.get(TASK):
            raise MCPError(
                INVALID_PARAMS,
                "Only Holon starts tasks, and this call reached the app itself.",
                {"reason": NOT_A_TASK},
            )
        current, run = Call(now=meta.get(NOW) is True), meta.get(RUN)
        request, keeping = _request.get(), None
        if isinstance(run, str):
            self._held[run] = current
            if request is not None:
                keeping = asyncio.create_task(_keep_identity(request))
        within = call.set(current)
        try:
            result = await call_next(ctx)
        finally:
            call.reset(within)
            if keeping is not None:
                keeping.cancel()
            if isinstance(run, str):
                self._held.pop(run, None)
        if current.failed and isinstance(result, dict):
            return {**result, "_meta": {**(result.get("_meta") or {}), FAILED: True}}
        return result

    async def _cancel(
        self, ctx: ServerRequestContext[Any, Any], call_next: CallNext
    ) -> HandlerResult:
        held = self._held.get(str((ctx.params or {}).get("taskId")))
        if held is not None:
            held.cancel()
            return {"resultType": "complete"}
        try:
            return await call_next(ctx)  # The app may keep tasks of its own.
        except MCPError as error:
            if error.error.code != METHOD_NOT_FOUND:
                raise
            raise MCPError(INVALID_PARAMS, "Task not found") from None


async def _keep_identity(request: _Request) -> None:
    """Keep the identity of whoever a task runs for until the task ends.

    Holon signs one for a few minutes, and exchanges it for the next as long as the task runs
    (`RFC 8693 <https://www.rfc-editor.org/rfc/rfc8693.html#section-2.1>`_).
    """
    holon = os.environ.get("HOLON_APPS_URL", "").rstrip("/")
    while (
        holon and request.expires_at and (left := request.expires_at - time.time()) > 0
    ):
        # Halfway, which leaves time to ask again.
        await asyncio.sleep(max(1, left / 2))
        with suppress(httpx2.HTTPError):
            async with httpx2.AsyncClient(trust_env=False, timeout=10) as client:
                answer = await client.post(
                    f"{holon}/auth/token",
                    data={
                        "grant_type": "urn:ietf:params:oauth:grant-type:token-exchange",
                        "subject_token": request.token,
                        "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
                    },
                )
            if answer.is_success:
                issued = answer.json()
                request.token = issued["access_token"]
                request.expires_at = time.time() + issued["expires_in"]


async def _until_the_caller_expires(
    ctx: ServerRequestContext[Any, Any], call_next: CallNext
) -> HandlerResult:
    request = _request.get()
    if request is None or request.expires_at is None:
        return await call_next(ctx)
    with anyio.move_on_after(max(0, request.expires_at - time.time())):
        return await call_next(ctx)
    meta = {SUBSCRIPTION_ID_META_KEY: ctx.request_id}
    return {"resultType": "complete", "_meta": meta}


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
            with suppress(
                RuntimeError
            ):  # The loop is closed, and every stream with it.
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
