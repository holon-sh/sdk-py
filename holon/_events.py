"""MCP's events, https://modelcontextprotocol.io/seps/3415, as another app's client uses them."""

from __future__ import annotations

import asyncio
import logging
import weakref
from collections.abc import AsyncGenerator, AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, suppress
from dataclasses import dataclass
from typing import Any, Generic, Literal, Self, TypeVar

import anyio
from anyio.streams.memory import MemoryObjectReceiveStream
from mcp.shared.exceptions import MCPError, RequestTimeoutError
from mcp.types import (
    REQUEST_TIMEOUT,
    ErrorData,
    JSONRPCError,
    JSONRPCNotification,
    PaginatedRequestParams,
    PaginatedResult,
    Request,
)
from pydantic import BaseModel, ConfigDict
from pydantic.alias_generators import to_camel

from holon._errors import Waits, passing

EVENTS = "io.modelcontextprotocol/events"
STREAM = "events/stream"

_logger = logging.getLogger(__name__)
_HEARTBEAT = 30.0
_STEADY = 10.0
"""Seconds a stream stays open before its end counts as the first in a row."""
_AHEAD = 64
"""Events read from the server before the subscriber asks for them."""

Row = TypeVar("Row")
Row_co = TypeVar("Row_co", covariant=True)


class _Wire(BaseModel):
    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)


class ListedEvent(_Wire):
    """An event that a server offers."""

    name: str
    description: str | None = None
    delivery: list[str] = []
    input_schema: dict[str, Any] = {}
    payload_schema: dict[str, Any] | None = None


class EventsListRequest(Request[PaginatedRequestParams, Literal["events/list"]]):
    method: Literal["events/list"] = "events/list"


class EventsPage(PaginatedResult):
    events: list[ListedEvent]


class _Active(_Wire):
    cursor: str | None = None
    truncated: bool = False
    heartbeat_ms: int | None = None


class _Occurrence(_Wire):
    event_id: str
    name: str
    timestamp: str
    data: Any = None
    cursor: str | None = None


class _Problem(_Wire):
    error: ErrorData


@dataclass(frozen=True)
class Event(Generic[Row_co]):
    """Something that happened in another app.

    Attributes:
        id: The same each time this event is delivered, so it tells a repeat apart.
        name: The event's name.
        timestamp: When the server saw it, as an ISO 8601 text.
        data: What happened. For a function declared with ``now``, the row it returned.
    """

    id: str
    name: str
    timestamp: str
    data: Row_co


Frames = AsyncIterator[JSONRPCNotification]
Opening = Callable[[str | None], AbstractAsyncContextManager[Frames]]
_Next = tuple[str | None, Event[Any] | None]


class Subscription(Generic[Row]):
    """The events of another app from one place on, from :func:`holon.client.subscribe`.

    Iterate over it. It reconnects by itself, and its iteration ends only by raising why the server
    refused to go on. ``aclose``, or leaving it as a context manager, ends it.

    Attributes:
        cursor: The place after the last event handed over. Store it, and pass it to continue from there.
    """

    def __init__(
        self,
        ahead: MemoryObjectReceiveStream[_Next],
        reading: asyncio.Task[Exception | None],
        check: Callable[[Any], None] | None,
    ) -> None:
        self.cursor: str | None = None
        self._ahead, self._reading, self._check = ahead, reading, check
        self._raised = False
        loop = asyncio.get_running_loop()
        self._forgotten = weakref.finalize(self, _let_go, loop, reading, ahead)
        self._forgotten.atexit = False

    def __aiter__(self) -> Self:
        return self

    async def _ended(self) -> Exception | None:
        if self._raised or self._reading.cancelled():
            return None
        try:
            error = await asyncio.shield(self._reading)
        except asyncio.CancelledError:
            if self._reading.cancelled():
                return None
            raise
        self._raised = True
        self._forgotten.detach()
        self._ahead.close()
        return error

    async def __anext__(self) -> Event[Row]:
        while True:
            try:
                cursor, event = await self._ahead.receive()
            except (anyio.EndOfStream, anyio.ClosedResourceError):
                raise await self._ended() or StopAsyncIteration from None
            if event is not None and self._check is not None:
                self._check(event.data)
            self.cursor = cursor
            if event is not None:
                return event

    async def aclose(self) -> None:
        """End the subscription."""
        self._raised = True
        self._forgotten.detach()
        self._ahead.close()
        self._reading.cancel()
        await asyncio.wait([self._reading])

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()


def _let_go(
    loop: asyncio.AbstractEventLoop,
    reading: asyncio.Task[Exception | None],
    ahead: MemoryObjectReceiveStream[_Next],
) -> None:
    def end() -> None:
        ahead.close()
        reading.cancel()

    with suppress(RuntimeError):  # The loop is closed, and everything in it with it.
        loop.call_soon_threadsafe(end)


async def subscribed(
    name: str,
    opening: Opening,
    cursor: str | None,
    check: Callable[[Any], None] | None,
    timeout: float | None,
) -> Subscription[Any]:
    """Return a subscription once the server confirms it, within ``timeout`` seconds.

    It waits for a server that is away. Without a ``cursor``, it starts from now.
    """
    send, receive = anyio.create_memory_object_stream[_Next](_AHEAD)

    active = False

    async def hand_over(at: str | None, event: Event[Any] | None) -> None:
        nonlocal cursor
        cursor = at or cursor
        await send.send((cursor, event))

    async def relay(frames: Frames) -> MCPError | None:
        nonlocal active
        longest = 3 * _HEARTBEAT
        while True:
            async with asyncio.timeout(longest):
                frame = await anext(frames, None)
            if frame is None:
                return None
            params = frame.params or {}
            match frame.method.removeprefix("notifications/events/"):
                case "active":
                    seen_active = _Active.model_validate(params)
                    longest = 3 * ((seen_active.heartbeat_ms or 0) / 1000 or _HEARTBEAT)
                    active = True
                    if seen_active.truncated:
                        _logger.warning(
                            "%s: events after the cursor are gone, so some were missed.",
                            name,
                        )
                    await hand_over(seen_active.cursor, None)
                case "event":
                    seen = _Occurrence.model_validate(params)
                    event = Event(seen.event_id, seen.name, seen.timestamp, seen.data)
                    await hand_over(seen.cursor, event)
                case "heartbeat":
                    await hand_over(_Active.model_validate(params).cursor, None)
                case "error":
                    problem = _Problem.model_validate(params).error
                    _logger.warning(
                        "%s: the server could not read events: %s",
                        name,
                        problem.message,
                    )
                case "terminated":
                    return MCPError.from_error_data(
                        _Problem.model_validate(params).error
                    )

    async def run() -> Exception | None:
        nonlocal active
        waits, now = Waits(), asyncio.get_running_loop().time
        async with send:
            while True:
                started, active = now(), False
                try:
                    async with opening(cursor) as frames:
                        if (ended := await relay(frames)) is not None:
                            return ended
                except Exception as error:  # noqa: BLE001
                    if not passing(error):
                        return error
                if active and now() - started > _STEADY:
                    waits = Waits()
                await waits.next()

    placed = Subscription[Any](receive, asyncio.create_task(run()), check)
    try:
        async with asyncio.timeout(timeout):
            placed.cursor, _ = await receive.receive()
    except BaseException as error:
        try:
            finished = (
                await placed._ended() if isinstance(error, anyio.EndOfStream) else None
            )
        finally:
            await placed.aclose()
        if isinstance(error, (anyio.EndOfStream, TimeoutError)):
            raise finished or RequestTimeoutError(
                REQUEST_TIMEOUT, f"The subscription to {name} timed out."
            ) from None
        raise
    return placed


async def frames_of(read: Any) -> AsyncGenerator[JSONRPCNotification, None]:
    """The notifications that answer a stream's request, until its result. An error is raised."""
    async for received in read:
        if isinstance(received, Exception):
            raise received
        message = received.message
        if isinstance(message, JSONRPCError):
            raise MCPError.from_jsonrpc_error(message)
        if not isinstance(message, JSONRPCNotification):
            return
        yield message
