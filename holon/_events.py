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
from anyio.streams.memory import MemoryObjectReceiveStream, MemoryObjectSendStream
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

from holon._errors import passing
from holon._waits import Waits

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


class _Ended(Exception):
    """The server ended the subscription for good."""

    def __init__(self, error: ErrorData) -> None:
        self.error = MCPError.from_error_data(error)


def _late(name: str) -> RequestTimeoutError:
    return RequestTimeoutError(
        REQUEST_TIMEOUT, f"The subscription to {name} timed out."
    )


class _Stream:
    """Keeps a subscription's connection, and opens another from the last cursor when it is lost."""

    def __init__(
        self,
        name: str,
        opening: Opening,
        cursor: str | None,
        ahead: MemoryObjectSendStream[_Next],
    ) -> None:
        self._name, self._opening, self._ahead = name, opening, ahead
        self._cursor, self._active = cursor, False
        self.opened: asyncio.Future[str | None] = (
            asyncio.get_running_loop().create_future()
        )
        self.error: Exception | None = None

    async def run(self) -> None:
        waits, now = Waits(), asyncio.get_running_loop().time
        async with self._ahead:
            while True:
                started, self._active = now(), False
                try:
                    async with self._opening(self._cursor) as frames:
                        await self._relay(frames)
                except _Ended as ended:
                    self._fail(ended.error)
                    return
                except Exception as error:  # noqa: BLE001
                    if not passing(error):
                        self._fail(error)
                        return
                    if not self.opened.done() and not waits.count:
                        _logger.warning(
                            "%s: subscribing failed and is tried again until it works: %r",
                            self._name,
                            error,
                        )
                if self._active and now() - started > _STEADY:
                    waits = Waits()
                await waits.next()

    def _fail(self, error: Exception) -> None:
        if self.opened.done():
            self.error = error
        else:
            self.opened.set_exception(error)

    async def _relay(self, frames: Frames) -> None:
        longest, now = 3 * _HEARTBEAT, asyncio.get_running_loop().time
        until = now() + longest
        while True:
            if self._active:
                until = now() + longest
            try:
                async with asyncio.timeout_at(until):
                    frame = await anext(frames, None)
            except TimeoutError:
                raise _late(self._name) from None
            if frame is None:
                if not self.opened.done():
                    raise RuntimeError(
                        f"The server ended the subscription to {self._name} before it began."
                    )
                return
            params = frame.params or {}
            match frame.method.removeprefix("notifications/events/"):
                case "active":
                    active = _Active.model_validate(params)
                    longest = 3 * ((active.heartbeat_ms or 0) / 1000 or _HEARTBEAT)
                    await self._begin(active)
                case "event":
                    seen = _Occurrence.model_validate(params)
                    event = Event(seen.event_id, seen.name, seen.timestamp, seen.data)
                    await self._hand_over(seen.cursor, event)
                case "heartbeat":
                    await self._hand_over(_Active.model_validate(params).cursor, None)
                case "error":
                    problem = _Problem.model_validate(params).error
                    _logger.warning(
                        "%s: the server could not read events: %s",
                        self._name,
                        problem.message,
                    )
                case "terminated":
                    raise _Ended(_Problem.model_validate(params).error)

    async def _begin(self, active: _Active) -> None:
        self._active = True
        if active.truncated:
            _logger.warning(
                "%s: events after the cursor are gone, so some were missed.", self._name
            )
        if self.opened.done():
            await self._hand_over(active.cursor, None)
            return
        self._cursor = active.cursor or self._cursor
        self.opened.set_result(self._cursor)

    async def _hand_over(self, cursor: str | None, event: Event[Any] | None) -> None:
        self._cursor = cursor or self._cursor
        await self._ahead.send((self._cursor, event))


class Subscription(Generic[Row]):
    """The events of another app from one place on, from :func:`holon.client.subscribe`.

    Iterate over it. It reconnects by itself, and its iteration ends only by raising why the server
    refused to go on. ``aclose``, or leaving it as a context manager, ends it.

    Attributes:
        cursor: The place after the last event handed over. Store it, and pass it to continue from there.
    """

    def __init__(
        self,
        stream: _Stream,
        ahead: MemoryObjectReceiveStream[_Next],
        reading: asyncio.Task[None],
        check: Callable[[Any], None] | None,
    ) -> None:
        self.cursor: str | None = stream.opened.result()
        self._stream, self._ahead = stream, ahead
        self._reading, self._check = reading, check
        loop = asyncio.get_running_loop()
        self._forgotten = weakref.finalize(self, _let_go, loop, reading, ahead)
        self._forgotten.atexit = False

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> Event[Row]:
        while True:
            try:
                cursor, event = await self._ahead.receive()
            except (anyio.EndOfStream, anyio.ClosedResourceError):
                error, self._stream.error = self._stream.error, None
                raise error or StopAsyncIteration from None
            if event is not None and self._check is not None:
                self._check(event.data)
            self.cursor = cursor
            if event is not None:
                return event

    async def aclose(self) -> None:
        """End the subscription."""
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
    reading: asyncio.Task[None],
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
    stream = _Stream(name, opening, cursor, send)
    reading = asyncio.create_task(stream.run())
    try:
        if not (await asyncio.wait([stream.opened], timeout=timeout))[0]:
            raise _late(name)
        stream.opened.result()
    except BaseException:
        receive.close()
        reading.cancel()
        await asyncio.wait([reading])
        raise
    return Subscription(stream, receive, reading, check)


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
