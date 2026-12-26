"""MCP's events, https://modelcontextprotocol.io/seps/3415, as another app's client uses them."""

from __future__ import annotations

import asyncio
import logging
import weakref
from collections.abc import AsyncGenerator, AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, suppress
from dataclasses import dataclass
from typing import Any, Generic, Literal, Self, TypeVar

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
_AHEAD = 64

Row = TypeVar("Row")
Row_co = TypeVar("Row_co", covariant=True)


class ListedEvent(BaseModel):
    """An event that a server offers."""

    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)
    name: str
    description: str | None = None
    delivery: list[str] = []
    input_schema: dict[str, Any] = {}
    payload_schema: dict[str, Any] | None = None


class EventsListRequest(Request[PaginatedRequestParams, Literal["events/list"]]):
    method: Literal["events/list"] = "events/list"


class EventsPage(PaginatedResult):
    events: list[ListedEvent]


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
_Item = tuple[str | None, Event[Any] | None] | Exception
_Queue = asyncio.Queue[_Item | None]
_Check = Callable[[Any], None] | None


def _text(params: dict[str, Any], key: str) -> str:
    if not isinstance(value := params.get(key), str):
        raise TypeError(f"Expected string {key!r}")
    return value


def _cursor(params: dict[str, Any]) -> str | None:
    return _text(params, "cursor") if params.get("cursor") is not None else None


def _heartbeat(ms: object) -> float:
    if isinstance(ms, int | float) and not isinstance(ms, bool) and ms > 0:
        return ms / 1000
    return _HEARTBEAT


async def _relay(name: str, frames: Frames) -> AsyncIterator[_Item]:
    active, longest = False, 3 * _HEARTBEAT
    while True:
        async with asyncio.timeout(longest):
            frame = await anext(frames, None)
        if frame is None:
            return
        p = frame.params or {}
        match frame.method:
            case "notifications/events/active":
                at = _cursor(p)
                longest, active = 3 * _heartbeat(p.get("heartbeatMs")), True
                if p.get("truncated"):
                    _logger.warning("%s: events after cursor were missed.", name)
                yield (at, None)
            case "notifications/events/event" if active:
                id_, ev, ts = (_text(p, k) for k in ("eventId", "name", "timestamp"))
                yield (_cursor(p), Event(id_, ev, ts, p.get("data")))
            case "notifications/events/heartbeat" if active:
                yield (_cursor(p), None)
            case "notifications/events/error":
                msg = ErrorData.model_validate(p.get("error")).message
                _logger.warning("%s: the server could not read events: %s", name, msg)
            case "notifications/events/terminated":
                yield MCPError.from_error_data(ErrorData.model_validate(p.get("error")))
                return


async def _read(name: str, opening: Opening, cursor: str | None, ahead: _Queue) -> None:
    waits, now = Waits(), asyncio.get_running_loop().time
    try:
        while True:
            started, active = now(), False
            ended: Exception | None = None
            try:
                async with opening(cursor) as frames:
                    async for item in _relay(name, frames):
                        if isinstance(item, Exception):
                            ended = item
                            continue
                        cursor, active = item[0] or cursor, True
                        await ahead.put((cursor, item[1]))
            except Exception as error:  # noqa: BLE001
                if not passing(error):
                    ended = error
            if ended is not None:
                await ahead.put(ended)
                return
            if active and now() - started > _STEADY:
                waits = Waits()
            await waits.next()
    finally:
        with suppress(asyncio.QueueFull):
            ahead.put_nowait(None)


class Subscription(Generic[Row]):
    """The events of another app from one place on, from :func:`holon.client.subscribe`.

    Iterate over it. It reconnects by itself, and its iteration ends only by raising why the server
    refused to go on. ``aclose``, or leaving it as a context manager, ends it.

    Attributes:
        cursor: The place after the last event handed over. Store it, and pass it to continue from there.
    """

    def __init__(
        self, ahead: _Queue, reading: asyncio.Task[None], check: _Check
    ) -> None:
        self.cursor: str | None = None
        self._ahead: _Queue | None = ahead
        self._reading, self._check = reading, check
        self._forgotten = weakref.finalize(
            self, _let_go, asyncio.get_running_loop(), reading
        )
        self._forgotten.atexit = False

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> Event[Row]:
        while (ahead := self._ahead) is not None:
            item = await ahead.get()
            if self._ahead is None or not isinstance(item, tuple):
                closed = self._ahead is None
                await self.aclose()
                if not closed and isinstance(item, Exception):
                    raise item
                break
            cursor, event = item
            if event is not None and self._check is not None:
                try:
                    self._check(event.data)
                except Exception:
                    await self.aclose()
                    raise
            self.cursor = cursor
            if event is not None:
                return event
        raise StopAsyncIteration

    async def aclose(self) -> None:
        """End the subscription."""
        self._ahead = None
        self._forgotten.detach()
        self._reading.cancel()
        await asyncio.wait([self._reading])

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()


def _let_go(loop: asyncio.AbstractEventLoop, reading: asyncio.Task[None]) -> None:
    with suppress(RuntimeError):
        loop.call_soon_threadsafe(reading.cancel)


async def subscribed(
    name: str,
    opening: Opening,
    cursor: str | None,
    check: _Check,
    timeout: float | None,
) -> Subscription[Any]:
    """Return a subscription once the server confirms it, within ``timeout`` seconds.

    It waits for a server that is away. Without a ``cursor``, it starts from now.
    """
    ahead: _Queue = asyncio.Queue(_AHEAD)
    reading = asyncio.create_task(_read(name, opening, cursor, ahead))
    sub = Subscription[Any](ahead, reading, check)
    try:
        async with asyncio.timeout(timeout):
            first = await ahead.get()
        if not isinstance(first, tuple):
            raise first or RequestTimeoutError(
                REQUEST_TIMEOUT, f"The subscription to {name} timed out."
            )
        sub.cursor = first[0]
    except BaseException as error:
        await sub.aclose()
        if isinstance(error, TimeoutError):
            raise RequestTimeoutError(
                REQUEST_TIMEOUT, f"The subscription to {name} timed out."
            ) from None
        raise
    return sub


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
