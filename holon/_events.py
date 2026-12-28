"""MCP's events, https://modelcontextprotocol.io/seps/3415, as another app's client uses them."""

from __future__ import annotations

import asyncio
import logging
import weakref
from collections.abc import (
    AsyncGenerator,
    AsyncIterator,
    Awaitable,
    Callable,
    Coroutine,
)
from contextlib import AbstractAsyncContextManager, suppress
from dataclasses import dataclass
from typing import Annotated, Any, Generic, Literal, Self, TypeVar

import anyio
from anyio.streams.memory import MemoryObjectReceiveStream, MemoryObjectSendStream
from mcp.shared.exceptions import MCPError, RequestTimeoutError
from mcp.types import (
    METHOD_NOT_FOUND,
    REQUEST_TIMEOUT,
    ErrorData,
    JSONRPCError,
    JSONRPCNotification,
    PaginatedRequestParams,
    PaginatedResult,
    Request,
    RequestParams,
    Result,
)
from pydantic import BaseModel, ConfigDict, Field
from pydantic.alias_generators import to_camel

from holon._errors import Waits, passing
from holon._watch import Notices, _listen, _wait

EVENTS = "io.modelcontextprotocol/events"
STREAM = "events/stream"

_logger = logging.getLogger(__name__)
_HEARTBEAT = 30.0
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


class PollParams(RequestParams):
    name: str
    arguments: dict[str, Any] | None = None
    cursor: str | None = None
    max_events: Annotated[int, Field(ge=0)] | None = None


class PollRequest(Request[PollParams, Literal["events/poll"]]):
    method: Literal["events/poll"] = "events/poll"
    name_param = "name"


class _Occurrence(_Wire):
    event_id: str
    name: str
    timestamp: str
    data: Any = None
    cursor: str | None = None


class PolledEvents(Result):
    events: list[_Occurrence] = Field(default_factory=list)
    cursor: str
    has_more: bool = False
    truncated: bool = False
    next_poll_ms: int | None = None


class _Active(_Wire):
    cursor: str | None = None
    truncated: bool = False
    heartbeat_ms: int | None = None


class _Problem(_Wire):
    error: ErrorData


@dataclass(frozen=True)
class Event(Generic[Row_co]):
    """Something that happened in another app, from its :class:`Subscription`.

    Attributes:
        id: The same each time this event is delivered, so it tells a repeat apart.
        name: The event's name.
        timestamp: When the server saw it, as an ISO 8601 text.
        data (Row): What happened. For an ``@app.event``, the row it returned.
        cursor: The place after this event. Store it and pass it as ``since`` to resume here.
    """

    id: str
    name: str
    timestamp: str
    data: Row_co
    cursor: str


def _to_event(seen: _Occurrence) -> Event[Any]:
    return Event(
        seen.event_id, seen.name, seen.timestamp, seen.data, seen.cursor or seen.event_id
    )


Frames = AsyncIterator[JSONRPCNotification]
Opening = Callable[[str | None], AbstractAsyncContextManager[Frames]]
Polling = Callable[[str | None], Awaitable[PolledEvents]]
_Next = Event[Any] | None
_Open = tuple[
    MemoryObjectReceiveStream[_Next],
    asyncio.Task[Exception],
    "weakref.finalize[..., Any]",
]


async def initial_cursor(name: str, opening: Opening, timeout: float | None) -> str:
    """Read the initial cursor from ``events/stream``'s ``active`` notification."""
    try:
        async with asyncio.timeout(timeout), opening(None) as frames:
            async for frame in frames:
                params = frame.params or {}
                match frame.method.removeprefix("notifications/events/"):
                    case "active":
                        return _Active.model_validate(params).cursor or "start"
                    case "terminated":
                        raise MCPError.from_error_data(
                            _Problem.model_validate(params).error
                        )
    except TimeoutError:
        raise RequestTimeoutError(
            REQUEST_TIMEOUT, f"The cursor request for {name} timed out."
        ) from None
    raise RuntimeError(f"{name}: event stream closed before becoming active.")


async def drive(
    name: str,
    opening: Opening,
    polling: Polling,
    open_notices: Callable[[], Notices],
    cursor: str | None,
    send: MemoryObjectSendStream[_Next],
) -> Exception:
    """Hands over events until an error ends them, which it returns. It holds no reference to the ``Subscription``."""
    active = False

    async def hand_over(at: str | None, event: Event[Any] | None) -> None:
        nonlocal cursor
        cursor = at or cursor
        await send.send(event)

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
                    longest = 3 * (
                        (seen_active.heartbeat_ms or 0) / 1000 or _HEARTBEAT
                    )
                    active = True
                    if seen_active.truncated:
                        _logger.warning(
                            "%s: events after the cursor are gone, so some were missed.",
                            name,
                        )
                    await hand_over(seen_active.cursor, None)
                case "event":
                    event = _to_event(_Occurrence.model_validate(params))
                    await hand_over(event.cursor, event)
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

    async def poll_direct() -> Exception:
        woken = asyncio.Event()
        listening = asyncio.create_task(_listen(open_notices, woken))
        waits = Waits()
        try:
            await _wait(woken, 1.0)
            while True:
                woken.clear()
                try:
                    polled = await polling(cursor)
                except Exception as error:  # noqa: BLE001
                    if not passing(error):
                        return error
                    await waits.next()
                    continue
                waits.count = 0
                for seen in polled.events:
                    event = _to_event(seen)
                    await hand_over(event.cursor, event)
                await hand_over(polled.cursor, None)
                if not polled.has_more:
                    await _wait(woken, (polled.next_poll_ms or 10_000) / 1000)
        finally:
            listening.cancel()
            await asyncio.wait([listening])

    waits = Waits()
    while True:
        started, active = asyncio.get_running_loop().time(), False
        try:
            async with opening(cursor) as frames:
                if (ended := await relay(frames)) is not None:
                    return ended
        except Exception as error:  # noqa: BLE001
            if isinstance(error, MCPError) and error.error.code == METHOD_NOT_FOUND:
                return await poll_direct()
            if not passing(error):
                return error
        await waits.next(since=started if active else None)


class Subscription(Generic[Row]):
    """The events of another app from one place on, to loop over with ``async for``.

    It connects again by itself while the app is away, and ends only by raising why the app refused to
    go on, or that it could not begin within the ``timeout`` of ``apps.using``. Wrap it in
    ``async with`` to close it as soon as the loop is left.
    """

    def __init__(
        self,
        name: str,
        drive: Callable[
            [MemoryObjectSendStream[_Next]], Coroutine[Any, Any, Exception]
        ],
        check: Callable[[Any], None] | None,
        timeout: float | None,
    ) -> None:
        self._name, self._drive, self._check = name, drive, check
        self._timeout = timeout
        self._open: _Open | None = None
        self._active = self._closed = False

    def __aiter__(self) -> Self:
        return self

    def _start(self) -> _Open:
        send, ahead = anyio.create_memory_object_stream[_Next](_AHEAD)
        reading = asyncio.create_task(self._drive(send))
        reading.add_done_callback(lambda _: send.close())
        loop = asyncio.get_running_loop()
        forgotten = weakref.finalize(self, _let_go, loop, ahead, reading)
        forgotten.atexit = False
        return ahead, reading, forgotten

    async def __anext__(self) -> Event[Row]:
        if self._closed:
            raise StopAsyncIteration
        ahead, reading, forgotten = self._open = self._open or self._start()
        while True:
            try:
                async with asyncio.timeout(None if self._active else self._timeout):
                    event = await ahead.receive()
                self._active = True
            except TimeoutError:
                await self.aclose()
                raise RequestTimeoutError(
                    REQUEST_TIMEOUT, f"The subscription to {self._name} timed out."
                ) from None
            except (anyio.EndOfStream, anyio.ClosedResourceError):
                if self._closed or reading.cancelled():
                    raise StopAsyncIteration from None
                self._closed = True
                ahead.close()
                # The error's traceback holds this subscription, and the finalizer the error.
                forgotten.detach()
                raise reading.exception() or reading.result() from None
            if event is not None:
                if self._check is not None:
                    self._check(event.data)
                return event

    async def aclose(self) -> None:
        """End the subscription."""
        self._closed = True
        if self._open is not None:
            ahead, reading, forgotten = self._open
            forgotten.detach()
            ahead.close()
            reading.cancel()
            await asyncio.wait([reading])

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()


def _let_go(
    loop: asyncio.AbstractEventLoop,
    ahead: MemoryObjectReceiveStream[_Next],
    reading: asyncio.Task[Exception],
) -> None:
    def end() -> None:
        ahead.close()
        reading.cancel()

    with suppress(RuntimeError):  # The loop is closed, and everything in it with it.
        loop.call_soon_threadsafe(end)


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
