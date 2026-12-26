"""A call of another app's function that Holon keeps as a task."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Mapping
from dataclasses import dataclass, field
from typing import Any, Generic, NoReturn, Protocol, TypeVar

from mcp.shared.exceptions import MCPError
from mcp.types import (
    INTERNAL_ERROR,
    INVALID_PARAMS,
    CallToolResult,
    ErrorData,
    InputRequiredResult,
)

from holon._errors import (
    NotATask,
    TaskCancelled,
    TaskGone,
    TaskInterrupted,
    TaskLimitError,
    TaskTimedOut,
    ToolCallError,
    passing,
)
from holon._tasks import (
    CancelledTask,
    CompletedTask,
    DetailedTask,
    FailedTask,
    InputRequiredTask,
)
from holon._waits import Waits

TASK = "sh.holon/task"
"""Marks, in a request's ``_meta``, a call that has to be answered with a task."""

NOT_A_TASK = "not_a_task"
_LIMITED = -32025
_PATIENCE = 10
"""How many times in a row Holon may fail to answer about a task before that is raised."""

Output = TypeVar("Output")
Output_co = TypeVar("Output_co", covariant=True)


class Holding(Protocol[Output_co]):
    """The function a task runs, at the address that keeps the task."""

    @property
    def app(self) -> str: ...
    @property
    def name(self) -> str: ...
    async def get(self, task_id: str) -> DetailedTask: ...
    async def cancel(self, task_id: str) -> None: ...
    def decode(self, result: CallToolResult) -> Awaitable[Output_co]: ...


@dataclass(frozen=True)
class Done(Generic[Output_co]):
    """The task has finished, and ``value`` is what its function returned."""

    value: Output_co


@dataclass(frozen=True)
class Working:
    """The task is still running. ``message`` is what Holon last said of it, such as that it was asked to stop, or the
    message of the last MCP progress notification its function sent."""

    message: str | None = None


@dataclass(frozen=True)
class Task(Generic[Output]):
    """A started call of another app's function, from :func:`holon.client.start` or :func:`holon.client.task`.

    The work goes on without this object. ``id`` is safe to store, and ``task`` makes another from it.

    ``result`` and ``status`` raise how the task ended when it did not return a value:
    :class:`ToolCallError` if the function failed, :class:`TaskCancelled`, :class:`TaskInterrupted`,
    :class:`TaskTimedOut`, :class:`TaskLimitError` or :class:`TaskGone`.
    """

    id: str
    _held: Holding[Output] = field(repr=False, compare=False)

    async def result(self) -> Output:
        """Wait for the task to end, and return what its function returned. Cancelling this ends only the wait."""
        waits = Waits()
        while True:
            try:
                task = await self._get()
            except Exception as error:
                if not passing(error) or waits.count == _PATIENCE:
                    raise
                await waits.next()
                continue
            waits = Waits()
            state = await self._state(task)
            if isinstance(state, Done):
                return state.value
            await asyncio.sleep((task.poll_interval_ms or 1000) / 1000)

    async def status(self) -> Done[Output] | Working:
        """Ask once how the task is."""
        return await self._state(await self._get())

    async def cancel(self) -> None:
        """Ask the function to stop. The task is cancelled once the function has returned, unless it finished anyway."""
        try:
            await self._held.cancel(self.id)
        except MCPError as error:
            self._refused(error)

    async def _get(self) -> DetailedTask:
        try:
            return await self._held.get(self.id)
        except MCPError as error:
            self._refused(error)

    def _refused(self, error: MCPError) -> NoReturn:
        if error.error.code != INVALID_PARAMS:
            raise error
        raise TaskGone(f"{self._label}: {error}") from error

    @property
    def _label(self) -> str:
        return f"{self._held.app}.{self._held.name}"

    async def _state(self, task: DetailedTask) -> Done[Output] | Working:
        app, name = self._held.app, self._held.name
        match task:
            case CompletedTask(result=result) if result.is_error:
                raise ToolCallError(app, name, result)
            case CompletedTask(result=result):
                return Done(await self._held.decode(result))
            case FailedTask(error=error):
                raise _ending(error, self._label)
            case CancelledTask():
                raise TaskCancelled(f"{self._label} was cancelled.")
            case InputRequiredTask(input_requests=asked):
                raise ToolCallError(
                    app, name, InputRequiredResult(input_requests=asked)
                )
            case _:
                return Working(task.status_message)


def _said(error: ErrorData, key: str) -> Any:
    return error.data.get(key) if isinstance(error.data, Mapping) else None


def _ending(error: ErrorData, label: str) -> Exception:
    said = f"{label}: {error.message}"
    if error.code == _LIMITED and (limit := _said(error, "limit")):
        return TaskLimitError(said, str(limit))
    reason = _said(error, "reason") if error.code == INTERNAL_ERROR else None
    if reason == "timed_out":
        return TaskTimedOut(said)
    if reason == "interrupted":
        return TaskInterrupted(said)
    return MCPError.from_error_data(error)


def unstarted(error: MCPError, label: str) -> Exception | None:
    """What an ``error`` that answers a start means, if it is one of Holon's."""
    said = error.error
    if said.code == INVALID_PARAMS and _said(said, "reason") == NOT_A_TASK:
        return NotATask(f"{label}: {error}")
    ended = _ending(said, label)
    return ended if isinstance(ended, TaskLimitError) else None
