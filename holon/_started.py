"""A call of another app's function that Holon keeps as a task."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from typing import Any, Generic, Protocol, TypeVar

from mcp.shared.exceptions import MCPError
from mcp.types import (
    INTERNAL_ERROR,
    INVALID_PARAMS,
    CallToolResult,
    ErrorData,
)

from holon._errors import (
    NotATask,
    TaskEnded,
    TaskLimitError,
    ToolCallError,
    passing,
)
from holon._tasks import (
    CancelledTask,
    CompletedTask,
    DetailedTask,
    FailedTask,
)
from holon._waits import Waits

TASK = "sh.holon/task"
"""Marks, in a request's ``_meta``, a call that has to be answered with a task."""

NOT_A_TASK = "not_a_task"
_LIMITED = -32025
_PATIENCE = 10
"""How many times in a row Holon may fail to answer about a task before that is raised."""

Asked = TypeVar("Asked")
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
    """The task is still running. ``message`` is the last progress its function reported."""

    message: str | None = None


@dataclass(frozen=True)
class Task(Generic[Output]):
    """A started call of another app's function, from :func:`holon.client.start` or :func:`holon.client.task`.

    The work goes on without this object. ``id`` is safe to store, and ``task`` makes another from it.

    ``result`` and ``status`` raise what a call of the function raises, such as :class:`ToolCallError`
    if it failed, and :class:`TaskEnded` if the task has no answer and never will have one.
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
        await self._ask(self._held.cancel)

    async def _get(self) -> DetailedTask:
        return await self._ask(self._held.get)

    async def _ask(self, ask: Callable[[str], Awaitable[Asked]]) -> Asked:
        if not self.id:  # It goes in a header too, which must not be empty.
            raise TaskEnded(f"{self._label}: no task has an empty id")
        try:
            return await ask(self.id)
        except MCPError as error:
            if error.error.code != INVALID_PARAMS:
                raise
            raise TaskEnded(f"{self._label}: {error}") from error

    @property
    def _label(self) -> str:
        return f"{self._held.app}.{self._held.name}"

    async def _state(self, task: DetailedTask) -> Done[Output] | Working:
        match task:
            case CompletedTask(result=result) if result.is_error:
                raise ToolCallError(self._held.app, self._held.name, result)
            case CompletedTask(result=result):
                return Done(await self._held.decode(result))
            case FailedTask(error=error):
                raise _ending(error, self._label)
            case CancelledTask():
                message = f"{self._label}: the task was cancelled"
                raise TaskEnded(message, cancelled=True)
            case _:
                return Working(task.status_message)


def _said(error: ErrorData, key: str) -> Any:
    return error.data.get(key) if isinstance(error.data, Mapping) else None


def _ending(error: ErrorData, label: str) -> Exception:
    """A failed task's error: ``TaskEnded`` where Holon gives the reason, and otherwise the app's own, as from a call."""
    if error.code == INTERNAL_ERROR and isinstance(_said(error, "reason"), str):
        return TaskEnded(f"{label}: {error.message}")
    return MCPError.from_error_data(error)


def unstarted(error: MCPError, label: str) -> Exception | None:
    """What an ``error`` that answers a start means, if it is one of Holon's."""
    said = error.error
    if said.code == INVALID_PARAMS and _said(said, "reason") == NOT_A_TASK:
        return NotATask(f"{label}: {error}")
    if said.code == _LIMITED and _said(said, "limit") == "tasks":
        return TaskLimitError(f"{label}: {error}")
    return None
