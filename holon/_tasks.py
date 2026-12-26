"""MCP tasks and started calls of another app's functions kept by Holon."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Annotated, Generic, Literal, TypeAlias, TypeVar

from mcp import types
from mcp.client.extension import advertise
from mcp.shared.exceptions import MCPError
from pydantic import Discriminator, Field, Tag, TypeAdapter

from holon import _errors

if TYPE_CHECKING:
    from holon.client import _Remote

# https://github.com/modelcontextprotocol/ext-tasks/blob/main/specification/2026-07-28/tasks.md#extension-identifier
TASKS = advertise("io.modelcontextprotocol/tasks")

TASK = "sh.holon/task"
"""Marks, in a request's ``_meta``, a call that has to be answered with a task."""

NOT_A_TASK = "not_a_task"
_LIMITED = -32025
_PATIENCE = 10
"""How many times in a row Holon may fail to answer about a task before that is raised."""

Output = TypeVar("Output")
Output_co = TypeVar("Output_co", covariant=True)
Reply = TypeVar("Reply", bound=types.Result)


class _Task(types.Result):
    task_id: str
    status_message: str | None = None
    created_at: str
    last_updated_at: str
    ttl_ms: int | None
    poll_interval_ms: int | None = None


class CreateTaskResult(_Task):
    result_type: Literal["task"]
    status: types.TaskStatus


class WorkingTask(_Task):
    status: Literal["working"]


class InputRequiredTask(_Task):
    status: Literal["input_required"]
    input_requests: types.InputRequests


class CompletedTask(_Task):
    status: Literal["completed"]
    result: types.CallToolResult


class FailedTask(_Task):
    status: Literal["failed"]
    error: types.ErrorData


class CancelledTask(_Task):
    status: Literal["cancelled"]


# https://modelcontextprotocol.io/specification/2026-07-28/basic#result-responses
_RESULT_TYPE = Discriminator(lambda result: result.get("resultType", "complete"))
_Called: TypeAlias = (
    Annotated[types.CallToolResult, Tag("complete")]
    | Annotated[types.InputRequiredResult, Tag("input_required")]
)
CALLED: TypeAdapter[_Called] = TypeAdapter(Annotated[_Called, _RESULT_TYPE])
_Started: TypeAlias = _Called | Annotated[CreateTaskResult, Tag("task")]
STARTED: TypeAdapter[_Started] = TypeAdapter(Annotated[_Started, _RESULT_TYPE])

DetailedTask: TypeAlias = (
    WorkingTask | InputRequiredTask | CompletedTask | FailedTask | CancelledTask
)
DETAILED: TypeAdapter[DetailedTask] = TypeAdapter(
    Annotated[DetailedTask, Field(discriminator="status")]
)


class TaskParams(types.RequestParams):
    task_id: str


class UpdateParams(TaskParams):
    input_responses: types.InputResponses


# https://github.com/modelcontextprotocol/ext-tasks/blob/main/specification/2026-07-28/tasks.md#streamable-http-routing-headers
class TaskRequest(
    types.Request[
        TaskParams | UpdateParams, Literal["tasks/get", "tasks/update", "tasks/cancel"]
    ]
):
    name_param = "taskId"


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

    ``result`` and ``status`` raise how the task ended when it did not return a value:
    :class:`ToolCallError` if the function refused, :class:`TaskCancelled`, :class:`TaskInterrupted`,
    :class:`TaskTimedOut`, :class:`TaskLimitError` or :class:`TaskGone`.
    """

    id: str
    _held: _Remote[Output] = field(repr=False, compare=False)

    async def _ask(
        self,
        method: Literal["tasks/get", "tasks/cancel"],
        decode: TypeAdapter[Reply] | type[Reply],
    ) -> Reply:
        try:
            return await self._held.peer.task(
                method, TaskParams(task_id=self.id), decode
            )
        except MCPError as error:
            if error.error.code == types.INVALID_PARAMS:
                raise _errors.TaskGone(f"{self._held.label}: {error}") from error
            raise

    async def result(self) -> Output:
        """Wait for the task to end, and return what its function returned. Cancelling this ends only the wait."""
        waits = _errors.Waits()
        while True:
            try:
                task = await self._ask("tasks/get", DETAILED)
            except Exception as error:
                if not _errors.passing(error) or waits.count == _PATIENCE:
                    raise
                await waits.next()
                continue
            waits = _errors.Waits()
            if isinstance(state := await self._state(task), Done):
                return state.value
            interval = task.poll_interval_ms
            await asyncio.sleep(
                (interval if interval and interval > 0 else 1000) / 1000
            )

    async def status(self) -> Done[Output] | Working:
        """Ask once how the task is."""
        return await self._state(await self._ask("tasks/get", DETAILED))

    async def cancel(self) -> None:
        """Ask the function to stop. The task is cancelled once the function has returned, unless it finished anyway."""
        await self._ask("tasks/cancel", types.EmptyResult)

    async def _state(self, task: DetailedTask) -> Done[Output] | Working:
        held = self._held
        match task:
            case CompletedTask(result=result):
                if result.is_error:
                    raise _errors.ToolCallError(held.peer.name, held.name, result)
                return Done(await held.decode(result))
            case FailedTask(error=error):
                raise _ending(error, held.label)
            case CancelledTask():
                raise _errors.TaskCancelled(f"{held.label} was cancelled.")
            case InputRequiredTask(input_requests=asked):
                raise _errors.ToolCallError(
                    held.peer.name,
                    held.name,
                    types.InputRequiredResult(input_requests=asked),
                )
            case _:
                return Working(task.status_message)


def _ending(error: types.ErrorData, label: str) -> Exception:
    said = f"{label}: {error.message}"
    data = error.data if isinstance(error.data, Mapping) else {}
    if error.code == _LIMITED and (limit := data.get("limit")):
        return _errors.TaskLimitError(said, str(limit))
    if error.code == types.INTERNAL_ERROR:
        if data.get("reason") == "timed_out":
            return _errors.TaskTimedOut(said)
        if data.get("reason") == "interrupted":
            return _errors.TaskInterrupted(said)
    return MCPError.from_error_data(error)


def unstarted(error: MCPError, label: str) -> Exception | None:
    """What an ``error`` that answers a start means, if it is one of Holon's."""
    said = error.error
    if (
        said.code == types.INVALID_PARAMS
        and isinstance(said.data, Mapping)
        and said.data.get("reason") == NOT_A_TASK
    ):
        return _errors.NotATask(f"{label}: {error}")
    ended = _ending(said, label)
    return ended if isinstance(ended, _errors.TaskLimitError) else None
