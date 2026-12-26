from __future__ import annotations

from dataclasses import dataclass
from typing import Annotated, Generic, Literal, TypeAlias, TypeVar

from mcp.client.extension import advertise
from mcp.types import (
    CallToolResult,
    ErrorData,
    InputRequests,
    InputRequiredResult,
    InputResponses,
    Request,
    RequestParams,
    Result,
    TaskStatus,
)
from pydantic import Discriminator, Field, Tag, TypeAdapter

# https://github.com/modelcontextprotocol/ext-tasks/blob/main/specification/2026-07-28/tasks.md#extension-identifier
TASKS = advertise("io.modelcontextprotocol/tasks")

Value_co = TypeVar("Value_co", covariant=True)


@dataclass(frozen=True)
class Working:
    """The task is still running. ``message`` says how far it is."""

    message: str | None = None


@dataclass(frozen=True)
class Completed(Generic[Value_co]):
    """The task has finished, and ``value`` is what its callers get."""

    value: Value_co


@dataclass(frozen=True)
class Failed:
    """The task has ended without a value. Its callers get ``message``, as from a function that raises ``ToolError``."""

    message: str


@dataclass(frozen=True)
class Cancelled:
    """The task was cancelled."""


class _Task(Result):
    task_id: str
    status_message: str | None = None
    created_at: str
    last_updated_at: str
    ttl_ms: int | None
    poll_interval_ms: int | None = None


class CreateTaskResult(_Task):
    result_type: Literal["task"]
    status: TaskStatus


class WorkingTask(_Task):
    status: Literal["working"]


class InputRequiredTask(_Task):
    status: Literal["input_required"]
    input_requests: InputRequests


class CompletedTask(_Task):
    status: Literal["completed"]
    result: CallToolResult


class FailedTask(_Task):
    status: Literal["failed"]
    error: ErrorData


class CancelledTask(_Task):
    status: Literal["cancelled"]


# https://modelcontextprotocol.io/specification/2026-07-28/basic#result-responses
_RESULT_TYPE = Discriminator(lambda result: result.get("resultType", "complete"))
_Called: TypeAlias = (
    Annotated[CallToolResult, Tag("complete")]
    | Annotated[InputRequiredResult, Tag("input_required")]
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


class TaskParams(RequestParams):
    task_id: str


class UpdateParams(TaskParams):
    input_responses: InputResponses


# https://github.com/modelcontextprotocol/ext-tasks/blob/main/specification/2026-07-28/tasks.md#streamable-http-routing-headers
class TaskRequest(
    Request[
        TaskParams | UpdateParams,
        Literal["tasks/get", "tasks/update", "tasks/cancel"],
    ]
):
    name_param = "taskId"
