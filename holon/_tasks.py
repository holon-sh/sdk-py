"""App-owned task states and MCP tasks wire messages."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Annotated, Any, Generic, Literal, TypeAlias, TypeVar

from mcp import types
from mcp.client.extension import advertise
from pydantic import Discriminator, Field, Tag, TypeAdapter

# https://github.com/modelcontextprotocol/ext-tasks/blob/main/specification/2026-07-28/tasks.md#extension-identifier
TASKS = advertise("io.modelcontextprotocol/tasks")

Output_co = TypeVar("Output_co", covariant=True)


@dataclass(frozen=True)
class Working:
    """The task is still running.

    Attributes:
        message: How far it is.
        value: The job so far, of the type that the task completes with. A client without MCP's
            tasks gets it at once, so it should hold the id to ask again with.
    """

    message: str | None = None
    value: Any = None


@dataclass(frozen=True)
class Completed(Generic[Output_co]):
    """The task has finished.

    Attributes:
        value (Output): What its callers get.
    """

    value: Output_co


@dataclass(frozen=True)
class InputRequired:
    """The task waits for a person.

    Attributes:
        input_requests: What it asks, as MCP writes it.
        message: What it waits for.
        value: The job so far, of the type that the task completes with, for a client without MCP's
            tasks. Without it that client gets an error.
    """

    input_requests: Mapping[str, types.InputRequest]
    message: str | None = None
    value: Any = None


@dataclass(frozen=True)
class Failed:
    """The task has ended without a value.

    Attributes:
        message: Why. Its callers get it, as they get that of a ``ToolError``.
    """

    message: str


@dataclass(frozen=True)
class Cancelled:
    """The task was cancelled."""


TaskState: TypeAlias = (
    Working | InputRequired | Completed[Output_co] | Failed | Cancelled
)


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
