from __future__ import annotations

from typing import Annotated, Literal, TypeAlias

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
from pydantic import Field, Tag, TypeAdapter

from holon.ext.files._wire import RESULT_TYPE, UploadRequiredResult

# https://github.com/modelcontextprotocol/ext-tasks/blob/main/specification/2026-07-28/tasks.md#extension-identifier
TASKS = advertise("io.modelcontextprotocol/tasks")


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


_Started: TypeAlias = (
    UploadRequiredResult | CreateTaskResult | CallToolResult | InputRequiredResult
)
STARTED: TypeAdapter[_Started] = TypeAdapter(
    Annotated[
        Annotated[UploadRequiredResult, Tag("upload_required")]
        | Annotated[CreateTaskResult, Tag("task")]
        | Annotated[CallToolResult, Tag("complete")]
        | Annotated[InputRequiredResult, Tag("input_required")],
        RESULT_TYPE,
    ]
)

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
