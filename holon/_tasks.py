"""App-owned task states and MCP tasks wire messages."""

from __future__ import annotations

import hashlib
import inspect
import json
import secrets
import sys
import time
from collections import Counter
from collections.abc import Callable, Mapping
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Annotated, Any, Generic, Literal, TypeAlias, TypeVar

from mcp import Method, types
from mcp.client.extension import advertise
from mcp.server.mcpserver.exceptions import ToolError
from pydantic import AnyUrl, Discriminator, Field, RootModel, Tag, TypeAdapter
from pydantic_core import PydanticCustomError, core_schema

from holon._context import context

# https://github.com/modelcontextprotocol/ext-tasks/blob/main/specification/2026-07-28/tasks.md#extension-identifier
TASKS = advertise("io.modelcontextprotocol/tasks")

Output_co = TypeVar("Output_co", covariant=True)


class TaskId(str):
    """The id of a task, from :meth:`new`.

    Nobody can guess it, and it is of use only to the caller that it was made for: a declared
    function that takes one refuses it from anyone else.
    """

    __slots__ = ()

    @classmethod
    def new(cls) -> TaskId:
        """Make the id of a new task for the caller."""
        made = f"{time.time_ns() // 1_000_000}:{secrets.token_hex(12)}"
        return cls(made + cls._mark(made, context().owner))

    @property
    def _made_at(self) -> datetime:
        return datetime.fromtimestamp(int(self.split(":")[0]) / 1000, UTC)

    @staticmethod
    def _mark(made: str, owner: str) -> str:
        return hashlib.sha256(f"{made}:{owner}".encode()).hexdigest()[:16]

    def _is_for(self, owner: str) -> bool:
        return self[-16:] == self._mark(self[:-16], owner)

    @classmethod
    def __get_pydantic_core_schema__(
        cls, source: object, handler: object
    ) -> core_schema.CoreSchema:
        def read(value: str, info: core_schema.ValidationInfo) -> TaskId:
            made = cls(value)
            if isinstance(info.context, Counter):
                try:
                    known = made._is_for(context().owner)
                except ToolError as error:
                    raise PydanticCustomError(
                        "task_id", "{said}", {"said": str(error)}
                    ) from error
                if not known:
                    raise PydanticCustomError("task_id", "You have none with this id.")
            return made

        return core_schema.with_info_after_validator_function(
            read, core_schema.str_schema()
        )


_running: ContextVar[list[Callable[..., Any]] | None] = ContextVar(
    "holon_running", default=None
)
"""The app's function that runs, in a list that is empty once it has ended."""


def _question_id() -> str:
    for running in _running.get() or ():
        if hasattr(running, "_reads_jobs"):
            raise TypeError(
                f"{running.__name__} asks a new question each time it is called. Keep the "
                "InputRequired with the job, or give it an id."
            )
    if not sys._getframe(2).f_code.co_flags & inspect.CO_OPTIMIZED:
        raise TypeError(
            "A question made as the app loads is one and the same for every job. Make it when "
            "the work starts to wait, or give it an id."
        )
    return secrets.token_hex(8)


@dataclass(frozen=True)
class Working:
    """The work goes on.

    Attributes:
        message: How far it is.
    """

    message: str | None = None
    status: Literal["working"] = field(default="working", kw_only=True)


@dataclass(frozen=True)
class InputRequired:
    """The work waits for a person. Make it when the work starts to wait, and keep it with the job.

    Attributes:
        question: What the person is asked.
        update: The name of the function that takes the answer, for a task that has several.
        url: A page where the person does what ``question`` asks, such as signing in. No function
            gets an answer then, because the page changes the job. The task needs a ``cancel``,
            which runs when the person says no.
        id: Tells this question from every other one of the job. A ``get`` that works the state out
            from another system gives it, a new one each time the job asks. Other words, or another
            ``url``, are another question.
    """

    question: str
    update: str | None = field(default=None, kw_only=True)
    url: str | None = field(default=None, kw_only=True)
    id: str = field(default_factory=_question_id, kw_only=True)
    status: Literal["input_required"] = field(default="input_required", kw_only=True)

    def __post_init__(self) -> None:
        if self.url is not None:
            TypeAdapter(AnyUrl).validate_python(self.url)
            if self.update is not None:
                raise TypeError("A question with a url has no update.")

    def _key(self) -> str:
        told = json.dumps([self.id, self.question, self.url])
        return hashlib.sha256(told.encode()).hexdigest()[:16]


@dataclass(frozen=True)
class Completed:
    """The work is done."""

    status: Literal["completed"] = field(default="completed", kw_only=True)


@dataclass(frozen=True)
class Failed:
    """The work has ended without a result.

    Attributes:
        message: Why. The task's callers get it, as they get that of a ``ToolError``.
    """

    message: str
    status: Literal["failed"] = field(default="failed", kw_only=True)


@dataclass(frozen=True)
class Cancelled:
    """The work was cancelled."""

    status: Literal["cancelled"] = field(default="cancelled", kw_only=True)


TaskState: TypeAlias = Annotated[
    Working | InputRequired | Completed | Failed | Cancelled,
    Field(discriminator="status"),
]


@dataclass(frozen=True)
class TaskCompleted(Generic[Output_co]):
    """The task of another app is done.

    Attributes:
        value (Output): What it came to.
    """

    value: Output_co
    status: Literal["completed"] = field(default="completed", kw_only=True)


@dataclass(frozen=True)
class TaskInputRequired:
    """The task of another app waits for a person.

    Attributes:
        input_requests: What it asks, as MCP writes it.
        message: What it waits for.
    """

    input_requests: Mapping[str, types.InputRequest]
    message: str | None = None
    status: Literal["input_required"] = field(default="input_required", kw_only=True)


TaskProgress: TypeAlias = (
    Working | TaskInputRequired | TaskCompleted[Output_co] | Failed | Cancelled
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
Started: TypeAlias = _Called | Annotated[CreateTaskResult, Tag("task")]
STARTED: TypeAdapter[Started] = TypeAdapter(Annotated[Started, _RESULT_TYPE])

DetailedTask: TypeAlias = (
    WorkingTask | InputRequiredTask | CompletedTask | FailedTask | CancelledTask
)


class TaskResult(RootModel[Annotated[DetailedTask, Field(discriminator="status")]]):
    pass


class TaskParams(types.RequestParams):
    task_id: str


class UpdateParams(TaskParams):
    input_responses: types.InputResponses


# https://github.com/modelcontextprotocol/ext-tasks/blob/main/specification/2026-07-28/tasks.md#streamable-http-routing-headers
GET = Method("tasks/get", TaskParams, TaskResult, name_param="taskId")
UPDATE = Method("tasks/update", UpdateParams, types.EmptyResult, name_param="taskId")
CANCEL = Method("tasks/cancel", TaskParams, types.EmptyResult, name_param="taskId")
