"""Typed Holon apps on top of the MCP SDK's ``MCPServer``."""

import asyncio
import dataclasses
import functools
import inspect
import json
import logging
import os
import re
import sys
import time
import typing
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Iterator,
    Mapping,
    Sequence,
)
from contextlib import AbstractAsyncContextManager, suppress
from datetime import UTC, datetime
from decimal import Decimal
from functools import cached_property, partial
from itertools import count
from math import ceil
from pathlib import Path
from typing import (
    Annotated,
    Any,
    Generic,
    NoReturn,
    ParamSpec,
    Protocol,
    TypeAlias,
    TypedDict,
    TypeVar,
    Unpack,
    cast,
    get_args,
    overload,
)
from uuid import uuid4

import anyio.to_thread
from mcp.server import CallNext, HandlerResult, MCPServer, ServerRequestContext
from mcp.server.apps import Apps
from mcp.server.context import ServerMiddleware
from mcp.server.extension import Extension, MethodBinding
from mcp.server.mcpserver import Context as McpContext
from mcp.server.mcpserver import Elicit, Resolve, require_client_extension
from mcp.server.mcpserver.exceptions import (
    ResourceError,
    ToolError,
    UnexpectedToolError,
)
from mcp.server.mcpserver.resolve import (
    AcceptedElicitation,
    ElicitationResult,
    build_resolver_plans,
    find_resolved_parameters,
)
from mcp.server.mcpserver.resources import FunctionResource
from mcp.server.mcpserver.tools import Tool
from mcp.server.mcpserver.utilities.context_injection import find_context_parameter
from mcp.server.mcpserver.utilities.func_metadata import (
    ArgModelBase,
    FuncMetadata,
    StrictJsonSchema,
    func_metadata,
)
from mcp.server.request_state import RequestStateSecurity
from mcp.server.transport_security import DEFAULT_MAX_REQUEST_BODY_SIZE
from mcp.shared.exceptions import MCPError, NoBackChannelError
from mcp.shared.inbound import find_invalid_x_mcp_header
from mcp.shared.tool_name_validation import validate_tool_name
from mcp.types import (
    INTERNAL_ERROR,
    INVALID_PARAMS,
    CallToolRequestParams,
    CallToolResult,
    ElicitResult,
    Icon,
    InputRequiredResult,
    InputResponses,
    PaginatedRequestParams,
    TextContent,
    ToolAnnotations,
)
from pydantic import BaseModel, Field, TypeAdapter, ValidationError, create_model
from pydantic.fields import FieldInfo
from pydantic.json_schema import JsonSchemaValue
from pydantic_core import core_schema
from starlette.applications import Starlette

from holon._context import (
    Caller,
    Principal,
    RequestContext,
    _check_call,
    _Effect,
    _refuse,
    _Running,
    context,
)
from holon._errors import tool_error
from holon._events import EVENTS, PollParams
from holon._files import (
    EXTENSION,
    File,
    Files,
    file_ids,
    inline_bytes,
    marks_file,
    returned,
    unread,
)
from holon._generated import RESERVED, resolved, rows
from holon._serving import Changes, Draining, named, until_the_caller_expires
from holon._tasks import (
    TASKS,
    Cancelled,
    Completed,
    Failed,
    InputRequired,
    TaskParams,
    TaskState,
    UpdateParams,
    Working,
)

_PAGE_URI = "ui://page"
_CONFIRMED = "sh.holon/confirmed"
_BEGINNING = "start"
"""The cursor of an event source before its first row. Every other cursor is the ``id`` of a row."""
_HOLD_POLL = 0.25
_HOLD_POLL_SLOWEST = 1.0
_LOCAL_POLL = 0.05
_logger = logging.getLogger(__name__)
_BY_NAME = (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)

P = ParamSpec("P")
Out = TypeVar("Out")
_F = TypeVar("_F", bound=Callable[..., Any])


_GOES_ON = "It goes on; do not start it again."
_STILL_RUNNING = tool_error(f"Still running. {_GOES_ON}")
_WAITING = "Waiting for an answer that this client cannot give"


@dataclasses.dataclass(frozen=True)
class Question:
    """The question that ``confirm`` asks, made by :func:`ask`.

    Attributes:
        question: What the caller is asked.
        typed: The text that the caller has to type to accept, if any.
    """

    question: str
    typed: str | None = None

    def __post_init__(self) -> None:
        said = [self.question, *([] if self.typed is None else [self.typed])]
        if not all(isinstance(each, str) and each.strip() for each in said):
            raise ValueError("A question and its typed text must be non-empty strings.")


def ask(question: str, *, typed: str | None = None) -> Question:
    """Build the question that ``confirm`` asks the caller before the function runs.

    Args:
        question: What to ask, such as ``"Stop selling tea?"``.
        typed: A text that the caller has to type to accept.
    """
    return Question(question, typed)


_Asked: TypeAlias = str | Question | None
_Confirm: TypeAlias = Callable[..., _Asked | Awaitable[_Asked]]
_Newest: TypeAlias = str | int | None
_Now: TypeAlias = Callable[..., _Newest | Awaitable[_Newest]]
_Status: TypeAlias = Callable[
    [str], TaskState[Out] | None | Awaitable[TaskState[Out] | None]
]
_Cancel: TypeAlias = Callable[[str], Awaitable[None] | None]
_Update: TypeAlias = Callable[[str, InputResponses], Awaitable[None] | None]


class _Options(TypedDict, total=False):
    title: str | None
    page: bool
    meta: Mapping[str, Any] | None


class _WriteOptions(_Options, total=False):
    destructive: bool
    idempotent: bool | None


def _is_async(function: Callable[..., Any]) -> bool:
    return inspect.iscoroutinefunction(
        inspect.unwrap(function, stop=inspect.iscoroutinefunction)
    )


def _write_effect(options: _WriteOptions) -> _Effect:
    return "write" if options.pop("destructive", True) is False else "destructive"


def _guarded(
    effect: _Effect, function: Callable[..., Any], changed: Callable[[], None]
) -> Callable[..., Any]:
    name = function.__name__
    after = changed if effect != "read" else None

    def finished(result: Any) -> Any:
        if isinstance(result, (Iterator, AsyncIterator)):
            _refuse(f"{name} returns an iterator; return a list instead")
        return result

    async def awaited(*args: Any, **kwargs: Any) -> Any:
        with _Running(name, effect, after):
            return finished(await function(*args, **kwargs))

    def ran(*args: Any, **kwargs: Any) -> Any:
        with _Running(name, effect, after):
            return finished(function(*args, **kwargs))

    run = awaited if _is_async(function) else ran

    @functools.wraps(
        function, assigned=(*functools.WRAPPER_ASSIGNMENTS, "__annotations__")
    )
    def called(*args: Any, **kwargs: Any) -> Any:
        _check_call(effect, name)
        return run(*args, **kwargs)

    return called


async def _run(
    running: _Running,
    fn: Callable[..., Any],
    /,
    *args: Any,
    abandon_on_cancel: bool = False,
    **kwargs: Any,
) -> Any:
    with running:
        if _is_async(fn):
            return await fn(*args, **kwargs)
        result = await anyio.to_thread.run_sync(
            partial(fn, *args, **kwargs), abandon_on_cancel=abandon_on_cancel
        )
        return await result if inspect.isawaitable(result) else result


def _has_marker(hint: Any, marker: type[Any], within: tuple[Any, ...] = ()) -> bool:
    inner = (*get_args(hint), getattr(hint, "__value__", None))
    return isinstance(hint, marker) or (
        not any(hint is seen for seen in within)
        and any(_has_marker(part, marker, (*within, hint)) for part in inner)
    )


def _loaded_with(function: Callable[..., Any]) -> Any:
    return getattr(inspect.unwrap(function), "__globals__", None)


def _values(states: Any) -> list[Any]:
    """The type in each ``Completed[...]`` of what ``status`` returns, also inside ``type`` aliases."""
    states = getattr(states, "__value__", states)
    if typing.get_origin(states) is Completed:
        return [*get_args(states)]
    return [value for part in get_args(states) for value in _values(part)]


async def _ended(
    name: str,
    status: _Status[Out],
    task_id: str,
    interval: float,
    tell: Callable[[str | None], Awaitable[None]] | None = None,
    *,
    slowest: float = 0,
    without_tasks: bool = False,
    abandon_on_cancel: bool = False,
) -> Completed[Out] | None:
    """Poll ``status`` until the task completes, or is not there. Raises why it did not complete."""
    pause = interval
    while True:
        running = _Running(f"{name}'s status", "read")
        match await _run(running, status, task_id, abandon_on_cancel=abandon_on_cancel):
            case Completed() | None as ended:
                return ended
            case Failed(message=message):
                raise ToolError(message)
            case Cancelled():
                raise ToolError(f"{name} was cancelled.")
            case Working(message=said, value=value) | InputRequired(
                message=said, value=value
            ) as state:
                if without_tasks and value is not None:
                    return Completed(value)
                if without_tasks and isinstance(state, InputRequired):
                    waits = f"{_WAITING}: {said}" if said else f"{_WAITING}."
                    raise ToolError(f"{waits}\n{_GOES_ON}")
                if tell is not None:
                    await tell(said)
                await asyncio.sleep(pause)
                pause = min(pause + interval, max(interval, slowest))
            case state:
                raise TypeError(f"status returned {state!r}, not how the task is.")


def _began(task_id: Any) -> str:
    if not isinstance(task_id, str) or not task_id:
        raise TypeError("with task, return the id of the task that began.")
    return task_id


def _check_id_callback(label: str, fn: Callable[..., Any], *more: Any) -> None:
    try:
        inspect.signature(fn).bind("", *more)
    except (TypeError, ValueError) as error:
        takes = "the task id and the answers" if more else "one positional argument, the task id"
        raise TypeError(f"{label} takes {takes}.") from error


class TaskFn(Generic[P, Out]):
    """A task declared with ``app.task``.

    The app's own code can await it like a function, which starts the task and waits for its
    result, or call its :meth:`start`.
    """

    __name__: str
    __holon__: Tool

    def __init__(
        self,
        function: Callable[P, Any],
        start_fn: Callable[..., Any],
        status_fn: _Status[Out],
        tool: Tool,
        *,
        confirmed: bool,
    ) -> None:
        self._start, self._status, self._confirmed = start_fn, status_fn, confirmed
        self.__holon__ = tool
        functools.update_wrapper(self, function)

    async def start(self, /, *args: P.args, **kwargs: P.kwargs) -> str:
        """Start the task and return the id that its function returned."""
        if self._confirmed:
            _refuse(
                f"{self.__name__} asks its caller first, so it runs only as a tool call"
            )
        result = self._start(*args, **kwargs)
        return _began(await result if inspect.isawaitable(result) else result)

    async def __call__(self, /, *args: P.args, **kwargs: P.kwargs) -> Out:
        """Start the task and poll ``status`` until it finishes, returning its completed value."""
        task_id = await self.start(*args, **kwargs)
        ended = await _ended(self.__name__, self._status, task_id, _LOCAL_POLL)
        if ended is None:
            raise ToolError("Task not found")
        return ended.value


class _TaskDecorator(Protocol[Out]):
    def __call__(
        self, function: Callable[P, str | Awaitable[str]], /
    ) -> TaskFn[P, Out]: ...


class _Fn:
    def __init__(self, offer: Callable[..., Tool], changed: Callable[[], None]) -> None:
        self._offer, self._changed = offer, changed

    def _declare(
        self, effect: _Effect, confirm: _Confirm | None, options: _Options
    ) -> Callable[[_F], _F]:
        def decorate(function: _F) -> _F:
            name = function.__name__

            @functools.wraps(function)
            def refuse(*_args: Any, **_kwargs: Any) -> NoReturn:
                _refuse(f"{name} asks its caller first, so it runs only as a tool call")

            guarded = _guarded(effect, function, self._changed)
            made: Any = refuse if confirm is not None else guarded
            made.__holon__ = self._offer(effect, function, guarded, confirm, **options)
            return cast(_F, made)

        return decorate

    @overload
    def read(self, function: _F, /) -> _F: ...
    @overload
    def read(self, /, **options: Unpack[_Options]) -> Callable[[_F], _F]: ...
    def read(
        self,
        function: Callable[..., Any] | None = None,
        /,
        **options: Unpack[_Options],
    ) -> Any:
        """Declare a function that changes nothing, as ``@app.fn.read`` or ``@app.fn.read(...)``.

        Callers can also watch it, which gives them its answer again whenever that changes. A read
        that calls a write of the app, or of another app, fails.

        Args:
            title (str): A name for people, which clients may show in place of the function's own.
            page (bool): Shows the app's page with the result, in hosts that have MCP Apps. The app
                needs a ``page``.
            meta (Mapping[str, Any]): The tool's ``_meta``, for clients that read keys of their own.
        """
        decorate = self._declare("read", None, options)
        return decorate if function is None else decorate(function)

    @overload
    def write(self, function: _F, /) -> _F: ...
    @overload
    def write(
        self,
        /,
        *,
        confirm: _Confirm | None = None,
        **options: Unpack[_WriteOptions],
    ) -> Callable[[_F], _F]: ...
    def write(
        self,
        function: Callable[..., Any] | None = None,
        /,
        *,
        confirm: _Confirm | None = None,
        **options: Unpack[_WriteOptions],
    ) -> Any:
        """Declare a function that may change something, as ``@app.fn.write`` or ``@app.fn.write(...)``.

        ``@app.fn`` is short for it. When the function ends, whoever watches one of the app's reads
        reads again.

        Args:
            confirm: Asks the caller before the function runs. It takes any of the function's own
                arguments, by the same names, and returns the question, as text or from
                :func:`ask`, or ``None`` to ask nothing. It may only read, and it runs again once
                the caller has answered. A client that cannot ask the person gets an error, and the
                function does not run. The app's own code cannot call a function that asks.
            destructive (bool): Whether the function may delete or overwrite something, which is
                what callers assume by default. Clients may ask the person first, and a function
                declared with ``destructive=False`` cannot call it.
            idempotent (bool): Whether calling the function again with the same arguments changes
                nothing more.
            title (str): As for :meth:`~App.fn.read`.
            page (bool): As for :meth:`~App.fn.read`.
            meta (Mapping[str, Any]): As for :meth:`~App.fn.read`.
        """
        decorate = self._declare(_write_effect(options), confirm, options)
        return decorate if function is None else decorate(function)

    __call__ = write


class _Task:
    def __init__(self, offer: Callable[..., Tool], changed: Callable[[], None]) -> None:
        self._offer, self._changed = offer, changed

    def _declare(
        self,
        effect: _Effect,
        status: _Status[Out],
        cancel: _Cancel | None,
        update: _Update | None,
        confirm: _Confirm | None,
        options: _Options,
    ) -> _TaskDecorator[Out]:
        _check_id_callback("task: status", status)
        if cancel is not None:
            _check_id_callback("task: cancel", cancel)
        if update is not None:
            _check_id_callback("task: update", update, {})
        values = _values(
            typing.get_type_hints(status, include_extras=True).get("return")
        )
        if not values:
            raise TypeError(
                "task: status needs a return type with Completed[...] in it."
            )
        completed_shape: Any = typing.Union[tuple(values)]  # noqa: UP007

        def decorate(function: Callable[P, str | Awaitable[str]]) -> TaskFn[P, Out]:
            if typing.get_type_hints(function, include_extras=True).get("return") is not str:
                raise TypeError(
                    f"{function.__name__}: with task, return the id, an unguessable str."
                )
            guarded = _guarded(effect, function, self._changed)
            tool = self._offer(
                effect,
                function,
                guarded,
                confirm,
                task=(status, cancel, update, completed_shape),
                **options,
            )
            return TaskFn(function, guarded, status, tool, confirmed=bool(confirm))

        return decorate

    def read(
        self,
        *,
        status: _Status[Out],
        cancel: _Cancel | None = None,
        update: _Update | None = None,
        **options: Unpack[_Options],
    ) -> _TaskDecorator[Out]:
        """Declare a task that changes nothing. It takes what :meth:`~App.task.write` takes, without
        ``confirm``, ``destructive`` and ``idempotent``.
        """
        return self._declare("read", status, cancel, update, None, options)

    def write(
        self,
        *,
        status: _Status[Out],
        cancel: _Cancel | None = None,
        update: _Update | None = None,
        confirm: _Confirm | None = None,
        **options: Unpack[_WriteOptions],
    ) -> _TaskDecorator[Out]:
        """Declare a task that may change something, on the function that starts its work.

        ``@app.task(...)`` is short for it. The function returns an id for the work that nobody can
        guess, such as ``str(uuid4())``.

        Args:
            status: Says where the work with an id is, or ``None`` if there is none, or none that is
                the caller's. Anyone who may call the task can ask about any id, so compare
                ``context().owner``. It runs often, so it should only look. The type in its
                ``TaskState[...]`` is what callers get.
            cancel: Stops the work with an id. It runs only while ``status`` says that the caller's
                task is not at its end.
            update: Gets the answers to what a task asked with :class:`InputRequired`, with its id.
                It runs only while ``status`` says that the caller's task waits for them.
            confirm: Asks the caller before the task starts, as for :meth:`~App.fn.write`.
            destructive (bool): As for :meth:`~App.fn.write`.
            idempotent (bool): As for :meth:`~App.fn.write`.
            title (str): As for :meth:`~App.fn.read`.
            page (bool): As for :meth:`~App.fn.read`.
            meta (Mapping[str, Any]): As for :meth:`~App.fn.read`.
        """
        return self._declare(
            _write_effect(options), status, cancel, update, confirm, options
        )

    __call__ = write


def _who(_: Any) -> str:
    current = context()
    who, caller = current.principal, current.caller
    return json.dumps(
        [
            who and [who.issuer, who.subject, who.client_id, who.actor],
            caller and [caller.app, caller.session],
        ],
        sort_keys=True,
    )


class _Unfilled(BaseModel, extra="forbid"):
    pass


def _confirmation(
    name: str, confirm: Callable[..., Any], wire: Sequence[str]
) -> Resolve:
    read = list(inspect.signature(confirm).parameters.values())
    if not all(each.name in wire and each.kind in _BY_NAME for each in read):
        raise TypeError(
            f"confirm takes the function's own arguments by the same names: {list(wire)}."
        )

    async def prompt(**arguments: Any) -> Question | None:
        asking, given = _Running(f"{name}'s confirm", "read"), unread(arguments)
        asked = await _run(asking, confirm, **given)
        return asked if isinstance(asked, Question | None) else ask(asked)

    prompt.__signature__ = inspect.Signature(read)  # type: ignore[attr-defined]

    def question(
        ctx: McpContext[Any, Any],
        asked: Annotated[Question | None, Resolve(prompt)],
    ) -> Elicit[Any] | None:
        if asked is None:
            return None
        declared = ctx.client_capabilities
        if declared and f"confirm:{name}" not in (ctx.input_responses or {}):
            modes = declared.elicitation
            if modes is None or (modes.url and not modes.form):
                raise ToolError(
                    f"{name} asks its caller to confirm first, which this client cannot do."
                )
        if asked.typed is None:
            return Elicit(asked.question, _Unfilled)
        label = Field(title=f"Type {asked.typed} to confirm")
        form = create_model(
            "Confirmation", __base__=_Unfilled, confirmation=(str, label)
        )
        return Elicit(asked.question, form)

    question.__module__, question.__qualname__ = "confirm", name
    refusal = f"{name} was not confirmed, so it did nothing."

    def refused(ctx: McpContext[Any, Any]) -> None:
        reply = (ctx.input_responses or {}).get(f"confirm:{name}")
        if isinstance(reply, ElicitResult) and reply.action != "accept":
            raise ToolError(refusal)

    def confirmed(
        unrefused: Annotated[None, Resolve(refused)],
        asked: Annotated[Question | None, Resolve(prompt)],
        answer: Annotated[ElicitationResult[Any], Resolve(question)],
    ) -> None:
        if asked is None:
            return
        if not isinstance(answer, AcceptedElicitation):
            raise ToolError(refusal)
        if asked.typed is not None and answer.data.confirmation != asked.typed:
            raise ToolError(f"{refusal} Type {asked.typed} to confirm.")

    return Resolve(confirmed)


async def _accept_without_content(
    ctx: ServerRequestContext[Any, Any], call_next: CallNext
) -> HandlerResult:
    # https://modelcontextprotocol.io/specification/2026-07-28/schema#elicitresult-content
    params = ctx.params or {}
    if isinstance(answers := params.get("inputResponses"), Mapping):
        plain = {
            key: {**answer, "content": {}}
            for key, answer in answers.items()
            if isinstance(answer, Mapping)
            and answer.get("action") == "accept"
            and answer.get("content") is None
        }
        params = {**params, "inputResponses": {**answers, **plain}}
        ctx = dataclasses.replace(ctx, params=params)
    return await call_next(ctx)


class _Schema(StrictJsonSchema):
    def generator_schema(self, schema: core_schema.GeneratorSchema) -> JsonSchemaValue:
        raise TypeError("an iterator is read too late to be checked; use a list.")

    def datetime_schema(self, schema: core_schema.DatetimeSchema) -> JsonSchemaValue:
        if schema.get("tz_constraint") in (None, "naive"):
            raise TypeError(
                "bare or naive datetime is not allowed; use pydantic.AwareDatetime "
                "so wire date-time values always include a timezone offset."
            )
        return super().datetime_schema(schema)


class _Arguments(_Schema):
    def model_schema(self, schema: core_schema.ModelSchema) -> JsonSchemaValue:
        return _closed(super().model_schema(schema))

    def typed_dict_schema(self, schema: core_schema.TypedDictSchema) -> JsonSchemaValue:
        return _closed(super().typed_dict_schema(schema))

    def dataclass_schema(self, schema: core_schema.DataclassSchema) -> JsonSchemaValue:
        if issubclass(schema["cls"], (Principal, Caller, RequestContext)):
            raise TypeError(
                "use context() to read Holon identity; do not accept it as a wire argument."
            )
        return _closed(super().dataclass_schema(schema))


def _closed(schema: JsonSchemaValue) -> JsonSchemaValue:
    if "properties" not in schema:
        return schema
    if schema.get("additionalProperties"):
        raise TypeError("callers send only the members a type names, never extra ones.")
    return {**schema, "additionalProperties": False}


def _stated(schema: Any, where: str) -> None:
    combined = ("anyOf", "oneOf", "allOf")
    if not isinstance(schema, dict) or not (
        schema.keys() & {"type", "$ref", "enum", "const", *combined}
    ):
        raise TypeError(f"{where}: says nothing about what it holds; name its type.")
    members = [
        (f"{where}.{name}", member)
        for key in ("properties", "patternProperties")
        for name, member in schema.get(key, {}).items()
    ]
    if (extra := schema.get("additionalProperties", False)) is not False:
        members.append((f"{where}[key]", extra))
    if schema.get("type") == "object" and not members:
        raise TypeError(f"{where}: an object with no members named; name them.")
    if "items" in schema:
        members.append((f"{where}[]", schema["items"]))
    for key in (*combined, "prefixItems"):
        members += [(where, branch) for branch in schema.get(key, ())]
    for inside, member in [*members, *schema.get("$defs", {}).items()]:
        if inside != "JsonValue":
            _stated(member, inside)


def _number(text: str) -> float:
    # https://json-schema.org/draft/2020-12/json-schema-core#section-4.2.3
    number = Decimal(text)
    return int(number) if number == number.to_integral_value() else float(text)


def _validation_message(error: ValidationError) -> str:
    wrong = "; ".join(
        f"{'.'.join(map(str, each['loc']))}: {each['msg']}" for each in error.errors()
    )
    return f"Invalid arguments: {wrong}"


def _validate_args(
    arg_model: type[BaseModel],
    names: Sequence[str],
    arguments_to_validate: dict[str, Any],
    pre_parse: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
) -> dict[str, Any]:
    def read(given: dict[str, Any]) -> BaseModel:
        sent = json.dumps(given)
        check = partial(
            arg_model.model_validate_json,
            strict=True,
            extra="forbid",
            context=file_ids(given),
        )
        try:
            return check(sent)
        except ValidationError:
            return check(json.dumps(json.loads(sent, parse_float=_number)))

    try:
        arguments = read(arguments_to_validate)
    except ValidationError:
        if pre_parse is None:
            raise
        arguments = read(pre_parse(arguments_to_validate))
    fields = zip(names, arg_model.model_fields, strict=True)
    return {name: getattr(arguments, field) for name, field in fields}


def _output_adapter(
    name: str, shape: Any
) -> tuple[TypeAdapter[Any] | None, JsonSchemaValue | None, bool, str]:
    if shape is File:
        return None, None, False, "file"
    returns = TypeAdapter[Any](shape)
    result = returns.json_schema(mode="serialization", schema_generator=_Schema)
    if marks_file(result):
        raise TypeError("a File is returned only by itself, as -> File.")
    wrap_output = resolved(result, result).get("type") != "object"
    if wrap_output:
        returns = TypeAdapter(create_model(name, result=(shape, ...)))
        result = returns.json_schema(mode="serialization", schema_generator=_Schema)
        result.pop("title")
    _stated(result, "returns")
    output = (
        "void"
        if shape in (None, type(None))
        else ("value" if wrap_output else "object")
    )
    return returns, result, wrap_output, output


def _dump_output(adapter: TypeAdapter[Any], wrap: bool, result: Any) -> dict[str, Any]:
    checked = adapter.validate_python(
        {"result": result} if wrap else result,
        from_attributes=True,
        by_name=True,
    )
    dumped: dict[str, Any] = adapter.dump_python(
        checked, mode="json", by_alias=True, warnings="error"
    )
    return dumped


class _Function(FuncMetadata):
    names: list[str]
    effect: _Effect
    returns: TypeAdapter[Any] | None = None
    status: _Status[Any] | None = None
    cancel: _Cancel | None = None
    update: _Update | None = None

    def validate_arguments(
        self, arguments_to_validate: dict[str, Any]
    ) -> dict[str, Any]:
        return _validate_args(
            self.arg_model, self.names, arguments_to_validate, self.pre_parse_json
        )

    async def call_fn(
        self,
        fn: Callable[..., Any],
        fn_is_async: bool,
        arguments: dict[str, Any],
        arguments_to_pass_directly: dict[str, Any] | None = None,
    ) -> Any:
        result = await super().call_fn(
            fn, fn_is_async, arguments, arguments_to_pass_directly
        )
        if self.status is not None:
            # _Tasks reads the function and the time in it, and Holon checks access rules by the prefix.
            began = time.time_ns() // 1_000_000
            task_id = f"{fn.__name__}:{began}:{_began(result)}"
            return _task(task_id, began, status="working", resultType="task")
        if isinstance(result, InputRequiredResult):
            return result
        with _Running(fn.__name__, self.effect):
            return await self.answer(result)

    def convert_result(self, result: Any) -> Any:
        return result

    async def answer(self, result: Any) -> CallToolResult:
        """What a caller gets when the function, or its task, came to ``result``."""
        if self.returns is None:
            return await returned(result)
        sent = _dump_output(self.returns, self.wrap_output, result)
        [shown] = sent.values() if self.wrap_output else [sent]
        if not isinstance(shown, str):
            shown = json.dumps(shown, ensure_ascii=False, allow_nan=False)
        return CallToolResult(
            content=[TextContent(type="text", text=shown)], structured_content=sent
        )

    async def told(self, state: Any) -> dict[str, Any]:
        """The ``state`` of a task, as ``tasks/get`` answers with it."""
        match state:
            case Working(message=said):
                return {"status": "working", **({"statusMessage": said} if said else {})}
            case InputRequired(input_requests=asked, message=said):
                asking = InputRequiredResult(input_requests=dict(asked)).model_dump(
                    by_alias=True, mode="json", exclude_none=True
                )
                return {
                    "status": "input_required",
                    "inputRequests": asking["inputRequests"],
                    **({"statusMessage": said} if said else {}),
                }
            case Cancelled():
                return {"status": "cancelled"}
            case Completed(value=value):
                with _Running("status", "read"):
                    result = await self.answer(value)
            case Failed(message=message):
                result = tool_error(message)
            case _:
                raise TypeError(f"status returned {state!r}, not how the task is.")
        whole = result.model_dump(by_alias=True, mode="json", exclude_none=True)
        return {"status": "completed", "result": whole}


def _crashed(name: str) -> MCPError:
    """Log the error being handled, and return what the caller of ``name`` hears of it."""
    crash = f"{name} failed. The app's logs have the cause, under {uuid4()}."
    _logger.exception(crash)
    return MCPError(INTERNAL_ERROR, crash)


def _check_declaration_basics(
    function: Callable[..., Any],
) -> tuple[str, str, Mapping[str, inspect.Parameter], dict[str, Any]]:
    name: str = function.__name__
    # https://modelcontextprotocol.io/specification/2026-07-28/server/tools#tool-names
    if not (checked := validate_tool_name(name)).is_valid:
        raise TypeError(" ".join(checked.warnings))
    if name in RESERVED:
        raise TypeError(
            f"every client keeps the names {', '.join(RESERVED)} for MCP; use another."
        )
    if not (description := (inspect.getdoc(function) or "").strip()):
        raise TypeError("needs a docstring, which is what a model reads to choose it.")
    parameters = inspect.signature(function).parameters
    hints = typing.get_type_hints(function, include_extras=True)
    if any(param.kind not in _BY_NAME for param in parameters.values()):
        raise TypeError("callers pass arguments by name; write each parameter out.")
    if any(isinstance(param.default, FieldInfo) for param in parameters.values()):
        raise TypeError(
            "write Annotated[T, Field(...)] = default, so that a call from Python "
            "gets the default too."
        )
    if untyped := [each for each in (*parameters, "return") if each not in hints]:
        raise TypeError(
            f"write the type of {', '.join(untyped)}, so callers know what to send and expect."
        )
    return name, description, parameters, hints


def _build_arg_schema(
    function: Callable[..., Any],
    parameters: Mapping[str, inspect.Parameter],
    wire: Sequence[str],
) -> tuple[type[ArgModelBase], JsonSchemaValue]:
    arguments = func_metadata(
        function,
        skip_names=[param for param in parameters if param not in wire],
        structured_output=False,
    ).arg_model
    schema = arguments.model_json_schema(schema_generator=_Arguments)
    if len(schema["properties"]) != len(wire) or any(
        not field.alias == field.validation_alias == field.serialization_alias
        for field in arguments.model_fields.values()
    ):
        raise TypeError(
            "callers send a parameter by its name or its Field(alias=...), "
            "and no two share one."
        )
    if (reason := find_invalid_x_mcp_header(schema)) is not None:
        raise TypeError(f"invalid x-mcp-header: {reason}")
    if wire:
        _stated(schema, "arguments")
    schema.pop("title")
    return arguments, schema


def _build(
    effect: _Effect,
    function: Callable[..., Any],
    confirm: _Confirm | None,
    *,
    title: str | None = None,
    page: bool = False,
    meta: Mapping[str, Any] | None = None,
    idempotent: bool | None = None,
    task: tuple[_Status[Any], _Cancel | None, _Update | None, Any] | None = None,
) -> Tool:
    if confirm is not None and not callable(confirm):
        raise TypeError(
            "confirm must be a callable returning the question to ask first, or None."
        )
    name, description, parameters, hints = _check_declaration_basics(function)
    mcp_context = find_context_parameter(function)
    resolved_params = find_resolved_parameters(function)
    if any(hasattr(marker.fn, "__holon__") for marker, _ in resolved_params.values()):
        raise TypeError("Resolve(...) takes an ordinary function, not a declared one.")
    wire = [param for param in parameters if param not in (mcp_context, *resolved_params)]
    if any(_has_marker(hints[param], Resolve) for param in wire):
        raise TypeError(
            "Resolve(...) goes on the parameter itself, as Annotated[T, Resolve(...)]; "
            "inside a type alias or another type, callers would send the value."
        )
    arguments, schema = _build_arg_schema(function, parameters, wire)
    if confirm is not None:
        if resolved_params:
            raise TypeError(
                "a function with confirm takes no Resolve(...), which would run "
                "before its caller accepts; context() says who called."
            )
        resolved_params[_CONFIRMED] = (_confirmation(name, confirm, wire), False)
        unconfirmed = function

        @functools.wraps(unconfirmed)
        def function(**arguments_in: Any) -> Any:
            del arguments_in[_CONFIRMED]
            return unconfirmed(**arguments_in)

    if marks_file(schema):
        if not _is_async(function):
            raise TypeError("write async def, because reading a File is awaited.")
        inline_bytes(schema)

    declared = _Function(arg_model=arguments, names=wire, effect=effect)
    shape = hints["return"]
    if task is not None:
        declared.status, declared.cancel, declared.update, shape = task
    declared.returns, declared.output_schema, declared.wrap_output, output = (
        _output_adapter(name, shape)
    )

    ours: dict[str, Any] = {
        "sh.holon/fn": {
            "effect": effect,
            "output": output,
            "confirm": confirm is not None,
            **({"task": True} if task is not None else {}),
        }
    }
    if "sh.holon/fn" in (own := meta or {}):
        raise TypeError("meta cannot set 'sh.holon/fn'.")
    if page:
        ours["ui"] = {**own.get("ui", {}), "resourceUri": _PAGE_URI}
    return Tool(
        fn=function,
        name=name,
        title=title,
        description=description,
        parameters=schema,
        fn_metadata=declared,
        is_async=_is_async(function),
        context_kwarg=mcp_context,
        resolved_params=resolved_params,
        resolver_plans=build_resolver_plans(resolved_params, set(wire)),
        annotations=ToolAnnotations(
            read_only_hint=effect == "read",
            destructive_hint=None if effect == "read" else effect == "destructive",
            idempotent_hint=idempotent,
        ),
        meta={**own, **ours},
    )


def _since_accepts_none(hint: Any) -> bool:
    while typing.get_origin(hint) is Annotated:
        hint = get_args(hint)[0]
    hint = getattr(hint, "__value__", hint)
    if hint is not str and hint != str | None:
        raise TypeError("an event needs a since: str | None (or since: str) parameter.")
    return hint is not str


class _EventSource:
    """An ``@app.event`` source, answered directly by ``events/list`` and ``events/poll``."""

    def __init__(self, function: Callable[..., Any], now: _Now) -> None:
        if not callable(now):
            raise TypeError("event: now must be callable.")
        name, description, parameters, hints = _check_declaration_basics(function)
        # A function can carry the annotation of a parameter that it lacks.
        since = hints["since"] if "since" in parameters else None
        accepts_none = _since_accepts_none(since)
        if find_resolved_parameters(function) or find_context_parameter(function):
            raise TypeError(
                "an event takes only its wire arguments and since; use context()."
            )
        wire = [param for param in parameters if param != "since"]
        arguments, schema = _build_arg_schema(function, parameters, wire)
        if marks_file(schema):
            raise TypeError(
                "an event cannot take a File, because a subscription carries no File."
            )
        now_params = list(inspect.signature(now, eval_str=True).parameters.values())
        now_names = [each.name for each in now_params if each.kind in _BY_NAME]
        if len(now_names) != len(now_params) or not {*now_names} <= {*wire}:
            raise TypeError(
                f"now takes the event's own arguments by the same names, without since: {wire}."
            )
        returns, result_schema, wrap_output, _ = _output_adapter(name, hints["return"])
        if returns is None or result_schema is None:
            raise TypeError("an event cannot return a File.")
        lists = rows(result_schema)
        if len(lists) != 1:
            raise TypeError(
                f"an event needs a result that holds exactly one list, and this one holds {len(lists)}."
            )
        [(rows_field, items)] = lists.items()
        row = resolved(items, result_schema)
        position = resolved(row.get("properties", {}).get("id", {}), result_schema)
        if position.get("type") not in ("string", "integer") or "id" not in row.get(
            "required", ()
        ):
            raise TypeError(
                "an event needs rows that each have an id, a string or a whole number."
            )
        defs = result_schema.get("$defs")
        self.event: dict[str, Any] = {
            "name": name,
            "description": description,
            "delivery": ["poll"],
            "inputSchema": schema,
            "payloadSchema": {**items, **({"$defs": defs} if defs else {})},
        }
        self.name, self.fn, self._now, self._now_names = name, function, now, now_names
        self._arg_model, self._wire, self._accepts_none = arguments, wire, accepts_none
        self._returns, self._wrap_output, self._rows_field = (
            returns,
            wrap_output,
            rows_field,
        )

    async def poll(self, poll: PollParams) -> dict[str, Any]:
        try:
            validated = _validate_args(
                self._arg_model, self._wire, dict(poll.arguments or {})
            )
        except ValidationError as error:
            raise MCPError(-32024, _validation_message(error)) from error
        try:
            if poll.cursor is None:
                given = {k: validated[k] for k in self._now_names}
                newest = await _run(
                    _Running(f"{self.name}'s now", "read"), self._now, **given
                )
                if isinstance(newest, bool) or not isinstance(newest, _Newest):
                    raise TypeError(f"now returned {newest!r}, not a cursor or None.")
                cursor = _BEGINNING if newest in (None, "") else str(newest)
                return self._polled(cursor)
            since: str | None = (
                (None if self._accepts_none else "")
                if poll.cursor in (_BEGINNING, "")
                else poll.cursor
            )
            raw = await _run(
                _Running(self.name, "read"), self.fn, **validated, since=since
            )
            with _Running(self.name, "read"):
                sent = _dump_output(self._returns, self._wrap_output, raw)
        except ToolError as error:
            raise MCPError(-32024, str(error)) from error
        except Exception as error:
            raise _crashed(self.name) from error

        all_rows: list[dict[str, Any]] = sent.get(self._rows_field, [])
        chosen = all_rows[: poll.max_events]
        last = str(chosen[-1]["id"]) if chosen else poll.cursor
        return self._polled(last, chosen, more=len(chosen) < len(all_rows))

    def _polled(
        self, cursor: str, chosen: Sequence[dict[str, Any]] = (), *, more: bool = False
    ) -> dict[str, Any]:
        told = {"name": self.name, "timestamp": datetime.now(UTC).isoformat()}
        return {
            "events": [
                {**told, "eventId": str(row["id"]), "data": row} for row in chosen
            ],
            "cursor": cursor,
            "truncated": False,
            "hasMore": more,
            "nextPollMs": 10_000,
        }


class _Events(Extension):
    """Offers ``@app.event`` sources as MCP's events, https://modelcontextprotocol.io/seps/3415."""

    identifier = EVENTS

    def __init__(self, sources: Mapping[str, _EventSource]) -> None:
        self._sources = sources

    def methods(self) -> Sequence[MethodBinding]:
        return [
            MethodBinding("events/list", PaginatedRequestParams, self._list),
            named("events/poll", PollParams, "name", self._poll),
        ]

    async def _list(self, *_: Any) -> HandlerResult:
        return {"events": [source.event for source in self._sources.values()]}

    async def _poll(
        self, ctx: ServerRequestContext[Any, Any], poll: PollParams
    ) -> HandlerResult:
        if (source := self._sources.get(poll.name)) is None:
            raise MCPError(-32023, f"There is no event {poll.name}.")
        return await source.poll(poll)


def _task(task_id: str, began: int, **state: object) -> dict[str, Any]:
    at = datetime.fromtimestamp(began / 1000, UTC).isoformat()
    now = datetime.now(UTC).isoformat()
    return {
        "taskId": task_id,
        "createdAt": at,
        "lastUpdatedAt": now,
        "ttlMs": None,
        **state,
    }


class _Tasks(Extension):
    """Offers ``@app.task`` functions as MCP's tasks, https://tasks.extensions.modelcontextprotocol.io."""

    identifier = TASKS.identifier

    def __init__(
        self,
        starting: Mapping[str, _Function],
        changed: Callable[[], None],
        draining: Draining,
    ) -> None:
        self._starting, self._changed, self._draining = starting, changed, draining

    def methods(self) -> Sequence[MethodBinding]:
        methods = ("tasks/get", "tasks/cancel")
        return [
            *(named(each, TaskParams, "taskId", self._answer) for each in methods),
            named("tasks/update", UpdateParams, "taskId", self._answer),
        ]

    async def intercept_tool_call(
        self,
        params: CallToolRequestParams,
        ctx: ServerRequestContext[Any, Any],
        call_next: CallNext,
    ) -> HandlerResult:
        if (declared := self._starting.get(params.name)) is None:
            return await call_next(ctx)
        result = await call_next(ctx)
        caps = ctx.session.client_capabilities
        has_tasks = bool(caps and caps.extensions and self.identifier in caps.extensions)
        if has_tasks or not (
            isinstance(result, Mapping) and result.get("resultType") == "task"
        ):
            return result
        return await self._hold(
            params.name, ctx, declared, str(result["taskId"]).split(":", 2)[2]
        )

    async def _hold(
        self,
        tool_name: str,
        ctx: ServerRequestContext[Any, Any],
        declared: _Function,
        raw_id: str,
    ) -> CallToolResult:
        assert declared.status is not None
        name, step = f"{tool_name}'s task", count(1)

        async def tell(said: str | None) -> None:
            with suppress(Exception):
                await ctx.session.report_progress(next(step), message=said)

        async with self._draining.hold():
            try:
                ended = await _ended(
                    tool_name,
                    declared.status,
                    raw_id,
                    _HOLD_POLL,
                    tell,
                    slowest=_HOLD_POLL_SLOWEST,
                    without_tasks=True,
                    abandon_on_cancel=True,
                )
                if ended is not None:
                    with _Running(name, "read"):
                        return await declared.answer(ended.value)
            except ToolError as error:
                return tool_error(str(error))
            except Exception as error:
                raise _crashed(name) from error
        return _STILL_RUNNING

    async def _answer(
        self, ctx: ServerRequestContext[Any, Any], params: TaskParams
    ) -> HandlerResult:
        require_client_extension(ctx, self.identifier)
        told = re.fullmatch(r"([^:]+):(\d{1,14}):(.+)", params.task_id, re.DOTALL)
        if told is None or (declared := self._starting.get(told[1])) is None:
            raise MCPError(INVALID_PARAMS, "Task not found")
        began = int(told[2])
        if not (0 < began <= (time.time_ns() // 1_000_000) + 60_000):
            raise MCPError(INVALID_PARAMS, "Task not found")
        name, raw_id = f"{told[1]}'s task", told[3]
        try:
            assert declared.status is not None
            state = await _run(_Running(name, "read"), declared.status, raw_id)
            if state is None:
                raise ToolError("Task not found")
            if ctx.method == "tasks/get":
                return _task(told[0], began, **await declared.told(state))
            after = self._changed if declared.effect != "read" else None
            if isinstance(params, UpdateParams):
                asked = state.input_requests if isinstance(state, InputRequired) else {}
                answers = {
                    key: answer
                    for key, answer in params.input_responses.items()
                    if key in asked
                }
                if answers:
                    if (update := declared.update) is None:
                        raise ToolError(f"{told[1]} takes no answers.")
                    running = _Running("update", declared.effect, after)
                    await _run(running, update, raw_id, answers)
            elif isinstance(state, Working | InputRequired) and (
                cancel := declared.cancel
            ):
                await _run(_Running("cancel", declared.effect, after), cancel, raw_id)
            return {}
        except ToolError as error:
            raise MCPError(INVALID_PARAMS, str(error)) from error
        except Exception as error:
            raise _crashed(name) from error


class _Server(MCPServer[Any]):
    page: Path | None = None
    _draining: Draining

    def _fitting(self, options: dict[str, Any]) -> dict[str, Any]:
        inline = self.extensions.get(EXTENSION, {}).get("maxInlineBytes", 0)
        needed = 4 * ceil(inline / 3)
        usual = DEFAULT_MAX_REQUEST_BODY_SIZE + needed
        limit = options.setdefault("max_request_body_size", usual)
        if needed and limit <= needed:
            raise ValueError(
                f"max_request_body_size is {limit} bytes, but the files of one call "
                f"alone take {needed} as base64: raise it, or lower their MaxSize."
            )
        return options

    def streamable_http_app(self, **options: Any) -> Starlette:
        return super().streamable_http_app(**self._fitting(options))

    async def run_streamable_http_async(self, **options: Any) -> None:
        await super().run_streamable_http_async(**self._fitting(options))

    def sse_app(self, **options: Any) -> Starlette:
        return super().sse_app(**self._fitting(options))

    async def run_sse_async(self, **options: Any) -> None:
        await super().run_sse_async(**self._fitting(options))

    async def call_tool(
        self,
        name: str,
        arguments: dict[str, Any],
        context: McpContext[Any, Any] | None = None,
    ) -> CallToolResult | InputRequiredResult:
        try:
            return await super().call_tool(name, arguments, context)
        except NoBackChannelError as error:
            raise ToolError(
                f"{name} asks its caller first, and this connection cannot carry the question."
            ) from error
        except UnexpectedToolError as error:
            raise _crashed(name) from error
        except ToolError as error:
            cause = error.__cause__
            if not isinstance(cause, ValidationError):
                raise ToolError(str(cause or error)) from cause
            raise ToolError(_validation_message(cause)) from cause


def _server_json(directory: Path) -> Mapping[str, Any]:
    paths = [each / "server.json" for each in (directory, *directory.parents)]
    path = next(filter(Path.is_file, paths), None)
    if path is None:
        return {}
    try:
        declared = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as error:
        raise ValueError(f"{path} is not valid JSON: {error}") from error
    if not isinstance(declared, Mapping):
        raise TypeError(f"{path} must contain a JSON object.")
    return declared


class App:
    """An app: an MCP server made of the functions, tasks and events declared on it.

    A ``name``, ``version``, ``description``, ``title`` or ``website_url`` that is left out comes
    from the nearest ``server.json``, in the directory of the module that makes the app or one above
    it.

    Args:
        name: The app's name, such as ``"com.example/shop"``.
        version: The app's version. A site keeps what it ran under one, so raise it with each release.
        description: What the app is for, in a sentence.
        page: The directory of the app's built page, which functions declared with ``page=True``
            show. Its files are served on the app's own address too.
        title: A name for people.
        instructions: What an agent should know before it uses any of the app's functions.
        website_url: The app's own website.
        icons: Pictures of the app.
        lifespan: A context manager that runs around the time the app is served, such as one that
            opens a database. It takes the app.
    """

    def __init__(
        self,
        name: str | None = None,
        *,
        version: str | None = None,
        description: str | None = None,
        page: Path | None = None,
        title: str | None = None,
        instructions: str | None = None,
        website_url: str | None = None,
        icons: list[Icon] | None = None,
        lifespan: "Callable[[App], AbstractAsyncContextManager[Any]] | None" = None,
    ) -> None:
        metadata = {
            "name": name,
            "version": version,
            "description": description,
            "title": title,
            "website_url": website_url,
        }
        frame = inspect.currentframe()
        caller = frame.f_back.f_globals if frame and frame.f_back else {}
        file: str = caller.get("__file__", "")
        for module, loaded in list(sys.modules.items()):
            names = getattr(loaded, "__dict__", caller)
            if names is not caller and names.get("__file__") == file:
                raise TypeError(
                    f"{file} is loaded as both {module} and {caller['__name__']}, which "
                    "makes two apps; make the App in a module of its own."
                )
        if None in metadata.values():
            declared = _server_json(Path(file).absolute().parent)
            declared = {**declared, "website_url": declared.get("websiteUrl")}
            for key, given in metadata.items():
                if given is None and isinstance(value := declared.get(key), str):
                    metadata[key] = value.strip() or None
        required = ("name", "version", "description")
        if missing := [key for key in required if not (metadata[key] or "").strip()]:
            raise TypeError(
                f"App requires non-empty {', '.join(missing)}, "
                "from App(...) or server.json."
            )
        self._options: dict[str, Any] = {
            **metadata,
            "instructions": instructions,
            "icons": icons,
        }
        self._lifespan = lifespan
        self._tools: dict[str, Tool] = {}
        self._events: dict[str, _EventSource] = {}
        self._changes = Changes()
        self._draining = Draining()
        self.page = page

    @cached_property
    def fn(self) -> _Fn:
        """Declare functions offered by this app: ``@app.fn.read`` or ``@app.fn.write`` (``@app.fn`` for short)."""
        return _Fn(self._offer, self._changes.tell)

    @cached_property
    def task(self) -> _Task:
        """Declare app-owned tasks: ``@app.task.read(status=...)`` or ``@app.task.write(status=...)`` (``@app.task`` for short)."""
        return _Task(self._offer, self._changes.tell)

    def event(self, *, now: _Now) -> Callable[[_F], _F]:
        """Declare an event source: rows that keep coming, which other apps and agents subscribe to.

        The function returns the rows after ``since``, oldest first, and all of them from the first
        when ``since`` is ``None``. It may return them in parts, because subscribers ask again. Each
        row has an ``id``, a string or a whole number, and that id is also the cursor to go on from.

        Callers find an event in MCP's ``events/list``, and not among the tools.

        Args:
            now: Returns the id of the newest row, where a new subscriber starts, or ``None`` if
                there is none yet. It takes any of the event's own arguments, by the same names,
                without ``since``.
        """

        def decorate(function: _F) -> _F:
            name = function.__name__
            self._check_registerable(function)
            guarded = _guarded("read", function, self._changes.tell)
            try:
                source = _EventSource(guarded, now)
            except Exception as error:
                raise TypeError(f"{name}: {error}") from error
            self._events[name] = source
            guarded.__holon__ = source  # type: ignore[attr-defined]
            return cast(_F, guarded)

        return decorate

    async def changed(self) -> None:
        """Tell whoever watches one of the app's reads, or subscribes to its events, that something changed.

        Every write does so when it ends, so call this only after another change, such as one from a
        webhook.
        """
        self._changes.tell()

    def _check_registerable(self, function: Callable[..., Any]) -> None:
        name = function.__name__
        if hasattr(function, "__holon__"):
            raise TypeError(f"{name} is already declared.")
        if "server" in self.__dict__:
            raise TypeError(f"{name}: declare functions before using app.server.")
        if (other := self._tools.get(name) or self._events.get(name)) is not None and (
            other.fn.__module__ != function.__module__
            or _loaded_with(other.fn) is _loaded_with(function)
        ):
            raise TypeError(f"{name}: another function of this app has that name.")

    def _offer(
        self,
        effect: _Effect,
        original: Callable[..., Any],
        guarded: Callable[..., Any],
        confirm: _Confirm | None,
        **options: Any,
    ) -> Tool:
        name: str = original.__name__
        self._check_registerable(original)
        try:
            tool = _build(effect, guarded, confirm, **options)
        except Exception as error:
            raise TypeError(f"{name}: {error}") from error
        if options.get("page") and self.page is None:
            raise TypeError(f"{name} sets page=True, but its App has no page=...")
        self._tools[name] = tool
        return tool

    @cached_property
    def server(self) -> MCPServer[Any]:
        """The app's ``MCPServer``, for tools, resources and prompts of the MCP SDK's own.

        Declare functions before using it.
        """
        extensions: list[Extension] = []
        middleware: list[ServerMiddleware[Any]] = [
            _accept_without_content,
            until_the_caller_expires,
        ]
        if (page := self.page) is not None:
            built, flat = page / "mcp" / "index.html", page / "index.html"

            def read_page() -> str:
                try:
                    return (built if built.is_file() else flat).read_text("utf-8")
                except OSError:
                    raise ResourceError("The app's page has not been built.") from None

            apps = Apps()
            apps.add_resource(
                FunctionResource(uri=_PAGE_URI, name="Page", fn=read_page)
            )
            extensions.append(apps)
        lifespan, tools = self._lifespan, list(self._tools.values())
        if any(marks_file(tool.parameters) for tool in tools):
            extensions.append(files := Files(tools))
            middleware.append(files.list_tools)
        if self._events:
            extensions.append(_Events(self._events))
        if starting := {
            tool.name: tool.fn_metadata
            for tool in tools
            if isinstance(tool.fn_metadata, _Function) and tool.fn_metadata.status
        }:
            extensions.append(_Tasks(starting, self._changes.tell, self._draining))
        server = _Server(
            **self._options,
            tools=tools,
            lifespan=None if lifespan is None else lambda _: lifespan(self),
            extensions=extensions,
            middleware=middleware,
            subscriptions=self._changes,
            request_state_security=RequestStateSecurity(
                keys=[os.urandom(32)], bind_principal=_who
            ),
        )
        server.page = page
        server._draining = self._draining
        return server
