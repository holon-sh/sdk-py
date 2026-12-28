"""Typed Holon apps on top of the MCP SDK's ``MCPServer``."""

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
from contextlib import AbstractAsyncContextManager
from contextvars import ContextVar
from datetime import UTC, datetime
from decimal import Decimal
from functools import cached_property, partial
from math import ceil
from pathlib import Path
from typing import (
    Annotated,
    Any,
    Concatenate,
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
from mcp.server.elicitation import render_elicitation_schema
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
    ClientCapabilities,
    ElicitRequest,
    ElicitRequestFormParams,
    ElicitRequestURLParams,
    ElicitResult,
    Icon,
    InputRequiredResult,
    PaginatedRequestParams,
    TextContent,
    ToolAnnotations,
)
from mcp_types.version import MODERN_PROTOCOL_VERSIONS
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
from holon._serving import Changes, named, until_the_caller_expires
from holon._tasks import (
    TASKS,
    Cancelled,
    Completed,
    Failed,
    InputRequired,
    TaskId,
    TaskParams,
    TaskState,
    UpdateParams,
    Working,
)

_PAGE_URI = "ui://page"
_CONFIRMED = "sh.holon/confirmed"
_BEGINNING = "start"
"""The cursor of an event source before its first row. Every other cursor is the ``id`` of a row."""
_logger = logging.getLogger(__name__)
_BY_NAME = (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)

P = ParamSpec("P")
Q = ParamSpec("Q")
Out = TypeVar("Out")
Job = TypeVar("Job")
Made = TypeVar("Made")
_F = TypeVar("_F", bound=Callable[..., Any])
_Nothing = TypeVar("_Nothing", bound=Awaitable[None] | None)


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
        with _Running(name, effect, after, function):
            return finished(await function(*args, **kwargs))

    def ran(*args: Any, **kwargs: Any) -> Any:
        with _Running(name, effect, after, function):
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


class _Fn:
    def __init__(self, offer: Callable[..., Any]) -> None:
        self._offer = offer

    def _declare(
        self, effect: _Effect, confirm: _Confirm | None, options: _Options
    ) -> Callable[[_F], _F]:
        return lambda function: self._offer(effect, function, confirm, **options)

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
) -> tuple[TypeAdapter[Any] | None, JsonSchemaValue | None, bool]:
    if shape is File:
        return None, None, False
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
    return returns, result, wrap_output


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
    job: Any = None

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
        if isinstance(result, InputRequiredResult):
            return result
        if self.job is not None and self.job.get.fn_metadata is self and result is None:
            raise ToolError(f"You have no such {self.job.id}.")
        with _Running(fn.__name__, self.effect):
            answer = await self.answer(result)
        if self.job is not None and (waits := self.job.waits(self.job.state(result))):
            answer.content.append(TextContent(type="text", text=waits))
        return answer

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
    declared.returns, declared.output_schema, declared.wrap_output = _output_adapter(
        name, hints["return"]
    )

    if page:
        meta = meta or {}
        meta = {**meta, "ui": {**meta.get("ui", {}), "resourceUri": _PAGE_URI}}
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
        meta=dict(meta) if meta else None,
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
        returns, result_schema, wrap_output = _output_adapter(name, hints["return"])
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


def _of(job: Any, name: str) -> Any:
    return job[name] if isinstance(job, Mapping) else getattr(job, name)


_declined: ContextVar[InputRequired | None] = ContextVar("declined", default=None)


class _NoTask(ToolError):
    pass


class _MovedOn(ToolError):
    """The job is no longer where its caller believed it to be."""


class _Answer:
    """How a person gives the answer that an ``update`` takes as ``name``."""

    def __init__(self, name: str, hint: Any) -> None:
        self.name, takes = name, TypeAdapter[Any](hint)
        self._yes_or_no = takes.json_schema().get("type") == "boolean"
        if not self._yes_or_no:
            try:
                takes.validate_python(None)
            except ValidationError:
                raise TypeError(
                    f"{name} is a bool, or a type or None, which it is when the person declines."
                ) from None
        models = [
            each
            for each in get_args(hint)
            if isinstance(each, type) and issubclass(each, BaseModel)
        ]
        self._whole = bool(models)
        fields: dict[str, Any] = {name: (hint, ...)}
        form = _Unfilled if self._yes_or_no else create_model("Answer", **fields)
        made = render_elicitation_schema(models[0] if models else form)
        self.schema: dict[str, Any] = {
            key: made[key] for key in ("type", "properties", "required") if key in made
        }

    def asks(self, question: str) -> ElicitRequestFormParams:
        return ElicitRequestFormParams(message=question, requested_schema=self.schema)

    def read(self, given: ElicitResult) -> dict[str, Any] | None:
        """The argument that ``given`` makes, or ``None`` if nobody answered."""
        if given.action == "cancel":
            return None
        if self._yes_or_no:
            return {self.name: given.action == "accept"}
        if given.action == "decline":
            return {self.name: None}
        content = given.content or {}
        value = content if self._whole else content.get(self.name)
        return {} if value is None else {self.name: value}


class _Job:
    """A kind of job: the read that finds one by its id, and the functions that belong to its tasks."""

    def __init__(self, get: Tool, id: str) -> None:
        self.get, self.id = get, id
        self.starts: dict[str, _Function] = {}
        self.updates: dict[str, _Answer] = {}
        self.cancel: Tool | None = None
        self.result: Tool | None = None

    def state(self, job: Any) -> TaskState:
        """How ``job`` is, once it is clear who takes the answer if it waits for one."""
        state: TaskState = _of(job, "state")
        if not isinstance(
            state, Working | InputRequired | Completed | Failed | Cancelled
        ):
            raise TypeError(f"The state of a job is {state!r}, not a TaskState.")
        if isinstance(state, InputRequired) and not state.url:
            self.update_for(state)
        elif isinstance(state, InputRequired) and self.cancel is None:
            raise TypeError(
                f"{state.question!r} has a url, and nothing runs when the person says no: the task needs a cancel."
            )
        return state

    def update_for(self, state: InputRequired) -> str:
        """The function that takes the answer to a question."""
        if state.update is None and len(self.updates) == 1:
            return next(iter(self.updates))
        if state.update not in self.updates:
            raise TypeError(
                f"{state.question!r} names {state.update} as its update, and the task has {[*self.updates]}."
            )
        return state.update

    def waits(self, state: TaskState) -> str | None:
        """What a client reads that can't show its person the question."""
        match state:
            case InputRequired(question=question, url=str(url)):
                return f"It waits for a person: {question} They do that at {url}"
            case InputRequired(question=question):
                update = self.update_for(state)
                return f"It waits for a person's answer: {question} Ask them, then call {update}."
        return None

    async def look(self, id: str) -> tuple[Any, TaskState]:
        """The caller's job with an id, and how it is."""
        get, job = self.get, None
        if TaskId(id)._is_for(context().owner):
            running = _Running(get.name, "read")
            job = await _run(running, get.fn, TaskId(id))
        if job is None:
            raise _NoTask(f"You have no such {self.id}.")
        return job, self.state(job)

    async def asked(self, update: str, id: str, question_id: str, question: str) -> Any:
        """The job, if it still waits for ``update`` to take the answer to this question."""
        job, state = await self.look(id)
        if not isinstance(state, InputRequired) or state.url:
            raise _MovedOn("It waits for no answer.")
        asks = (self.update_for(state), state.id, state.question)
        if asks != (update, question_id, question):
            raise _MovedOn(
                f"It asks another question now. Look at it with {self.get.name}."
            )
        return job


def _job_of(tool: Tool | None) -> _Job | None:
    job: _Job | None = getattr(tool and tool.fn_metadata, "job", None)
    return job


class TaskFn(Generic[P, Out, Job]):
    """A function declared with ``app.task``. Calling it calls the function, which returns the job at once.

    The functions that belong to it are declared on it, as ``@run_workflow.update``. Each gets the
    job as ``get`` returned it a moment ago. Another call may have changed it since, so save only
    where its ``state`` is still the same. Callers reach each as a function of its own too, which
    takes the job's id.
    """

    __name__: str
    __holon__: Tool

    def __init__(
        self,
        offer: Callable[..., Any],
        tools: Mapping[str, Tool],
        start: Callable[P, Out],
        get: Callable[..., Any],
    ) -> None:
        def declared(function: Callable[..., Any], how: str) -> tuple[Tool, _Function]:
            tool: Tool | None = getattr(function, "__holon__", None)
            made = tool and tool.fn_metadata
            if (
                tool is None
                or tools.get(tool.name) is not tool
                or not isinstance(made, _Function)
            ):
                raise TypeError(f"app.task: {function!r} is not declared with {how}.")
            return tool, made

        tool, starts = declared(start, "app.fn")
        reads, found = declared(get, "app.fn.read")
        name = tool.name
        takes = typing.get_type_hints(get, include_extras=True)
        shape = takes.pop("return")
        if type(None) in get_args(shape):
            shape = typing.Union[  # noqa: UP007
                tuple(each for each in get_args(shape) if each is not type(None))
            ]
        if found.effect != "read" or [*takes.values()] != [TaskId]:
            raise TypeError(f"{name}: get is an app.fn.read that takes only a TaskId.")
        [id] = takes
        made = typing.get_type_hints(start, include_extras=True)["return"]
        held = typing.get_type_hints(shape, include_extras=True)
        if made != shape or (held.get(id), held.get("state")) != (TaskId, TaskState):
            raise TypeError(
                f"{name} and {reads.name} return the same type, with {id}: TaskId and state: TaskState."
            )
        functools.update_wrapper(self, start)
        self._offer, self._start = offer, start
        self._effect = starts.effect
        self._job: _Job = found.job or _Job(reads, id)
        self._job.starts[name] = starts
        starts.job = found.job = self._job
        found.returns, found.output_schema, found.wrap_output = _output_adapter(
            reads.name, shape
        )
        described = found.output_schema or {}
        if not {id, "state"} <= {*resolved(described, described)["properties"]}:
            raise TypeError(f"{name}: {id} and state keep their names in JSON.")
        inspect.unwrap(get)._reads_jobs = True

    def __call__(self, /, *args: P.args, **kwargs: P.kwargs) -> Out:
        return self._start(*args, **kwargs)

    def _add(
        self,
        function: Callable[..., Any],
        effect: _Effect,
        returns: Any,
        run: Callable[..., Awaitable[Any]],
        *takes: inspect.Parameter,
    ) -> Tool:
        """Offer ``run`` under the name and docstring of ``function``. It takes the id of a job, and ``takes``."""
        by_name = inspect.Parameter.KEYWORD_ONLY
        params = [
            inspect.Parameter(self._job.id, by_name, annotation=TaskId),
            *(each.replace(kind=by_name) for each in takes),
        ]

        async def called(**given: Any) -> Any:
            return await run(given.pop(self._job.id), **given)

        functools.update_wrapper(called, function)
        called.__annotations__ = {each.name: each.annotation for each in params}
        called.__annotations__["return"] = returns
        called.__signature__ = inspect.Signature(params, return_annotation=returns)  # type: ignore[attr-defined]
        tool: Tool = self._offer(effect, called, None).__holon__
        return tool

    def _takes(
        self, function: Callable[..., Any], only: str, count: int = 0
    ) -> list[inspect.Parameter]:
        """What ``function`` takes beside the job."""
        params = [*inspect.signature(function, eval_str=True).parameters.values()][1:]
        if len(params) != count:
            raise TypeError(f"{function.__name__} takes {only}.")
        return params

    def _changes(self, function: Callable[..., Any]) -> None:
        hints = typing.get_type_hints(function)
        if hints.get("return", type(None)) is not type(None):
            raise TypeError(
                f"{function.__name__} returns None: callers look at the job with {self._job.get.name}."
            )

    @property
    def _taken(self) -> str:
        return f"Taken. Look at how it goes on with {self._job.get.name}."

    def update(
        self, function: Callable[Concatenate[Job, Q], _Nothing], /
    ) -> Callable[Concatenate[Job, Q], _Nothing]:
        """Declare the function that saves a person's answer to :class:`~holon.app.InputRequired`.

        It takes the job and one more argument, the answer: a ``bool``, or a type or ``None``, which
        it is when the person declines. Where the client can show a form, the person fills in the
        answer, and the agent can't. A task may have several, for questions of several kinds.
        """
        name, job = function.__name__, self._job
        [takes] = self._takes(function, "the job and one answer, as ship: bool", 1)
        self._changes(function)
        if takes.name in (job.id, "question_id", "question") or (
            takes.default is not takes.empty
        ):
            raise TypeError(
                f"{name}: {takes.name} needs another name, or no default, which nobody answered."
            )
        try:
            answer = _Answer(takes.name, takes.annotation)
        except TypeError as error:
            raise TypeError(f"{name}: {error}") from error

        async def run(
            id: TaskId, /, question_id: str, question: str, **given: Any
        ) -> str:
            asked = await job.asked(name, id, question_id, question)
            await _run(_Running(name, self._effect), function, asked, **given)
            return self._taken

        about = {
            "question_id": "The id of the question, from the job's state.",
            "question": "The question, word for word. A person answers it, not you.",
        }
        asks = [
            takes.replace(name=each, annotation=Annotated[str, Field(description=told)])
            for each, told in about.items()
        ]
        tool = self._add(function, self._effect, str, run, *asks, takes)
        [*_, answer.name] = tool.parameters["properties"]
        job.updates[name] = answer
        return function

    def cancel(
        self, function: Callable[[Job], _Nothing], /
    ) -> Callable[[Job], _Nothing]:
        """Declare the function that stops the work of a job. It runs only for a job that has not ended."""
        name, job = function.__name__, self._job
        self._takes(function, "only the job")
        self._changes(function)
        if job.cancel is not None:
            raise TypeError(f"{name}: the task has a cancel, {job.cancel.name}.")

        async def run(id: TaskId) -> str:
            held, state = await job.look(id)
            if not isinstance(state, Working | InputRequired):
                raise _MovedOn("It has already ended.")
            if (declined := _declined.get()) and state != declined:
                raise _MovedOn("It waits for no answer.")
            await _run(_Running(name, self._effect), function, held)
            return self._taken

        job.cancel = self._add(function, self._effect, str, run)
        return function

    def result(self, function: Callable[[Job], Made], /) -> Callable[[Job], Made]:
        """Declare the function that returns what a completed job made, where that is not the job itself."""
        name, job = function.__name__, self._job
        self._takes(function, "only the job")
        returns = typing.get_type_hints(function, include_extras=True)["return"]
        if job.result is not None:
            raise TypeError(f"{name}: the task has a result, {job.result.name}.")

        async def run(id: TaskId) -> Any:
            held, state = await job.look(id)
            match state:
                case Completed():
                    return await _run(_Running(name, "read"), function, held)
                case Working(message=said):
                    raise ToolError(
                        f"It is still running{f': {said}' if said else '.'}"
                    )
                case Failed(message=said):
                    raise ToolError(said)
                case Cancelled():
                    raise ToolError("It was cancelled.")
            raise ToolError(job.waits(state) or "")

        job.result = self._add(function, "read", returns, run)
        return function


class _TaskDecorator(Protocol[Job]):
    @overload
    def __call__(
        self, start: Callable[P, Awaitable[Job]], /
    ) -> TaskFn[P, Awaitable[Job], Job]: ...
    @overload
    def __call__(self, start: Callable[P, Job], /) -> TaskFn[P, Job, Job]: ...


class _Tasks(Extension):
    """Offers ``app.task`` functions as MCP's tasks, https://tasks.extensions.modelcontextprotocol.io."""

    identifier = TASKS.identifier
    call: Callable[[str, dict[str, Any]], Awaitable[Any]]

    def __init__(self, jobs: Sequence[_Job]) -> None:
        self._starts = {name: job for job in jobs for name in job.starts}
        self._updates = {name: job for job in jobs for name in job.updates}

    def methods(self) -> Sequence[MethodBinding]:
        methods = ("tasks/get", "tasks/cancel")
        return [
            *(named(each, TaskParams, "taskId", self._answer) for each in methods),
            named("tasks/update", UpdateParams, "taskId", self._answer),
        ]

    def _has(self, ctx: ServerRequestContext[Any, Any]) -> bool:
        tasks = ClientCapabilities(extensions={self.identifier: {}})
        return ctx.session.check_client_capability(tasks)

    def _shows(self, ctx: ServerRequestContext[Any, Any], mode: str) -> bool:
        """Whether the client can show its person a form, or open a url for them."""
        declared = ctx.session.client_capabilities
        modes = declared and declared.elicitation
        if not modes:
            return False
        return bool(modes.url if mode == "url" else modes.form or not modes.url)

    async def fit(
        self, ctx: ServerRequestContext[Any, Any], call_next: CallNext
    ) -> HandlerResult:
        """Has the person answer in place of the agent, and lists each function as this client gets it."""
        asks = self._shows(ctx, "form") and (
            ctx.protocol_version in MODERN_PROTOCOL_VERSIONS
            or ctx.session.can_send_request
        )
        name = str((ctx.params or {}).get("name"))
        if ctx.method == "tools/call" and asks and (job := self._updates.get(name)):
            return await self._ask(ctx, call_next, name, job)
        result = await call_next(ctx)
        if ctx.method != "tools/list" or not isinstance(result, dict):
            return result

        def listed(tool: dict[str, Any]) -> dict[str, Any]:
            name = tool["name"]
            if asks and (job := self._updates.get(name)):
                takes, answer = tool["inputSchema"], job.updates[name].name
                left = {**takes["properties"]}
                del left[answer]
                left = {**takes, "properties": left, "required": [*left]}
                return {**tool, "inputSchema": left}
            job = self._starts.get(name)
            if job is None or job.result is None or not self._has(ctx):
                return tool
            tool = {key: tool[key] for key in tool if key != "outputSchema"}
            made = job.result.output_schema
            return {**tool, "outputSchema": made} if made else tool

        return {**result, "tools": [listed(tool) for tool in result["tools"]]}

    async def _ask(
        self,
        ctx: ServerRequestContext[Any, Any],
        call_next: CallNext,
        name: str,
        job: _Job,
    ) -> HandlerResult:
        params, answer = ctx.params or {}, job.updates[name]
        arguments = {**(params.get("arguments") or {})}
        arguments.pop(answer.name, None)
        match arguments:
            case {
                job.id: str(id),
                "question_id": str(asked),
                "question": str(question),
            }:
                given = (params.get("inputResponses") or {}).get(asked)
                if given is None:
                    try:
                        await job.asked(name, id, asked, question)
                    except ToolError as error:
                        return tool_error(str(error))
                    except Exception as error:
                        raise _crashed(name) from error
                    if ctx.protocol_version in MODERN_PROTOCOL_VERSIONS:
                        request = ElicitRequest(params=answer.asks(question))
                        return InputRequiredResult(input_requests={asked: request})
                    given = await ctx.session.elicit_form(
                        question, answer.schema, ctx.request_id
                    )
                answered = answer.read(ElicitResult.model_validate(given))
                if answered is None:
                    return tool_error("Nobody answered, so it still waits.")
                arguments |= answered
        params = {**params, "arguments": arguments}
        return await call_next(dataclasses.replace(ctx, params=params))

    async def intercept_tool_call(
        self,
        params: CallToolRequestParams,
        ctx: ServerRequestContext[Any, Any],
        call_next: CallNext,
    ) -> HandlerResult:
        result, job = await call_next(ctx), self._starts.get(params.name)
        if (
            job is None
            or not isinstance(result, CallToolResult)
            or result.is_error
            or not self._has(ctx)
        ):
            return result
        id = (result.structured_content or {})[job.id]
        try:
            await job.look(id)
        except Exception as error:
            raise _crashed(params.name) from error
        # _answer reads the function and the time in it, and Holon checks access rules by the prefix.
        began = time.time_ns() // 1_000_000
        task_id = f"{params.name}:{began}:{id}"
        return _task(task_id, began, status="working", resultType="task")

    async def _answer(
        self, ctx: ServerRequestContext[Any, Any], params: TaskParams
    ) -> HandlerResult:
        require_client_extension(ctx, self.identifier)
        told = re.fullmatch(r"([^:]+):(\d{1,14}):(.+)", params.task_id, re.DOTALL)
        if told is None or (job := self._starts.get(told[1])) is None:
            raise MCPError(INVALID_PARAMS, "Task not found")
        began, id = int(told[2]), told[3]
        if not (0 < began <= (time.time_ns() // 1_000_000) + 60_000):
            raise MCPError(INVALID_PARAMS, "Task not found")
        try:
            held, state = await job.look(id)
            if ctx.method == "tasks/get":
                now = await self._state(ctx, told[1], id, held, state)
                return _task(told[0], began, **now)
            if not isinstance(params, UpdateParams):
                if job.cancel is not None:
                    await self.call(job.cancel.name, {job.id: id})
            elif isinstance(state, InputRequired) and isinstance(
                given := params.input_responses.get(state._key()), ElicitResult
            ):
                await self._update(job, id, state, given)
            return {}
        except ToolError as error:
            match error.__cause__ or error:
                case _MovedOn():
                    return {}
                case _NoTask():
                    raise MCPError(INVALID_PARAMS, "Task not found") from error
            raise MCPError(INVALID_PARAMS, str(error)) from error
        except MCPError:
            raise
        except Exception as error:
            raise _crashed(f"{told[1]}'s task") from error

    async def _update(
        self, job: _Job, id: str, state: InputRequired, given: ElicitResult
    ) -> None:
        if state.url:
            if given.action == "decline" and job.cancel is not None:
                _declined.set(state)
                await self.call(job.cancel.name, {job.id: id})
            return
        update = job.update_for(state)
        if (answer := job.updates[update].read(given)) is not None:
            asked = {job.id: id, "question_id": state.id, "question": state.question}
            await self.call(update, {**asked, **answer})

    async def _state(
        self,
        ctx: ServerRequestContext[Any, Any],
        start: str,
        id: str,
        held: Any,
        state: TaskState,
    ) -> dict[str, Any]:
        """How a task is, as ``tasks/get`` answers with it."""
        job = self._starts[start]
        match state:
            case Working(message=said):
                return {
                    "status": "working",
                    **({"statusMessage": said} if said else {}),
                }
            case InputRequired(question=question, url=url):
                if not self._shows(ctx, "url" if url else "form"):
                    return {"status": "working", "statusMessage": job.waits(state)}
                asks: ElicitRequestURLParams | ElicitRequestFormParams
                if url:
                    asks = ElicitRequestURLParams(message=question, url=url)
                else:
                    asks = job.updates[job.update_for(state)].asks(question)
                return {
                    "status": "input_required",
                    "inputRequests": {state._key(): ElicitRequest(params=asks)},
                    "statusMessage": question,
                }
            case Cancelled():
                return {"status": "cancelled"}
            case Failed(message=said):
                result = tool_error(said)
            case Completed() if job.result is None:
                with _Running(job.get.name, "read"):
                    result = await job.starts[start].answer(held)
            case Completed():
                try:
                    result = await self.call(job.result.name, {job.id: id})
                except ToolError as error:
                    result = tool_error(str(error))
        whole = result.model_dump(by_alias=True, mode="json", exclude_none=True)
        return {"status": "completed", "result": whole}


class _Server(MCPServer[Any]):
    page: Path | None = None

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
        self.page = page

    @cached_property
    def fn(self) -> _Fn:
        """Declare functions offered by this app: ``@app.fn.read`` or ``@app.fn.write`` (``@app.fn`` for short)."""
        return _Fn(self._offer)

    @overload
    def task(
        self, *, get: Callable[[TaskId], Awaitable[Job | None]]
    ) -> _TaskDecorator[Job]: ...
    @overload
    def task(self, *, get: Callable[[TaskId], Job | None]) -> _TaskDecorator[Job]: ...
    def task(self, *, get: Callable[[TaskId], Any]) -> Any:
        """Declare a task on the function that starts its work, over its ``@app.fn.read`` or ``@app.fn.write``.

        The function returns the job at once, and the work goes on. A client that knows MCP's tasks
        gets a task, and asks for it, answers it and cancels it with MCP's own calls. Any other
        client gets the job, and does the same through the functions that belong to the task, which
        are ordinary functions of the app.

        Args:
            get: The ``@app.fn.read`` that returns a job by its :class:`TaskId`, or ``None`` when
                there is none. A job has that id, under the same name, and ``state``, a
                :data:`TaskState`. Tasks with the same ``get`` share their ``update``, ``cancel`` and
                ``result``.
        """
        return lambda start: TaskFn(self._offer, self._tools, start, get)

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
        function: Callable[..., Any],
        confirm: _Confirm | None,
        **options: Any,
    ) -> Any:
        """Add a tool, and return what the app's own code calls, which has the tool as ``__holon__``."""
        name: str = function.__name__
        self._check_registerable(function)
        called: Any = _guarded(effect, function, self._changes.tell)
        try:
            tool = _build(effect, called, confirm, **options)
        except Exception as error:
            raise TypeError(f"{name}: {error}") from error
        if options.get("page") and self.page is None:
            raise TypeError(f"{name} sets page=True, but its App has no page=...")
        if confirm is not None:

            @functools.wraps(function)
            def refuse(*_args: Any, **_kwargs: Any) -> NoReturn:
                _refuse(f"{name} asks its caller first, so it runs only as a tool call")

            called = refuse
        called.__holon__ = self._tools[name] = tool
        return called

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
        if jobs := {id(job): job for job in map(_job_of, tools) if job is not None}:
            extensions.append(tasks := _Tasks([*jobs.values()]))
            middleware.append(tasks.fit)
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
        if jobs:
            tasks.call = server.call_tool
        return server
