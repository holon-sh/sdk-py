"""Typed Holon apps on top of the MCP SDK's ``MCPServer``.

Declare functions with ``app.fn``, and test them with ``holon.testing``::

    import asyncio
    from typing import Annotated

    from pydantic import Field
    from typing_extensions import TypedDict

    from holon.app import App, Context, Question, ToolError, ask
    from holon.testing import connect

    app = App("com.example/orders", version="0.1.0", description="Customer orders")

    PRICES = {"tea": 450}
    Item = Annotated[str, Field(description="An item on sale.")]

    class Price(TypedDict):
        cents: int

    @app.fn.read
    def price_of(item: Item) -> Price:
        \"\"\"Look up what an item costs.\"\"\"
        if item not in PRICES:
            raise ToolError(f"{item} is not on sale.")
        return {"cents": PRICES[item]}

    def confirm_remove(ctx: Context, item: str) -> Question:
        if ctx.principal is None:
            raise ToolError("Sign in to change what is on sale.")
        return ask(f"Stop selling {item}?", typed=item)

    @app.fn.write(confirm=confirm_remove)
    def remove(item: Item) -> Price:
        \"\"\"Stop selling an item, and say what it cost.\"\"\"
        return {"cents": PRICES.pop(item)}

    async def sell_and_remove() -> None:
        async with connect(app, principal={"subject": "ada"}) as ada:
            assert await ada.call(price_of, item="tea") == {"cents": 450}
            sure = ada.confirm("Stop selling tea?", typed="tea")
            assert await sure.call(remove, item="tea") == {"cents": 450}

    def test_orders() -> None:
        asyncio.run(sell_and_remove())
"""

import dataclasses
import functools
import inspect
import json
import logging
import operator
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
from contextlib import AbstractAsyncContextManager, asynccontextmanager, contextmanager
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
    Literal,
    NoReturn,
    ParamSpec,
    Protocol,
    TypeAlias,
    TypedDict,
    TypeVar,
    Unpack,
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
    PaginatedRequestParams,
    RequestParams,
    TextContent,
    ToolAnnotations,
)
from pydantic import BaseModel, Field, TypeAdapter, ValidationError, create_model
from pydantic.fields import FieldInfo
from pydantic.json_schema import JsonSchemaValue
from pydantic_core import core_schema
from starlette.applications import Starlette

from holon._events import EVENTS
from holon._generated import RESERVED, resolved, rows
from holon._serving import Changes, named, until_the_caller_expires
from holon._tasks import TASKS, Cancelled, Completed, Failed, TaskParams, Working
from holon.context import (
    Caller,
    Principal,
    RequestContext,
    _check_call,
    _Effect,
    _refuse,
    _Running,
    get_context,
)
from holon.ext.files._file import EXTENSION, File, file_ids, marks_file
from holon.ext.files._server import Files, inline_bytes, returned, unread

__all__ = [
    "App",
    "Cancelled",
    "Completed",
    "Context",
    "Cursor",
    "Failed",
    "Question",
    "ToolError",
    "Working",
    "ask",
    "task",
]

_PAGE_URI = "ui://page"
_CONFIRMED = "sh.holon/confirmed"
_BEGINNING = "start"
"""The cursor of an event source before its first row. Every other cursor is the ``id`` of a row."""
_asks_now: ContextVar[bool] = ContextVar("holon_asks_now", default=False)
_logger = logging.getLogger(__name__)
_BY_NAME = (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)

P = ParamSpec("P")
R = TypeVar("R")
_F = TypeVar("_F", bound=Callable[..., Any])
_Starts = TypeVar("_Starts", bound=Callable[..., str | Awaitable[str]])

Context: TypeAlias = Annotated[RequestContext, Resolve(get_context)]
"""Annotates a first parameter that receives who the call comes from. Callers do not see or fill it."""


class _Position:
    pass


Cursor: TypeAlias = Annotated[str, _Position()]
"""Annotates the parameter ``since: Cursor | None = None``, which takes the ``id`` of the last row its caller has."""


@dataclasses.dataclass(frozen=True)
class Question:
    """The question ``confirm`` asks, and the text its caller has to type to accept it, if any."""

    question: str
    typed: str | None = None

    def __post_init__(self) -> None:
        said = [self.question, *([] if self.typed is None else [self.typed])]
        if not all(isinstance(each, str) and each.strip() for each in said):
            raise ValueError("A question and its typed text must be non-empty strings.")


def ask(question: str, *, typed: str | None = None) -> Question:
    """Ask the caller ``question`` before the function runs. With ``typed``, the caller accepts by typing that text."""
    return Question(question, typed)


_Asked: TypeAlias = str | Question | None
_Confirm: TypeAlias = Callable[
    Concatenate[RequestContext, P], _Asked | Awaitable[_Asked]
]


_Newest: TypeAlias = str | int | None
_Now: TypeAlias = Callable[..., _Newest | Awaitable[_Newest]]
_State: TypeAlias = Working | Completed[Any] | Failed | Cancelled | None
_Get: TypeAlias = Callable[[RequestContext, str], _State | Awaitable[_State]]
_Cancel: TypeAlias = Callable[[RequestContext, str], Awaitable[None] | None]


class _Confirming(Protocol[P]):
    @overload
    def __call__(
        self, function: Callable[Concatenate[RequestContext, P], R], /
    ) -> Callable[Concatenate[RequestContext, P], R]: ...
    @overload
    def __call__(self, function: Callable[P, R], /) -> Callable[P, R]: ...


class _Options(TypedDict, total=False):
    title: str | None
    page: bool
    meta: Mapping[str, Any] | None


class _ReadOptions(_Options, total=False):
    now: _Now | None


class _WriteOptions(_Options, total=False):
    destructive: bool
    idempotent: bool | None


def _is_async(function: Callable[..., Any]) -> bool:
    return inspect.iscoroutinefunction(
        inspect.unwrap(function, stop=inspect.iscoroutinefunction)
    )


@contextmanager
def _telling(effect: _Effect, changed: Callable[[], None]) -> Iterator[None]:
    try:
        yield
    finally:
        if effect != "read":
            changed()


def _guarded(
    effect: _Effect, function: Callable[..., Any], changed: Callable[[], None]
) -> Callable[..., Any]:
    name = function.__name__

    def finished(result: Any) -> Any:
        if isinstance(result, (Iterator, AsyncIterator)):
            _refuse(f"{name} returns an iterator; return a list instead")
        return result

    async def awaited(*args: Any, **kwargs: Any) -> Any:
        with _telling(effect, changed), _Running(name, effect):
            return finished(await function(*args, **kwargs))

    def ran(*args: Any, **kwargs: Any) -> Any:
        with _telling(effect, changed), _Running(name, effect):
            return finished(function(*args, **kwargs))

    run = awaited if _is_async(function) else ran

    kept = (*functools.WRAPPER_ASSIGNMENTS, "__annotations__")

    @functools.wraps(function, assigned=kept)
    def called(*args: Any, **kwargs: Any) -> Any:
        _check_call(effect, name)
        return run(*args, **kwargs)

    return called


def _loaded_with(function: Callable[..., Any]) -> Any:
    return getattr(inspect.unwrap(function), "__globals__", None)


def _has_decorator_above(function: Callable[..., Any]) -> bool:
    # https://docs.python.org/3/reference/datamodel.html#codeobject.co_firstlineno
    caller = inspect.currentframe()
    while caller and caller.f_globals is globals():
        caller = caller.f_back
    code = getattr(inspect.unwrap(function), "__code__", None)
    if not caller or not code or caller.f_code.co_filename != code.co_filename:
        return False
    last = max(line for *_, line in code.co_lines() if line)
    return bool(code.co_firstlineno < caller.f_lineno <= last)


class _Fn:
    def __init__(self, offer: Callable[..., Tool], changed: Callable[[], None]) -> None:
        self._offer = offer
        self._changed = changed

    def _declare(
        self,
        effect: _Effect,
        confirm: Callable[..., Any] | Literal[False],
        options: _Options,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        if confirm is not False and not callable(confirm):
            raise TypeError(
                "write: confirm must be a callable, which returns the question "
                "to ask first, or False."
            )

        def decorate(function: Callable[..., Any]) -> Callable[..., Any]:
            name = function.__name__
            if hasattr(function, "__holon__"):
                raise TypeError(f"{name} is already declared.")

            @functools.wraps(function)
            def refuse(*_args: Any, **_kwargs: Any) -> NoReturn:
                _refuse(f"{name} asks its caller first, so it runs only as a tool call")

            guarded = _guarded(effect, function, self._changed)
            made: Callable[..., Any] = refuse if confirm else guarded
            made.__holon__ = tool = self._offer(effect, guarded, confirm, **options)  # type: ignore[attr-defined]
            tool.fn_metadata.outermost = not _has_decorator_above(function)  # type: ignore[attr-defined]
            return made

        return decorate

    @overload
    def read(self, function: _F, /) -> _F: ...
    @overload
    def read(self, /, **options: Unpack[_ReadOptions]) -> Callable[[_F], _F]: ...
    def read(
        self,
        function: Callable[..., Any] | None = None,
        /,
        **options: Unpack[_ReadOptions],
    ) -> Any:
        """Declare a function that changes nothing."""
        decorate = self._declare("read", False, options)
        return decorate if function is None else decorate(function)

    @overload
    def write(self, function: _F, /) -> _F: ...
    @overload
    def write(
        self, /, *, confirm: _Confirm[P], **options: Unpack[_WriteOptions]
    ) -> _Confirming[P]: ...
    @overload
    def write(
        self, /, *, confirm: Literal[False] = False, **options: Unpack[_WriteOptions]
    ) -> Callable[[_F], _F]: ...
    def write(
        self,
        function: Callable[..., Any] | None = None,
        /,
        *,
        confirm: Callable[..., Any] | Literal[False] = False,
        **options: Unpack[_WriteOptions],
    ) -> Any:
        """Declare a function that changes something, and asks first if it has ``confirm``."""
        additive = options.pop("destructive", True) is False
        decorate = self._declare(
            "write" if additive else "destructive", confirm, options
        )
        return decorate if function is None else decorate(function)

    __call__ = write


async def _asked(
    name: str, effect: _Effect, run: Callable[..., Any], /, *args: Any, **kwargs: Any
) -> Any:
    """Run what a function was declared with, such as its ``confirm``."""
    with _Running(name, effect):
        said = await anyio.to_thread.run_sync(partial(run, *args, **kwargs))
        return await said if inspect.isawaitable(said) else said


class _Start:
    """Answers where an event source stands, so that a subscriber starts from there."""

    def __init__(
        self, event: dict[str, Any], now: _Now, wire: Sequence[str], rows: str
    ) -> None:
        read = list(inspect.signature(now, eval_str=True).parameters.values())
        others = [each for each in wire if each != "since"]
        contexts = (Context, RequestContext)
        self._context = (
            bool(read)
            and read[0].annotation in contexts
            and read[0].kind < inspect.Parameter.VAR_POSITIONAL
        )
        by_name = read[self._context :]
        self._names = [each.name for each in by_name if each.kind in _BY_NAME]
        if len(self._names) != len(by_name) or not {*self._names} <= {*others}:
            raise TypeError(
                "now takes the function's own arguments by the same names, "
                f"without since: {others}. It can take a Context before them, by position."
            )
        self.event, self._now, self.rows = event, now, rows

    async def __call__(self, arguments: Mapping[str, Any]) -> CallToolResult:
        given = {name: arguments[name] for name in self._names}
        context = [get_context()][: self._context]
        name = f"{self.event['name']}'s now"
        newest = await _asked(name, "read", self._now, *context, **given)
        if isinstance(newest, bool) or not isinstance(newest, _Newest):
            raise TypeError(f"now returned {newest!r}, not the id of a row or None.")
        cursor = _BEGINNING if newest in (None, "") else str(newest)
        return CallToolResult(content=[], structured_content={"cursor": cursor})


def _is_cursor(hint: Any) -> bool:
    marks = getattr(hint, "__metadata__", ())
    return any(isinstance(mark, _Position) for mark in marks) or any(
        _is_cursor(part) for part in get_args(hint)
    )


def _source(
    event: dict[str, Any], now: _Now, wire: Sequence[str], result: JsonSchemaValue
) -> _Start:
    lists = rows(result)
    if len(lists) != 1:
        raise TypeError(
            f"now needs a result that holds exactly one list, and this one holds {len(lists)}."
        )
    [(held, items)] = lists.items()
    row = resolved(items, result)
    position = resolved(row.get("properties", {}).get("id", {}), result)
    if position.get("type") not in ("string", "integer") or "id" not in row.get(
        "required", ()
    ):
        raise TypeError(
            "now needs rows that each have an id, a string or a whole number."
        )
    event["payloadSchema"] = {**items, "$defs": result.get("$defs", {})}
    return _Start(event, now, wire, held)


def _who(_: Any) -> str:
    context = get_context()
    who, caller = context.principal, context.caller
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
    by_name = [each.name in wire and each.kind in _BY_NAME for each in read]
    if (
        by_name[:1] != [False]
        or read[0].kind > inspect.Parameter.VAR_POSITIONAL
        or not all(by_name[1:])
    ):
        raise TypeError(
            "confirm takes the context as its first positional parameter, "
            f"then the function's own arguments by the same names: {wire}."
        )

    async def prompt(**arguments: Any) -> Question | None:
        given, question = unread(arguments), f"{name}'s confirm"
        asked = await _asked(question, "read", confirm, get_context(), **given)
        return asked if isinstance(asked, Question | None) else ask(asked)

    prompt.__signature__ = inspect.Signature(read[1:])  # type: ignore[attr-defined]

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
                "use Context to read Holon identity; do not accept it as a wire argument."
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


def _hides_resolve(hint: Any, within: tuple[Any, ...] = ()) -> bool:
    inner = (*get_args(hint), getattr(hint, "__value__", None))
    return isinstance(hint, Resolve) or (
        hint not in within
        and any(_hides_resolve(part, (*within, hint)) for part in inner)
    )


def _number(text: str) -> float:
    # https://json-schema.org/draft/2020-12/json-schema-core#section-4.2.3
    number = Decimal(text)
    return int(number) if number == number.to_integral_value() else float(text)


class _Function(FuncMetadata):
    names: list[str]
    effect: _Effect
    returns: TypeAdapter[Any] | None
    start: _Start | None = None
    get: _Get | None = None
    cancel: _Cancel | None = None
    outermost: bool = True

    def validate_arguments(
        self, arguments_to_validate: dict[str, Any]
    ) -> dict[str, Any]:
        def read(given: dict[str, Any]) -> BaseModel:
            sent = json.dumps(given)
            check = partial(
                self.arg_model.model_validate_json,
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
            arguments = read(self.pre_parse_json(arguments_to_validate))
        fields = zip(self.names, self.arg_model.model_fields, strict=True)
        return {name: getattr(arguments, field) for name, field in fields}

    async def call_fn(
        self,
        fn: Callable[..., Any],
        fn_is_async: bool,
        arguments: dict[str, Any],
        arguments_to_pass_directly: dict[str, Any] | None = None,
    ) -> Any:
        if _asks_now.get():
            assert self.start is not None
            return await self.start(arguments)
        result = await super().call_fn(
            fn, fn_is_async, arguments, arguments_to_pass_directly
        )
        if self.get:
            return _created(fn.__name__, result)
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
        checked = self.returns.validate_python(
            {"result": result} if self.wrap_output else result,
            from_attributes=True,
            by_name=True,
        )
        sent = self.returns.dump_python(
            checked, mode="json", by_alias=True, warnings="error"
        )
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


def _output(
    name: str, shape: Any
) -> tuple[str, TypeAdapter[Any] | None, JsonSchemaValue | None]:
    if shape is File:
        return "file", None, None
    output, returns = "object", TypeAdapter[Any](shape)
    result = returns.json_schema(mode="serialization", schema_generator=_Schema)
    if marks_file(result):
        raise TypeError("a File is returned only by itself, as -> File.")
    root = result.get("$defs", {}).get(result.get("$ref", "")[8:], result)
    if root.get("type") != "object":
        output, returns = "value", TypeAdapter(create_model(name, result=(shape, ...)))
        result = returns.json_schema(mode="serialization", schema_generator=_Schema)
        result.pop("title")
    _stated(result, "returns")
    return output, returns, result


def task(*, get: _Get, cancel: _Cancel | None = None) -> Callable[[_Starts], _Starts]:
    """Declare that a function of ``app.fn`` starts work, and returns an id for it that nobody can guess::

        @task(get=export_state, cancel=cancel_export)
        @app.fn.write(destructive=False)
        async def export_orders(store: str) -> str: ...

    The app does that work and keeps its state itself. ``get`` takes the ``Context`` and an id, and returns
    how that work is, or ``None`` when this caller has no such task. ``cancel`` takes the same, and stops
    the work. What callers get of the function is the value of the completed task, whose type the return
    type of ``get`` names, as in ``Working | Completed[Export] | Failed | None``. ``get`` runs as a read
    function, and ``cancel`` as one that may destroy something.
    """
    hint = typing.get_type_hints(get, include_extras=True).get("return")
    values = [
        get_args(each)[0]
        for each in (hint, *get_args(hint))
        if typing.get_origin(each) is Completed
    ]
    if not values:
        raise TypeError("task: get needs a return type with Completed[...] in it.")

    def decorate(function: _Starts) -> _Starts:
        name = function.__name__
        tool: Tool | None = getattr(function, "__holon__", None)
        inner = getattr(function, "__wrapped__", None)
        if tool is None or hasattr(inner, "__holon__"):
            raise TypeError(f"{name}: put task right above app.fn, which declares it.")
        if typing.get_type_hints(function)["return"] is not str:
            raise TypeError(
                f"{name}: with task, return the id of the task that it starts, "
                "a str that nobody can guess."
            )
        declared: _Function = tool.fn_metadata  # type: ignore[assignment]
        shape = functools.reduce(operator.or_, values)
        output, declared.returns, declared.output_schema = _output(name, shape)
        declared.wrap_output = output == "value"
        declared.get, declared.cancel = get, cancel
        declared.outermost = not _has_decorator_above(function)
        assert tool.meta is not None
        tool.meta["sh.holon/fn"] |= {"output": output, "task": True}
        return function

    return decorate


def _build(
    effect: _Effect,
    function: Callable[..., Any],
    confirm: Callable[..., Any] | Literal[False],
    title: str | None = None,
    page: bool = False,
    meta: Mapping[str, Any] | None = None,
    idempotent: bool | None = None,
    now: _Now | None = None,
) -> Tool:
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
    if now and effect != "read":
        raise TypeError("now is for app.fn.read.")
    if any(
        _is_cursor(hints[each]) and (each != "since" or param.default is not None)
        for each, param in parameters.items()
    ):
        raise TypeError("a Cursor is the parameter since: Cursor | None = None.")
    context = find_context_parameter(function)
    resolved_params = find_resolved_parameters(function)
    if any(hasattr(marker.fn, "__holon__") for marker, _ in resolved_params.values()):
        raise TypeError("Resolve(...) takes an ordinary function, not a declared one.")
    wire = [param for param in parameters if param not in (context, *resolved_params)]
    if any(_hides_resolve(hints[param]) for param in wire):
        raise TypeError(
            "Resolve(...) goes on the parameter itself, as Annotated[T, Resolve(...)]; "
            "inside a type alias or another type, callers would send the value."
        )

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
    if confirm:
        if any(marker.fn is not get_context for marker, _ in resolved_params.values()):
            raise TypeError(
                "a function with confirm takes no Resolve(...), which would run "
                "before its caller accepts; Context says who called."
            )
        resolved_params[_CONFIRMED] = (_confirmation(name, confirm, wire), False)
        unconfirmed = function

        @functools.wraps(unconfirmed)
        def function(**arguments: Any) -> Any:
            del arguments[_CONFIRMED]
            return unconfirmed(**arguments)

    if _is_cursor(hints.get("since")):
        if "since" not in schema["properties"]:
            raise TypeError("a Cursor has no alias; callers send it as since.")
        told = schema["properties"]["since"].get("description")
        schema["properties"]["since"] = {
            "type": "string",
            **({"description": told} if told else {}),
        }
    elif now:
        raise TypeError("now needs the parameter since: Cursor | None = None.")
    if wire:
        _stated(schema, "arguments")
    schema.pop("title")
    if marks_file(schema):
        if now:
            raise TypeError(
                "now cannot go with a File, because a subscription carries no File."
            )
        if not _is_async(function):
            raise TypeError("write async def, because reading a File is awaited.")
    inline_bytes(schema)

    output, returns, result = _output(name, hints["return"])

    start = None
    if now:
        asked = {k: v for k, v in schema["properties"].items() if k != "since"}
        event = {
            "name": name,
            "description": description,
            "delivery": ["poll"],
            "inputSchema": {**schema, "properties": asked},
        }
        start = _source(event, now, wire, result or {})

    ours: dict[str, Any] = {
        "sh.holon/fn": {
            "effect": effect,
            "output": output,
            "confirm": bool(confirm),
            **({"now": True} if now else {}),
        }
    }
    if ours.keys() & (own := meta or {}).keys():
        raise TypeError("meta cannot set 'sh.holon/fn'.")
    if page:
        ours["ui"] = {**own.get("ui", {}), "resourceUri": _PAGE_URI}
    return Tool(
        fn=function,
        name=name,
        title=title,
        description=description,
        parameters=schema,
        fn_metadata=_Function(
            arg_model=arguments,
            names=wire,
            effect=effect,
            output_schema=result,
            wrap_output=output == "value",
            returns=returns,
            start=start,
        ),
        is_async=_is_async(function),
        context_kwarg=context,
        resolved_params=resolved_params,
        resolver_plans=build_resolver_plans(resolved_params, set(wire)),
        annotations=ToolAnnotations(
            read_only_hint=effect == "read",
            destructive_hint=None if effect == "read" else effect == "destructive",
            idempotent_hint=idempotent,
        ),
        meta={**own, **ours},
    )


class _Poll(RequestParams):
    name: str
    arguments: dict[str, Any] | None = None
    cursor: str | None = None
    max_events: int | None = None


class _Events(Extension):
    """Offers the functions declared with ``now`` as MCP's events, https://modelcontextprotocol.io/seps/3415."""

    identifier = EVENTS
    server: MCPServer[Any]

    def __init__(self, sources: Mapping[str, _Start]) -> None:
        self._sources = sources

    def methods(self) -> Sequence[MethodBinding]:
        return [
            MethodBinding("events/list", PaginatedRequestParams, self._list),
            named("events/poll", _Poll, "name", self._poll),
        ]

    async def _list(self, *_: Any) -> HandlerResult:
        return {"events": [source.event for source in self._sources.values()]}

    async def _poll(
        self, ctx: ServerRequestContext[Any, Any], poll: _Poll
    ) -> HandlerResult:
        name, cursor = poll.name, poll.cursor
        if name not in self._sources:
            raise MCPError(-32023, f"There is no event {name}.")
        since = {} if cursor in (None, _BEGINNING) else {"since": cursor}
        context = McpContext(request_context=ctx, mcp_server=self.server)
        _asks_now.set(cursor is None)
        try:
            read = await self.server.call_tool(
                name, {**(poll.arguments or {}), **since}, context
            )
        except ToolError as error:
            raise MCPError(-32024, str(error)) from error
        assert isinstance(read, CallToolResult) and read.structured_content is not None
        rows = read.structured_content.get(self._sources[name].rows, [])
        rows = rows[: poll.max_events]
        last = str(rows[-1]["id"]) if rows else cursor
        told = {"name": name, "timestamp": datetime.now(UTC).isoformat()}
        return {
            "events": [
                {**told, "eventId": str(row["id"]), "data": row} for row in rows
            ],
            "cursor": last or read.structured_content["cursor"],
            "truncated": False,
            "hasMore": last != cursor,
            "nextPollMs": 10_000,
        }


def _task(task_id: str, began: int, **state: object) -> dict[str, Any]:
    at = datetime.fromtimestamp(began / 1000, UTC).isoformat()
    now = datetime.now(UTC).isoformat()
    held = {"taskId": task_id, "createdAt": at, "lastUpdatedAt": now, "ttlMs": None}
    return {**held, "status": "working", **state}


def _created(name: str, started: object) -> dict[str, Any]:
    """The answer to a call of ``name`` that ``started`` a task.

    The task's id carries what :class:`_Tasks` needs to know of it: the function, by whose access rules
    Holon lets a caller ask about the task, and when it began.
    """
    if not isinstance(started, str) or not started:
        raise TypeError(f"{name} has task, so it returns the id of the task it began.")
    began = time.time_ns() // 1_000_000
    return _task(f"{name}:{began}:{started}", began, resultType="task")


class _Tasks(Extension):
    """Offers the functions declared with ``task`` as MCP's tasks, https://tasks.extensions.modelcontextprotocol.io."""

    identifier = TASKS.identifier

    def __init__(
        self, starting: Mapping[str, _Function], changed: Callable[[], None]
    ) -> None:
        self._starting, self._changed = starting, changed

    def methods(self) -> Sequence[MethodBinding]:
        return [
            named("tasks/get", TaskParams, "taskId", self._get),
            named("tasks/cancel", TaskParams, "taskId", self._cancel),
        ]

    async def intercept_tool_call(
        self,
        params: CallToolRequestParams,
        ctx: ServerRequestContext[Any, Any],
        call_next: CallNext,
    ) -> HandlerResult:
        if params.name in self._starting:
            try:
                require_client_extension(ctx, self.identifier)
            except MCPError as error:
                needs = f"{params.name} answers with a task, so it needs a client that supports MCP tasks"
                raise MCPError(error.error.code, needs, error.error.data) from None
        return await call_next(ctx)

    @asynccontextmanager
    async def _about(
        self, ctx: ServerRequestContext[Any, Any], task_id: str
    ) -> AsyncIterator[tuple[_Function, int, str, Any]]:
        """Yield what started a task, when it did, the id it returned, and how the task is."""
        require_client_extension(ctx, self.identifier)
        told = re.fullmatch(r"([^:]+):(\d{1,14}):(.+)", task_id, re.DOTALL)
        if told is None or (declared := self._starting.get(told[1])) is None:
            raise MCPError(INVALID_PARAMS, "Task not found")
        name, id = f"{told[1]}'s task", told[3]
        try:
            assert declared.get is not None
            state = await _asked(name, "read", declared.get, get_context(), id)
            if state is None:
                raise ToolError("Task not found")
            yield declared, int(told[2]), id, state
        except ToolError as error:
            raise MCPError(INVALID_PARAMS, str(error)) from error
        except Exception as error:
            raise _crashed(name) from error

    async def _get(
        self, ctx: ServerRequestContext[Any, Any], params: TaskParams
    ) -> HandlerResult:
        async with self._about(ctx, params.task_id) as (declared, began, _, state):
            told = partial(_task, params.task_id, began)
            match state:
                case Working(message=message):
                    return told(**{} if message is None else {"statusMessage": message})
                case Cancelled():
                    return told(status="cancelled")
                case Completed(value=value):
                    with _Running("get", "read"):
                        result = await declared.answer(value)
                case Failed(message=message):
                    said = TextContent(type="text", text=message)
                    result = CallToolResult(content=[said], is_error=True)
                case _:
                    raise TypeError(f"get returned {state!r}, not how the task is.")
            whole = result.model_dump(by_alias=True, mode="json", exclude_none=True)
            return told(status="completed", result=whole)

    async def _cancel(
        self, ctx: ServerRequestContext[Any, Any], params: TaskParams
    ) -> HandlerResult:
        async with self._about(ctx, params.task_id) as (declared, _, id, _state):
            if cancel := declared.cancel:
                with _telling("destructive", self._changed):
                    await _asked("cancel", "destructive", cancel, get_context(), id)
        return {}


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
            wrong = "; ".join(
                f"{'.'.join(map(str, each['loc']))}: {each['msg']}"
                for each in cause.errors()
            )
            raise ToolError(f"Invalid arguments: {wrong}") from cause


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
    """An app offering the functions declared with its ``fn``.

    ``page`` is the directory of the app's built page, which functions declared with ``page=True``
    show. ``lifespan`` runs around the time the app is served. Omitted ``name``, ``version``,
    ``description``, ``title``, and ``website_url`` come from the nearest ``server.json``, in the
    caller's directory or one above it.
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
        self._changes = Changes()
        self.page = page

    @cached_property
    def fn(self) -> _Fn:
        """Declares the functions this app offers: ``app.fn.read`` for one that changes nothing and
        ``app.fn.write`` for one that changes something; ``@app.fn`` is short for ``@app.fn.write``.
        Only :func:`task` goes above it. It takes ``title``, ``page`` and ``meta``. A write also takes
        ``idempotent``, and ``destructive=False``, which promises that it only adds: without it callers
        are told that it may destroy something. A function in another module is offered once that module
        is imported. It may take a ``Context`` first, which says who called.

        While a function runs, calling a function or another app's tool of a stronger effect is refused.
        A tool without MCP annotations is not noticed, nor is a function that changes data itself, through
        an ordinary function or a resolver, or in a thread it starts: only its author can keep that promise.

        A write with ``confirm`` asks its caller first. ``confirm`` takes the ``Context``, then the
        function's own arguments by the same names, in the same order and with the same defaults, and
        returns the question, ``ask(question, typed=text)`` for one the caller accepts by typing that
        text, or ``None`` when there is nothing to ask. Nothing else of the function runs until the caller
        accepts. ``confirm`` runs as a read function, and runs again once the caller accepts: an answer
        counts only for the question it was given to, so name in the question whatever must not change in
        between. A function with ``confirm`` runs only as a tool call; code it shares goes in an ordinary
        function.

        Callers can subscribe to a read with ``now``, an event source. It returns one list of rows, oldest
        first, each with an ``id`` that is its position: those after ``since``, or the first ones without
        it. ``now`` takes the function's other arguments by the same names, and returns the ``id`` of the
        newest row, or ``None`` when there are none. Here ``db`` is the app's own database::

            @app.fn.read(now=lambda store: db.newest_order_id(store))
            async def order_placed(store: str, since: Cursor | None = None) -> list[Order]:
                return await db.orders_after(store, since, limit=100)

        ``now`` runs as a read function, before a subscription starts, and refuses it by raising
        ``ToolError``. Positions follow the order in which rows become visible: one that appears later
        with a lower position is skipped.

        Callers can watch every read. They read again once a function that writes has run, and after
        :meth:`changed`.
        """
        return _Fn(self._offer, self._changes.tell)

    async def changed(self) -> None:
        """Tell the callers that watch or subscribe to this app's functions to read again.

        Only for a change that no function of this app made. After a function that writes, they are told.
        """
        self._changes.tell()

    def _offer(
        self, effect: _Effect, function: Callable[..., Any], *args: Any, **options: Any
    ) -> Tool:
        name: str = function.__name__
        try:
            tool = _build(effect, function, *args, **options)
        except Exception as error:
            raise TypeError(f"{name}: {error}") from error
        if "server" in self.__dict__:
            raise TypeError(f"{name}: declare functions before using app.server.")
        if (other := self._tools.get(name)) and (
            other.fn.__module__ != function.__module__
            or _loaded_with(other.fn) is _loaded_with(function)
        ):
            raise TypeError(f"{name}: another function of this app has that name.")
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
        declared = {
            tool.name: tool.fn_metadata
            for tool in tools
            if isinstance(tool.fn_metadata, _Function)
        }
        for name, it in declared.items():
            if not it.outermost:
                raise TypeError(f"{name}: only task goes above app.fn.")
        if sources := {name: it.start for name, it in declared.items() if it.start}:
            extensions.append(events := _Events(sources))
        if tasks := {name: it for name, it in declared.items() if it.get}:
            extensions.append(_Tasks(tasks, self._changes.tell))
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
        if sources:
            events.server = server
        return server
