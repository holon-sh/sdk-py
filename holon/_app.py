"""Typed Holon apps on top of the MCP SDK's ``MCPServer``."""

import dataclasses
import functools
import inspect
import json
import os
import sys
import typing
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Iterator,
    Mapping,
    Sequence,
)
from contextlib import (
    AbstractAsyncContextManager,
    contextmanager,
)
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
    Literal,
    NoReturn,
    ParamSpec,
    Protocol,
    Required,
    TypeAlias,
    TypedDict,
    TypeVar,
    Unpack,
    cast,
    get_args,
    overload,
)

import anyio.to_thread
from mcp.server import (
    CallNext,
    HandlerResult,
    MCPServer,
    MethodHandler,
    MethodMiddleware,
    ServerRequestContext,
)
from mcp.server.apps import Apps
from mcp.server.context import ServerMiddleware
from mcp.server.elicitation import render_elicitation_schema
from mcp.server.extension import Extension, MethodBinding
from mcp.server.mcpserver import Context as McpContext
from mcp.server.mcpserver import Elicit, Resolve, require_client_extension
from mcp.server.mcpserver.exceptions import ResourceError
from mcp.server.mcpserver.exceptions import ToolError as _McpToolError
from mcp.server.mcpserver.exceptions import (
    UnexpectedToolError as _UnexpectedToolError,
)
from mcp.server.mcpserver.resolve import (
    AcceptedElicitation,
    ElicitationResult,
    build_resolver_plans,
    find_resolved_parameters,
    resolve_arguments,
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
from mcp.server.session import ServerSession
from mcp.server.transport_security import DEFAULT_MAX_REQUEST_BODY_SIZE
from mcp.shared.exceptions import MCPError
from mcp.shared.inbound import find_invalid_x_mcp_header
from mcp.shared.tool_name_validation import validate_tool_name
from mcp.types import (
    INVALID_PARAMS,
    MISSING_REQUIRED_CLIENT_CAPABILITY,
    CallToolRequestParams,
    CallToolResult,
    ClientCapabilities,
    ElicitationCapability,
    ElicitRequest,
    ElicitRequestFormParams,
    ElicitRequestURLParams,
    ElicitResult,
    EmptyResult,
    Icon,
    InputRequiredResult,
    InputResponse,
    ListToolsResult,
    PaginatedRequestParams,
    TextContent,
    ToolAnnotations,
)
from mcp_types.version import MODERN_PROTOCOL_VERSIONS
from pydantic import BaseModel, Field, TypeAdapter, ValidationError, create_model
from pydantic.fields import FieldInfo
from pydantic.json_schema import JsonSchemaValue
from pydantic_core import core_schema, from_json, to_json
from starlette.applications import Starlette

from holon import _boundary, _events, _tasks
from holon._context import (
    Caller,
    EgressDestination,
    Principal,
    RequestContext,
    _refuse,
    context,
)
from holon._errors import FnError, tool_error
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
from holon._serving import Changes, until_the_caller_expires
from holon._tasks import (
    Cancelled,
    Completed,
    Failed,
    InputRequired,
    TaskId,
    TaskState,
    Working,
    _running,
)

_PAGE_URI = "ui://page"
_CONFIRMED = "sh.holon/confirmed"
_MODERN = frozenset(MODERN_PROTOCOL_VERSIONS)
_BEGINNING = "start"
"""The cursor of an event source before its first row. Every other cursor is the ``id`` of a row."""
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


_Effect: TypeAlias = Literal["read", "write", "destructive"]
_Asked: TypeAlias = str | Question | None
_Confirm: TypeAlias = Callable[..., _Asked | Awaitable[_Asked]]
_Newest: TypeAlias = str | int | None
_Now: TypeAlias = Callable[..., _Newest | Awaitable[_Newest]]


class Setting(TypedDict, total=False):
    """An environment variable that the app reads, for whoever runs the app to set.

    Attributes:
        name: The variable's name, such as ``"DATABASE_URL"``.
        description: What to set it to.
        isRequired: Whether the app can't run without it.
        isSecret: Whether to keep its value from being shown.
        default: Its value when nobody sets it.
    """

    name: Required[str]
    description: str
    isRequired: bool
    isSecret: bool
    default: str


class Requirement(TypedDict, total=False):
    """Where an app that this one calls comes from. ``{}`` is the app of that name beside this one.

    Attributes:
        name: The app's name in an MCP Registry.
        version: Its exact version there.
        registry: The registry's URL, if it is not the official one.
        url: The URL of an MCP server, in place of a name and version.
        mayAct: Whether that app may make calls for this one.
    """

    name: str
    version: str
    registry: str
    url: str
    mayAct: bool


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


def _guarded(
    effect: _Effect, function: Callable[..., Any], changed: Callable[[], None]
) -> Callable[..., Any]:
    name = function.__name__

    @contextmanager
    def running() -> Iterator[None]:
        token = _running.set(held := [function])
        try:
            yield
        finally:
            held.clear()
            _running.reset(token)
            if effect != "read":
                changed()

    def finished(result: Any) -> Any:
        if isinstance(result, (Iterator, AsyncIterator)):
            _refuse(f"{name} returns an iterator; return a list instead")
        return result

    async def awaited(*args: Any, **kwargs: Any) -> Any:
        with running():
            return finished(await function(*args, **kwargs))

    def ran(*args: Any, **kwargs: Any) -> Any:
        with running():
            return finished(function(*args, **kwargs))

    kept = (*functools.WRAPPER_ASSIGNMENTS, "__annotations__")
    return functools.wraps(function, assigned=kept)(
        awaited if _is_async(function) else ran
    )


async def _run(fn: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
    if _is_async(fn):
        return await fn(*args, **kwargs)
    result = await anyio.to_thread.run_sync(partial(fn, *args, **kwargs))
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

        Callers can also watch it, which gives them its answer again whenever that changes. ``holon
        check`` refuses a read that calls a write of the app, or of another app.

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
                what callers assume by default. Clients may ask the person first, and ``holon
                check`` refuses a function declared with ``destructive=False`` that calls it.
            idempotent (bool): Whether calling the function again with the same arguments changes
                nothing more.
            title (str): As for :meth:`~App.fn.read`.
            page (bool): As for :meth:`~App.fn.read`.
            meta (Mapping[str, Any]): As for :meth:`~App.fn.read`.
        """
        only_adds = options.pop("destructive", True) is False
        effect: _Effect = "write" if only_adds else "destructive"
        decorate = self._declare(effect, confirm, options)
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


def _shows(session: ServerSession, mode: str) -> bool:
    modes = ElicitationCapability.model_validate({mode: {}})
    return session.check_client_capability(ClientCapabilities(elicitation=modes))


class _Unfilled(BaseModel, extra="allow"):
    @classmethod
    def model_json_schema(cls, *args: Any, **kwargs: Any) -> dict[str, Any]:
        return {"type": "object", "properties": {}}


def _confirm_form(typed: str | None = None) -> type[BaseModel]:
    if typed is None:
        return _Unfilled
    title = f"Type {typed} to confirm"

    class Confirmation(_Unfilled):
        @classmethod
        def model_json_schema(cls, *args: Any, **kwargs: Any) -> dict[str, Any]:
            return {
                "type": "object",
                "properties": {"confirmation": {"title": title, "type": "string"}},
                "required": ["confirmation"],
            }

    return Confirmation


def _confirmation(
    name: str, confirm: Callable[..., Any], wire: Sequence[str]
) -> Resolve:
    read = list(inspect.signature(confirm).parameters.values())
    if not all(each.name in wire and each.kind in _BY_NAME for each in read):
        raise TypeError(
            f"confirm takes the function's own arguments by the same names: {list(wire)}."
        )

    async def prompt(**arguments: Any) -> Question | None:
        asked = await _run(confirm, **unread(arguments))
        return asked if isinstance(asked, Question | None) else ask(asked)

    prompt.__signature__ = inspect.Signature(read)  # type: ignore[attr-defined]

    def question(
        ctx: McpContext[Any, Any],
        asked: Annotated[Question | None, Resolve(prompt)],
    ) -> Elicit[Any] | None:
        if asked is None:
            return None
        asks = f"confirm:{name}" not in (ctx.input_responses or {})
        can_check = ctx.protocol_version in _MODERN or ctx.session.can_send_request
        if asks and can_check and not _shows(ctx.session, "form"):
            raise FnError(
                f"{name} asks its caller to confirm first, which this client cannot do."
            )
        return Elicit(asked.question, _confirm_form(asked.typed))

    question.__module__, question.__qualname__ = "confirm", name
    refusal = f"{name} was not confirmed, so it did nothing."

    def refused(ctx: McpContext[Any, Any]) -> None:
        reply = (ctx.input_responses or {}).get(f"confirm:{name}")
        if isinstance(reply, ElicitResult) and reply.action != "accept":
            raise FnError(refusal)

    def confirmed(
        unrefused: Annotated[None, Resolve(refused)],
        asked: Annotated[Question | None, Resolve(prompt)],
        answer: Annotated[ElicitationResult[Any], Resolve(question)],
    ) -> None:
        if asked is None:
            return
        if not isinstance(answer, AcceptedElicitation):
            raise FnError(refusal)
        expected = {} if asked.typed is None else {"confirmation": asked.typed}
        if (answer.data.model_extra or {}) != expected:
            hint = "" if asked.typed is None else f" Type {asked.typed} to confirm."
            raise FnError(f"{refusal}{hint}")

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
        try:
            arguments = read(arguments_to_validate)
        except ValidationError:
            if pre_parse is None:
                raise
            retried = pre_parse(arguments_to_validate)
            if len(retried) == len(arguments_to_validate) and all(
                retried.get(k) is v for k, v in arguments_to_validate.items()
            ):
                raise
            arguments = read(retried)
    except ValidationError as error:
        raise FnError(_validation_message(error)) from None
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
    ) -> CallToolResult | InputRequiredResult:
        result = await super().call_fn(
            fn, fn_is_async, arguments, arguments_to_pass_directly
        )
        if isinstance(result, InputRequiredResult):
            return result
        if self.job is not None and self.job.get.fn_metadata is self and result is None:
            raise FnError(f"You have no such {self.job.id}.")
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


class _HolonTool(Tool):
    async def run(
        self,
        arguments: dict[str, Any],
        context: McpContext[Any, Any],
        convert_result: bool = False,
    ) -> CallToolResult | InputRequiredResult:
        try:
            validated = self.fn_metadata.validate_arguments(arguments)
            pass_directly: dict[str, Any] = {}
            if self.context_kwarg is not None:
                pass_directly[self.context_kwarg] = context
            if self.resolved_params:
                try:
                    resolved_args = await resolve_arguments(
                        self.resolved_params, self.resolver_plans, validated, context
                    )
                except _McpToolError as error:
                    if isinstance(error, _UnexpectedToolError):
                        raise
                    raise FnError(str(error)) from error
                except MCPError as error:
                    if error.error.code != MISSING_REQUIRED_CLIENT_CAPABILITY:
                        raise
                    raise FnError(
                        f"{self.name} asks its caller first, which this client cannot do."
                    ) from error
                if isinstance(resolved_args, InputRequiredResult):
                    return resolved_args
                pass_directly |= resolved_args
            result: (
                CallToolResult | InputRequiredResult
            ) = await self.fn_metadata.call_fn(
                self.fn,
                self.is_async,
                validated,
                pass_directly,
            )
            if self.resolved_params and isinstance(result, InputRequiredResult):
                raise RuntimeError(
                    "the tool returned an InputRequiredResult but its parameters use Resolve(...)"
                )
            return result
        except Exception as error:
            _boundary.raise_tool_error(self.name, error)
            raise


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
) -> _HolonTool:
    if confirm is not None and not callable(confirm):
        raise TypeError(
            "confirm must be a callable returning the question to ask first, or None."
        )
    name, description, parameters, hints = _check_declaration_basics(function)
    mcp_context = find_context_parameter(function)
    resolved_params = find_resolved_parameters(function)
    if any(hasattr(marker.fn, "__holon__") for marker, _ in resolved_params.values()):
        raise TypeError("Resolve(...) takes an ordinary function, not a declared one.")
    wire = [
        param for param in parameters if param not in (mcp_context, *resolved_params)
    ]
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
    return _HolonTool(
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
        self.event = _events.ListedEvent(
            name=name,
            description=description,
            delivery=["poll"],
            input_schema=schema,
            payload_schema={**items, **({"$defs": defs} if defs else {})},
        )
        self.name, self.fn, self._now, self._now_names = name, function, now, now_names
        self._arg_model, self._wire, self._accepts_none = arguments, wire, accepts_none
        self._returns, self._wrap_output, self._rows_field = (
            returns,
            wrap_output,
            rows_field,
        )

    async def poll(self, poll: _events.PollParams) -> _events.PolledEvents:
        try:
            validated = _validate_args(
                self._arg_model, self._wire, dict(poll.arguments or {})
            )
            if poll.cursor is None:
                given = {k: validated[k] for k in self._now_names}
                newest = await _run(self._now, **given)
                if isinstance(newest, bool) or not isinstance(newest, _Newest):
                    raise TypeError(f"now returned {newest!r}, not a cursor or None.")
                cursor = _BEGINNING if newest in (None, "") else str(newest)
                return self._polled(cursor)
            since: str | None = (
                (None if self._accepts_none else "")
                if poll.cursor in (_BEGINNING, "")
                else poll.cursor
            )
            raw = await _run(self.fn, **validated, since=since)
            sent = _dump_output(self._returns, self._wrap_output, raw)
            all_rows: list[dict[str, Any]] = sent.get(self._rows_field, [])
            chosen = all_rows[: poll.max_events]
            last = str(chosen[-1]["id"]) if chosen else poll.cursor
            return self._polled(last, chosen, more=len(chosen) < len(all_rows))
        except Exception as error:
            raise _boundary.rpc_error(self.name, error, code=-32024) from error

    def _polled(
        self, cursor: str, chosen: Sequence[dict[str, Any]] = (), *, more: bool = False
    ) -> _events.PolledEvents:
        when = datetime.now(UTC).isoformat()
        return _events.PolledEvents(
            events=[
                _events._Occurrence(
                    name=self.name, timestamp=when, event_id=str(row["id"]), data=row
                )
                for row in chosen
            ],
            cursor=cursor,
            has_more=more,
            next_poll_ms=10_000,
        )


class _Events(Extension):
    """Offers ``@app.event`` sources as MCP's events, https://modelcontextprotocol.io/seps/3415."""

    identifier = _events.EVENTS

    def __init__(self, sources: Mapping[str, _EventSource]) -> None:
        self._sources = sources

    def methods(self) -> Sequence[MethodBinding]:
        return [
            _events.LIST.server_binding(self._list),
            _events.POLL.server_binding(self._poll, protocol_versions=_MODERN),
        ]

    async def _list(self, *_: Any) -> _events.EventsPage:
        return _events.EventsPage(
            events=[source.event for source in self._sources.values()]
        )

    async def _poll(
        self, ctx: ServerRequestContext[Any, Any], poll: _events.PollParams
    ) -> _events.PolledEvents:
        if (source := self._sources.get(poll.name)) is None:
            raise MCPError(-32023, f"There is no event {poll.name}.")
        return await source.poll(poll)


def _task(start: str, id: TaskId, **state: object) -> dict[str, Any]:
    return {
        "taskId": f"{start}:{id}",
        "createdAt": id._made_at.isoformat(),
        "lastUpdatedAt": datetime.now(UTC).isoformat(),
        "ttlMs": None,
        **state,
    }


class _Answer:
    tool: Tool

    def __init__(self, name: str, hint: Any) -> None:
        self.name, takes = name, TypeAdapter[Any](hint)
        self._yes_or_no = takes.json_schema().get("type") == "boolean"
        try:
            takes.validate_python(False if self._yes_or_no else None)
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
        self._takes = create_model("Answer", **fields)
        form = _Unfilled if self._yes_or_no else self._takes
        made = render_elicitation_schema(models[0] if models else form)
        self.schema: dict[str, Any] = {
            key: made[key] for key in ("type", "properties", "required") if key in made
        }

    def asks(self, question: str) -> ElicitRequest:
        form = ElicitRequestFormParams(message=question, requested_schema=self.schema)
        return ElicitRequest(params=form)

    def read(self, given: InputResponse | None) -> dict[str, Any]:
        """The function's argument, or nothing when nobody answered."""
        if not isinstance(given, ElicitResult) or given.action == "cancel":
            return {}
        if self._yes_or_no:
            return {self.name: given.action == "accept"}
        if given.action == "decline":
            return {self.name: None}
        filled = {k: v for k, v in (given.content or {}).items() if v is not None}
        content: dict[str, Any] = {self.name: filled} if self._whole else filled
        return _validate_args(self._takes, [self.name], content)


class _NoJob(FnError):
    pass


class _Job:
    def __init__(self, get: Tool, id: str) -> None:
        self.get, self.id = get, id
        self.updates: dict[str, _Answer] = {}
        self.cancel: Tool | None = None
        self.result: Tool | None = None

    def state(self, job: Any) -> TaskState:
        state: TaskState = job["state"] if isinstance(job, Mapping) else job.state
        if isinstance(state, InputRequired) and state.url and self.cancel is None:
            raise TypeError(
                f"{state.question!r} has a url, and nothing runs when the person says no: the task needs a cancel."
            )
        return state

    def update_for(self, state: InputRequired) -> _Answer:
        if state.update is None:
            [only] = self.updates.values()
            return only
        return self.updates[state.update]

    def waits(self, state: TaskState) -> str | None:
        """What an agent reads that has to call the next function itself."""
        match state:
            case Working():
                return f"It is still working, so don't start it again. Look at it later with {self.get.name}."
            case Completed() if self.result is not None:
                return f"It is done. Get what it made with {self.result.name}."
            case InputRequired(question=question, url=str(url)):
                return f"It waits for a person: {question} They do that at {url}"
            case InputRequired(question=question):
                update = self.update_for(state).tool.name
                return f"It waits for a person's answer: {question} Ask them, then call {update}."
        return None

    async def look(self, id: str) -> tuple[Any, TaskState]:
        job = None
        if TaskId(id)._is_for(context().owner):
            job = await _run(self.get.fn, **{self.id: TaskId(id)})
        if job is None:
            raise _NoJob(f"You have no such {self.id}.")
        return job, self.state(job)

    def asked(self, update: str, state: TaskState, *asked: str) -> InputRequired:
        if not isinstance(state, InputRequired) or state.url:
            raise FnError("It waits for no answer.")
        asks = (state.id, state.question)
        if self.update_for(state).tool.name != update or asked not in ((), asks):
            raise FnError(
                f"It asks another question now. Look at it with {self.get.name}."
            )
        return state

    async def save(
        self, held: Any, state: InputRequired, given: InputResponse | None
    ) -> str | None:
        update = self.update_for(state)
        if not (answer := update.read(given)):
            return None
        said: str = await update.tool.fn(
            held, state, state.id, state.question, **answer
        )
        return said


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
        self, app: "App", start: Callable[P, Out], get: Callable[..., Any]
    ) -> None:
        tool, reads = (
            cast(Any, getattr(each, "__holon__", None)) for each in (start, get)
        )
        if not (tool in app._tools.values() and reads in app._tools.values()):
            raise TypeError("app.task takes functions that this app has as app.fn.")
        starts, found = tool.fn_metadata, reads.fn_metadata
        takes = typing.get_type_hints(get, include_extras=True)
        shape = takes.pop("return")
        if found.effect != "read" or [*takes.values()] != [TaskId]:
            raise TypeError(f"{reads.name} is no app.fn.read that takes only a TaskId.")
        [id] = takes
        job = typing.get_type_hints(start, include_extras=True)["return"]
        held = typing.get_type_hints(job, include_extras=True)
        listed = starts.output_schema or {}
        if (
            shape not in (job, job | None)
            or (held.get(id), held.get("state")) != (TaskId, TaskState)
            or id not in resolved(listed, listed).get("properties", ())
        ):
            raise TypeError(
                f"{tool.name} and {reads.name} return the same type, with {id}: TaskId and state: TaskState."
            )
        functools.update_wrapper(self, start)
        self._offer, self._start, self._effect = app._offer, start, starts.effect
        self._job: _Job = found.job or _Job(reads, id)
        app._starts[tool.name] = starts.job = found.job = self._job
        found.returns, found.wrap_output = starts.returns, starts.wrap_output
        found.output_schema = starts.output_schema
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
        by_name = inspect.Parameter.KEYWORD_ONLY
        params = [
            inspect.Parameter(self._job.id, by_name, annotation=TaskId),
            *(each.replace(kind=by_name, default=each.empty) for each in takes),
        ]

        async def called(*found: Any, **given: Any) -> Any:
            id = given.pop(self._job.id, None)
            return await run(*(found or await self._job.look(id)), **given)

        functools.update_wrapper(called, function)
        called.__annotations__ = {each.name: each.annotation for each in params}
        called.__annotations__["return"] = returns
        called.__signature__ = inspect.Signature(params, return_annotation=returns)  # type: ignore[attr-defined]
        tool: Tool = self._offer(effect, called, None).__holon__
        return tool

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
        [_, takes] = inspect.signature(function, eval_str=True).parameters.values()
        answer = _Answer(takes.name, takes.annotation)

        async def run(
            held: Any,
            state: TaskState,
            /,
            question_id: str,
            question: str,
            **given: Any,
        ) -> str:
            job.asked(name, state, question_id, question)
            await _run(function, held, **given)
            return self._taken

        about = {
            "question_id": "The id of the question, from the job's state.",
            "question": "The question, word for word. A person answers it, not you.",
        }
        asks = [
            takes.replace(name=each, annotation=Annotated[str, Field(description=told)])
            for each, told in about.items()
        ]
        answer.tool = self._add(function, self._effect, str, run, *asks, takes)
        job.updates[name] = answer
        return function

    def cancel(
        self, function: Callable[[Job], _Nothing], /
    ) -> Callable[[Job], _Nothing]:
        """Declare the function that stops the work of a job. It runs only for a job that has not ended."""
        name, job = function.__name__, self._job
        if job.cancel is not None:
            raise TypeError(f"{name}: the task has a cancel, {job.cancel.name}.")

        async def run(held: Any, state: TaskState) -> str:
            if not isinstance(state, Working | InputRequired):
                raise FnError("It has already ended.")
            await _run(function, held)
            return self._taken

        job.cancel = self._add(function, self._effect, str, run)
        return function

    def result(self, function: Callable[[Job], Made], /) -> Callable[[Job], Made]:
        """Declare the function that returns what a completed job made, where that is not the job itself."""
        name, job = function.__name__, self._job
        returns = typing.get_type_hints(function, include_extras=True)["return"]
        if job.result is not None:
            raise TypeError(f"{name}: the task has a result, {job.result.name}.")

        async def run(held: Any, state: TaskState) -> Any:
            if isinstance(state, Completed):
                return await _run(function, held)
            ended = getattr(state, "message", "It was cancelled.")
            raise FnError(job.waits(state) or ended)

        job.result = self._add(function, "read", returns, run)
        return function


class _TaskDecorator(Protocol[Job]):
    @overload
    def __call__(
        self, start: Callable[P, Awaitable[Job]], /
    ) -> TaskFn[P, Awaitable[Job], Job]: ...
    @overload
    def __call__(self, start: Callable[P, Job], /) -> TaskFn[P, Job, Job]: ...


class _Tasks(Extension, MethodMiddleware):
    """Offers ``app.task`` functions as MCP's tasks, https://tasks.extensions.modelcontextprotocol.io."""

    identifier = _tasks.TASKS.identifier

    def __init__(self, starts: Mapping[str, _Job]) -> None:
        self._starts = starts
        self._updates = {name: job for job in starts.values() for name in job.updates}

    def methods(self) -> Sequence[MethodBinding]:
        return [
            _tasks.GET.server_binding(self._get, protocol_versions=_MODERN),
            _tasks.UPDATE.server_binding(self._change, protocol_versions=_MODERN),
            _tasks.CANCEL.server_binding(self._change, protocol_versions=_MODERN),
        ]

    def _has(self, ctx: ServerRequestContext[Any, Any]) -> bool:
        tasks = ClientCapabilities(extensions={self.identifier: {}})
        return ctx.session.check_client_capability(tasks)

    def _fills_in(self, ctx: ServerRequestContext[Any, Any]) -> bool:
        modern = ctx.protocol_version in MODERN_PROTOCOL_VERSIONS
        return modern and _shows(ctx.session, "form")

    async def on_list_tools(
        self,
        ctx: ServerRequestContext[Any, Any],
        params: PaginatedRequestParams,
        call_next: MethodHandler[PaginatedRequestParams, ListToolsResult],
    ) -> ListToolsResult:
        """Lists each function as this client gets it."""
        listed = await call_next(ctx, params)
        for tool in listed.tools:
            if (job := self._updates.get(tool.name)) and self._fills_in(ctx):
                tool.input_schema = job.get.parameters
            job = self._starts.get(tool.name)
            if job and job.result and self._has(ctx):
                tool.output_schema = job.result.output_schema
        return listed

    async def _ask(self, params: CallToolRequestParams, job: _Job) -> HandlerResult:
        """Has the person answer in place of the agent."""
        name, update = params.name, job.updates[params.name]
        try:
            held, state = await job.look(str((params.arguments or {}).get(job.id)))
            asks = job.asked(name, state)
            given = (params.input_responses or {}).get(key := asks._key())
            if given is None:
                request = update.asks(asks.question)
                return InputRequiredResult(input_requests={key: request})
            if (taken := await job.save(held, asks, given)) is None:
                return tool_error("Nobody answered, so it still waits.")
            return await cast(_Function, update.tool.fn_metadata).answer(taken)
        except Exception as error:  # noqa: BLE001
            return _boundary.tool_result(name, error)

    async def intercept_tool_call(
        self,
        params: CallToolRequestParams,
        ctx: ServerRequestContext[Any, Any],
        call_next: CallNext,
    ) -> HandlerResult:
        if (job := self._updates.get(params.name)) and self._fills_in(ctx):
            return await self._ask(params, job)
        result, job = await call_next(ctx), self._starts.get(params.name)
        if (
            job is None
            or not isinstance(result, CallToolResult)
            or result.is_error
            or not self._has(ctx)
        ):
            return result
        id = TaskId((result.structured_content or {})[job.id])
        try:
            await job.look(id)
        except Exception as error:
            raise _boundary.crash(params.name, error) from error
        return _task(params.name, id, status="working", resultType="task")

    async def _lookup(
        self, ctx: ServerRequestContext[Any, Any], params: _tasks.TaskParams
    ) -> tuple[str, TaskId, _Job, Any, TaskState]:
        require_client_extension(ctx, self.identifier)
        start, _, id = params.task_id.partition(":")
        if (job := self._starts.get(start)) is None:
            raise MCPError(INVALID_PARAMS, "Task not found")
        try:
            held, state = await job.look(id)
        except _NoJob:
            raise MCPError(INVALID_PARAMS, "Task not found") from None
        except Exception as error:
            raise _boundary.rpc_error(f"{start}'s task", error) from error
        return start, TaskId(id), job, held, state

    async def _get(
        self, ctx: ServerRequestContext[Any, Any], params: _tasks.TaskParams
    ) -> _tasks.TaskResult:
        start, id, job, held, state = await self._lookup(ctx, params)
        try:
            fields = await self._state(ctx, job, held, state)
            return _tasks.TaskResult.model_validate(_task(start, id, **fields))
        except MCPError:
            raise
        except Exception as error:
            raise _boundary.crash(f"{start}'s task", error) from error

    async def _change(
        self, ctx: ServerRequestContext[Any, Any], params: _tasks.TaskParams
    ) -> EmptyResult:
        start, _, job, held, state = await self._lookup(ctx, params)
        try:
            stops = isinstance(state, Working | InputRequired)
            if isinstance(params, _tasks.UpdateParams):
                stops = False
                if isinstance(state, InputRequired):
                    given = params.input_responses.get(state._key())
                    if state.url:
                        stops = isinstance(given, ElicitResult) and (
                            given.action == "decline"
                        )
                    else:
                        await job.save(held, state, given)
            if stops and job.cancel is not None:
                await job.cancel.fn(held, state)
        except Exception as error:
            raise _boundary.rpc_error(f"{start}'s task", error) from error
        return EmptyResult()

    async def _state(
        self,
        ctx: ServerRequestContext[Any, Any],
        job: _Job,
        held: Any,
        state: TaskState,
    ) -> dict[str, Any]:
        match state:
            case Working(message=said):
                return {
                    "status": "working",
                    **({"statusMessage": said} if said else {}),
                }
            case InputRequired(question=question, url=url):
                if not _shows(ctx.session, "url" if url else "form"):
                    return {"status": "working", "statusMessage": job.waits(state)}
                if url:
                    page = ElicitRequestURLParams(message=question, url=url)
                    asks = ElicitRequest(params=page)
                else:
                    asks = job.update_for(state).asks(question)
                return {
                    "status": "input_required",
                    "inputRequests": {state._key(): asks},
                    "statusMessage": question,
                }
            case Cancelled():
                return {"status": "cancelled"}
            case Failed(message=said):
                return {"status": "completed", "result": tool_error(said)}
            case Completed():
                gives = job.result or job.get
                try:
                    if job.result is not None:
                        held = await job.result.fn(held, state)
                    result = await cast(_Function, gives.fn_metadata).answer(held)
                except Exception as error:  # noqa: BLE001
                    result = _boundary.tool_result(gives.name, error)
                return {"status": "completed", "result": result}
            case _:
                raise TypeError(f"Invalid task state: {state!r}")


class _Server(MCPServer[Any]):
    page: Path | None = None

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        _boundary.install(self)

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
        if self._tool_manager.get_tool(name) is None:
            raise MCPError(INVALID_PARAMS, f"Unknown tool: {name}")
        return await super().call_tool(name, arguments, context)


class _Declared(Extension):
    """Offers what the app declares about how it runs, which Holon reads when it builds the app."""

    identifier = "sh.holon/app"

    def __init__(self, members: dict[str, Any]) -> None:
        self._members = members

    def settings(self) -> dict[str, Any]:
        return self._members


class App:
    """An app: an MCP server made of the functions, tasks and events declared on it.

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
        settings: The environment variables that the app reads, for whoever runs it to set.
        egress: The destinations that the app may reach. ``{NAME}`` in a host stands for a setting
            that is not secret. Without ``egress`` the app may reach any public host, and with
            ``[]`` none.
        requires: The apps that this one calls, by the names they have in ``holon.apps``.
        bindings: The names of the apps whose ``bind`` gives this one variables and egress.
        well_known: The well-known URIs that the app answers itself when it is mounted at ``/``,
            such as ``"oauth-protected-resource"``.
        lifespan: A context manager that runs around the time the app is served, such as one that
            opens a database. It takes the app.
    """

    def __init__(
        self,
        name: str,
        *,
        version: str,
        description: str,
        page: Path | None = None,
        title: str | None = None,
        instructions: str | None = None,
        website_url: str | None = None,
        icons: list[Icon] | None = None,
        settings: list[Setting] | None = None,
        egress: list[EgressDestination] | None = None,
        requires: dict[str, Requirement] | None = None,
        bindings: list[str] | None = None,
        well_known: list[str] | None = None,
        lifespan: "Callable[[App], AbstractAsyncContextManager[Any]] | None" = None,
    ) -> None:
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
        identity = {"name": name, "version": version, "description": description}
        if blank := [key for key, given in identity.items() if not given.strip()]:
            raise TypeError(f"App requires non-empty {', '.join(blank)}.")
        shown: dict[str, Any] = {
            **identity,
            "title": title,
            "website_url": website_url,
            "instructions": instructions,
            "icons": icons,
        }
        self._make = partial(
            _Server,
            **shown,
            lifespan=None if lifespan is None else lambda _: lifespan(self),
        )
        declared = {
            "settings": settings,
            "egress": egress,
            "requires": requires,
            "bindings": bindings,
            "wellKnown": well_known,
        }
        _, self._declared = from_json(
            to_json([shown, {k: v for k, v in declared.items() if v is not None}])
        )
        self._tools: dict[str, Tool] = {}
        self._starts: dict[str, _Job] = {}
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
        gets a task. Any other gets the job, and calls the functions that belong to the task.

        Args:
            get: The ``@app.fn.read`` that returns a job by its :class:`TaskId`, or ``None`` when
                there is none. A job has that id, under the same name, and ``state``, a
                :data:`TaskState`. Tasks with the same ``get`` share their ``update``, ``cancel`` and
                ``result``.
        """
        return lambda start: TaskFn(self, start, get)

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
        tools = list(self._tools.values())
        if any(marks_file(tool.parameters) for tool in tools):
            extensions.append(files := Files(tools))
            middleware.append(files.list_tools)
        if self._declared:
            extensions.append(_Declared(self._declared))
        if self._events:
            extensions.append(_Events(self._events))
        if self._starts:
            extensions.append(tasks := _Tasks(self._starts))
            middleware.append(tasks)
        server = self._make(
            tools=tools,
            extensions=extensions,
            middleware=middleware,
            subscriptions=self._changes,
            request_state_security=RequestStateSecurity(
                keys=[os.urandom(32)], bind_principal=_who
            ),
        )
        server.page = page
        return server
