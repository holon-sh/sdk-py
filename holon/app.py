"""Typed Holon apps on top of the MCP SDK's ``MCPServer``.

Declare functions with ``fn``, list them on an ``App``, and test them with ``holon.testing``::

    import asyncio
    from typing import Annotated

    from pydantic import Field
    from typing_extensions import TypedDict

    from holon.app import App, Confirmed, Context, Prompt, ask, fn
    from holon.testing import connect

    PRICES = {"tea": 450}
    Item = Annotated[str, Field(description="An item on sale.")]

    class Price(TypedDict):
        cents: int

    @fn.read
    def price_of(item: Item) -> Price:
        \"\"\"Look up what an item costs.\"\"\"
        return {"cents": PRICES[item]}

    def confirm_remove(ctx: Context, item: str) -> Prompt[int]:
        return ask(f"Stop selling {item}?", PRICES[item])

    @fn.destructive(confirm=confirm_remove)
    def remove(confirmed: Confirmed[int], item: Item) -> Price:
        \"\"\"Stop selling an item, and say what it cost.\"\"\"
        del PRICES[item]
        return {"cents": confirmed.value}

    app = App(
        "com.example/orders",
        version="0.1.0",
        description="Customer orders",
        functions=[price_of, remove],
    )

    async def sell_and_remove() -> None:
        async with connect(app, principal={"subject": "ada"}) as ada:
            assert await ada.call(price_of, item="tea") == {"cents": 450}
            sure = ada.confirm("Stop selling tea?")
            assert await sure.call(remove, item="tea") == {"cents": 450}

    def test_orders() -> None:
        asyncio.run(sell_and_remove())
"""

import copy
import dataclasses
import functools
import inspect
import json
import os
import types
import typing
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from functools import partial
from pathlib import Path
from typing import (
    Annotated,
    Any,
    ClassVar,
    Concatenate,
    Generic,
    Literal,
    NoReturn,
    ParamSpec,
    TypeAlias,
    TypedDict,
    TypeVar,
    Unpack,
    get_args,
    get_origin,
    overload,
)
from uuid import uuid4

import anyio.to_thread
from jsonschema import Draft202012Validator, FormatChecker
from jsonschema.exceptions import best_match
from jsonschema.protocols import Validator
from jsonschema.validators import create
from mcp.server import CallNext, HandlerResult, MCPServer, ServerRequestContext
from mcp.server.apps import APP_MIME_TYPE, Apps
from mcp.server.mcpserver import Context as McpContext
from mcp.server.mcpserver import Elicit, Resolve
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
from mcp.shared.exceptions import NoBackChannelError
from mcp.shared.inbound import find_invalid_x_mcp_header
from mcp.shared.tool_name_validation import validate_tool_name
from mcp.types import (
    CallToolResult,
    Icon,
    InputRequiredResult,
    TextContent,
    ToolAnnotations,
)
from pydantic import BaseModel, TypeAdapter, ValidationError
from pydantic.json_schema import JsonSchemaValue
from pydantic_core import core_schema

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

__all__ = [
    "App",
    "Confirmed",
    "Context",
    "Prompt",
    "ToolError",
    "ask",
    "fn",
]

_PAGE_URI = "ui://page"
_BY_NAME = (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
_APP_FILE = Path(__file__).resolve()

P = ParamSpec("P")
R = TypeVar("R")
T = TypeVar("T")
T_co = TypeVar("T_co", covariant=True)
_F = TypeVar("_F", bound=Callable[..., Any])

Context: TypeAlias = Annotated[RequestContext, Resolve(get_context)]
"""Annotates a first parameter that receives who the call comes from. Callers do not see or fill it."""


@dataclasses.dataclass(frozen=True)
class Confirmed(Generic[T_co]):
    """What a function receives once the caller accepted the question ``confirm`` asked.

    ``value`` is what ``confirm`` passed to ``ask``. ``holon.context.get_context()`` says who accepted.
    """

    value: T_co


@dataclasses.dataclass(frozen=True)
class Prompt(Generic[T_co]):
    """The question ``confirm`` asks, and the value the function receives once it is accepted."""

    question: str
    value: T_co

    def __post_init__(self) -> None:
        if not self.question.strip():
            raise ValueError("Confirmation question must be a non-empty string.")


@overload
def ask(question: str) -> Prompt[None]: ...
@overload
def ask(question: str, value: T) -> Prompt[T]: ...
def ask(question: str, value: Any = None) -> Prompt[Any]:
    """Ask the caller ``question`` before the function runs, and hand it ``value`` as ``Confirmed.value``."""
    return Prompt(question, value)


_Confirm: TypeAlias = Callable[
    Concatenate[RequestContext, P], Prompt[T] | Awaitable[Prompt[T]]
]
_ConfirmText: TypeAlias = Callable[Concatenate[RequestContext, P], str | Awaitable[str]]
_Confirming: TypeAlias = Callable[
    [Callable[Concatenate[Confirmed[T], P], R]],
    Callable[Concatenate[Confirmed[T], P], R],
]


class _Options(TypedDict, total=False):
    title: str | None
    page: bool
    meta: Mapping[str, Any] | None


class _WriteOptions(_Options, total=False):
    idempotent: bool | None


@dataclasses.dataclass(frozen=True)
class _Declared:
    effect: _Effect
    function: Callable[..., Any]
    made: Callable[..., Any]
    confirm: Callable[..., Any] | Literal[False]
    title: str | None = None
    page: bool = False
    meta: Mapping[str, Any] | None = None
    idempotent: bool | None = None


def _declared(given: Any) -> _Declared:
    declared: _Declared | None = getattr(given, "__holon__", None)
    label = getattr(given, "__name__", repr(given))
    if declared is None:
        raise TypeError(
            f"{label} must be decorated with @fn.read, @fn.write, or @fn.destructive."
        )
    if declared.made is given:
        return declared
    if declared.made is getattr(given, "__func__", None):
        bound = types.MethodType(declared.function, given.__self__)
        return dataclasses.replace(declared, function=bound)
    raise TypeError(
        f"{label} was wrapped after being declared {declared.effect}; "
        f"put @fn.{declared.effect} outermost."
    )


def _is_async(function: Callable[..., Any]) -> bool:
    return inspect.iscoroutinefunction(
        inspect.unwrap(function, stop=inspect.iscoroutinefunction)
    )


def _guarded(effect: _Effect, function: Callable[..., Any]) -> Callable[..., Any]:
    name = function.__name__

    async def awaited(*args: Any, **kwargs: Any) -> Any:
        with _Running(name, effect):
            return await function(*args, **kwargs)

    def ran(*args: Any, **kwargs: Any) -> Any:
        with _Running(name, effect):
            return function(*args, **kwargs)

    run = awaited if _is_async(function) else ran

    @functools.wraps(function)
    def called(*args: Any, **kwargs: Any) -> Any:
        _check_call(effect, f"{name}, which is declared {effect}")
        return run(*args, **kwargs)

    return called


def _declare(
    effect: _Effect,
    confirm: Callable[..., Any] | Literal[False],
    options: _Options,
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    if confirm is not False and not callable(confirm):
        raise TypeError(f"{effect}: confirm must be a callable or False.")

    def decorate(function: Callable[..., Any]) -> Callable[..., Any]:
        if hasattr(function, "__holon__"):
            raise TypeError(
                f"{function.__name__} is already declared; "
                "a function may only be declared once."
            )

        @functools.wraps(function)
        def refuse(*_args: Any, **_kwargs: Any) -> NoReturn:
            _refuse(
                f"{function.__name__} asks its caller first, "
                "so it runs only as a tool call"
            )

        guarded = _guarded(effect, function)
        made: Callable[..., Any] = refuse if confirm else guarded
        made.__holon__ = _Declared(  # type: ignore[attr-defined]
            effect, guarded, made, confirm, **options
        )
        return made

    return decorate


class _Fn:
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
        """Declare a function that changes nothing."""
        decorate = _declare("read", False, options)
        return decorate if function is None else decorate(function)

    @overload
    def write(self, function: _F, /) -> _F: ...
    @overload
    def write(
        self, /, *, confirm: _Confirm[P, T], **options: Unpack[_WriteOptions]
    ) -> _Confirming[T, P, R]: ...
    @overload
    def write(
        self, /, *, confirm: _ConfirmText[P], **options: Unpack[_WriteOptions]
    ) -> _Confirming[None, P, R]: ...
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
        decorate = _declare("write", confirm, options)
        return decorate if function is None else decorate(function)

    @overload
    def destructive(
        self, /, *, confirm: _Confirm[P, T], **options: Unpack[_WriteOptions]
    ) -> _Confirming[T, P, R]: ...
    @overload
    def destructive(
        self, /, *, confirm: _ConfirmText[P], **options: Unpack[_WriteOptions]
    ) -> _Confirming[None, P, R]: ...
    @overload
    def destructive(
        self, /, *, confirm: Literal[False], **options: Unpack[_WriteOptions]
    ) -> Callable[[_F], _F]: ...
    def destructive(
        self,
        /,
        *,
        confirm: Callable[..., Any] | Literal[False],
        **options: Unpack[_WriteOptions],
    ) -> Any:
        """Declare a function that can destroy something. ``confirm=False`` runs it without asking."""
        return _declare("destructive", confirm, options)


fn = _Fn()
"""Declares the functions an app offers: ``@fn.read``, ``@fn.write`` and ``@fn.destructive``.

While a function runs, calling a function or another app's tool of a stronger effect is refused. A
tool without MCP annotations is not noticed, nor is a function that changes data itself, through an
ordinary function or a resolver, or in a thread it starts: only its author can keep that promise.

``confirm`` takes the ``Context``, then the function's own arguments by the same names and in
the same order, and returns the question, or ``ask(question, value)`` to hand the function a value.
Nothing else of the function runs until the caller accepts.
``confirm`` runs as a read function, and may run again once the caller accepts: the function receives
the latest value, so name in the question whatever must not change in between. A function with
``confirm`` runs only as a tool call; code it shares goes in an ordinary function.
"""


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
            f"then any of the function's arguments by name: {wire}."
        )

    async def prompt(**arguments: Any) -> Any:
        asking = partial(confirm, get_context(), **copy.deepcopy(arguments))
        with _Running(f"{name}'s confirm", "read"):
            asked = await anyio.to_thread.run_sync(asking)
            if inspect.isawaitable(asked):
                asked = await asked
            return ask(asked) if isinstance(asked, str) else asked

    prompt.__signature__ = inspect.Signature(read[1:])  # type: ignore[attr-defined]

    def question(asked: Annotated[Prompt[Any], Resolve(prompt)]) -> Elicit[_Unfilled]:
        return Elicit(asked.question, _Unfilled)

    question.__module__, question.__qualname__ = "confirm", name

    def confirmed(
        asked: Annotated[Prompt[Any], Resolve(prompt)],
        answer: Annotated[ElicitationResult[_Unfilled], Resolve(question)],
    ) -> Confirmed[Any]:
        if not isinstance(answer, AcceptedElicitation):
            raise ToolError(f"{name} was not confirmed, so it did nothing.")
        return Confirmed(asked.value)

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
        if issubclass(schema["cls"], Confirmed):
            raise TypeError("only confirm gives a Confirmed; callers cannot send one.")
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


def _is_object(schema: Mapping[str, Any], defs: Mapping[str, Any]) -> bool:
    if "$ref" in schema:
        return _is_object(defs[schema["$ref"].removeprefix("#/$defs/")], defs)
    branches = schema.get("anyOf") or schema.get("oneOf") or ()
    return schema.get("type") == "object" or (
        bool(branches) and all(_is_object(branch, defs) for branch in branches)
    )


_FORMATS = FormatChecker(("date",))
_KEYWORDS = "$ref properties additionalProperties items prefixItems anyOf oneOf type const enum required format"
_Listed: type[Validator] = create(
    meta_schema=Draft202012Validator.META_SCHEMA,
    validators={
        keyword: Draft202012Validator.VALIDATORS[keyword]
        for keyword in _KEYWORDS.split()
    },
)


@_FORMATS.checks("date-time")
def _names_a_day(text: object) -> bool:
    # https://docs.pydantic.dev/latest/api/standard_library_types/#datetime-types
    return "-" in str(text)[1:]


class _Function(FuncMetadata):
    listed: Validator
    names: list[str]
    returns: TypeAdapter[Any] | None = None

    def validate_arguments(
        self, arguments_to_validate: dict[str, Any]
    ) -> dict[str, Any]:
        error = best_match(self.listed.iter_errors(arguments_to_validate))
        arguments = self.arg_model.model_validate_json(
            json.dumps(arguments_to_validate, allow_nan=False),
            strict=error is not None,
            extra="forbid",
        )
        if error:
            raise ValidationError.from_exception_data(
                self.arg_model.__name__,
                [
                    {
                        "type": "value_error",
                        "loc": tuple(error.absolute_path),
                        "input": None,
                        "ctx": {
                            "error": f"the schema's {error.validator} does not allow this"
                        },
                    }
                ],
                hide_input=True,
            )
        fields = zip(self.names, self.arg_model.model_fields, strict=True)
        return {name: getattr(arguments, field) for name, field in fields}

    def convert_result(self, result: Any) -> CallToolResult | InputRequiredResult:
        if isinstance(result, InputRequiredResult):
            return result
        if self.returns is None:
            return CallToolResult(content=[])
        sent = self.returns.dump_python(
            self.returns.validate_python(result, from_attributes=True, by_name=True),
            mode="json",
            by_alias=True,
        )
        if self.output_schema is None:
            return CallToolResult(content=[TextContent(type="text", text=sent)])
        text = json.dumps(sent, allow_nan=False)
        return CallToolResult(
            content=[TextContent(type="text", text=text)], structured_content=sent
        )


def _tool(declared: _Declared) -> Tool:
    name: str = declared.function.__name__
    try:
        return _build(name, declared)
    except Exception as error:
        raise TypeError(f"{name}: {error}") from error


def _build(name: str, declared: _Declared) -> Tool:
    function = declared.function
    # https://modelcontextprotocol.io/specification/2026-07-28/server/tools#tool-names
    if not (checked := validate_tool_name(name)).is_valid:
        raise TypeError(" ".join(checked.warnings))
    if not (description := (inspect.getdoc(function) or "").strip()):
        raise TypeError("needs a docstring, which is what a model reads to choose it.")

    parameters = inspect.signature(function).parameters
    hints = typing.get_type_hints(function, include_extras=True)
    if any(param.kind not in _BY_NAME for param in parameters.values()):
        raise TypeError("callers pass arguments by name; write each parameter out.")
    if untyped := [each for each in (*parameters, "return") if each not in hints]:
        raise TypeError(
            f"write the type of {', '.join(untyped)}, so callers know what to send and expect."
        )
    proven = [
        param
        for param in parameters
        if (get_origin(hints[param]) or hints[param]) is Confirmed
    ]
    if len(proven) != bool(declared.confirm):
        raise TypeError(
            "a function takes one Confirmed[...] parameter if it sets confirm, and none otherwise."
        )
    context = find_context_parameter(function)
    resolved = find_resolved_parameters(function)
    if any(hasattr(marker.fn, "__holon__") for marker, _ in resolved.values()):
        raise TypeError("Resolve(...) takes an ordinary function, not a declared one.")
    wire = [param for param in parameters if param not in (*proven, context, *resolved)]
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
    if declared.confirm:
        if any(marker.fn is not get_context for marker, _ in resolved.values()):
            raise TypeError(
                "a function with confirm takes no Resolve(...) of its own; "
                "load it in confirm and pass it on with ask(question, value)."
            )
        resolved[proven[0]] = (_confirmation(name, declared.confirm, wire), False)
    if wire:
        _stated(schema, "arguments")
    Draft202012Validator.check_schema(schema, format_checker=FormatChecker(()))
    schema.pop("title")

    returns: TypeAdapter[Any] = TypeAdapter(hints["return"])
    result = returns.json_schema(mode="serialization", schema_generator=_Schema)
    written = "text" if returns.core_schema["type"] in ("str", "literal") else "object"
    kind = {"null": "void", "string": written}.get(result.get("type", ""), "object")
    if kind == "object":
        if not _is_object(result, result.get("$defs", {})):
            raise TypeError(
                "a function returns an object, text (str or string literals), or nothing; "
                "for a value that may be missing, use an optional field or raise ToolError."
            )
        _stated(result, "result")

    meta: dict[str, Any] = {
        "sh.holon/fn": {
            "effect": declared.effect,
            "output": kind,
            "confirm": bool(declared.confirm),
        }
    }
    if meta.keys() & (own := declared.meta or {}).keys():
        raise TypeError("meta cannot set 'sh.holon/fn'.")
    if declared.page:
        meta["ui"] = {**own.get("ui", {}), "resourceUri": _PAGE_URI}
    return Tool(
        fn=function,
        name=name,
        title=declared.title,
        description=description,
        parameters=schema,
        fn_metadata=_Function(
            arg_model=arguments,
            listed=_Listed(schema, format_checker=_FORMATS),
            names=wire,
            output_schema={"type": "object", **result} if kind == "object" else None,
            returns=None if kind == "void" else returns,
        ),
        is_async=_is_async(function),
        context_kwarg=context,
        resolved_params=resolved,
        resolver_plans=build_resolver_plans(resolved, set(wire)),
        annotations=ToolAnnotations(
            read_only_hint=declared.effect == "read",
            destructive_hint=(
                None if declared.effect == "read" else declared.effect == "destructive"
            ),
            idempotent_hint=declared.idempotent,
        ),
        meta={**own, **meta},
    )


def _caller_directory() -> Path | None:
    frame = inspect.currentframe()
    try:
        while frame is not None:
            filename = frame.f_code.co_filename
            if filename == __file__:
                frame = frame.f_back
                continue
            if not filename or (filename.startswith("<") and filename.endswith(">")):
                return None
            try:
                if Path(filename).resolve() == _APP_FILE:
                    frame = frame.f_back
                    continue
            except OSError:
                pass
            return Path(os.path.abspath(filename)).parent
    finally:
        del frame
    return None


def _server_defaults() -> Mapping[str, Any]:
    directory = _caller_directory()
    if directory is None:
        return {}
    candidates = [directory / "server.json"]
    if directory.name == "src":
        candidates.append(directory.parent / "server.json")
    for path in candidates:
        try:
            text = path.read_text(encoding="utf-8")
        except (FileNotFoundError, IsADirectoryError):
            continue
        except OSError:
            return {}
        try:
            data = json.loads(text)
        except json.JSONDecodeError as error:
            raise ValueError(f"{path} is not valid JSON: {error}") from error
        if not isinstance(data, Mapping):
            raise TypeError(f"{path} must contain a JSON object.")
        return data
    return {}


def _non_empty_text(value: Any) -> str | None:
    return value if isinstance(value, str) and value.strip() else None


def _resolve_metadata(
    name: str | None,
    version: str | None,
    description: str | None,
    title: str | None,
    website_url: str | None,
) -> tuple[str, str, str, str | None, str | None]:
    if None in (name, version, description, title, website_url):
        defaults = _server_defaults()
        name = _non_empty_text(defaults.get("name")) if name is None else name
        version = (
            _non_empty_text(defaults.get("version")) if version is None else version
        )
        description = (
            _non_empty_text(defaults.get("description"))
            if description is None
            else description
        )
        title = _non_empty_text(defaults.get("title")) if title is None else title
        website_url = (
            _non_empty_text(defaults.get("websiteUrl"))
            if website_url is None
            else website_url
        )
    valid_name = _non_empty_text(name)
    valid_version = _non_empty_text(version)
    valid_description = _non_empty_text(description)
    if valid_name is None or valid_version is None or valid_description is None:
        missing = [
            field
            for field, value in (
                ("name", valid_name),
                ("version", valid_version),
                ("description", valid_description),
            )
            if value is None
        ]
        fields = ", ".join(missing)
        pronoun = "it" if len(missing) == 1 else "them"
        raise TypeError(
            f"App requires non-empty {fields}; "
            f"pass {pronoun} to App(...) or declare {pronoun} in server.json."
        )
    return valid_name, valid_version, valid_description, title, website_url


class App(MCPServer[Any]):
    """An MCP server offering the ``functions`` declared with ``fn``.

    ``page`` is the directory of the app's built page, which functions declared with ``page=True``
    show. Omitted ``name``, ``version``, ``description``, ``title``, and ``website_url`` fall back
    to ``server.json`` beside the caller, or one directory up from ``src/``.
    """

    __holon_app__: ClassVar[Literal[True]] = True

    def __init__(
        self,
        name: str | None = None,
        *,
        version: str | None = None,
        description: str | None = None,
        functions: Sequence[Callable[..., Any]] = (),
        page: Path | None = None,
        title: str | None = None,
        instructions: str | None = None,
        website_url: str | None = None,
        icons: list[Icon] | None = None,
        lifespan: "Callable[[App], AbstractAsyncContextManager[Any]] | None" = None,
    ) -> None:
        name, version, description, title, website_url = _resolve_metadata(
            name, version, description, title, website_url
        )
        self.page = page
        tools: dict[str, Tool] = {}
        for given in functions:
            declared = _declared(given)
            tool = _tool(declared)
            if declared.page and page is None:
                raise TypeError(
                    f"{tool.name} sets page=True, but this App was created without page=..."
                )
            if tools.setdefault(tool.name, tool) is not tool:
                raise TypeError(
                    f"{tool.name} is listed twice on this app; tool names must be unique."
                )
        extensions: list[Apps] = []
        if page is not None:
            mcp_index = page / "mcp" / "index.html"
            flat_index = page / "index.html"

            def read_page() -> str:
                try:
                    index = mcp_index if mcp_index.is_file() else flat_index
                    return index.read_text(encoding="utf-8")
                except OSError:
                    raise ResourceError("The app's page has not been built.") from None

            extensions.append(Apps())
            extensions[0].add_resource(
                FunctionResource.from_function(
                    read_page, uri=_PAGE_URI, name="Page", mime_type=APP_MIME_TYPE
                )
            )
        super().__init__(
            name=name,
            version=version,
            description=description,
            title=title,
            instructions=instructions,
            website_url=website_url,
            icons=icons,
            tools=list(tools.values()),
            lifespan=None if lifespan is None else lambda _: lifespan(self),
            extensions=extensions,
            middleware=[_accept_without_content],
            request_state_security=RequestStateSecurity(
                keys=[os.urandom(32)], bind_principal=_who
            ),
        )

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
            raise UnexpectedToolError(
                f"{name} failed. The app's logs have the cause, under {uuid4()}."
            ) from error
        except ToolError as error:
            cause = error.__cause__
            if not isinstance(cause, ValidationError):
                raise ToolError(str(cause or error)) from cause
            wrong = "; ".join(
                f"{'.'.join(map(str, each['loc']))}: {each['msg']}"
                for each in cause.errors()
            )
            raise ToolError(f"Invalid arguments: {wrong}") from cause
