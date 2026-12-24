"""Typed Holon apps on top of the MCP SDK's ``MCPServer``.

Declare functions with ``app.fn``, and test them with ``holon.testing``::

    import asyncio
    from typing import Annotated

    from pydantic import Field
    from typing_extensions import TypedDict

    from holon.app import App, Confirmed, Context, Prompt, ToolError, ask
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

    def confirm_remove(ctx: Context, item: str) -> Prompt[int]:
        if ctx.principal is None:
            raise ToolError("Sign in to change what is on sale.")
        return ask(f"Stop selling {item}?", price_of(item)["cents"])

    @app.fn.destructive(confirm=confirm_remove)
    def remove(confirmed: Confirmed[int], item: Item) -> Price:
        \"\"\"Stop selling an item, and say what it cost.\"\"\"
        del PRICES[item]
        return {"cents": confirmed.value}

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
from contextlib import AbstractAsyncContextManager
from decimal import Decimal
from functools import cached_property, partial
from pathlib import Path
from typing import (
    Annotated,
    Any,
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
from jsonschema import Draft202012Validator
from jsonschema.exceptions import ValidationError as JsonSchemaError
from jsonschema.exceptions import best_match
from jsonschema.protocols import Validator
from mcp.server import CallNext, HandlerResult, MCPServer, ServerRequestContext
from mcp.server.apps import Apps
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
from pydantic import BaseModel, TypeAdapter, ValidationError, create_model
from pydantic.fields import FieldInfo
from pydantic.json_schema import JsonRef, JsonSchemaValue
from pydantic_core import InitErrorDetails, PydanticCustomError, core_schema

from holon._generated import compile_schema, find_additional_properties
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
]

_PAGE_URI = "ui://page"
_BY_NAME = (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)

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


def _is_async(function: Callable[..., Any]) -> bool:
    return inspect.iscoroutinefunction(
        inspect.unwrap(function, stop=inspect.iscoroutinefunction)
    )


def _guarded(effect: _Effect, function: Callable[..., Any]) -> Callable[..., Any]:
    name = function.__name__

    def finished(result: Any) -> Any:
        if isinstance(result, (Iterator, AsyncIterator)):
            _refuse(f"{name} returns an iterator; return a list instead")
        return result

    async def awaited(*args: Any, **kwargs: Any) -> Any:
        with _Running(name, effect):
            return finished(await function(*args, **kwargs))

    def ran(*args: Any, **kwargs: Any) -> Any:
        with _Running(name, effect):
            return finished(function(*args, **kwargs))

    run = awaited if _is_async(function) else ran

    kept = (*functools.WRAPPER_ASSIGNMENTS, "__annotations__")

    @functools.wraps(function, assigned=kept)
    def called(*args: Any, **kwargs: Any) -> Any:
        _check_call(effect, f"{name}, which is declared {effect}")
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
    def __init__(self, offer: Callable[..., Tool]) -> None:
        self._offer = offer

    def _declare(
        self,
        effect: _Effect,
        confirm: Callable[..., Any] | Literal[False],
        options: _Options,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        if confirm is not False and not callable(confirm):
            raise TypeError(
                f"{effect}: confirm must be a callable, which returns the question "
                "to ask first, or False."
            )

        def decorate(function: Callable[..., Any]) -> Callable[..., Any]:
            name = function.__name__
            if hasattr(function, "__holon__"):
                raise TypeError(f"{name} is already declared.")
            if _has_decorator_above(function):
                raise TypeError(
                    f"{name}: put app.fn outermost, above every other decorator."
                )

            @functools.wraps(function)
            def refuse(*_args: Any, **_kwargs: Any) -> NoReturn:
                _refuse(f"{name} asks its caller first, so it runs only as a tool call")

            guarded = _guarded(effect, function)
            made: Callable[..., Any] = refuse if confirm else guarded
            made.__holon__ = self._offer(effect, guarded, confirm, **options)  # type: ignore[attr-defined]
            return made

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
        """Declare a function that changes nothing."""
        decorate = self._declare("read", False, options)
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
        decorate = self._declare("write", confirm, options)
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
        function: Callable[..., Any] | None = None,
        /,
        *,
        confirm: Any = None,
        **options: Unpack[_WriteOptions],
    ) -> Any:
        """Declare a function that can destroy something. ``confirm=False`` runs it without asking."""
        return self._declare("destructive", confirm, options)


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
    def generator_schema(self, schema: core_schema.GeneratorSchema) -> JsonSchemaValue:
        raise TypeError("an iterator is read too late to be checked; use a list.")

    def datetime_schema(self, schema: core_schema.DatetimeSchema) -> JsonSchemaValue:
        if schema.get("tz_constraint") in (None, "naive"):
            raise TypeError(
                "bare or naive datetime is not allowed; use pydantic.AwareDatetime "
                "so wire date-time values always include a timezone offset."
            )
        return super().datetime_schema(schema)

    def time_schema(self, schema: core_schema.TimeSchema) -> JsonSchemaValue:
        if schema.get("tz_constraint") in (None, "naive"):
            raise TypeError(
                "bare or naive time is not allowed; require a timezone offset "
                "or use str, since JSON Schema format 'time' requires an offset."
            )
        return super().time_schema(schema)

    def _is_string_schema(
        self, schema: JsonSchemaValue, seen: frozenset[str] = frozenset()
    ) -> bool:
        if isinstance(ref := schema.get("$ref"), str):
            if ref in seen:
                return False
            try:
                resolved = self.get_schema_from_definitions(JsonRef(ref))
            except KeyError:
                return False
            return resolved is not None and self._is_string_schema(
                resolved, seen | {ref}
            )
        if schema.get("type") == "string" or isinstance(schema.get("const"), str):
            return True
        if (
            isinstance(enum := schema.get("enum"), list)
            and enum
            and all(isinstance(item, str) for item in enum)
        ):
            return True
        if branches := schema.get("anyOf") or schema.get("oneOf"):
            return all(self._is_string_schema(branch, seen) for branch in branches)
        if branches := schema.get("allOf"):
            return any(self._is_string_schema(branch, seen) for branch in branches)
        return False

    def _dict_like_schema(self, schema: core_schema.CoreSchema) -> JsonSchemaValue:
        mapping: Mapping[str, Any] = schema
        keys = (
            self.generate_inner(mapping["keys_schema"]).copy()
            if "keys_schema" in mapping
            else {}
        )
        values = (
            self.generate_inner(mapping["values_schema"]).copy()
            if "values_schema" in mapping
            else {}
        )
        keys.pop("title", None)
        values.pop("title", None)
        if not keys and not values:
            json_schema: JsonSchemaValue = {
                "type": "object",
                "additionalProperties": True,
            }
        else:
            if not self._is_string_schema(keys):
                raise TypeError(
                    "dictionary keys must be strings; JSON objects only have string keys."
                )
            json_schema = {
                "type": "object",
                "additionalProperties": values or True,
            }
            if keys != {"type": "string"}:
                json_schema["propertyNames"] = keys
        self.update_with_validations(
            json_schema, schema, self.ValidationsMapping.object
        )
        return json_schema

    def dict_schema(self, schema: core_schema.DictSchema) -> JsonSchemaValue:
        return self._dict_like_schema(schema)

    def ordered_dict_schema(self, schema: Any) -> JsonSchemaValue:
        return self._dict_like_schema(schema)

    def counter_schema(self, schema: Any) -> JsonSchemaValue:
        return self._dict_like_schema(schema)

    def frozendict_schema(self, schema: Any) -> JsonSchemaValue:
        return self._dict_like_schema(schema)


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


def _number(text: str) -> float:
    # https://json-schema.org/draft/2020-12/json-schema-core#section-4.2.3
    number = Decimal(text)
    return int(number) if number == number.to_integral_value() else float(text)


def _error(loc: tuple[int | str, ...], message: str) -> InitErrorDetails:
    return {
        "type": PydanticCustomError("schema", "{message}", {"message": message}),
        "loc": loc,
        "input": None,
    }


def _schema_errors(error: JsonSchemaError) -> list[InitErrorDetails]:
    path = tuple(error.absolute_path)
    if error.validator == "additionalProperties" and isinstance(
        error.instance, Mapping
    ):
        schema = error.schema if isinstance(error.schema, Mapping) else {}
        if extras := find_additional_properties(error.instance, schema):
            return [
                _error((*path, key), "Extra inputs are not permitted") for key in extras
            ]
    if (
        error.validator == "required"
        and isinstance(error.instance, Mapping)
        and isinstance(error.validator_value, Sequence)
    ):
        missing = [key for key in error.validator_value if key not in error.instance]
        if missing:
            return [_error((*path, key), "Field required") for key in missing]
    if error.validator == "type":
        expected = error.validator_value
        if isinstance(expected, str):
            return [_error(path, f"Input should be a valid {expected}")]
        if isinstance(expected, Sequence):
            return [
                _error(path, f"Input should be one of: {', '.join(map(str, expected))}")
            ]
    if error.validator == "format" and isinstance(error.validator_value, str):
        return [_error(path, f"Input should be a valid {error.validator_value}")]
    return [_error(path, f"the schema's {error.validator} does not allow this")]


class _Function(FuncMetadata):
    names: list[str]
    returns: TypeAdapter[Any]
    input_validator: Validator
    output_validator: Validator

    def validate_arguments(
        self, arguments_to_validate: dict[str, Any]
    ) -> dict[str, Any]:
        check = partial(self.arg_model.model_validate_json, strict=True, extra="forbid")

        def read(given: dict[str, Any]) -> BaseModel:
            try:
                sent = json.dumps(given, allow_nan=False)
            except (TypeError, ValueError) as exc:
                raise ValidationError.from_exception_data(
                    self.arg_model.__name__,
                    [_error((), "Arguments must be valid JSON")],
                    hide_input=True,
                ) from exc
            if schema_error := best_match(
                self.input_validator.iter_errors(json.loads(sent, parse_float=_number))
            ):
                raise ValidationError.from_exception_data(
                    self.arg_model.__name__,
                    _schema_errors(schema_error),
                    hide_input=True,
                )
            try:
                return check(sent)
            except ValidationError:
                return check(json.dumps(json.loads(sent, parse_float=_number)))

        try:
            arguments = read(arguments_to_validate)
        except ValidationError:
            parsed = self.pre_parse_json(arguments_to_validate)
            if parsed == arguments_to_validate:
                raise
            arguments = read(parsed)
        fields = zip(self.names, self.arg_model.model_fields, strict=True)
        return {name: getattr(arguments, field) for name, field in fields}

    def convert_result(self, result: Any) -> CallToolResult | InputRequiredResult:
        if isinstance(result, InputRequiredResult):
            return result
        returned = self.returns.validate_python(
            {"result": result} if self.wrap_output else result,
            from_attributes=True,
            by_name=True,
        )
        sent = self.returns.dump_python(
            returned, mode="json", by_alias=True, warnings="error"
        )
        if error := best_match(self.output_validator.iter_errors(sent)):
            raise ValueError(
                f"result does not match output schema: {error.message}"
            ) from error
        [shown] = sent.values() if self.wrap_output else [sent]
        if not isinstance(shown, str):
            shown = json.dumps(shown, ensure_ascii=False, allow_nan=False)
        return CallToolResult(
            content=[TextContent(type="text", text=shown)], structured_content=sent
        )


def _build(
    effect: _Effect,
    function: Callable[..., Any],
    confirm: Callable[..., Any] | Literal[False],
    title: str | None = None,
    page: bool = False,
    meta: Mapping[str, Any] | None = None,
    idempotent: bool | None = None,
) -> Tool:
    name: str = function.__name__
    # https://modelcontextprotocol.io/specification/2026-07-28/server/tools#tool-names
    if not (checked := validate_tool_name(name)).is_valid:
        raise TypeError(" ".join(checked.warnings))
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
    proven = [
        param
        for param in parameters
        if (get_origin(hints[param]) or hints[param]) is Confirmed
    ]
    if len(proven) != bool(confirm):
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
    if confirm:
        if resolved:
            raise TypeError(
                "a function with confirm takes no Context or Resolve(...); "
                "holon.context.get_context() says who called, and Confirmed.value "
                "holds what confirm passes to ask(question, value)."
            )
        resolved[proven[0]] = (_confirmation(name, confirm, wire), False)
    if wire:
        _stated(schema, "arguments")
    schema.pop("title")
    input_validator = compile_schema(schema, draft=Draft202012Validator)

    shape: Any = hints["return"]
    returns: TypeAdapter[Any] = TypeAdapter(shape)
    result = returns.json_schema(mode="serialization", schema_generator=_Schema)
    root = result.get("$defs", {}).get(result.get("$ref", "")[8:], result)
    if wrapped := root.get("type") != "object":
        returns = TypeAdapter(create_model(name, result=(shape, ...)))
        result = returns.json_schema(mode="serialization", schema_generator=_Schema)
        result.pop("title")
    _stated(result, "returns")
    output_validator = compile_schema(result, draft=Draft202012Validator)

    ours: dict[str, Any] = {"sh.holon/fn": {"effect": effect, "confirm": bool(confirm)}}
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
            output_schema=result,
            wrap_output=wrapped,
            returns=returns,
            input_validator=input_validator,
            output_validator=output_validator,
        ),
        is_async=_is_async(function),
        context_kwarg=context,
        resolved_params=resolved,
        resolver_plans=build_resolver_plans(resolved, set(wire)),
        annotations=ToolAnnotations(
            read_only_hint=effect == "read",
            destructive_hint=None if effect == "read" else effect == "destructive",
            idempotent_hint=idempotent,
        ),
        meta={**own, **ours},
    )


class _Server(MCPServer[Any]):
    page: Path | None = None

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
        self.page = page

    @cached_property
    def fn(self) -> _Fn:
        """Declares the functions this app offers: ``app.fn.read`` for one that changes nothing,
        ``app.fn.write`` for one that changes something, and ``app.fn.destructive`` for one that can
        destroy something. Each is the outermost decorator, and takes ``title``, ``page`` and ``meta``;
        the last two also take ``idempotent``. A function in another module is offered once that module
        is imported. One without ``confirm`` may take a ``Context`` first, which says who called.

        While a function runs, calling a function or another app's tool of a stronger effect is refused.
        A tool without MCP annotations is not noticed, nor is a function that changes data itself, through
        an ordinary function or a resolver, or in a thread it starts: only its author can keep that promise.

        A write or destructive function with ``confirm`` asks its caller first, and one that is destructive
        says ``confirm=False`` to run without asking. ``confirm`` takes the ``Context``, then the function's
        own arguments by the same names, in the same order and with the same defaults, and returns the
        question, or ``ask(question, value)`` to hand the function a value. Nothing else of the function
        runs until the caller accepts. ``confirm`` runs as a read function, and may run again once the
        caller accepts: the function receives the latest value, so name in the question whatever must not
        change in between. A function with ``confirm`` runs only as a tool call; code it shares goes in an
        ordinary function.
        """
        return _Fn(self._offer)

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
        extensions: list[Apps] = []
        if (page := self.page) is not None:
            built, flat = page / "mcp" / "index.html", page / "index.html"

            def read_page() -> str:
                try:
                    return (built if built.is_file() else flat).read_text("utf-8")
                except OSError:
                    raise ResourceError("The app's page has not been built.") from None

            extensions.append(Apps())
            extensions[0].add_resource(
                FunctionResource(uri=_PAGE_URI, name="Page", fn=read_page)
            )
        lifespan = self._lifespan
        server = _Server(
            **self._options,
            tools=list(self._tools.values()),
            lifespan=None if lifespan is None else lambda _: lifespan(self),
            extensions=extensions,
            middleware=[_accept_without_content],
            request_state_security=RequestStateSecurity(
                keys=[os.urandom(32)], bind_principal=_who
            ),
        )
        server.page = page
        return server
