"""The classes the generated modules hold: one per tool list, with a method per tool."""

from __future__ import annotations

import math
import sys
from collections.abc import Callable, Coroutine, Generator, Iterator
from fractions import Fraction
from functools import cache
from types import coroutine
from typing import Any, Protocol

from jsonschema import Draft202012Validator, FormatChecker, ValidationError
from jsonschema.exceptions import best_match
from jsonschema.protocols import Validator
from jsonschema.validators import extend, validator_for
from mcp.types import CallToolResult
from referencing import Registry

RESERVED = ("tools", "tasks", "resources", "events")


class Caller(Protocol):
    async def call_tool(
        self, name: str, arguments: dict[str, Any] | None = None
    ) -> CallToolResult: ...


class Generated(Protocol):
    def __init__(self: object, caller: Caller) -> None: ...


@coroutine
def _hand_over(
    name: str, arguments: dict[str, Any]
) -> Generator[tuple[str, dict[str, Any]], CallToolResult, CallToolResult]:
    return (yield name, arguments)


class _Naming:
    async def call_tool(
        self, name: str, arguments: dict[str, Any] | None = None
    ) -> CallToolResult:
        return await _hand_over(name, arguments or {})


def named(
    listed: type[Generated],
    method: Callable[..., Coroutine[Any, Any, object]],
    /,
    *args: Any,
    **kwargs: Any,
) -> tuple[str, dict[str, Any]]:
    """The name and arguments that calling ``method`` sends."""
    call = method(listed(_Naming()), *args, **kwargs)
    name, arguments = call.send(None)
    call.close()
    return name, arguments


def definition(listed: type[Generated], name: str) -> dict[str, Any] | None:
    tools = sys.modules[listed.__module__].TOOLS
    return next((tool for tool in tools if tool["name"] == name), None)


def _multiple_of(
    validator: Validator, divisor: float, instance: Any, schema: object
) -> Iterator[ValidationError]:
    """``multipleOf`` in decimal, where 1.1 is a multiple of 0.01."""
    if validator.is_type(instance, "number") and (
        (isinstance(instance, float) and not math.isfinite(instance))
        or Fraction(str(instance)) % Fraction(str(divisor))
    ):
        yield ValidationError(f"{instance!r} is not a multiple of {divisor}")


def resolved(schema: dict[str, Any], within: dict[str, Any]) -> dict[str, Any]:
    """``schema``, or what its ``$ref`` names in the ``$defs`` of ``within``."""
    named: dict[str, Any] = within.get("$defs", {})
    seen: set[str] = set()
    while (ref := str(schema.get("$ref", ""))[8:]) in named and ref not in seen:
        seen.add(ref)
        schema = named[ref]
    return schema


def rows(result: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """The schema of the items of each list that an object with the schema ``result`` holds, by property."""
    members = {
        name: resolved(member, result)
        for name, member in resolved(result, result).get("properties", {}).items()
    }
    return {
        name: member.get("items", {})
        for name, member in members.items()
        if member.get("type") == "array"
    }


@cache
def _validator(
    listed: type[Generated], name: str, *, row: bool = False
) -> Validator | None:
    schema = (definition(listed, name) or {}).get("outputSchema")
    if schema is None:
        return None
    if row:
        [items] = rows(schema).values()
        schema = {**items, "$defs": schema.get("$defs", {})}
    stock = validator_for(schema)
    stock.check_schema(schema)
    inexact = Draft202012Validator.VALIDATORS["multipleOf"]
    exact: type[Validator] = extend(
        stock,
        {
            keyword: _multiple_of
            for keyword, check in stock.VALIDATORS.items()
            if check is inexact
        },
    )
    # A subschema's validator is looked up by $schema again, which would undo the extension.
    return exact(
        {key: value for key, value in schema.items() if key != "$schema"},
        registry=Registry(),
        format_checker=FormatChecker(),
    )


def validate(
    listed: type[Generated], name: str, value: Any, label: str, *, row: bool = False
) -> None:
    """Check ``value`` against the tool's output schema, or as one ``row`` of the list in it."""
    validator = _validator(listed, name, row=row)
    if validator is not None and (error := best_match(validator.iter_errors(value))):
        raise ValueError(f"Invalid {label}: {error.message}") from error
