"""The classes the generated modules hold: one per tool list, with a method per tool."""

from __future__ import annotations

import math
import re
import sys
from collections.abc import Awaitable, Callable, Coroutine, Generator, Iterator
from fractions import Fraction
from functools import cache
from types import coroutine
from typing import Any, Concatenate, ParamSpec, Protocol, TypeAlias, TypeVar

from jsonschema import (
    Draft3Validator,
    Draft202012Validator,
    FormatChecker,
    ValidationError,
)
from jsonschema.exceptions import best_match
from jsonschema.protocols import Validator
from jsonschema.validators import extend, validator_for
from mcp.types import CallToolResult
from referencing import Registry


class Caller(Protocol):
    def call_tool(
        self, name: str, arguments: dict[str, Any]
    ) -> Awaitable[CallToolResult]: ...


class Generated(Protocol):
    def __init__(self, caller: Caller) -> None: ...


Listed = TypeVar("Listed", bound=Generated)
Arguments = ParamSpec("Arguments")
Output = TypeVar("Output")
Method: TypeAlias = Callable[
    Concatenate[Listed, Arguments], Coroutine[Any, Any, Output]
]


class _Naming:
    @coroutine
    def call_tool(
        self, name: str, arguments: dict[str, Any]
    ) -> Generator[tuple[str, dict[str, Any]], CallToolResult, CallToolResult]:
        return (yield name, arguments)


def named(
    listed: type[Listed],
    method: Method[Listed, Arguments, object],
    *args: Arguments.args,
    **kwargs: Arguments.kwargs,
) -> tuple[str, dict[str, Any]]:
    """The name and arguments that calling ``method`` sends."""
    call = method(listed(_Naming()), *args, **kwargs)
    name, arguments = call.send(None)
    call.close()
    return name, arguments


def definitions(listed: type[Generated]) -> list[dict[str, Any]]:
    return list(getattr(sys.modules[listed.__module__], "TOOLS", ()))


def definition(listed: type[Generated], name: str) -> dict[str, Any] | None:
    return next((tool for tool in definitions(listed) if tool["name"] == name), None)


_RE_TIME = re.compile(
    r"^(\d{2}):(\d{2}):(\d{2})(?:\.\d+)?(?:[Zz]|[+-](\d{2}):(\d{2}))$",
    re.ASCII,
)


def _is_time(value: object) -> bool:
    if not isinstance(value, str):
        return True
    match = _RE_TIME.fullmatch(value)
    if match is None:
        return False
    hour, minute, second, off_h, off_m = match.groups()
    return (
        int(hour) <= 23
        and int(minute) <= 59
        and int(second) <= 59
        and (off_h is None or (int(off_h) <= 23 and int(off_m) <= 59))
    )


@cache
def _format_checker(stock: type[Validator]) -> FormatChecker:
    checker = FormatChecker(stock.FORMAT_CHECKER.checkers)
    if stock is not Draft3Validator:
        checker.checks("time")(_is_time)
    return checker


def _multiple_of(
    validator: Validator, divisor: float, instance: Any, schema: object
) -> Iterator[ValidationError]:
    """``multipleOf`` in decimal, where 1.1 is a multiple of 0.01."""
    if validator.is_type(instance, "number") and (
        (isinstance(instance, float) and not math.isfinite(instance))
        or Fraction(str(instance)) % Fraction(str(divisor))
    ):
        yield ValidationError(f"{instance!r} is not a multiple of {divisor}")


@cache
def _validator(listed: type[Generated], name: str) -> Validator | None:
    schema = (definition(listed, name) or {}).get("outputSchema")
    if schema is None:
        return None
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
        format_checker=_format_checker(stock),
    )


def validate(listed: type[Generated], name: str, value: Any, label: str) -> None:
    validator = _validator(listed, name)
    if validator is not None and (error := best_match(validator.iter_errors(value))):
        raise ValueError(f"Invalid {label}: {error.message}") from error
