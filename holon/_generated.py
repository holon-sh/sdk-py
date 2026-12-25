"""The classes the generated modules hold: one per tool list, with a method per tool."""

from __future__ import annotations

import ipaddress
import math
import re
import sys
from collections.abc import (
    Awaitable,
    Callable,
    Coroutine,
    Generator,
    Iterator,
    Mapping,
)
from datetime import datetime, time
from fractions import Fraction
from functools import cache
from types import coroutine
from typing import Any, Concatenate, ParamSpec, Protocol, TypeAlias, TypeVar, cast

from jsonschema import (
    Draft3Validator,
    Draft202012Validator,
    FormatChecker,
    ValidationError,
)
from jsonschema.exceptions import SchemaError, best_match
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


# RFC 3339 section 5.6 full-time/date-time (fromisoformat allows missing seconds/offset and +00:60).
_RFC3339_TIME = r"\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:[Zz]|[+-](?:[01]\d|2[0-3]):[0-5]\d)"
_RE_TIME = re.compile(f"^{_RFC3339_TIME}$", re.ASCII)
_RE_DATETIME = re.compile(rf"^\d{{4}}-\d{{2}}-\d{{2}}[Tt]{_RFC3339_TIME}$", re.ASCII)
# RFC 4122 / 9562 canonical hyphenated 36-char UUID.
_RE_UUID = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$",
    re.ASCII,
)
# RFC 5321 section 4.1.2 dot-string or quoted-string local part and domain label.
_RE_EMAIL_LOCAL = re.compile(
    r"^(?:[A-Za-z0-9!#$%&'*+/=?^_`{|}~-]+(?:\.[A-Za-z0-9!#$%&'*+/=?^_`{|}~-]+)*"
    r'|"(?:[\x20\x21\x23-\x5b\x5d-\x7e]|\\[\x20-\x7e])*")$',
    re.ASCII,
)
_RE_DOMAIN_LABEL = re.compile(
    r"^[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?$", re.ASCII
)


def _is_time(value: object) -> bool:
    return not isinstance(value, str) or (
        _RE_TIME.fullmatch(value) is not None
        and time.fromisoformat(value.upper()) is not None
    )


def _is_datetime(value: object) -> bool:
    return not isinstance(value, str) or (
        _RE_DATETIME.fullmatch(value) is not None
        and datetime.fromisoformat(value.upper()) is not None
    )


def _is_uuid(value: object) -> bool:
    return not isinstance(value, str) or _RE_UUID.fullmatch(value) is not None


def _is_email(value: object) -> bool:
    if not isinstance(value, str):
        return True
    local, sep, domain = value.rpartition("@")
    if (
        not sep
        or len(value) > 254
        or not (1 <= len(local) <= 64)
        or not (1 <= len(domain) <= 253)
        or _RE_EMAIL_LOCAL.fullmatch(local) is None
    ):
        return False
    if domain.startswith("[") and domain.endswith("]"):
        inner = domain[1:-1]
        if inner[:5].lower() == "ipv6:":
            return ipaddress.IPv6Address(inner[5:]).scope_id is None
        return bool(ipaddress.IPv4Address(inner))
    return all(
        _RE_DOMAIN_LABEL.fullmatch(label) is not None for label in domain.split(".")
    )


@cache
def _format_checker(stock: type[Validator]) -> FormatChecker:
    checker = FormatChecker(())
    checker.checkers.update(stock.FORMAT_CHECKER.checkers)
    if stock is not Draft3Validator:
        checker.checks("time", raises=ValueError)(_is_time)
    checker.checks("date-time", raises=ValueError)(_is_datetime)
    checker.checks("uuid")(_is_uuid)
    checker.checks("email", raises=ValueError)(_is_email)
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
def _exact_validator(stock: type[Validator]) -> type[Validator]:
    inexact = Draft202012Validator.VALIDATORS["multipleOf"]
    exact: type[Validator] = extend(
        stock,
        {
            keyword: _multiple_of
            for keyword, check in stock.VALIDATORS.items()
            if check is inexact
        },
    )
    base_evolve = cast(Any, exact).evolve

    def _evolve(self: Any, **changes: Any) -> Any:
        schema = changes.get("schema", self.schema)
        if not isinstance(schema, Mapping) or "$schema" not in schema:
            return base_evolve(self, **changes)
        selected = validator_for(schema, default=stock)
        format_checker = changes.get(
            "format_checker",
            _format_checker(selected)
            if selected is not stock and self.format_checker is not None
            else self.format_checker,
        )
        return cast(Any, _exact_validator(selected))(
            schema=schema,
            resolver=changes.get("resolver", self._ref_resolver),
            format_checker=format_checker,
            registry=changes.get("registry", self._registry),
            _resolver=changes.get("_resolver", self._resolver),
        )

    cast(Any, exact).evolve = _evolve
    return exact


def compile_schema(
    schema: dict[str, Any], *, draft: type[Validator] | None = None
) -> Validator:
    stock = draft or validator_for(schema)
    formats = _format_checker(stock)
    meta_validator = validator_for(stock.META_SCHEMA, default=stock)(
        stock.META_SCHEMA, format_checker=formats
    )
    for error in meta_validator.iter_errors(schema):
        raise SchemaError.create_from(error)
    # A subschema's validator is looked up by $schema again, which would undo the extension.
    return _exact_validator(stock)(
        {key: value for key, value in schema.items() if key != "$schema"},
        registry=Registry(),
        format_checker=formats,
    )


@cache
def _validator(listed: type[Generated], name: str) -> Validator | None:
    schema = (definition(listed, name) or {}).get("outputSchema")
    if schema is None:
        return None
    return compile_schema(schema)


def validate(listed: type[Generated], name: str, value: Any, label: str) -> None:
    validator = _validator(listed, name)
    if validator is not None and (error := best_match(validator.iter_errors(value))):
        raise ValueError(f"Invalid {label}: {error.message}") from error
