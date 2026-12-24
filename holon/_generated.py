"""The classes the generated modules hold: one per tool list, with a method per tool."""

from __future__ import annotations

import ipaddress
import math
import re
import sys
from collections.abc import Awaitable, Callable, Coroutine, Generator, Iterator, Mapping
from datetime import date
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
from jsonschema.exceptions import SchemaError, best_match
from jsonschema.protocols import Validator
from jsonschema.validators import extend, validator_for
from mcp.types import CallToolResult
from pydantic_core import SchemaError as PydanticSchemaError
from pydantic_core import SchemaValidator, core_schema
from pydantic_core import ValidationError as PydanticValidationError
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
_RE_DATETIME = re.compile(r"^(\d{4}-\d{2}-\d{2})[Tt](.+)$", re.ASCII)
_RE_UUID = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$",
    re.ASCII,
)
_RE_EMAIL_LOCAL = re.compile(
    r"^[A-Za-z0-9!#$%&'*+/=?^_`{|}~-]+(?:\.[A-Za-z0-9!#$%&'*+/=?^_`{|}~-]+)*$",
    re.ASCII,
)
_RE_EMAIL_QUOTED = re.compile(
    r'^"(?:[\x20\x21\x23-\x5b\x5d-\x7e]|\\[\x20-\x7e])*"$',
    re.ASCII,
)
_RE_DOMAIN_LABEL = re.compile(
    r"^[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?$",
    re.ASCII,
)


@cache
def _compile_pattern(pattern: str) -> Callable[[str], bool]:
    try:
        compiled = re.compile(pattern)
    except re.error:
        matcher = SchemaValidator(core_schema.str_schema(pattern=pattern))

        def matches(text: str) -> bool:
            try:
                matcher.validate_python(text)
            except PydanticValidationError:
                return False
            return True

        return matches
    return lambda text: compiled.search(text) is not None


def _is_regex(value: object) -> bool:
    if not isinstance(value, str):
        return True
    try:
        _compile_pattern(value)
    except (re.error, PydanticSchemaError):
        return False
    return True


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


def _is_datetime(value: object) -> bool:
    if not isinstance(value, str):
        return True
    match = _RE_DATETIME.fullmatch(value)
    if match is None:
        return False
    day, clock = match.groups()
    try:
        date.fromisoformat(day)
    except ValueError:
        return False
    return _is_time(clock)


def _is_uuid(value: object) -> bool:
    return not isinstance(value, str) or _RE_UUID.fullmatch(value) is not None


def _is_address_literal(domain: str) -> bool:
    if not (domain.startswith("[") and domain.endswith("]")):
        return False
    inner = domain[1:-1]
    try:
        if inner[:5].lower() == "ipv6:":
            if ipaddress.IPv6Address(inner[5:]).scope_id is not None:
                return False
        else:
            ipaddress.IPv4Address(inner)
    except ValueError:
        return False
    return True


def _is_email(value: object) -> bool:
    if not isinstance(value, str):
        return True
    if len(value) > 254 or "@" not in value:
        return False
    local, _, domain = value.rpartition("@")
    if not (1 <= len(local) <= 64) or not (1 <= len(domain) <= 253):
        return False
    if (
        _RE_EMAIL_LOCAL.fullmatch(local) is None
        and _RE_EMAIL_QUOTED.fullmatch(local) is None
    ):
        return False
    if _is_address_literal(domain):
        return True
    return all(
        _RE_DOMAIN_LABEL.fullmatch(label) is not None for label in domain.split(".")
    )


@cache
def _format_checker(stock: type[Validator]) -> FormatChecker:
    checker = FormatChecker(stock.FORMAT_CHECKER.checkers)
    if stock is not Draft3Validator:
        checker.checks("time")(_is_time)
    checker.checks("date-time")(_is_datetime)
    checker.checks("uuid")(_is_uuid)
    checker.checks("email")(_is_email)
    checker.checks("regex")(_is_regex)
    return checker


def find_additional_properties(
    instance: Mapping[str, Any], schema: Mapping[str, Any]
) -> list[str]:
    allowed = schema.get("properties", ())
    patterns = [_compile_pattern(p) for p in schema.get("patternProperties", ())]
    return [
        key
        for key in instance
        if key not in allowed and not any(match(key) for match in patterns)
    ]


class _DescendingValidator(Validator, Protocol):
    _resolver: Any

    def descend(
        self,
        instance: Any,
        schema: Any,
        path: Any = None,
        schema_path: Any = None,
    ) -> Iterator[ValidationError]: ...

    def evolve(self, **kwargs: Any) -> _DescendingValidator: ...


def _pattern(
    validator: Validator, pattern: str, instance: Any, schema: object
) -> Iterator[ValidationError]:
    if validator.is_type(instance, "string") and not _compile_pattern(pattern)(
        instance
    ):
        yield ValidationError(f"{instance!r} does not match {pattern!r}")


def _pattern_properties(
    validator: _DescendingValidator,
    pattern_properties: Mapping[str, Any],
    instance: Any,
    schema: object,
) -> Iterator[ValidationError]:
    if not validator.is_type(instance, "object"):
        return
    for pattern, subschema in pattern_properties.items():
        match = _compile_pattern(pattern)
        for key, value in instance.items():
            if match(key):
                yield from validator.descend(
                    value, subschema, path=key, schema_path=pattern
                )


def _additional_properties(
    validator: _DescendingValidator,
    additional: Any,
    instance: Any,
    schema: Mapping[str, Any],
) -> Iterator[ValidationError]:
    if not validator.is_type(instance, "object"):
        return
    extras = find_additional_properties(instance, schema)
    if validator.is_type(additional, "object"):
        for extra in extras:
            yield from validator.descend(instance[extra], additional, path=extra)
    elif not additional and extras:
        joined = ", ".join(repr(each) for each in sorted(extras))
        yield ValidationError(f"Additional properties are not allowed ({joined})")


def _evaluated_property_keys(
    validator: _DescendingValidator,
    instance: Mapping[str, Any],
    schema: Any,
) -> set[str]:
    if not isinstance(schema, Mapping):
        return set()
    evaluated: set[str] = set()
    for ref_key in ("$ref", "$dynamicRef"):
        if (ref := schema.get(ref_key)) is not None:
            resolved = validator._resolver.lookup(ref)
            evaluated |= _evaluated_property_keys(
                validator.evolve(schema=resolved.contents, _resolver=resolved.resolver),
                instance,
                resolved.contents,
            )
    if isinstance(props := schema.get("properties"), Mapping):
        evaluated |= props.keys() & instance.keys()
    for key in ("additionalProperties", "unevaluatedProperties"):
        if (sub := schema.get(key)) is not None:
            evaluated |= {
                k
                for k, v in instance.items()
                if next(validator.descend(v, sub), None) is None
            }
    if isinstance(pat_props := schema.get("patternProperties"), Mapping):
        patterns = [_compile_pattern(p) for p in pat_props]
        evaluated |= {k for k in instance if any(match(k) for match in patterns)}
    if isinstance(dep := schema.get("dependentSchemas"), Mapping):
        for k, sub in dep.items():
            if k in instance:
                evaluated |= _evaluated_property_keys(validator, instance, sub)
    for key in ("allOf", "oneOf", "anyOf"):
        for sub in schema.get(key, ()):
            if next(validator.descend(instance, sub), None) is None:
                evaluated |= _evaluated_property_keys(validator, instance, sub)
    if (cond := schema.get("if")) is not None:
        if validator.evolve(schema=cond).is_valid(instance):
            evaluated |= _evaluated_property_keys(validator, instance, cond)
            if (then_s := schema.get("then")) is not None:
                evaluated |= _evaluated_property_keys(validator, instance, then_s)
        elif (else_s := schema.get("else")) is not None:
            evaluated |= _evaluated_property_keys(validator, instance, else_s)
    return evaluated


def _unevaluated_properties(
    validator: _DescendingValidator,
    unevaluated: Any,
    instance: Any,
    schema: Mapping[str, Any],
) -> Iterator[ValidationError]:
    if not validator.is_type(instance, "object"):
        return
    evaluated = _evaluated_property_keys(validator, instance, schema)
    bad = [
        key
        for key in instance
        if key not in evaluated
        and next(
            validator.descend(instance[key], unevaluated, path=key, schema_path=key),
            None,
        )
        is not None
    ]
    if bad:
        joined = ", ".join(repr(each) for each in sorted(bad))
        yield ValidationError(f"Unevaluated properties are not allowed ({joined})")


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
    replacements: dict[Any, Any] = {
        Draft202012Validator.VALIDATORS["multipleOf"]: _multiple_of,
        Draft202012Validator.VALIDATORS["pattern"]: _pattern,
        Draft202012Validator.VALIDATORS["patternProperties"]: _pattern_properties,
        Draft202012Validator.VALIDATORS["additionalProperties"]: _additional_properties,
        Draft202012Validator.VALIDATORS["unevaluatedProperties"]: (
            _unevaluated_properties
        ),
    }
    exact: type[Validator] = extend(
        stock,
        {
            keyword: replacements[check]
            for keyword, check in stock.VALIDATORS.items()
            if check in replacements
        },
    )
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
    exact = _exact_validator(stock)
    # A subschema's validator is looked up by $schema again, which would undo the extension.
    return exact(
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
