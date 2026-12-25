"""The classes the generated modules hold: one per tool list, with a method per tool."""

from __future__ import annotations

import ipaddress
import math
import re
import sys
from collections.abc import Awaitable, Callable, Coroutine, Generator, Iterator, Mapping
from datetime import datetime, time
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
    return not isinstance(value, str) or callable(_compile_pattern(value))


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
    checker = FormatChecker(stock.FORMAT_CHECKER.checkers)
    if stock is not Draft3Validator:
        checker.checks("time", raises=ValueError)(_is_time)
    checker.checks("date-time", raises=ValueError)(_is_datetime)
    checker.checks("uuid")(_is_uuid)
    checker.checks("email", raises=ValueError)(_is_email)
    checker.checks("regex", raises=(re.error, PydanticSchemaError))(_is_regex)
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
    def descend(
        self,
        instance: Any,
        schema: Any,
        path: Any = None,
        schema_path: Any = None,
    ) -> Iterator[ValidationError]: ...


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


def _is_python_regex(pattern: str) -> bool:
    try:
        re.compile(pattern)
    except re.error:
        return False
    return True


def _has_non_python_pattern_props(node: Any) -> bool:
    if isinstance(node, list):
        return any(_has_non_python_pattern_props(item) for item in node)
    if not isinstance(node, Mapping):
        return False
    pp = node.get("patternProperties")
    return (
        isinstance(pp, Mapping) and any(not _is_python_regex(pat) for pat in pp)
    ) or any(_has_non_python_pattern_props(value) for value in node.values())


def _object_keys(value: Any) -> set[str]:
    if isinstance(value, list):
        return {k for item in value for k in _object_keys(item)}
    if not isinstance(value, Mapping):
        return set()
    return {k for k in value if isinstance(k, str)} | {
        k for v in value.values() for k in _object_keys(v)
    }


def _rewrite_pattern_props(node: Any, keys: set[str]) -> Any:
    if isinstance(node, list):
        return [_rewrite_pattern_props(item, keys) for item in node]
    if not isinstance(node, Mapping):
        return node
    out = {k: _rewrite_pattern_props(v, keys) for k, v in node.items()}
    if isinstance(pp := out.get("patternProperties"), Mapping):
        rewritten: dict[str, Any] = {}
        for i, (pat, sub) in enumerate(pp.items()):
            if _is_python_regex(pat):
                rewritten[pat] = sub
            else:
                matched = [re.escape(k) for k in keys if _compile_pattern(pat)(k)]
                expr = rf"\A(?:{'|'.join(matched)})\Z" if matched else "(?!)"
                rewritten[f"(?#{i}){expr}"] = sub
        out["patternProperties"] = rewritten
    return out


def _unevaluated_with_unicode(
    root: dict[str, Any], exact: type[Validator], formats: FormatChecker
) -> Any:
    stock = Draft202012Validator.VALIDATORS["unevaluatedProperties"]

    def check(
        validator: Validator,
        unevaluated: Any,
        instance: Any,
        schema: Mapping[str, Any],
    ) -> Iterator[ValidationError]:
        try:
            yield from stock(validator, unevaluated, instance, schema)
        except re.error:
            if not validator.is_type(instance, "object"):
                return
            keys = _object_keys(instance)
            rewritten = _rewrite_pattern_props(schema, keys)
            rebuilt = exact(
                _rewrite_pattern_props(root, keys),
                registry=Registry(),
                format_checker=formats,
            ).evolve(schema=rewritten)
            yield from stock(rebuilt, unevaluated, instance, rewritten)

    return check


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
    # A subschema's validator is looked up by $schema again, which would undo the extension.
    cleaned = {key: value for key, value in schema.items() if key != "$schema"}
    exact = _exact_validator(stock)
    if "unevaluatedProperties" in exact.VALIDATORS and _has_non_python_pattern_props(
        cleaned
    ):
        exact = extend(
            exact,
            {
                "unevaluatedProperties": _unevaluated_with_unicode(
                    cleaned, exact, formats
                )
            },
        )
    return exact(cleaned, registry=Registry(), format_checker=formats)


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
