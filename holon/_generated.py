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
    Sequence,
)
from datetime import datetime, time
from fractions import Fraction
from functools import cache, lru_cache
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
from pydantic_core import SchemaError as PydanticSchemaError
from pydantic_core import SchemaValidator, core_schema
from pydantic_core import ValidationError as PydanticValidationError
from referencing import Registry, Specification
from referencing.jsonschema import specification_with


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


@lru_cache(maxsize=512)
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
    checker = FormatChecker(())
    checker.checkers.update(stock.FORMAT_CHECKER.checkers)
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


def _evaluated_branches(
    validator: _DescendingValidator, instance: Any, schema: Mapping[str, Any]
) -> Iterator[tuple[_DescendingValidator, Mapping[str, Any]]]:
    for ref_key in ("$ref", "$dynamicRef"):
        if (ref := schema.get(ref_key)) is not None:
            resolved = validator._resolver.lookup(ref)
            if isinstance(resolved.contents, Mapping):
                yield (
                    validator.evolve(
                        schema=resolved.contents, _resolver=resolved.resolver
                    ),
                    resolved.contents,
                )
    for key in ("allOf", "oneOf", "anyOf"):
        for sub in schema.get(key, ()):
            if isinstance(sub, Mapping):
                sub_v = validator.evolve(schema=sub)
                if sub_v.is_valid(instance):
                    yield sub_v, sub
    if (cond := schema.get("if")) is not None:
        cond_v = validator.evolve(schema=cond)
        if cond_v.is_valid(instance):
            if isinstance(cond, Mapping):
                yield cond_v, cond
            if isinstance(then_s := schema.get("then"), Mapping):
                yield validator.evolve(schema=then_s), then_s
        elif isinstance(else_s := schema.get("else"), Mapping):
            yield validator.evolve(schema=else_s), else_s


def _evaluated_property_keys(
    validator: _DescendingValidator,
    instance: Mapping[str, Any],
    schema: Mapping[str, Any],
    *,
    include_unevaluated: bool = True,
) -> set[str]:
    evaluated: set[str] = set()
    for sub_v, branch in _evaluated_branches(validator, instance, schema):
        evaluated |= _evaluated_property_keys(sub_v, instance, branch)
    if isinstance(props := schema.get("properties"), Mapping):
        evaluated |= props.keys() & instance.keys()
    if isinstance(pat_props := schema.get("patternProperties"), Mapping):
        patterns = [_compile_pattern(p) for p in pat_props]
        evaluated |= {k for k in instance if any(match(k) for match in patterns)}
    if (sub := schema.get("additionalProperties")) is not None:
        sub_v = validator.evolve(schema=sub)
        evaluated |= {
            k for k, v in instance.items() if k not in evaluated and sub_v.is_valid(v)
        }
    if isinstance(dep := schema.get("dependentSchemas"), Mapping):
        for k, sub in dep.items():
            if k in instance and isinstance(sub, Mapping):
                evaluated |= _evaluated_property_keys(
                    validator.evolve(schema=sub), instance, sub
                )
    if include_unevaluated and (sub := schema.get("unevaluatedProperties")) is not None:
        sub_v = validator.evolve(schema=sub)
        evaluated |= {
            k for k, v in instance.items() if k not in evaluated and sub_v.is_valid(v)
        }
    return evaluated


def _unevaluated_properties(
    validator: _DescendingValidator,
    unevaluated: Any,
    instance: Any,
    schema: Mapping[str, Any],
) -> Iterator[ValidationError]:
    if not validator.is_type(instance, "object"):
        return
    evaluated = _evaluated_property_keys(
        validator, instance, schema, include_unevaluated=False
    )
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


def _evaluated_item_indexes(
    validator: _DescendingValidator,
    instance: Sequence[Any],
    schema: Mapping[str, Any],
    *,
    include_unevaluated: bool = True,
) -> set[int]:
    if "items" in schema:
        return set(range(len(instance)))
    evaluated: set[int] = set()
    for sub_v, branch in _evaluated_branches(validator, instance, schema):
        evaluated |= _evaluated_item_indexes(sub_v, instance, branch)
    if isinstance(prefix := schema.get("prefixItems"), list):
        evaluated |= set(range(min(len(prefix), len(instance))))
    for key in ("contains", *(("unevaluatedItems",) if include_unevaluated else ())):
        if (sub := schema.get(key)) is not None:
            sub_v = validator.evolve(schema=sub)
            evaluated |= {
                i
                for i, v in enumerate(instance)
                if i not in evaluated and sub_v.is_valid(v)
            }
    return evaluated


def _unevaluated_items(
    validator: _DescendingValidator,
    unevaluated: Any,
    instance: Any,
    schema: Mapping[str, Any],
) -> Iterator[ValidationError]:
    if not validator.is_type(instance, "array"):
        return
    evaluated = _evaluated_item_indexes(
        validator, instance, schema, include_unevaluated=False
    )
    bad = [
        item
        for index, item in enumerate(instance)
        if index not in evaluated
        and next(
            validator.descend(item, unevaluated, path=index, schema_path=index),
            None,
        )
        is not None
    ]
    if bad:
        joined = ", ".join(repr(each) for each in bad)
        yield ValidationError(f"Unevaluated items are not allowed ({joined})")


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
def _specification(stock: type[Validator]) -> Specification[Any]:
    return specification_with(
        cast(Any, stock).ID_OF(stock.META_SCHEMA) or "urn:unknown-dialect",
        default=Specification.OPAQUE,
    )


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
        Draft202012Validator.VALIDATORS["unevaluatedItems"]: _unevaluated_items,
    }
    exact: type[Validator] = extend(
        stock,
        {
            keyword: replacements[check]
            for keyword, check in stock.VALIDATORS.items()
            if check in replacements
        },
    )
    base_evolve = cast(Any, exact).evolve

    def _evolve(self: Any, **changes: Any) -> Any:
        schema = changes.get("schema", self.schema)
        if not isinstance(schema, Mapping):
            return base_evolve(self, **changes)
        selected = (
            validator_for(schema, default=stock) if "$schema" in schema else stock
        )
        resolver = changes.get("_resolver", self._resolver)
        if (
            "_resolver" not in changes
            and "schema" in changes
            and schema is not self.schema
            and self._resolver is not None
        ):
            resolver = self._resolver.in_subresource(
                _specification(selected).create_resource(schema)
            )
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
            _resolver=resolver,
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
    root = (
        {key: value for key, value in schema.items() if key != "$schema"}
        if draft is not None
        else schema
    )
    return _exact_validator(stock)(
        root,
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
