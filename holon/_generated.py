"""Generated contract lookup and JSON Schema validation."""

from __future__ import annotations

import json
import math
import sys
from collections.abc import Iterator, Mapping
from fractions import Fraction
from functools import cache
from typing import Any

from jsonschema import Draft202012Validator, FormatChecker, ValidationError
from jsonschema.exceptions import best_match
from jsonschema.protocols import Validator
from jsonschema.validators import extend, validator_for
from referencing import Registry

RESERVED = ("tools", "tasks", "resources", "events")


def methods(listed: type[Any]) -> Mapping[str, str]:
    """Wire tool name to Python attribute name on a flong-generated class."""
    found: Mapping[str, str] = getattr(sys.modules[listed.__module__], "_METHODS", {})
    return found


def definition(listed: type[Any], name: str) -> dict[str, Any] | None:
    tools: list[dict[str, Any]] = sys.modules[listed.__module__].TOOLS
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
def _compile_validator(serialized: str) -> Validator:
    schema: dict[str, Any] = json.loads(serialized)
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


def validate_schema(schema: Mapping[str, Any] | None, value: Any, label: str) -> None:
    """Check ``value`` against a JSON ``schema``."""
    if schema is None:
        return
    validator = _compile_validator(json.dumps(schema, sort_keys=True))
    if (error := best_match(validator.iter_errors(value))) is not None:
        raise ValueError(f"Invalid {label}: {error.message}") from error


def validate(listed: type[Any], name: str, value: Any, label: str) -> None:
    """Check ``value`` against the tool's output schema."""
    validate_schema((definition(listed, name) or {}).get("outputSchema"), value, label)
