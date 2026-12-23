"""Shared by the files server and client."""

from __future__ import annotations

import base64
import hashlib
import mimetypes
import os
import re
import secrets
from collections.abc import AsyncIterator, Callable, Iterator, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from itertools import product
from pathlib import Path
from typing import Annotated, Any, Literal, NotRequired, TypeAlias

from jsonschema import Draft202012Validator
from jsonschema.validators import validator_for
from mcp.types import (
    CallToolResult,
    ClientCapabilities,
    InputRequiredResult,
    Result,
    ServerCapabilities,
)
from pydantic import (
    ConfigDict,
    Discriminator,
    Field,
    Tag,
    TypeAdapter,
    with_config,
)
from referencing import Registry
from referencing.exceptions import Unresolvable
from referencing.jsonschema import DRAFT202012
from typing_extensions import TypedDict  # pydantic validates it on Python 3.11

EXTENSION = "io.modelcontextprotocol/files"
TOKEN = r"[!#$%&'*+\-.^_`|~0-9A-Za-z]+"

# Targets rule 1: no unknown members or values.
_SHAPE = ConfigDict(extra="forbid", strict=True, regex_engine="python-re")
_FormName = Annotated[str, Field(pattern=r'\A[^\x00-\x1f\x7f"\\]+\Z')]
_FormValue = Annotated[str, Field(pattern=r"\A[^\r\n\0]*\Z")]
_HeaderName = Annotated[str, Field(pattern=rf"\A{TOKEN}\Z")]
_HeaderValue = Annotated[
    str,
    Field(
        pattern=r"\A(?:[\x21-\x7e\x80-\xff](?:[ \t\x21-\x7e\x80-\xff]*[\x21-\x7e\x80-\xff])?)?\Z"
    ),
]
_PlainPath = Annotated[
    str, Field(pattern=r"\A(?:/(?!\.\.?(?:/|\Z))[A-Za-z0-9\-_~.]+)+\Z")
]
_Sha256 = Annotated[str, Field(pattern=r"\A[A-Za-z0-9_-]{43}\Z")]


@with_config(_SHAPE)
class Digest(TypedDict):
    algorithm: Literal["sha-256"]
    value: _Sha256


@with_config(_SHAPE)
class FormField(TypedDict):
    name: _FormName
    value: _FormValue


@with_config(_SHAPE)
class UploadForm(TypedDict):
    fields: list[FormField]
    fileField: _FormName


class _Target(TypedDict):
    url: NotRequired[str]
    path: NotRequired[_PlainPath]
    headers: NotRequired[dict[_HeaderName, _HeaderValue]]
    credentials: Literal["omit", "include"]
    expiresAt: NotRequired[str]
    _meta: NotRequired[dict[str, Any]]


@with_config(_SHAPE)
class UploadTarget(_Target):
    """Where a client sends one file. ``FileServer`` fills in ``fileId``."""

    fileId: NotRequired[str]
    method: NotRequired[Literal["PUT", "POST"]]
    form: NotRequired[UploadForm]


@with_config(_SHAPE)
class DownloadTarget(_Target):
    """Where a client fetches one file a tool returned."""

    name: NotRequired[str]
    mimeType: str
    size: Annotated[int, Field(ge=0)]
    digest: NotRequired[Digest]


class UploadRequiredResult(Result):
    result_type: Literal["upload_required"]
    uploads: object = None
    request_state: object = None


# https://modelcontextprotocol.io/specification/2026-07-28/basic#result-responses
RESULT_TYPE = Discriminator(lambda result: result.get("resultType", "complete"))

CallResult: TypeAlias = (
    Annotated[UploadRequiredResult, Tag("upload_required")]
    | Annotated[CallToolResult, Tag("complete")]
    | Annotated[InputRequiredResult, Tag("input_required")]
)
CALL_RESULT: TypeAdapter[CallResult] = TypeAdapter(Annotated[CallResult, RESULT_TYPE])


def file_input_schema(
    *,
    accept: Sequence[str] | None = None,
    max_size: int | None = None,
    digest: bool = False,
) -> dict[str, Any]:
    """Return the JSON Schema of a file argument.

    Args:
        accept: Media types or dot-prefixed extensions the tool takes.
        max_size: Largest file in bytes.
        digest: Require a SHA-256 digest.
    """
    descriptor: dict[str, Any] = {}
    if accept is not None:
        descriptor["accept"] = list(accept)
    if max_size is not None:
        descriptor["maxSize"] = max_size
    return {
        "type": "object",
        "x-mcp-file": descriptor,
        "properties": {
            "id": {"type": "string", "minLength": 1, "maxLength": 128},
            "name": {"type": "string"},
            "mimeType": {"type": "string"},
            "size": {"type": "integer", "minimum": 0},
            "digest": {
                "type": "object",
                "properties": {
                    "algorithm": {"const": "sha-256"},
                    "value": {"type": "string"},
                },
                "required": ["algorithm", "value"],
            },
            "data": {"type": "string"},
        },
        "required": ["id", "mimeType", "size", *(["digest"] if digest else [])],
    }


def b64url(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def sha256(data: bytes) -> str:
    return b64url(hashlib.sha256(data).digest())


def media_type(name: str | None, given: str | None) -> str:
    guessed = mimetypes.guess_type(name)[0] if name else None
    return given or guessed or "application/octet-stream"


def declared(
    capabilities: ClientCapabilities | ServerCapabilities | None,
) -> Mapping[str, Any] | None:
    settings = ((capabilities and capabilities.extensions) or {}).get(EXTENSION)
    return None if settings is None or "revision" in settings else settings


@asynccontextmanager
async def writing(destination: Path, overwrite: bool) -> AsyncIterator[Path]:
    partial = destination.with_name(f".{destination.name}.{secrets.token_hex(8)}.part")
    try:
        yield partial
        if overwrite:
            os.replace(partial, destination)
        else:
            os.link(partial, destination)
    finally:
        partial.unlink(missing_ok=True)


@dataclass(frozen=True)
class FileRules:
    """What one way of satisfying a tool's schema asks of a file argument."""

    max_size: int | None
    accept: list[list[str]]
    digest: bool

    def accepts(self, mime_type: str, name: str | None) -> bool:
        media = mime_type.split(";")[0].strip().lower()
        return all(
            any(
                (name or "").lower().endswith(entry)
                if entry.startswith(".")
                else entry == media
                or (entry.endswith("/*") and media.startswith(entry[:-1]))
                for entry in entries
            )
            for entries in self.accept
        )


def _file_rules(schemas: Sequence[Mapping[str, Any]]) -> FileRules | None:
    marks = [
        mark
        for schema in schemas
        if isinstance(mark := schema.get("x-mcp-file"), Mapping)
    ]
    if not marks:
        return None
    sizes = [size for mark in marks if isinstance(size := mark.get("maxSize"), int)]
    return FileRules(
        max_size=min(sizes, default=None),
        accept=[
            [entry.strip().lower() for entry in accept if isinstance(entry, str)]
            for mark in marks
            if isinstance(accept := mark.get("accept"), list)
        ],
        digest=any(
            isinstance(required := schema.get("required"), list)
            and "digest" in required
            for schema in schemas
        ),
    )


def walk_files(
    schema: Mapping[str, Any],
    value: Any,
    visit: Callable[[Any, list[FileRules]], Any],
    *,
    holds: Callable[[Any], bool] | None = None,
) -> Any:
    """Copy ``value``, replacing each part ``schema`` marks as a file with what ``visit`` returns.

    ``visit`` gets the part and the rules of every way the schema allows it, and returns None to
    keep it. ``value`` is JSON and skips the union branches it fails, unless it fails all. If its
    files are not JSON yet, ``holds`` tells which parts hold any: the rest is kept, and no branch is
    skipped.
    """
    resolver = Registry().resolver_with_root(DRAFT202012.create_resource(schema))
    validator: Any = validator_for(schema, default=Draft202012Validator)(schema)

    def matches(value: Any, branch: Mapping[str, Any]) -> bool:
        try:
            return next(validator.descend(value, branch), None) is None
        except (Unresolvable, LookupError, TypeError, ValueError, AttributeError):
            return True

    def expand(value: Any, nodes: Sequence[Any]) -> Iterator[list[Mapping[str, Any]]]:
        """Each way ``value`` can satisfy all of ``nodes``, as the schemas that then apply."""
        partial: list[tuple[list[Mapping[str, Any]], set[int], list[Any]]]
        partial = [([], set(), [*reversed(nodes)])]
        while partial:
            way, seen, pending = partial.pop()
            while pending:
                node = pending.pop()
                if not isinstance(node, Mapping) or id(node) in seen:
                    continue
                way.append(node)
                seen.add(id(node))
                if isinstance(all_of := node.get("allOf"), list):
                    pending.extend(reversed(all_of))
                if isinstance(ref := node.get("$ref"), str) and ref.startswith("#"):
                    with suppress(Unresolvable, LookupError, TypeError):
                        pending.append(resolver.lookup(ref).contents)
                if unions := [*branches(value, node)]:
                    partial.extend(
                        ([*way], {*seen}, [*pending, *reversed(chosen)])
                        for chosen in reversed([*product(*unions)])
                    )
                    break
            else:
                yield way

    def branches(value: Any, node: Mapping[str, Any]) -> Iterator[list[Any]]:
        for key in ("anyOf", "oneOf"):
            if isinstance(listed := node.get(key), list):
                every = [each for each in listed if isinstance(each, Mapping)]
                if every:
                    fitting = [
                        each for each in every if holds is None and matches(value, each)
                    ]
                    yield fitting or every

    def walk(ways: list[list[Any]], value: Any) -> Any:
        if holds is not None and not holds(value):
            return value
        expanded = [way for nodes in ways for way in expand(value, nodes) if way]
        if not expanded:
            return value
        rules = [found for way in expanded if (found := _file_rules(way)) is not None]
        if rules and (replaced := visit(value, rules)) is not None:
            return replaced
        if isinstance(value, dict):
            return {
                key: walk(
                    [
                        [sub for node in way for sub in _member_schemas(node, key)]
                        for way in expanded
                    ],
                    item,
                )
                for key, item in value.items()
            }
        if isinstance(value, list):
            return [
                walk(
                    [[_item_schema(node, index) for node in way] for way in expanded],
                    item,
                )
                for index, item in enumerate(value)
            ]
        return value

    return walk([[schema]], value)


def _member_schemas(schema: Mapping[str, Any], key: str) -> list[Any]:
    found = []
    if isinstance(named := schema.get("properties"), Mapping) and key in named:
        found.append(named[key])
    if isinstance(patterns := schema.get("patternProperties"), Mapping):
        for pattern, sub in patterns.items():
            with suppress(re.error):
                if re.search(pattern, key):
                    found.append(sub)
    return found or [schema.get("additionalProperties")]


def _item_schema(schema: Mapping[str, Any], index: int) -> Any:
    prefix, items = schema.get("prefixItems"), schema.get("items")
    if isinstance(items, list):  # draft 2019-09 tuple form
        prefix, items = items, schema.get("additionalItems")
    return prefix[index] if isinstance(prefix, list) and index < len(prefix) else items
