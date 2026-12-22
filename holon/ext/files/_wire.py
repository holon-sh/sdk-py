"""Shared by the files server and client."""

from __future__ import annotations

import base64
import hashlib
import mimetypes
import os
import secrets
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated, Any, Literal, NotRequired

from mcp.types import (
    CallToolResult,
    ClientCapabilities,
    InputRequiredResult,
    Result,
    ServerCapabilities,
)
from pydantic import ConfigDict, Field, TypeAdapter, with_config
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


CALL_RESULT: TypeAdapter[UploadRequiredResult | CallToolResult | InputRequiredResult]
CALL_RESULT = TypeAdapter(
    Annotated[
        UploadRequiredResult | CallToolResult | InputRequiredResult,
        Field(union_mode="left_to_right"),
    ]
)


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


def digest_required(schema: Mapping[str, Any]) -> bool:
    required = schema.get("required")
    return isinstance(required, list) and "digest" in required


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


def walk_files(
    schema: Mapping[str, Any],
    value: Any,
    visit: Callable[[Any, Mapping[str, Any]], Any],
) -> Any:
    resolver = Registry().resolver_with_root(DRAFT202012.create_resource(schema))

    def expand(schemas: list[Any]) -> list[Mapping[str, Any]]:
        """Visit each schema once in node, local ref, anyOf, oneOf order."""
        pending = schemas[::-1]
        applicable: dict[int, Mapping[str, Any]] = {}
        while pending:
            node = pending.pop()
            if not isinstance(node, Mapping) or (schema_id := id(node)) in applicable:
                continue
            applicable[schema_id] = node
            nested = [*node.get("anyOf", ()), *node.get("oneOf", ())]
            pending.extend(reversed(nested))
            if isinstance(ref := node.get("$ref"), str) and ref.startswith("#"):
                try:
                    pending.append(resolver.lookup(ref).contents)
                except (Unresolvable, LookupError, TypeError):
                    pass
        return list(applicable.values())

    def walk(schemas: list[Any], value: Any) -> Any:
        applicable = expand(schemas)
        if not applicable:
            return value
        for marked in applicable:
            if isinstance(marked.get("x-mcp-file"), Mapping):
                replaced = visit(value, marked)
                if replaced is not None:
                    return replaced
        if isinstance(value, dict):
            properties = [
                props
                for candidate in applicable
                if isinstance(props := candidate.get("properties"), Mapping)
            ]
            return {
                key: walk(
                    [
                        child
                        for props in properties
                        if (child := props.get(key)) is not None
                    ],
                    item,
                )
                for key, item in value.items()
            }
        if isinstance(value, list):
            return [
                walk([_item_schema(schema, index) for schema in applicable], item)
                for index, item in enumerate(value)
            ]
        return value

    return walk([schema], value)


def _item_schema(schema: Mapping[str, Any], index: int) -> Any:
    prefix, items = schema.get("prefixItems"), schema.get("items")
    if isinstance(items, list):  # draft 2019-09 tuple form
        prefix, items = items, schema.get("additionalItems")
    return prefix[index] if isinstance(prefix, list) and index < len(prefix) else items
