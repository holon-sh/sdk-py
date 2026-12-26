from __future__ import annotations

import base64
import copy
import hashlib
import mimetypes
import os
import re
from collections.abc import AsyncIterable, AsyncIterator, Mapping
from pathlib import Path
from typing import Annotated, Any, Literal
from uuid import uuid4

import anyio
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ClientCapabilities, ServerCapabilities
from pydantic import (
    BaseModel,
    Field,
    GetCoreSchemaHandler,
    GetJsonSchemaHandler,
    ValidationError,
)
from pydantic.json_schema import JsonSchemaValue
from pydantic_core import (
    CoreSchema,
    PydanticCustomError,
    PydanticSerializationError,
    core_schema,
)

EXTENSION = "io.modelcontextprotocol/files"
_CHUNK = 1 << 16
# Folders and Windows drives, and a name that is itself a folder.
_FOLDER = re.compile(r"\A(.*[/\\])?([A-Za-z]:)*(\.\.?\Z)?", re.DOTALL)
_LEAF = str | bytes | int | float | bool | type | None


def b64url(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def declared(
    capabilities: ClientCapabilities | ServerCapabilities | None,
) -> Mapping[str, Any] | None:
    settings = ((capabilities and capabilities.extensions) or {}).get(EXTENSION)
    return None if settings is None or "revision" in settings else settings


class File:
    """A file: a path, bytes, or an async iterator of bytes with its ``size``.

    Its ``name`` has no folder in it, so that it is safe to save under.
    """

    def __init__(
        self,
        source: str | os.PathLike[str] | bytes | AsyncIterable[bytes],
        *,
        name: str | None = None,
        mime_type: str | None = None,
        size: int | None = None,
    ) -> None:
        if (size is None) == isinstance(source, AsyncIterable):
            raise TypeError(
                "File takes a size with an async iterator of bytes, and only then."
            )
        if isinstance(source, bytes):
            size = len(source)
        elif not isinstance(source, AsyncIterable):
            source = Path(source)
            size = source.stat().st_size
            name = source.name if name is None else name
        if (size := size or 0) < 0:
            raise ValueError("File size must not be negative.")
        guessed = mimetypes.guess_type(name)[0] if name else None
        self._source = source
        self.name = _FOLDER.sub("", name or "") or None
        self.mime_type = mime_type or guessed or "application/octet-stream"
        self.size: int = size

    def __repr__(self) -> str:
        return (
            f"File(name={self.name!r}, mime_type={self.mime_type!r}, size={self.size})"
        )

    def __deepcopy__(self, memo: dict[Any, Any]) -> File:
        # ``unread`` puts in the memo what stands for each file in its copy.
        return memo[File](self) if File in memo else copy.copy(self)

    async def stream(self) -> AsyncIterator[bytes]:
        """Yield the file's bytes. Raises ``ToolError`` if there are not exactly ``size``."""
        left = self.size
        async for chunk in self._chunks():
            left -= len(chunk)
            if left < 0:
                break
            yield chunk
        if left:
            wrong = "fewer" if left > 0 else "more"
            raise ToolError(
                f"{self.name or 'The file'} has {wrong} bytes than its size, {self.size}."
            )

    async def _chunks(self) -> AsyncIterator[bytes]:
        if isinstance(self._source, bytes):
            yield self._source
        elif isinstance(self._source, AsyncIterable):
            async for chunk in self._source:
                yield chunk
        else:
            async with await anyio.open_file(self._source, "rb") as reader:
                while chunk := await reader.read(_CHUNK):
                    yield chunk

    async def read(self) -> bytes:
        """Return all of the file's bytes."""
        return b"".join([chunk async for chunk in self.stream()])

    async def save(self, path: str | os.PathLike[str]) -> None:
        """Write the file to ``path``. Raises ``FileExistsError`` if something is there."""
        out = await anyio.open_file(path, "xb")
        try:
            async with out:
                async for chunk in self.stream():
                    await out.write(chunk)
        except BaseException:
            os.unlink(path)
            raise

    @classmethod
    def __get_pydantic_core_schema__(cls, *_: object) -> CoreSchema:
        return core_schema.json_or_python_schema(
            core_schema.with_info_plain_validator_function(_received),
            core_schema.is_instance_schema(cls),
            serialization=core_schema.plain_serializer_function_ser_schema(
                lambda file, info: note_file(info.context, file), info_arg=True
            ),
        )

    @classmethod
    def __get_pydantic_json_schema__(cls, *_: object) -> JsonSchemaValue:
        # https://github.com/modelcontextprotocol/experimental-ext-file-uploads/blob/main/specification/draft/file-uploads.md#file-arguments
        return {
            "type": "object",
            "x-mcp-file": {},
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
            "required": ["id", "mimeType", "size"],
        }


def described(file: File, file_id: str) -> dict[str, Any]:
    named = {} if file.name is None else {"name": file.name}
    return {"id": file_id, **named, "mimeType": file.mime_type, "size": file.size}


def note_file(files: dict[str, File] | None, value: Any) -> dict[str, Any]:
    if not isinstance(value, File):
        raise PydanticSerializationError(
            f"Unable to serialize unknown type: {type(value)}"
        )
    entry = described(value, uuid4().hex)
    if files is not None:
        files[entry["id"]] = value
    return entry


def marks_file(schema: object) -> bool:
    if isinstance(schema, dict):
        return "x-mcp-file" in schema or any(map(marks_file, schema.values()))
    return isinstance(schema, list) and any(map(marks_file, schema))


class _Digest(BaseModel, strict=True, extra="forbid"):
    algorithm: Literal["sha-256"]
    value: str


class _FileInput(BaseModel, strict=True, extra="forbid"):
    id: Annotated[str, Field(min_length=1, max_length=128)]
    name: str | None = None
    mimeType: str
    size: Annotated[int, Field(ge=0)]
    digest: _Digest | None = None
    data: str = ""


def _received(value: Any, info: core_schema.ValidationInfo) -> File:
    sent = _FileInput.model_validate(value)
    raw = base64.b64decode(sent.data, validate=True)
    if len(raw) != sent.size:
        raise ValueError(f"the file needs its {sent.size} bytes in data, as base64")
    if (
        sent.digest is not None
        and b64url(hashlib.sha256(raw).digest()) != sent.digest.value
    ):
        raise ValueError("the file does not match its sha-256 digest")
    file = File(raw, name=sent.name, mime_type=sent.mimeType)
    if isinstance(info.context, dict):
        info.context[id(file)] = (file, sent.id)
    return file


def _children(node: object) -> list[object]:
    if isinstance(node, Mapping):
        return list(node.values())
    if isinstance(node, list | tuple | set | frozenset):
        return list(node)
    found = list(getattr(node, "__dict__", {}).values())
    for cls in type(node).__mro__:
        slots = cls.__dict__.get("__slots__", ())
        for slot in (slots,) if isinstance(slots, str) else slots:
            if slot not in ("__dict__", "__weakref__"):
                found.append(getattr(node, slot, None))
    return found


def check_unique_file_ids(
    arguments: object, seen: Mapping[int, tuple[File, str]]
) -> None:
    if len(seen) <= 1 or len(seen) == len({file_id for _, file_id in seen.values()}):
        return
    visited, used, stack = set[int](), set[str](), [arguments]
    while stack:
        node = stack.pop()
        if isinstance(node, _LEAF) or (ident := id(node)) in visited:
            continue
        visited.add(ident)
        if not isinstance(node, File):
            stack.extend(_children(node))
            continue
        if (entry := seen.get(ident)) is None:
            continue
        if entry[1] in used:
            err = PydanticCustomError("value_error", "two files share an id")
            raise ValidationError.from_exception_data(
                "arguments", [{"type": err, "loc": (entry[1],), "input": None}]
            )
        used.add(entry[1])


class _Rule:
    def __init__(self, keyword: str, value: object) -> None:
        self._rule = {keyword: value}

    def _check(self, file: File) -> File:
        raise NotImplementedError

    def __get_pydantic_core_schema__(
        self, source: object, handler: GetCoreSchemaHandler
    ) -> CoreSchema:
        return core_schema.no_info_after_validator_function(
            self._check, handler(source)
        )

    def __get_pydantic_json_schema__(
        self, schema: CoreSchema, handler: GetJsonSchemaHandler
    ) -> JsonSchemaValue:
        made = handler(schema)
        if "x-mcp-file" not in made:
            marker = type(self).__name__
            raise TypeError(
                f"{marker} goes on File itself: Annotated[File, {marker}(...)]."
            )
        return {**made, "x-mcp-file": {**made["x-mcp-file"], **self._rule}}


class Accept(_Rule):
    """The media types, such as ``image/*``, or name endings a file must claim to be taken."""

    def __init__(self, *types: str) -> None:
        super().__init__("accept", [*types])
        self._types = [each.strip().lower() for each in types]

    def _check(self, file: File) -> File:
        name = (file.name or "").lower()
        media = file.mime_type.split(";")[0].strip().lower()
        if any(
            name.endswith(each)
            if each.startswith(".")
            else each in ("*/*", media)
            or (each.endswith("/*") and media.startswith(each[:-1]))
            for each in self._types
        ):
            return file
        raise ValueError(f"the file is not of a type taken: {', '.join(self._types)}")


class MaxSize(_Rule):
    """The most bytes a function takes in one file."""

    def __init__(self, size: int) -> None:
        if size < 0:
            raise ValueError("MaxSize must not be negative.")
        super().__init__("maxSize", size)
        self._size = size

    def _check(self, file: File) -> File:
        if file.size > self._size:
            raise ValueError(f"the file is over {self._size} bytes, the most taken")
        return file
