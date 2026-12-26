from __future__ import annotations

import base64
import copy
import mimetypes
import os
import re
from collections import Counter
from collections.abc import AsyncIterable, AsyncIterator, Mapping
from pathlib import Path
from typing import Annotated, Any
from uuid import uuid4

import anyio
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ClientCapabilities, ServerCapabilities
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    GetCoreSchemaHandler,
    GetJsonSchemaHandler,
)
from pydantic.json_schema import JsonSchemaValue
from pydantic_core import CoreSchema, PydanticSerializationError, core_schema

EXTENSION = "io.modelcontextprotocol/files"
_CHUNK = 1 << 16
# Folders and Windows drives, and a name that is itself a folder.
_FOLDER = re.compile(r"\A(.*[/\\])?([A-Za-z]:)*(\.\.?\Z)?", re.DOTALL)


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
        guessed = mimetypes.guess_type(name)[0] if name else None
        self._source = source
        self.name = _FOLDER.sub("", name or "") or None
        self.mime_type = mime_type or guessed or "application/octet-stream"
        self.size: int = size or 0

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


class _FileInput(BaseModel):
    model_config = ConfigDict(strict=True)

    id: Annotated[str, Field(min_length=1, max_length=128)]
    name: str | None = None
    mimeType: str
    size: Annotated[int, Field(ge=0)]
    data: str = ""


def _received(value: Any, info: core_schema.ValidationInfo) -> File:
    sent = _FileInput.model_validate(value)
    raw = base64.b64decode(sent.data, validate=True)
    if len(raw) != sent.size:
        raise ValueError(f"the file needs its {sent.size} bytes in data, as base64")
    if isinstance(info.context, Counter) and info.context[sent.id] > 1:
        raise ValueError("two files share an id")
    return File(raw, name=sent.name, mime_type=sent.mimeType)


def file_ids(arguments: object) -> Counter[str]:
    """Count the files in a call's JSON arguments by id."""
    found, nodes = Counter[str](), [arguments]
    for node in nodes:
        if isinstance(node, list):
            nodes += node
        elif isinstance(node, dict):
            nodes += node.values()
            # Without data, it only describes a file, unless the file is empty.
            sent = "data" in node or node.get("size") == 0
            found[str(node.get("id"))] += "mimeType" in node and sent
    return found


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
            else each == media or (each.endswith("/*") and media.startswith(each[:-1]))
            for each in self._types
        ):
            return file
        raise ValueError(f"the file is not of a type taken: {', '.join(self._types)}")


class MaxSize(_Rule):
    """The most bytes a function takes in one file."""

    def __init__(self, size: int) -> None:
        super().__init__("maxSize", size)
        self._size = size

    def _check(self, file: File) -> File:
        if file.size > self._size:
            raise ValueError(f"the file is over {self._size} bytes, the most taken")
        return file
