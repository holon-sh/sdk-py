from __future__ import annotations

import mimetypes
import os
import re
from collections.abc import AsyncIterable, AsyncIterator
from pathlib import Path
from typing import Any
from uuid import uuid4

import anyio
from mcp.server.mcpserver.exceptions import ToolError
from pydantic import GetJsonSchemaHandler
from pydantic.json_schema import JsonSchemaValue
from pydantic_core import CoreSchema, core_schema

_CHUNK = 1 << 16
# Folders and Windows drives, and a name that is itself a folder.
_FOLDER = re.compile(r"\A(.*[/\\])?([A-Za-z]:)*(\.\.?\Z)?", re.DOTALL)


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
        source = self._source
        if isinstance(source, bytes):
            yield source
        elif isinstance(source, AsyncIterable):
            async for chunk in source:
                yield chunk
        else:
            async with await anyio.open_file(source, "rb") as reader:
                while chunk := await reader.read(_CHUNK):
                    yield chunk

    async def read(self) -> bytes:
        """Return all of the file's bytes."""
        raw = b"".join([chunk async for chunk in self.stream()])
        if isinstance(self._source, AsyncIterator):
            # An iterator gives its bytes once, and a watch sends the file with each read.
            self._source = raw
        return raw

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
        return core_schema.with_info_plain_validator_function(
            _received,
            serialization=core_schema.plain_serializer_function_ser_schema(
                _sent, info_arg=True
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


def marks_file(schema: object) -> bool:
    if isinstance(schema, dict):
        return "x-mcp-file" in schema or any(map(marks_file, schema.values()))
    return isinstance(schema, list) and any(map(marks_file, schema))


def _received(value: Any, info: core_schema.ValidationInfo) -> File:
    if isinstance(value, File):
        return value
    files: dict[object, File] = info.context or {}
    if isinstance(value, dict) and (file := files.get(str(value.get("id")))):
        return file
    raise ValueError("not a file")


def noted(file: File, files: dict[str, File] | None) -> dict[str, Any]:
    entry = described(file, uuid4().hex)
    if files is not None:
        files[entry["id"]] = file
    return entry


def _sent(file: File, info: core_schema.SerializationInfo) -> dict[str, Any]:
    return noted(file, info.context)


class _Rule:
    def __init__(self, keyword: str, value: object) -> None:
        self._rule = {keyword: value}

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


class MaxSize(_Rule):
    """The most bytes a function takes in one file."""

    def __init__(self, size: int) -> None:
        super().__init__("maxSize", size)
