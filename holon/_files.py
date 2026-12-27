"""Files in the arguments and results of functions.

https://github.com/modelcontextprotocol/experimental-ext-file-uploads/blob/main/specification/draft/file-uploads.md
"""

from __future__ import annotations

import base64
import copy
import hashlib
import json
import mimetypes
import os
import re
import tempfile
import weakref
from collections import Counter
from collections.abc import AsyncIterable, AsyncIterator, Iterable, Mapping
from contextvars import ContextVar
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import Annotated, Any, Literal, cast
from urllib.parse import quote, unquote
from uuid import uuid4

import anyio
import anyio.to_thread
from mcp import Client
from mcp.client.extension import advertise
from mcp.server.context import CallNext, HandlerResult, ServerRequestContext
from mcp.server.extension import Extension
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.mcpserver.tools import Tool
from mcp.shared.exceptions import MCPError
from mcp.types import (
    BlobResourceContents,
    CallToolResult,
    ClientCapabilities,
    DiscoverRequest,
    DiscoverResult,
    EmbeddedResource,
    ServerCapabilities,
    TextContent,
)
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    GetCoreSchemaHandler,
    GetJsonSchemaHandler,
)
from pydantic.json_schema import JsonSchemaValue
from pydantic_core import CoreSchema, PydanticSerializationError, core_schema, to_json

EXTENSION = "io.modelcontextprotocol/files"
FILES = advertise(EXTENSION, {"upload": {}})
_CHUNK = 1 << 16
_MOST_INLINE = 1 << 20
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

    _inline = False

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
        # ``unread`` and ``repeatable`` put in the memo what stands for each file in their copy.
        return memo[File](self) if File in memo else copy.copy(self)

    @property
    def rereadable(self) -> bool:
        return not isinstance(self._source, AsyncIterable)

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


class _Digest(BaseModel):
    model_config = ConfigDict(strict=True)

    algorithm: Literal["sha-256"]
    value: str


class _FileInput(BaseModel):
    """https://github.com/modelcontextprotocol/experimental-ext-file-uploads/blob/main/specification/draft/file-uploads.md#file-arguments"""

    model_config = ConfigDict(strict=True)

    id: Annotated[str, Field(min_length=1, max_length=128)]
    name: str = ""
    mimeType: str
    size: Annotated[int, Field(ge=0)]
    digest: _Digest = Field(default=cast(Any, None))
    data: str = ""


arrived: ContextVar[Mapping[str, File] | None] = ContextVar(
    "holon_files_arrived", default=None
)


def _received(value: Any, info: core_schema.ValidationInfo) -> File:
    sent = _FileInput.model_validate(value)
    if (
        sent.size
        and "data" not in sent.model_fields_set
        and (uploaded := arrived.get()) is not None
    ):
        if isinstance(info.context, Counter) and info.context[sent.id]:
            raise ValueError("two files share an id")
        file = File(b"", name=sent.name, mime_type=sent.mimeType)
        file.size = sent.size
        kept = uploaded.get(sent.id)
        file._source = Owed(sent.id) if kept is None else kept._source
        return file
    raw = base64.b64decode(sent.data, validate=True)
    if len(raw) != sent.size:
        raise ValueError(f"the file needs its {sent.size} bytes in data, as base64")
    if isinstance(info.context, Counter) and info.context[sent.id] > 1:
        raise ValueError("two files share an id")
    file = File(raw, name=sent.name, mime_type=sent.mimeType)
    file._inline = True
    return file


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


class _Kept(File):
    """A file that keeps its bytes from the first time it is read."""

    def __init__(self, file: File) -> None:
        vars(self).update(vars(file))
        self._file = file
        self._copy: tempfile.SpooledTemporaryFile[bytes] | None = None

    @property
    def rereadable(self) -> bool:
        return True

    async def stream(self) -> AsyncIterator[bytes]:
        kept = self._copy
        if kept is None:
            kept = tempfile.SpooledTemporaryFile(max_size=_MOST_INLINE)  # noqa: SIM115
            try:
                async for chunk in self._file.stream():
                    await anyio.to_thread.run_sync(kept.write, chunk)
            except BaseException:
                kept.close()
                raise
            weakref.finalize(self, kept.close)
            self._copy = kept
        at = 0
        while chunk := await anyio.to_thread.run_sync(_part, kept, at):
            at += len(chunk)
            yield chunk


def _part(kept: tempfile.SpooledTemporaryFile[bytes], at: int) -> bytes:
    kept.seek(at)
    return kept.read(_CHUNK)


def repeatable(arguments: Mapping[str, Any]) -> dict[str, Any]:
    """Return a copy of the arguments to send more than once, though a file's source may give its bytes once."""
    memo: dict[Any, Any] = {File: _Kept}
    return copy.deepcopy(dict(arguments), memo)


@dataclass(frozen=True)
class Prepared:
    arguments: dict[str, Any]
    owed: dict[str, tuple[File, str | None]]
    ready: bool


class Written:
    """A call's arguments as the MCP SDK writes them, which finds each file they hold."""

    def __init__(self, arguments: Mapping[str, object]) -> None:
        self._files: dict[str, File] = {}
        self._json = to_json(
            arguments,
            by_alias=True,
            exclude_none=True,
            context=self._files,
            fallback=partial(note_file, self._files),
        )

    def alone(self, label: str) -> dict[str, Any]:
        """Return the arguments for a request that carries no files."""
        if self._files:
            raise TypeError(f"{label} takes no File: only a call carries one.")
        arguments: dict[str, Any] = json.loads(self._json)
        return arguments

    async def prepared(self, client: Client, label: str) -> Prepared:
        """Return the arguments to send, with the bytes of the files that fit in them.

        The files go without them while Holon's gateway still wants an account connected or an app
        allowed (codes 1001 and 1002), because it asks the person only in answer to a tool call.

        https://github.com/modelcontextprotocol/experimental-ext-file-uploads/blob/main/specification/draft/file-uploads.md#capabilities
        """
        if not self._files:
            return Prepared(self.alone(label), {}, True)
        settings: Mapping[str, Any] | None = None
        try:
            server = await client.session.send_request(
                DiscoverRequest(), DiscoverResult
            )
        except MCPError as error:
            if error.error.code not in (1001, 1002):
                raise
        else:
            if (settings := declared(server.capabilities)) is None:
                raise ToolError(
                    f"{label} did not run: the server does not accept file arguments"
                )
        inline = self._fitting(settings, label) if settings is not None else set()
        sent: dict[str, dict[str, Any]] = {}
        owed: dict[str, tuple[File, str | None]] = {}
        for i, (key, file) in enumerate(self._files.items(), 1):
            sent[key] = entry = described(file, f"file-{i}")
            if settings is None:
                continue
            if key in inline:
                raw = await file.read()
                digest = hashlib.sha256(raw)
                if raw:
                    entry["data"] = base64.b64encode(raw).decode()
            else:
                owed[entry["id"]] = file, None
                if not file.rereadable:
                    continue
                digest = hashlib.sha256()
                async for chunk in file.stream():
                    digest.update(chunk)
            value = b64url(digest.digest())
            entry["digest"] = {"algorithm": "sha-256", "value": value}
            if key not in inline:
                owed[entry["id"]] = file, value
        arguments: dict[str, Any] = json.loads(
            self._json, object_hook=lambda v: sent.get(str(v.get("id")), v)
        )
        return Prepared(arguments, owed, settings is not None)

    def _fitting(self, settings: Mapping[str, Any], label: str) -> set[str]:
        most = settings.get("maxInlineBytes")
        limit = left = most if isinstance(most, int | float) else 0
        inline = set[str]()
        for key, file in sorted(self._files.items(), key=lambda each: each[1].size):
            if file.size <= left:
                left -= file.size
                inline.add(key)
        if len(inline) < len(self._files) and not isinstance(
            settings.get("upload"), dict
        ):
            raise ToolError(
                f"{label} did not run: its files are over {limit} bytes, the most the app takes"
            )
        return inline


def extract_files(result: CallToolResult) -> list[File]:
    """Decode embedded resource files from a tool result."""
    files: list[File] = []
    for part in result.content:
        if isinstance(part, EmbeddedResource):
            held = part.resource
            name = unquote(re.split("[?#]", held.uri)[0])
            if isinstance(held, BlobResourceContents):
                # Some encoders break it into lines.
                raw = base64.b64decode("".join(held.blob.split()), validate=True)
                kind = held.mime_type
            else:
                raw, kind = held.text.encode(), held.mime_type or "text/plain"
            files.append(File(raw, name=name, mime_type=kind))
    return files


class _Unread:
    def __aiter__(self) -> AsyncIterator[bytes]:
        raise RuntimeError("Only the function itself can read its files.")


class Owed(_Unread):
    def __init__(self, file_id: str) -> None:
        self.file_id = file_id


def held(arguments: dict[str, Any]) -> list[File]:
    found: list[File] = []

    def note(file: File) -> File:
        found.append(file)
        return file

    memo: dict[Any, Any] = {File: note}
    copy.deepcopy(arguments, memo)
    return found


def unread(arguments: dict[str, Any]) -> dict[str, Any]:
    memo: dict[Any, Any] = {
        File: lambda f: File(_Unread(), name=f.name, mime_type=f.mime_type, size=f.size)
    }
    return copy.deepcopy(arguments, memo)


async def returned(file: Any) -> CallToolResult:
    if not isinstance(file, File):
        raise TypeError(f"returned {type(file).__name__}, not a File")
    name = file.name or "file"
    said = f"{name} ({file.mime_type}, {file.size} bytes)"
    resource = BlobResourceContents(
        uri=f"file:///{quote(name, safe='')}",
        mime_type=file.mime_type,
        blob=base64.b64encode(await file.read()).decode(),
    )
    return CallToolResult(
        content=[
            TextContent(type="text", text=said),
            EmbeddedResource(type="resource", resource=resource),
        ]
    )


def inline_bytes(schema: Mapping[str, Any]) -> int:
    defs, known = schema.get("$defs", {}), dict[str, int]()

    def most(node: Any, shared: int | None = None) -> int:
        if not isinstance(node, dict):
            return 0
        if "x-mcp-file" in node:
            if (size := node["x-mcp-file"].get("maxSize")) is None:
                raise TypeError(
                    "state the largest size of a File: Annotated[File, MaxSize(...)]."
                )
            return int(size)
        parts = (*node.get("properties", {}).values(), *node.get("prefixItems", ()))
        unions = (*node.get("anyOf", ()), *node.get("oneOf", ()))
        ways = [most(each, node.get("maxLength")) for each in unions]
        total = sum(map(most, parts)) + max(ways, default=0)
        if name := node.get("$ref", "")[8:]:
            if name not in known:
                known[name] = 0
                known[name] = most(defs[name])
            total += known[name]
        members = [node.get("items"), node.get("additionalProperties")]
        members += node.get("patternProperties", {}).values()
        if each := max(map(most, members)):
            limits = (node.get("maxItems"), node.get("maxProperties"), shared)
            if not (stated := [n for n in limits if n is not None]):
                raise TypeError(
                    "state how many files a list or dict holds at most: "
                    "Annotated[list[...], Field(max_length=...)]."
                )
            total += min(stated) * each
        return total

    total = most(schema)
    if any(most(defs[name]) != size for name, size in known.items()):
        raise TypeError(
            "a type that holds itself can hold any number of files; take a list."
        )
    return total


def without_files(schema: Mapping[str, Any]) -> dict[str, Any] | None:
    defs, rest, kept = schema.get("$defs", {}), dict[str, Any](), dict[str, Any]()

    def reached(start: Any) -> dict[str, Any]:
        found, nodes = dict[str, Any](), [start]
        for node in nodes:
            if isinstance(node, list):
                nodes += node
            elif isinstance(node, dict):
                nodes += node.values()
                if (name := node.get("$ref", "")[8:]) in defs and name not in found:
                    found[name] = defs[name]
                    nodes.append(defs[name])
        return found

    for name, prop in schema["properties"].items():
        if not marks_file([prop, used := reached(prop)]):
            rest[name] = prop
            kept.update(used)
        elif name in schema.get("required", ()):
            return None
    base = {k: v for k, v in schema.items() if k != "$defs"}
    return {**base, "properties": rest, **({"$defs": kept} if kept else {})}


class Files(Extension):
    identifier = EXTENSION

    def __init__(self, tools: Iterable[Tool], *, uploads: bool = False) -> None:
        schemas = {t.name: t.parameters for t in tools if marks_file(t.parameters)}
        self._uploads = uploads
        self.max_inline = max(map(inline_bytes, schemas.values()), default=0)
        if uploads:
            self.max_inline = min(self.max_inline, _MOST_INLINE)
        self._without = {name: without_files(s) for name, s in schemas.items()}

    def settings(self) -> dict[str, Any]:
        settings: dict[str, Any] = {"maxInlineBytes": self.max_inline}
        return {"upload": {}, **settings} if self._uploads else settings

    async def list_tools(
        self, ctx: ServerRequestContext[Any, Any], call_next: CallNext
    ) -> HandlerResult:
        result = await call_next(ctx)
        if (
            ctx.method != "tools/list"
            or declared(ctx.session.client_capabilities) is not None
            or not isinstance(result, dict)
        ):
            return result
        listed = [
            {**each, "inputSchema": schema}
            for each in result["tools"]
            if (schema := self._without.get(each["name"], each["inputSchema"]))
        ]
        return {**result, "tools": listed}
