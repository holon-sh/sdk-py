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
from collections import Counter
from collections.abc import AsyncIterable, AsyncIterator, Iterable, Mapping
from functools import partial
from pathlib import Path
from typing import Annotated, Any, Literal, cast
from urllib.parse import quote, unquote
from uuid import uuid4

import anyio
from mcp import Client
from mcp.client.extension import advertise
from mcp.server.context import CallNext, HandlerResult, ServerRequestContext
from mcp.server.extension import Extension
from mcp.server.mcpserver.tools import Tool
from mcp.shared.exceptions import MCPError
from mcp.types import (
    AudioContent,
    BlobResourceContents,
    CallToolResult,
    ClientCapabilities,
    DiscoverRequest,
    DiscoverResult,
    EmbeddedResource,
    ImageContent,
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

from holon._errors import FnError

EXTENSION = "io.modelcontextprotocol/files"
FILES = advertise(EXTENSION)
_CHUNK = 1 << 16
_IMAGES = frozenset({"image/png", "image/jpeg", "image/gif", "image/webp"})
_NAME_META = "sh.holon/name"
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
    """A file that a function takes or returns.

    A function takes one as an argument that also states its :class:`MaxSize`, and returns one by
    itself, as its whole result.

    Args:
        source: The file's path, its bytes, or an async iterator of its bytes.
        name: Its name. A path has one already.
        mime_type: Its media type, or else one guessed from the name.
        size: How many bytes an async iterator will give. Only that needs one.

    Attributes:
        name (str | None): Its name, without any folder, so that it is safe to save under.
        mime_type (str): Its media type, as the sender states it.
        size (int): How many bytes it has.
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
        # ``unread`` and ``repeatable`` put in the memo what stands for each file in their copy.
        return memo[File](self) if File in memo else copy.copy(self)

    async def stream(self) -> AsyncIterator[bytes]:
        """Yield the file's bytes. Raises ``ValueError`` if there are not exactly ``size``."""
        left = self.size
        async for chunk in self._chunks():
            left -= len(chunk)
            if left < 0:
                break
            yield chunk
        if left:
            wrong = "fewer" if left > 0 else "more"
            raise ValueError(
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
    """Limits a :class:`File` to media types, such as ``image/*``, or to names that end as given.

    ``Annotated[File, Accept("image/*", ".pdf"), MaxSize(5_000_000)]`` takes any of the two. It goes by
    what the sender says of the file, not by its bytes.
    """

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
    """Limits a :class:`File` to at most ``size`` bytes. No function takes a ``File`` without it."""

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
        self._raw: bytes | None = None

    async def read(self) -> bytes:
        if self._raw is None:
            self._raw = await self._file.read()
        return self._raw


def repeatable(arguments: Mapping[str, Any]) -> dict[str, Any]:
    """Return a copy of the arguments to send more than once, though a file's source may give its bytes once."""
    memo: dict[Any, Any] = {File: _Kept}
    return copy.deepcopy(dict(arguments), memo)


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

    async def inlined(self, client: Client, label: str) -> tuple[dict[str, Any], bool]:
        """Return the arguments, and whether their files have their bytes.

        The files go without them while Holon's gateway still wants an account connected or an app
        allowed (codes 1001 and 1002), because it asks the person only in answer to a tool call.
        """
        if not self._files:
            return self.alone(label), True
        ready = True
        try:
            server = await client.session.send_request(
                DiscoverRequest(), DiscoverResult
            )
        except MCPError as error:
            if error.error.code not in (1001, 1002):
                raise
            ready = False
        else:
            if (settings := declared(server.capabilities)) is None:
                raise FnError(
                    f"{label} did not run: the server does not accept file arguments"
                )
            most = settings.get("maxInlineBytes")
            limit = most if isinstance(most, int | float) else 0
            if sum(file.size for file in self._files.values()) > limit:
                raise FnError(
                    f"{label} did not run: its files are over {limit} bytes, the most the app takes"
                )
        sent: dict[str, dict[str, Any]] = {}
        for i, (key, file) in enumerate(self._files.items(), 1):
            sent[key] = described(file, f"file-{i}")
            if ready:
                raw = await file.read()
                value = b64url(hashlib.sha256(raw).digest())
                sent[key]["digest"] = {"algorithm": "sha-256", "value": value}
                if raw:
                    sent[key]["data"] = base64.b64encode(raw).decode()
        arguments: dict[str, Any] = json.loads(
            self._json, object_hook=lambda v: sent.get(str(v.get("id")), v)
        )
        return arguments, ready


def _decode_base64(encoded: str) -> bytes:
    # Some encoders break it into lines.
    return base64.b64decode("".join(encoded.split()), validate=True)


def downloads(result: CallToolResult) -> list[File]:
    """Return the files in a tool's result: its embedded resources, images, and audio."""
    files: list[File] = []
    for part in result.content:
        if isinstance(part, EmbeddedResource):
            held = part.resource
            name = unquote(re.split("[?#]", held.uri)[0])
            if isinstance(held, BlobResourceContents):
                raw, kind = _decode_base64(held.blob), held.mime_type
            else:
                raw, kind = held.text.encode(), held.mime_type or "text/plain"
            files.append(File(raw, name=name, mime_type=kind))
        elif isinstance(part, (ImageContent, AudioContent)):
            meta = part.meta if isinstance(part.meta, Mapping) else {}
            named = meta.get(_NAME_META)
            files.append(
                File(
                    _decode_base64(part.data),
                    name=named if isinstance(named, str) else None,
                    mime_type=part.mime_type,
                )
            )
    return files


class _Unread:
    def __aiter__(self) -> AsyncIterator[bytes]:
        raise RuntimeError("Only the function itself can read its files.")


def unread(arguments: dict[str, Any]) -> dict[str, Any]:
    memo: dict[Any, Any] = {
        File: lambda f: File(_Unread(), name=f.name, mime_type=f.mime_type, size=f.size)
    }
    return copy.deepcopy(arguments, memo)


async def returned(file: Any) -> CallToolResult:
    if not isinstance(file, File):
        raise TypeError(f"returned {type(file).__name__}, not a File")
    name = file.name or "file"
    data = base64.b64encode(await file.read()).decode()
    media = file.mime_type.split(";", 1)[0].strip().lower()
    block: ImageContent | EmbeddedResource
    if media in _IMAGES:
        said = f"{name} ({media}, {file.size} bytes)"
        meta = {_NAME_META: file.name} if file.name else None
        block = ImageContent(type="image", data=data, mime_type=media, _meta=meta)
    else:
        said = f"{name} ({file.mime_type}, {file.size} bytes)"
        resource = BlobResourceContents(
            uri=f"file:///{quote(name, safe='')}",
            mime_type=file.mime_type,
            blob=data,
        )
        block = EmbeddedResource(type="resource", resource=resource)
    return CallToolResult(content=[TextContent(type="text", text=said), block])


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

    def __init__(self, tools: Iterable[Tool]) -> None:
        schemas = {t.name: t.parameters for t in tools if marks_file(t.parameters)}
        self._max_inline = max(map(inline_bytes, schemas.values()), default=0)
        self._without = {name: without_files(s) for name, s in schemas.items()}

    def settings(self) -> dict[str, Any]:
        return {"maxInlineBytes": self._max_inline}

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
