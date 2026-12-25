from __future__ import annotations

import base64
import copy
from collections.abc import AsyncIterator, Iterable, Mapping
from contextvars import ContextVar
from math import ceil
from typing import Annotated, Any
from urllib.parse import quote

from mcp.server.context import CallNext, HandlerResult, ServerRequestContext
from mcp.server.extension import Extension
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.mcpserver.tools import Tool
from mcp.server.transport_security import DEFAULT_MAX_REQUEST_BODY_SIZE
from mcp.types import (
    BlobResourceContents,
    CallToolRequestParams,
    CallToolResult,
    EmbeddedResource,
    TextContent,
)
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from holon.ext.files._file import File, marks_file
from holon.ext.files._wire import EXTENSION, FileRules, declared, walk_files

MAX_INLINE = 8 * 2**20
MAX_BODY = DEFAULT_MAX_REQUEST_BODY_SIZE + 4 * ceil(MAX_INLINE / 3)

_received: ContextVar[Mapping[str, File]] = ContextVar("holon_files_received")


class _FileInput(BaseModel):
    model_config = ConfigDict(strict=True)

    id: Annotated[str, Field(min_length=1, max_length=128)]
    name: str | None = None
    mimeType: str
    size: Annotated[int, Field(ge=0)]
    data: str = ""


class _Unread:
    def __aiter__(self) -> AsyncIterator[bytes]:
        raise RuntimeError("Only the function itself can read its files.")


def received() -> Mapping[str, File]:
    return _received.get({})


def unread(arguments: dict[str, Any]) -> dict[str, Any]:
    hidden: dict[int, Any] = {
        id(file): File(
            _Unread(), name=file.name, mime_type=file.mime_type, size=file.size
        )
        for file in received().values()
    }
    return copy.deepcopy(arguments, hidden)


async def returned(file: Any) -> CallToolResult:
    if not isinstance(file, File):
        raise TypeError(f"returned {type(file).__name__}, not a File")
    name = file.name or "file"
    said = f"{name} ({file.mime_type}, {file.size} bytes)"
    if file.size > MAX_INLINE:
        raise ToolError(
            f"The function ran, but its file is too large to return: {said}, "
            f"and the most is {MAX_INLINE} bytes."
        )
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


class Files(Extension):
    identifier = EXTENSION

    def __init__(self, tools: Iterable[Tool]) -> None:
        self._tools = {tool.name: tool for tool in tools if marks_file(tool.parameters)}

    def settings(self) -> dict[str, Any]:
        return {"maxInlineBytes": MAX_INLINE}

    async def intercept_tool_call(
        self,
        params: CallToolRequestParams,
        ctx: ServerRequestContext[Any, Any],
        call_next: CallNext,
    ) -> HandlerResult:
        if (tool := self._tools.get(params.name)) is None:
            return await call_next(ctx)
        try:
            files = _inspect(tool, params.arguments)
        except ToolError as refusal:
            text = TextContent(type="text", text=str(refusal))
            return CallToolResult(content=[text], is_error=True)
        token = _received.set(files)
        try:
            return await call_next(ctx)
        finally:
            _received.reset(token)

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
        listed = [each for each in result["tools"] if each["name"] not in self._tools]
        return {**result, "tools": listed}


def _refusal(file: _FileInput, label: str, rules: FileRules) -> str | None:
    if rules.max_size is not None and file.size > rules.max_size:
        return f"File {label} is over {rules.max_size} bytes, the most this function takes."
    if not rules.accepts(file.mimeType, file.name):
        taken = ", ".join(each for accept in rules.accept for each in accept)
        return f"File {label} is not of a type this function takes: {taken}."
    return None


def _inspect(tool: Tool, arguments: Any) -> dict[str, File]:
    found: list[tuple[dict[str, Any], list[FileRules]]] = []

    def collect(value: Any, rules: list[FileRules]) -> Any:
        if not isinstance(value, dict):
            return None
        found.append((value, rules))
        return value

    walk_files(tool.parameters, arguments, collect)
    files: dict[str, File] = {}
    for value, alternatives in found:
        try:
            file = _FileInput.model_validate(value)
        except ValidationError:
            raise ToolError("A file argument is not a valid FileInput.") from None
        label = repr(file.name or file.id)
        if file.id in files:
            raise ToolError(f"Two files share the id {file.id!r}.")
        refusals = [_refusal(file, label, rules) for rules in alternatives]
        if all(refusals):
            raise ToolError(str(refusals[0]))
        try:
            raw = base64.b64decode(file.data, validate=True)
        except ValueError:
            raw = None
        if raw is None or len(raw) != file.size:
            raise ToolError(
                f"File {label} needs its {file.size} bytes in data, as base64."
            )
        files[file.id] = File(raw, name=file.name, mime_type=file.mimeType)
    if sum(file.size for file in files.values()) > MAX_INLINE:
        raise ToolError(f"The files of one call are over {MAX_INLINE} bytes in total.")
    return files
