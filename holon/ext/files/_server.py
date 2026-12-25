from __future__ import annotations

import base64
import copy
from collections.abc import AsyncIterator, Iterable, Mapping
from contextvars import ContextVar
from typing import Annotated, Any
from urllib.parse import quote

from mcp.server.context import CallNext, HandlerResult, ServerRequestContext
from mcp.server.extension import Extension
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.mcpserver.tools import Tool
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
            size: int | None = node["x-mcp-file"].get("maxSize")
            if size is None:
                raise TypeError(
                    "state the largest size of a File: Annotated[File, MaxSize(...)]."
                )
            return size
        parts = [*node.get("properties", {}).values(), *node.get("prefixItems", ())]
        unions = [*node.get("anyOf", ()), *node.get("oneOf", ())]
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
            lengths = [node.get("maxItems"), node.get("maxProperties"), shared]
            if not (stated := [length for length in lengths if length is not None]):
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
    defs = schema.get("$defs", {})

    def reached(node: Any) -> dict[str, Any]:
        found, nodes = dict[str, Any](), [node]
        while nodes:
            node = nodes.pop()
            if isinstance(node, list):
                nodes += node
            elif isinstance(node, dict):
                nodes += node.values()
                name = str(node.get("$ref"))[8:]
                if name in defs and name not in found:
                    found[name] = defs[name]
                    nodes.append(defs[name])
        return found

    rest = dict[str, Any]()
    for name, each in schema["properties"].items():
        if not marks_file([each, reached(each)]):
            rest[name] = each
        elif name in schema.get("required", ()):
            return None
    left = {**schema, "properties": rest, "$defs": reached(rest)}
    if not left["$defs"]:
        del left["$defs"]
    return left


class Files(Extension):
    identifier = EXTENSION

    def __init__(self, tools: Iterable[Tool]) -> None:
        self._tools = {tool.name: tool for tool in tools if marks_file(tool.parameters)}
        self._without = {
            name: without_files(tool.parameters) for name, tool in self._tools.items()
        }

    def settings(self) -> dict[str, Any]:
        most = (inline_bytes(tool.parameters) for tool in self._tools.values())
        return {"maxInlineBytes": max(most)}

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
        listed = [
            {**each, "inputSchema": schema}
            for each in result["tools"]
            if (schema := self._without.get(each["name"], each["inputSchema"]))
        ]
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
    return files
