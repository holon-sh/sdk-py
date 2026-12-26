from __future__ import annotations

import base64
import copy
from collections.abc import AsyncIterator, Iterable, Mapping
from typing import Any
from urllib.parse import quote

from mcp.server.context import CallNext, HandlerResult, ServerRequestContext
from mcp.server.extension import Extension
from mcp.server.mcpserver.tools import Tool
from mcp.types import (
    BlobResourceContents,
    CallToolResult,
    EmbeddedResource,
    TextContent,
)

from holon.ext.files._file import EXTENSION, File, declared, marks_file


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
