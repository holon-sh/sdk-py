"""Client side: send File arguments and read the files a tool returns."""

from __future__ import annotations

import base64
import hashlib
import json
import re
from collections.abc import Mapping
from typing import Any
from urllib.parse import unquote

from mcp import Client
from mcp.client.extension import advertise
from mcp.server.mcpserver.exceptions import ToolError
from mcp.shared.exceptions import MCPError
from mcp.types import (
    BlobResourceContents,
    CallToolResult,
    DiscoverRequest,
    DiscoverResult,
    EmbeddedResource,
    RequestParams,
)
from pydantic_core import PydanticSerializationError, to_json

from holon.ext.files._file import File, described, noted
from holon.ext.files._wire import EXTENSION, b64url, declared

FILES = advertise(EXTENSION)


class Written:
    """A call's arguments as the MCP SDK writes them, which finds each file they hold."""

    def __init__(self, arguments: Mapping[str, object]) -> None:
        self._files: dict[str, File] = {}
        self._json = to_json(
            arguments,
            by_alias=True,
            exclude_none=True,
            context=self._files,
            fallback=self._note,
        )

    def _note(self, value: Any) -> dict[str, Any]:
        if isinstance(value, File):
            return noted(value, self._files)
        raise PydanticSerializationError(
            f"Unable to serialize unknown type: {type(value)}"
        )

    async def inlined(
        self, client: Client, app: str, tool: str, meta: Mapping[str, Any] | None
    ) -> dict[str, Any]:
        """Return the arguments with the bytes of their files, once the server says it takes them."""
        sent: dict[str, dict[str, Any]] = {}
        if self._files:
            # A gateway that reads the tool's name asks here for the approvals its call needs.
            named = {"_meta": {**(meta or {}), "sh.holon/tool": tool}}
            server = await client.session.send_request(
                DiscoverRequest(params=RequestParams.model_validate(named)),
                DiscoverResult,
            )
            settings = declared(server.capabilities)
            if settings is None:
                raise ToolError(
                    f"{app}.{tool} did not run: the server does not accept file arguments"
                )
            most = settings.get("maxInlineBytes")
            most = most if isinstance(most, int | float) else 0
            if sum(file.size for file in self._files.values()) > most:
                raise ToolError(
                    f"{app}.{tool} did not run: its files are over {most} bytes, the most the app takes"
                )
        for key, file in self._files.items():
            raw = await file.read()
            digest = b64url(hashlib.sha256(raw).digest())
            sent[key] = {
                **described(file, f"file-{len(sent) + 1}"),
                "digest": {"algorithm": "sha-256", "value": digest},
                **({"data": base64.b64encode(raw).decode()} if raw else {}),
            }
        arguments: dict[str, Any] = json.loads(
            self._json, object_hook=lambda value: sent.get(str(value.get("id")), value)
        )
        return arguments


def asked(
    error: Exception, answered: Mapping[str, object] | None
) -> dict[str, Any] | None:
    """Return what a server asks before it says which files it takes, such as an approval.

    None for any other error, and once it was answered.
    """
    question = error.error.data if isinstance(error, MCPError) else None
    if not isinstance(question, dict) or question.get("resultType") != "input_required":
        return None
    requests = question.get("inputRequests") or {}
    return None if requests.keys() & (answered or {}).keys() else question


def downloads(result: CallToolResult) -> list[File]:
    """List the files a tool returned."""
    files = []
    for part in result.content:
        if isinstance(part, EmbeddedResource):
            held = part.resource
            name = unquote(re.split("[?#]", held.uri)[0])
            if isinstance(held, BlobResourceContents):
                # Some encoders break it into lines.
                raw = base64.b64decode("".join(held.blob.split()), validate=True)
                files.append(File(raw, name=name, mime_type=held.mime_type))
            else:
                kind = held.mime_type or "text/plain"
                files.append(File(held.text.encode(), name=name, mime_type=kind))
    return files
