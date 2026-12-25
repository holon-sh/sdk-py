"""Client side: send File arguments and read the files a tool returns."""

from __future__ import annotations

import base64
import copy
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
)
from pydantic_core import PydanticSerializationError, to_json

from holon.ext.files._file import File, described, noted
from holon.ext.files._wire import EXTENSION, b64url, declared

FILES = advertise(EXTENSION)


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
            fallback=self._note,
        )

    def _note(self, value: Any) -> dict[str, Any]:
        if isinstance(value, File):
            return noted(value, self._files)
        raise PydanticSerializationError(
            f"Unable to serialize unknown type: {type(value)}"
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
        ready = True
        if self._files:
            try:
                server = await client.session.send_request(
                    DiscoverRequest(), DiscoverResult
                )
            except MCPError as error:
                if error.error.code not in (1001, 1002):
                    raise
                ready = False
            else:
                self._check(declared(server.capabilities), label)
        sent: dict[str, dict[str, Any]] = {}
        for key, file in self._files.items():
            sent[key] = described(file, f"file-{len(sent) + 1}")
            if ready:
                raw = await file.read()
                value = b64url(hashlib.sha256(raw).digest())
                sent[key]["digest"] = {"algorithm": "sha-256", "value": value}
                if raw:
                    sent[key]["data"] = base64.b64encode(raw).decode()
        arguments = json.loads(
            self._json, object_hook=lambda value: sent.get(str(value.get("id")), value)
        )
        return arguments, ready

    def _check(self, settings: Mapping[str, Any] | None, label: str) -> None:
        if settings is None:
            raise ToolError(
                f"{label} did not run: the server does not accept file arguments"
            )
        most = settings.get("maxInlineBytes")
        most = most if isinstance(most, int | float) else 0
        if sum(file.size for file in self._files.values()) > most:
            raise ToolError(
                f"{label} did not run: its files are over {most} bytes, the most the app takes"
            )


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
