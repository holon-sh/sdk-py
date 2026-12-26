"""Client side: send File arguments and read the files a tool returns."""

from __future__ import annotations

import base64
import copy
import hashlib
import json
import re
from collections.abc import Mapping
from functools import partial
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
from pydantic_core import to_json

from holon.ext.files._file import (
    EXTENSION,
    File,
    b64url,
    declared,
    described,
    note_file,
)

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
                raise ToolError(
                    f"{label} did not run: the server does not accept file arguments"
                )
            most = settings.get("maxInlineBytes")
            limit = most if isinstance(most, int | float) else 0
            if sum(file.size for file in self._files.values()) > limit:
                raise ToolError(
                    f"{label} did not run: its files are over {limit} bytes, the most the app takes"
                )
        sent, cached = dict[str, dict[str, Any]](), dict[int, dict[str, Any]]()
        for i, (key, file) in enumerate(self._files.items(), 1):
            if ready and id(file) not in cached:
                raw = await file.read()
                digest = {
                    "algorithm": "sha-256",
                    "value": b64url(hashlib.sha256(raw).digest()),
                }
                data = {"data": base64.b64encode(raw).decode()} if raw else {}
                cached[id(file)] = {"digest": digest, **data}
            sent[key] = {**described(file, f"file-{i}"), **cached.get(id(file), {})}
        arguments: dict[str, Any] = json.loads(
            self._json, object_hook=lambda v: sent.get(str(v.get("id")), v)
        )
        return arguments, ready


def downloads(result: CallToolResult) -> list[File]:
    """List the files a tool returned."""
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
