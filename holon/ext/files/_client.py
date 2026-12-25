"""Client side: send File arguments and read the files a tool returns."""

from __future__ import annotations

import base64
import hashlib
from collections.abc import Mapping
from dataclasses import fields, is_dataclass
from typing import Any
from urllib.parse import unquote

import anyio
from mcp import Client
from mcp.client.extension import advertise
from mcp.server.mcpserver.exceptions import ToolError
from mcp.shared.exceptions import MCPError
from mcp.types import (
    BlobResourceContents,
    CallToolResult,
    DiscoverResult,
    EmbeddedResource,
)
from pydantic import BaseModel

from holon.ext.files._file import File, described
from holon.ext.files._wire import EXTENSION, FileRules, b64url, declared, walk_files

FILES = advertise(EXTENSION)


class Transfers:
    def __init__(self, label: str) -> None:
        self.label = label
        self._owed: list[tuple[File, dict[str, Any], bool]] = []

    def _fail(self, reason: str) -> ToolError:
        return ToolError(f"{self.label} did not run: {reason}")

    async def _discover(
        self, client: Client, timeout: float | None
    ) -> Mapping[str, Any] | None:
        try:
            with anyio.fail_after(timeout):
                raw = await client.session.send_discover(client.protocol_version)
        except MCPError as error:
            if error.error.code in (1001, 1002):
                return None
            raise
        advertised = declared(DiscoverResult.model_validate(raw).capabilities)
        if advertised is None:
            raise self._fail("the server does not accept file arguments")
        return advertised

    async def prepare(
        self,
        client: Client,
        schema: Mapping[str, Any],
        arguments: dict[str, Any],
        timeout: float | None = None,
    ) -> dict[str, Any]:
        sent: list[tuple[File, dict[str, Any], list[FileRules]]] = []

        def place(value: Any, rules: list[FileRules]) -> Any:
            if not isinstance(value, File):
                return None
            entry = described(value, f"file-{len(sent) + 1}")
            sent.append((value, entry, rules))
            return entry

        replaced: dict[str, Any] = walk_files(
            schema, arguments, place, holds=holds_file
        )
        if holds_file(replaced):
            raise ValueError(
                f"{self.label}: a File was passed where the tool takes no file, or in "
                "a model or dataclass instead of a dict"
            )
        for file, entry, alternatives in sent:
            fitting = [
                rules
                for rules in alternatives
                if rules.max_size is None or file.size <= rules.max_size
            ]
            if not fitting:
                raise self._fail(f"{file} is larger than the tool accepts")
            accepting = [
                rules for rules in fitting if rules.accepts(file.mime_type, file.name)
            ]
            digest = any(rules.digest for rules in accepting or fitting)
            self._owed.append((file, entry, digest))
        await self.attach(client, timeout)
        return replaced

    async def attach(self, client: Client, timeout: float | None = None) -> None:
        if not self._owed:
            return
        settings = await self._discover(client, timeout)
        if settings is None:
            return
        most = settings.get("maxInlineBytes")
        most = most if isinstance(most, int) else 0
        if sum(file.size for file, *_ in self._owed) > most:
            raise self._fail(f"its files are over {most} bytes, the most the app takes")
        for file, entry, digest in self._owed:
            raw = await file.read()
            if digest:
                value = b64url(hashlib.sha256(raw).digest())
                entry["digest"] = {"algorithm": "sha-256", "value": value}
            if raw:
                entry["data"] = base64.b64encode(raw).decode()
        self._owed.clear()


def holds_file(value: Any) -> bool:
    if isinstance(value, BaseModel):
        value = dict(BaseModel.__iter__(value))
    elif is_dataclass(value) and not isinstance(value, type):
        value = [getattr(value, each.name) for each in fields(value)]
    if isinstance(value, dict):
        value = list(value.values())
    return isinstance(value, File) or (
        isinstance(value, list | tuple) and any(map(holds_file, value))
    )


def downloads(result: CallToolResult) -> list[File]:
    """List the files a tool returned."""
    return [
        File(
            base64.b64decode(blob.blob, validate=True),
            name=unquote(blob.uri.rsplit("/", 1)[-1]),
            mime_type=blob.mime_type,
        )
        for part in result.content
        if isinstance(part, EmbeddedResource)
        and isinstance(blob := part.resource, BlobResourceContents)
    ]
