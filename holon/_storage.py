"""Takes files that callers upload to an app's storage.

https://github.com/modelcontextprotocol/experimental-ext-file-uploads/blob/main/specification/draft/file-uploads.md#uploads
"""

from __future__ import annotations

import inspect
import json
import logging
import time
from collections.abc import Iterable, Mapping
from contextvars import ContextVar
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any, Literal, NotRequired, Protocol, TypedDict
from uuid import uuid4

from mcp.server.context import CallNext, HandlerResult, ServerRequestContext
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.mcpserver.tools import Tool
from mcp.shared.exceptions import MCPError
from mcp.types import (
    INVALID_PARAMS,
    MISSING_REQUIRED_CLIENT_CAPABILITY,
    CallToolResult,
    InputRequiredResult,
    TextContent,
)
from pydantic import ValidationError

from holon._files import EXTENSION, File, Owed, arrived, declared, held, marks_file
from holon._uploads import parse_target

_logger = logging.getLogger(__name__)

TTL = 1800.0
_STATE = "files:"


class UploadField(TypedDict):
    name: str
    value: str


class UploadForm(TypedDict):
    fields: list[UploadField]
    fileField: str


class UploadTarget(TypedDict):
    """https://github.com/modelcontextprotocol/experimental-ext-file-uploads/blob/main/specification/draft/file-uploads.md#upload-request"""

    url: str
    method: NotRequired[Literal["PUT", "POST"]]
    headers: NotRequired[Mapping[str, str]]
    form: NotRequired[UploadForm]


class Storage(Protocol):
    """Where the files of a call wait that are too large to send in it.

    Every instance of the app reaches the same storage. It keeps a file for at least 30 minutes, and
    then deletes it. A call that waits for its files is lost if the instance that asked for them stops.

    https://github.com/modelcontextprotocol/experimental-ext-file-uploads/blob/main/specification/draft/file-uploads.md#staging
    """

    async def issue(self, key: str, file: File, expires_at: datetime) -> UploadTarget:
        """Return a URL that takes one write of ``file.size`` bytes for ``key``, until ``expires_at``.

        The bytes of ``file`` cannot be read yet, and its name and type are what the caller claims.

        https://github.com/modelcontextprotocol/experimental-ext-file-uploads/blob/main/specification/draft/file-uploads.md#upload-request
        """
        ...

    async def find(self, key: str) -> File | None:
        """Return the file that was written for ``key``, or None if none was.

        https://github.com/modelcontextprotocol/experimental-ext-file-uploads/blob/main/specification/draft/file-uploads.md#retry
        """
        ...

    async def consume(self, key: str, expires_at: datetime) -> bool:
        """Record ``key`` until ``expires_at``, in one atomic step. Return False if it already was.

        https://github.com/modelcontextprotocol/experimental-ext-file-uploads/blob/main/specification/draft/file-uploads.md#repeated-retries
        """
        ...


def _integral(value: Any) -> Any:
    if isinstance(value, float) and value.is_integer() and abs(value) < 2**53:
        return int(value)
    if isinstance(value, dict):
        return {key: _integral(each) for key, each in value.items()}
    return [*map(_integral, value)] if isinstance(value, list) else value


_spelled: ContextVar[Any] = ContextVar("holon_storage_spelled")


async def equal_numbers(
    ctx: ServerRequestContext[Any, Any], call_next: CallNext
) -> HandlerResult:
    """https://json-schema.org/draft/2020-12/json-schema-core.html#section-4.2.2"""
    if ctx.method == "tools/call" and ctx.params and "arguments" in ctx.params:
        arguments = _integral(ctx.params["arguments"])
        token = _spelled.set(ctx.params["arguments"])
        try:
            params = {**ctx.params, "arguments": arguments}
            return await call_next(replace(ctx, params=params))
        finally:
            _spelled.reset(token)
    return await call_next(ctx)


def _refused(message: str) -> CallToolResult:
    return CallToolResult(
        content=[TextContent(type="text", text=message)], is_error=True
    )


def _invalid_state() -> MCPError:
    return MCPError(INVALID_PARAMS, "Invalid or expired requestState")


def _at(seconds: float) -> datetime:
    return datetime.fromtimestamp(seconds, UTC).replace(microsecond=0)


class Uploads:
    def __init__(
        self, storage: Storage, tools: Iterable[Tool], max_inline: int
    ) -> None:
        self._storage, self._max_inline = storage, max_inline
        self._tools = {t.name: t for t in tools if marks_file(t.parameters)}

    async def __call__(
        self, ctx: ServerRequestContext[Any, Any], call_next: CallNext
    ) -> HandlerResult:
        if ctx.method != "tools/call" or not ctx.params:
            return await call_next(ctx)
        params = {**ctx.params}
        if "arguments" in params:
            params["arguments"] = _spelled.get()
        ctx = replace(ctx, params=params)
        tool = self._tools.get(str(params.get("name")))
        arguments = params.get("arguments")
        if tool is None or not isinstance(arguments, dict):
            return await call_next(ctx)
        state = params.get("requestState")
        if isinstance(state, str) and state.startswith(_STATE):
            return await self._retried(
                ctx, call_next, tool, json.loads(state.removeprefix(_STATE))
            )
        token = arrived.set({})
        try:
            try:
                given = tool.fn_metadata.validate_arguments(arguments)
            except ValidationError:
                return await call_next(ctx)
            files = held(given)
            owed = [file for file in files if isinstance(file._source, Owed)]
            inline = sum(file.size for file in files if file._inline)
            if inline > self._max_inline:
                return _refused(
                    f"The files sent in the call are over {self._max_inline} bytes: upload them."
                )
            if not owed:
                return await call_next(ctx)
            return await self._requested(ctx, tool, given, owed)
        finally:
            arrived.reset(token)

    async def _requested(
        self,
        ctx: ServerRequestContext[Any, Any],
        tool: Tool,
        given: Mapping[str, Any],
        owed: list[File],
    ) -> HandlerResult:
        """https://github.com/modelcontextprotocol/experimental-ext-file-uploads/blob/main/specification/draft/file-uploads.md#upload-request"""
        ids = [file._source.file_id for file in owed if isinstance(file._source, Owed)]
        if len({*ids}) != len(ids):
            return _refused("Invalid arguments: two files share an id")
        if "upload" not in (declared(ctx.session.client_capabilities) or {}):
            needed: dict[str, Any] = {"extensions": {EXTENSION: {"upload": {}}}}
            raise MCPError(
                MISSING_REQUIRED_CLIENT_CAPABILITY,
                "A file of this call has to be uploaded, which the client did not say it can do.",
                {"requiredCapabilities": needed},
            )
        if (prompt := getattr(tool.fn_metadata, "prompt", None)) is not None:
            asked = inspect.signature(prompt).parameters
            try:
                await prompt(**{name: given[name] for name in asked})
            except ToolError as error:
                return _refused(str(error))
        until = time.time() + TTL
        expires_at = _at(until - TTL / 2)
        uploads, files = [], dict[str, tuple[str, int]]()
        for file_id, file in zip(ids, owed, strict=True):
            files[file_id] = key, _ = uuid4().hex, file.size
            target = {
                **await self._storage.issue(key, file, expires_at),
                "fileId": file_id,
                "credentials": "omit",
                "expiresAt": expires_at.isoformat(),
            }
            parse_target(target)
            uploads.append(target)
        return {
            "resultType": "input_required",
            "requestState": _record(files, until, None),
            "_meta": {EXTENSION: {"uploads": uploads}},
        }

    async def _retried(
        self,
        ctx: ServerRequestContext[Any, Any],
        call_next: CallNext,
        tool: Tool,
        record: dict[str, Any],
    ) -> HandlerResult:
        """https://github.com/modelcontextprotocol/experimental-ext-file-uploads/blob/main/specification/draft/file-uploads.md#retry"""
        until = record["until"]
        if time.time() >= until:
            raise _invalid_state()
        found: dict[str, File] = {}
        for file_id, (key, size) in record["files"].items():
            try:
                file = await self._storage.find(key)
            except Exception:
                _logger.exception("The storage could not say whether a file arrived.")
                return _refused(
                    f"This retry of {tool.name} ran nothing: the storage could not be asked for the file {file_id}."
                )
            if file is None or file.size != size:
                return _refused(
                    f"This retry of {tool.name} ran nothing: the file {file_id} did not arrive whole."
                )
            found[file_id] = file
        hints = tool.annotations
        repeats = hints and (hints.read_only_hint or hints.idempotent_hint)
        if not repeats and not await self._storage.consume(
            record["nonce"], _at(until + 1)
        ):
            raise _invalid_state()
        if time.time() >= until:
            raise _invalid_state()
        params = {**(ctx.params or {})}
        del params["requestState"]
        if record["inner"] is not None:
            params["requestState"] = record["inner"]
        token = arrived.set(found)
        try:
            result = await call_next(replace(ctx, params=params))
        finally:
            arrived.reset(token)
        if isinstance(result, InputRequiredResult):
            result = result.model_dump(by_alias=True, mode="json", exclude_none=True)
        if isinstance(result, dict) and result.get("resultType") == "input_required":
            inner = result.get("requestState")
            return {**result, "requestState": _record(record["files"], until, inner)}
        return result


def _record(files: Mapping[str, Any], until: float, inner: object) -> str:
    return _STATE + json.dumps(
        {"files": files, "until": until, "nonce": uuid4().hex, "inner": inner}
    )
