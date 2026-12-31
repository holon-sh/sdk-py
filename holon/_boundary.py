"""Single Holon execution boundary: classify errors, correlate traces, log, and project to MCP wire."""

from __future__ import annotations

import json
import logging
from collections.abc import Awaitable, Mapping
from dataclasses import dataclass
from typing import Any
from uuid import uuid4
from weakref import WeakSet

from mcp.server import MCPServer
from mcp.server.mcpserver import Context as McpContext
from mcp.server.mcpserver.exceptions import UnexpectedToolError
from mcp.shared.exceptions import MCPError, NoBackChannelError
from mcp.types import (
    INTERNAL_ERROR,
    INVALID_PARAMS,
    CallToolResult,
    InputRequiredResult,
)
from opentelemetry import trace

from holon._errors import (
    CallError,
    FnError,
    fn_error_problem,
    holon_problem,
    tool_error,
)

_logger = logging.getLogger(__name__)
_MAX_CAUSE_LEN = 4096
_wrapped_servers: WeakSet[MCPServer[Any]] = WeakSet()


@dataclass(frozen=True, slots=True)
class _Refusal:
    message: str
    data: dict[str, Any] | None = None


def _current_trace_id() -> str | None:
    span_context = trace.get_current_span().get_span_context()
    if span_context.is_valid:
        return f"{span_context.trace_id:032x}"
    return None


def _validate_data(data: Any) -> dict[str, Any]:
    if not isinstance(data, Mapping):
        raise TypeError(
            f"FnError data must be a JSON object, got {type(data).__name__}"
        )
    wired: dict[str, Any] = json.loads(json.dumps(dict(data), allow_nan=False))
    return wired


def _optional_data(data: Any) -> dict[str, Any] | None:
    if not isinstance(data, dict):
        return None
    try:
        return _validate_data(data)
    except Exception:  # noqa: BLE001
        return None


def _format_cause(cause: BaseException | None) -> str | None:
    if cause is None:
        return None
    try:
        detail = str(cause)
    except Exception:  # noqa: BLE001
        detail = "<unprintable>"
    text = f"{type(cause).__name__}: {detail}"
    if len(text) > _MAX_CAUSE_LEN:
        return text[: _MAX_CAUSE_LEN - 3] + "..."
    return text


def _refusal(
    name: str,
    message: str,
    *,
    data: dict[str, Any] | None = None,
    cause: BaseException | None = None,
    peer: str | None = None,
) -> _Refusal:
    if _logger.isEnabledFor(logging.WARNING):
        parts = [f"{name} refused: {message!r}"]
        extra: dict[str, Any] = {"tool": name, "refusal": message}
        if peer is not None:
            parts.append(f"peer={peer}")
            extra["peer"] = peer
        if (trace_id := _current_trace_id()) is not None:
            parts.append(f"trace_id={trace_id}")
            extra["trace_id"] = trace_id
        if (formatted := _format_cause(cause)) is not None:
            parts.append(f"cause={formatted}")
            extra["cause"] = formatted
        _logger.warning(" ".join(parts), extra=extra)
    return _Refusal(message=message, data=data)


def crash(name: str, error: Exception) -> MCPError:
    """Log an unexpected failure with traceback and correlation ref, returning a redacted ``-32603``."""
    trace_id = _current_trace_id()
    ref = trace_id or str(uuid4())
    message = f"{name} failed. The app's logs have the cause, under {ref}."
    extra: dict[str, Any] = {"tool": name, "ref": ref}
    if trace_id is not None:
        extra["trace_id"] = trace_id
    _logger.error(message, exc_info=error, extra=extra)
    return MCPError(INTERNAL_ERROR, message)


def _classify(name: str, error: Exception) -> _Refusal | MCPError:
    if isinstance(error, FnError):
        wired: dict[str, Any] | None = None
        if error.data is not None:
            try:
                wired = _validate_data(error.data)
            except Exception as invalid:  # noqa: BLE001
                invalid.__cause__ = error
                return crash(name, invalid)
        return _refusal(name, str(error), data=wired, cause=error.__cause__)

    if isinstance(error, CallError):
        return _refusal(
            name,
            str(error),
            data=_optional_data(error.data),
            peer=f"{error.app}.{error.tool}",
        )

    if isinstance(error, NoBackChannelError):
        return _refusal(
            name,
            f"{name} asks its caller first, and this connection cannot carry the question.",
        )

    if isinstance(error, MCPError) and (parsed := holon_problem(error)) is not None:
        return _refusal(
            name,
            error.error.message,
            data=_optional_data(parsed[1]),
            cause=error,
        )

    return crash(name, error)


def tool_result(name: str, error: Exception) -> CallToolResult:
    outcome = _classify(name, error)
    if isinstance(outcome, _Refusal):
        return tool_error(outcome.message, data=outcome.data)
    raise outcome from error


def rpc_error(
    name: str, error: Exception, *, code: int = INVALID_PARAMS
) -> MCPError:
    outcome = _classify(name, error)
    if isinstance(outcome, _Refusal):
        return MCPError(
            code,
            outcome.message,
            data=fn_error_problem(outcome.data),
        )
    return outcome


async def call_raw_tool(
    name: str,
    call: Awaitable[CallToolResult | InputRequiredResult],
) -> CallToolResult | InputRequiredResult:
    """Run an upstream ``MCPServer`` tool call, preserving Holon ``FnError`` and ``CallError`` refusals."""
    try:
        return await call
    except UnexpectedToolError as error:
        if isinstance(cause := error.__cause__, (FnError, CallError)):
            return tool_result(name, cause)
        raise


def wrap_raw_server(server: MCPServer[Any]) -> None:
    """Preserve Holon ``FnError`` and ``CallError`` refusals when serving a raw ``MCPServer``."""
    if getattr(server, "_holon_tool_boundary", False) or server in _wrapped_servers:
        return
    original = server.call_tool

    async def call_tool(
        name: str,
        arguments: dict[str, Any],
        context: McpContext[Any, Any] | None = None,
    ) -> CallToolResult | InputRequiredResult:
        return await call_raw_tool(name, original(name, arguments, context))

    server.call_tool = call_tool  # type: ignore[method-assign]
    _wrapped_servers.add(server)
