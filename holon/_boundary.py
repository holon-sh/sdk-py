"""Single Holon execution boundary: classify errors, correlate traces, log, and project to MCP wire."""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

import pydantic_core
from mcp.server import CallNext, HandlerResult, MCPServer, ServerRequestContext
from mcp.server._otel import OpenTelemetryMiddleware
from mcp.server.mcpserver import Context as McpContext
from mcp.server.mcpserver.exceptions import (
    ToolError as McpToolError,
)
from mcp.server.mcpserver.exceptions import (
    UnexpectedResourceError,
    UnexpectedToolError,
)
from mcp.server.request_state import RequestStateBoundary
from mcp.shared._middleware import dump_payload
from mcp.shared.exceptions import MCPError, NoBackChannelError
from mcp.types import (
    INTERNAL_ERROR,
    INVALID_PARAMS,
    SERVER_INFO_META_KEY,
    CallToolRequestParams,
    CallToolResult,
    InputRequiredResult,
    TextContent,
)
from mcp_types.methods import serialize_server_result
from mcp_types.version import MODERN_PROTOCOL_VERSIONS
from opentelemetry import trace
from pydantic import ValidationError

from holon._errors import (
    CallError,
    FnError,
    fn_error_problem,
    holon_problem,
    tool_error,
)

_logger = logging.getLogger(__name__)
_mcp_server_logger = logging.getLogger("mcp.server.mcpserver.server")
_MAX_CAUSE_LEN = 4096
_TRANSPARENT_WRAPPERS = (
    UnexpectedToolError,
    UnexpectedResourceError,
    pydantic_core.PydanticSerializationError,
    McpToolError,
)


@dataclass(frozen=True, slots=True)
class _Refusal:
    message: str
    data: dict[str, Any] | None = None
    cause: BaseException | None = None
    peer: str | None = None


class _RefusalError(McpToolError):
    """Anticipated Holon refusal raised through ``MCPServer.call_tool``."""

    def __init__(self, refusal: _Refusal) -> None:
        super().__init__(refusal.message)
        self.refusal = refusal


class _DeferredCrash(Exception):
    """Crash captured during tool execution, logged and redacted at the wire boundary."""

    def __init__(self, failure: Exception) -> None:
        super().__init__("Holon tool execution failed")
        self.failure = failure


def _current_trace_id() -> str | None:
    span_context = trace.get_current_span().get_span_context()
    if span_context.is_valid:
        return f"{span_context.trace_id:032x}"
    return None


def _plain_str(value: object) -> str:
    return str.__str__(str(value))


def _normalize_json(value: Any, seen: set[int]) -> Any:
    if isinstance(value, Mapping):
        obj_id = id(value)
        if obj_id in seen:
            raise ValueError("FnError data contains a circular reference")
        seen.add(obj_id)
        try:
            normalized: dict[str, Any] = {}
            for key, item in value.items():
                if not isinstance(key, str):
                    raise TypeError(
                        f"FnError data keys must be strings, got {type(key).__name__}"
                    )
                normalized[str.__str__(key)] = _normalize_json(item, seen)
            return normalized
        finally:
            seen.remove(obj_id)
    if isinstance(value, (list, tuple)):
        obj_id = id(value)
        if obj_id in seen:
            raise ValueError("FnError data contains a circular reference")
        seen.add(obj_id)
        try:
            return [_normalize_json(item, seen) for item in value]
        finally:
            seen.remove(obj_id)
    return value


def _validate_data(data: Any) -> dict[str, Any]:
    if not isinstance(data, Mapping):
        raise TypeError(
            f"FnError data must be a JSON object, got {type(data).__name__}"
        )
    normalized = _normalize_json(data, set())
    encoded = json.dumps(normalized, ensure_ascii=False, allow_nan=False).encode(
        "utf-8"
    )
    wired: dict[str, Any] = json.loads(encoded)
    return wired


def _optional_data(data: Any) -> dict[str, Any] | None:
    if not isinstance(data, Mapping):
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


def _log_refusal(name: str, refusal: _Refusal) -> None:
    if not _logger.isEnabledFor(logging.WARNING):
        return
    parts = [f"{name} refused: {refusal.message!r}"]
    extra: dict[str, Any] = {"tool": name, "refusal": refusal.message}
    if refusal.peer is not None:
        parts.append(f"peer={refusal.peer}")
        extra["peer"] = refusal.peer
    if (trace_id := _current_trace_id()) is not None:
        parts.append(f"trace_id={trace_id}")
        extra["trace_id"] = trace_id
    if (formatted := _format_cause(refusal.cause)) is not None:
        parts.append(f"cause={formatted}")
        extra["cause"] = formatted
    _logger.warning(" ".join(parts), extra=extra)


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


def _is_holon_problem(error: Exception) -> bool:
    if not isinstance(error, MCPError):
        return False
    try:
        return holon_problem(error) is not None
    except Exception:  # noqa: BLE001
        return False


def _find_holon_error(error: Exception) -> Exception | None:
    cur: BaseException | None = error
    seen: set[int] = set()
    while isinstance(cur, Exception) and id(cur) not in seen:
        seen.add(id(cur))
        if isinstance(
            cur, (_DeferredCrash, _RefusalError, FnError, CallError)
        ) or _is_holon_problem(cur):
            return cur
        if isinstance(cur, _TRANSPARENT_WRAPPERS):
            cur = cur.__cause__
            continue
        return None
    return None


def _prepare(
    name: str, error: Exception, *, crash_all: bool
) -> _Refusal | _DeferredCrash | None:
    found = _find_holon_error(error)
    if isinstance(found, _DeferredCrash):
        return found if found is error else _DeferredCrash(found.failure)
    if isinstance(found, _RefusalError):
        return found.refusal

    target = found if found is not None else error
    try:
        if isinstance(target, FnError):
            raw_data = target.data
            wired = _validate_data(raw_data) if raw_data is not None else None
            return _Refusal(
                message=_plain_str(target),
                data=wired,
                cause=target.__cause__,
            )

        if isinstance(target, CallError):
            peer = f"{_plain_str(target.app)}.{_plain_str(target.tool)}"
            return _Refusal(
                message=_plain_str(target),
                data=_optional_data(target.data),
                peer=peer,
            )

        if crash_all and isinstance(target, NoBackChannelError):
            return _Refusal(
                message=f"{name} asks its caller first, and this connection cannot carry the question.",
            )

        if (
            isinstance(target, MCPError)
            and (parsed := holon_problem(target)) is not None
        ):
            return _Refusal(
                message=_plain_str(target.error.message),
                data=_optional_data(parsed[1]),
                cause=target,
            )
    except Exception as failure:  # noqa: BLE001
        if failure is not target and failure.__cause__ is None:
            failure.__cause__ = target
        return _DeferredCrash(failure)

    return _DeferredCrash(error) if crash_all else None


def tool_result(name: str, error: Exception) -> CallToolResult:
    outcome = _prepare(name, error, crash_all=True)
    if isinstance(outcome, _Refusal):
        _log_refusal(name, outcome)
        return tool_error(outcome.message, data=outcome.data)
    assert isinstance(outcome, _DeferredCrash)
    raise crash(name, outcome.failure) from error


def rpc_error(name: str, error: Exception, *, code: int = INVALID_PARAMS) -> MCPError:
    outcome = _prepare(name, error, crash_all=True)
    if isinstance(outcome, _Refusal):
        _log_refusal(name, outcome)
        return MCPError(
            code,
            outcome.message,
            data=fn_error_problem(outcome.data),
        )
    assert isinstance(outcome, _DeferredCrash)
    return crash(name, outcome.failure)


def holon_tool_error(name: str, error: Exception) -> Exception:
    if isinstance(error, _RefusalError):
        return error
    outcome = _prepare(name, error, crash_all=True)
    if isinstance(outcome, _Refusal):
        return _RefusalError(outcome)
    assert isinstance(outcome, _DeferredCrash)
    return outcome


def _raw_tool_error(name: str, error: Exception) -> Exception | None:
    if isinstance(error, _RefusalError):
        return error
    outcome = _prepare(name, error, crash_all=False)
    if outcome is None:
        return None
    if isinstance(outcome, _Refusal):
        return _RefusalError(outcome)
    return outcome


def _project_raw_wire_error(name: str, error: Exception) -> CallToolResult | None:
    outcome = _prepare(name, error, crash_all=False)
    if outcome is None:
        return None
    if isinstance(outcome, _Refusal):
        _log_refusal(name, outcome)
        return tool_error(outcome.message, data=outcome.data)
    raise crash(name, outcome.failure) from error


def install(server: MCPServer[Any]) -> None:
    """Install Holon's two-tier error boundary on ``server`` (idempotent by object identity)."""
    if "_holon_boundary" in vars(server):
        return
    vars(server)["_holon_boundary"] = True

    # Ring 1: ToolManager.call_tool preserves MCPServer.call_tool's raising contract.
    tool_manager = server._tool_manager

    async def _call_managed_tool(
        name: str,
        arguments: dict[str, Any],
        context: McpContext[Any, Any],
        convert_result: bool = False,
    ) -> Any:
        tool = tool_manager.get_tool(name)
        if tool is None:
            raise McpToolError(f"Unknown tool: {name}")
        try:
            raw_result = await tool.run(arguments, context, convert_result=False)
        except Exception as error:
            if (mapped := _raw_tool_error(tool.name, error)) is not None:
                if mapped is error:
                    raise
                raise mapped from error
            raise
        if not convert_result:
            return raw_result
        try:
            return tool.fn_metadata.convert_result(raw_result)
        except Exception as conv_err:
            probe: Exception = conv_err
            if (
                isinstance(conv_err, pydantic_core.PydanticSerializationError)
                and conv_err.__cause__ is None
            ):
                try:
                    pydantic_core.to_jsonable_python(raw_result, fallback=str)
                except Exception as recovered:  # noqa: BLE001
                    probe = recovered
            if (mapped := _raw_tool_error(tool.name, probe)) is not None:
                if mapped is conv_err:
                    raise
                raise mapped from conv_err
            if isinstance(conv_err, MCPError):
                raise
            raise UnexpectedToolError(f"Error executing tool {tool.name}") from conv_err

    tool_manager.call_tool = _call_managed_tool  # type: ignore[method-assign]

    # Ring 2: Wire tools/call projection inside _handle_call_tool.
    async def _handle_call_tool(
        ctx: ServerRequestContext[Any, Any], params: CallToolRequestParams
    ) -> CallToolResult | InputRequiredResult:
        context = McpContext(
            request_context=ctx,
            mcp_server=server,
            input_params=params,
            subscriptions=server._subscriptions,
        )
        try:
            return await server.call_tool(params.name, params.arguments or {}, context)
        except Exception as error:
            if (projected := _project_raw_wire_error(params.name, error)) is not None:
                return projected
            if isinstance(error, MCPError):
                raise
            if isinstance(error, McpToolError) and not isinstance(
                error, UnexpectedToolError
            ):
                if isinstance(error.__cause__, ValidationError):
                    fields = sorted(
                        {
                            ".".join(str(part) for part in err["loc"])
                            for err in error.__cause__.errors()
                        }
                    )
                    _mcp_server_logger.info(
                        "Tool %r rejected arguments: %r", params.name, fields
                    )
                else:
                    _mcp_server_logger.info(
                        "Tool %r failed: %r", params.name, str(error)
                    )
            else:
                _mcp_server_logger.exception(
                    "Tool %r raised an unexpected exception", params.name
                )
            return CallToolResult(
                content=[TextContent(type="text", text=str(error))], is_error=True
            )

    server._handle_call_tool = _handle_call_tool  # type: ignore[method-assign]
    server._install_tool_call_handler()

    # Ring 3: Guard Extension.intercept_tool_call on the low-level tools/call handler.
    if (entry := server._lowlevel_server.get_request_handler("tools/call")) is not None:
        inner_handler = entry.handler

        async def _guarded_handler(
            ctx: ServerRequestContext[Any, Any], params: CallToolRequestParams
        ) -> HandlerResult:
            try:
                return await inner_handler(ctx, params)
            except Exception as error:
                if (
                    projected := _project_raw_wire_error(params.name, error)
                ) is not None:
                    return projected
                raise

        server._lowlevel_server.add_request_handler(
            "tools/call", CallToolRequestParams, _guarded_handler
        )

    # Ring 4: Guard MethodMiddleware.on_call_tool / Server.middleware / Extension.middleware_layers.
    async def _tools_call_middleware(
        ctx: ServerRequestContext[Any, Any], call_next: CallNext
    ) -> HandlerResult:
        if ctx.method != "tools/call" or ctx.request_id is None:
            return await call_next(ctx)
        try:
            return await call_next(ctx)
        except Exception as error:
            raw_name = (
                ctx.params.get("name") if isinstance(ctx.params, Mapping) else None
            )
            name = raw_name if isinstance(raw_name, str) and raw_name else "tools/call"
            if (projected := _project_raw_wire_error(name, error)) is None:
                raise
            dumped = serialize_server_result(
                "tools/call", ctx.protocol_version, dump_payload(projected)
            )
            if ctx.protocol_version in MODERN_PROTOCOL_VERSIONS:
                dumped["_meta"] = {
                    SERVER_INFO_META_KEY: server._lowlevel_server.server_info_stamp
                }
            return dumped

    index = 0
    while index < len(server.middleware) and isinstance(
        server.middleware[index], (OpenTelemetryMiddleware, RequestStateBoundary)
    ):
        index += 1
    server.middleware.insert(index, _tools_call_middleware)
