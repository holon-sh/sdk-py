"""What calling another app raises."""

from __future__ import annotations

import httpx2
from mcp.client.subscriptions import SubscriptionLost
from mcp.server.mcpserver.exceptions import ToolError
from mcp.shared.exceptions import MCPError
from mcp.types import (
    CONNECTION_CLOSED,
    INTERNAL_ERROR,
    REQUEST_TIMEOUT,
    CallToolResult,
    ElicitRequest,
    ErrorData,
    InputRequiredResult,
    TextContent,
)

FAILED = "sh.holon/failed"
"""Marks, in a result's ``_meta``, an error the function did not raise on purpose."""


class ToolCallError(ToolError, RuntimeError):
    """Raised by ``apps.<app>.<tool>`` when a tool fails or needs input.

    Subclasses ``mcp.server.mcpserver.exceptions.ToolError`` so uncaught peer errors inside
    an ``MCPServer`` tool surface their detail to callers instead of a generic failure.

    Attributes:
        result: The error or input-required result.
    """

    def __init__(
        self, app: str, tool: str, result: CallToolResult | InputRequiredResult
    ) -> None:
        self.result = result
        if isinstance(result, InputRequiredResult):
            message = "additional input required"
            detail = " ".join(
                f"{request.params.message} {getattr(request.params, 'url', '')}".strip()
                for request in (result.input_requests or {}).values()
                if isinstance(request, ElicitRequest)
            )
        else:
            message = "tool failed"
            detail = next(
                (part.text for part in result.content if isinstance(part, TextContent)),
                "",
            )
        if detail:
            message = f"{message}: {detail}"
        super().__init__(f"{app}.{tool}: {message}")


class _TaskError(ToolError, RuntimeError):
    pass


class NotATask(_TaskError):
    """Raised by ``start`` when the function is no longer declared with ``task=True``. It did not run."""


class TaskLimitError(_TaskError):
    """Raised by ``start`` when too many tasks are running. The function did not run."""


class TaskEnded(_TaskError):
    """The task has no answer and never will have one, so its id can be forgotten.

    The message says why: somebody cancelled it, a crash or a deploy cut it, it ran for too long, its
    result was too large to keep, or Holon has no such task of this caller. As a ``ToolError`` it
    reaches the caller of a function that does not catch it.

    Attributes:
        cancelled: Whether somebody cancelled it. How much the function did before it ended is
            unknown either way.
    """

    def __init__(self, message: str, *, cancelled: bool = False) -> None:
        self.cancelled = cancelled
        super().__init__(message)


class Rejected(MCPError):
    """A failure that came with an HTTP status, which says more than its code does."""

    def __init__(self, error: ErrorData, status: int) -> None:
        super().__init__(error.code, error.message, error.data)
        self.status = status


def failed(result: object) -> bool:
    """Whether a result says that its function crashed."""
    return isinstance(result, CallToolResult) and bool((result.meta or {}).get(FAILED))


def passing(error: Exception) -> bool:
    """Whether asking again may work: the server was out of reach or failed, and refused nothing."""
    if isinstance(error, ToolCallError):
        return failed(error.result)
    if isinstance(error, Rejected):
        return error.status >= 500 or error.status in (408, 425, 429)
    if isinstance(error, MCPError):
        codes = (INTERNAL_ERROR, CONNECTION_CLOSED, REQUEST_TIMEOUT)
        return error.error.code in codes
    return isinstance(error, (httpx2.TransportError, SubscriptionLost, TimeoutError))
