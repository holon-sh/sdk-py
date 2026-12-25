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


class TaskCancelled(_TaskError):
    """The task was cancelled, and its function has returned."""


class TaskInterrupted(_TaskError):
    """A crash, a deploy or a restart cut the task. What it had done by then is unknown."""


class TaskTimedOut(TaskInterrupted):
    """The task was cut because it ran for longer than Holon allows."""


class TaskGone(_TaskError):
    """No task of this caller has that id. It may have expired."""


class TaskLimitError(_TaskError):
    """Holon refused the task, or its result.

    Attributes:
        limit: ``"tasks"`` when too many are running, and ``"result"`` when what the function
            returned is too large to keep.
    """

    def __init__(self, message: str, limit: str) -> None:
        self.limit = limit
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
