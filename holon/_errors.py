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
            message = f"{app}.{tool}: additional input required:" + "".join(
                f" {asked.params.message} {getattr(asked.params, 'url', '')}".rstrip()
                for asked in (result.input_requests or {}).values()
                if isinstance(asked, ElicitRequest)
            )
        else:
            text = "\n".join(
                part.text for part in result.content if isinstance(part, TextContent)
            )
            message = text if text.strip() else f"{app}.{tool}: tool failed"
        super().__init__(message)


class TaskCancelled(ToolError, RuntimeError):
    """The task was cancelled."""


class Rejected(MCPError):
    """A failure that came with an HTTP status, which says more than its code does."""

    def __init__(self, error: ErrorData, status: int) -> None:
        super().__init__(error.code, error.message, error.data)
        self.status = status


def passing(error: Exception) -> bool:
    """Whether asking again may work: the server was out of reach or failed, and refused nothing."""
    if isinstance(error, Rejected):
        return error.status >= 500 or error.status in (408, 425, 429)
    if isinstance(error, MCPError):
        codes = (INTERNAL_ERROR, CONNECTION_CLOSED, REQUEST_TIMEOUT)
        return error.error.code in codes
    return isinstance(error, (httpx2.TransportError, SubscriptionLost, TimeoutError))
