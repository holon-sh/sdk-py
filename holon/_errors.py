"""What calling another app raises."""

from __future__ import annotations

import asyncio
import random

import httpx2
from mcp import types
from mcp.client.subscriptions import SubscriptionLost
from mcp.server.mcpserver.exceptions import ToolError
from mcp.shared.exceptions import MCPError


def error_text(
    app: str,
    tool: str,
    result: types.CallToolResult | types.InputRequiredResult,
) -> str:
    if isinstance(result, types.InputRequiredResult):
        return f"{app}.{tool}: additional input required:" + "".join(
            f" {asked.params.message} {getattr(asked.params, 'url', '')}".rstrip()
            for asked in (result.input_requests or {}).values()
            if isinstance(asked, types.ElicitRequest)
        )
    text = "\n".join(
        part.text for part in result.content if isinstance(part, types.TextContent)
    )
    return text if text.strip() else f"{app}.{tool}: tool failed"


def tool_error(text: str) -> types.CallToolResult:
    """The result of a tool that failed, and says ``text`` of it."""
    return types.CallToolResult(
        content=[types.TextContent(type="text", text=text)], is_error=True
    )


class ToolCallError(ToolError, RuntimeError):
    """What a call to another app raises when the function refused it, with the function's own message.

    A call that asked something which nobody answered raises it too, and so does the ``result()`` of a
    task that failed or was cancelled. It is a :class:`~holon.app.ToolError`, so a function that does not
    catch it passes the message on to its own caller.

    Attributes:
        result: The whole MCP result that said so.
    """

    def __init__(
        self,
        app: str,
        tool: str,
        result: types.CallToolResult | types.InputRequiredResult,
    ) -> None:
        self.result = result
        super().__init__(error_text(app, tool, result))


class Rejected(MCPError):
    """A failure that came with an HTTP status, which says more than its code does."""

    def __init__(self, error: types.ErrorData, status: int) -> None:
        super().__init__(error.code, error.message, error.data)
        self.status = status


def passing(error: Exception) -> bool:
    """Whether asking again may work: the server was out of reach or failed, and refused nothing."""
    if isinstance(error, Rejected):
        return error.status >= 500 or error.status in (408, 425, 429)
    if isinstance(error, MCPError):
        return error.error.code in (
            types.INTERNAL_ERROR,
            types.CONNECTION_CLOSED,
            types.REQUEST_TIMEOUT,
        )
    return isinstance(error, (httpx2.TransportError, SubscriptionLost, TimeoutError))


_STEADY = 10.0
"""Seconds a stream stays open before its end counts as the first in a row."""


class Waits:
    """Growing waits between attempts, spread out so that clients of one server do not return together."""

    def __init__(self) -> None:
        self.count = 0

    async def next(self, *, since: float | None = None) -> None:
        if since is not None and asyncio.get_running_loop().time() - since > _STEADY:
            self.count = 0
        longest = min(0.5 * 2 ** min(self.count, 6), 30)
        self.count += 1
        await asyncio.sleep(random.uniform(longest / 2, longest))
