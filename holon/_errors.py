"""Public error types and client retry helpers."""

from __future__ import annotations

import asyncio
import random
from collections.abc import Mapping
from typing import Any

import httpx2
from mcp import types
from mcp.client.subscriptions import SubscriptionLost
from mcp.shared.exceptions import MCPError

HOLON_PROBLEM_PREFIX = "https://holonlabs.ai/problems/"
FN_ERROR_PROBLEM_TYPE = f"{HOLON_PROBLEM_PREFIX}fn-error"


class FnError(Exception):
    """The error to raise for what a caller should read, such as ``FnError('tea is not on sale.')``.

    The message of any other exception stays in the app's logs, and the caller gets a reference to
    look it up by. Attach a private underlying cause with ``raise FnError("...") from cause``; the
    cause is logged at warning level and never sent on the wire.

    Args:
        message: What the caller reads.
        data: Optional JSON-object structured detail sent alongside the message.
    """

    data: Mapping[str, Any] | None

    def __init__(
        self,
        message: str,
        *,
        data: Mapping[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.data = data


def _text_of(result: types.CallToolResult) -> str | None:
    text = "\n".join(
        part.text for part in result.content if isinstance(part, types.TextContent)
    )
    return text if text.strip() else None


def tool_error(
    text: str, *, data: dict[str, Any] | None = None
) -> types.CallToolResult:
    """The result of a tool that failed, and says ``text`` of it."""
    return types.CallToolResult(
        content=[types.TextContent(type="text", text=text)],
        structured_content=data,
        is_error=True,
    )


def fn_error_problem(data: dict[str, Any] | None = None) -> dict[str, Any]:
    """Encode an RFC 9457 ``fn-error`` problem object for task RPC errors."""
    problem: dict[str, Any] = {"type": FN_ERROR_PROBLEM_TYPE}
    if data is not None:
        problem["structuredContent"] = data
    return problem


def holon_problem(error: MCPError) -> tuple[str, dict[str, Any] | None] | None:
    """Decode a Holon RFC 9457 problem ``MCPError`` into ``(problem_type, data)``, or ``None``."""
    if (
        isinstance(problem := error.error.data, dict)
        and isinstance(kind := problem.get("type"), str)
        and kind.startswith(HOLON_PROBLEM_PREFIX)
    ):
        raw = (
            problem.get("structuredContent")
            if kind == FN_ERROR_PROBLEM_TYPE
            else problem
        )
        return kind, raw if isinstance(raw, dict) else None
    return None


class CallError(RuntimeError):
    """What a call to another app raises when the function refused it, with the function's own message.

    A call that asked something which nobody answered raises it too, and so does the ``result()`` of a
    task that refused or was cancelled. A function that does not catch it relays the refusal message
    and any JSON-object ``data`` to its own caller.

    Attributes:
        app: The name of the called app.
        tool: The name of the called tool.
        result: The whole MCP result that said so.
        text: The text content of a ``CallToolResult`` refusal, or ``None``.
        data: The structured content of a ``CallToolResult``, or ``None``.
        cancelled: Whether the call failed because its task was cancelled.
    """

    app: str
    tool: str
    result: types.CallToolResult | types.InputRequiredResult
    text: str | None
    data: Any
    cancelled: bool

    def __init__(
        self,
        app: str,
        tool: str,
        result: types.CallToolResult | types.InputRequiredResult,
        *,
        cancelled: bool = False,
    ) -> None:
        self.app = app
        self.tool = tool
        self.result = result
        self.cancelled = cancelled
        if isinstance(result, types.CallToolResult):
            self.text = _text_of(result)
            self.data = result.structured_content
            message = self.text or f"{app}.{tool}: tool failed"
        else:
            self.text = None
            self.data = None
            prompts = " ".join(
                f"{asked.params.message} {getattr(asked.params, 'url', '')}".strip()
                for asked in (result.input_requests or {}).values()
                if isinstance(asked, types.ElicitRequest)
            )
            message = f"{app}.{tool}: additional input required" + (
                f": {prompts}" if prompts else ""
            )
        super().__init__(message)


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
