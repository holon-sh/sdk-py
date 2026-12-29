"""Typed Holon apps on top of the MCP SDK's ``MCPServer``.

Declare functions, tasks, and events on an ``App``, and test them with ``holon.testing``::

    import asyncio
    from typing import Annotated

    from pydantic import Field
    from typing_extensions import TypedDict

    from holon.app import App, Question, ToolError, ask, context
    from holon.testing import connect

    app = App("com.example/orders", version="0.1.0", description="Customer orders")

    PRICES = {"tea": 450}
    Item = Annotated[str, Field(description="An item on sale.")]

    class Price(TypedDict):
        cents: int

    @app.fn.read
    def price_of(item: Item) -> Price:
        \"\"\"Look up what an item costs.\"\"\"
        if item not in PRICES:
            raise ToolError(f"{item} is not on sale.")
        return {"cents": PRICES[item]}

    def confirm_remove(item: str) -> Question:
        if context().principal is None:
            raise ToolError("Sign in to change what is on sale.")
        return ask(f"Stop selling {item}?", typed=item)

    @app.fn.write(confirm=confirm_remove)
    def remove(item: Item) -> Price:
        \"\"\"Stop selling an item, and say what it cost.\"\"\"
        return {"cents": PRICES.pop(item)}

    async def sell_and_remove() -> None:
        async with connect(app, principal={"subject": "ada"}) as ada:
            assert await ada.call(price_of, item="tea") == {"cents": 450}
            sure = ada.confirm("Stop selling tea?", typed="tea")
            assert await sure.call(remove, item="tea") == {"cents": 450}

    def test_orders() -> None:
        asyncio.run(sell_and_remove())
"""

from typing import TYPE_CHECKING, Any

from mcp.server.mcpserver.exceptions import ToolError

from holon._app import App, Question, ask
from holon._context import (
    AddressClaims,
    Binding,
    Caller,
    EgressDestination,
    IdentityClaims,
    Principal,
    RequestContext,
    context,
    get_context,
)
from holon._errors import ToolCallError
from holon._events import Event, Subscription
from holon._files import Accept, File, MaxSize, downloads
from holon._tasks import (
    Cancelled,
    Completed,
    Failed,
    InputRequired,
    TaskCompleted,
    TaskId,
    TaskInputRequired,
    TaskProgress,
    TaskState,
    Working,
)
from holon._watch import WatchStream

__all__ = [
    "Accept",
    "AddressClaims",
    "App",
    "Binding",
    "Caller",
    "Cancelled",
    "Completed",
    "EgressDestination",
    "Event",
    "Failed",
    "File",
    "IdentityClaims",
    "InputRequired",
    "MaxSize",
    "Principal",
    "Question",
    "RequestContext",
    "Subscription",
    "Task",
    "TaskCompleted",
    "TaskId",
    "TaskInputRequired",
    "TaskProgress",
    "TaskState",
    "ToolCall",
    "ToolCallError",
    "ToolError",
    "WatchStream",
    "Working",
    "ask",
    "context",
    "downloads",
    "get_context",
]

if TYPE_CHECKING:
    from holon._client import Task, ToolCall
else:

    def __getattr__(name: str) -> Any:
        if name in ("Task", "ToolCall"):
            from holon import _client

            value = getattr(_client, name)
            globals()[name] = value
            return value
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")

    def __dir__() -> list[str]:
        return sorted({*globals(), *__all__})
