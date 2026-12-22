import asyncio
from pathlib import Path
from typing import Annotated, Any

import pytest
from mcp.client import Client
from mcp.server import MCPServer
from mcp.server.apps import APP_MIME_TYPE
from mcp.types import ToolAnnotations
from pydantic import Field

from holon.tools import Tools


def greet(name: Annotated[str, Field(description="Who to greet.")]) -> str:
    """Greet someone by name."""
    return f"Hello, {name}!"


def remove(id: Annotated[str, Field(description="The order's id.")]) -> str:
    """Remove an order."""
    return id


def listed(server: MCPServer[Any]) -> list[dict[str, Any]]:
    async def lists() -> list[dict[str, Any]]:
        async with Client(server) as client:
            tools, resources = await client.list_tools(), await client.list_resources()
            return [item.model_dump() for item in [*tools.tools, *resources.resources]]

    return asyncio.run(lists())


def test_tools_are_the_server_their_definitions_spell_out(tmp_path: Path) -> None:
    sugar = MCPServer("com.example/orders", version="0.1.0")
    tools = Tools(sugar, page=tmp_path)
    tools.read(page=True)(greet)
    tools.destructive(idempotent=True)(remove)

    raw = MCPServer("com.example/orders", version="0.1.0")
    raw.tool(
        annotations=ToolAnnotations(read_only_hint=True),
        meta={"ui": {"resourceUri": "ui://page"}},
    )(greet)
    hints = ToolAnnotations(
        read_only_hint=False, destructive_hint=True, idempotent_hint=True
    )
    raw.tool(annotations=hints)(remove)
    raw.resource("ui://page", name="Page", mime_type=APP_MIME_TYPE)(lambda: "")

    assert listed(sugar) == listed(raw)
    assert tools.frontend == tmp_path / "web"


def test_a_definition_that_cannot_work_fails_where_it_is_defined() -> None:
    tools = Tools(MCPServer("com.example/orders", version="0.1.0"))

    def undescribed(x: str) -> str:
        return x

    with pytest.raises(TypeError, match="undescribed needs a docstring"):
        tools.read()(undescribed)
    tools.read()(greet)
    with pytest.raises(TypeError, match="Tool greet is defined twice"):
        tools.write()(greet)
    with pytest.raises(TypeError, match="give Tools its page"):
        tools.read(page=True, name="other")(greet)
    with pytest.raises(TypeError, match="leave ui out of meta"):
        tools.read(meta={"ui": {}}, name="other")(greet)


def test_who_may_call_and_what_a_tool_may_reach_are_not_said_in_code() -> None:
    tools = Tools(MCPServer("com.example/orders", version="0.1.0"))
    with pytest.raises(TypeError, match="signed_in"):
        tools.read(signed_in=True)  # type: ignore[call-arg]
    with pytest.raises(TypeError, match="open_world"):
        tools.read(open_world=False)  # type: ignore[call-arg]
