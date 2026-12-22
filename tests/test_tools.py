import asyncio
from pathlib import Path
from typing import Annotated, Any

import pytest
from mcp.client import Client
from mcp.server import MCPServer
from mcp.server.apps import APP_MIME_TYPE
from mcp.types import ToolAnnotations
from pydantic import Field

from holon.tools import SignedIn, Tools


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
    tools.destructive(idempotent=True, open_world=False)(remove)

    raw = MCPServer("com.example/orders", version="0.1.0")
    raw.tool(
        annotations=ToolAnnotations(read_only_hint=True),
        meta={"ui": {"resourceUri": "ui://page"}},
    )(greet)
    hints = ToolAnnotations(
        read_only_hint=False,
        destructive_hint=True,
        idempotent_hint=True,
        open_world_hint=False,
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


def test_a_signed_in_tool_refuses_everyone_else_and_keeps_the_principal_out_of_its_input() -> (
    None
):
    server = MCPServer("com.example/orders", version="0.1.0")

    @Tools(server).read()
    def whoami(principal: SignedIn) -> str:
        """Name the caller."""
        return principal.subject

    async def call() -> tuple[bool, str, list[str]]:
        async with Client(server) as client:
            result = await client.call_tool("whoami", {})
            tool = (await client.list_tools()).tools[0]
            return (
                result.is_error,
                result.content[0].text,
                list(tool.input_schema.get("properties", {})),
            )  # type: ignore[union-attr]

    assert asyncio.run(call()) == (
        True,
        "Error executing tool whoami: Sign in to use this tool.",
        [],
    )
