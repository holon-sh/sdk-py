"""Tools that say what they do, on any ``MCPServer``."""

from __future__ import annotations

import inspect
from collections.abc import Callable
from pathlib import Path
from typing import Annotated, Any, TypedDict, TypeVar, Unpack

from mcp.server import MCPServer
from mcp.server.apps import APP_MIME_TYPE
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.mcpserver.resolve import Resolve
from mcp.types import Icon, ToolAnnotations

from holon.context import Principal, get_context

__all__ = ["SignedIn", "ToolOptions", "Tools"]

_PAGE = "ui://page"
_Tool = TypeVar("_Tool", bound=Callable[..., Any])


def _principal() -> Principal:
    principal = get_context().principal
    # A principal names who it is; one that does not is nobody.
    if principal is None or not principal.issuer or not principal.subject:
        raise ToolError("Sign in to use this tool.")
    return principal


SignedIn = Annotated[Principal, Resolve(_principal)]
"""Who a tool acts for, a person or a service. A tool that takes one refuses callers who are not signed in.

    @tools.read()
    def whoami(principal: SignedIn) -> str:
        \"\"\"Name the caller.\"\"\"
        return principal.subject
"""


class ToolOptions(TypedDict, total=False):
    """What ``MCPServer.add_tool`` takes besides the tool's annotations."""

    name: str
    title: str
    description: str
    icons: list[Icon]
    meta: dict[str, Any]
    structured_output: bool


class Tools:
    """Registers a server's tools by what they do to the world outside their result.

    ``read`` changes nothing, ``write`` adds or updates, and ``destructive`` may remove or overwrite. Each is
    ``server.add_tool`` with the tool's MCP annotations filled in, so ``@server.tool()`` works beside them.

    ``page`` is the directory ``holon-ui/vite`` builds the app's page into. The module names its files for
    ``holon.serve`` with ``frontend = tools.frontend``.

        server = MCPServer("com.example/orders", version="0.1.0", description="The orders app")
        tools = Tools(server, page=Path(__file__).parent / "dist")
        frontend = tools.frontend

        @tools.read(page=True)
        def greet(name: Annotated[str, Field(description="Who to greet.")]) -> str:
            \"\"\"Greet someone by name.\"\"\"
            return f"Hello, {name}!"
    """

    frontend: Path | None = None

    def __init__(self, server: MCPServer[Any], *, page: Path | None = None) -> None:
        self._server = server
        self._names: set[str] = set()
        if page is not None:
            self.frontend = page / "web"
            view = page / "mcp" / "index.html"
            server.resource(_PAGE, name="Page", mime_type=APP_MIME_TYPE)(
                lambda: view.read_text()
            )

    def read(
        self,
        *,
        open_world: bool | None = None,
        page: bool = False,
        **options: Unpack[ToolOptions],
    ) -> Callable[[_Tool], _Tool]:
        """A tool that changes nothing."""
        return self._add(
            ToolAnnotations(read_only_hint=True, open_world_hint=open_world),
            page,
            options,
        )

    def write(
        self,
        *,
        idempotent: bool | None = None,
        open_world: bool | None = None,
        page: bool = False,
        **options: Unpack[ToolOptions],
    ) -> Callable[[_Tool], _Tool]:
        """A tool that adds or updates. ``idempotent``: calling it again with the same input changes nothing more."""
        hints = ToolAnnotations(
            read_only_hint=False,
            destructive_hint=False,
            idempotent_hint=idempotent,
            open_world_hint=open_world,
        )
        return self._add(hints, page, options)

    def destructive(
        self,
        *,
        idempotent: bool | None = None,
        open_world: bool | None = None,
        page: bool = False,
        **options: Unpack[ToolOptions],
    ) -> Callable[[_Tool], _Tool]:
        """A tool that may remove or overwrite."""
        hints = ToolAnnotations(
            read_only_hint=False,
            destructive_hint=True,
            idempotent_hint=idempotent,
            open_world_hint=open_world,
        )
        return self._add(hints, page, options)

    def _add(
        self, hints: ToolAnnotations, page: bool, options: ToolOptions
    ) -> Callable[[_Tool], _Tool]:
        meta = dict(options.get("meta") or {})
        if "ui" in meta:
            raise TypeError("page names a tool's view: leave ui out of meta")
        if page and self.frontend is None:
            raise TypeError(
                "A tool shows the app's page, but the app defines none: give Tools its page"
            )
        if page:
            meta["ui"] = {"resourceUri": _PAGE}

        def decorator(fn: _Tool) -> _Tool:
            name = options.get("name") or fn.__name__
            if not (options.get("description") or inspect.getdoc(fn) or "").strip():
                raise TypeError(
                    f"{name} needs a docstring: it is what a model reads to choose the tool"
                )
            if name in self._names:
                raise TypeError(f"Tool {name} is defined twice")
            self._names.add(name)
            self._server.add_tool(
                fn,
                name=options.get("name"),
                title=options.get("title"),
                description=options.get("description"),
                annotations=hints,
                icons=options.get("icons"),
                meta=meta or None,
                structured_output=options.get("structured_output"),
            )
            return fn

        return decorator
