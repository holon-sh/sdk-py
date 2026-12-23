"""Test a Holon app over the same ASGI and streamable HTTP MCP path Holon serves.

Connect as someone, and call the app's functions with their own types::

    async with connect(app, principal={"subject": "ada"}) as ada:
        assert await ada.call(price_of, item="tea") == {"cents": 450}
        await ada.confirm("Stop selling tea?").call(remove, item="tea")
        refused = await ada.as_(None).call_tool("price_of", {"item": 1})
"""

from __future__ import annotations

import base64
import dataclasses
import inspect
import json
import typing
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from functools import partial
from types import EllipsisType
from typing import (
    Any,
    Concatenate,
    NotRequired,
    ParamSpec,
    TypedDict,
    TypeVar,
    overload,
)

import httpx2
from mcp.server import MCPServer
from mcp.server.mcpserver import Context as McpContext
from mcp.types import (
    CallToolResult,
    ElicitRequestParams,
    ElicitResult,
    InputRequiredResult,
    InputResponses,
    TextContent,
)
from pydantic import TypeAdapter
from starlette.types import ASGIApp

import holon.context as _holon_context
from holon.app import Confirmed, _declared, _tool
from holon.client import App as Peer
from holon.client import Binding, CallOptions, ToolCallError
from holon.context import Caller, RequestContext
from holon.serve import _CALLER, _asgi
from holon.serve import App as ServeApp

__all__ = ["Connected", "ToolCallError", "Who", "accept", "connect", "decline"]

Elicit = Callable[[ElicitRequestParams], Awaitable[ElicitResult]]

P = ParamSpec("P")
R = TypeVar("R")
_Ctx = TypeVar("_Ctx", Confirmed[Any], RequestContext, McpContext[Any, Any])


class Who(TypedDict):
    """Caller identity for a test request, matching what Holon admits."""

    subject: str
    issuer: NotRequired[str]
    client_id: NotRequired[str]
    scopes: NotRequired[list[str]]
    claims: NotRequired[dict[str, Any]]
    actor: NotRequired[dict[str, Any]]


async def accept(asked: ElicitRequestParams) -> ElicitResult:
    """Answer accept to any elicitation prompt."""
    return ElicitResult(action="accept", content={})


async def decline(asked: ElicitRequestParams) -> ElicitResult:
    """Answer decline to any elicitation prompt."""
    return ElicitResult(action="decline")


def _headers(principal: Who | None, caller: Caller | None) -> dict[str, str]:
    headers: dict[str, str] = {}
    if principal is not None:
        admitted = {
            "iss": principal.get("issuer", "https://issuer.test"),
            "sub": principal["subject"],
            "client_id": principal.get("client_id", "holon-testing"),
            "scope": " ".join(principal.get("scopes", [])),
            "claims": principal.get("claims"),
            "act": principal.get("actor"),
        }
        encoded = base64.urlsafe_b64encode(
            json.dumps({"principal": admitted}).encode()
        ).rstrip(b"=")
        headers["x-holon-context"] = f"e30.{encoded.decode()}.test"
    if caller is not None:
        named = f"{caller.session}/{caller.app}"
        if _CALLER.fullmatch(named) is None:
            raise ValueError(
                f"{caller}: Holon names an app and a session in lowercase letters, "
                "digits and hyphens, like 'mail' and 'session-1'."
            )
        headers["x-holon-caller"] = named
    return headers


@dataclasses.dataclass(frozen=True)
class Connected:
    """A test client connected to a Holon app as one identity."""

    _app: ASGIApp
    _principal: Who | None = None
    _caller: Caller | None = None
    _elicit: Elicit | None = None
    _expected_confirm: str | None = None

    def as_(
        self, principal: Who | None, *, caller: Caller | None | EllipsisType = ...
    ) -> Connected:
        """Return a client view calling as ``principal``, preserving ``caller`` unless overridden."""
        next_caller = self._caller if caller is ... else caller
        return dataclasses.replace(self, _principal=principal, _caller=next_caller)

    def confirm(self, expected_question: str) -> Connected:
        """Return a client view asserting that the next call asks ``expected_question`` and accepting it."""
        return dataclasses.replace(self, _expected_confirm=expected_question)

    def using(self, *, elicit: Elicit) -> Connected:
        """Return a client view answering elicitations with ``elicit``."""
        return dataclasses.replace(self, _elicit=elicit, _expected_confirm=None)

    @overload
    async def call(
        self,
        fn: Callable[Concatenate[_Ctx, P], Awaitable[R]],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> R: ...
    @overload
    async def call(
        self,
        fn: Callable[Concatenate[_Ctx, P], R],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> R: ...
    @overload
    async def call(
        self,
        fn: Callable[P, Awaitable[R]],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> R: ...
    @overload
    async def call(
        self,
        fn: Callable[P, R],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> R: ...
    async def call(
        self,
        fn: Callable[..., Any],
        /,
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        """Call a declared function over MCP HTTP and hydrate its typed return value."""
        declared = _declared(fn)
        tool = _tool(declared)
        sent = [
            param
            for param in inspect.signature(declared.function).parameters.values()
            if param.name not in (*tool.resolved_params, tool.context_kwarg)
        ]
        bound = inspect.Signature(sent).bind(*args, **kwargs).arguments
        arguments = tool.fn_metadata.arg_model.model_construct(**bound).model_dump(
            mode="json", by_alias=True, exclude_unset=True, warnings=False
        )
        expected, asked = self._expected_confirm, list[str]()

        async def answer(request: ElicitRequestParams) -> ElicitResult:
            if request.message != expected:
                raise AssertionError(
                    f"Expected confirmation prompt {expected!r}, got {request.message!r}."
                )
            asked.append(request.message)
            return ElicitResult(action="accept", content={})

        client = self if expected is None else dataclasses.replace(self, _elicit=answer)
        result = await client.call_tool(tool.name, arguments)
        if isinstance(result, InputRequiredResult) or result.is_error:
            raise ToolCallError("app", tool.name, result)
        if expected is not None and not asked:
            raise AssertionError(
                f"Expected confirmation prompt {expected!r}, "
                f"but {tool.name} completed without asking."
            )
        text = next(
            (part.text for part in result.content if isinstance(part, TextContent)),
            None,
        )
        received = result.structured_content if tool.output_schema else text
        returns: TypeAdapter[Any] = TypeAdapter(
            typing.get_type_hints(declared.function, include_extras=True)["return"]
        )
        return returns.validate_json(json.dumps(received))

    async def call_tool(
        self,
        name: str,
        arguments: dict[str, Any] | None = None,
        *,
        input_responses: InputResponses | None = None,
        request_state: str | None = None,
    ) -> CallToolResult | InputRequiredResult:
        """Send a raw ``tools/call`` request and return the full MCP result."""
        options: CallOptions = {
            "input_responses": input_responses,
            "request_state": request_state,
        }
        if self._elicit is not None:
            options["elicit"] = self._elicit
        http = partial(
            httpx2.AsyncClient,
            transport=httpx2.ASGITransport(app=self._app),
            headers=_headers(self._principal, self._caller),
        )
        binding: Binding = {"endpoint": "http://app.test/mcp", "http_client": http}
        peer = Peer(
            {"name": "holon-testing", "version": "0"}, "app", None, {"app": binding}
        )
        return await peer._complete(name, options, arguments or {})


@asynccontextmanager
async def connect(
    server: MCPServer[Any],
    *,
    principal: Who | None = None,
    caller: Caller | None = None,
) -> AsyncIterator[Connected]:
    """Serve ``server`` over Holon's ASGI stack and yield a connected test client."""
    asgi = _asgi(ServeApp(server), platform=True)
    failure: BaseException | None = None
    _holon_context._serving_on_platform += 1
    try:
        async with server.session_manager.run():
            try:
                yield Connected(asgi, principal, caller)
            except BaseException as error:  # noqa: BLE001
                failure = error
    finally:
        _holon_context._serving_on_platform -= 1
    if failure is not None:
        raise failure
