"""Test a Holon app over the same ASGI and streamable HTTP MCP path Holon serves.

Connect as someone, and call the app's functions with their own types::

    async with connect(app, principal={"subject": "ada"}) as ada:
        assert await ada.call(price_of, item="tea") == {"cents": 450}
        await ada.confirm("Stop selling tea?", typed="tea").call(remove, item="tea")
        refused = await ada.as_(None).tools.call("price_of", {"item": 1})
"""

from __future__ import annotations

import base64
import builtins
import dataclasses
import inspect
import json
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import asynccontextmanager, suppress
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
from mcp.client import Client
from mcp.client.streamable_http import streamable_http_client
from mcp.server import MCPServer
from mcp.server.mcpserver import Context as McpContext
from mcp.server.mcpserver.tools import Tool
from mcp.types import (
    CallToolResult,
    ElicitRequestParams,
    ElicitResult,
    InputRequiredResult,
    InputResponses,
)
from mcp.types import Tool as ListedTool
from pydantic import TypeAdapter
from starlette.types import ASGIApp

import holon.context as _holon_context
from holon.app import App
from holon.client import App as Peer
from holon.client import Apps, Binding, Link, ToolCallError
from holon.context import (
    Caller,
    RequestContext,
    _valid_app_name,
    _valid_session_name,
)
from holon.ext.files import File, downloads
from holon.serve import App as ServeApp
from holon.serve import _asgi

__all__ = ["Connected", "ToolCallError", "Who", "accept", "connect", "decline"]

Elicit = Callable[[ElicitRequestParams], Awaitable[ElicitResult]]

P = ParamSpec("P")
R = TypeVar("R")
_Ctx = TypeVar("_Ctx", RequestContext, McpContext[Any, Any])


_ENDPOINT = "http://app.test/mcp"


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
        if not _valid_app_name(caller.app) or not _valid_session_name(caller.session):
            raise ValueError(
                f"{caller}: Holon names an app and a session in lowercase letters, digits "
                "and hyphens, like 'mail' and 'session-1', and reserves a few names."
            )
        headers["x-holon-caller"] = f"{caller.session}/{caller.app}"
    return headers


def _holding(files: Mapping[str, File], value: Any) -> Any:
    if isinstance(value, dict):
        file = files.get(str(value.get("id")))
        return file or {key: _holding(files, item) for key, item in value.items()}
    return (
        [_holding(files, item) for item in value] if isinstance(value, list) else value
    )


class _Reached(Apps):
    def __init__(self, link: Link) -> None:
        super().__init__(link)
        self.app = Peer(link, "app")


@dataclasses.dataclass(frozen=True)
class _Tools:
    _connected: Connected

    def _apps(self) -> _Reached:
        identity = {"name": "holon-testing", "version": "0"}
        return _Reached(Link(identity, {"app": self._connected.binding}))

    async def call(
        self,
        name: str,
        arguments: Mapping[str, object] | None = None,
        *,
        input_responses: InputResponses | None = None,
        request_state: str | None = None,
    ) -> CallToolResult | InputRequiredResult:
        """Call a tool by its name and return the whole result."""
        expected, asked = self._connected._expected_confirm, list[str]()
        typed = self._connected._typed

        async def answer(request: ElicitRequestParams) -> ElicitResult:
            if request.message != expected:
                raise AssertionError(
                    f"Expected confirmation prompt {expected!r}, got {request.message!r}."
                )
            asked.append(request.message)
            return ElicitResult(
                action="accept",
                content={} if typed is None else {"confirmation": typed},
            )

        elicit = self._connected._elicit if expected is None else answer
        result = await (
            self._apps()
            .using(elicit=elicit)
            .app.tools.call(
                name,
                arguments,
                input_responses=input_responses,
                request_state=request_state,
            )
        )
        ran = isinstance(result, CallToolResult) and not result.is_error
        if ran and expected is not None and not asked:
            raise AssertionError(
                f"Expected confirmation prompt {expected!r}, "
                f"but {name} completed without asking."
            )
        return result

    async def list(self) -> builtins.list[ListedTool]:
        """Return every tool the app lists."""
        return await self._apps().app.tools.list()


@dataclasses.dataclass(frozen=True)
class Connected:
    """A test client connected to a Holon app as one identity."""

    _app: ASGIApp
    _offered: Mapping[str, Tool]
    _principal: Who | None = None
    _caller: Caller | None = None
    _elicit: Elicit | None = None
    _expected_confirm: str | None = None
    _typed: str | None = None

    def as_(
        self, principal: Who | None, *, caller: Caller | None | EllipsisType = ...
    ) -> Connected:
        """Return a client view calling as ``principal``, preserving ``caller`` unless overridden."""
        next_caller = self._caller if caller is ... else caller
        return dataclasses.replace(self, _principal=principal, _caller=next_caller)

    def confirm(self, expected_question: str, *, typed: str | None = None) -> Connected:
        """Return a client view asserting that the next call asks ``expected_question`` and accepting it, by typing ``typed`` if given."""
        return dataclasses.replace(
            self, _elicit=None, _expected_confirm=expected_question, _typed=typed
        )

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
        tool: Tool | None = getattr(fn, "__holon__", None)
        if tool is None or self._offered.get(tool.name) is not tool:
            raise TypeError(f"{fn!r} is not a function that this app's fn returned.")
        sent = [
            param
            for param in inspect.signature(tool.fn).parameters.values()
            if param.name not in (*tool.resolved_params, tool.context_kwarg)
        ]
        bound = inspect.Signature(sent).bind(*args, **kwargs).arguments
        model = tool.fn_metadata.arg_model
        given = {
            field: bound[param.name]
            for param, field in zip(sent, model.model_fields, strict=True)
            if param.name in bound
        }
        files: dict[str, File] = {}
        send = partial(
            model.model_construct(**bound).model_copy(update=given).model_dump,
            context=files,
            mode="json",
            include=set(given),
            by_alias=True,
            round_trip=True,
            warnings=False,
        )
        arguments = _holding(files, send())
        with suppress(Exception):
            explicit = _holding(files, send(exclude_unset=True))
            model.model_validate(explicit)
            arguments = explicit
        result = await self.tools.call(tool.name, arguments)
        if isinstance(result, InputRequiredResult) or result.is_error:
            raise ToolCallError("app", tool.name, result)
        received = result.structured_content
        returns: TypeAdapter[Any] | None = tool.fn_metadata.returns  # type: ignore[attr-defined]
        if returns is None:
            [file] = downloads(result)
            return file
        dump = partial(returns.dump_json, by_alias=True, round_trip=True)
        try:
            value = returns.validate_json(json.dumps(received))
            if dump(value) != dump(value, exclude_unset=True):
                raise ValueError("A default stands in for something that was sent.")
            if returns.validate_json(dump(value)) != value:
                raise ValueError("What was sent is not all of what was returned.")
        except ValueError as error:
            raise TypeError(
                f"{tool.name} sent {received}, which does not read back as the type "
                "it returns. Check what it sent with tools.call()."
            ) from error
        return value.result if tool.fn_metadata.wrap_output else value

    def _http(self) -> httpx2.AsyncClient:
        return httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=self._app),
            headers=_headers(self._principal, self._caller),
        )

    @property
    def binding(self) -> Binding:
        """Connection settings that reach this app as this identity, for a client's ``bindings``."""
        return {"endpoint": _ENDPOINT, "http_client": self._http}

    @asynccontextmanager
    async def client(self) -> AsyncIterator[Client]:
        """Connect the MCP SDK's own client as this identity, to read resources and get prompts."""
        async with (
            self._http() as http,
            Client(streamable_http_client(_ENDPOINT, http_client=http)) as client,
        ):
            yield client

    @property
    def tools(self) -> _Tools:
        """The app's tools by name: ``tools.call`` returns the whole result, and ``tools.list`` every tool."""
        return _Tools(self)


@asynccontextmanager
async def connect(
    app: App | MCPServer[Any],
    *,
    principal: Who | None = None,
    caller: Caller | None = None,
) -> AsyncIterator[Connected]:
    """Serve ``app`` over Holon's ASGI stack and yield a connected test client."""
    server, offered = (app.server, app._tools) if isinstance(app, App) else (app, {})
    asgi = _asgi(ServeApp(server), platform=True)
    failure: BaseException | None = None
    _holon_context._serving_on_platform += 1
    try:
        async with server.session_manager.run():
            try:
                yield Connected(asgi, offered, principal, caller)
            except BaseException as error:  # noqa: BLE001
                failure = error
    finally:
        _holon_context._serving_on_platform -= 1
        if failure is not None:
            raise failure
