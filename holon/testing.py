"""Test a Holon app over the same ASGI and streamable HTTP MCP path Holon serves.

Connect as someone, and call the app's functions with their own types::

    async with connect(app, principal={"subject": "ada"}) as ada:
        assert await ada.call(price_of, item="tea") == {"cents": 450}
        await ada.confirm("Stop selling tea?", typed="tea").call(remove, item="tea")
        refused = await ada.as_(None).tools.call("price_of", {"item": 1})

``start``, ``watch`` and ``subscribe`` do what those of :mod:`holon.client` do::

        run = await ada.start(export_orders, store="sf")
        assert await run.result() == {"url": "/sf.csv"}

An app that the tested one calls is served at a ``url``::

    async with connect(reports) as served, connect(shop) as client:
        monkeypatch.setenv("REPORTS_MCP_URL", served.url)
"""

from __future__ import annotations

import asyncio
import builtins
import dataclasses
import inspect
import json
import socket
from collections.abc import (
    AsyncGenerator,
    AsyncIterator,
    Awaitable,
    Callable,
    Iterator,
    Mapping,
)
from contextlib import asynccontextmanager, contextmanager, suppress
from functools import cached_property, partial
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
import uvicorn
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

import holon.context as _holon_context
from holon._events import Subscription
from holon._standin import StandIn, context_of
from holon._started import Task
from holon.app import App
from holon.client import App as Peer
from holon.client import Binding, Link, ToolCallError, _Options, _Remote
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
        headers["x-holon-context"] = context_of(admitted)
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


class _Server(uvicorn.Server):
    @contextmanager
    def capture_signals(self) -> Iterator[None]:
        yield  # Ctrl-C is for the test, and not for the app in it.


class _Served:
    """The app of a test as Holon serves it, and also at a port of its own once something asks for its ``url``."""

    def __init__(self, stand_in: StandIn) -> None:
        self.stand_in = stand_in
        self._listening: tuple[_Server, asyncio.Task[None]] | None = None

    @cached_property
    def url(self) -> str:
        listener = socket.create_server(("127.0.0.1", 0))
        config = uvicorn.Config(
            self.stand_in, lifespan="off", log_config=None, timeout_graceful_shutdown=0
        )
        server = _Server(config)
        serving = asyncio.create_task(server.serve(sockets=[listener]))
        self._listening = server, serving
        return f"http://127.0.0.1:{listener.getsockname()[1]}/mcp"

    async def close(self) -> None:
        self.stand_in.close()
        if self._listening:
            server, serving = self._listening
            server.should_exit = True
            await serving


@dataclasses.dataclass(frozen=True)
class _Tools:
    _connected: Connected

    def _answering(self) -> tuple[Elicit | None, Callable[[str], None]]:
        """What answers the questions of a call, and a check that it asked the one that was expected."""
        expected, asked = self._connected._expected_confirm, list[str]()
        typed = self._connected._typed
        if expected is None:
            return self._connected._elicit, lambda name: None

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

        def check(name: str) -> None:
            if not asked:
                raise AssertionError(
                    f"Expected confirmation prompt {expected!r}, "
                    f"but {name} completed without asking."
                )

        return answer, check

    async def call(
        self,
        name: str,
        arguments: Mapping[str, object] | None = None,
        *,
        input_responses: InputResponses | None = None,
        request_state: str | None = None,
    ) -> CallToolResult | InputRequiredResult:
        """Call a tool by its name and return the whole result."""
        elicit, check = self._answering()
        result = await self._connected._peer(elicit).tools.call(
            name,
            arguments,
            input_responses=input_responses,
            request_state=request_state,
        )
        if isinstance(result, CallToolResult) and not result.is_error:
            check(name)
        return result

    async def list(self) -> builtins.list[ListedTool]:
        """Return every tool the app lists."""
        return await self._connected._peer().tools.list()


@dataclasses.dataclass(frozen=True)
class Connected:
    """A test client connected to a Holon app as one identity."""

    _served: _Served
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
        tool, arguments = self._sending(fn, *args, **kwargs)
        result = await self.tools.call(tool.name, arguments)
        if isinstance(result, InputRequiredResult) or result.is_error:
            raise ToolCallError("app", tool.name, result)
        return _returned(tool, result)

    @overload
    async def start(
        self,
        fn: Callable[Concatenate[_Ctx, P], Awaitable[R]],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> Task[R]: ...
    @overload
    async def start(
        self,
        fn: Callable[P, Awaitable[R]],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> Task[R]: ...
    async def start(self, fn: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
        """Start a function declared with ``task=True``, as :func:`holon.client.start` does."""
        elicit, check = self.tools._answering()
        remote = self._remote(self._peer(elicit), fn, *args, **kwargs)
        started = await remote.start()
        check(remote.name)
        return started

    @overload
    def watch(
        self,
        fn: Callable[Concatenate[_Ctx, P], Awaitable[R]],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> AsyncGenerator[R, None]: ...
    @overload
    def watch(
        self,
        fn: Callable[Concatenate[_Ctx, P], R],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> AsyncGenerator[R, None]: ...
    @overload
    def watch(
        self,
        fn: Callable[P, Awaitable[R]],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> AsyncGenerator[R, None]: ...
    @overload
    def watch(
        self,
        fn: Callable[P, R],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> AsyncGenerator[R, None]: ...
    def watch(self, fn: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
        """Watch a function declared with ``app.fn.read``, as :func:`holon.client.watch` does."""
        return self._remote(self._peer(stream=True), fn, *args, **kwargs).watch()

    @overload
    async def subscribe(
        self,
        fn: Callable[Concatenate[_Ctx, P], object],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> Subscription[Any]: ...
    @overload
    async def subscribe(
        self, fn: Callable[P, object], /, *args: P.args, **kwargs: P.kwargs
    ) -> Subscription[Any]: ...
    async def subscribe(
        self, fn: Callable[..., Any], /, *args: Any, **kwargs: Any
    ) -> Subscription[Any]:
        """Subscribe to the rows of a function that has ``now``, as :func:`holon.client.subscribe` does."""
        peer = self._peer(stream=True)
        return await self._remote(peer, fn, *args, **kwargs).subscribe()

    def _peer(self, elicit: Elicit | None = None, *, stream: bool = False) -> Peer:
        identity = {"name": "holon-testing", "version": "0"}
        binding = self.binding
        if stream:  # httpx2's own transport to an ASGI app holds an answer back until it is whole.
            headers = _headers(self._principal, self._caller)
            http = partial(httpx2.AsyncClient, headers=headers, trust_env=False)
            binding = {"endpoint": self.url, "http_client": http}
        link = Link(identity, {"app": binding}, _options=_Options(elicit=elicit))
        return Peer(link, "app")

    def _remote(
        self, peer: Peer, fn: Callable[..., Any], /, *args: Any, **kwargs: Any
    ) -> _Remote[Any]:
        tool, arguments = self._sending(fn, *args, **kwargs)

        async def decode(result: CallToolResult) -> Any:
            return _returned(tool, result)

        return _Remote(peer._peer, tool.name, arguments, decode)

    def _sending(
        self, fn: Callable[..., Any], /, *args: Any, **kwargs: Any
    ) -> tuple[Tool, dict[str, Any]]:
        """The tool of a declared function, and the arguments that a call of it sends."""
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
        arguments: dict[str, Any] = _holding(files, send())
        with suppress(Exception):
            explicit = _holding(files, send(exclude_unset=True))
            model.model_validate(explicit)
            arguments = explicit
        return tool, arguments

    def _http(self) -> httpx2.AsyncClient:
        return httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=self._served.stand_in),
            headers=_headers(self._principal, self._caller),
        )

    @property
    def url(self) -> str:
        """The app's MCP endpoint, to put in the variable that names it for an app that calls this one, such as ``REPORTS_MCP_URL``."""
        return self._served.url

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


def _returned(tool: Tool, result: CallToolResult) -> Any:
    """The typed value of a function that sent ``result``."""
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


@asynccontextmanager
async def connect(
    app: App | MCPServer[Any],
    *,
    principal: Who | None = None,
    caller: Caller | None = None,
) -> AsyncIterator[Connected]:
    """Serve ``app`` as Holon does and yield a connected test client."""
    server, offered = (app.server, app._tools) if isinstance(app, App) else (app, {})
    served = _Served(StandIn(_asgi(ServeApp(server), platform=True)))
    failure: BaseException | None = None
    _holon_context._serving_on_platform += 1
    try:
        async with server.session_manager.run():
            try:
                yield Connected(served, offered, principal, caller)
            except BaseException as error:  # noqa: BLE001
                failure = error
            await served.close()
    finally:
        _holon_context._serving_on_platform -= 1
        if failure is not None:
            raise failure
