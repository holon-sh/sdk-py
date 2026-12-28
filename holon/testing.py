"""Call an app's functions in a test the way Holon does.

The calls go over MCP, with the types, checks, questions and errors that a caller meets, as whichever
person or app the test names::

    import asyncio

    import pytest

    from holon.testing import ToolCallError, connect
    from server import app, price_of, remove

    async def sell_and_remove() -> None:
        async with connect(app, principal={"subject": "ada"}) as ada:
            assert await ada.call(price_of, item="tea") == {"cents": 450}
            await ada.confirm("Stop selling tea?", typed="tea").call(remove, item="tea")
            with pytest.raises(ToolCallError, match="tea is not on sale"):
                await ada.call(price_of, item="tea")

    def test_shop() -> None:
        asyncio.run(sell_and_remove())
"""

from __future__ import annotations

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
from starlette.types import ASGIApp, Receive, Scope, Send

from holon import _context
from holon._app import App, TaskFn, _Function
from holon._client import App as Peer
from holon._client import Binding, Elicit, Link, _Tasks
from holon._context import Caller
from holon._errors import ToolCallError
from holon._files import File, b64url, downloads
from holon._tasks import CreateTaskResult, Started
from holon.serve import App as ServeApp
from holon.serve import _asgi

__all__ = [
    "Connected",
    "ToolCallError",
    "Who",
    "accept",
    "connect",
    "decline",
    "waypoint",
]

P = ParamSpec("P")
R = TypeVar("R")
_ENDPOINT = "http://app.test/mcp"
_IDENTITY = {"name": "holon-testing", "version": "0"}


class Who(TypedDict):
    """The person a test calls as: a ``subject``, and any other field of ``holon.app.Principal``."""

    subject: str
    issuer: NotRequired[str]
    client_id: NotRequired[str]
    scopes: NotRequired[list[str]]
    claims: NotRequired[dict[str, Any]]
    actor: NotRequired[dict[str, Any]]


async def accept(asked: ElicitRequestParams) -> ElicitResult:
    """Accept any question, for :meth:`Connected.using`."""
    return ElicitResult(action="accept", content={})


async def decline(asked: ElicitRequestParams) -> ElicitResult:
    """Decline any question, for :meth:`Connected.using`."""
    return ElicitResult(action="decline")


def _headers(principal: Who | None, caller: Caller | None) -> dict[str, str]:
    headers: dict[str, str] = {}
    if principal is not None:
        issuer = principal.get("issuer", "https://issuer.test")
        body = {
            "sub_id": {"format": "iss_sub", "iss": issuer, "sub": principal["subject"]},
            "client_id": principal.get("client_id", "holon-testing"),
            "scope": " ".join(principal.get("scopes", [])),
            "act": principal.get("actor"),
            "tctx": {"claims": principal.get("claims")},
        }
        headers["txn-token"] = f"e30.{b64url(json.dumps(body).encode())}.test"
    if caller is not None:
        if not _context._valid_caller(caller.app, caller.session):
            raise ValueError(
                f"{caller}: Holon names an app and a session in lowercase letters, digits "
                "and hyphens, like 'mail' and 'session-1', and reserves a few names."
            )
        headers["x-holon-caller"] = f"{caller.session}/{caller.app}"
    return headers


def _holding(files: Mapping[str, File], value: Any) -> Any:
    if isinstance(value, dict):
        return files.get(str(value.get("id"))) or {
            key: _holding(files, item) for key, item in value.items()
        }
    return (
        [_holding(files, item) for item in value] if isinstance(value, list) else value
    )


@dataclasses.dataclass(frozen=True)
class _Tools:
    _connected: Connected

    def _peer(self, elicit: Elicit | None = None) -> Peer:
        bindings = {"app": self._connected.binding}
        return Peer(Link(_IDENTITY, bindings, elicit=elicit), "app")

    async def call(
        self,
        name: str,
        arguments: Mapping[str, object] | None = None,
        *,
        input_responses: InputResponses | None = None,
        request_state: str | None = None,
    ) -> CallToolResult | InputRequiredResult:
        """Call a tool by its name and return the whole result."""
        return await self._answering(
            name,
            lambda app: app.tools.call(
                name,
                arguments,
                input_responses=input_responses,
                request_state=request_state,
            ),
        )

    async def _answering(self, name: str, call: Callable[[Peer], Awaitable[R]]) -> R:
        elicit, asked = self._connected._elicit, False
        if (confirm := self._connected._confirm) is not None:
            expected, typed = confirm

            async def elicit(request: ElicitRequestParams) -> ElicitResult:
                nonlocal asked
                if request.message != expected:
                    raise AssertionError(
                        f"Expected confirmation prompt {expected!r}, got {request.message!r}."
                    )
                asked = True
                return ElicitResult(
                    action="accept",
                    content={} if typed is None else {"confirmation": typed},
                )

        result = await call(self._peer(elicit))
        refused = getattr(result, "is_error", isinstance(result, InputRequiredResult))
        if not refused and confirm is not None and not asked:
            raise AssertionError(
                f"Expected confirmation prompt {confirm[0]!r}, "
                f"but {name} completed without asking."
            )
        return result

    async def list(self) -> builtins.list[ListedTool]:
        """Return every tool the app lists."""
        return await self._peer().tools.list()


@dataclasses.dataclass(frozen=True)
class Connected:
    """An app under test, called as one person and one app. Get one from :func:`connect`."""

    _app: ASGIApp
    _offered: Mapping[str, Tool]
    _principal: Who | None = None
    _caller: Caller | None = None
    _elicit: Elicit | None = None
    _confirm: tuple[str, str | None] | None = None

    def as_(
        self, principal: Who | None, *, caller: Caller | None | EllipsisType = ...
    ) -> Connected:
        """Return the same app called as someone else, or as nobody with ``None``. ``caller`` stays unless given."""
        next_caller = self._caller if caller is ... else caller
        return dataclasses.replace(self, _principal=principal, _caller=next_caller)

    def confirm(self, expected_question: str, *, typed: str | None = None) -> Connected:
        """Return the same app, with ``expected_question`` accepted by typing ``typed`` if given.

        A call then fails if it asks another question, or none.
        """
        return dataclasses.replace(
            self, _elicit=None, _confirm=(expected_question, typed)
        )

    def using(self, *, elicit: Elicit) -> Connected:
        """Return the same app, with ``elicit`` answering what its functions ask."""
        return dataclasses.replace(self, _elicit=elicit, _confirm=None)

    async def _begin(
        self, fn: Callable[..., Any], args: tuple[Any, ...], kwargs: dict[str, Any]
    ) -> tuple[Tool, _Function, Started]:
        """Call ``fn`` over MCP HTTP, as a task if it is one, and return what it answers at once."""
        tool: Tool | None = getattr(fn, "__holon__", None)
        if not isinstance(tool, Tool) or self._offered.get(tool.name) is not tool:
            raise TypeError(f"{fn!r} is not a function that this app declared.")
        declared: _Function = tool.fn_metadata  # type: ignore[assignment]
        names, model = declared.names, declared.arg_model
        params = inspect.signature(tool.fn).parameters
        sig = inspect.Signature([params[name] for name in names])
        bound = sig.bind(*args, **kwargs).arguments
        given = {
            field: bound[name]
            for name, field in zip(names, model.model_fields, strict=True)
            if name in bound
        }
        files: dict[str, File] = {}
        send = partial(
            model.model_construct().model_copy(update=given).model_dump,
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
        started = await self.tools._answering(
            tool.name, lambda app: app.tasks.start(tool.name, arguments)
        )
        return tool, declared, started

    async def start(
        self,
        fn: TaskFn[P, Any, Any],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> str:
        """Start one of the app's tasks and return its id, for ``tasks.get`` and ``tasks.cancel``."""
        tool, _, reply = await self._begin(fn, args, kwargs)
        if isinstance(reply, CreateTaskResult):
            return reply.task_id
        raise ToolCallError(self.tools._peer()._peer.name, tool.name, reply)

    @overload
    async def call(
        self,
        fn: TaskFn[P, Any, Any],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> Any: ...
    @overload
    async def call(
        self,
        fn: Callable[Concatenate[McpContext[Any, Any], P], Awaitable[R]],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> R: ...
    @overload
    async def call(
        self,
        fn: Callable[Concatenate[McpContext[Any, Any], P], R],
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
    async def call(self, fn: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
        """Call one of the app's functions over MCP, or run one of its tasks to its end.

        It takes the function itself with its own arguments, and returns what the function returned, as
        it reads back from what was sent. Raises ``ToolCallError`` when the function refuses.
        """
        tool, declared, reply = await self._begin(fn, args, kwargs)
        peer = self.tools._peer(self._elicit)._peer
        result = await peer.settled(tool.name, reply)
        if (
            isinstance(reply, CreateTaskResult)
            and (makes := declared.job.result) is not None
        ):
            declared = makes.fn_metadata
        if (returns := declared.returns) is None:
            [file] = downloads(result)
            return file
        dump = partial(returns.dump_json, by_alias=True, round_trip=True)
        try:
            value = returns.validate_json(json.dumps(result.structured_content))
            if dump(value) != dump(value, exclude_unset=True):
                raise ValueError("A default stands in for something that was sent.")
            if returns.validate_json(dump(value)) != value:
                raise ValueError("What was sent is not all of what was returned.")
        except ValueError as error:
            raise TypeError(
                f"{tool.name} sent {result.structured_content}, which does not read back as the type "
                "it returns. Check what it sent with tools.call()."
            ) from error
        return value.result if declared.wrap_output else value

    def _http(self) -> httpx2.AsyncClient:
        return httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=self._app),
            headers=_headers(self._principal, self._caller),
        )

    @property
    def binding(self) -> Binding:
        """This app, called as this person or app, for the clients of another.

        Pass it as ``create_apps({"shop": connected.binding})``, from the other app's ``holon.apps``.
        """
        return {"endpoint": _ENDPOINT, "http_client": self._http}

    @asynccontextmanager
    async def client(self) -> AsyncIterator[Client]:
        """Connect the MCP SDK's own client as this caller, to read resources and get prompts."""
        async with (
            self._http() as http,
            Client(streamable_http_client(_ENDPOINT, http_client=http)) as client,
        ):
            yield client

    @property
    def tools(self) -> _Tools:
        """The app's tools by name.

        ``tools.call(name, arguments)`` returns the whole result, also of arguments that a type checker
        would refuse, and ``tools.list()`` returns every tool.
        """
        return _Tools(self)

    @property
    def tasks(self) -> _Tasks:
        """The app's tasks by id.

        ``tasks.get(id)`` returns how one is, with its result or error, and ``tasks.cancel(id)`` stops it.
        """
        return self.tools._peer(self._elicit).tasks


def waypoint(app: App | MCPServer[Any], *, caller: Caller | None = None) -> ASGIApp:
    """Return ``app`` as an ASGI application that takes a request's caller from headers, as Holon states them.

    Run it on a local port with uvicorn, and set ``<NAME>_MCP_URL`` to its address, to try the clients of
    ``holon.apps`` with ``act_as`` and ``as_app`` without Holon. Never serve it to anyone: it believes
    whoever a request says it comes from.

    Args:
        app: The app, or an ``MCPServer`` of the MCP SDK's own.
        caller: The app that every request comes from, unless a request names one.
    """
    server = app.server if isinstance(app, App) else app
    inner = _asgi(ServeApp(server), platform=True)
    caller_header = (
        _headers(None, caller)["x-holon-caller"].encode("latin-1")
        if caller is not None
        else None
    )

    async def dispatch(scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await inner(scope, receive, send)
            return
        headers = list(scope["headers"])
        by_name = {k.lower(): v.decode("latin-1").strip() for k, v in headers}
        if b"txn-token" not in by_name and (subject := by_name.get(b"x-holon-subject")):
            who: Who = {"subject": subject}
            if actor := by_name.get(b"x-holon-actor"):
                who["actor"] = {"sub": actor}
            headers.append(
                (b"txn-token", _headers(who, None)["txn-token"].encode("latin-1"))
            )
        if caller_header is not None and b"x-holon-caller" not in by_name:
            headers.append((b"x-holon-caller", caller_header))
        await inner({**scope, "headers": headers}, receive, send)

    return dispatch


@asynccontextmanager
async def connect(
    app: App | MCPServer[Any],
    *,
    principal: Who | None = None,
    caller: Caller | None = None,
) -> AsyncIterator[Connected]:
    """Serve ``app`` in memory as Holon does, and call it as someone.

    Args:
        app: The app, or an ``MCPServer`` of the MCP SDK's own.
        principal: The person the calls act for. Without one, they are anonymous.
        caller: The app the calls come from. Without one, no app made them.
    """
    server, offered = (app.server, app._tools) if isinstance(app, App) else (app, {})
    asgi = _asgi(ServeApp(server), platform=True)
    failure: BaseException | None = None
    _context._serving_on_platform += 1
    try:
        async with server.session_manager.run():
            try:
                yield Connected(asgi, offered, principal, caller)
            except BaseException as error:  # noqa: BLE001
                failure = error
    finally:
        _context._serving_on_platform -= 1
        if failure is not None:
            raise failure
