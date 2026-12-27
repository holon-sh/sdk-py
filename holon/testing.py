"""Test a Holon app over the same ASGI and streamable HTTP MCP path Holon serves.

Connect as someone, and call the app's functions with their own types::

    async with connect(app, principal={"subject": "ada"}) as ada:
        assert await ada.call(price_of, item="tea") == {"cents": 450}
        await ada.confirm("Stop selling tea?", typed="tea").call(remove, item="tea")
        refused = await ada.as_(None).tools.call("price_of", {"item": 1})
"""

from __future__ import annotations

import builtins
import dataclasses
import inspect
import json
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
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
from holon._client import Binding, Elicit, Link, ToolCallError, _Options, _Tasks
from holon._context import Caller
from holon._files import File, b64url, extract_files
from holon._tasks import CreateTaskResult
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
        return Peer(Link(_IDENTITY, bindings, _options=_Options(elicit=elicit)), "app")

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
    """A test client connected to a Holon app as one identity."""

    _app: ASGIApp
    _offered: Mapping[str, Tool]
    _principal: Who | None = None
    _caller: Caller | None = None
    _elicit: Elicit | None = None
    _confirm: tuple[str, str | None] | None = None
    _file_origins: Sequence[str] = ()

    def as_(
        self, principal: Who | None, *, caller: Caller | None | EllipsisType = ...
    ) -> Connected:
        """Return a client view calling as ``principal``, preserving ``caller`` unless overridden."""
        next_caller = self._caller if caller is ... else caller
        return dataclasses.replace(self, _principal=principal, _caller=next_caller)

    def confirm(self, expected_question: str, *, typed: str | None = None) -> Connected:
        """Return a client view asserting that the next call asks ``expected_question`` and accepting it, by typing ``typed`` if given."""
        return dataclasses.replace(
            self, _elicit=None, _confirm=(expected_question, typed)
        )

    def using(self, *, elicit: Elicit) -> Connected:
        """Return a client view answering elicitations with ``elicit``."""
        return dataclasses.replace(self, _elicit=elicit, _confirm=None)

    def _prepare_args(
        self, fn: Callable[..., Any], args: tuple[Any, ...], kwargs: dict[str, Any]
    ) -> tuple[Tool, _Function, dict[str, Any]]:
        tool: Tool | None = getattr(fn, "__holon__", None)
        if tool is None or not isinstance(tool, Tool) or self._offered.get(tool.name) is not tool:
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
        return tool, declared, arguments

    async def start(
        self,
        fn: TaskFn[P, Any],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> str:
        """Start a declared task over MCP HTTP and return its wire task id."""
        tool, _, arguments = self._prepare_args(fn, args, kwargs)
        result = await self.tools._answering(
            tool.name, lambda app: app.tasks.start(tool.name, arguments)
        )
        if isinstance(result, CreateTaskResult):
            return result.task_id
        if isinstance(result, InputRequiredResult) or result.is_error:
            raise ToolCallError("app", tool.name, result)
        raise RuntimeError(f"{tool.name} ran, but not as a task.")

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
        """Call a declared function or task over MCP HTTP and hydrate its typed return value."""
        tool, declared, arguments = self._prepare_args(fn, args, kwargs)
        result = await self.tools._answering(
            tool.name, lambda app: app.tasks.start(tool.name, arguments)
        )
        if isinstance(result, CreateTaskResult):
            peer = self.tools._peer(self._elicit)._peer
            result = await peer.finished(tool.name, result.task_id)
        if isinstance(result, InputRequiredResult) or result.is_error:
            raise ToolCallError("app", tool.name, result)
        if (returns := declared.returns) is None:
            [file] = extract_files(result)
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
        """Connection settings that reach this app as this identity, for a client's ``bindings``."""
        return {
            "endpoint": _ENDPOINT,
            "http_client": self._http,
            "file_origins": self._file_origins,
        }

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

    @property
    def tasks(self) -> _Tasks:
        """The app's tasks by id: ``tasks.get`` returns how one is, with its result or error."""
        return self.tools._peer(self._elicit).tasks


def waypoint(app: App | MCPServer[Any], *, caller: Caller | None = None) -> ASGIApp:
    """Serve ``app`` behind a test ASGI layer that simulates Holon's waypoint."""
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
    file_origins: Sequence[str] = (),
) -> AsyncIterator[Connected]:
    """Serve ``app`` over Holon's ASGI stack and yield a connected test client."""
    server, offered = (app.server, app._tools) if isinstance(app, App) else (app, {})
    asgi = _asgi(ServeApp(server), platform=True)
    failure: BaseException | None = None
    _context._serving_on_platform += 1
    try:
        async with server.session_manager.run():
            try:
                yield Connected(
                    asgi, offered, principal, caller, _file_origins=file_origins
                )
            except BaseException as error:  # noqa: BLE001
                failure = error
    finally:
        _context._serving_on_platform -= 1
        if failure is not None:
            raise failure
