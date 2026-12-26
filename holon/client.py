from __future__ import annotations

import asyncio
import builtins
import os
import time
from collections.abc import (
    AsyncGenerator,
    AsyncIterator,
    Awaitable,
    Callable,
    Coroutine,
    Generator,
    Mapping,
    Sequence,
)
from contextlib import (
    AbstractAsyncContextManager,
    aclosing,
    asynccontextmanager,
    nullcontext,
)
from dataclasses import dataclass, field, replace
from functools import partial
from typing import (
    TYPE_CHECKING,
    Any,
    Concatenate,
    Generic,
    Literal,
    Never,
    NoReturn,
    NotRequired,
    ParamSpec,
    Protocol,
    Self,
    TypeAlias,
    TypedDict,
    cast,
    overload,
)

import httpx2
from mcp import Client, types
from mcp.client import Transport
from mcp.client.extension import ClientExtension, advertise
from mcp.client.session import ClientRequestContext
from mcp.client.streamable_http import streamable_http_client
from mcp.server.mcpserver.exceptions import ToolError
from mcp.shared import inbound
from mcp.shared.exceptions import MCPError
from mcp.shared.message import ClientMessageMetadata, SessionMessage
from opentelemetry import propagate
from pydantic import TypeAdapter
from typing_extensions import TypeVar

import holon.context as _holon_context
from holon import _errors, _events, _tasks
from holon._errors import TaskCancelled, ToolCallError
from holon._events import Event, ListedEvent, Subscription
from holon._generated import Generated, definition, named, validate
from holon._tasks import (
    CancelledTask,
    CompletedTask,
    CreateTaskResult,
    DetailedTask,
    FailedTask,
    InputRequiredTask,
    Working,
    WorkingTask,
)
from holon._watch import CHANGES, watching
from holon.context import _check_call, _refuse, _request
from holon.ext.files._client import FILES, Written, repeatable

__all__ = [
    "App",
    "Apps",
    "Binding",
    "CancelledTask",
    "CompletedTask",
    "CreateTaskResult",
    "DetailedTask",
    "Done",
    "Event",
    "EventMark",
    "FailedTask",
    "InputRequiredTask",
    "Link",
    "ListedEvent",
    "Own",
    "ReadMark",
    "Subscription",
    "Task",
    "TaskCancelled",
    "TaskMark",
    "ToolCall",
    "ToolCallError",
    "ToolResult",
    "Unread",
    "Working",
    "WorkingTask",
    "prepare",
    "start",
    "subscribe",
    "watch",
]

Arguments = ParamSpec("Arguments")
Output = TypeVar("Output")
Output_co = TypeVar("Output_co", covariant=True, default=object)
Row_co = TypeVar("Row_co", covariant=True, default=object)
Row = TypeVar("Row")
Reply = TypeVar("Reply", bound=types.Result)
Opened = TypeVar("Opened")
Page = TypeVar("Page", bound=types.PaginatedResult)
Item = TypeVar("Item")
Extra = TypeVar("Extra")

_Identity: TypeAlias = tuple[str, str | None] | Literal["app"]

_PATIENCE = 10
"""How many times in a row an app may fail to answer about a task before that is raised."""


class Binding(TypedDict):
    """Connection settings for an MCP dependency.

    Attributes:
        endpoint: Streamable HTTP MCP URL.
        http_client: Returns a new ``httpx2.AsyncClient`` for each call, e.g. to authenticate.
    """

    endpoint: str
    http_client: NotRequired[Callable[[], httpx2.AsyncClient]]


class CompleteResult(Protocol, Generic[Output]):
    """Successful tool result with contract-typed structured content."""

    result_type: Literal["complete"]
    is_error: Literal[False]
    structured_content: Output
    content: list[types.ContentBlock]
    meta: dict[str, object] | None


class ErrorResult(Protocol):
    """Completed tool result reporting an application error."""

    result_type: Literal["complete"]
    is_error: Literal[True]
    structured_content: object
    content: list[types.ContentBlock]
    meta: dict[str, object] | None


ToolResult: TypeAlias = CompleteResult[Output] | ErrorResult | types.InputRequiredResult


class _Mark:
    """The type of a parameter that tells type checkers what a function in ``holon.apps`` was declared as.

    Nobody passes one, so none can be made.
    """

    def __init__(self, never: Never) -> None: ...


class ReadMark(_Mark):
    """Marks a function declared with ``app.fn.read`` and no ``task``, which :func:`watch` takes."""


class TaskMark(_Mark):
    """Marks a function declared with ``task``, which :func:`start` and :class:`Task` take."""


class EventMark(_Mark, Generic[Row_co]):
    """Marks an ``app.fn.read`` with ``now``, which :func:`subscribe` takes, and names the type of its rows."""


class ToolCall(dict[str, object], Generic[Output_co]):
    """A tool call as data, ``{"app", "name", "arguments"}``, from :func:`prepare`.

    It never runs here: pass it in another tool call's arguments, and the receiving app runs it
    with ``tools.call`` or ``tasks.start``.
    """


@dataclass(frozen=True)
class _Options:
    override: _Identity | None = None
    timeout: float | None = None
    meta: types.RequestParamsMeta | None = None
    elicit: (
        Callable[[types.ElicitRequestParams], Awaitable[types.ElicitResult]] | None
    ) = None


@dataclass(frozen=True)
class Link:
    """Who a set of apps calls as, and how it connects.

    Args:
        identity: The calling application's name and version.
        bindings: Connection settings by name. When given, only these dependencies are available.
    """

    identity: Mapping[str, str]
    bindings: Mapping[str, Binding] | None = None
    _options: _Options = field(default=_Options(), kw_only=True)

    def act_as(self, subject: str, actor: str | None = None) -> Link:
        """Return a link calling on behalf of ``subject`` (RFC 8693).

        Args:
            subject: The person's ``principal.subject``.
            actor: The app acting for ``subject``, when it is not this app. Empty strings are omitted.
        """
        if not (trimmed := subject.strip()):
            raise ValueError("act_as requires a non-empty subject")
        return self._calling_as((trimmed, (actor or "").strip() or None))

    def as_app(self) -> Link:
        """Return a link calling as this application itself, with no user principal."""
        return self._calling_as("app")

    def _calling_as(self, override: _Identity) -> Link:
        if self.bindings is not None:
            raise TypeError(
                "act_as and as_app are only available on environment-bound apps"
            )
        return replace(self, _options=replace(self._options, override=override))


class _HolonAuth(httpx2.Auth):
    def __init__(self, override: _Identity | None, token: str | None) -> None:
        self._override = override
        self._token = token
        self._request = None if override is not None else _request.get()

    def _context_token(self) -> str | None:
        current = self._request
        if current is None:
            if _holon_context._serving_on_platform > 0:
                raise RuntimeError(
                    "Cannot call an environment-bound dependency outside an active request without act_as(...) or as_app()."
                )
            return None
        if current.ended or not current.token:
            if current.ended and current.token and current.authenticated:
                raise RuntimeError(
                    "Cannot call an environment-bound dependency after its request has ended without act_as(...) or as_app()."
                )
            return None
        if current.expires_at is not None and time.time() >= current.expires_at:
            _refuse(
                "The caller's identity has expired, so this can no longer call other apps for them. Work that takes longer calls them with act_as(...) or as_app().",
                ToolError,
            )
        return current.token

    def auth_flow(
        self, request: httpx2.Request
    ) -> Generator[httpx2.Request, httpx2.Response, None]:
        if self._token:
            request.headers["Authorization"] = f"Bearer {self._token}"
        if isinstance(self._override, tuple):
            request.headers["X-Holon-Subject"] = self._override[0]
            if self._override[1] is not None:
                request.headers["X-Holon-Actor"] = self._override[1]
        elif self._override is None and (context := self._context_token()):
            request.headers["Txn-Token"] = context
        yield request


async def _decline(
    context: ClientRequestContext, params: types.ElicitRequestParams
) -> types.ElicitResult:
    return types.ElicitResult(action="decline")


@asynccontextmanager
async def _plainly(
    opened: AbstractAsyncContextManager[Opened],
) -> AsyncIterator[Opened]:
    """Raises what goes wrong inside as it is, and not in the group of a task group that ``opened`` holds."""
    failure: Exception | None = None
    try:
        async with opened as value:
            try:
                yield value
            except Exception as error:  # noqa: BLE001
                failure = error
    except Exception as error:
        if failure is None:
            if isinstance(error, ExceptionGroup) and len(error.exceptions) == 1:
                raise error.exceptions[0] from None
            raise
    if failure is not None:
        raise failure


async def _paginate(
    method: str,
    meta: types.RequestParamsMeta | None,
    fetch: Callable[[types.PaginatedRequestParams], Awaitable[Page]],
    items: Callable[[Page], Sequence[Item]],
) -> AsyncIterator[Item]:
    cursor: str | None = None
    seen: set[str] = set()
    for _ in range(1000):
        page = await fetch(types.PaginatedRequestParams(cursor=cursor, _meta=meta))
        for item in items(page):
            yield item
        if (cursor := page.next_cursor) is None:
            return
        if cursor in seen:
            raise RuntimeError(f"{method} pagination repeated cursor {cursor!r}")
        seen.add(cursor)
    raise RuntimeError(f"{method} pagination exceeded page limit")


@dataclass(frozen=True)
class _Peer:
    link: Link
    name: str
    tools: type[Generated] | None
    annotations: Mapping[str, types.ToolAnnotations | Mapping[str, object]] | None

    async def call_tool(
        self, name: str, arguments: dict[str, Any] | None = None
    ) -> types.CallToolResult:
        extensions = [FILES, _tasks.TASKS] if "task" in self.marks(name) else [FILES]
        result = await self.call(name, arguments, extensions, _tasks.STARTED)
        if isinstance(result, CreateTaskResult):
            return await self.finished(name, result.task_id)
        return self.succeeded(name, result)

    def succeeded(
        self, name: str, result: types.CallToolResult | types.InputRequiredResult
    ) -> types.CallToolResult:
        if isinstance(result, types.InputRequiredResult) or result.is_error:
            raise ToolCallError(self.name, name, result)
        return result

    async def finished(self, name: str, task_id: str) -> types.CallToolResult:
        """Wait for a task to end, and return its result. Cancelling this ends only the wait."""
        waits = _errors.Waits()
        while True:
            try:
                task = await _Tasks(self).get(task_id)
            except Exception as error:
                if not _errors.passing(error) or waits.count == _PATIENCE:
                    raise
                await waits.next()
                continue
            if result := self.ended(name, task):
                return result
            waits = _errors.Waits()
            await asyncio.sleep((task.poll_interval_ms or 1000) / 1000)

    def ended(self, name: str, task: DetailedTask) -> types.CallToolResult | None:
        """The result of a task that has completed, or None while it is running."""
        match task:
            case CompletedTask(result=result):
                self.check(name, self.succeeded(name, result))
                return result
            case InputRequiredTask(input_requests=asked):
                asks = types.InputRequiredResult(input_requests=asked)
                raise ToolCallError(self.name, name, asks)
            case FailedTask(error=error):
                raise MCPError.from_error_data(error)
            case CancelledTask():
                raise TaskCancelled(f"{self.name}.{name} was cancelled.")
        return None

    def _resolve(
        self, call: str | ToolCall[Any], arguments: Mapping[str, object] | None
    ) -> tuple[str, dict[str, Any]]:
        if isinstance(call, str):
            return call, dict(arguments or {})
        if arguments is not None:
            raise TypeError("ToolCall carries its own arguments.")
        if (app := call.get("app")) != self.name:
            raise ValueError(f"ToolCall targets app {app!r}, not {self.name!r}.")
        if not isinstance(name := call.get("name"), str) or not name:
            raise ValueError("ToolCall requires a non-empty string 'name'.")
        if not isinstance(carried := call.get("arguments"), Mapping | None):
            raise TypeError("ToolCall 'arguments' must be a mapping.")
        return name, dict(carried or {})

    def _list_tools(self, client: Client) -> AsyncIterator[types.Tool]:
        return _paginate(
            "tools/list",
            self.link._options.meta,
            lambda p: client.session.list_tools(params=p),
            lambda p: p.tools,
        )

    async def _send(
        self,
        client: Client,
        name: str,
        written: Written,
        decode: TypeAdapter[Reply],
        responses: types.InputResponses | None,
        state: str | None,
    ) -> Reply:
        options, label = self.link._options, f"{self.name}.{name}"
        answered, refreshed, ready = 0, False, False
        while True:
            try:
                if not ready:
                    arguments, ready = await written.inlined(client, label)
                params = types.CallToolRequestParams(
                    name=name,
                    arguments=arguments,
                    input_responses=responses,
                    request_state=state,
                    _meta=options.meta,
                )
                result = await client.session.send_request(
                    types.CallToolRequest(params=params), decode
                )
            except MCPError as error:
                if error.error.code == types.HEADER_MISMATCH and not refreshed:
                    refreshed = True
                    async for tool in self._list_tools(client):
                        if tool.name == name:
                            break
                    continue
                raise
            if (
                not options.elicit
                or answered >= 10
                or not isinstance(result, types.InputRequiredResult)
                or not (requests := result.input_requests)
                or not all(
                    isinstance(req, types.ElicitRequest) for req in requests.values()
                )
            ):
                return result
            answered += 1
            responses = {
                key: await options.elicit(req.params)
                for key, req in requests.items()
                if isinstance(req, types.ElicitRequest)
            }
            state = result.request_state

    async def call(
        self,
        call: str | ToolCall[Any],
        arguments: Mapping[str, object] | None,
        extensions: Sequence[ClientExtension],
        decode: TypeAdapter[Reply],
        input_responses: types.InputResponses | None = None,
        request_state: str | None = None,
    ) -> Reply:
        name, sent = self._resolve(call, arguments)
        label = f"{self.name}.{name}"
        if sent.get("since", "") is None and "now" in self.marks(name):
            del sent["since"]
        if self.annotations is not None and name not in self.annotations:
            raise ValueError(
                f"{label} is not in the contract that holon.apps was generated from."
            )
        hints = types.ToolAnnotations.model_validate(
            (self.annotations or {}).get(name, {})
        )
        # https://modelcontextprotocol.io/specification/2026-07-28/schema#toolannotations
        if not hints.read_only_hint and (
            hints.read_only_hint is not None or hints.destructive_hint is not None
        ):
            _check_call(
                "write" if hints.destructive_hint is False else "destructive", label
            )
        written = Written(sent)
        async with self._session(extensions) as client:
            if self.tools and (listed := definition(self.tools, name)):
                client.session._absorb_tool_listing(
                    types.ListToolsResult(tools=[types.Tool.model_validate(listed)]),
                    complete=True,
                )
            result = await self._send(
                client, name, written, decode, input_responses, request_state
            )
        if isinstance(result, types.CallToolResult) and not result.is_error:
            self.check(name, result)
        return result

    def marks(self, name: str) -> Mapping[str, object]:
        """What the contract says of a function beside MCP's annotations: ``effect``, ``task``, ``now``."""
        annotations = (self.annotations or {}).get(name, {})
        if isinstance(annotations, types.ToolAnnotations):
            annotations = annotations.model_extra or {}
        marks = annotations.get("sh.holon/fn")
        return marks if isinstance(marks, Mapping) else {}

    def check(self, name: str, result: types.CallToolResult) -> None:
        if self.tools:
            validate(
                self.tools,
                name,
                result.structured_content,
                f"structured output from {self.name}.{name}",
            )

    async def task(
        self,
        method: Literal["tasks/get", "tasks/update", "tasks/cancel"],
        params: _tasks.TaskParams,
        decode: TypeAdapter[Reply] | type[Reply],
    ) -> Reply:
        if method == "tasks/cancel":
            _check_call("destructive", f"{self.name}.{method}")
        params.meta = self.link._options.meta
        async with self._session([_tasks.TASKS]) as client:
            return await client.session.send_request(
                _tasks.TaskRequest(method=method, params=params), decode
            )

    @asynccontextmanager
    async def events(
        self, name: str, arguments: Mapping[str, object], cursor: str | None
    ) -> AsyncIterator[_events.Frames]:
        """Open a stream of the event ``name`` after ``cursor``."""
        meta: dict[str, Any] = {
            **(self.link._options.meta or {}),
            types.PROTOCOL_VERSION_META_KEY: types.LATEST_PROTOCOL_VERSION,
            types.CLIENT_INFO_META_KEY: dict(self.link.identity),
            types.CLIENT_CAPABILITIES_META_KEY: {"extensions": {_events.EVENTS: {}}},
        }
        propagate.inject(meta)
        params: dict[str, Any] = {
            "name": name,
            "arguments": Written(arguments).alone(f"{self.name}.{name}"),
            "_meta": meta,
            **({} if cursor is None else {"cursor": cursor}),
        }
        headers = {
            inbound.MCP_PROTOCOL_VERSION_HEADER: types.LATEST_PROTOCOL_VERSION,
            inbound.MCP_METHOD_HEADER: _events.STREAM,
            inbound.MCP_NAME_HEADER: inbound.encode_header_value(name),
        }
        request = types.JSONRPCRequest(
            jsonrpc="2.0", id=1, method=_events.STREAM, params=params
        )
        # The MCP SDK's session drops notifications that arrive faster than they are read.
        async with (
            self._reach(stream=True, through_holon=True) as transport,
            _plainly(transport) as (read, write),
            aclosing(_events.frames_of(read)) as frames,
        ):
            await write.send(
                SessionMessage(request, ClientMessageMetadata(headers=headers))
            )
            yield frames

    @asynccontextmanager
    async def changes(self) -> AsyncIterator[AsyncIterator[object]]:
        """Open the stream on which the app says that something in it changed."""
        async with (
            self._session([], stream=True) as client,
            client.listen(resource_subscriptions=[CHANGES]) as notices,
        ):
            yield notices

    def _binding(self, *, through_holon: bool = False) -> Binding:
        """How to reach the app. Holon serves its events, at an address of its own."""
        bindings, options = self.link.bindings, self.link._options
        http_client = partial(
            httpx2.AsyncClient,
            trust_env=False,
            max_redirects=0,
            timeout=httpx2.Timeout(options.timeout, read=None),
        )
        if bindings is not None:
            if self.name not in bindings:
                raise RuntimeError(f"Dependency {self.name} has no binding.")
            return {"http_client": http_client, **bindings[self.name]}
        prefix = self.name.upper().replace("-", "_") + "_MCP_"
        if not (endpoint := os.environ.get(prefix + "URL")):
            raise RuntimeError(
                f"Dependency {self.name} is unavailable ({prefix}URL). Set the endpoint or supply a binding."
            )
        token = os.environ.get(prefix + "TOKEN") or None
        if through_holon and (holon := os.environ.get("HOLON_APPS_URL")):
            # The token is for the app's own endpoint.
            endpoint, token = f"{holon.rstrip('/')}/{self.name}/mcp", None
        auth = _HolonAuth(options.override, token)
        return {"endpoint": endpoint, "http_client": partial(http_client, auth=auth)}

    @asynccontextmanager
    async def _reach(
        self, *, stream: bool = False, through_holon: bool = False
    ) -> AsyncIterator[Transport]:
        binding = self._binding(through_holon=through_holon)
        req = _request.get()
        carry = (
            req is not None
            and not self.link._options.override
            and self.link.bindings is None
        )
        refused: list[int] = []

        async def note(response: httpx2.Response) -> None:
            if response.status_code >= 400:
                refused.append(response.status_code)

        with req.carrying(stream=stream) if carry and req else nullcontext():
            try:
                async with binding["http_client"]() as http:
                    http.event_hooks["response"].append(note)
                    yield streamable_http_client(
                        binding["endpoint"], http_client=http, max_sse_event_size=None
                    )
            except MCPError as error:
                if refused and error.error.code == types.INTERNAL_ERROR:
                    raise _errors.Rejected(error.error, refused[-1]) from None
                raise

    @asynccontextmanager
    async def _session(
        self,
        extensions: Sequence[ClientExtension],
        *,
        stream: bool = False,
        through_holon: bool = False,
    ) -> AsyncIterator[Client]:
        identity = self.link.identity
        async with self._reach(stream=stream, through_holon=through_holon) as transport:
            client = Client(
                transport,
                client_info=types.Implementation(
                    name=identity["name"], version=identity["version"]
                ),
                mode=types.LATEST_PROTOCOL_VERSION,
                read_timeout_seconds=self.link._options.timeout,
                elicitation_callback=_decline,
                extensions=extensions,
            )
            async with _plainly(client):
                yield client


@dataclass(frozen=True)
class _Invoke(Generic[Extra]):
    """Calls a tool by the server's own name, or a prepared :class:`ToolCall`, and returns the whole result."""

    _peer: _Peer
    _extensions: tuple[ClientExtension, ...]
    _decode: TypeAdapter[Any]

    @overload
    async def __call__(
        self,
        call: ToolCall[types.CallToolResult],
        /,
        *,
        input_responses: types.InputResponses | None = None,
        request_state: str | None = None,
    ) -> ToolResult[object] | Extra: ...
    @overload
    async def __call__(
        self,
        call: ToolCall[Output],
        /,
        *,
        input_responses: types.InputResponses | None = None,
        request_state: str | None = None,
    ) -> ToolResult[Output] | Extra: ...
    @overload
    async def __call__(
        self,
        name: str,
        arguments: Mapping[str, object] | None = None,
        *,
        input_responses: types.InputResponses | None = None,
        request_state: str | None = None,
    ) -> types.CallToolResult | types.InputRequiredResult | Extra: ...
    async def __call__(
        self,
        name: str | ToolCall[Any],
        arguments: Mapping[str, object] | None = None,
        *,
        input_responses: types.InputResponses | None = None,
        request_state: str | None = None,
    ) -> object:
        return await self._peer.call(
            name,
            arguments,
            self._extensions,
            self._decode,
            input_responses,
            request_state,
        )


class _Tools:
    def __init__(self, peer: _Peer) -> None:
        self._peer = peer
        self.call: _Invoke[Never] = _Invoke(peer, (FILES,), _tasks.CALLED)
        """Call a tool by the server's own name, or run a prepared :class:`ToolCall`, and return the
        whole result, whether it succeeded, failed or needs input."""

    async def list(self) -> builtins.list[types.Tool]:
        """Return every tool the server lists now, from all of its pages."""
        async with self._peer._session([FILES]) as client:
            return [tool async for tool in self._peer._list_tools(client)]


class _Tasks:
    def __init__(self, peer: _Peer) -> None:
        self._peer = peer
        self.start: _Invoke[CreateTaskResult] = _Invoke(
            peer, (FILES, _tasks.TASKS), _tasks.STARTED
        )
        """Call a tool as ``tools.call`` does, and let the server answer with a task instead."""

    async def get(self, task_id: str) -> DetailedTask:
        """Return the task's state, with its result, error or questions."""
        return await self._peer.task(
            "tasks/get", _tasks.TaskParams(task_id=task_id), _tasks.DETAILED
        )

    async def update(self, task_id: str, input_responses: types.InputResponses) -> None:
        """Answer the questions of a task that needs input."""
        params = _tasks.UpdateParams(task_id=task_id, input_responses=input_responses)
        await self._peer.task("tasks/update", params, types.EmptyResult)

    async def cancel(self, task_id: str) -> None:
        """Ask the server to cancel the task."""
        await self._peer.task(
            "tasks/cancel", _tasks.TaskParams(task_id=task_id), types.EmptyResult
        )


@dataclass(frozen=True)
class _Events:
    _peer: _Peer

    async def list(self) -> builtins.list[ListedEvent]:
        """Return every event the server offers, from all of its pages."""
        async with self._peer._session(
            [advertise(_events.EVENTS)], through_holon=True
        ) as client:
            pages = _paginate(
                "events/list",
                self._peer.link._options.meta,
                lambda p: client.session.send_request(
                    _events.EventsListRequest(params=p), _events.EventsPage
                ),
                lambda p: p.events,
            )
            return [event async for event in pages]

    async def subscribe(
        self,
        name: str,
        arguments: Mapping[str, object] | None = None,
        *,
        cursor: str | None = None,
    ) -> Subscription[Any]:
        """Subscribe to an event by the server's own name, after ``cursor`` or else from now."""
        peer = self._peer
        return await _events.subscribed(
            f"{peer.name}.{name}",
            partial(peer.events, name, arguments or {}),
            cursor,
            None,
            peer.link._options.timeout,
        )


@dataclass(frozen=True)
class _Direct:
    reply: types.CallToolResult | str

    async def call_tool(
        self, name: str, arguments: dict[str, Any] | None = None
    ) -> types.CallToolResult:
        if isinstance(self.reply, str):
            raise TypeError(
                f"{self.reply}.{name} is this app's own: call the function itself, or prepare it."
            )
        return self.reply


class App:
    """A dependency, as ``apps.<name>``: a method for each tool, beside MCP's own nouns.

    ``apps.<name>.<tool>(...)`` returns structured output or raises :class:`ToolCallError`, and
    ``tools.call`` returns the whole result of a tool named by the server's own name. Construct
    without ``tools`` to call a peer known only at runtime.

    Args:
        link: Who calls, and how it connects.
        name: The dependency's name.
        tools: The generated class of its tools.
        annotations: The MCP annotations of every tool in the contract, by tool name. A function
            declared with ``app.fn`` cannot call a tool annotated with a stronger effect than its own.
    """

    @overload
    def __init__(self, link: Link, name: str) -> None: ...
    @overload
    def __init__(
        self,
        link: Link,
        name: str,
        tools: type[Generated],
        annotations: Mapping[str, types.ToolAnnotations | Mapping[str, object]],
    ) -> None: ...
    def __init__(
        self,
        link: Link,
        name: str,
        tools: type[Generated] | None = None,
        annotations: Mapping[str, types.ToolAnnotations | Mapping[str, object]]
        | None = None,
    ) -> None:
        peer = _Peer(link, name, tools, annotations)
        if tools is not None:
            tools.__init__(self, peer)
        self._name, self._generated, self._peer = name, tools, peer
        self.tools = _Tools(peer)
        self.tasks = _Tasks(peer)
        self.events = _Events(peer)

    if not TYPE_CHECKING:

        def __getattr__(self, name: str) -> NoReturn:
            app = object.__getattribute__(self, "_name")
            raise AttributeError(
                f"{app} has no method {name}. Call a tool by the server's own name "
                'with tools.call("<tool>", {...}).'
            )


class Own:
    """The application's own tools, as ``apps.<own>``. They can be passed to :func:`prepare`, not called.

    Args:
        name: The application's own name.
        tools: The generated class of its tools.
    """

    def __init__(self, name: str, tools: type[Generated]) -> None:
        tools.__init__(self, _Direct(name))
        self._name, self._generated = name, tools


class Unread:
    """Stands in for the application's own tools until their contract is read.

    Its attributes and calls return it, and :func:`prepare` returns an empty :class:`ToolCall`.
    """

    def __getattr__(self, name: str) -> Any:
        return self

    def __call__(self, /, *arguments: object, **named: object) -> Any:
        return self


class Apps:
    """The apps a project calls. ``holon.apps`` declares one attribute for each."""

    def __init__(self, link: Link) -> None:
        self._link = link

    def using(
        self,
        *,
        timeout: float | None = None,
        meta: Mapping[str, object] | None = None,
        elicit: Callable[[types.ElicitRequestParams], Awaitable[types.ElicitResult]]
        | None = None,
    ) -> Self:
        """Return the same apps with these options on every call. An option left out stays as it is.

        Args:
            timeout: Seconds to wait for each response, after which ``RequestTimeoutError`` is raised.
            meta: The ``_meta`` of each request.
            elicit: Answers a server's questions.
        """
        now = self._link._options
        options = replace(
            now,
            timeout=now.timeout if timeout is None else timeout,
            meta=now.meta if meta is None else cast(types.RequestParamsMeta, meta),
            elicit=elicit or now.elicit,
        )
        return type(self)(replace(self._link, _options=options))


def _generated_method(
    function: Any, use: str
) -> tuple[App | Own, type[Generated], Callable[..., Coroutine[Any, Any, Any]]]:
    client: Any = getattr(function, "__self__", None)
    method: Any = getattr(function, "__func__", function)
    generated = client._generated if isinstance(client, (App, Own)) else None
    if generated is None or method not in vars(generated).values():
        given = getattr(function, "__qualname__", type(function).__name__)
        raise TypeError(
            f"{given} is not a method of a client. Pass one from holon.apps, as in {use}."
        )
    return client, generated, method


def prepare(
    tool: Callable[Arguments, Coroutine[Any, Any, Output]],
    /,
    *args: Arguments.args,
    **arguments: Arguments.kwargs,
) -> ToolCall[Output]:
    """Return the call of ``tool``, a method of a client in ``holon.apps``, as data instead of running it."""
    if isinstance(tool, Unread):
        return ToolCall()
    client, generated, method = _generated_method(
        tool, "prepare(apps.<app>.<tool>, ...), for this app's own functions too"
    )
    name, sent = named(generated, method, *args, **arguments)
    return ToolCall(app=client._name, name=name, arguments=sent)


@dataclass(frozen=True)
class _Remote(Generic[Output]):
    """A function of another app."""

    peer: _Peer
    generated: type[Generated]
    method: Callable[..., Coroutine[Any, Any, Output]]
    name: str

    @classmethod
    def of(
        cls,
        use: str,
        need: Literal["task", "read", "now"] | None,
        function: Callable[..., Coroutine[Any, Any, Output]],
        /,
        *args: Any,
        **arguments: Any,
    ) -> tuple[_Remote[Output], dict[str, Any]]:
        client, generated, method = _generated_method(
            function, f"{use}(apps.<app>.<function>, ...)"
        )
        name, sent = named(generated, method, *args, **arguments)
        if not isinstance(client, App):
            raise TypeError(
                f"{client._name}.{name} is this app's own: {use} takes a function of another app."
            )
        if need is not None:
            marks = client._peer.marks(name)
            declared, how = {
                "task": ("task" in marks, "task"),
                "read": (
                    marks.get("effect") == "read" and "task" not in marks,
                    "app.fn.read alone",
                ),
                "now": ("now" in marks, "now"),
            }[need]
            if not declared:
                raise TypeError(
                    f"{client._name}.{name} is not declared with {how} in the contract that holon.apps was generated from."
                )
        return cls(client._peer, generated, method, name), sent

    @property
    def label(self) -> str:
        return f"{self.peer.name}.{self.name}"

    async def decode(self, result: types.CallToolResult) -> Output:
        """What calling the function returns when it is answered with ``result``."""
        return await self.method(self.generated(_Direct(result)))


@dataclass(frozen=True)
class Done(Generic[Output]):
    """The task has finished, and ``value`` is what it came to."""

    value: Output


class Task(Generic[Output]):
    """A task that another app's function started, from :func:`start`.

    The work goes on without this object. ``id`` is safe to store, and with the function it makes the same
    task again, which asks nothing: ``Task(apps.reports.export_orders, id)``.

    ``result`` and ``status`` raise :class:`ToolCallError` for a task that failed, :class:`TaskCancelled`
    for one that was cancelled, and ``MCPError`` for one that the app does not know.
    """

    def __init__(
        self,
        function: Callable[Concatenate[TaskMark, ...], Coroutine[Any, Any, Output]],
        id: str,
        /,
    ) -> None:
        self.id = id
        self._remote, _ = _Remote.of("Task", None, function)

    async def result(self) -> Output:
        """Wait for the task to end, and return what it came to. Cancelling this ends only the wait."""
        remote = self._remote
        return await remote.decode(await remote.peer.finished(remote.name, self.id))

    async def status(self) -> Done[Output] | Working:
        """Ask once how the task is."""
        peer = self._remote.peer
        task = await _Tasks(peer).get(self.id)
        if result := peer.ended(self._remote.name, task):
            return Done(await self._remote.decode(result))
        return Working(task.status_message)

    async def cancel(self) -> None:
        """Ask the app to stop the work. It may end otherwise all the same."""
        await _Tasks(self._remote.peer).cancel(self.id)


async def start(
    function: Callable[Concatenate[TaskMark, Arguments], Coroutine[Any, Any, Output]],
    /,
    *args: Arguments.args,
    **arguments: Arguments.kwargs,
) -> Task[Output]:
    """Call another app's function, declared with ``task``, and return without waiting for the task to end.

    The work goes on if this app or its caller goes away::

        run = await start(apps.reports.export_orders, store="sf")
        report = await run.result()

    Raises:
        ToolCallError: The function refused, or asks its caller something first. Answer it with
            ``apps.using(elicit=...)``.
    """
    remote, sent = _Remote.of("start", "task", function, *args, **arguments)
    peer, name = remote.peer, remote.name
    started = await peer.call(name, sent, [FILES, _tasks.TASKS], _tasks.STARTED)
    if isinstance(started, CreateTaskResult):
        return Task(function, started.task_id)
    peer.succeeded(name, started)
    raise RuntimeError(f"{remote.label} ran, but not as a task.")


def watch(
    function: Callable[Concatenate[ReadMark, Arguments], Coroutine[Any, Any, Output]],
    /,
    *args: Arguments.args,
    **arguments: Arguments.kwargs,
) -> AsyncGenerator[Output, None]:
    """Yield what another app's ``app.fn.read`` returns: at once, and again each time the answer changes.

    ::

        async for orders in watch(apps.shop.orders, store="sf"):
            print(orders["result"])

    It reads again when the app says that something changed, and at least once a minute. A read that is
    refused ends it by raising, as a call would. A read that fails is tried again. Inside a tool call it
    ends with the caller's context, after 5 minutes at most. Work of the app's own watches with
    ``apps.act_as(...)`` or ``apps.as_app()``.
    """
    remote, args_sent = _Remote.of("watch", "read", function, *args, **arguments)
    sent = repeatable(args_sent)
    return watching(
        lambda: remote.peer.call_tool(remote.name, sent),
        remote.peer.changes,
        remote.decode,
    )


async def subscribe(
    function: Callable[
        Concatenate[ReadMark, EventMark[Row], Arguments], Coroutine[Any, Any, object]
    ],
    /,
    *args: Arguments.args,
    **arguments: Arguments.kwargs,
) -> Subscription[Row]:
    """Subscribe to the rows of another app's ``app.fn.read`` with ``now``, as events.

    ``since`` takes a stored ``cursor``. Without one the subscription starts from now. Here ``load_cursor``
    and ``save_cursor`` are functions of the calling app, which keep the cursor in its database::

        cursor = await load_cursor()  # None the first time
        placed = await subscribe(apps.as_app().shop.order_placed, store="sf", since=cursor)
        await save_cursor(placed.cursor)
        async for event in placed:
            await reserve_stock(event.data)
            await save_cursor(placed.cursor)

    An event can come again after a restart, if it was handled and its cursor was not stored.

    Raises:
        MCPError: The app refused, now or later. While the app is out of reach this waits, and when a
            connection is lost it opens another.
    """
    remote, sent = _Remote.of("subscribe", "now", function, *args, **arguments)
    cursor = sent.pop("since", None)
    return await _events.subscribed(
        remote.label,
        partial(remote.peer.events, remote.name, sent),
        cursor,
        lambda row: validate(
            remote.generated, remote.name, row, f"event from {remote.label}", row=True
        ),
        remote.peer.link._options.timeout,
    )
