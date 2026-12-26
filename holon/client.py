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
    AbstractContextManager,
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
from mcp import Client
from mcp.client import Transport
from mcp.client.extension import ClientExtension, advertise
from mcp.client.session import ClientRequestContext
from mcp.client.streamable_http import streamable_http_client
from mcp.server.mcpserver.exceptions import ToolError
from mcp.shared.exceptions import MCPError
from mcp.shared.inbound import (
    MCP_METHOD_HEADER,
    MCP_NAME_HEADER,
    MCP_PROTOCOL_VERSION_HEADER,
    encode_header_value,
)
from mcp.shared.message import ClientMessageMetadata, SessionMessage
from mcp.types import (
    CLIENT_CAPABILITIES_META_KEY,
    CLIENT_INFO_META_KEY,
    HEADER_MISMATCH,
    INTERNAL_ERROR,
    LATEST_PROTOCOL_VERSION,
    PROTOCOL_VERSION_META_KEY,
    CallToolRequest,
    CallToolRequestParams,
    CallToolResult,
    ContentBlock,
    ElicitRequest,
    ElicitRequestParams,
    ElicitResult,
    EmptyResult,
    Implementation,
    InputRequiredResult,
    InputResponses,
    JSONRPCRequest,
    ListToolsResult,
    PaginatedRequestParams,
    RequestParamsMeta,
    Result,
    Tool,
    ToolAnnotations,
)
from opentelemetry import propagate
from pydantic import TypeAdapter
from typing_extensions import TypeVar

import holon.context as _holon_context
from holon._errors import Rejected, TaskCancelled, ToolCallError, passing
from holon._events import (
    EVENTS,
    STREAM,
    Event,
    EventsListRequest,
    EventsPage,
    Frames,
    ListedEvent,
    Subscription,
    frames_of,
    subscribed,
)
from holon._generated import (
    Caller,
    Generated,
    definition,
    named,
    validate,
)
from holon._tasks import (
    CALLED,
    DETAILED,
    STARTED,
    TASKS,
    CancelledTask,
    CompletedTask,
    CreateTaskResult,
    DetailedTask,
    FailedTask,
    InputRequiredTask,
    TaskParams,
    TaskRequest,
    UpdateParams,
    Working,
    WorkingTask,
)
from holon._waits import Waits
from holon._watch import CHANGES, watching
from holon.context import _check_call, _Effect, _refuse, _request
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
    "task",
    "watch",
]

Arguments = ParamSpec("Arguments")
Output = TypeVar("Output")
Output_co = TypeVar("Output_co", covariant=True, default=object)
Row_co = TypeVar("Row_co", covariant=True, default=object)
Row = TypeVar("Row")
Reply = TypeVar("Reply", bound=Result)
Opened = TypeVar("Opened")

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
    content: list[ContentBlock]
    meta: dict[str, object] | None


class ErrorResult(Protocol):
    """Completed tool result reporting an application error."""

    result_type: Literal["complete"]
    is_error: Literal[True]
    structured_content: object
    content: list[ContentBlock]
    meta: dict[str, object] | None


ToolResult: TypeAlias = CompleteResult[Output] | ErrorResult | InputRequiredResult


class _Mark:
    """The type of a parameter that tells type checkers what a function in ``holon.apps`` was declared as.

    Nobody passes one, so none can be made.
    """

    def __init__(self, never: Never) -> None: ...


class ReadMark(_Mark):
    """Marks a function declared with ``app.fn.read``, which :func:`watch` takes."""


class TaskMark(_Mark):
    """Marks a function declared with ``task``, which :func:`start` and :func:`task` take."""


class EventMark(_Mark, Generic[Row_co]):
    """Marks an ``app.fn.read`` with ``now``, which :func:`subscribe` takes, and names the type of its rows."""


class ToolCall(dict[str, object], Generic[Output_co]):
    """A tool call as data, ``{"app", "name", "arguments"}``, from :func:`prepare`.

    It never runs here: pass it in another tool call's arguments, and the receiving app runs it
    with ``tools.call`` or ``tasks.start``.
    """


@dataclass(frozen=True)
class _UserIdentity:
    subject: str
    actor: str | None = None


@dataclass(frozen=True)
class _AppIdentity:
    pass


_Identity: TypeAlias = _UserIdentity | _AppIdentity


@dataclass(frozen=True)
class _Options:
    override: _Identity | None = None
    timeout: float | None = None
    meta: RequestParamsMeta | None = None
    elicit: Callable[[ElicitRequestParams], Awaitable[ElicitResult]] | None = None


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
        trimmed = subject.strip()
        if not trimmed:
            raise ValueError("act_as requires a non-empty subject")
        return self._calling_as(_UserIdentity(trimmed, (actor or "").strip() or None))

    def as_app(self) -> Link:
        """Return a link calling as this application itself, with no user principal."""
        return self._calling_as(_AppIdentity())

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

    def auth_flow(
        self, request: httpx2.Request
    ) -> Generator[httpx2.Request, httpx2.Response, None]:
        if self._token:
            request.headers["Authorization"] = f"Bearer {self._token}"
        if isinstance(self._override, _UserIdentity):
            request.headers["X-Holon-Subject"] = self._override.subject
            if self._override.actor is not None:
                request.headers["X-Holon-Actor"] = self._override.actor
        elif not isinstance(self._override, _AppIdentity):
            current = self._request
            if current is None:
                if _holon_context._serving_on_platform > 0:
                    raise RuntimeError(
                        "Cannot call an environment-bound dependency outside an active request without act_as(...) or as_app()."
                    )
            elif current.ended:
                if current.token and current.authenticated:
                    raise RuntimeError(
                        "Cannot call an environment-bound dependency after its request has ended without act_as(...) or as_app()."
                    )
            elif current.token:
                if current.expires_at is not None and time.time() >= current.expires_at:
                    _refuse(
                        "The caller's identity has expired, so this can no longer call other apps for them. Work that takes longer calls them with act_as(...) or as_app().",
                        ToolError,
                    )
                request.headers["Txn-Token"] = current.token
        yield request


async def _declare_elicitation(
    context: ClientRequestContext, params: ElicitRequestParams
) -> ElicitResult:
    return ElicitResult(action="decline")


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


async def _listed(
    client: Client, meta: RequestParamsMeta | None
) -> AsyncIterator[Tool]:
    cursor: str | None = None
    seen: set[str] = set()
    for _ in range(1000):
        params = PaginatedRequestParams(cursor=cursor, _meta=meta)
        page = await client.session.list_tools(params=params)
        for tool in page.tools:
            yield tool
        if page.next_cursor is None:
            return
        if page.next_cursor in seen:
            raise RuntimeError(
                f"tools/list pagination repeated cursor {page.next_cursor!r}"
            )
        seen.add(page.next_cursor)
        cursor = page.next_cursor
    raise RuntimeError("tools/list pagination exceeded page limit")


async def _send(
    client: Client,
    label: str,
    name: str,
    written: Written,
    options: _Options,
    decode: TypeAdapter[Reply],
    responses: InputResponses | None,
    state: str | None,
) -> Reply:
    elicit = options.elicit
    answered = 0
    refreshed = False
    ready = False
    while True:
        try:
            if not ready:
                arguments, ready = await written.inlined(client, label)
            result = await client.session.send_request(
                CallToolRequest(
                    params=CallToolRequestParams(
                        name=name,
                        arguments=arguments,
                        input_responses=responses,
                        request_state=state,
                        _meta=options.meta,
                    )
                ),
                decode,
            )
        except Exception as error:
            if (
                isinstance(error, MCPError)
                and error.error.code == HEADER_MISMATCH
                and not refreshed
            ):
                refreshed = True
                async for tool in _listed(client, options.meta):
                    if tool.name == name:
                        break
                continue
            raise
        if not (elicit and answered < 10 and isinstance(result, InputRequiredResult)):
            return result
        requests = result.input_requests or {}
        if not requests or any(
            not isinstance(req, ElicitRequest) for req in requests.values()
        ):
            return result
        answered += 1
        responses = {
            key: await elicit(req.params)
            for key, req in requests.items()
            if isinstance(req, ElicitRequest)
        }
        state = result.request_state


@dataclass(frozen=True)
class _Peer:
    link: Link
    name: str
    tools: type[Generated] | None
    annotations: Mapping[str, ToolAnnotations | Mapping[str, object]] | None

    @property
    def options(self) -> _Options:
        return self.link._options

    async def call_tool(
        self, name: str, arguments: dict[str, Any] | None = None
    ) -> CallToolResult:
        extensions = [FILES, TASKS] if "task" in self.marks(name) else [FILES]
        result = await self.call(name, arguments, extensions, STARTED)
        if isinstance(result, CreateTaskResult):
            return await self.finished(name, result.task_id)
        return self.succeeded(name, result)

    def succeeded(
        self, name: str, result: CallToolResult | InputRequiredResult
    ) -> CallToolResult:
        if isinstance(result, InputRequiredResult) or result.is_error:
            raise ToolCallError(self.name, name, result)
        return result

    async def finished(self, name: str, task_id: str) -> CallToolResult:
        """Wait for a task to end, and return its result. Cancelling this ends only the wait."""
        waits = Waits()
        while True:
            try:
                task = await self.task(
                    "tasks/get", TaskParams(task_id=task_id), DETAILED
                )
            except Exception as error:
                if not passing(error) or waits.count == _PATIENCE:
                    raise
                await waits.next()
                continue
            if result := self.ended(name, task):
                return result
            waits = Waits()
            await asyncio.sleep((task.poll_interval_ms or 1000) / 1000)

    def ended(self, name: str, task: DetailedTask) -> CallToolResult | None:
        """The result of a task that has completed, or None while it is running."""
        match task:
            case CompletedTask(result=result):
                self.check(name, self.succeeded(name, result))
                return result
            case InputRequiredTask(input_requests=asked):
                asks = InputRequiredResult(input_requests=asked)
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
        app = call.get("app")
        if app != self.name:
            raise ValueError(f"ToolCall targets app {app!r}, not {self.name!r}.")
        name = call.get("name")
        if not isinstance(name, str) or not name:
            raise ValueError("ToolCall requires a non-empty string 'name'.")
        carried = call.get("arguments")
        if not isinstance(carried, Mapping | None):
            raise TypeError("ToolCall 'arguments' must be a mapping.")
        return name, dict(carried or {})

    async def call(
        self,
        call: str | ToolCall[Any],
        arguments: Mapping[str, object] | None,
        extensions: Sequence[ClientExtension],
        decode: TypeAdapter[Reply],
        input_responses: InputResponses | None = None,
        request_state: str | None = None,
    ) -> Reply:
        name, sent = self._resolve(call, arguments)
        label, options = f"{self.name}.{name}", self.options
        if sent.get("since", "") is None and "now" in self.marks(name):
            del sent["since"]
        if self.annotations is not None and name not in self.annotations:
            raise ValueError(
                f"{label} is not in the contract that holon.apps was generated from."
            )
        hints = ToolAnnotations.model_validate((self.annotations or {}).get(name, {}))
        # https://modelcontextprotocol.io/specification/2026-07-28/schema#toolannotations
        unsaid = hints.read_only_hint is None and hints.destructive_hint is None
        if not hints.read_only_hint and not unsaid:
            effect: _Effect = (
                "write" if hints.destructive_hint is False else "destructive"
            )
            _check_call(effect, label)
        written = Written(sent)
        async with self._session(extensions) as client:
            if self.tools and (listed := definition(self.tools, name)):
                tool = Tool.model_validate(listed)
                client.session._absorb_tool_listing(
                    ListToolsResult(tools=[tool]), complete=True
                )
            result = await _send(
                client,
                label,
                name,
                written,
                options,
                decode,
                input_responses,
                request_state,
            )
        if isinstance(result, CallToolResult) and not result.is_error:
            self.check(name, result)
        return result

    def marks(self, name: str) -> Mapping[str, object]:
        """What the contract says of a function beside MCP's annotations: ``effect``, ``task``, ``now``."""
        annotations = (self.annotations or {}).get(name, {})
        if isinstance(annotations, ToolAnnotations):
            annotations = annotations.model_extra or {}
        marks = annotations.get("sh.holon/fn")
        return marks if isinstance(marks, Mapping) else {}

    def check(self, name: str, result: CallToolResult) -> None:
        if self.tools:
            output = f"structured output from {self.name}.{name}"
            validate(self.tools, name, result.structured_content, output)

    async def list_tools(self) -> list[Tool]:
        async with self._session([FILES]) as client:
            tools = [tool async for tool in _listed(client, self.options.meta)]
        return tools

    async def task(
        self,
        method: Literal["tasks/get", "tasks/update", "tasks/cancel"],
        params: TaskParams,
        decode: TypeAdapter[Reply] | type[Reply],
    ) -> Reply:
        params.meta = self.options.meta
        async with self._session([TASKS]) as client:
            reply = await client.session.send_request(
                TaskRequest(method=method, params=params), decode
            )
        return reply

    async def list_events(self) -> list[ListedEvent]:
        events: list[ListedEvent] = []
        cursor: str | None = None
        async with self._session([advertise(EVENTS)], through_holon=True) as client:
            for _ in range(1000):
                params = PaginatedRequestParams(cursor=cursor, _meta=self.options.meta)
                page = await client.session.send_request(
                    EventsListRequest(params=params), EventsPage
                )
                events += page.events
                if page.next_cursor is None:
                    return events
                cursor = page.next_cursor
        raise RuntimeError("events/list pagination exceeded page limit")

    @asynccontextmanager
    async def events(
        self, name: str, arguments: Mapping[str, object], cursor: str | None
    ) -> AsyncIterator[Frames]:
        """Open a stream of the event ``name`` after ``cursor``."""
        meta: dict[str, Any] = {
            **(self.options.meta or {}),
            PROTOCOL_VERSION_META_KEY: LATEST_PROTOCOL_VERSION,
            CLIENT_INFO_META_KEY: dict(self.link.identity),
            CLIENT_CAPABILITIES_META_KEY: {"extensions": {EVENTS: {}}},
        }
        propagate.inject(meta)
        sent = Written(arguments).alone(f"{self.name}.{name}")
        params = {"name": name, "arguments": sent, "_meta": meta}
        if cursor is not None:
            params["cursor"] = cursor
        headers = {
            MCP_PROTOCOL_VERSION_HEADER: LATEST_PROTOCOL_VERSION,
            MCP_METHOD_HEADER: STREAM,
            MCP_NAME_HEADER: encode_header_value(name),
        }
        request = JSONRPCRequest(jsonrpc="2.0", id=1, method=STREAM, params=params)
        # The MCP SDK's session drops notifications that arrive faster than they are read.
        with self._within(stream=True):
            async with (
                self._reach(through_holon=True) as transport,
                _plainly(transport) as (read, write),
                aclosing(frames_of(read)) as frames,
            ):
                metadata = ClientMessageMetadata(headers=headers)
                await write.send(SessionMessage(request, metadata))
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
        bindings, options = self.link.bindings, self.options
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
        endpoint = os.environ.get(prefix + "URL")
        if not endpoint:
            raise RuntimeError(
                f"Dependency {self.name} is unavailable ({prefix}URL). Set the endpoint or supply a binding."
            )
        token = os.environ.get(prefix + "TOKEN") or None
        if through_holon and (holon := os.environ.get("HOLON_APPS_URL")):
            # The token is for the app's own endpoint.
            endpoint, token = f"{holon.rstrip('/')}/{self.name}/mcp", None
        auth = _HolonAuth(options.override, token)
        return {
            "endpoint": endpoint,
            "http_client": partial(http_client, auth=auth),
        }

    def _within(self, stream: bool) -> AbstractContextManager[None]:
        """Ties what runs inside to the request it calls as the caller of, if it calls as one."""
        request = _request.get()
        if request is None or self.options.override or self.link.bindings is not None:
            return nullcontext()
        return request.carrying(stream=stream)

    @asynccontextmanager
    async def _reach(self, *, through_holon: bool) -> AsyncIterator[Transport]:
        binding = self._binding(through_holon=through_holon)
        refused: list[int] = []

        async def note(response: httpx2.Response) -> None:
            if response.status_code >= 400:
                refused.append(response.status_code)

        try:
            async with binding["http_client"]() as http:
                http.event_hooks["response"].append(note)
                yield streamable_http_client(
                    binding["endpoint"], http_client=http, max_sse_event_size=None
                )
        except MCPError as error:
            if refused and error.error.code == INTERNAL_ERROR:
                raise Rejected(error.error, refused[-1]) from None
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
        with self._within(stream):
            async with self._reach(through_holon=through_holon) as transport:
                client = Client(
                    transport,
                    client_info=Implementation(
                        name=identity["name"], version=identity["version"]
                    ),
                    mode=LATEST_PROTOCOL_VERSION,
                    read_timeout_seconds=self.options.timeout,
                    elicitation_callback=_declare_elicitation,
                    extensions=extensions,
                )
                async with _plainly(client):
                    yield client


@dataclass(frozen=True)
class _Tools:
    _peer: _Peer

    @overload
    async def call(
        self,
        call: ToolCall[CallToolResult],
        /,
        *,
        input_responses: InputResponses | None = None,
        request_state: str | None = None,
    ) -> ToolResult[object]: ...
    @overload
    async def call(
        self,
        call: ToolCall[Output],
        /,
        *,
        input_responses: InputResponses | None = None,
        request_state: str | None = None,
    ) -> ToolResult[Output]: ...
    @overload
    async def call(
        self,
        name: str,
        arguments: Mapping[str, object] | None = None,
        *,
        input_responses: InputResponses | None = None,
        request_state: str | None = None,
    ) -> CallToolResult | InputRequiredResult: ...
    async def call(
        self,
        name: str | ToolCall[Any],
        arguments: Mapping[str, object] | None = None,
        *,
        input_responses: InputResponses | None = None,
        request_state: str | None = None,
    ) -> object:
        """Call a tool by the server's own name, or run a prepared :class:`ToolCall`, and return the
        whole result, whether it succeeded, failed or needs input."""
        return await self._peer.call(
            name, arguments, [FILES], CALLED, input_responses, request_state
        )

    async def list(self) -> builtins.list[Tool]:
        """Return every tool the server lists now, from all of its pages."""
        return await self._peer.list_tools()


@dataclass(frozen=True)
class _Tasks:
    _peer: _Peer

    @overload
    async def start(
        self,
        call: ToolCall[CallToolResult],
        /,
        *,
        input_responses: InputResponses | None = None,
        request_state: str | None = None,
    ) -> ToolResult[object] | CreateTaskResult: ...
    @overload
    async def start(
        self,
        call: ToolCall[Output],
        /,
        *,
        input_responses: InputResponses | None = None,
        request_state: str | None = None,
    ) -> ToolResult[Output] | CreateTaskResult: ...
    @overload
    async def start(
        self,
        name: str,
        arguments: Mapping[str, object] | None = None,
        *,
        input_responses: InputResponses | None = None,
        request_state: str | None = None,
    ) -> CallToolResult | InputRequiredResult | CreateTaskResult: ...
    async def start(
        self,
        name: str | ToolCall[Any],
        arguments: Mapping[str, object] | None = None,
        *,
        input_responses: InputResponses | None = None,
        request_state: str | None = None,
    ) -> object:
        """Call a tool as ``tools.call`` does, and let the server answer with a task instead."""
        return await self._peer.call(
            name, arguments, [FILES, TASKS], STARTED, input_responses, request_state
        )

    async def get(self, task_id: str) -> DetailedTask:
        """Return the task's state, with its result, error or questions."""
        return await self._peer.task("tasks/get", TaskParams(task_id=task_id), DETAILED)

    async def update(self, task_id: str, input_responses: InputResponses) -> None:
        """Answer the questions of a task that needs input."""
        params = UpdateParams(task_id=task_id, input_responses=input_responses)
        await self._peer.task("tasks/update", params, EmptyResult)

    async def cancel(self, task_id: str) -> None:
        """Ask the server to cancel the task."""
        params = TaskParams(task_id=task_id)
        await self._peer.task("tasks/cancel", params, EmptyResult)


@dataclass(frozen=True)
class _Events:
    _peer: _Peer

    async def list(self) -> builtins.list[ListedEvent]:
        """Return every event the server offers, from all of its pages."""
        return await self._peer.list_events()

    async def subscribe(
        self,
        name: str,
        arguments: Mapping[str, object] | None = None,
        *,
        cursor: str | None = None,
    ) -> Subscription[Any]:
        """Subscribe to an event by the server's own name, after ``cursor`` or else from now."""
        opening = partial(self._peer.events, name, arguments or {})
        label, timeout = f"{self._peer.name}.{name}", self._peer.options.timeout
        return await subscribed(label, opening, cursor, None, timeout)


class _Client:
    def __init__(
        self, name: str, tools: type[Generated] | None, caller: Caller
    ) -> None:
        if tools is not None:
            tools.__init__(self, caller)
        self._name = name
        self._generated = tools


class App(_Client):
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
        annotations: Mapping[str, ToolAnnotations | Mapping[str, object]],
    ) -> None: ...
    def __init__(
        self,
        link: Link,
        name: str,
        tools: type[Generated] | None = None,
        annotations: Mapping[str, ToolAnnotations | Mapping[str, object]] | None = None,
    ) -> None:
        peer = _Peer(link, name, tools, annotations)
        _Client.__init__(self, name, tools, peer)
        self.tools = _Tools(peer)
        self.tasks = _Tasks(peer)
        self.events = _Events(peer)
        self._peer = peer

    if not TYPE_CHECKING:

        def __getattr__(self, name: str) -> NoReturn:
            app = object.__getattribute__(self, "_name")
            raise AttributeError(
                f"{app} has no method {name}. Call a tool by the server's own name "
                'with tools.call("<tool>", {...}).'
            )


@dataclass(frozen=True)
class _Uncalled:
    app: str

    async def call_tool(
        self, name: str, arguments: dict[str, Any] | None = None
    ) -> CallToolResult:
        raise TypeError(
            f"{self.app}.{name} is this app's own: call the function itself, or prepare it."
        )


class Own(_Client):
    """The application's own tools, as ``apps.<own>``. They can be passed to :func:`prepare`, not called.

    Args:
        name: The application's own name.
        tools: The generated class of its tools.
    """

    def __init__(self, name: str, tools: type[Generated]) -> None:
        _Client.__init__(self, name, tools, _Uncalled(name))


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
        elicit: Callable[[ElicitRequestParams], Awaitable[ElicitResult]] | None = None,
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
            meta=now.meta if meta is None else cast(RequestParamsMeta, meta),
            elicit=elicit or now.elicit,
        )
        return type(self)(replace(self._link, _options=options))


def _generated_method(
    function: Any, use: str
) -> tuple[_Client, type[Generated], Callable[..., Coroutine[Any, Any, Any]]]:
    client: Any = getattr(function, "__self__", None)
    method: Any = getattr(function, "__func__", function)
    generated = client._generated if isinstance(client, _Client) else None
    if generated is None or method not in vars(generated).values():
        given = getattr(function, "__qualname__", function)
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
class _Answer:
    result: CallToolResult

    async def call_tool(
        self, name: str, arguments: dict[str, Any] | None = None
    ) -> CallToolResult:
        return self.result


@dataclass(frozen=True)
class _Remote(Generic[Output]):
    """A function of another app, and the arguments to call it with."""

    peer: _Peer
    generated: type[Generated]
    method: Callable[..., Coroutine[Any, Any, Output]]
    name: str
    arguments: dict[str, Any]

    @classmethod
    def of(
        cls,
        use: str,
        function: Callable[..., Coroutine[Any, Any, Output]],
        /,
        *args: Any,
        **arguments: Any,
    ) -> _Remote[Output]:
        client, generated, method = _generated_method(
            function, f"{use}(apps.<app>.<function>, ...)"
        )
        name, sent = named(generated, method, *args, **arguments)
        if not isinstance(client, App):
            raise TypeError(
                f"{client._name}.{name} is this app's own: {use} takes a function of another app."
            )
        return cls(client._peer, generated, method, name, sent)

    @property
    def app(self) -> str:
        return self.peer.name

    @property
    def label(self) -> str:
        return f"{self.app}.{self.name}"

    def needs(self, declared: bool, how: str) -> None:
        if not declared:
            raise TypeError(
                f"{self.label} is not declared with {how} in the contract that holon.apps was generated from."
            )

    async def decode(self, result: CallToolResult) -> Output:
        """What calling the function returns when it is answered with ``result``."""
        return await self.method(self.generated(_Answer(result)))

    def check_row(self, row: object) -> None:
        validate(self.generated, self.name, row, f"event from {self.label}", row=True)


@dataclass(frozen=True)
class Done(Generic[Output]):
    """The task has finished, and ``value`` is what it came to."""

    value: Output


@dataclass(frozen=True)
class Task(Generic[Output]):
    """A task that another app's function started, from :func:`start` or :func:`task`.

    The work goes on without this object. ``id`` is safe to store, and :func:`task` makes another from it.

    ``result`` and ``status`` raise :class:`ToolCallError` for a task that failed, :class:`TaskCancelled`
    for one that was cancelled, and ``MCPError`` for one that the app does not know.
    """

    id: str
    _remote: _Remote[Output] = field(repr=False, compare=False)

    async def result(self) -> Output:
        """Wait for the task to end, and return what it came to. Cancelling this ends only the wait."""
        remote = self._remote
        return await remote.decode(await remote.peer.finished(remote.name, self.id))

    async def status(self) -> Done[Output] | Working:
        """Ask once how the task is."""
        peer = self._remote.peer
        task = await peer.task("tasks/get", TaskParams(task_id=self.id), DETAILED)
        result = peer.ended(self._remote.name, task)
        if result is None:
            return Working(task.status_message)
        return Done(await self._remote.decode(result))

    async def cancel(self) -> None:
        """Ask the app to stop the work. It may end otherwise all the same."""
        params = TaskParams(task_id=self.id)
        await self._remote.peer.task("tasks/cancel", params, EmptyResult)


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
    remote = _Remote.of("start", function, *args, **arguments)
    remote.needs("task" in remote.peer.marks(remote.name), "task")
    started = await remote.peer.call(
        remote.name, remote.arguments, [FILES, TASKS], STARTED
    )
    if isinstance(started, CreateTaskResult):
        return Task(started.task_id, remote)
    remote.peer.succeeded(remote.name, started)
    raise RuntimeError(f"{remote.label} ran, but not as a task.")


def task(
    function: Callable[Concatenate[TaskMark, ...], Coroutine[Any, Any, Output]],
    task_id: str,
    /,
) -> Task[Output]:
    """Return the task that :func:`start` started, from its ``id`` and the function it runs. This asks nothing."""
    return Task(task_id, _Remote.of("task", function))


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
    remote = _Remote.of("watch", function, *args, **arguments)
    remote.needs(remote.peer.marks(remote.name).get("effect") == "read", "app.fn.read")
    sent = repeatable(remote.arguments)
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
    remote = _Remote.of("subscribe", function, *args, **arguments)
    remote.needs("now" in remote.peer.marks(remote.name), "now")
    cursor = remote.arguments.pop("since", None)
    opening = partial(remote.peer.events, remote.name, remote.arguments)
    timeout = remote.peer.options.timeout
    return await subscribed(remote.label, opening, cursor, remote.check_row, timeout)
