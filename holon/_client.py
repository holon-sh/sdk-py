"""Runtime client primitives used by generated ``holon.apps`` modules."""

from __future__ import annotations

import asyncio
import builtins
import os
import re
import time
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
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
    Generic,
    Literal,
    Never,
    NoReturn,
    NotRequired,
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

import holon._context as _holon_context
from holon import _errors, _events, _tasks
from holon._context import (
    _RANK,
    _check_call,
    _Effect,
    _refuse,
    _request,
)
from holon._errors import ToolCallError, error_text
from holon._events import Event, ListedEvent, Subscription
from holon._files import FILES, Prepared, Written, extract_files, repeatable
from holon._generated import (
    RESERVED,
    definition,
    methods,
    validate,
    validate_schema,
)
from holon._tasks import (
    Cancelled,
    CancelledTask,
    Completed,
    CompletedTask,
    CreateTaskResult,
    DetailedTask,
    Failed,
    FailedTask,
    InputRequiredTask,
    TaskState,
    Working,
    WorkingTask,
)
from holon._uploads import Transfers, upload_request
from holon._watch import CHANGES, WatchStream

__all__ = [
    "App",
    "Apps",
    "Binding",
    "CancelledTask",
    "CompletedTask",
    "CreateTaskResult",
    "DetailedTask",
    "Event",
    "FailedTask",
    "InputRequiredTask",
    "Link",
    "ListedEvent",
    "Own",
    "Subscription",
    "Task",
    "ToolCall",
    "ToolCallError",
    "ToolResult",
    "Unread",
    "WatchStream",
    "WorkingTask",
]

Output = TypeVar("Output")
Output_co = TypeVar("Output_co", covariant=True, default=object)
_Structured = TypeVar("_Structured", bound=Mapping[str, object])
Reply = TypeVar("Reply", bound=types.Result)
Opened = TypeVar("Opened")
Page = TypeVar("Page", bound=types.PaginatedResult)
Item = TypeVar("Item")
Extra = TypeVar("Extra")

_Identity: TypeAlias = tuple[str, str | None] | Literal["app"]
_Annotations: TypeAlias = Mapping[str, types.ToolAnnotations | Mapping[str, object]]
_EventsInput: TypeAlias = (
    Mapping[str, Mapping[str, Any]] | Sequence[Mapping[str, Any]]
)
Elicit: TypeAlias = Callable[[types.ElicitRequestParams], Awaitable[types.ElicitResult]]

_PATIENCE = 10
"""How many times in a row an app may fail to answer about a task before that is raised."""


class Binding(TypedDict):
    """Connection settings for an MCP dependency."""

    endpoint: str
    http_client: NotRequired[Callable[[], httpx2.AsyncClient]]
    file_origins: NotRequired[Sequence[str]]
    """The only origins whose URLs get a file. Any public https origin does if this is not given.

    https://github.com/modelcontextprotocol/experimental-ext-file-uploads/blob/main/specification/draft/file-uploads.md#server-directed-requests
    """


class CompleteResult(Protocol[Output_co]):
    """Successful tool result with contract-typed structured content."""

    @property
    def result_type(self) -> Literal["complete"]: ...
    @property
    def is_error(self) -> Literal[False]: ...
    @property
    def structured_content(self) -> Output_co: ...
    @property
    def content(self) -> list[types.ContentBlock]: ...
    @property
    def meta(self) -> dict[str, object] | None: ...


class ErrorResult(Protocol):
    """Completed tool result reporting an application error."""

    @property
    def result_type(self) -> Literal["complete"]: ...
    @property
    def is_error(self) -> Literal[True]: ...
    @property
    def structured_content(self) -> object: ...
    @property
    def content(self) -> list[types.ContentBlock]: ...
    @property
    def meta(self) -> dict[str, object] | None: ...


ToolResult: TypeAlias = CompleteResult[Output_co] | ErrorResult | types.InputRequiredResult


class ToolCall(dict[str, object], Generic[Output_co]):
    """A tool call as data, ``{"app", "name", "arguments"}``, from ``.prepare(...)``."""


@dataclass(frozen=True)
class _Options:
    override: _Identity | None = None
    timeout: float | None = None
    meta: types.RequestParamsMeta | None = None
    elicit: Elicit | None = None


@dataclass(frozen=True)
class Link:
    """Who a set of apps calls as, and how it connects."""

    identity: Mapping[str, str]
    bindings: Mapping[str, Binding] | None = None
    _options: _Options = field(default=_Options(), kw_only=True)

    def act_as(self, subject: str, actor: str | None = None) -> Link:
        """Return a link calling on behalf of ``subject`` (RFC 8693)."""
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
        self._override, self._token = override, token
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
        elif self._override is None and (context_token := self._context_token()):
            request.headers["Txn-Token"] = context_token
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


def _error_result(message: str) -> types.CallToolResult:
    return types.CallToolResult(
        content=[types.TextContent(type="text", text=message)],
        is_error=True,
    )


def _unknown(label: str, reason: object) -> ToolError:
    """https://github.com/modelcontextprotocol/experimental-ext-file-uploads/blob/main/specification/draft/file-uploads.md#repeated-retries"""
    return ToolError(
        f"{label} may have run: its files were uploaded, but then the call failed: {reason}"
    )


@dataclass(frozen=True)
class _Peer:
    link: Link
    name: str
    tools: type[Any] | None
    annotations: _Annotations | None

    async def call_tool(
        self, name: str, arguments: dict[str, Any] | None = None
    ) -> types.CallToolResult:
        extensions = [FILES, _tasks.TASKS] if self.marks(name).get("task") else [FILES]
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

    def task_state(
        self, name: str, task: DetailedTask
    ) -> TaskState[types.CallToolResult]:
        match task:
            case WorkingTask(status_message=message):
                return Working(message)
            case CompletedTask(result=result):
                if result.is_error:
                    return Failed(error_text(self.name, name, result))
                self.check(name, result)
                return Completed(result)
            case FailedTask(error=error):
                return Failed(error.message)
            case CancelledTask():
                return Cancelled()
            case InputRequiredTask(input_requests=asked):
                raise ToolCallError(
                    self.name, name, types.InputRequiredResult(input_requests=asked)
                )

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
            match self.task_state(name, task):
                case Completed(value=result):
                    return result
                case Failed(message=message):
                    result = (
                        task.result
                        if isinstance(task, CompletedTask)
                        else _error_result(message)
                    )
                    raise ToolCallError(self.name, name, result)
                case Cancelled():
                    raise ToolCallError(
                        self.name, name, _error_result(f"{self.name}.{name} was cancelled.")
                    )
            waits = _errors.Waits()
            await asyncio.sleep((task.poll_interval_ms or 1000) / 1000)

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
        answered_by: list[httpx2.Request],
    ) -> Reply:
        options, label = self.link._options, f"{self.name}.{name}"
        answered, refreshed, uploaded = 0, False, False
        prepared: Prepared | None = None
        while True:
            try:
                if prepared is None or not prepared.ready:
                    prepared = await written.prepared(client, label)
                params = types.CallToolRequestParams(
                    name=name,
                    arguments=prepared.arguments,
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
                if uploaded:
                    raise _unknown(label, error) from error
                raise
            except Exception as error:
                if uploaded:
                    raise _unknown(label, error) from error
                raise
            if (targets := upload_request(result)) is not None:
                assert isinstance(result, types.InputRequiredResult)
                if uploaded:
                    raise _unknown(label, "the app asked for its files a second time")
                if result.input_requests is not None or result.request_state is None:
                    raise ToolError(
                        f"{label} did not run: the app asked for its files in a way that MCP does not allow"
                    )
                await self._transfers(label, answered_by[-1]).send(
                    targets, prepared.owed
                )
                uploaded, responses, state = True, None, result.request_state
                continue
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

    def _transfers(self, label: str, answered: httpx2.Request) -> Transfers:
        """https://github.com/modelcontextprotocol/experimental-ext-file-uploads/blob/main/specification/draft/file-uploads.md#resolving-path"""
        binding = self._binding()
        return Transfers(
            label,
            answered.url,
            answered.headers.get("authorization"),
            binding["http_client"],
            binding.get("file_origins"),
        )

    def effect_of(self, name: str) -> _Effect | None:
        if (effect := self.marks(name).get("effect")) in _RANK:
            return effect
        hints = types.ToolAnnotations.model_validate(
            (self.annotations or {}).get(name, {})
        )
        # https://modelcontextprotocol.io/specification/2026-07-28/schema#toolannotations
        if hints.read_only_hint:
            return "read"
        if hints.read_only_hint is not None or hints.destructive_hint is not None:
            return "write" if hints.destructive_hint is False else "destructive"
        return None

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
        if self.annotations is not None and name not in self.annotations:
            raise ValueError(
                f"{label} is not in the contract that holon.apps was generated from."
            )
        if (effect := self.effect_of(name)) not in (None, "read"):
            _check_call(effect, label)
        written = Written(sent)
        answered_by: list[httpx2.Request] = []
        async with self._session(extensions, answered_by=answered_by) as client:
            if self.tools and (listed := definition(self.tools, name)):
                client.session._absorb_tool_listing(
                    types.ListToolsResult(tools=[types.Tool.model_validate(listed)]),
                    complete=True,
                )
            result = await self._send(
                client,
                name,
                written,
                decode,
                input_responses,
                request_state,
                answered_by,
            )
        if isinstance(result, types.CallToolResult) and not result.is_error:
            self.check(name, result)
        return result

    def marks(self, name: str) -> Mapping[str, object]:
        """What the contract says of a function beside MCP's annotations: ``effect``, ``output``, ``task``."""
        annotations = (self.annotations or {}).get(name, {})
        if isinstance(annotations, types.ToolAnnotations):
            annotations = annotations.model_extra or {}
        marks = annotations.get("sh.holon/fn")
        return marks if isinstance(marks, Mapping) else {}

    def check(self, name: str, result: types.CallToolResult) -> None:
        if self.marks(name).get("output") == "void" and result.structured_content is None:
            return
        if self.tools:
            validate(
                self.tools,
                name,
                result.structured_content,
                f"structured output from {self.name}.{name}",
            )

    def decode(
        self, name: str, result: types.CallToolResult, output: str | None
    ) -> Any:
        content = result.structured_content
        match output:
            case "void":
                return None
            case "file":
                [file] = extract_files(result)
                return file
            case "value":
                if isinstance(content, Mapping) and "result" in content:
                    return content["result"]
                raise ValueError(f"{self.name}.{name} returned no structured value.")
            case "text":
                if isinstance(content, Mapping) and "result" in content:
                    return content["result"]
                return "\n".join(
                    p.text for p in result.content if isinstance(p, types.TextContent)
                )
            case "object":
                if content is None:
                    raise ValueError(f"{self.name}.{name} returned no structured content.")
                return content
            case _:
                if self.tools and (definition(self.tools, name) or {}).get(
                    "outputSchema"
                ):
                    return content
                return result

    def _cancel_effect(self, task_id: str, tool_name: str | None) -> _Effect:
        own = self.effect_of(tool_name) if tool_name else None
        prefix, sep, rest = task_id.partition(":")
        if sep and prefix != tool_name:
            encoded = self.effect_of(prefix)
            if encoded is not None:
                return encoded if own is None or _RANK[encoded] > _RANK[own] else own
            began, has_raw, raw = rest.partition(":")
            if has_raw and raw and began.isdigit() and len(began) >= 13:
                return "destructive"
        return own or "destructive"

    async def task(
        self,
        method: Literal["tasks/get", "tasks/update", "tasks/cancel"],
        params: _tasks.TaskParams,
        decode: TypeAdapter[Reply] | type[Reply],
        *,
        tool_name: str | None = None,
    ) -> Reply:
        if method == "tasks/cancel":
            _check_call(
                self._cancel_effect(params.task_id, tool_name),
                f"{self.name}.{method}",
            )
        params.meta = self.link._options.meta
        async with self._session([_tasks.TASKS]) as client:
            return await client.session.send_request(
                _tasks.TaskRequest(method=method, params=params), decode
            )

    async def event_poll(
        self,
        name: str,
        arguments: Mapping[str, object],
        cursor: str | None = None,
    ) -> _events.PolledEvents:
        clean = Written(arguments).alone(f"{self.name}.{name}")
        params = _events.PollParams(
            name=name, arguments=clean, cursor=cursor, _meta=self.link._options.meta
        )
        async with self._session([advertise(_events.EVENTS)]) as client:
            return await client.session.send_request(
                _events.PollRequest(params=params), _events.PolledEvents
            )

    async def event_now(self, name: str, arguments: Mapping[str, object]) -> str:
        try:
            return (await self.event_poll(name, arguments, cursor=None)).cursor
        except MCPError as error:
            if error.error.code != types.METHOD_NOT_FOUND:
                raise
        label = f"{self.name}.{name}"
        clean = Written(arguments).alone(label)
        return await _events.initial_cursor(
            label,
            partial(self.events, name, clean),
            self.link._options.timeout,
        )

    def subscribe_event(
        self,
        name: str,
        arguments: Mapping[str, object],
        cursor: str | None,
        payload_schema: Mapping[str, Any] | None = None,
    ) -> Subscription[Any]:
        label = f"{self.name}.{name}"
        clean = Written(arguments).alone(label)
        check = (
            (lambda row: validate_schema(payload_schema, row, f"event from {label}"))
            if payload_schema is not None
            else None
        )
        return Subscription[Any](
            label,
            partial(self.events, name, clean),
            partial(self.event_poll, name, clean),
            self.changes,
            cursor,
            check,
            self.link._options.timeout,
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
        self,
        *,
        stream: bool = False,
        through_holon: bool = False,
        answered_by: list[httpx2.Request] | None = None,
    ) -> AsyncIterator[Transport]:
        binding = self._binding(through_holon=through_holon)
        link = self.link
        own = link._options.override or link.bindings is not None
        req = None if own else _request.get()
        refused: list[int] = []

        async def note(response: httpx2.Response) -> None:
            if response.status_code >= 400:
                refused.append(response.status_code)
            elif answered_by is not None and response.is_success:
                answered_by[:] = [response.request]

        with req.carrying(stream=stream) if req else nullcontext():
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
        answered_by: list[httpx2.Request] | None = None,
    ) -> AsyncIterator[Client]:
        identity = self.link.identity
        async with self._reach(
            stream=stream, through_holon=through_holon, answered_by=answered_by
        ) as transport:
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


class Task(Generic[Output]):
    """A task started on another app, from ``<tool>.start(...)`` or ``<tool>.task(id)``."""

    def __init__(
        self,
        peer: _Peer,
        name: str,
        task_id: str,
        decode: Callable[[types.CallToolResult], Output],
    ) -> None:
        self.id = task_id
        self._peer, self._name, self._decode = peer, name, decode

    async def status(self) -> TaskState[Output]:
        """Ask once how the task is."""
        state = self._peer.task_state(
            self._name, await _Tasks(self._peer).get(self.id)
        )
        return (
            Completed(self._decode(state.value))
            if isinstance(state, Completed)
            else state
        )

    async def result(self) -> Output:
        """Wait for the task to end, and return what it came to. Cancelling this ends only the wait."""
        return self._decode(await self._peer.finished(self._name, self.id))

    async def cancel(self) -> None:
        """Ask the app to stop the work. It may end otherwise all the same."""
        await self._peer.task(
            "tasks/cancel",
            _tasks.TaskParams(task_id=self.id),
            types.EmptyResult,
            tool_name=self._name,
        )


@dataclass(frozen=True)
class _Tool:
    _peer: _Peer
    _name: str
    _output: str | None

    def _decode(self, result: types.CallToolResult) -> Any:
        return self._peer.decode(self._name, result, self._output)

    async def __call__(self, /, **arguments: Any) -> Any:
        return self._decode(await self._peer.call_tool(self._name, arguments))

    def prepare(self, /, **arguments: Any) -> ToolCall[Any]:
        return ToolCall(app=self._peer.name, name=self._name, arguments=arguments)


@dataclass(frozen=True)
class _ReadTool(_Tool):
    def watch(self, /, **arguments: Any) -> WatchStream[Any]:
        sent = repeatable(arguments)
        return WatchStream(
            lambda: self._peer.call_tool(self._name, sent),
            self._peer.changes,
            self._decode,
        )


@dataclass(frozen=True)
class _TaskTool(_Tool):
    async def start(self, /, **arguments: Any) -> Task[Any]:
        started = await self._peer.call(
            self._name, arguments, [FILES, _tasks.TASKS], _tasks.STARTED
        )
        if isinstance(started, CreateTaskResult):
            return Task(self._peer, self._name, started.task_id, self._decode)
        self._peer.succeeded(self._name, started)
        raise RuntimeError(f"{self._peer.name}.{self._name} ran, but not as a task.")

    def task(self, id: str, /) -> Task[Any]:
        return Task(self._peer, self._name, id, self._decode)


@dataclass(frozen=True)
class _OwnTool:
    _app: str
    _name: str

    async def __call__(self, /, **arguments: Any) -> NoReturn:
        raise TypeError(
            f"{self._app}.{self._name} is this app's own: "
            "call the function itself, or prepare it."
        )

    def prepare(self, /, **arguments: Any) -> ToolCall[Any]:
        return ToolCall(app=self._app, name=self._name, arguments=arguments)


@dataclass(frozen=True)
class _EventTool:
    _peer: _Peer
    _name: str
    _payload_schema: Mapping[str, Any] | None = None

    async def now(self, /, **arguments: Any) -> str:
        return await self._peer.event_now(self._name, arguments)

    def subscribe(self, /, *cursor: str, **arguments: Any) -> Subscription[Any]:
        if len(cursor) > 1:
            raise TypeError(
                f"subscribe() takes at most 1 positional argument ({len(cursor)} given)"
            )
        resume = cursor[0] if cursor else arguments.pop("since", None)
        if not isinstance(resume, str):
            raise TypeError(
                "subscribe() requires 'since', a cursor string from now() or an event."
            )
        return self._peer.subscribe_event(
            self._name, arguments, resume or "start", self._payload_schema
        )


class _ToolAndEvent:
    """Combines a tool descriptor and an event descriptor that share a Python attribute name."""

    def __init__(self, tool: _Tool, event: _EventTool) -> None:
        self._tool, self._event = tool, event
        self.now, self.subscribe = event.now, event.subscribe

    async def __call__(self, /, **arguments: Any) -> Any:
        return await self._tool(**arguments)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._tool, name)


@dataclass(frozen=True)
class _Invoke(Generic[Extra]):
    """Calls a tool by the server's own name, or a prepared :class:`ToolCall`, and returns the whole result."""

    _peer: _Peer
    _extensions: tuple[ClientExtension, ...]
    _decode: TypeAdapter[Any]

    @overload
    async def __call__(
        self,
        call: ToolCall[_Structured],
        /,
        *,
        input_responses: types.InputResponses | None = None,
        request_state: str | None = None,
    ) -> ToolResult[_Structured] | Extra: ...
    @overload
    async def __call__(
        self,
        call: ToolCall[Any],
        /,
        *,
        input_responses: types.InputResponses | None = None,
        request_state: str | None = None,
    ) -> ToolResult[dict[str, Any] | None] | Extra: ...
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

    async def get(self, task_id: str) -> DetailedTask:
        return await self._peer.task(
            "tasks/get", _tasks.TaskParams(task_id=task_id), _tasks.DETAILED
        )

    async def update(self, task_id: str, input_responses: types.InputResponses) -> None:
        params = _tasks.UpdateParams(task_id=task_id, input_responses=input_responses)
        await self._peer.task("tasks/update", params, types.EmptyResult)

    async def cancel(self, task_id: str) -> None:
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

    async def now(
        self, name: str, arguments: Mapping[str, object] | None = None
    ) -> str:
        """Return the current cursor for event ``name``."""
        return await self._peer.event_now(name, arguments or {})

    def subscribe(
        self,
        name: str,
        arguments: Mapping[str, object] | None = None,
        *,
        cursor: str | None = None,
    ) -> Subscription[Any]:
        """Subscribe to an event by the server's own name, after ``cursor`` or else from now."""
        return self._peer.subscribe_event(name, arguments or {}, cursor)


def _event_attr(name: str) -> str:
    return re.sub(r"[^0-9A-Za-z_]", "_", name)


class App:
    """A dependency, as ``apps.<name>``: callable tool and event descriptors beside MCP's own nouns."""

    @overload
    def __init__(self, link: Link, name: str) -> None: ...
    @overload
    def __init__(
        self,
        link: Link,
        name: str,
        tools: type[Any] | None,
        annotations: _Annotations | None,
        events: _EventsInput | None = None,
    ) -> None: ...
    def __init__(
        self,
        link: Link,
        name: str,
        tools: type[Any] | None = None,
        annotations: _Annotations | None = None,
        events: _EventsInput | None = None,
    ) -> None:
        peer = _Peer(link, name, tools, annotations)
        if tools is not None:
            for wire_name, attr in methods(tools).items():
                marks = peer.marks(wire_name)
                output = marks.get("output")
                kind = output if isinstance(output, str) else None
                cls = (
                    _TaskTool
                    if marks.get("task")
                    else (_ReadTool if marks.get("effect") == "read" else _Tool)
                )
                setattr(self, attr, cls(peer, wire_name, kind))
        event_pairs = (
            events.items()
            if isinstance(events, Mapping)
            else ((str(item["name"]), item) for item in (events or ()))
        )
        for key, spec in event_pairs:
            if (attr := _event_attr(key)) in RESERVED:
                continue
            wire_name = str(spec.get("name") or key)
            payload = spec.get("payloadSchema")
            event_tool = _EventTool(
                peer,
                wire_name,
                payload if isinstance(payload, Mapping) else None,
            )
            existing = self.__dict__.get(attr)
            if isinstance(existing, _Tool):
                setattr(self, attr, _ToolAndEvent(existing, event_tool))
            elif isinstance(existing, _ToolAndEvent):
                if existing._event._name != attr:
                    setattr(self, attr, _ToolAndEvent(existing._tool, event_tool))
            elif not (isinstance(existing, _EventTool) and existing._name == attr):
                setattr(self, attr, event_tool)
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
    """The application's own tools, as ``apps.<own>``. They support ``.prepare(...)``, not direct calls."""

    def __init__(self, name: str, tools: type[Any]) -> None:
        for wire_name, attr in methods(tools).items():
            setattr(self, attr, _OwnTool(name, wire_name))
        self._name, self._generated = name, tools


class Unread:
    """Stands in for the application's own tools until their contract is read."""

    def __getattr__(self, name: str) -> Any:
        return self

    def __call__(self, /, *arguments: object, **named: object) -> Any:
        return self

    def prepare(self, /, *arguments: object, **named: object) -> ToolCall[Any]:
        return ToolCall()


class Apps:
    """The apps a project calls. ``holon.apps`` declares one attribute for each."""

    def __init__(self, link: Link) -> None:
        self._link = link

    def using(
        self,
        *,
        timeout: float | None = None,
        meta: Mapping[str, object] | None = None,
        elicit: Elicit | None = None,
    ) -> Self:
        """Return the same apps with these options on every call. An option left out stays as it is."""
        now = self._link._options
        options = replace(
            now,
            timeout=now.timeout if timeout is None else timeout,
            meta=now.meta if meta is None else cast(types.RequestParamsMeta, meta),
            elicit=elicit or now.elicit,
        )
        return type(self)(replace(self._link, _options=options))
