from __future__ import annotations

import os
import time
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Generator,
    Mapping,
    Sequence,
)
from contextlib import asynccontextmanager
from dataclasses import dataclass
from functools import partial
from typing import (
    Any,
    Generic,
    Literal,
    NotRequired,
    Protocol,
    TypeAlias,
    TypedDict,
    TypeVar,
    overload,
)

import anyio
import httpx2
from mcp import Client
from mcp.client import Transport
from mcp.client.extension import ClientExtension
from mcp.client.session import ClientRequestContext
from mcp.client.streamable_http import streamable_http_client
from mcp.server.mcpserver.exceptions import ToolError
from mcp.shared.exceptions import MCPError
from mcp.types import (
    HEADER_MISMATCH,
    LATEST_PROTOCOL_VERSION,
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
    ListToolsResult,
    PaginatedRequestParams,
    RequestParamsMeta,
    Result,
    TextContent,
    Tool,
    ToolAnnotations,
)
from pydantic import TypeAdapter

import holon.context as _holon_context
from holon._generated import (
    Arguments,
    Caller,
    Generated,
    Method,
    Output,
    definition,
    definitions,
    named,
    validate,
)
from holon._tasks import (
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
    WorkingTask,
)
from holon.context import _check_call, _Effect, _request
from holon.ext.files._client import (
    FILES,
    OutcomeUnknownError,
    Transfers,
    holds_file,
    remember,
)
from holon.ext.files._wire import CALL_RESULT, UploadRequiredResult

__all__ = [
    "App",
    "Binding",
    "CallOptions",
    "CancelledTask",
    "CompletedTask",
    "CreateTaskResult",
    "DetailedTask",
    "FailedTask",
    "InputRequiredTask",
    "Own",
    "ToolCall",
    "ToolCallError",
    "ToolResult",
    "WorkingTask",
]

Tools = TypeVar("Tools", bound=Generated)
Reply = TypeVar("Reply", bound=Result)


class Binding(TypedDict):
    """Connection settings for an MCP dependency.

    Attributes:
        endpoint: Streamable HTTP MCP URL.
        http_client: Returns a new ``httpx2.AsyncClient`` for each call, e.g. to authenticate.
        file_origins: The only origins file transfers may use. Any public https origin when unset.
    """

    endpoint: str
    http_client: NotRequired[Callable[[], httpx2.AsyncClient]]
    file_origins: NotRequired[Sequence[str]]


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


class CallOptions(TypedDict, total=False):
    """Options for one call: ``using(options)``, or passed positionally before the tool's arguments."""

    timeout: float | None
    input_responses: InputResponses | None
    request_state: str | None
    meta: RequestParamsMeta | None
    elicit: Callable[[ElicitRequestParams], Awaitable[ElicitResult]]


class ToolCall(dict[str, object]):
    """A tool call as data, ``{"app", "name", "arguments"}``, from ``apps.<app>.prepare``.

    It never runs here: pass it in another tool call's arguments, and the receiving app runs it
    through ``App.call_tool`` or ``App.start_task``.
    """


class ToolCallError(ToolError, RuntimeError):
    """Raised by ``tools.<name>`` when a tool fails or needs input.

    A failure's message is its text, when it has some.

    Subclasses ``mcp.server.mcpserver.exceptions.ToolError`` so uncaught peer errors inside
    an ``MCPServer`` tool surface their detail to callers instead of a generic failure.

    Attributes:
        app: The app that was called.
        tool: The tool that was called.
        result: The error or input-required result.
    """

    def __init__(
        self, app: str, tool: str, result: CallToolResult | InputRequiredResult
    ) -> None:
        self.app = app
        self.tool = tool
        self.result = result
        if isinstance(result, InputRequiredResult):
            message = f"{app}.{tool}: additional input required"
            asked = " ".join(
                f"{request.params.message} {getattr(request.params, 'url', '')}".strip()
                for request in (result.input_requests or {}).values()
                if isinstance(request, ElicitRequest)
            )
            if asked:
                message = f"{message}: {asked}"
        else:
            text = "\n".join(
                part.text for part in result.content if isinstance(part, TextContent)
            )
            message = text if text.strip() else f"{app}.{tool}: tool failed"
        super().__init__(message)


@dataclass(frozen=True)
class _UserIdentity:
    subject: str
    actor: str | None = None


@dataclass(frozen=True)
class _AppIdentity:
    pass


_Identity: TypeAlias = _UserIdentity | _AppIdentity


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
                    raise RuntimeError(
                        "The active request's caller context has expired; long-running work must call dependencies with act_as(...) or as_app()."
                    )
                request.headers["X-Holon-Context"] = current.token
        yield request


async def _declare_elicitation(
    context: ClientRequestContext, params: ElicitRequestParams
) -> ElicitResult:
    return ElicitResult(action="decline")


async def _find_tool(client: Client, name: str, timeout: float | None) -> Tool | None:
    cursor: str | None = None
    seen: set[str] = set()
    with anyio.fail_after(timeout):
        for _ in range(1000):
            params = (
                PaginatedRequestParams(cursor=cursor) if cursor is not None else None
            )
            page = await client.session.list_tools(params=params)
            for item in page.tools:
                if item.name == name:
                    return item
            if page.next_cursor is None:
                return None
            if page.next_cursor in seen:
                raise RuntimeError(
                    f"tools/list pagination repeated cursor {page.next_cursor!r}"
                )
            seen.add(page.next_cursor)
            cursor = page.next_cursor
        raise RuntimeError("tools/list pagination exceeded page limit")


async def _send(
    client: Client,
    name: str,
    arguments: dict[str, Any],
    options: CallOptions,
    transfers: Transfers,
    decode: TypeAdapter[UploadRequiredResult | Reply],
) -> Reply:
    elicit = options.get("elicit")
    responses, state = options.get("input_responses"), options.get("request_state")
    answered = 0
    refreshed = False
    while True:
        try:
            result = await client.session.send_request(
                CallToolRequest(
                    params=CallToolRequestParams(
                        name=name,
                        arguments=arguments,
                        input_responses=responses,
                        request_state=state,
                        _meta=options.get("meta"),
                    )
                ),
                decode,
                request_read_timeout_seconds=options.get("timeout"),
            )
        except Exception as error:
            if (
                isinstance(error, MCPError)
                and error.error.code == HEADER_MISMATCH
                and not refreshed
                and not transfers.uploaded
            ):
                refreshed = True
                await _find_tool(client, name, options.get("timeout"))
                continue
            if transfers.uploaded:
                raise OutcomeUnknownError(
                    f"{transfers.label}: the outcome is unknown; the call failed after its files were sent"
                ) from error
            raise
        if isinstance(result, UploadRequiredResult):
            responses, state = None, await transfers.send(result)
            continue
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
        if result.request_state is None:
            await transfers.finish_deferred(client, timeout=options.get("timeout"))
        state = result.request_state


class Own(Generic[Tools]):
    """The application's own tools, as ``apps.<own>``. They can only be prepared.

    Args:
        name: The application's own name.
        tools: The generated class of its tools. Refer to a tool as ``apps.<own>.Tools.<tool>``.
    """

    def __init__(self, name: str, tools: type[Tools]) -> None:
        self.Tools = tools
        self._name = name

    def prepare(
        self,
        tool: Method[Tools, Arguments, object],
        /,
        *args: Arguments.args,
        **kwargs: Arguments.kwargs,
    ) -> ToolCall:
        """Return the call as a :class:`ToolCall` instead of running it."""
        name, arguments = named(self.Tools, tool, *args, **kwargs)
        return ToolCall(app=self._name, name=name, arguments=arguments)


class _DynamicTools:
    def __init__(self, caller: Caller) -> None:
        pass


class App(Own[Tools], Generic[Tools]):
    """A dependency, as ``apps.<name>``.

    ``tools.<tool>`` returns structured output or raises :class:`ToolCallError`, and ``call_tool``
    returns the full result. Environment-bound apps inherit the caller of the active request and
    expose ``act_as(...)`` and ``as_app()`` views to override identity per call. Construct without
    ``tools`` to execute dynamic :class:`ToolCall` payloads against a peer known only at runtime.

    Args:
        identity: The application's name and version.
        name: The dependency's name.
        tools: The generated class of its tools, or ``None`` for dynamic :class:`ToolCall` dispatch.
        bindings: Connection settings by name. When given, only these dependencies are available.
        annotations: The tools' MCP annotations by tool name. A function declared with
            ``app.fn`` cannot call a tool annotated with a stronger effect than its own.
    """

    @overload
    def __init__(
        self,
        identity: Mapping[str, str],
        name: str,
        tools: type[Tools],
        bindings: Mapping[str, Binding] | None = None,
        *,
        annotations: Mapping[str, ToolAnnotations | Mapping[str, object]] | None = None,
        _override: _Identity | None = None,
    ) -> None: ...
    @overload
    def __init__(
        self: App[_DynamicTools],
        identity: Mapping[str, str],
        name: str,
        tools: None = None,
        bindings: Mapping[str, Binding] | None = None,
        *,
        annotations: Mapping[str, ToolAnnotations | Mapping[str, object]] | None = None,
        _override: _Identity | None = None,
    ) -> None: ...
    def __init__(
        self,
        identity: Mapping[str, str],
        name: str,
        tools: type[Tools] | None = None,
        bindings: Mapping[str, Binding] | None = None,
        *,
        annotations: Mapping[str, ToolAnnotations | Mapping[str, object]] | None = None,
        _override: _Identity | None = None,
    ) -> None:
        resolved: type[Any] = _DynamicTools if tools is None else tools
        super().__init__(name, resolved)
        self.tools: Tools = self.using({})
        self._identity = identity
        self._bindings = bindings
        self._annotations = annotations or {}
        self._override = _override

    def act_as(self, subject: str, *, actor: str | None = None) -> App[Tools]:
        """Return a view of this app calling on behalf of ``subject`` (RFC 8693).

        Args:
            subject: The person's ``principal.subject``.
            actor: The app acting for ``subject``, when it is not this app. Empty strings are omitted.
        """
        trimmed = subject.strip()
        if not trimmed:
            raise ValueError("act_as requires a non-empty subject")
        return self._calling_as(_UserIdentity(trimmed, (actor or "").strip() or None))

    def as_app(self) -> App[Tools]:
        """Return a view of this app calling as this application itself, with no user principal."""
        return self._calling_as(_AppIdentity())

    def _calling_as(self, override: _Identity) -> App[Tools]:
        if self._bindings is not None:
            raise TypeError(
                "act_as and as_app are only available on environment-bound apps"
            )
        return App(
            self._identity,
            self._name,
            self.Tools,
            annotations=self._annotations,
            _override=override,
        )

    def using(self, options: CallOptions) -> Tools:
        """Return the tools, called with ``options``."""
        return self.Tools(_Calls(self, options))

    def _resolve_call(
        self,
        tool: ToolCall | Method[Tools, Arguments, object],
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
    ) -> tuple[str, dict[str, Any]]:
        if isinstance(tool, Mapping):
            if args or kwargs:
                raise TypeError(
                    "ToolCall carries its own arguments; pass options only."
                )
            app = tool.get("app")
            if app != self._name:
                raise ValueError(f"ToolCall targets app {app!r}, not {self._name!r}.")
            name = tool.get("name")
            if not isinstance(name, str) or not name:
                raise ValueError("ToolCall requires a non-empty string 'name'.")
            arguments = tool.get("arguments")
            if not isinstance(arguments, Mapping | None):
                raise TypeError("ToolCall 'arguments' must be a mapping.")
            return name, {} if arguments is None else dict(arguments)
        return named(self.Tools, tool, *args, **kwargs)

    @overload
    async def call_tool(
        self,
        tool: ToolCall,
        options: CallOptions | None = None,
        /,
    ) -> ToolResult[object]: ...
    @overload
    async def call_tool(
        self,
        tool: Method[Tools, Arguments, CallToolResult],
        options: CallOptions | None = None,
        /,
        *args: Arguments.args,
        **kwargs: Arguments.kwargs,
    ) -> ToolResult[object]: ...
    @overload
    async def call_tool(
        self,
        tool: Method[Tools, Arguments, Output],
        options: CallOptions | None = None,
        /,
        *args: Arguments.args,
        **kwargs: Arguments.kwargs,
    ) -> ToolResult[Output]: ...
    async def call_tool(
        self,
        tool: ToolCall | Method[Tools, Arguments, object],
        options: CallOptions | None = None,
        /,
        *args: Arguments.args,
        **kwargs: Arguments.kwargs,
    ) -> object:
        """Call a tool or execute a prepared :class:`ToolCall` and return its full MCP result."""
        name, arguments = self._resolve_call(tool, args, kwargs)
        return await self._complete(name, options or {}, arguments)

    @overload
    async def start_task(
        self,
        tool: ToolCall,
        options: CallOptions | None = None,
        /,
    ) -> ToolResult[object] | CreateTaskResult: ...
    @overload
    async def start_task(
        self,
        tool: Method[Tools, Arguments, CallToolResult],
        options: CallOptions | None = None,
        /,
        *args: Arguments.args,
        **kwargs: Arguments.kwargs,
    ) -> ToolResult[object] | CreateTaskResult: ...
    @overload
    async def start_task(
        self,
        tool: Method[Tools, Arguments, Output],
        options: CallOptions | None = None,
        /,
        *args: Arguments.args,
        **kwargs: Arguments.kwargs,
    ) -> ToolResult[Output] | CreateTaskResult: ...
    async def start_task(
        self,
        tool: ToolCall | Method[Tools, Arguments, object],
        options: CallOptions | None = None,
        /,
        *args: Arguments.args,
        **kwargs: Arguments.kwargs,
    ) -> object:
        name, arguments = self._resolve_call(tool, args, kwargs)
        started: CallToolResult | InputRequiredResult | CreateTaskResult
        started = await self._call(
            name, options or {}, arguments, [FILES, TASKS], STARTED
        )
        return started

    async def get_task(
        self, task_id: str, *, timeout: float | None = None
    ) -> DetailedTask:
        request = TaskRequest(method="tasks/get", params=TaskParams(task_id=task_id))
        return await self._task(request, DETAILED, timeout)

    async def update_task(
        self,
        task_id: str,
        input_responses: InputResponses,
        *,
        timeout: float | None = None,
    ) -> None:
        params = UpdateParams(task_id=task_id, input_responses=input_responses)
        request = TaskRequest(method="tasks/update", params=params)
        await self._task(request, EmptyResult, timeout)

    async def cancel_task(self, task_id: str, *, timeout: float | None = None) -> None:
        request = TaskRequest(method="tasks/cancel", params=TaskParams(task_id=task_id))
        await self._task(request, EmptyResult, timeout)

    async def _complete(
        self, name: str, options: CallOptions, arguments: dict[str, Any]
    ) -> CallToolResult | InputRequiredResult:
        return await self._call(name, options, arguments, [FILES], CALL_RESULT)

    async def _call(
        self,
        name: str,
        options: CallOptions,
        arguments: dict[str, Any],
        extensions: Sequence[ClientExtension],
        decode: TypeAdapter[UploadRequiredResult | Reply],
    ) -> Reply:
        hints = ToolAnnotations.model_validate(self._annotations.get(name, {}))
        # https://modelcontextprotocol.io/specification/2026-07-28/schema#toolannotations
        unsaid = hints.read_only_hint is None and hints.destructive_hint is None
        if not hints.read_only_hint and not unsaid:
            effect: _Effect = (
                "write" if hints.destructive_hint is False else "destructive"
            )
            _check_call(effect, f"{self._name}.{name}")
        async with self._session(
            options.get("timeout"), f"{self._name}.{name}", extensions
        ) as (client, transfers):
            listed = [
                Tool.model_validate({"inputSchema": {"type": "object"}, **tool})
                for tool in definitions(self.Tools)
                if tool["name"] == name
            ]
            if listed:
                client.session._absorb_tool_listing(
                    ListToolsResult(tools=listed), complete=True
                )
            if holds_file(arguments):
                tool_def = definition(self.Tools, name)
                if tool_def is not None:
                    schema: Mapping[str, Any] = tool_def["inputSchema"]
                else:
                    matched = await _find_tool(client, name, options.get("timeout"))
                    if matched is None:
                        raise ValueError(f"Unknown tool {self._name}.{name}.")
                    schema = matched.input_schema
                arguments = await transfers.prepare(
                    client, schema, arguments, timeout=options.get("timeout")
                )
            result = await _send(client, name, arguments, options, transfers, decode)
        if isinstance(result, CallToolResult):
            remember(result, transfers)
            if not result.is_error:
                label = f"structured output from {self._name}.{name}"
                validate(self.Tools, name, result.structured_content, label)
        return result

    async def _task(
        self,
        request: TaskRequest,
        decode: TypeAdapter[Reply] | type[Reply],
        timeout: float | None,
    ) -> Reply:
        label = f"{self._name}.{request.params.task_id}"
        async with self._session(timeout, label, [FILES, TASKS]) as (client, transfers):
            reply = await client.session.send_request(
                request, decode, request_read_timeout_seconds=timeout
            )
        if isinstance(reply, CompletedTask):
            remember(reply.result, transfers)
        return reply

    def _binding(self, timeout: float | None) -> Binding:
        http_client = partial(
            httpx2.AsyncClient,
            trust_env=False,
            max_redirects=0,
            timeout=httpx2.Timeout(timeout, read=None),
        )
        if self._bindings is not None:
            if self._name not in self._bindings:
                raise RuntimeError(f"Dependency {self._name} has no binding.")
            return {"http_client": http_client, **self._bindings[self._name]}
        prefix = self._name.upper().replace("-", "_") + "_MCP_"
        endpoint = os.environ.get(prefix + "URL")
        if not endpoint:
            raise RuntimeError(
                f"Dependency {self._name} is unavailable ({prefix}URL). Set the endpoint or supply a binding."
            )
        token = os.environ.get(prefix + "TOKEN") or None
        auth = _HolonAuth(self._override, token)
        return {
            "endpoint": endpoint,
            "http_client": partial(http_client, auth=auth),
        }

    @asynccontextmanager
    async def _session(
        self,
        timeout: float | None,
        label: str,
        extensions: Sequence[ClientExtension],
    ) -> AsyncIterator[tuple[Client, Transfers]]:
        binding = self._binding(timeout)
        failure: Exception | None = None
        try:
            async with binding["http_client"]() as http:
                transfers = Transfers(label, binding, http)
                transport: Transport = streamable_http_client(
                    binding["endpoint"], http_client=http, max_sse_event_size=None
                )
                async with Client(
                    transport,
                    client_info=Implementation(
                        name=self._identity["name"], version=self._identity["version"]
                    ),
                    mode=LATEST_PROTOCOL_VERSION,
                    elicitation_callback=_declare_elicitation,
                    extensions=extensions,
                ) as client:
                    try:
                        yield client, transfers
                    except Exception as error:  # noqa: BLE001
                        failure = error
        except Exception as error:
            if failure is None:
                if isinstance(error, ExceptionGroup) and len(error.exceptions) == 1:
                    raise error.exceptions[0] from None
                raise
        if failure is not None:
            raise failure


@dataclass(frozen=True)
class _Calls:
    app: App[Any]
    options: CallOptions

    async def call_tool(self, name: str, arguments: dict[str, Any]) -> CallToolResult:
        result = await self.app._complete(name, self.options, arguments)
        if isinstance(result, InputRequiredResult) or result.is_error:
            raise ToolCallError(self.app._name, name, result)
        return result
