from __future__ import annotations

import builtins
import os
import time
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Coroutine,
    Generator,
    Mapping,
    Sequence,
)
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from functools import partial
from typing import (
    TYPE_CHECKING,
    Any,
    Generic,
    Literal,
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
from typing_extensions import TypeVar

import holon.context as _holon_context
from holon._generated import (
    RESERVED,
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
    WorkingTask,
)
from holon.context import _check_call, _Effect, _request
from holon.ext.files._client import FILES, Transfers, holds_file

__all__ = [
    "App",
    "Apps",
    "Binding",
    "CancelledTask",
    "CompletedTask",
    "CreateTaskResult",
    "DetailedTask",
    "FailedTask",
    "InputRequiredTask",
    "Link",
    "Own",
    "ToolCall",
    "ToolCallError",
    "ToolResult",
    "Unread",
    "WorkingTask",
    "prepare",
]

Arguments = ParamSpec("Arguments")
Output = TypeVar("Output")
Output_co = TypeVar("Output_co", covariant=True, default=object)
Reply = TypeVar("Reply", bound=Result)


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


class ToolCall(dict[str, object], Generic[Output_co]):
    """A tool call as data, ``{"app", "name", "arguments"}``, from :func:`prepare`.

    It never runs here: pass it in another tool call's arguments, and the receiving app runs it
    with ``tools.call`` or ``tasks.start``.
    """


class ToolCallError(ToolError, RuntimeError):
    """Raised by ``apps.<app>.<tool>`` when a tool fails or needs input.

    Subclasses ``mcp.server.mcpserver.exceptions.ToolError`` so uncaught peer errors inside
    an ``MCPServer`` tool surface their detail to callers instead of a generic failure.

    Attributes:
        result: The error or input-required result.
    """

    def __init__(
        self, app: str, tool: str, result: CallToolResult | InputRequiredResult
    ) -> None:
        self.result = result
        if isinstance(result, InputRequiredResult):
            message = "additional input required"
            detail = " ".join(
                f"{request.params.message} {getattr(request.params, 'url', '')}".strip()
                for request in (result.input_requests or {}).values()
                if isinstance(request, ElicitRequest)
            )
        else:
            message = "tool failed"
            detail = next(
                (part.text for part in result.content if isinstance(part, TextContent)),
                "",
            )
        if detail:
            message = f"{message}: {detail}"
        super().__init__(f"{app}.{tool}: {message}")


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
                    raise RuntimeError(
                        "The active request's caller context has expired; long-running work must call dependencies with act_as(...) or as_app()."
                    )
                request.headers["X-Holon-Context"] = current.token
        yield request


async def _declare_elicitation(
    context: ClientRequestContext, params: ElicitRequestParams
) -> ElicitResult:
    return ElicitResult(action="decline")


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


async def _find_tool(
    client: Client, name: str, meta: RequestParamsMeta | None
) -> Tool | None:
    async for tool in _listed(client, meta):
        if tool.name == name:
            return tool
    return None


async def _send(
    client: Client,
    name: str,
    arguments: dict[str, Any],
    options: _Options,
    transfers: Transfers,
    decode: TypeAdapter[Reply],
    responses: InputResponses | None,
    state: str | None,
) -> Reply:
    elicit = options.elicit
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
                await _find_tool(client, name, options.meta)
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
        if result.request_state is None:
            await transfers.attach(client, timeout=options.timeout)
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
        result = await self.call(name, arguments, [FILES], CALLED)
        if isinstance(result, InputRequiredResult) or result.is_error:
            raise ToolCallError(self.name, name, result)
        return result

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
        transfers = Transfers(label)
        async with self._session(extensions) as client:
            tool: Tool | None = None
            if self.tools and (listed := definition(self.tools, name)):
                tool = Tool.model_validate(listed)
                client.session._absorb_tool_listing(
                    ListToolsResult(tools=[tool]), complete=True
                )
            if holds_file(sent):
                tool = tool or await _find_tool(client, name, options.meta)
                if tool is None:
                    raise ValueError(f"Unknown tool {label}.")
                sent = await transfers.prepare(
                    client, tool.input_schema, sent, options.timeout
                )
            result = await _send(
                client,
                name,
                sent,
                options,
                transfers,
                decode,
                input_responses,
                request_state,
            )
        if self.tools and isinstance(result, CallToolResult) and not result.is_error:
            output = f"structured output from {label}"
            validate(self.tools, name, result.structured_content, output)
        return result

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

    def _binding(self) -> Binding:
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
        auth = _HolonAuth(options.override, token)
        return {
            "endpoint": endpoint,
            "http_client": partial(http_client, auth=auth),
        }

    @asynccontextmanager
    async def _session(
        self, extensions: Sequence[ClientExtension]
    ) -> AsyncIterator[Client]:
        binding, identity = self._binding(), self.link.identity
        failure: Exception | None = None
        try:
            async with binding["http_client"]() as http:
                transport: Transport = streamable_http_client(
                    binding["endpoint"], http_client=http, max_sse_event_size=None
                )
                async with Client(
                    transport,
                    client_info=Implementation(
                        name=identity["name"], version=identity["version"]
                    ),
                    mode=LATEST_PROTOCOL_VERSION,
                    read_timeout_seconds=self.options.timeout,
                    elicitation_callback=_declare_elicitation,
                    extensions=extensions,
                ) as client:
                    try:
                        yield client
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


class _Resources:
    pass


class _Events:
    pass


class _Client:
    def __init__(
        self, name: str, tools: type[Generated] | None, caller: Caller
    ) -> None:
        if tools is not None:
            if taken := [word for word in RESERVED if hasattr(tools, word)]:
                raise TypeError(
                    f"{name}: the generated class has a method named {', '.join(taken)}, "
                    "which every client keeps for MCP. Call that tool with tools.call."
                )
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
        self.resources = _Resources()
        self.events = _Events()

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


def prepare(
    tool: Callable[Arguments, Coroutine[Any, Any, Output]],
    /,
    *args: Arguments.args,
    **arguments: Arguments.kwargs,
) -> ToolCall[Output]:
    """Return the call of ``tool``, a method of a client in ``holon.apps``, as data instead of running it.

    Raises ``TypeError`` if an argument holds a ``File``, which only a direct call can send.
    """
    if isinstance(tool, Unread):
        return ToolCall()
    client: Any = getattr(tool, "__self__", None)
    method: Any = getattr(tool, "__func__", tool)
    generated = client._generated if isinstance(client, _Client) else None
    if generated is None or method not in vars(generated).values():
        given = getattr(tool, "__qualname__", tool)
        raise TypeError(
            f"{given} is not a method of a client. Pass one from holon.apps, as in "
            "prepare(apps.<app>.<tool>, ...), for this app's own functions too."
        )
    name, sent = named(generated, method, *args, **arguments)
    for argument, value in sent.items():
        if holds_file(value):
            raise TypeError(
                f"{client._name}.{name}: {argument} holds a File, which a call as data "
                "cannot carry. Call the tool directly."
            )
    return ToolCall(app=client._name, name=name, arguments=sent)
