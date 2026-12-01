from __future__ import annotations

import os
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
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

import httpx2
from mcp import Client
from mcp.client import Transport
from mcp.client.extension import ClientExtension
from mcp.client.session import ClientRequestContext
from mcp.client.streamable_http import streamable_http_client
from mcp.types import (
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
    RequestParamsMeta,
    Result,
    TextContent,
)
from pydantic import TypeAdapter

from holon._generated import (
    Arguments,
    Generated,
    Listed,
    Method,
    Output,
    definition,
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
from holon.context import _acting, _request
from holon.ext.events._client import AppEvents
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
    "NoEvents",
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

    It never runs here: pass it in another tool call's arguments, and the app that receives it runs it.
    """


class ToolCallError(RuntimeError):
    """Raised by ``tools.<name>`` when a tool fails or needs input.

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


async def _declare_elicitation(
    context: ClientRequestContext, params: ElicitRequestParams
) -> ElicitResult:
    return ElicitResult(action="decline")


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
        answered += 1
        responses = {
            key: await elicit(request.params)
            for key, request in (result.input_requests or {}).items()
            if isinstance(request, ElicitRequest)
        }
        state = result.request_state


class NoEvents:
    """The event types of a dependency that lists none."""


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


class App(Own[Tools], Generic[Tools, Listed]):
    """A dependency, as ``apps.<name>``.

    ``tools.<tool>`` returns structured output or raises :class:`ToolCallError`, ``call_tool`` returns the full
    result, and ``ext.events`` lists and subscribes to the dependency's events.

    Args:
        identity: The application's name and version.
        name: The dependency's name.
        tools: The generated class of its tools. Refer to a tool as ``apps.<name>.Tools.<tool>``.
        events: The generated class of its event types, or :class:`NoEvents`. Refer to an event type as
            ``apps.<name>.Events.<event>``.
        bindings: Connection settings by name. When given, only these dependencies are available.
    """

    def __init__(
        self,
        identity: Mapping[str, str],
        name: str,
        tools: type[Tools],
        events: type[Listed],
        bindings: Mapping[str, Binding] | None,
    ) -> None:
        super().__init__(name, tools)
        self.Events = events
        self.tools = self.using({})
        self.ext = _Ext(AppEvents(self))
        self._identity = identity
        self._bindings = bindings

    def using(self, options: CallOptions) -> Tools:
        """Return the tools, called with ``options``."""
        return self.Tools(_Calls(self, options))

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
        tool: Method[Tools, Arguments, object],
        options: CallOptions | None = None,
        /,
        *args: Arguments.args,
        **kwargs: Arguments.kwargs,
    ) -> object:
        """Call a tool and return its full MCP result.

        Args:
            tool: The tool, as ``Tools.<tool>``.
            options: Timeout, input responses, request state, metadata, and ``elicit``.
            **kwargs: Tool input. Pass a ``holon.ext.files.File`` where the tool takes a file.

        Returns:
            The complete result, or an input-required result for questions left unanswered.

        Raises:
            ValueError: The output does not match the tool's output schema.
            RuntimeError: The dependency has no endpoint.
            holon.ext.files.FileTransferError: A file was not sent; the tool did not run.
            holon.ext.files.OutcomeUnknownError: The call failed after its files were sent.
        """
        name, arguments = named(self.Tools, tool, *args, **kwargs)
        return await self._complete(name, options or {}, arguments)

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
        tool: Method[Tools, Arguments, object],
        options: CallOptions | None = None,
        /,
        *args: Arguments.args,
        **kwargs: Arguments.kwargs,
    ) -> object:
        name, arguments = named(self.Tools, tool, *args, **kwargs)
        started: CallToolResult | InputRequiredResult | CreateTaskResult
        started = await self._call(
            name, options or {}, arguments, [FILES, TASKS], STARTED
        )
        return started

    async def get_task(
        self, task_id: str, *, timeout: float | None = None
    ) -> DetailedTask:
        request = TaskRequest(method="tasks/get", params=TaskParams(task_id=task_id))
        transfers = Transfers(f"{self._name}.{task_id}")
        task = await self._task(request, DETAILED, timeout, transfers)
        if isinstance(task, CompletedTask):
            remember(task.result, transfers)
        return task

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
        transfers = Transfers(f"{self._name}.{name}")
        async with self._session(
            options.get("timeout"), transfers=transfers, extensions=extensions
        ) as client:
            if holds_file(arguments):
                schema = definition(self.Tools, name)["inputSchema"]
                arguments = await transfers.prepare(client, schema, arguments)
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
        transfers: Transfers | None = None,
    ) -> Reply:
        async with self._session(
            timeout, transfers=transfers, extensions=[FILES, TASKS]
        ) as client:
            return await client.session.send_request(
                request, decode, request_read_timeout_seconds=timeout
            )

    def _binding(self, timeout: float | None) -> Binding:
        http_client = partial(
            httpx2.AsyncClient,
            trust_env=False,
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
        token = os.environ.get(prefix + "TOKEN")
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        request = _request.get()
        if acting := _acting.get():
            headers["X-Holon-Subject"] = acting.subject
            if acting.actor is not None:
                headers["X-Holon-Actor"] = acting.actor
        elif request is not None and not request.ended and request.token:
            headers["X-Holon-Context"] = request.token
        return {
            "endpoint": endpoint,
            "http_client": partial(http_client, headers=headers),
        }

    # Raises an error from the block as itself, not in the session's ExceptionGroup.
    @asynccontextmanager
    async def _session(
        self,
        timeout: float | None,
        wrap: Callable[[Transport], Transport] | None = None,
        transfers: Transfers | None = None,
        extensions: Sequence[ClientExtension] = (FILES,),
    ) -> AsyncIterator[Client]:
        binding = self._binding(timeout)
        failure: Exception | None = None
        try:
            async with binding["http_client"]() as http:
                if transfers is not None:
                    transfers.bind(binding, http)
                transport: Transport = streamable_http_client(
                    binding["endpoint"], http_client=http, max_sse_event_size=None
                )
                if wrap is not None:
                    transport = wrap(transport)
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
                        yield client
                    except Exception as error:  # noqa: BLE001
                        failure = error
        except Exception:
            if failure is None:
                raise
        if failure is not None:
            raise failure


@dataclass(frozen=True)
class _Ext(Generic[Listed]):
    events: AppEvents[Listed]


@dataclass(frozen=True)
class _Calls:
    app: App[Any, Any]
    options: CallOptions

    async def call_tool(self, name: str, arguments: dict[str, Any]) -> CallToolResult:
        result = await self.app._complete(name, self.options, arguments)
        if isinstance(result, InputRequiredResult) or result.is_error:
            raise ToolCallError(self.app._name, name, result)
        return result
