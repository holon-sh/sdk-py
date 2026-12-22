"""Call an app in a test the way Holon calls it.

    async with connect(server, principal={"subject": "ada"}) as ada:
        assert await ada.functions.greet(name="Ada") == {"result": "Hello, Ada!"}
        with pytest.raises(ToolCallError, match="not allowed"):
            await ada.functions.remove(id="eve-1")
        assert await ada.using(elicit=accept).functions.remove(id="ada-1") == {"removed": "ada-1"}

The app is served by the request handling ``holon.serve`` uses, with the headers Holon sets for who is calling, so
what a test sees is what a deployed app does: its input and output checks, its ``authorize`` and its ``confirm``.
"""

from __future__ import annotations

import base64
import json
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, MutableMapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any, NotRequired, TypedDict

import anyio
import httpx2
from mcp import Client
from mcp.client.streamable_http import streamable_http_client
from mcp.server import MCPServer
from mcp.types import (
    LATEST_PROTOCOL_VERSION,
    CallToolRequest,
    CallToolRequestParams,
    CallToolResult,
    ElicitRequest,
    ElicitRequestParams,
    ElicitResult,
    Implementation,
    InputRequiredResult,
    InputResponses,
    TextContent,
    Tool,
)
from pydantic import TypeAdapter
from starlette.types import ASGIApp

from holon.client import ToolCallError, _declare_elicitation
from holon.serve import App, _asgi

__all__ = ["Connected", "ToolCallError", "Who", "accept", "connect", "decline"]

_REPLY: TypeAdapter[CallToolResult | InputRequiredResult] = TypeAdapter(
    CallToolResult | InputRequiredResult
)
Elicit = Callable[[ElicitRequestParams], Awaitable[ElicitResult]]


class Who(TypedDict):
    """Who a test calls as: a person or a service, as the installation would have admitted them."""

    subject: str
    issuer: NotRequired[str]
    client_id: NotRequired[str]
    scopes: NotRequired[list[str]]
    claims: NotRequired[dict[str, Any]]
    actor: NotRequired[dict[str, Any]]


async def accept(asked: ElicitRequestParams) -> ElicitResult:
    """Answers yes to whatever a function asks."""
    return ElicitResult(action="accept", content={})


async def decline(asked: ElicitRequestParams) -> ElicitResult:
    """Answers no to whatever a function asks."""
    return ElicitResult(action="decline")


class _Functions:
    def __init__(self, connected: Connected) -> None:
        self._connected = connected

    def __getattr__(self, name: str) -> Callable[..., Awaitable[Any]]:
        async def call(**arguments: Any) -> Any:
            result = await self._connected.call_tool(name, arguments)
            if isinstance(result, InputRequiredResult) or result.is_error:
                raise ToolCallError("app", name, result)
            if result.structured_content is not None:
                return result.structured_content
            return (
                "\n".join(
                    part.text
                    for part in result.content
                    if isinstance(part, TextContent)
                )
                if result.content
                else None
            )

        return call


@dataclass(frozen=True)
class Connected:
    """An app, called as one caller.

    Attributes:
        functions: The app's functions by name. Each takes its arguments by keyword and returns the function's result,
            and raises :class:`ToolCallError` when it failed or asked a question nobody answered.
    """

    _app: ASGIApp = field(repr=False)
    _headers: Mapping[str, str] = field(default_factory=dict, repr=False)
    _elicit: Elicit | None = field(default=None, repr=False)

    @property
    def functions(self) -> Any:
        return _Functions(self)

    def as_(self, principal: Who | None, *, caller: str | None = None) -> Connected:
        """The same app, called as someone else, as nobody, or through another app of the session."""
        return Connected(self._app, _headers(principal, caller), self._elicit)

    def using(self, *, elicit: Elicit) -> Connected:
        """The same caller, answering what a function asks with ``elicit``, such as :func:`accept`."""
        return Connected(self._app, self._headers, elicit)

    async def list_tools(self) -> list[Tool]:
        """The app's functions as a client lists them."""
        async with self._client() as client:
            return (await client.list_tools()).tools

    async def call_tool(
        self,
        name: str,
        arguments: dict[str, Any] | None = None,
        *,
        input_responses: InputResponses | None = None,
        request_state: str | None = None,
    ) -> CallToolResult | InputRequiredResult:
        """Calls a function and returns the whole result, a failure or a question included."""
        async with self._client() as client:
            for _ in range(10):
                result = await client.session.send_request(
                    CallToolRequest(
                        params=CallToolRequestParams(
                            name=name,
                            arguments=arguments or {},
                            input_responses=input_responses,
                            request_state=request_state,
                        )
                    ),
                    _REPLY,
                )
                if self._elicit is None or not isinstance(result, InputRequiredResult):
                    break
                input_responses = {
                    key: await self._elicit(request.params)
                    for key, request in (result.input_requests or {}).items()
                    if isinstance(request, ElicitRequest)
                }
                request_state = result.request_state
            return result

    # Raises an error from the block as itself, not in the session's ExceptionGroup.
    @asynccontextmanager
    async def _client(self) -> AsyncIterator[Client]:
        failure: Exception | None = None
        transport = httpx2.ASGITransport(app=self._app)
        try:
            async with (
                httpx2.AsyncClient(
                    transport=transport, headers=dict(self._headers)
                ) as http,
                Client(
                    streamable_http_client(
                        "http://app.test/mcp", http_client=http, max_sse_event_size=None
                    ),
                    client_info=Implementation(name="holon-testing", version="0"),
                    mode=LATEST_PROTOCOL_VERSION,
                    elicitation_callback=_declare_elicitation,
                ) as client,
            ):
                try:
                    yield client
                except Exception as error:  # noqa: BLE001
                    failure = error
        except Exception:
            if failure is None:
                raise
        if failure is not None:
            raise failure


def _headers(principal: Who | None, caller: str | None) -> dict[str, str]:
    headers: dict[str, str] = {}
    if principal is not None:
        admitted = {
            "iss": principal.get("issuer", "https://issuer.test"),
            "sub": principal["subject"],
            "client_id": principal.get("client_id", "holon-testing"),
            "scope": " ".join(principal.get("scopes", [])),
            **({"claims": principal["claims"]} if "claims" in principal else {}),
            **({"act": principal["actor"]} if "actor" in principal else {}),
        }
        encoded = base64.urlsafe_b64encode(
            json.dumps({"principal": admitted}).encode()
        ).rstrip(b"=")
        headers["x-holon-context"] = f"e30.{encoded.decode()}.test"
    if caller is not None:
        headers["x-holon-caller"] = f"test/{caller}"
    return headers


@asynccontextmanager
async def connect(
    server: MCPServer[Any], *, principal: Who | None = None, caller: str | None = None
) -> AsyncIterator[Connected]:
    """Serves ``server`` as Holon does and calls it as ``principal``, through the app named ``caller`` when given."""
    frontend = getattr(server, "frontend", None)
    app = _asgi(App(server, frontend), platform=True)
    # The served app's lifespan runs the server's sessions.
    failure: Exception | None = None
    try:
        async with _lifespan(app):
            try:
                yield Connected(app, _headers(principal, caller))
            except Exception as error:  # noqa: BLE001
                failure = error
    except Exception:
        if failure is None:
            raise
    if failure is not None:
        raise failure


@asynccontextmanager
async def _lifespan(app: ASGIApp) -> AsyncIterator[None]:
    """Runs an ASGI app's startup and shutdown around a block."""
    sent, received = anyio.create_memory_object_stream[MutableMapping[str, Any]](4)
    replies_in, replies_out = anyio.create_memory_object_stream[
        MutableMapping[str, Any]
    ](4)

    async def receive() -> MutableMapping[str, Any]:
        return await received.receive()

    async def send(message: MutableMapping[str, Any]) -> None:
        await replies_in.send(message)

    async def run() -> None:
        await app({"type": "lifespan", "asgi": {"version": "3.0"}}, receive, send)

    async with anyio.create_task_group() as tasks:
        tasks.start_soon(run)
        await sent.send({"type": "lifespan.startup"})
        started = await replies_out.receive()
        if started["type"] != "lifespan.startup.complete":
            raise RuntimeError(started.get("message") or "The app failed to start")
        try:
            yield
        finally:
            await sent.send({"type": "lifespan.shutdown"})
            await replies_out.receive()
