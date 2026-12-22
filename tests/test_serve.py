import asyncio
import base64
import json
import os
import signal
import socket
import subprocess
import sys
import types
from contextlib import asynccontextmanager
from functools import wraps
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread
from typing import Annotated, ClassVar

import httpx2
import pytest
from generated import generated
from mcp import Client
from mcp.client.streamable_http import streamable_http_client
from mcp.server import MCPServer
from mcp.server.mcpserver import Context, Elicit, Resolve
from mcp.server.streamable_http import CONTENT_TYPE_JSON, CONTENT_TYPE_SSE
from mcp.shared.exceptions import MCPError
from mcp.shared.inbound import MCP_METHOD_HEADER, MCP_PROTOCOL_VERSION_HEADER
from mcp.types import (
    JSONRPC_VERSION,
    LATEST_PROTOCOL_VERSION,
    PROTOCOL_VERSION_META_KEY,
    CallToolRequest,
    CallToolRequestParams,
    CallToolResult,
    ElicitResult,
    TextContent,
)
from opentelemetry import propagate
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import (
    ExportTraceServiceRequest,
)
from pydantic import BaseModel
from starlette.datastructures import Headers
from starlette.responses import RedirectResponse, Response

from holon.client import App as Dependency
from holon.context import (
    Caller,
    Principal,
    RequestContext,
    _request,
    get_context,
)
from holon.ext.files._wire import CALL_RESULT
from holon.serve import App, _asgi, load

PERSON = {"iss": "https://id.example", "sub": "ann", "client_id": "web"}
PROFILE = {"email": "ann@example.com", "email_verified": True}
REPORTER = "session/reporter"
TRACEPARENT = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
IDENTITY = {"name": "caller", "version": "1"}


def asynchronous(test):
    @wraps(test)
    def run(*args, **kwargs):
        asyncio.run(asyncio.wait_for(test(*args, **kwargs), timeout=20))

    return run


async def until(condition):
    while not condition():
        await asyncio.sleep(0.01)


async def serve(app, port=0, *, timeout_graceful_shutdown=0):
    import uvicorn

    sock = socket.create_server(("127.0.0.1", port))
    server = uvicorn.Server(
        uvicorn.Config(
            app,
            log_level="warning",
            timeout_graceful_shutdown=timeout_graceful_shutdown,
        )
    )
    task = asyncio.create_task(server.serve(sockets=[sock]))
    await until(lambda: server.started)

    async def stop():
        server.should_exit = True
        await task

    return sock.getsockname()[1], stop


def rpc_request(method, params, *, id=1):
    headers = {
        "accept": f"{CONTENT_TYPE_JSON}, {CONTENT_TYPE_SSE}",
        MCP_PROTOCOL_VERSION_HEADER: LATEST_PROTOCOL_VERSION,
        MCP_METHOD_HEADER: method,
    }
    body = {
        "jsonrpc": JSONRPC_VERSION,
        "id": id,
        "method": method,
        "params": {
            **params,
            "_meta": {PROTOCOL_VERSION_META_KEY: LATEST_PROTOCOL_VERSION},
        },
    }
    return {"headers": headers, "json": body}


def context(**payload):
    claims = {"exp": 1900000060.25, "aud": ["https://holon.example"], **payload}
    encoded = base64.urlsafe_b64encode(json.dumps(claims).encode()).rstrip(b"=")
    return f"e30.{encoded.decode()}.signature"


@asynccontextmanager
async def served(app):
    port, stop = await serve(app, timeout_graceful_shutdown=None)
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        await stop()


def peer_app(tool, bindings=None):
    tools = generated({"name": tool, "inputSchema": {"type": "object"}})
    return Dependency(IDENTITY, "peer", tools, bindings)


async def call(url, tool, headers):
    binding = {
        "endpoint": url,
        "http_client": lambda: httpx2.AsyncClient(headers=headers),
    }
    peer = peer_app(tool, {"peer": binding})
    return await peer.call_tool(getattr(peer.Tools, tool))


def inspector(seen):
    server = MCPServer("inspector")

    @server.tool()
    async def inspect(ctx: Context) -> str:
        trace = {}
        propagate.inject(trace)
        seen.append((get_context(), set(ctx.headers), trace.get("traceparent")))
        return "seen"

    return server


@asynchronous
async def test_inside_holon_a_tool_sees_whom_the_waypoint_admitted_and_not_the_headers_that_said_so(
    monkeypatch,
):
    monkeypatch.setenv("HOLON_PLATFORM", "1")
    signed_in = context(
        principal={
            **PERSON,
            "scope": " read  write ",
            "claims": PROFILE,
            "act": {"sub": "agent"},
        },
        flowId="flow",
    )
    ann = Principal(
        "https://id.example", "ann", "web", ["read", "write"], PROFILE, {"sub": "agent"}
    )
    seen = []
    async with served(_asgi(App(inspector(seen)))) as origin:
        for path, headers, expected in [
            ("/mcp", {"x-holon-context": signed_in}, RequestContext(ann, None)),
            (
                "/mcp/inspector",
                {
                    "x-holon-context": context(principal=PERSON),
                    "x-holon-caller": REPORTER,
                },
                RequestContext(
                    Principal("https://id.example", "ann", "web", [], {}),
                    Caller("reporter", "session"),
                ),
            ),
            (
                "/mcp",
                {"x-holon-caller": REPORTER},
                RequestContext(None, Caller("reporter", "session")),
            ),
            ("/mcp", {"x-holon-context": context()}, RequestContext(None, None)),
        ]:
            forged = {"x-holon-other": "forged", "authorization": "Bearer forged"}
            headers = {**headers, **forged, "traceparent": TRACEPARENT}
            await call(origin + path, "inspect", headers)
            admitted, names, traceparent = seen.pop()
            assert admitted == expected
            assert not {name for name in names if name.startswith("x-holon-")}
            assert "authorization" not in names
            assert traceparent == TRACEPARENT


@asynchronous
async def test_a_malformed_context_is_a_bad_request(monkeypatch):
    monkeypatch.setenv("HOLON_PLATFORM", "1")
    async with served(_asgi(App(MCPServer("strict")))) as origin:
        for headers in [
            [("x-holon-context", context()), ("x-holon-context", context())],
            [("x-holon-caller", REPORTER), ("x-holon-caller", REPORTER)],
            [("x-holon-caller", "reporter")],
            [("x-holon-context", context(principal="user"))],
            [("x-holon-context", context(principal={}))],
            [("x-holon-context", context(principal={"iss": "https://id.example"}))],
            [("x-holon-context", context(principal={"iss": "", "sub": "ann"}))],
        ]:
            discover = rpc_request("server/discover", {})
            discover["headers"] = [*headers, *discover["headers"].items()]
            async with httpx2.AsyncClient() as client:
                response = await client.post(origin + "/mcp", **discover)
            assert response.status_code == 400, headers


@asynchronous
async def test_outside_holon_the_same_headers_make_an_anonymous_request(monkeypatch):
    monkeypatch.delenv("HOLON_PLATFORM", raising=False)
    seen = []
    async with served(_asgi(App(inspector(seen)))) as origin:
        headers = {
            "x-holon-context": context(principal=PERSON),
            "x-holon-caller": REPORTER,
            "authorization": "Bearer forged",
        }
        await call(origin + "/mcp", "inspect", headers)
    [(admitted, _, _)] = seen
    assert admitted == RequestContext(None, None)


@asynchronous
async def test_a_peer_call_uses_caller_act_as_or_as_app_and_rejects_after_authenticated_request_ends(
    monkeypatch,
):
    monkeypatch.setenv("HOLON_PLATFORM", "1")
    monkeypatch.setenv("PEER_MCP_TOKEN", "secret")
    peer, received = MCPServer("peer"), []

    @peer.tool()
    def ping() -> str:
        return "pong"

    @peer.tool()
    def fail() -> CallToolResult:
        return CallToolResult(
            is_error=True,
            content=[
                TextContent(type="text", text="Connect at https://example.com/auth")
            ],
        )

    answer = peer.streamable_http_app(stateless_http=True)

    async def recording(scope, receive, send):
        if scope["type"] == "http" and scope["method"] == "POST":
            headers = Headers(scope=scope)
            received.append(
                (
                    headers.get("x-holon-subject"),
                    headers.get("x-holon-actor"),
                    headers.get("x-holon-context"),
                    headers.get("authorization"),
                )
            )
        await answer(scope, receive, send)

    server, phases, later = MCPServer("caller"), [], []
    peer_tools = generated(
        {"name": "ping", "inputSchema": {"type": "object"}},
        {"name": "fail", "inputSchema": {"type": "object"}},
    )
    peer_client = Dependency(IDENTITY, "peer", peer_tools)

    with pytest.raises(ValueError):
        peer_client.act_as("")
    with pytest.raises(ValueError):
        peer_client.act_as("   ")

    def phase():
        phases.append(set(received))
        received.clear()

    @server.tool()
    async def relay() -> str:
        deferred = peer_client.act_as("bob").tools.ping()
        await deferred
        await peer_client.act_as("bob", actor="onboarding").tools.ping()
        await peer_client.act_as("bob", actor="   ").tools.ping()
        await peer_client.as_app().tools.ping()
        phase()
        await peer_client.tools.ping()
        phase()
        bound = {"endpoint": os.environ["PEER_MCP_URL"]}
        explicit = Dependency(IDENTITY, "peer", peer_tools, {"peer": bound})
        with pytest.raises(TypeError):
            explicit.act_as("bob")
        with pytest.raises(TypeError):
            explicit.as_app()
        await explicit.tools.ping()
        phase()
        req = _request.get()

        async def afterwards():
            await until(lambda: req.ended)
            with pytest.raises(RuntimeError, match="after its request has ended"):
                await peer_client.tools.ping()
            await peer_client.act_as("bob").tools.ping()
            await peer_client.as_app().tools.ping()

        later.append(asyncio.create_task(afterwards()))
        return "relayed"

    @server.tool()
    async def relay_error() -> str:
        await peer_client.tools.fail()
        return "unreachable"

    @server.tool()
    async def anon_bg() -> str:
        req = _request.get()

        async def afterwards():
            await until(lambda: req.ended)
            await peer_client.tools.ping()

        later.append(asyncio.create_task(afterwards()))
        return "ok"

    token = context(principal=PERSON)
    async with served(recording) as peer_origin, served(_asgi(App(server))) as origin:
        monkeypatch.setenv("PEER_MCP_URL", peer_origin + "/mcp")
        await call(origin + "/mcp", "relay", {"x-holon-context": token})
        await later.pop(0)
        phase()

        # Uncaught ToolCallError from a peer surfaces its message/URL cleanly instead of generic text.
        errored = await call(origin + "/mcp", "relay_error", {"x-holon-context": token})
        assert errored.is_error is True
        assert "Connect at https://example.com/auth" in errored.content[0].text

        # Anonymous requests may still call peer after returning.
        received.clear()
        await call(origin + "/mcp", "anon_bg", {"x-holon-context": context()})
        await later.pop(0)
        assert set(received) == {(None, None, None, "Bearer secret")}

    assert phases == [
        {
            ("bob", None, None, "Bearer secret"),
            ("bob", "onboarding", None, "Bearer secret"),
            (None, None, None, "Bearer secret"),
        },
        {(None, None, token, "Bearer secret")},
        {(None, None, None, None)},
        {
            ("bob", None, None, "Bearer secret"),
            (None, None, None, "Bearer secret"),
        },
    ]


@asynchronous
async def test_a_peer_that_redirects_is_not_followed(monkeypatch):
    reached = []

    async def elsewhere(scope, receive, send):
        if scope["type"] == "http":
            reached.append(scope["path"])
            await Response("followed")(scope, receive, send)

    async with served(elsewhere) as target:

        async def moved(scope, receive, send):
            if scope["type"] == "http":
                if scope["path"] == "/evil/mcp":
                    await RedirectResponse("/control/mcp", 307)(scope, receive, send)
                elif scope["path"] == "/control/mcp":
                    reached.append(scope["path"])
                    await Response("followed")(scope, receive, send)
                else:
                    await RedirectResponse(target + "/mcp", 307)(scope, receive, send)

        async with served(moved) as origin:
            for endpoint in (origin + "/mcp", origin + "/evil/mcp"):
                monkeypatch.setenv("PEER_MCP_URL", endpoint)
                with pytest.raises(MCPError):
                    await peer_app("ping").tools.ping()
    assert reached == []


@asynchronous
async def test_as_app_callers_are_not_authenticated_users_and_do_not_share_request_state(
    monkeypatch,
):
    monkeypatch.setenv("HOLON_PLATFORM", "1")
    seen_auth: list[bool] = []
    server = MCPServer("vault")

    class Confirm(BaseModel):
        ok: bool = True

    def ask_confirm() -> Elicit[Confirm]:
        return Elicit("confirm?", Confirm)

    @server.tool()
    async def inspect_auth(ctx: Context) -> str:
        req = ctx.request_context.request
        seen_auth.append(bool(req and req.user.is_authenticated))
        return "ok"

    @server.tool()
    async def unlock(choice: Annotated[Confirm, Resolve(ask_confirm)]) -> str:
        return f"unlocked:{choice.ok}"

    async def decline(_ctx, _params):
        return ElicitResult(action="decline")

    async with served(_asgi(App(server))) as origin:
        await call(
            origin + "/mcp", "inspect_auth", {"x-holon-caller": "production/alpha"}
        )
        assert seen_auth == [False]
        async with (
            httpx2.AsyncClient(headers={"x-holon-caller": "production/alpha"}) as http,
            Client(
                streamable_http_client(origin + "/mcp", http_client=http),
                mode=LATEST_PROTOCOL_VERSION,
                elicitation_callback=decline,
            ) as client,
        ):
            first = await client.session.send_request(
                CallToolRequest(
                    params=CallToolRequestParams(name="unlock", arguments={})
                ),
                CALL_RESULT,
            )
        assert first.result_type == "input_required"
        assert first.request_state
        async with (
            httpx2.AsyncClient(headers={"x-holon-caller": "production/gamma"}) as http,
            Client(
                streamable_http_client(origin + "/mcp", http_client=http),
                mode=LATEST_PROTOCOL_VERSION,
                elicitation_callback=decline,
            ) as client,
        ):
            with pytest.raises(MCPError, match="requestState"):
                await client.session.send_request(
                    CallToolRequest(
                        params=CallToolRequestParams(
                            name="unlock",
                            arguments={},
                            request_state=first.request_state,
                            input_responses={
                                next(iter(first.input_requests)): ElicitResult(
                                    action="accept", content={"ok": True}
                                )
                            },
                        )
                    ),
                    CALL_RESULT,
                )


@asynchronous
async def test_background_outside_request_and_expired_context_fail_closed(monkeypatch):
    monkeypatch.setenv("HOLON_PLATFORM", "1")
    peer = MCPServer("peer")

    @peer.tool()
    def ping() -> str:
        return "pong"

    async with served(_asgi(App(peer))) as peer_origin:
        monkeypatch.setenv("PEER_MCP_URL", peer_origin + "/mcp")
        target = peer_app("ping")
        with pytest.raises(RuntimeError, match="outside an active request"):
            await target.tools.ping()
        res_app = await target.as_app().tools.ping()
        assert res_app.structured_content == {"result": "pong"}

        expired_app = MCPServer("expired")
        caught: list[str] = []

        @expired_app.tool()
        async def check() -> str:
            try:
                await target.tools.ping()
            except RuntimeError as error:
                caught.append(str(error))
                raise
            return "ok"

        async with served(_asgi(App(expired_app))) as app_origin:
            res = await call(
                app_origin + "/mcp",
                "check",
                {"x-holon-context": context(principal=PERSON, exp=1)},
            )
            assert res.is_error is True
            assert any("has expired" in msg for msg in caught)


@asynchronous
async def test_x_mcp_header_params_are_sent_on_tool_calls(monkeypatch):
    seen_headers: list[str | None] = []
    server = MCPServer("routed")

    @server.tool()
    def query(ctx: Context, tenant: str) -> str:
        seen_headers.append(ctx.headers.get("mcp-param-tenant"))
        return tenant

    # Register x-mcp-header on the server tool schema.
    server._tool_manager._tools["query"].parameters["properties"]["tenant"][
        "x-mcp-header"
    ] = "Tenant"

    async with served(_asgi(App(server))) as origin:
        monkeypatch.setenv("ROUTED_MCP_URL", origin + "/mcp")
        generated = types.ModuleType("_test_routed_gen")
        generated.TOOLS = [
            {
                "name": "query",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "tenant": {"type": "string", "x-mcp-header": "Tenant"}
                    },
                    "required": ["tenant"],
                },
            }
        ]

        class RoutedTools:
            def __init__(self, caller):
                self._caller = caller

            async def query(self, *, tenant: str) -> str:
                res = await self._caller.call_tool("query", {"tenant": tenant})
                return res.content[0].text

        RoutedTools.__module__ = generated.__name__
        sys.modules[generated.__name__] = generated
        try:
            dep = Dependency({"name": "app", "version": "1.0.0"}, "routed", RoutedTools)
            assert await dep.as_app().tools.query(tenant="acme") == "acme"
            assert seen_headers == ["acme"]
        finally:
            sys.modules.pop(generated.__name__, None)


@asynccontextmanager
async def frontend_client(root):
    app = _asgi(App(MCPServer("site"), root))
    async with httpx2.AsyncClient(
        transport=httpx2.ASGITransport(app=app), base_url="http://app"
    ) as http:
        yield http


@asynchronous
async def test_the_frontend_serves_files_and_prebuilt_markdown_twins(tmp_path):
    web = tmp_path / "web"
    web.mkdir()
    (web / "index.html").write_text("<h1>Home</h1>")
    (web / "index.md").write_text("# Home\n")
    (web / "style.css").write_text("p {}")
    (web / ".private.html").write_text("Hidden")
    (tmp_path / "secret.html").write_text("Outside")
    (web / "escape.html").symlink_to(tmp_path / "secret.html")
    async with frontend_client(web) as http:
        markdown = {"accept": "text/markdown, text/html;q=0.9"}
        home = await http.get("/")
        assert (home.status_code, home.text) == (200, "<h1>Home</h1>")
        assert home.headers["vary"] == "Accept"
        assert (
            home.headers["link"]
            == '<./index.md>; rel="alternate"; type="text/markdown"'
        )
        assert home.headers["x-content-type-options"] == "nosniff"

        home_md = await http.get("/", headers=markdown)
        assert (home_md.status_code, home_md.text) == (200, "# Home\n")
        assert home_md.headers["content-type"].startswith("text/markdown")
        assert home_md.headers["vary"] == "Accept"

        css = await http.get("/style.css", headers=markdown)
        assert (css.status_code, css.text) == (200, "p {}")
        assert (await http.head("/style.css")).status_code == 200

        missing_md = await http.get("/docs/missing", headers=markdown)
        assert missing_md.status_code == 404
        assert missing_md.headers["content-type"].startswith("text/markdown")
        assert "[../index.md](../index.md)" in missing_md.text

        for path in ["/.private.html", "/escape.html", "/style.css.md", "/missing"]:
            assert (await http.get(path)).status_code == 404, path
        assert (await http.post("/")).status_code == 404


def test_load_supports_absolute_paths(tmp_path):
    script = tmp_path / "abs_server.py"
    script.write_text(
        "from __future__ import annotations\n"
        "from dataclasses import dataclass\n"
        "from mcp.server import MCPServer\n"
        "@dataclass\n"
        "class Config:\n"
        "    name: str\n"
        'server = MCPServer(Config(name="abs").name)\n'
    )
    loaded = load(str(script))
    assert loaded.server.name == "abs"

    broken = tmp_path / "broken_server.py"
    broken.write_text('raise RuntimeError("boom")\n')
    before = set(sys.modules)
    with pytest.raises(RuntimeError, match="boom"):
        load(str(broken))
    assert set(sys.modules) == before


class _Collector(BaseHTTPRequestHandler):
    exports: ClassVar[list[bytes]] = []

    def do_POST(self):
        _Collector.exports.append(self.rfile.read(int(self.headers["content-length"])))
        self.send_response(200)
        self.end_headers()

    def log_message(self, *args):
        pass


def test_python_m_holon_serve_runs_an_entry_with_a_16_kib_context_exports_its_spans_and_stops_on_sigterm(
    tmp_path,
):
    (tmp_path / "src").mkdir()
    (tmp_path / "web").mkdir()
    (tmp_path / "web/index.html").write_text("<p>Home</p>")
    (tmp_path / "src/server.py").write_text(
        """from mcp.server import MCPServer

server = MCPServer("large")

@server.tool()
def ping() -> str:
    return "pong"

frontend = "web"
"""
    )
    with socket.socket() as reserved:
        reserved.bind(("127.0.0.1", 0))
        port = reserved.getsockname()[1]
    _Collector.exports.clear()
    collector = HTTPServer(("127.0.0.1", 0), _Collector)
    Thread(target=collector.serve_forever, daemon=True).start()
    process = subprocess.Popen(
        [sys.executable, "-m", "holon.serve", "src/server.py"],
        cwd=tmp_path,
        env={
            **os.environ,
            "PORT": str(port),
            "OTEL_EXPORTER_OTLP_ENDPOINT": f"http://127.0.0.1:{collector.server_port}",
        },
    )

    async def exercise():
        origin = f"http://127.0.0.1:{port}"
        async with httpx2.AsyncClient() as http:
            while True:
                try:
                    home = await http.get(origin)
                    break
                except httpx2.ConnectError:
                    await asyncio.sleep(0.05)
        assert home.text == "<p>Home</p>"
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        head = f"GET / HTTP/1.1\r\nhost: app\r\nx-holon-context: {'a' * 16384}\r\n"
        writer.write(head.encode())
        await writer.drain()
        await asyncio.sleep(0.1)
        writer.write(b"\r\n")
        assert (await reader.readline()).startswith(b"HTTP/1.1 200")
        writer.close()
        async with (
            Client(origin + "/mcp", mode=LATEST_PROTOCOL_VERSION) as client,
            client.listen(tools_list_changed=True) as subscription,
        ):
            await client.call_tool("ping", {})
            process.send_signal(signal.SIGTERM)
            async for _ in subscription:
                pass

    try:
        asyncio.run(asyncio.wait_for(exercise(), timeout=20))
        process.wait(timeout=10)
    finally:
        process.kill()
        collector.shutdown()
    exported = {
        span.name
        for body in _Collector.exports
        for spans in ExportTraceServiceRequest.FromString(body).resource_spans
        for scoped in spans.scope_spans
        for span in scoped.spans
    }
    assert "tools/call ping" in exported
