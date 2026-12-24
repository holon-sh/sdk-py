import asyncio
import os
import signal
import socket
import subprocess
import sys
from functools import cache
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from threading import Thread
from typing import Annotated, ClassVar

import httpx2
import pytest
from generated import generated
from helpers import asynchronous, holon_context, mcp_request, served
from mcp import Client
from mcp.server import MCPServer
from mcp.server.auth.middleware.auth_context import get_access_token
from mcp.server.mcpserver import Context, Elicit, Resolve
from mcp.shared.exceptions import MCPError
from mcp.types import (
    LATEST_PROTOCOL_VERSION,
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
from starlette.responses import RedirectResponse

from holon.client import App as Dependency
from holon.context import Caller, Principal, RequestContext, get_context
from holon.serve import App, _admit, _asgi, load

PERSON = {"iss": "https://id.example", "sub": "ann", "client_id": "web"}
PROFILE = {"email": "ann@example.com", "address": {"country": "US"}}
AGENT = {"sub": "agent", "act": {"sub": "scheduler"}}
CONTEXT, CALLER = "x-holon-context", "x-holon-caller"
REPORTER = "session/reporter"
TRACEPARENT = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
IDENTITY = {"name": "caller", "version": "1"}


@cache
def tools(*names):
    listed = [{"name": name, "inputSchema": {"type": "object"}} for name in names]
    return generated(*listed)


async def call(url, tool, headers, options=None):
    binding = {
        "endpoint": url,
        "http_client": lambda: httpx2.AsyncClient(headers=headers),
    }
    peer = Dependency(IDENTITY, "peer", tools(tool), {"peer": binding})
    return await peer.call_tool(getattr(peer.Tools, tool), options)


def inspector(seen):
    server = MCPServer("inspector")

    @server.tool()
    async def inspect(ctx: Context) -> str:
        # What a tool does to its context changes neither the token nor the next one.
        if (principal := get_context().principal) is not None:
            principal.scopes.append("admin")
            principal.claims.setdefault("address", {})["country"] = "XX"
            (principal.actor or {}).get("act", {})["sub"] = "eve"
        trace = {}
        propagate.inject(trace)
        access = get_access_token()
        seen.append((get_context(), access and access.token, ctx.headers, trace))
        return "seen"

    return server


@asynchronous
async def test_inside_holon_a_tool_sees_whom_the_waypoint_admitted_and_not_the_headers_that_said_so(
    monkeypatch,
):
    monkeypatch.setenv("HOLON_PLATFORM", "1")
    person = {**PERSON, "scope": " read  write ", "claims": PROFILE, "act": AGENT}
    bare = {**PERSON, "claims": None, "act": None}
    ann = ("https://id.example", "ann", "web")
    reporter = Caller("reporter", "session")
    forged = {"x-holon-other": "forged", "authorization": "Bearer forged"}
    seen = []
    async with served(_asgi(App(inspector(seen)))) as origin:
        for path, headers, expected in [
            (
                "/mcp",
                {CONTEXT: holon_context(principal=person)},
                RequestContext(
                    Principal(*ann, ["read", "write"], PROFILE, AGENT), None
                ),
            ),
            (
                "/mcp/inspector",
                {CONTEXT: holon_context(principal=bare), CALLER: REPORTER},
                RequestContext(Principal(*ann, [], {}), reporter),
            ),
            ("/mcp", {CALLER: REPORTER}, RequestContext(None, reporter)),
        ]:
            headers = {**headers, **forged, "traceparent": TRACEPARENT}
            await call(origin + path, "inspect", headers)
            admitted, token, names, trace = seen.pop()
            assert admitted == expected
            assert not token  # The signed context is not for the tool.
            assert not {n for n in names if n.startswith("x-holon-")}
            assert "authorization" not in names
            assert trace["traceparent"] == TRACEPARENT


@asynchronous
async def test_a_malformed_context_is_a_bad_request(monkeypatch):
    monkeypatch.setenv("HOLON_PLATFORM", "1")
    discover = mcp_request("server/discover", {})
    async with (
        served(_asgi(App(MCPServer("strict")))) as origin,
        httpx2.AsyncClient() as http,
    ):
        reserved_apps = (
            "api",
            "default",
            "auth",
            "connections",
            "mcp",
            "v2",
            "registry",
            ".well-known",
            "me",
            "upload-grants",
            "values",
            "config",
            "sessions",
            "platform",
            "egress",
            "identity",
            "mcpb",
            "v0.1",
            "llms.txt",
        )
        reserved_sessions = ("dev", "admin", "console")
        for malformed in [
            [(CONTEXT, holon_context())] * 2,
            [(CALLER, REPORTER)] * 2,
            [(CALLER, "reporter")],
            [(CALLER, "UPPER/app")],
            [(CALLER, "prod/-bad")],
            [(CALLER, "prod/bad-")],
            [(CALLER, f"prod/{'a' * 50}")],
            [(CALLER, f"{'a' * 64}/app")],
            *([(CALLER, f"production/{app}")] for app in reserved_apps),
            *([(CALLER, f"{session}/tasks")] for session in reserved_sessions),
            [(CONTEXT, holon_context(principal={"iss": "https://id.example"}))],
            [(CONTEXT, holon_context(principal={"iss": "", "sub": "ann"}))],
        ]:
            headers = [*malformed, *discover["headers"].items()]
            response = await http.post(
                origin + "/mcp", json=discover["json"], headers=headers
            )
            assert response.status_code == 400, malformed
    with pytest.raises(ValueError):
        _admit([(b"x-holon-caller", b"prod/app\n")])


@asynchronous
async def test_outside_holon_the_same_headers_make_an_anonymous_request(monkeypatch):
    monkeypatch.delenv("HOLON_PLATFORM", raising=False)
    seen = []
    async with served(_asgi(App(inspector(seen)))) as origin:
        headers = {CONTEXT: holon_context(principal=PERSON), CALLER: REPORTER}
        await call(origin + "/mcp", "inspect", headers)
    [(admitted, token, _, _)] = seen
    assert admitted == RequestContext(None, None)
    assert token is None


@asynchronous
async def test_a_peer_learns_whom_a_call_is_for_and_no_call_outlives_its_caller(
    monkeypatch,
):
    monkeypatch.setenv("HOLON_PLATFORM", "1")
    monkeypatch.setenv("PEER_MCP_TOKEN", "secret")
    answering, serving = MCPServer("peer"), MCPServer("caller")
    received, background, ended, job = set(), [], asyncio.Event(), None

    @answering.tool()
    def ping() -> str:
        return "pong"

    @answering.tool()
    def fail() -> CallToolResult:
        text = TextContent(type="text", text="Connect at https://example.com/auth")
        return CallToolResult(is_error=True, content=[text])

    @serving.tool()
    async def run() -> str:
        await job()
        return "ran"

    answer = answering.streamable_http_app(stateless_http=True)

    async def recording(scope, receive, send):
        if scope["type"] == "http":
            sent = Headers(scope=scope)
            names = ("x-holon-subject", "x-holon-actor", CONTEXT, "authorization")
            received.add(tuple(sent.get(name) for name in names))
        await answer(scope, receive, send)

    async def during(context, act):
        """Run ``act`` in a request with ``context``; return its result and what the peer got."""
        nonlocal job
        job = act
        received.clear()
        result = await call(origin + "/mcp", "run", {CONTEXT: context})
        return result, set(received)

    async def after(context, act):
        """Start ``act`` in a request with ``context``, to go on once the request has ended."""

        async def outlive():
            await ended.wait()
            await act()

        async def start():
            background.append(asyncio.create_task(outlive()))

        await during(context, start)

    ann, anonymous = holon_context(principal=PERSON), holon_context()
    peer = Dependency(IDENTITY, "peer", tools("ping", "fail"))
    nobody = (None, None, None, "Bearer secret")
    async with served(recording) as peer_origin:
        monkeypatch.setenv("PEER_MCP_URL", peer_origin + "/mcp")
        bound = {"peer": {"endpoint": peer_origin + "/mcp"}}
        explicit = Dependency(IDENTITY, "peer", tools("ping"), bound)
        async with served(_asgi(App(serving))) as origin:
            for view, expected in [
                (peer, (None, None, ann, "Bearer secret")),
                (peer.act_as("bob", actor="  "), ("bob", None, None, "Bearer secret")),
                (peer.act_as("bob", actor="hr"), ("bob", "hr", None, "Bearer secret")),
                (peer.as_app(), nobody),
                (explicit, (None, None, None, None)),
            ]:
                assert (await during(ann, view.tools.ping))[1] == {expected}
            with monkeypatch.context() as unset:
                unset.setenv("PEER_MCP_TOKEN", "")
                _, reached = await during(ann, peer.tools.ping)
                assert reached == {(None, None, ann, None)}

            # A peer's error keeps its detail through a tool that does not catch it.
            errored, _ = await during(ann, peer.tools.fail)
            assert errored.is_error
            assert "https://example.com/auth" in errored.content[0].text

            expired = holon_context(principal=PERSON, exp=1)
            refused, reached = await during(expired, peer.tools.ping)
            assert refused.is_error and not reached

            received.clear()
            with pytest.raises(RuntimeError):  # On the platform, but in no request.
                await peer.tools.ping()
            assert not received

            bob = peer.act_as("bob")
            for context, view in [(ann, peer), (ann, bob), (anonymous, peer)]:
                await after(context, view.tools.ping)

        received.clear()
        ended.set()
        outcomes = await asyncio.gather(*background, return_exceptions=True)
        assert [type(outcome) for outcome in outcomes] == [
            RuntimeError,
            *[type(None)] * 2,
        ]
        assert received == {("bob", None, None, "Bearer secret"), nobody}

    with pytest.raises(ValueError):
        peer.act_as("   ")
    with pytest.raises(TypeError):
        explicit.act_as("bob")


@asynchronous
async def test_a_peer_that_redirects_is_not_followed(monkeypatch):
    reached = []

    async def moved(scope, receive, send):
        reached.append(scope["path"])
        await RedirectResponse("/elsewhere", 307)(scope, receive, send)

    async with served(moved, lifespan="off") as origin:
        monkeypatch.setenv("PEER_MCP_URL", origin + "/mcp")
        with pytest.raises(MCPError):
            await Dependency(IDENTITY, "peer", tools("ping")).tools.ping()
    assert reached == ["/mcp"]


@asynchronous
async def test_as_app_callers_are_not_authenticated_users_and_do_not_share_request_state(
    monkeypatch,
):
    monkeypatch.setenv("HOLON_PLATFORM", "1")
    authenticated = []
    server = MCPServer("vault")

    class Confirm(BaseModel):
        ok: bool

    def ask() -> Elicit[Confirm]:
        return Elicit("confirm?", Confirm)

    @server.tool()
    async def unlock(ctx: Context, choice: Annotated[Confirm, Resolve(ask)]) -> str:
        authenticated.append(ctx.request_context.request.user.is_authenticated)
        return "unlocked"

    alpha, gamma = {CALLER: "production/alpha"}, {CALLER: "production/gamma"}
    async with served(_asgi(App(server))) as origin:
        asked = await call(origin + "/mcp", "unlock", alpha)
        [key] = asked.input_requests
        confirmed = {
            "request_state": asked.request_state,
            "input_responses": {
                key: ElicitResult(action="accept", content={"ok": True})
            },
        }
        with pytest.raises(MCPError):
            await call(origin + "/mcp", "unlock", gamma, confirmed)
        assert authenticated == []
        await call(origin + "/mcp", "unlock", alpha, confirmed)
        assert authenticated == [False]


@asynchronous
async def test_x_mcp_header_params_are_sent_on_tool_calls(monkeypatch):
    seen = []
    server = MCPServer("routed")

    @server.tool()
    def query(ctx: Context, tenant: str) -> str:
        seen.append(ctx.headers.get("mcp-param-tenant"))
        return tenant

    properties = {"tenant": {"type": "string", "x-mcp-header": "Tenant"}}
    routed = {
        "name": "query",
        "inputSchema": {"type": "object", "properties": properties},
    }
    async with served(_asgi(App(server))) as origin:
        monkeypatch.setenv("ROUTED_MCP_URL", origin + "/mcp")
        await Dependency(IDENTITY, "routed", generated(routed)).tools.query(
            tenant="acme"
        )
    assert seen == ["acme"]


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
    markdown = {"accept": "text/markdown, text/html;q=0.9"}
    for directory in (web, tmp_path):
        transport = httpx2.ASGITransport(app=_asgi(App(MCPServer("site"), directory)))
        async with httpx2.AsyncClient(
            transport=transport, base_url="http://app"
        ) as http:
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

            for path in ["/.private.html", "/escape.html", "/secret.html"]:
                assert (await http.get(path)).status_code == 404, path
            assert (await http.post("/")).status_code == 404

    escaped = tmp_path / "escaped"
    escaped.mkdir()
    (escaped / "web").symlink_to(web)
    transport = httpx2.ASGITransport(app=_asgi(App(MCPServer("site"), escaped)))
    async with httpx2.AsyncClient(transport=transport, base_url="http://app") as http:
        assert (await http.get("/")).status_code == 404

    flat = tmp_path / "flat"
    (flat / "web").mkdir(parents=True)
    (flat / "index.html").write_text("<h1>Flat</h1>")
    (flat / "web/index.html").write_text("<h1>Subpage</h1>")
    (flat / "web/asset.js").write_text("flat")
    transport = httpx2.ASGITransport(app=_asgi(App(MCPServer("site"), flat)))
    async with httpx2.AsyncClient(transport=transport, base_url="http://app") as http:
        assert (await http.get("/")).text == "<h1>Flat</h1>"
        assert (await http.get("/web/")).text == "<h1>Subpage</h1>"
        assert (await http.get("/web/asset.js")).text == "flat"

    indexless_split = tmp_path / "indexless_split"
    (indexless_split / "mcp").mkdir(parents=True)
    (indexless_split / "web").mkdir()
    (indexless_split / "mcp/index.html").write_text("<h1>MCP</h1>")
    (indexless_split / "web/guide.html").write_text("<p>Guide</p>")
    transport = httpx2.ASGITransport(app=_asgi(App(MCPServer("site"), indexless_split)))
    async with httpx2.AsyncClient(transport=transport, base_url="http://app") as http:
        guide = await http.get("/guide.html")
        assert (guide.status_code, guide.text) == (200, "<p>Guide</p>")

    indexless_flat = tmp_path / "indexless_flat"
    (indexless_flat / "web").mkdir(parents=True)
    (indexless_flat / "guide.html").write_text("<p>Flat</p>")
    (indexless_flat / "web/logo.svg").write_text("<svg/>")
    transport = httpx2.ASGITransport(app=_asgi(App(MCPServer("site"), indexless_flat)))
    async with httpx2.AsyncClient(transport=transport, base_url="http://app") as http:
        assert (await http.get("/guide.html")).text == "<p>Flat</p>"
        assert (await http.get("/web/logo.svg")).text == "<svg/>"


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


def test_load_serves_an_app_and_the_page_it_names(tmp_path):
    entry = tmp_path / "orders.py"
    source = (
        "from holon.app import App\n"
        "from pathlib import Path\n"
        "server = 'not an MCPServer'\n"
        "app = App('orders', version='1', description='Orders', page=Path('dist'))\n"
    )
    for added, frontend in [("", "dist"), ("frontend = 'custom'\n", "custom")]:
        entry.write_text(source + added)
        loaded = load(str(entry))
        assert loaded.server.name == "orders"
        assert loaded.frontend == Path(frontend).absolute()
    entry.write_text("from mcp.server import MCPServer\napp = MCPServer('plain')\n")
    with pytest.raises(TypeError, match="must define server"):
        load(str(entry))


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
