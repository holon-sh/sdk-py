import asyncio
import os
import signal
import socket
import subprocess
import sys
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from threading import Thread
from typing import Annotated, ClassVar

import httpx2
import pytest
from generated import index
from helpers import asynchronous, holon_context, served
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
from holon.client import Link
from holon.context import Caller, Principal, RequestContext, get_context
from holon.serve import App, _asgi, load
from holon.testing import connect

PERSON = {"iss": "https://id.example", "sub": "ann", "client_id": "web"}
PROFILE = {"email": "ann@example.com", "address": {"country": "US"}}
AGENT = {"sub": "agent", "act": {"sub": "scheduler"}}
CONTEXT, CALLER = "x-holon-context", "x-holon-caller"
REPORTER = "session/reporter"
TRACEPARENT = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
IDENTITY = {"name": "caller", "version": "1"}


def tool(name, **properties):
    return {"name": name, "inputSchema": {"type": "object", "properties": properties}}


async def call(url, name, headers):
    binding = {
        "endpoint": url,
        "http_client": lambda: httpx2.AsyncClient(headers=headers),
    }
    return await Dependency(Link(IDENTITY, {"peer": binding}), "peer").tools.call(name)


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
            await call(
                origin + path,
                "inspect",
                {**headers, **forged, "traceparent": TRACEPARENT},
            )
            admitted, token, names, trace = seen.pop()
            assert admitted == expected
            assert not token  # The signed context is not for the tool.
            assert not {n for n in names if n.startswith("x-holon-")}
            assert "authorization" not in names
            assert trace["traceparent"] == TRACEPARENT


@asynchronous
async def test_a_malformed_context_is_a_bad_request(monkeypatch):
    monkeypatch.setenv("HOLON_PLATFORM", "1")
    async with browsing(None) as http:
        for malformed in [
            [(CONTEXT, holon_context())] * 2,
            [(CALLER, REPORTER)] * 2,
            [(CONTEXT, "")],
            *(
                [(CALLER, bad)]
                for bad in (
                    "",
                    "reporter",
                    "UPPER/app",
                    "prod/-bad",
                    "prod/mcp",
                    "dev/app",
                )
            ),
            [(CONTEXT, holon_context(principal={"iss": "https://id.example"}))],
            [(CONTEXT, holon_context(principal={"iss": "", "sub": "ann"}))],
        ]:
            response = await http.post("/mcp", headers=malformed)
            assert (response.status_code, response.text) == (
                400,
                "Malformed Holon context\n",
            ), malformed


@asynchronous
async def test_outside_holon_the_same_headers_make_an_anonymous_request(monkeypatch):
    monkeypatch.delenv("HOLON_PLATFORM", raising=False)
    seen = []
    async with served(_asgi(App(inspector(seen)))) as origin:
        await call(
            origin + "/mcp",
            "inspect",
            {CONTEXT: holon_context(principal=PERSON), CALLER: REPORTER},
        )
    [(admitted, token, _, _)] = seen
    assert (admitted, token) == (RequestContext(None, None), None)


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
        return CallToolResult(
            is_error=True,
            content=[
                TextContent(type="text", text="Connect at https://example.com/auth")
            ],
        )

    @serving.tool()
    async def run() -> str:
        await job()
        return "ran"

    answer = answering.streamable_http_app(stateless_http=True)

    async def recording(scope, receive, send):
        if scope["type"] == "http":
            sent = Headers(scope=scope)
            received.add(
                tuple(
                    sent.get(n)
                    for n in (
                        "x-holon-subject",
                        "x-holon-actor",
                        CONTEXT,
                        "authorization",
                    )
                )
            )
        await answer(scope, receive, send)

    async def during(context, act):
        nonlocal job
        job = act
        received.clear()
        return await call(origin + "/mcp", "run", {CONTEXT: context}), set(received)

    async def after(context, act):
        async def outlive():
            await ended.wait()
            await act()

        async def start():
            background.append(asyncio.create_task(outlive()))

        await during(context, start)

    ann, anonymous = holon_context(principal=PERSON), holon_context()
    servers = {"peer": [tool("ping"), tool("fail")]}
    apps, nobody = index(Link(IDENTITY), servers), (None, None, None, "Bearer secret")
    async with served(recording) as peer_origin:
        monkeypatch.setenv("PEER_MCP_URL", peer_origin + "/mcp")
        explicit = index(
            Link(IDENTITY, {"peer": {"endpoint": peer_origin + "/mcp"}}), servers
        )
        async with served(_asgi(App(serving))) as origin:
            for view, expected in [
                (apps, (None, None, ann, "Bearer secret")),
                (apps.act_as("bob", actor="  "), ("bob", None, None, "Bearer secret")),
                (apps.act_as("bob", actor="hr"), ("bob", "hr", None, "Bearer secret")),
                (apps.as_app().using(timeout=5), nobody),
                (explicit, (None, None, None, None)),
            ]:
                assert (await during(ann, view.peer.ping))[1] == {expected}
            with monkeypatch.context() as unset:
                unset.setenv("PEER_MCP_TOKEN", "")
                assert (await during(ann, apps.peer.ping))[1] == {
                    (None, None, ann, None)
                }
            errored, _ = await during(ann, apps.peer.fail)
            assert (
                errored.is_error
                and "https://example.com/auth" in errored.content[0].text
            )
            refused, reached = await during(
                holon_context(principal=PERSON, exp=1), apps.peer.ping
            )
            assert refused.is_error and not reached
            assert "identity has expired" in refused.content[0].text
            received.clear()
            with pytest.raises(RuntimeError):  # On the platform, but in no request.
                await apps.peer.ping()
            assert not received
            for context, view in (
                (ann, apps),
                (ann, apps.act_as("bob")),
                (anonymous, apps),
            ):
                await after(context, view.peer.ping)
        received.clear()
        ended.set()
        outcomes = await asyncio.gather(*background, return_exceptions=True)
        assert [type(o) for o in outcomes] == [RuntimeError, type(None), type(None)]
        assert received == {("bob", None, None, "Bearer secret"), nobody}
    with pytest.raises(ValueError):
        apps.act_as("   ")
    with pytest.raises(TypeError):
        explicit.act_as("bob")


@asynchronous
async def test_a_peer_that_redirects_is_not_followed(monkeypatch):
    reached = []

    async def moved(scope, receive, send):
        reached.append(scope["path"])
        await RedirectResponse("/elsewhere", 307)(scope, receive, send)

    async with served(moved) as origin:
        monkeypatch.setenv("PEER_MCP_URL", origin + "/mcp")
        with pytest.raises(MCPError):
            await Dependency(Link(IDENTITY), "peer").tools.call("ping")
    assert reached == ["/mcp"]


@asynchronous
async def test_as_app_callers_are_not_authenticated_users_and_do_not_share_request_state():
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

    async with connect(server, caller=Caller("alpha", "production")) as alpha:
        asked = await alpha.tools.call("unlock")
        [key] = asked.input_requests
        confirmed = {
            "request_state": asked.request_state,
            "input_responses": {
                key: ElicitResult(action="accept", content={"ok": True})
            },
        }
        with pytest.raises(MCPError):
            await alpha.as_(None, caller=Caller("gamma", "production")).tools.call(
                "unlock", **confirmed
            )
        assert authenticated == []
        await alpha.tools.call("unlock", **confirmed)
        assert authenticated == [False]


@asynchronous
async def test_x_mcp_header_params_are_sent_on_tool_calls():
    seen = []
    server = MCPServer("routed")

    @server.tool()
    def query(ctx: Context, tenant: str) -> str:
        seen.append(ctx.headers.get("mcp-param-tenant"))
        return tenant

    tenant = {"type": "string", "x-mcp-header": "Tenant"}
    async with connect(server) as client:
        link = Link(IDENTITY, {"routed": client.binding})
        apps = index(link, {"routed": [tool("query", tenant=tenant)]})
        await apps.routed.query(tenant="acme")
    assert seen == ["acme"]


def browsing(directory):
    """An HTTP client of a server whose frontend is ``directory``."""
    transport = httpx2.ASGITransport(app=_asgi(App(MCPServer("site"), directory)))
    return httpx2.AsyncClient(transport=transport, base_url="http://app")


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
        async with browsing(directory) as http:
            home = await http.get("/")
            assert (home.status_code, home.text) == (200, "<h1>Home</h1>")
            assert home.headers["vary"] == "Accept"
            assert (
                home.headers["link"]
                == '<./index.md>; rel="alternate"; type="text/markdown"'
            )
            assert home.headers["x-content-type-options"] == "nosniff"
            home_md = await http.get("/", headers=markdown)
            assert (home_md.status_code, home_md.text, home_md.headers["vary"]) == (
                200,
                "# Home\n",
                "Accept",
            )
            assert home_md.headers["content-type"].startswith("text/markdown")
            css = await http.get("/style.css", headers=markdown)
            assert (css.status_code, css.text) == (200, "p {}")
            assert (await http.head("/style.css")).status_code == 200
            missing_md = await http.get("/docs/missing", headers=markdown)
            assert (
                missing_md.status_code == 404
                and "[../index.md](../index.md)" in missing_md.text
            )
            assert missing_md.headers["content-type"].startswith("text/markdown")
            for path in ("/.private.html", "/escape.html", "/secret.html"):
                assert (await http.get(path)).status_code == 404, path
            assert (await http.post("/")).status_code == 404

    escaped = tmp_path / "escaped"
    escaped.mkdir()
    (escaped / "web").symlink_to(web)
    async with browsing(escaped) as http:
        assert (await http.get("/")).status_code == 404

    for name, files, checks in [
        (
            "flat",
            {"index.html": "<h1>Flat</h1>", "web/index.html": "<h1>Subpage</h1>"},
            [("/", "<h1>Flat</h1>"), ("/web/", "<h1>Subpage</h1>")],
        ),
        (
            "indexless_split",
            {"mcp/index.html": "<h1>MCP</h1>", "web/guide.html": "<p>Guide</p>"},
            [("/guide.html", "<p>Guide</p>")],
        ),
        (
            "indexless_flat",
            {"web/guide.html": "<p>Sub</p>", "guide.html": "<p>Flat</p>"},
            [("/guide.html", "<p>Flat</p>")],
        ),
    ]:
        root = tmp_path / name
        for rel, body in files.items():
            target = root / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(body)
        async with browsing(root) as http:
            for path, expected in checks:
                resp = await http.get(path)
                assert (resp.status_code, resp.text) == (200, expected)


def test_load_serves_an_app_and_the_page_it_names(tmp_path):
    entry = tmp_path / "orders.py"
    source = (
        "from __future__ import annotations\nfrom dataclasses import dataclass\n"
        "from holon.app import App\nfrom pathlib import Path\n"
        "@dataclass\nclass Config:\n    name: str\nserver = 'not an MCPServer'\n"
        "app = App(Config('orders').name, version='1', description='Orders', page=Path('dist'))\n"
    )
    for added, frontend in (("", "dist"), ("frontend = 'custom'\n", "custom")):
        entry.write_text(source + added)
        loaded = load(str(entry))
        assert (loaded.server.name, loaded.frontend) == (
            "orders",
            Path(frontend).absolute(),
        )
    entry.write_text("from mcp.server import MCPServer\nserver = MCPServer('plain')\n")
    assert load(str(entry)).frontend is None
    entry.write_text("from mcp.server import MCPServer\napp = MCPServer('plain')\n")
    with pytest.raises(TypeError, match="must define server"):
        load(str(entry))


@asynchronous
async def test_a_call_to_another_app_ends_when_the_caller_it_was_made_for_hangs_up(
    monkeypatch,
):
    peer, app = MCPServer("peer"), MCPServer("app")
    ended, kept = [], []

    @peer.tool()
    async def slow(name: str) -> str:
        try:
            await asyncio.sleep(0.6)
        except asyncio.CancelledError:
            ended.append(name)
            raise
        return name

    @app.tool()
    async def fan_out() -> None:
        for name, reached in (("held", apps), ("own", apps.as_app())):
            kept.append(asyncio.create_task(reached.peer.slow(name=name)))
        await asyncio.wait(kept)

    apps = index(Link(IDENTITY), {"peer": [tool("slow")]})
    monkeypatch.setenv("HOLON_PLATFORM", "1")
    async with served(_asgi(App(peer))) as at, served(_asgi(App(app))) as origin:
        monkeypatch.setenv("PEER_MCP_URL", f"{at}/mcp")
        bound = {"app": {"endpoint": f"{origin}/mcp"}}
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.3):
                await Dependency(Link(IDENTITY, bound), "app").tools.call("fan_out")
        held, own = kept
        with pytest.raises(RuntimeError, match="act_as"):
            await held
        assert (await own).structured_content == {"result": "own"}
    assert ended == ["held"]


class _Collector(BaseHTTPRequestHandler):
    exports: ClassVar[list[bytes]] = []

    def do_POST(self):
        _Collector.exports.append(self.rfile.read(int(self.headers["content-length"])))
        self.send_response(200)
        self.end_headers()

    def log_message(self, *args): ...


def test_python_m_holon_serve_runs_an_entry_with_a_16_kib_context_exports_its_spans_and_finishes_its_calls_on_sigterm(
    tmp_path,
):
    for sub in ("src", "web"):
        (tmp_path / sub).mkdir()
    (tmp_path / "web/index.html").write_text("<p>Home</p>")
    (tmp_path / "src/server.py").write_text(
        "import asyncio\nfrom pathlib import Path\nfrom mcp.server import MCPServer\n"
        "server, frontend = MCPServer('large'), 'web'\n"
        "@server.tool()\nasync def ping() -> str:\n"
        "    Path('started').touch()\n    await asyncio.sleep(1.5)\n    return 'pong'\n"
    )
    with socket.socket() as reserved:
        reserved.bind(("127.0.0.1", 0))
        port = reserved.getsockname()[1]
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
        writer.write(
            f"GET / HTTP/1.1\r\nhost: app\r\nx-holon-context: {'a' * 16384}\r\n".encode()
        )
        await writer.drain()
        await asyncio.sleep(0.1)
        writer.write(b"\r\n")
        assert (await reader.readline()).startswith(b"HTTP/1.1 200")
        writer.close()
        async with (
            Client(origin + "/mcp", mode=LATEST_PROTOCOL_VERSION) as client,
            client.listen(tools_list_changed=True) as subscription,
        ):
            await client.list_tools()
            calling = asyncio.create_task(client.call_tool("ping", {}))
            while not (tmp_path / "started").exists():
                await asyncio.sleep(0.05)
            process.send_signal(signal.SIGTERM)
            async for _ in subscription:
                pass
            assert (await calling).structured_content == {"result": "pong"}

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
