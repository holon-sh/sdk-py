import asyncio
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager, suppress
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from threading import Thread
from typing import Annotated, ClassVar

import httpx2
import pytest
from generated import contract, index
from helpers import IDENTITY, asynchronous, served, tool_def, txn_token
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

from holon._client import App as Dependency
from holon._client import Link
from holon.app import App as HolonApp
from holon.app import Caller, Principal, RequestContext, context, get_context
from holon.serve import App, _asgi, load
from holon.testing import connect, waypoint

ANN = {"format": "iss_sub", "iss": "https://id.example", "sub": "ann"}
PERSON = {"sub_id": ANN, "client_id": "web"}
PROFILE = {"email": "ann@example.com", "address": {"country": "US"}}
AGENT = {"sub": "agent", "act": {"sub": "scheduler"}}
TOKEN, CALLER = "txn-token", "x-holon-caller"
REPORTER = "session/reporter"
TRACEPARENT = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"


async def call(url, name, headers):
    binding = {
        "endpoint": url,
        "http_client": lambda: httpx2.AsyncClient(headers=headers),
    }
    peer = Dependency(Link(IDENTITY, {"peer": binding}), "peer")
    return await peer.tools.call(name)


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
        seen.append((get_context(), access, ctx.headers, trace))
        return "seen"

    return server


@asynchronous
async def test_inside_holon_a_tool_sees_whom_the_waypoint_admitted_and_not_the_headers_that_said_so(
    monkeypatch,
):
    monkeypatch.setenv("HOLON_PLATFORM", "1")
    known = {"scope": " read  write ", "act": AGENT, "tctx": {"claims": PROFILE}}
    nobody = txn_token(sub="spiffe://holon/gateway", scope="read", tctx={})
    ann = ("https://id.example", "ann", "web")
    reporter = Caller("reporter", "session")
    forged = {
        "x-holon-other": "forged",
        "x-holon-subject": "forged-user",
        "x-holon-actor": "forged-actor",
        "authorization": "Bearer forged",
    }
    seen = []
    async with served(_asgi(App(inspector(seen)))) as origin:
        for path, headers, expected in [
            (
                "/mcp",
                {TOKEN: txn_token(**PERSON, **known)},
                RequestContext(
                    Principal(*ann, ["read", "write"], PROFILE, AGENT), None
                ),
            ),
            (
                "/mcp/inspector",
                {TOKEN: txn_token(**PERSON), CALLER: REPORTER},
                RequestContext(Principal(*ann, [], {}), reporter),
            ),
            ("/mcp", {TOKEN: nobody, CALLER: REPORTER}, RequestContext(None, reporter)),
            ("/mcp", {}, RequestContext(None, None)),
        ]:
            headers = {**headers, **forged, "traceparent": TRACEPARENT}
            await call(origin + path, "inspect", headers)
            admitted, access, names, trace = seen.pop()
            assert admitted == expected
            if access is not None:
                assert not access.token and (access.subject or not access.scopes)
            assert not {n for n in names if n.startswith("x-holon-")}
            assert not {"authorization", TOKEN} & {*names}
            assert trace["traceparent"] == TRACEPARENT


@asynchronous
async def test_a_malformed_context_is_a_bad_request(monkeypatch):
    monkeypatch.setenv("HOLON_PLATFORM", "1")
    async with browsing(None) as http:
        for malformed in [
            [(TOKEN, txn_token())] * 2,
            [(CALLER, REPORTER)] * 2,
            [(CALLER, "reporter")],
            [(CALLER, "UPPER/app")],
            [(CALLER, "prod/-bad")],
            [(CALLER, "prod/mcp")],
            [(CALLER, "dev/app")],
            [(TOKEN, "e30.e30")],
            [(TOKEN, "e30.e.e30")],
            [(TOKEN, txn_token(sub_id={"iss": "https://id.example"}))],
            [(TOKEN, txn_token(sub_id={"iss": "", "sub": "ann"}))],
        ]:
            response = await http.post("/mcp", headers=malformed)
            said = (response.status_code, response.text)
            assert said == (400, "Malformed Holon context\n"), malformed


@asynchronous
async def test_outside_holon_unverified_identity_headers_are_ignored_and_waypoint_translates_in_tests(
    monkeypatch,
):
    monkeypatch.delenv("HOLON_PLATFORM", raising=False)
    seen = []
    async with served(_asgi(App(inspector(seen)))) as origin:
        for headers in (
            {TOKEN: txn_token(**PERSON)},
            {
                "x-holon-subject": "ada",
                "x-holon-actor": "shop",
                CALLER: REPORTER,
                "authorization": "Bearer forged",
            },
        ):
            await call(origin + "/mcp", "inspect", headers)
            admitted, token, names, _ = seen.pop()
            assert admitted == RequestContext(None, None)
            assert token is None
            assert not {n for n in names if n.startswith("x-holon-")}
            assert not {"authorization", TOKEN} & {*names}

    reports = HolonApp("com.example/reports", version="1", description="Reports")

    @reports.fn.read
    def whoami() -> str:
        """Return caller owner."""
        return context().owner

    # Simulated waypoint in holon.testing translates act_as/caller and carries inherited identity.
    shop = HolonApp("com.example/shop", version="1", description="Shop")

    @shop.fn.read
    async def forward() -> str:
        """Forward the admitted caller to reports."""
        return await apps.reports.whoami()

    shop_caller = Caller("shop", "production")
    async with (
        served(waypoint(reports, caller=shop_caller)) as reports_origin,
        served(waypoint(shop, caller=Caller("gateway", "production"))) as shop_origin,
    ):
        monkeypatch.setenv("REPORTS_MCP_URL", f"{reports_origin}/mcp")
        monkeypatch.setenv("SHOP_MCP_URL", f"{shop_origin}/mcp")
        apps = index(
            Link({"name": "com.example/shop", "version": "1"}),
            {
                "reports": await contract(reports),
                "shop": await contract(shop),
            },
        )
        assert await apps.act_as("ada").reports.whoami() == "user:https://issuer.test:ada"
        assert await apps.as_app().reports.whoami() == shop_caller.identifier
        assert await apps.act_as("ada").shop.forward() == "user:https://issuer.test:ada"


@asynchronous
async def test_a_peer_learns_whom_a_call_is_for_and_no_call_outlives_its_caller(
    monkeypatch,
):
    monkeypatch.setenv("HOLON_PLATFORM", "1")
    monkeypatch.setenv("PEER_MCP_TOKEN", "secret")
    answering, serving = MCPServer("peer"), MCPServer("caller")
    received, background, ended, job = set(), [], asyncio.Event(), None
    traces = []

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
            names = ("x-holon-subject", "x-holon-actor", TOKEN, "authorization")
            received.add(tuple(sent.get(name) for name in names))
            traces.append(sent.get("traceparent"))
        await answer(scope, receive, send)

    async def during(context, act):
        """Run ``act`` in a request with ``context``; return its result and what the peer got."""
        nonlocal job
        job = act
        received.clear()
        headers = {TOKEN: context, "traceparent": TRACEPARENT}
        result = await call(origin + "/mcp", "run", headers)
        return result, set(received)

    async def after(context, act):
        """Start ``act`` in a request with ``context``, to go on once the request has ended."""

        async def outlive():
            await ended.wait()
            await act()

        async def start():
            background.append(asyncio.create_task(outlive()))

        await during(context, start)

    ann, anonymous = txn_token(**PERSON), txn_token()
    servers = {"peer": [tool_def("ping"), tool_def("fail")]}
    apps = index(Link(IDENTITY), servers)
    nobody = (None, None, None, "Bearer secret")
    async with served(recording) as peer_origin:
        monkeypatch.setenv("PEER_MCP_URL", peer_origin + "/mcp")
        bound = {"peer": {"endpoint": peer_origin + "/mcp"}}
        explicit = index(Link(IDENTITY, bound), servers)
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
                _, reached = await during(ann, apps.peer.ping)
                assert reached == {(None, None, ann, None)}
            assert traces[-1] == TRACEPARENT

            # A peer's error keeps its detail through a tool that does not catch it.
            errored, _ = await during(ann, apps.peer.fail)
            assert errored.is_error
            assert "https://example.com/auth" in errored.content[0].text

            expired = txn_token(**PERSON, exp=1)
            refused, reached = await during(expired, apps.peer.ping)
            assert refused.is_error and not reached
            assert "identity has expired" in refused.content[0].text

            received.clear()
            with pytest.raises(RuntimeError):  # On the platform, but in no request.
                await apps.peer.ping()
            assert not received

            bob = apps.act_as("bob")
            for ctx_token, view in [(ann, apps), (ann, bob), (anonymous, apps)]:
                await after(ctx_token, view.peer.ping)

        received.clear()
        ended.set()
        outcomes = await asyncio.gather(*background, return_exceptions=True)
        assert [type(outcome) for outcome in outcomes] == [
            RuntimeError,
            *[type(None)] * 2,
        ]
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
        gamma = alpha.as_(None, caller=Caller("gamma", "production"))
        with pytest.raises(MCPError):
            await gamma.tools.call("unlock", **confirmed)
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
        apps = index(link, {"routed": [tool_def("query", {"tenant": tenant})]})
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
    async with browsing(escaped) as http:
        assert (await http.get("/")).status_code == 404

    flat = tmp_path / "flat"
    (flat / "web").mkdir(parents=True)
    (flat / "index.html").write_text("<h1>Flat</h1>")
    (flat / "web/index.html").write_text("<h1>Subpage</h1>")
    async with browsing(flat) as http:
        assert (await http.get("/")).text == "<h1>Flat</h1>"
        assert (await http.get("/web/")).text == "<h1>Subpage</h1>"

    indexless_split = tmp_path / "indexless_split"
    (indexless_split / "mcp").mkdir(parents=True)
    (indexless_split / "web").mkdir()
    (indexless_split / "mcp/index.html").write_text("<h1>MCP</h1>")
    (indexless_split / "web/guide.html").write_text("<p>Guide</p>")
    async with browsing(indexless_split) as http:
        guide = await http.get("/guide.html")
        assert (guide.status_code, guide.text) == (200, "<p>Guide</p>")

    indexless_flat = tmp_path / "indexless_flat"
    (indexless_flat / "web").mkdir(parents=True)
    (indexless_flat / "guide.html").write_text("<p>Flat</p>")
    async with browsing(indexless_flat) as http:
        assert (await http.get("/guide.html")).text == "<p>Flat</p>"


def test_load_serves_an_app_and_the_page_it_names(tmp_path):
    entry = tmp_path / "orders.py"
    source = (
        "from __future__ import annotations\n"
        "from dataclasses import dataclass\n"
        "from holon.app import App\n"
        "from pathlib import Path\n"
        "@dataclass\n"
        "class Config:\n"
        "    name: str\n"
        "server = 'not an MCPServer'\n"
        "name = Config('orders').name\n"
        "app = App(name, version='1', description='Orders', page=Path('dist'))\n"
    )
    for added, frontend in [("", "dist"), ("frontend = 'custom'\n", "custom")]:
        entry.write_text(source + added)
        loaded = load(str(entry))
        assert loaded.server.name == "orders"
        assert loaded.frontend == Path(frontend).absolute()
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
        for name, reached in [("held", apps), ("own", apps.as_app())]:
            kept.append(asyncio.create_task(reached.peer.slow(name=name)))
        await asyncio.wait(kept)

    apps = index(Link(IDENTITY), {"peer": [tool_def("slow")]})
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

    def log_message(self, *args):
        pass


@contextmanager
def _span_collector():
    _Collector.exports.clear()
    collector = HTTPServer(("127.0.0.1", 0), _Collector)
    Thread(target=collector.serve_forever, daemon=True).start()
    try:
        yield f"http://127.0.0.1:{collector.server_port}"
    finally:
        collector.shutdown()


def _exported_spans() -> set[str]:
    return {
        span.name
        for body in _Collector.exports
        for spans in ExportTraceServiceRequest.FromString(body).resource_spans
        for scoped in spans.scope_spans
        for span in scoped.spans
    }


def test_python_m_holon_serve_runs_an_entry_and_exports_spans(tmp_path):
    (tmp_path / "src").mkdir()
    (tmp_path / "web").mkdir()
    (tmp_path / "web/index.html").write_text("<p>Home</p>")
    (tmp_path / "src/server.py").write_text(
        """import asyncio
from pathlib import Path

from holon.app import App

app = App("large", version="1", description="Large")

@app.fn.read
async def ping() -> str:
    \"\"\"Ping slowly.\"\"\"
    Path("started").touch()
    await asyncio.sleep(1.5)
    return "pong"

frontend = "web"
"""
    )
    with socket.socket() as reserved:
        reserved.bind(("127.0.0.1", 0))
        port = reserved.getsockname()[1]
    with _span_collector() as endpoint:
        process = subprocess.Popen(
            [sys.executable, "-m", "holon.serve", "src/server.py"],
            cwd=tmp_path,
            env={
                **os.environ,
                "PORT": str(port),
                "OTEL_EXPORTER_OTLP_ENDPOINT": endpoint,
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
            head = f"GET / HTTP/1.1\r\nhost: app\r\ntxn-token: {'a' * 16384}\r\n"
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
    assert "tools/call ping" in _exported_spans()


def test_python_m_holon_serve_zygote_reloads_and_isolates_workers(tmp_path):
    body = (
        "import os, helper\n"
        "from holon.app import App\n"
        'print("startup banner")\n'
        'app = App("zygote-app", version="1", description="Zygote test")\n'
        "@app.fn.read\n"
        "def version() -> str:\n"
        '    """Return the loaded version."""\n'
        "    return f\"{TAG}:{helper.VALUE}:{os.environ.get('GREETING', 'unset')}\"\n"
    )
    (tmp_path / "helper.py").write_text('VALUE = "h1"\n')
    (tmp_path / "server.py").write_text('TAG = "v1"\n' + body)
    stderr_log = tmp_path / "zygote.stderr"
    with (
        _span_collector() as endpoint,
        tempfile.TemporaryDirectory(prefix="hz-") as d,
        stderr_log.open("wb") as err,
    ):
        sock = Path(d) / "z.sock"
        cmd = [sys.executable, "-m", "holon.serve", "--zygote", str(sock)]
        env = {**os.environ, "PYTHONDONTWRITEBYTECODE": "1", "GREETING": "inherited"}
        out_r, out_w = os.pipe()
        try:
            try:
                os.set_blocking(out_w, False)
                with suppress(BlockingIOError):
                    while os.write(out_w, b"x" * 4096):
                        pass
                os.set_blocking(out_w, True)
                process = subprocess.Popen(
                    cmd,
                    cwd=tmp_path,
                    env=env,
                    stdout=out_w,
                    stderr=err,
                    start_new_session=True,
                )
            finally:
                os.close(out_w)
            workers: list[int] = []

            async def read_version(port: int) -> str:
                async with Client(
                    f"http://127.0.0.1:{port}/mcp", mode=LATEST_PROTOCOL_VERSION
                ) as client:
                    return (await client.call_tool("version", {})).structured_content[
                        "result"
                    ]

            async def exercise() -> int:
                transport = httpx2.AsyncHTTPTransport(uds=str(sock))
                async with httpx2.AsyncClient(
                    transport=transport, base_url="http://zygote"
                ) as control:
                    while True:
                        assert process.poll() is None
                        try:
                            if (health := await control.get("/health")).status_code == 200:
                                break
                        except httpx2.ConnectError:
                            await asyncio.sleep(0.02)
                    assert health.json() == {"pid": process.pid}

                    occupied = await asyncio.create_subprocess_exec(
                        *cmd,
                        cwd=tmp_path,
                        env=env,
                        stdout=asyncio.subprocess.DEVNULL,
                        stderr=asyncio.subprocess.DEVNULL,
                    )
                    assert await occupied.wait() != 0
                    assert (await control.get("/health")).json() == {"pid": process.pid}

                    async def reload(**payload: object) -> httpx2.Response:
                        return await control.post(
                            "/reload", json={"entry": "server.py", **payload}
                        )

                    w1 = (
                        await reload(
                            port=0, env={"OTEL_EXPORTER_OTLP_ENDPOINT": endpoint}
                        )
                    ).json()
                    workers.append(w1["pid"])
                    assert await read_version(w1["port"]) == "v1:h1:inherited"

                    child_pid_path = tmp_path / "child.pid"
                    child_code = (
                        "import os, pathlib, signal, time; "
                        "signal.signal(signal.SIGTERM, signal.SIG_IGN); "
                        f"pathlib.Path({str(child_pid_path)!r}).write_text(str(os.getpid())); "
                        "time.sleep(30)"
                    )
                    spawn_child = (
                        "import subprocess, sys\n"
                        f"subprocess.Popen([sys.executable, '-c', {child_code!r}], "
                        "stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, "
                        "stderr=subprocess.DEVNULL)\n"
                    )
                    (tmp_path / "helper.py").write_text('VALUE = "h2-updated"\n')
                    (tmp_path / "server.py").write_text(
                        'TAG = "v2-reloaded"\n' + spawn_child + body
                    )
                    w2 = (await reload(port=0, env={"GREETING": "warm"})).json()
                    workers.append(w2["pid"])
                    while not (
                        child_pid_path.exists() and child_pid_path.read_text().isdigit()
                    ):
                        await asyncio.sleep(0.02)
                    assert w2["pid"] != w1["pid"] and w2["port"] != w1["port"]
                    assert (
                        await read_version(w2["port"])
                        == "v2-reloaded:h2-updated:warm"
                    )

                    os.killpg(w1["pid"], signal.SIGTERM)
                    while True:
                        try:
                            os.killpg(w1["pid"], 0)
                        except (ProcessLookupError, PermissionError):
                            break
                        await asyncio.sleep(0.02)
                    assert (
                        await read_version(w2["port"])
                        == "v2-reloaded:h2-updated:warm"
                    )

                    req = {"entry": "server.py"}
                    for method, path, payload, status in [
                        ("GET", "/missing", None, 404),
                        ("POST", "/missing", {}, 404),
                        ("POST", "/reload", {}, 400),
                        ("POST", "/reload", {**req, "env": {"BAD=KEY": "1"}}, 400),
                    ]:
                        assert (
                            await control.request(method, path, json=payload)
                        ).status_code == status
                    (tmp_path / "server.py").write_text("def broken(\n")
                    failed = await reload(port=0)
                    assert failed.status_code == 500 and failed.json()["error"]
                    assert "SyntaxError" in stderr_log.read_text()
                    assert (
                        await read_version(w2["port"])
                        == "v2-reloaded:h2-updated:warm"
                    )
                    return w2["port"]

            try:
                worker2_port = asyncio.run(asyncio.wait_for(exercise(), timeout=20))
                process.send_signal(signal.SIGTERM)
                assert process.wait(timeout=10) == 0
                assert not sock.exists()
                with pytest.raises(httpx2.ConnectError):
                    httpx2.get(f"http://127.0.0.1:{worker2_port}/")
                child_pid = int((tmp_path / "child.pid").read_text())
                if sys.platform != "darwin" or sys.version_info >= (3, 13):
                    deadline = time.monotonic() + 2.0
                    while time.monotonic() < deadline:
                        try:
                            os.kill(child_pid, 0)
                        except ProcessLookupError:
                            break
                        time.sleep(0.02)
                    else:
                        pytest.fail(
                            f"worker child {child_pid} survived zygote shutdown"
                        )
            finally:
                if (child_pid_file := tmp_path / "child.pid").exists():
                    with suppress(ValueError, ProcessLookupError, PermissionError):
                        os.kill(int(child_pid_file.read_text()), signal.SIGKILL)
                for pid in workers:
                    with suppress(ProcessLookupError, PermissionError):
                        os.killpg(pid, signal.SIGKILL)
                if process.poll() is None:
                    with suppress(ProcessLookupError, PermissionError):
                        os.killpg(process.pid, signal.SIGKILL)
                    process.wait(timeout=5)
        finally:
            os.close(out_r)

    assert "tools/call version" in _exported_spans()
