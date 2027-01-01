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
from starlette.responses import RedirectResponse, Response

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

    # Simulated waypoint in holon.testing translates with_subject/caller and carries inherited identity.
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
        assert await apps.with_subject("ada").reports.whoami() == "user:https://issuer.test:ada"
        assert await apps.with_subject().reports.whoami() == shop_caller.identifier
        assert await apps.with_subject("ada").shop.forward() == "user:https://issuer.test:ada"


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
                (apps.with_subject("bob", actor="  "), ("bob", None, None, "Bearer secret")),
                (apps.with_subject("bob", actor="hr"), ("bob", "hr", None, "Bearer secret")),
                (apps.with_subject().using(timeout=5), nobody),
                (explicit, (None, None, None, None)),
                (explicit.with_subject(), (None, None, None, None)),
                (explicit.with_subject("bob", actor="hr"), ("bob", "hr", None, None)),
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

            bob = apps.with_subject("bob")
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

    for target in (apps, explicit):
        for subject in (None, "", "   "):
            with pytest.raises(ValueError):
                target.with_subject(subject)
        with pytest.raises(TypeError):
            target.with_subject(actor="hr")


@asynchronous
async def test_bindings_support_with_subject_with_connected_apps():
    peer = HolonApp("com.example/builder", version="1", description="Builder")

    @peer.fn.read
    def whoami() -> list[str | None]:
        """Describe the admitted caller context."""
        ctx = context()
        actor = (
            ctx.principal.actor.get("sub")
            if ctx.principal and ctx.principal.actor
            else None
        )
        return [
            ctx.principal.subject if ctx.principal else None,
            actor if isinstance(actor, str) else None,
            f"{ctx.caller.session}/{ctx.caller.app}" if ctx.caller else None,
        ]

    contracts = {"builder": await contract(peer)}
    async with connect(
        peer, principal={"subject": "ada"}, caller=Caller("cloud", "production")
    ) as connected:
        apps = index(Link(IDENTITY, {"builder": connected.binding}), contracts)

        def latin1_client():
            client = connected.binding["http_client"]()
            client.headers = httpx2.Headers(
                [*client.headers.raw, (b"x-holon-subject", "renée".encode("latin-1"))]
            )
            return client

        latin1 = index(
            Link(
                IDENTITY,
                {
                    "builder": {
                        "endpoint": connected.binding["endpoint"],
                        "http_client": latin1_client,
                    }
                },
            ),
            contracts,
        )
        for view, subject, actor in [
            (apps, "ada", None),
            (apps.with_subject(), None, None),
            (apps.with_subject("bob"), "bob", None),
            (apps.with_subject("bob", actor="scheduler"), "bob", "scheduler"),
            (apps.with_subject("renée"), "renée", None),
            (latin1.with_subject(), None, None),
            (latin1.with_subject("bob"), "bob", None),
        ]:
            assert await view.builder.whoami() == [subject, actor, "production/cloud"]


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
async def test_an_app_that_is_not_required_is_called_where_holon_says_it_is(
    monkeypatch,
):
    server, sent = MCPServer("crm"), []

    @server.tool()
    async def ping() -> str:
        return "pong"

    def recording(answer):
        async def recorded(scope, receive, send):
            if scope["type"] == "http":
                headers = Headers(scope=scope)
                url = f"http://{headers['host']}{scope['path']}"
                who = headers.get("x-holon-subject"), headers.get("authorization")
                sent.append((scope["method"], url, *who))
            await answer(scope, receive, send)

        return recorded

    async def holon(scope, receive, send):
        status = {"/crm/mcp": 307, "/away/mcp": 503}.get(scope["path"], 403)
        answer = Response(status_code=status, headers={"location": f"{crm}/mcp"})
        await answer(scope, receive, send)

    async with (
        served(recording(server.streamable_http_app(stateless_http=True))) as crm,
        served(recording(holon), lifespan="off") as remote,
    ):
        monkeypatch.setenv("HOLON_APPS_URL", remote)
        monkeypatch.setenv("CRM_MCP_TOKEN", "for the app's own endpoint")
        apps = index(Link(IDENTITY), {}).with_subject("ada")
        pong = await apps["crm"].tools.call("ping")
        assert pong.structured_content == {"result": "pong"}
        assert sent == [
            ("GET", f"{remote}/crm/mcp", None, None),
            ("POST", f"{crm}/mcp", "ada", None),
        ]
        with pytest.raises(RuntimeError, match="missing is unavailable"):
            await apps["missing"].tools.call("ping")
        with pytest.raises(MCPError) as away:
            await apps["away"].tools.call("ping")
        assert away.value.status == 503


@asynchronous
async def test_callers_without_a_subject_are_not_authenticated_users_and_do_not_share_request_state():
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
        for name, reached in [("held", apps), ("own", apps.with_subject())]:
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
        with pytest.raises(RuntimeError, match="with_subject"):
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


def test_python_m_holon_serve_runs_an_entry_with_arguments_and_exports_spans(tmp_path):
    (tmp_path / "src").mkdir()
    (tmp_path / "web").mkdir()
    (tmp_path / "web/index.html").write_text("<p>Home</p>")
    (tmp_path / "httptools.py").write_text("raise RuntimeError('h11 must parse requests')")
    (tmp_path / "src/server.py").write_text(
        """import asyncio
from argparse import ArgumentParser
from pathlib import Path

from holon.app import App

app = App("large", version="1", description="Large")
parser = ArgumentParser()
parser.add_argument("--workspace")
workspace = parser.parse_args().workspace

@app.fn.read
async def ping() -> str:
    \"\"\"Ping slowly.\"\"\"
    Path("started").touch()
    await asyncio.sleep(1.5)
    return workspace

frontend = "web"
"""
    )
    with socket.socket() as reserved:
        reserved.bind(("127.0.0.1", 0))
        port = reserved.getsockname()[1]
    collector = HTTPServer(("127.0.0.1", 0), _Collector)
    Thread(target=collector.serve_forever, daemon=True).start()
    process = subprocess.Popen(
        [sys.executable, "-m", "holon.serve", "src/server.py", "--workspace=legal"],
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
            assert (await calling).structured_content == {"result": "legal"}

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
