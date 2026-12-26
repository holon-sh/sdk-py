"""Shared helpers for testing holon clients, servers, and extensions."""

import asyncio
import base64
import json
import socket
from contextlib import AsyncExitStack, asynccontextmanager
from functools import wraps

import httpx2
import uvicorn
from generated import contract, index
from mcp.server.streamable_http import CONTENT_TYPE_JSON, CONTENT_TYPE_SSE
from mcp.shared.inbound import (
    MCP_METHOD_HEADER,
    MCP_NAME_HEADER,
    MCP_PROTOCOL_VERSION_HEADER,
)
from mcp.types import (
    CLIENT_CAPABILITIES_META_KEY,
    JSONRPC_VERSION,
    LATEST_PROTOCOL_VERSION,
    PROTOCOL_VERSION_META_KEY,
)

from holon.client import Link
from holon.serve import App, _asgi
from holon.testing import connect

ENDPOINT = "http://127.0.0.1:8000/mcp"


def asynchronous(test):
    @wraps(test)
    def run(*args, **kwargs):
        asyncio.run(asyncio.wait_for(test(*args, **kwargs), timeout=20))

    return run


@asynccontextmanager
async def served(app, **options):
    sock = socket.create_server(("127.0.0.1", 0))
    server = uvicorn.Server(
        uvicorn.Config(app, log_level="warning", timeout_graceful_shutdown=0, **options)
    )
    task = asyncio.create_task(server.serve(sockets=[sock]))
    while not server.started:
        await asyncio.sleep(0.01)
    try:
        yield f"http://127.0.0.1:{sock.getsockname()[1]}"
    finally:
        server.should_exit = True
        await task


class Holon:
    """Every one of ``apps`` at ``/<app>/mcp``. ``seen`` has the method, the app and the headers of each request."""

    def __init__(self, apps):
        self.apps, self.seen = apps, []

    async def __call__(self, scope, receive, send):
        _, app, path = scope["path"].split("/")
        headers = {name.decode(): value.decode() for name, value in scope["headers"]}
        self.seen.append((headers["mcp-method"], app, headers))
        scope = {**scope, "path": f"/{path}", "raw_path": f"/{path}".encode()}
        await self.apps[app](scope, receive, send)


@asynccontextmanager
async def behind_holon(monkeypatch, **apps):
    """The clients of ``apps``, each served on its own, with Holon's tasks and events in front of them."""
    async with AsyncExitStack() as stack:
        fronts = {}
        for name, app in apps.items():
            origin = await stack.enter_async_context(served(_asgi(App(app.server))))
            monkeypatch.setenv(f"{name.upper()}_MCP_URL", f"{origin}/mcp")
            connected = await stack.enter_async_context(connect(app))
            fronts[name] = connected._served.stand_in
        holon = Holon(fronts)
        origin = await stack.enter_async_context(served(holon, lifespan="off"))
        monkeypatch.setenv("HOLON_APPS_URL", origin)
        contracts = {name: await contract(app) for name, app in apps.items()}
        link = Link({"name": "caller", "version": "1"})
        yield index(link, contracts).as_app(), holon


def asgi_binding(app, **client_kwargs):
    return {
        "endpoint": ENDPOINT,
        "http_client": lambda: httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=app), **client_kwargs
        ),
    }


def mcp_request(method, params=None, *, capabilities=None):
    params = {
        **(params or {}),
        "_meta": {
            PROTOCOL_VERSION_META_KEY: LATEST_PROTOCOL_VERSION,
            CLIENT_CAPABILITIES_META_KEY: {} if capabilities is None else capabilities,
        },
    }
    headers = {
        "accept": f"{CONTENT_TYPE_JSON}, {CONTENT_TYPE_SSE}",
        MCP_PROTOCOL_VERSION_HEADER: LATEST_PROTOCOL_VERSION,
        MCP_METHOD_HEADER: method,
    }
    if method == "tools/call":
        headers[MCP_NAME_HEADER] = params["name"]
    return {
        "json": {
            "jsonrpc": JSONRPC_VERSION,
            "id": 1,
            "method": method,
            "params": params,
        },
        "headers": headers,
    }


def holon_context(**payload):
    claims = {"exp": 1900000060.25, "aud": ["https://holon.example"], **payload}
    encoded = base64.urlsafe_b64encode(json.dumps(claims).encode()).rstrip(b"=")
    return f"e30.{encoded.decode()}.signature"
