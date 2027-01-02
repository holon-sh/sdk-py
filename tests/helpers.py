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
from mcp.server.lowlevel import Server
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
from relay import Relay

from holon._client import Link
from holon.serve import App, _asgi

ENDPOINT = "http://127.0.0.1:8000/mcp"
IDENTITY = {"name": "caller", "version": "1"}


def tool_def(name, properties=None, **more):
    return {
        "name": name,
        "inputSchema": {"type": "object", "properties": properties or {}},
        **more,
    }


def middleware_app(name, middleware, *, json_response=True, extensions=None):
    server = Server(name)
    if extensions:
        server.extensions.update(extensions)
    server.middleware.insert(0, middleware)
    return server.streamable_http_app(stateless_http=True, json_response=json_response)


@asynccontextmanager
async def peer_apps(name, middleware, tools=(), *, extensions=None):
    app = middleware_app(name, middleware, extensions=extensions)
    link = Link(IDENTITY, {name: asgi_binding(app)})
    async with app.router.lifespan_context(app):
        yield index(link, {name: list(tools)})


@asynccontextmanager
async def served_apps(app, servers):
    async with served(app) as origin:
        bindings = {name: {"endpoint": f"{origin}/mcp"} for name in servers}
        yield index(Link(IDENTITY, bindings), servers)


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


@asynccontextmanager
async def behind_holon(monkeypatch, **apps):
    """The clients of ``apps``, each served on its own, with Holon's events in front of them."""
    async with AsyncExitStack() as stack:
        urls = {}
        for name, app in apps.items():
            origin = await stack.enter_async_context(served(_asgi(App(app.server))))
            urls[name] = f"{origin}/mcp"
            monkeypatch.setenv(f"{name.upper()}_MCP_URL", urls[name])
        relay = Relay(urls)
        await stack.enter_async_context(relay.server.session_manager.run())
        holon = await stack.enter_async_context(served(relay, lifespan="off"))
        monkeypatch.setenv("HOLON_APPS_URL", holon)
        contracts = {name: await contract(app) for name, app in apps.items()}
        yield index(Link(IDENTITY), contracts), relay


def asgi_binding(app):
    transport = httpx2.ASGITransport(app=app)
    return {
        "endpoint": ENDPOINT,
        "http_client": lambda: httpx2.AsyncClient(transport=transport),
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


def wire_task(task_id, status, **more):
    """A task as ``tasks/get`` answers it."""
    at = "2026-12-25T19:00:00Z"
    held = {"taskId": task_id, "createdAt": at, "lastUpdatedAt": at, "ttlMs": 3600000}
    return {**held, "status": status, "pollIntervalMs": 1, **more}


def txn_token(**payload):
    claims = {"exp": 1900000060.25, "aud": ["https://holon.example"], **payload}
    encoded = base64.urlsafe_b64encode(json.dumps(claims).encode()).rstrip(b"=")
    return f"e30.{encoded.decode()}.signature"
