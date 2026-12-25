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
from relay import Relay

from holon.client import Link
from holon.serve import App, _asgi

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


@asynccontextmanager
async def behind_holon(monkeypatch, **apps):
    """The clients of ``apps``, each served on its own, with Holon's tasks and events in front of them."""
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
        yield index(Link({"name": "caller", "version": "1"}), contracts), relay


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
