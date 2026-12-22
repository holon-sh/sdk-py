"""Shared helpers for testing holon clients, servers, and extensions."""

import asyncio
import base64
import json
import socket
from contextlib import asynccontextmanager
from functools import wraps
from pathlib import Path

import httpx2
import uvicorn
from mcp.server import MCPServer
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

from holon.serve import App, _asgi

ENDPOINT = "http://127.0.0.1:8000/mcp"


def asynchronous(test):
    @wraps(test)
    def run(*args, **kwargs):
        asyncio.run(asyncio.wait_for(test(*args, **kwargs), timeout=20))

    return run


async def until(condition):
    while not condition():
        await asyncio.sleep(0.01)


async def serve(app, port=0, *, lifespan="auto"):
    sock = socket.create_server(("127.0.0.1", port))
    server = uvicorn.Server(
        uvicorn.Config(
            app,
            lifespan=lifespan,
            log_level="warning",
            timeout_graceful_shutdown=0,
        )
    )
    task = asyncio.create_task(server.serve(sockets=[sock]))
    await until(lambda: server.started)

    async def stop():
        server.should_exit = True
        await task

    return sock.getsockname()[1], stop


@asynccontextmanager
async def served(app, *, lifespan="auto"):
    port, stop = await serve(app, lifespan=lifespan)
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        await stop()


def asgi_binding(app, endpoint=ENDPOINT, **client_kwargs):
    return {
        "endpoint": endpoint,
        "http_client": lambda: httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=app), **client_kwargs
        ),
    }


def mcp_request(method, params=None, *, id=1, capabilities=None):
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
    if method == "tools/call" and "name" in params:
        headers[MCP_NAME_HEADER] = params["name"]
    return {
        "json": {
            "jsonrpc": JSONRPC_VERSION,
            "id": id,
            "method": method,
            "params": params,
        },
        "headers": headers,
    }


def holon_context(**payload):
    claims = {"exp": 1900000060.25, "aud": ["https://holon.example"], **payload}
    encoded = base64.urlsafe_b64encode(json.dumps(claims).encode()).rstrip(b"=")
    return f"e30.{encoded.decode()}.signature"


@asynccontextmanager
async def frontend_client(root: Path):
    app = _asgi(App(MCPServer("site"), root))
    async with httpx2.AsyncClient(
        transport=httpx2.ASGITransport(app=app), base_url="http://app"
    ) as http:
        yield http


@asynccontextmanager
async def site(root: Path, files: dict[str, str | bytes]):
    root.mkdir()
    for name, contents in files.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_bytes(
            contents.encode() if isinstance(contents, str) else contents
        )
    async with frontend_client(root) as http:
        yield http
