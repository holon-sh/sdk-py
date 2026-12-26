"""Serves an app at the paths Holon gives it: ``python -m holon.serve server.py``."""

from __future__ import annotations

import asyncio
import base64
import importlib
import importlib.util
import mimetypes
import os
import posixpath
import re
import socket
import sys
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path, PurePath
from typing import Annotated, Any
from urllib.parse import quote

import uvicorn
from mcp.server import MCPServer
from mcp.server.auth.middleware.auth_context import auth_context_var
from mcp.server.auth.middleware.bearer_auth import AuthenticatedUser
from mcp.server.auth.provider import AccessToken
from mcp.server.subscriptions import ListenHandler
from mcp.server.transport_security import TransportSecuritySettings
from opentelemetry import context as tracing
from opentelemetry import propagate, trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from pydantic import BaseModel, Field
from starlette.authentication import AuthCredentials, UnauthenticatedUser
from starlette.datastructures import Headers
from starlette.responses import FileResponse, PlainTextResponse, Response
from starlette.types import ASGIApp, Message, Receive, Scope, Send

import holon.context as _holon_context
from holon.context import _Request, _request, _valid_app_name, _valid_session_name

__all__ = ["App", "load", "serve"]

_MCP = re.compile(
    rb"/mcp(/(?!(?:\.|%2[Ee]){1,2}\Z)(?:[^/%]|%(?!2[Ff])[0-9A-Fa-f]{2})+)?"
)
_CONTEXT = re.compile(r"[A-Za-z0-9_-]+\.([A-Za-z0-9_-]+)\.[A-Za-z0-9_-]+")
_QVALUE = re.compile(r"0(\.\d{0,3})?|1(\.0{0,3})?")
_NOSNIFF = {"x-content-type-options": "nosniff"}
_MARKDOWN_TYPE = "text/markdown"
_INDEX_MD = "index.md"
_DRAIN = 50
"""Seconds that calls in flight get to finish once the server is told to stop. Holon kills it after 60, and
waits 5 of them before it says so."""
_MALFORMED = PlainTextResponse(
    "Malformed Holon context\n", status_code=400, headers=_NOSNIFF
)


@dataclass(frozen=True)
class App:
    """An app's module: its MCP server, and the directory of its page."""

    server: MCPServer[Any]
    frontend: Path | None = None


def load(entry: str) -> App:
    """Import an app's module, such as ``server.py``, ``src/server.py``, or an absolute path.

    The module defines ``server``, an ``MCPServer``, or ``app``, a ``holon.app.App``, and may define
    ``frontend``, the directory of its page. Without one, an ``App`` serves its ``page``.
    """
    path = Path(entry)
    if path.is_absolute():
        name = "_holon_entry"
        spec = importlib.util.spec_from_file_location(name, path)
        if spec is None or spec.loader is None:
            raise ImportError(f"Cannot load {entry}")
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        try:
            spec.loader.exec_module(module)
        except BaseException:
            sys.modules.pop(name, None)
            raise
    else:
        sys.path.insert(0, os.getcwd())
        name = ".".join(PurePath(entry.removesuffix(".py")).parts)
        module = importlib.import_module(name)
    server = getattr(module, "server", None)
    if not isinstance(server, MCPServer):
        server = getattr(getattr(module, "app", None), "server", None)
    if not isinstance(server, MCPServer):
        raise TypeError(f"{entry} must define server, an MCPServer, or app, an App")
    frontend = os.fspath(
        getattr(module, "frontend", getattr(server, "page", None)) or ""
    )
    return App(server, Path(frontend).absolute() if frontend else None)


async def serve(app: App) -> None:
    """Serve ``app`` on ``HOST`` and ``PORT``, or else on 127.0.0.1:3000.

    The MCP endpoint is at ``/mcp`` and ``/mcp/<app>``, and the frontend's files are everywhere else. With
    ``OTEL_EXPORTER_OTLP_ENDPOINT`` set (and ``OTEL_SDK_DISABLED`` not ``true``), the MCP SDK's spans for
    each request and each call to a dependency are exported there, the last of them as the server stops.

    On SIGTERM it takes no new calls and finishes those in flight, for up to 50 seconds.
    """
    provider: TracerProvider | None = None
    if (
        os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT")
        and os.environ.get("OTEL_SDK_DISABLED", "").strip().lower() != "true"
    ):
        provider = TracerProvider()
        provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
        trace.set_tracer_provider(provider)
    config = uvicorn.Config(
        _asgi(app),
        host=os.environ.get("HOST", "127.0.0.1"),
        port=int(os.environ.get("PORT", "3000")),
        lifespan="on",
        h11_max_incomplete_event_size=65536,
        access_log=False,
        proxy_headers=False,
        ws="none",
        timeout_graceful_shutdown=_DRAIN,
    )

    class Server(uvicorn.Server):
        async def shutdown(self, sockets: list[socket.socket] | None = None) -> None:
            listen = app.server.session_manager.app.get_request_handler(
                "subscriptions/listen"
            )
            if listen is not None and isinstance(listen.handler, ListenHandler):
                listen.handler.close()
            await super().shutdown(sockets)
            if provider is not None:
                provider.shutdown()

    await Server(config).serve()


async def _handle_mcp(
    mcp: ASGIApp,
    scope: Scope,
    receive: Receive,
    send: Send,
    headers: list[tuple[bytes, bytes]],
    platform: bool,
) -> None:
    try:
        token, admitted, expires_at = _admit(headers) if platform else ("", None, None)
    except ValueError:
        await _MALFORMED(scope, receive, send)
        return
    user = AuthenticatedUser(admitted) if admitted is not None else None
    authenticated = user is not None and bool(user.access_token.subject)
    scope["user"], scope["auth"] = (
        (user, AuthCredentials(user.scopes))
        if authenticated and user is not None
        else (UnauthenticatedUser(), AuthCredentials())
    )
    request = _Request(token, authenticated=authenticated, expires_at=expires_at)
    answered = hung_up = False

    async def listen() -> Message:
        nonlocal hung_up
        message = await receive()
        hung_up |= message["type"] == "http.disconnect" and not answered
        return message

    async def answer(message: Message) -> None:
        nonlocal answered
        answered |= message["type"] == "http.response.body" and not message.get(
            "more_body", False
        )
        await send(message)

    current, auth_token = _request.set(request), auth_context_var.set(user)
    active = tracing.attach(propagate.extract(Headers(scope=scope)))
    try:
        await mcp(scope, listen, answer)
    finally:
        request.end(hung_up=hung_up)
        tracing.detach(active)
        auth_context_var.reset(auth_token)
        _request.reset(current)


def _asgi(app: App, *, platform: bool | None = None) -> ASGIApp:
    served = app.server.streamable_http_app(
        stateless_http=True,
        transport_security=TransportSecuritySettings(
            enable_dns_rebinding_protection=False
        ),
    )
    mcp = app.server.session_manager.handle_request
    on_platform = (
        os.environ.get("HOLON_PLATFORM") == "1" if platform is None else platform
    )

    async def dispatch(scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "lifespan":
            delta = int(on_platform)
            _holon_context._serving_on_platform += delta
            try:
                await served(scope, receive, send)
            finally:
                _holon_context._serving_on_platform -= delta
            return
        headers = scope["headers"]
        scope["headers"] = [
            (name, value)
            for name, value in headers
            if not name.startswith(b"x-holon-") and name != b"authorization"
        ]
        if not _MCP.fullmatch(scope.get("raw_path") or scope["path"].encode()):
            await _page(app.frontend, scope)(scope, receive, send)
            return
        await _handle_mcp(mcp, scope, receive, send, headers, on_platform)

    return dispatch


class _Principal(BaseModel, strict=True):
    iss: Annotated[str, Field(min_length=1)]
    sub: Annotated[str, Field(min_length=1)]
    client_id: str | None = None
    scope: str | None = None
    claims: dict[str, Any] | None = None
    act: dict[str, Any] | None = None


class _Claims(BaseModel, strict=True):
    principal: _Principal | None = None
    exp: float | None = None


def _only_header(headers: list[tuple[bytes, bytes]], name: bytes) -> str | None:
    values = [value for key, value in headers if key == name]
    if len(values) > 1:
        raise ValueError("repeated header")
    return values[0].decode("latin-1") if values else None


def _admit(
    headers: list[tuple[bytes, bytes]],
) -> tuple[str, AccessToken | None, float | None]:
    """The request's context, who it comes from, and when the context expires.

    Raises:
        ValueError: The waypoint's headers are malformed.
    """
    token, claims, extra, client_id = "", _Claims(), dict[str, Any](), ""
    if (raw_ctx := _only_header(headers, b"x-holon-context")) is not None:
        if (form := _CONTEXT.fullmatch(token := raw_ctx)) is None:
            raise ValueError("malformed context")
        payload = form[1] + "=" * (-len(form[1]) % 4)
        claims = _Claims.model_validate_json(base64.urlsafe_b64decode(payload))
    if (raw_caller := _only_header(headers, b"x-holon-caller")) is not None:
        session, sep, app = raw_caller.partition("/")
        if not sep or not _valid_app_name(app) or not _valid_session_name(session):
            raise ValueError("malformed caller")
        client_id, extra["caller"] = raw_caller, {"app": app, "session": session}
    if (principal := claims.principal) is not None:
        client_id = principal.client_id or ""
        extra |= {"iss": principal.iss, "sub": principal.sub}
        for field in ("claims", "act"):
            if (value := getattr(principal, field)) is not None:
                extra[field] = value
    if not extra:
        return token, None, claims.exp
    scope = (principal.scope if principal else None) or ""
    admitted = AccessToken(
        token="",
        client_id=client_id,
        scopes=list(filter(None, scope.split(" "))),
        subject=principal.sub if principal else None,
        claims=extra,
    )
    return token, admitted, claims.exp


def _prefers_markdown(accept: str) -> bool:
    qualities: dict[str, float] = {}
    for each in accept.split(","):
        kind, *parameters = (part.strip(" \t").lower() for part in each.split(";"))
        q = next((p.removeprefix("q=") for p in parameters if p.startswith("q=")), "1")
        if _QVALUE.fullmatch(q):
            qualities.setdefault(kind, float(q))
    wildcard = qualities.get("text/*", qualities.get("*/*", 0))
    markdown = qualities.get(_MARKDOWN_TYPE, wildcard)
    html = qualities.get("text/html", wildcard)
    return markdown > 0 and (
        markdown > html or (markdown == html and _MARKDOWN_TYPE in qualities)
    )


def _root(directory: Path | None) -> Path | None:
    if directory is None:
        return None
    try:
        root = directory.resolve()
    except OSError:
        return None
    with suppress(OSError):
        web = (root / "web").resolve()
        split = (root / "mcp" / "index.html").is_file() or (
            not (root / "index.html").is_file() and (web / "index.html").is_file()
        )
        if web.is_relative_to(root) and web.is_dir() and split:
            return web
    return root


def _page(directory: Path | None, scope: Scope) -> Response:
    root, path = _root(directory), scope["path"]
    raw, accept = quote(path), ", ".join(Headers(scope=scope).getlist("accept"))
    if (
        root is None
        or scope["method"] not in ("GET", "HEAD")
        or not (found := _file(root, path))
    ):
        return _missing(root, raw, accept)
    name, index = found
    kind = (
        _MARKDOWN_TYPE
        if name.suffix == ".md"
        else (mimetypes.guess_type(name)[0] or "application/octet-stream")
    )
    headers = dict(_NOSNIFF)
    if kind == "text/html" and (own := _file(root, _twin(path, index))) and not own[1]:
        headers["vary"] = "Accept"
        if _prefers_markdown(accept):
            return FileResponse(own[0], media_type=_MARKDOWN_TYPE, headers=headers)
        headers["link"] = (
            f'<./{_twin(raw.rsplit("/", 1)[-1], index)}>; rel="alternate"; type="{_MARKDOWN_TYPE}"'
        )
    return FileResponse(name, media_type=kind, headers=headers)


def _file(root: Path, path: str) -> tuple[Path, bool] | None:
    if "/." in path or "\\" in path:
        return None
    with suppress(OSError, ValueError):
        name = (root / path.lstrip("/")).resolve()
        index = name.is_dir()
        if index:
            name = (name / "index.html").resolve()
        if name.is_relative_to(root) and name.is_file():
            return name, index
    return None


def _twin(path: str, index: bool) -> str:
    return posixpath.join(path, _INDEX_MD) if index else f"{path}.md"


def _missing(root: Path | None, raw: str, accept: str) -> Response:
    if not _prefers_markdown(accept):
        return Response(status_code=404, headers={"vary": "Accept"})
    target = ("../" * (raw.count("/") - 1) or "./") + _INDEX_MD
    home = root is not None and _file(root, f"/{_INDEX_MD}") is not None
    following = f"\n\nThe home page is at [{target}]({target})." if home else ""
    body = f"# Not found\n\nThere is no page at this address.{following}\n"
    return Response(
        body,
        status_code=404,
        media_type=_MARKDOWN_TYPE,
        headers={**_NOSNIFF, "vary": "Accept"},
    )


if __name__ == "__main__":
    asyncio.run(serve(load(sys.argv[1])))
