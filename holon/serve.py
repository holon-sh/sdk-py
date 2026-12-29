"""Run an app as a plain web server, without Holon.

``python -m holon.serve server.py`` does it from a shell, and this from Python::

    import asyncio

    from holon.serve import load, serve

    asyncio.run(serve(load("server.py")))
"""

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
from dataclasses import dataclass
from pathlib import Path, PurePath
from typing import TYPE_CHECKING, Annotated, Any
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
from pydantic import BaseModel, Field
from starlette.authentication import AuthCredentials, UnauthenticatedUser
from starlette.datastructures import Headers
from starlette.responses import FileResponse, PlainTextResponse, Response
from starlette.types import ASGIApp, Message, Receive, Scope, Send

import holon._context as _holon_context
from holon._context import _Request, _request, _valid_caller

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
    from opentelemetry.sdk.trace.export import SpanExporter, SpanExportResult

__all__ = ["App", "load", "serve"]

_MCP = re.compile(
    rb"/mcp(/(?!(?:\.|%2[Ee]){1,2}\Z)(?:[^/%]|%(?!2[Ff])[0-9A-Fa-f]{2})+)?"
)
_QVALUE = re.compile(r"0(\.\d{0,3})?|1(\.0{0,3})?")
_NOSNIFF = {"x-content-type-options": "nosniff"}
_MARKDOWN_TYPE = "text/markdown"
_INDEX_MD = "index.md"
_DRAIN = 50
"""Seconds that calls in flight get to finish once the server is told to stop. Holon kills it after 60, and
waits 5 of them before it says so."""
_MALFORMED = PlainTextResponse(
    "Malformed Holon context\n",
    status_code=400,
    headers=_NOSNIFF,
)


@dataclass(frozen=True)
class App:
    """An app's module, from :func:`load`.

    Attributes:
        server: Its MCP server.
        frontend: The directory of its page.
    """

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
    page = getattr(server, "page", None)
    frontend = os.fspath(getattr(module, "frontend", page) or "")
    return App(server, Path(frontend).absolute() if frontend else None)


def _configure_telemetry() -> TracerProvider | None:
    disabled = os.environ.get("OTEL_SDK_DISABLED", "").strip().lower() == "true"
    if not os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT") or disabled:
        return None
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor, SpanExporter

    class _LazyOTLPExporter(SpanExporter):
        _exporter: SpanExporter | None = None

        def export(self, spans: Sequence[ReadableSpan]) -> SpanExportResult:
            if self._exporter is None:
                from opentelemetry.exporter.otlp.proto.http.trace_exporter import (
                    OTLPSpanExporter,
                )

                self._exporter = OTLPSpanExporter()
            return self._exporter.export(spans)

        def force_flush(self, timeout_millis: int = 30000) -> bool:
            return True

        def shutdown(self) -> None:
            if self._exporter is not None:
                self._exporter.shutdown()

    provider = TracerProvider()
    provider.add_span_processor(BatchSpanProcessor(_LazyOTLPExporter()))
    trace.set_tracer_provider(provider)
    return provider


def _wildcard_ephemeral() -> socket.socket:
    if socket.has_dualstack_ipv6():
        try:
            return socket.create_server(
                ("", 0), family=socket.AF_INET6, dualstack_ipv6=True
            )
        except OSError:
            pass
    return socket.create_server(("0.0.0.0", 0))


async def _serve(app: App, *, on_ready: Callable[[int], None] | None = None) -> None:
    provider = _configure_telemetry()
    host = os.environ.get("HOST", "127.0.0.1")
    port = int(os.environ.get("PORT", "3000"))
    config = uvicorn.Config(
        _asgi(app),
        host=host,
        port=port,
        lifespan="on",
        h11_max_incomplete_event_size=65536,
        access_log=False,
        proxy_headers=False,
        ws="none",
        timeout_graceful_shutdown=_DRAIN,
    )

    class Server(uvicorn.Server):
        async def startup(self, sockets: list[socket.socket] | None = None) -> None:
            await super().startup(sockets)
            if self.started and on_ready is not None:
                on_ready(int(self.servers[0].sockets[0].getsockname()[1]))

        async def shutdown(self, sockets: list[socket.socket] | None = None) -> None:
            listen = app.server.session_manager.app.get_request_handler(
                "subscriptions/listen"
            )
            if listen is not None and isinstance(listen.handler, ListenHandler):
                listen.handler.close()
            await super().shutdown(sockets)
            if provider is not None:
                provider.shutdown()

    sockets = [_wildcard_ephemeral()] if host == "" and port == 0 else None
    try:
        await Server(config).serve(sockets=sockets)
    finally:
        for sock in sockets or ():
            sock.close()


async def serve(app: App) -> None:
    """Serve ``app`` on ``HOST`` and ``PORT``, or else on 127.0.0.1:3000.

    The MCP endpoint is at ``/mcp`` and ``/mcp/<app>``, and the frontend's files are everywhere else. With
    ``OTEL_EXPORTER_OTLP_ENDPOINT`` set (and ``OTEL_SDK_DISABLED`` not ``true``), the MCP SDK's spans for
    each request and each call to a dependency are exported there, the last of them as the server stops.

    On SIGTERM it takes no new calls, and gives those in flight up to 50 seconds to finish.

    Without Holon in front, nobody signs in: every caller is anonymous.
    """
    await _serve(app)


def _asgi(app: App, *, platform: bool | None = None) -> ASGIApp:
    server = app.server
    served = server.streamable_http_app(
        stateless_http=True,
        transport_security=TransportSecuritySettings(
            enable_dns_rebinding_protection=False
        ),
    )
    mcp = server.session_manager.handle_request
    if platform is None:
        platform = os.environ.get("HOLON_PLATFORM") == "1"

    async def dispatch(scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "lifespan":
            if platform:
                _holon_context._serving_on_platform += 1
            try:
                await served(scope, receive, send)
            finally:
                if platform:
                    _holon_context._serving_on_platform -= 1
            return
        headers = scope["headers"]
        scope["headers"] = [
            (name, value)
            for name, value in headers
            if not name.startswith(b"x-holon-")
            and name not in (b"authorization", b"txn-token")
        ]
        if not _MCP.fullmatch(scope.get("raw_path") or scope["path"].encode()):
            await _page(app.frontend, scope)(scope, receive, send)
            return
        try:
            token, admitted, expires_at = (
                _admit(headers) if platform else ("", None, None)
            )
        except ValueError:
            await _MALFORMED(scope, receive, send)
            return
        user = AuthenticatedUser(admitted) if admitted is not None else None
        if user is not None and user.access_token.subject:
            scope["user"], scope["auth"] = user, AuthCredentials(user.scopes)
        else:
            scope["user"], scope["auth"] = UnauthenticatedUser(), AuthCredentials()
        request = _Request(
            token,
            authenticated=scope["user"].is_authenticated,
            expires_at=expires_at,
        )
        answered = hung_up = False

        async def listen() -> Message:
            nonlocal hung_up
            message = await receive()
            hung_up |= message["type"] == "http.disconnect" and not answered
            return message

        async def answer(message: Message) -> None:
            nonlocal answered
            if message["type"] == "http.response.body":
                answered |= not message.get("more_body", False)
            await send(message)

        current = _request.set(request)
        auth_token = auth_context_var.set(user)
        active = tracing.attach(propagate.extract(Headers(scope=scope)))
        try:
            await mcp(scope, listen, answer)
        finally:
            request.end(hung_up=hung_up)
            tracing.detach(active)
            auth_context_var.reset(auth_token)
            _request.reset(current)

    return dispatch


class _Subject(BaseModel, strict=True):
    iss: Annotated[str, Field(min_length=1)]
    sub: Annotated[str, Field(min_length=1)]


class _Claims(BaseModel, strict=True):
    sub_id: _Subject | None = None
    client_id: str | None = None
    scope: str | None = None
    act: dict[str, Any] | None = None
    tctx: dict[str, Any] = {}
    exp: float | None = None


def _single(headers: list[tuple[bytes, bytes]], key: bytes) -> str | None:
    values = [value for name, value in headers if name == key]
    if len(values) > 1:
        raise ValueError("repeated header")
    return values[0].decode("latin-1") if values else None


def _admit(
    headers: list[tuple[bytes, bytes]],
) -> tuple[str, AccessToken | None, float | None]:
    """The request's Transaction Token, who it comes from, and when the token expires.

    Raises:
        ValueError: The waypoint's headers are malformed.
    """
    token, scopes, exp = "", list[str](), None
    client_id, subject, extra = "", None, dict[str, Any]()
    if raw_caller := _single(headers, b"x-holon-caller"):
        session, _, app = raw_caller.partition("/")
        if not _valid_caller(app, session):
            raise ValueError("malformed caller")
        client_id = raw_caller
        extra["caller"] = {"app": app, "session": session}
    if raw_token := _single(headers, b"txn-token"):
        token = raw_token
        _, body, _ = token.split(".")
        claims = _Claims.model_validate_json(base64.urlsafe_b64decode(body + "=="))
        exp = claims.exp
        if (person := claims.sub_id) is not None:
            client_id, subject = claims.client_id or "", person.sub
            scopes = (claims.scope or "").split()
            extra |= {"iss": person.iss, "sub": person.sub}
            if (profile := claims.tctx.get("claims")) is not None:
                extra["claims"] = profile
            if claims.act is not None:
                extra["act"] = claims.act
    if not extra:
        return token, None, exp
    admitted = AccessToken(
        token="",
        client_id=client_id,
        scopes=scopes,
        subject=subject,
        claims=extra,
    )
    return token, admitted, exp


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


def _page(directory: Path | None, scope: Scope) -> Response:
    root: Path | None = None
    if directory is not None:
        try:
            root = directory.resolve()
            web = (root / "web").resolve()
            if (
                web.is_relative_to(root)
                and web.is_dir()
                and (
                    (root / "mcp" / "index.html").is_file()
                    or (
                        not (root / "index.html").is_file()
                        and (web / "index.html").is_file()
                    )
                )
            ):
                root = web
        except OSError:
            pass
    path: str = scope["path"]
    raw = quote(path)
    accept = ", ".join(Headers(scope=scope).getlist("accept"))
    if (
        root is None
        or scope["method"] not in ("GET", "HEAD")
        or (found := _file(root, path)) is None
    ):
        return _missing(root, raw, accept)
    name, index = found
    kind = (
        _MARKDOWN_TYPE
        if name.suffix == ".md"
        else mimetypes.guess_type(name)[0] or "application/octet-stream"
    )
    headers = dict(_NOSNIFF)
    if kind == "text/html":
        own = _file(root, _twin(path, index))
        if own and not own[1]:
            headers["vary"] = "Accept"
            if _prefers_markdown(accept):
                return FileResponse(own[0], media_type=_MARKDOWN_TYPE, headers=headers)
            reference = "./" + _twin(raw.rsplit("/", 1)[-1], index)
            headers["link"] = f'<{reference}>; rel="alternate"; type="{_MARKDOWN_TYPE}"'
    return FileResponse(name, media_type=kind, headers=headers)


def _file(root: Path, path: str) -> tuple[Path, bool] | None:
    if "/." in path or "\\" in path:
        return None
    try:
        name = (root / path.lstrip("/")).resolve()
        index = name.is_dir()
        if index:
            name = (name / "index.html").resolve()
        if name.is_relative_to(root) and name.is_file():
            return name, index
    except (OSError, ValueError):
        pass
    return None


def _twin(path: str, index: bool) -> str:
    return posixpath.join(path, _INDEX_MD) if index else f"{path}.md"


def _missing(root: Path | None, raw: str, accept: str) -> Response:
    if not _prefers_markdown(accept):
        return Response(status_code=404, headers={"vary": "Accept"})
    up = "../" * (raw.count("/") - 1) or "./"
    home = root is not None and _file(root, f"/{_INDEX_MD}") is not None
    target = up + _INDEX_MD
    following = f"\n\nThe home page is at [{target}]({target})." if home else ""
    body = f"# Not found\n\nThere is no page at this address.{following}\n"
    return Response(
        body,
        status_code=404,
        media_type=_MARKDOWN_TYPE,
        headers={**_NOSNIFF, "vary": "Accept"},
    )


def _main(argv: list[str]) -> None:
    if argv[1:2] == ["--zygote"]:
        if len(argv) != 3:
            raise SystemExit("Usage: python -m holon.serve --zygote <socket>")
        from holon._zygote import run

        run(argv[2], load=load, serve=_serve, timeout=_DRAIN + 5)
        return
    asyncio.run(serve(load(argv[1])))


if __name__ == "__main__":
    _main(sys.argv)
