"""Serves an app at the paths Holon gives it: ``python -m holon.serve server.py``."""

from __future__ import annotations

import asyncio
import base64
import importlib
import mimetypes
import os
import posixpath
import re
import socket
import sys
from dataclasses import dataclass
from pathlib import Path, PurePath
from typing import Any
from urllib.parse import quote

import uvicorn
from mcp.server import MCPServer
from mcp.server.auth.middleware.auth_context import AuthContextMiddleware
from mcp.server.auth.middleware.bearer_auth import AuthenticatedUser
from mcp.server.auth.provider import AccessToken
from mcp.server.subscriptions import ListenHandler
from mcp.server.transport_security import TransportSecuritySettings
from opentelemetry import context as tracing
from opentelemetry import propagate, trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from pydantic import BaseModel
from starlette.authentication import AuthCredentials, UnauthenticatedUser
from starlette.datastructures import Headers
from starlette.responses import FileResponse, PlainTextResponse, Response
from starlette.types import ASGIApp, Receive, Scope, Send

from holon._markdown import MARKDOWN_TYPE, markdown, prefers_markdown
from holon._preview import PLAYER, Media, media, with_preview
from holon.context import _Request, _request
from holon.ext.events import Events

__all__ = ["App", "load", "serve"]

# On the path before percent-decoding: a segment that decodes to . or .., holds an encoded slash, or is not valid
# percent-encoding is not an MCP path.
_MCP = re.compile(
    rb"/mcp(/(?!(?:\.|%2[Ee]){1,2}\Z)(?:[^/%]|%(?!2[Ff])[0-9A-Fa-f]{2})+)?"
)
_CONTEXT = re.compile(r"[A-Za-z0-9_-]+\.([A-Za-z0-9_-]+)\.[A-Za-z0-9_-]+")
_CALLER = re.compile(r"([^/]+)/([^/]+)")
_NOSNIFF = {"x-content-type-options": "nosniff"}
_INDEX_MD = "index.md"
_MALFORMED = PlainTextResponse(
    "Malformed Holon context\n",
    status_code=400,
    headers=_NOSNIFF,
)


@dataclass(frozen=True)
class App:
    """An app's module: its MCP server, and the directory of its page."""

    server: MCPServer[Any]
    frontend: Path | None = None


def load(entry: str) -> App:
    """Import an app's module, such as ``server.py`` or ``src/server.py``, from the current directory.

    The module defines ``server``, an ``MCPServer``, and may define ``frontend``, the directory of its page, unless
    ``server`` carries one.
    """
    sys.path.insert(0, os.getcwd())
    name = ".".join(PurePath(entry.removesuffix(".py")).parts)
    module = importlib.import_module(name)
    server = getattr(module, "server", None)
    if not isinstance(server, MCPServer):
        raise TypeError(f"{entry} must define server, an MCPServer")
    # An app made with ``holon.app.define_app`` carries its page's directory itself.
    frontend = os.fspath(
        getattr(module, "frontend", None) or getattr(server, "frontend", None) or ""
    )
    return App(server, Path(frontend).absolute() if frontend else None)


async def serve(app: App) -> None:
    """Serve ``app`` on ``HOST`` and ``PORT``, or else on 127.0.0.1:3000.

    The MCP endpoint is at ``/mcp`` and ``/mcp/<app>``, and the frontend's files are everywhere else. With
    ``OTEL_EXPORTER_OTLP_ENDPOINT`` set, as Holon sets it, the MCP SDK's spans for each request and each call to a
    dependency are exported there, the last of them as the server stops.
    """
    provider = TracerProvider()
    if os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT"):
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
        timeout_graceful_shutdown=1,
    )

    class Server(uvicorn.Server):
        async def shutdown(self, sockets: list[socket.socket] | None = None) -> None:
            listen = app.server.session_manager.app.get_request_handler(
                "subscriptions/listen"
            )
            if listen is not None and isinstance(listen.handler, ListenHandler):
                listen.handler.close()
            for each in app.server.middleware:
                if isinstance(each, Events):
                    each.close()
            await super().shutdown(sockets)
            provider.shutdown()

    await Server(config).serve()


def _asgi(app: App, platform: bool | None = None) -> ASGIApp:
    server = app.server
    served = server.streamable_http_app(
        stateless_http=True,
        transport_security=TransportSecuritySettings(
            enable_dns_rebinding_protection=False
        ),
    )
    mcp = AuthContextMiddleware(server.session_manager.handle_request)
    if platform is None:
        platform = os.environ.get("HOLON_PLATFORM") == "1"

    async def dispatch(scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "lifespan":
            await served(scope, receive, send)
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
        read = _admit(headers) if platform else ("", None)
        if read is None:
            # A context the waypoint could not have sent is a malformed request (RFC 9110 §15.5.1).
            await _MALFORMED(scope, receive, send)
            return
        token, admitted = read
        scope["user"] = UnauthenticatedUser()
        scope["auth"] = AuthCredentials()
        if admitted is not None:
            scope["user"] = AuthenticatedUser(admitted)
            scope["auth"] = AuthCredentials(admitted.scopes)
        request = _Request(token)
        current = _request.set(request)
        # The SDK's server span parents on params._meta, else on this context: the caller's trace headers.
        trace = tracing.attach(propagate.extract(Headers(scope=scope)))
        try:
            await mcp(scope, receive, send)
        finally:
            request.ended = True
            tracing.detach(trace)
            _request.reset(current)

    return dispatch


class _Principal(BaseModel, strict=True):
    iss: str | None = None
    sub: str | None = None
    client_id: str | None = None
    scope: str | None = None
    claims: dict[str, Any] | None = None
    act: dict[str, Any] | None = None


class _Claims(BaseModel, strict=True):
    principal: _Principal | None = None


def _admit(
    headers: list[tuple[bytes, bytes]],
) -> tuple[str, AccessToken | None] | None:
    """The request's context and who it comes from, or None when the waypoint's headers are malformed.

    The waypoint names the calling app of the session, a lifecycle hook's job as its app.
    """
    contexts = [value for name, value in headers if name == b"x-holon-context"]
    callers = [value for name, value in headers if name == b"x-holon-caller"]
    if len(contexts) > 1 or len(callers) > 1:
        return None
    token, principal, caller = "", None, None
    if contexts:
        token = contexts[0].decode("latin-1")
        if (form := _CONTEXT.fullmatch(token)) is None:
            return None
        payload = form[1] + "=" * (-len(form[1]) % 4)
        try:
            claims = _Claims.model_validate_json(base64.urlsafe_b64decode(payload))
        except ValueError:
            return None
        principal = claims.principal
    if callers and (caller := _CALLER.fullmatch(callers[0].decode("latin-1"))) is None:
        return None
    if principal is None and caller is None:
        return token, None
    extra: dict[str, Any] = {}
    if caller is not None:
        extra["caller"] = {"app": caller[2], "session": caller[1]}
    if principal is not None:
        extra |= {"iss": principal.iss or "", "sub": principal.sub or ""}
        if principal.claims is not None:
            extra["claims"] = principal.claims
        if principal.act is not None:
            extra["act"] = principal.act
    scope = (principal.scope if principal else None) or ""
    return token, AccessToken(
        token=token,
        client_id=(principal.client_id if principal else None) or "",
        scopes=[each for each in scope.split(" ") if each],
        subject=extra.get("sub"),
        claims=extra,
    )


def _page(directory: Path | None, scope: Scope) -> Response:
    path: str = scope["path"]
    raw = quote(path)
    request = Headers(scope=scope)
    accept = ", ".join(request.getlist("accept"))
    if directory is None or scope["method"] not in ("GET", "HEAD"):
        return _missing(directory, raw, accept)
    found = _file(directory, path)
    if found is None:
        if (
            path == "/og-player.html"
            and (preview := _previewed(directory))
            and preview.video
        ):
            return Response(PLAYER, media_type="text/html", headers=_NOSNIFF)
        source = _twinned(directory, path) if path.endswith(".md") else None
        if source is None:
            return _missing(directory, raw, accept)
        return _markdown_response(markdown(_read(source)))
    name, index = found
    kind = _type(name)
    headers = dict(_NOSNIFF)
    if kind == "text/html":
        headers["vary"] = "Accept"
        if prefers_markdown(accept):
            own = _file(directory, _twin(path, index))
            if own and not own[1]:
                return FileResponse(own[0], media_type=MARKDOWN_TYPE, headers=headers)
            return _markdown_response(markdown(_read(name)), headers=headers)
        reference = "./" + _twin(raw.rsplit("/", 1)[-1], index)
        headers["link"] = f'<{reference}>; rel="alternate"; type="{MARKDOWN_TYPE}"'
        if preview := _previewed(directory):
            page = with_preview(_read(name), _origin(request), raw, preview)
            return Response(page.encode(), media_type=kind, headers=headers)
    return FileResponse(name, media_type=kind, headers=headers)


def _type(name: Path) -> str:
    """A file's media type by its extension, with ``.md`` registered as Markdown's by `RFC 7763 §2`_.

    .. _RFC 7763 §2: https://www.rfc-editor.org/rfc/rfc7763.html#section-2
    """
    if name.suffix == ".md":
        return MARKDOWN_TYPE
    return mimetypes.guess_type(name)[0] or "application/octet-stream"


def _markdown_response(
    body: str, *, status: int = 200, headers: dict[str, str] = _NOSNIFF
) -> Response:
    return Response(body, status_code=status, media_type=MARKDOWN_TYPE, headers=headers)


def _read(name: Path) -> str:
    return name.read_text(encoding="utf-8", errors="replace")


def _file(directory: Path, path: str) -> tuple[Path, bool] | None:
    if "/." in path or "\\" in path:
        return None
    try:
        root = directory.resolve()
        name = (root / path.lstrip("/")).resolve()
        index = name.is_dir()
        if index:
            name = (name / "index.html").resolve()
        if name.is_relative_to(root) and name.is_file():
            return name, index
    except (OSError, ValueError):
        pass
    return None


def _previewed(directory: Path) -> Media | None:
    png = _file(directory, "/og.png")
    if png is None:
        return None
    try:
        return media(png[0], _file(directory, "/og.mp4") is not None)
    except OSError:
        return None


def _origin(request: Headers) -> str:
    def forwarded(name: str, absent: str) -> str:
        value = request.get(name)
        return absent if value is None else value.split(",")[0].strip()

    scheme = forwarded("x-forwarded-proto", "http")
    host = forwarded("x-forwarded-host", request.get("host", ""))
    return f"{scheme}://{host}{forwarded('x-forwarded-prefix', '').rstrip('/')}"


def _twin(path: str, index: bool) -> str:
    return posixpath.join(path, _INDEX_MD) if index else f"{path}.md"


def _twinned(directory: Path, path: str) -> Path | None:
    index = path.endswith(f"/{_INDEX_MD}")
    source = _file(directory, path.removesuffix(_INDEX_MD if index else ".md"))
    if source is None or source[1] != index or _type(source[0]) != "text/html":
        return None
    return source[0]


def _missing(directory: Path | None, raw: str, accept: str) -> Response:
    """A 404 that explains itself to a request that prefers Markdown (`RFC 9110 §15.5.5`_).

    .. _RFC 9110 §15.5.5: https://www.rfc-editor.org/rfc/rfc9110.html#section-15.5.5
    """
    if not prefers_markdown(accept):
        return Response(status_code=404, headers={"vary": "Accept"})
    up = "../" * (raw.count("/") - 1) or "./"
    home = directory is not None and _file(directory, "/") is not None
    target = up + _INDEX_MD
    following = f"\n\nThe home page is at [{target}]({target})." if home else ""
    body = f"# Not found\n\nThere is no page at this address.{following}\n"
    return _markdown_response(body, status=404, headers={**_NOSNIFF, "vary": "Accept"})


if __name__ == "__main__":
    asyncio.run(serve(load(sys.argv[1])))
