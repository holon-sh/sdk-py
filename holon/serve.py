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
import time
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path, PurePath
from typing import Annotated, Any
from urllib.parse import quote

import httpx2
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


async def serve(app: App) -> None:
    """Serve ``app`` on ``HOST`` and ``PORT``, or else on 127.0.0.1:3000.

    The MCP endpoint is at ``/mcp`` and ``/mcp/<app>``, and the frontend's files are everywhere else. With
    ``OTEL_EXPORTER_OTLP_ENDPOINT`` set (and ``OTEL_SDK_DISABLED`` not ``true``), the MCP SDK's spans for
    each request and each call to a dependency are exported there, the last of them as the server stops.

    On SIGTERM it takes no new calls and finishes those in flight, for up to 50 seconds.
    """
    provider: TracerProvider | None = None
    disabled = os.environ.get("OTEL_SDK_DISABLED", "").strip().lower() == "true"
    if os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT") and not disabled:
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
            if not name.startswith(b"x-holon-") and name != b"authorization"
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
        keeping = asyncio.create_task(_keep_identity(request))
        try:
            await mcp(scope, listen, answer)
        finally:
            keeping.cancel()
            request.end(hung_up=hung_up)
            tracing.detach(active)
            auth_context_var.reset(auth_token)
            _request.reset(current)

    return dispatch


async def _keep_identity(request: _Request) -> None:
    """Exchange the identity of a call that goes on for the next one, which Holon gives only while the call is a task that runs (RFC 8693)."""
    while (left := (request.expires_at or 0) - time.time()) > 0:
        await asyncio.sleep(max(1, left / 2))
        form = {
            "grant_type": "urn:ietf:params:oauth:grant-type:token-exchange",
            "subject_token": request.token,
            "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
        }
        with suppress(httpx2.HTTPError):
            async with httpx2.AsyncClient(trust_env=False) as client:
                holon = os.environ.get("HOLON_APPS_URL")
                answer = await client.post(f"{holon}/auth/token", data=form)
            if answer.status_code == 400:
                return
            issued = answer.raise_for_status().json()
            request.token = issued["access_token"]
            request.expires_at = time.time() + issued["expires_in"]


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


def _admit(
    headers: list[tuple[bytes, bytes]],
) -> tuple[str, AccessToken | None, float | None]:
    """The request's context, who it comes from, and when the context expires.

    Raises:
        ValueError: The waypoint's headers are malformed.
    """
    contexts = [value for name, value in headers if name == b"x-holon-context"]
    callers = [value for name, value in headers if name == b"x-holon-caller"]
    if len(contexts) > 1 or len(callers) > 1:
        raise ValueError("repeated header")
    token, claims, extra = "", _Claims(), dict[str, Any]()
    if contexts:
        token = contexts[0].decode("latin-1")
        if (form := _CONTEXT.fullmatch(token)) is None:
            raise ValueError("malformed context")
        payload = form[1] + "=" * (-len(form[1]) % 4)
        claims = _Claims.model_validate_json(base64.urlsafe_b64decode(payload))
    client_id = ""
    if callers:
        raw = callers[0].decode("latin-1")
        session, sep, app = raw.partition("/")
        if not sep or not _valid_app_name(app) or not _valid_session_name(session):
            raise ValueError("malformed caller")
        client_id = raw
        extra["caller"] = {"app": app, "session": session}
    if (principal := claims.principal) is not None:
        client_id = principal.client_id or ""
        extra |= {"iss": principal.iss, "sub": principal.sub}
        if principal.claims is not None:
            extra["claims"] = principal.claims
        if principal.act is not None:
            extra["act"] = principal.act
    if not extra:
        return token, None, claims.exp
    scope = (principal.scope if principal else None) or ""
    admitted = AccessToken(
        token="",
        client_id=client_id,
        scopes=[each for each in scope.split(" ") if each],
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


def _page(directory: Path | None, scope: Scope) -> Response:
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
                directory = web
        except OSError:
            pass
    path: str = scope["path"]
    raw = quote(path)
    request = Headers(scope=scope)
    accept = ", ".join(request.getlist("accept"))
    if directory is None or scope["method"] not in ("GET", "HEAD"):
        return _missing(directory, raw, accept)
    found = _file(directory, path)
    if found is None:
        return _missing(directory, raw, accept)
    name, index = found
    kind = _type(name)
    headers = dict(_NOSNIFF)
    if kind == "text/html":
        own = _file(directory, _twin(path, index))
        if own and not own[1]:
            headers["vary"] = "Accept"
            if _prefers_markdown(accept):
                return FileResponse(own[0], media_type=_MARKDOWN_TYPE, headers=headers)
            reference = "./" + _twin(raw.rsplit("/", 1)[-1], index)
            headers["link"] = f'<{reference}>; rel="alternate"; type="{_MARKDOWN_TYPE}"'
    return FileResponse(name, media_type=kind, headers=headers)


def _type(name: Path) -> str:
    if name.suffix == ".md":
        return _MARKDOWN_TYPE
    return mimetypes.guess_type(name)[0] or "application/octet-stream"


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


def _twin(path: str, index: bool) -> str:
    return posixpath.join(path, _INDEX_MD) if index else f"{path}.md"


def _missing(directory: Path | None, raw: str, accept: str) -> Response:
    if not _prefers_markdown(accept):
        return Response(status_code=404, headers={"vary": "Accept"})
    up = "../" * (raw.count("/") - 1) or "./"
    home = directory is not None and _file(directory, f"/{_INDEX_MD}") is not None
    target = up + _INDEX_MD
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
