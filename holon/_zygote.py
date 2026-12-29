"""Pre-warmed fork server for fast ``holon.serve`` reloads."""

from __future__ import annotations

import asyncio
import http.server
import importlib
import json
import os
import selectors
import signal
import socketserver
import sys
import time
import traceback
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import suppress
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, NoReturn

from pydantic import BaseModel, Field, ValidationError

if TYPE_CHECKING:
    from holon.serve import App

_PREWARM = (
    "holon.app",
    "uvicorn.lifespan.on",
    "uvicorn.protocols.http.auto",
    "anyio._backends._asyncio",
)
_MAX_BODY = 65536


class _Reload(BaseModel, strict=True, extra="forbid"):
    entry: Annotated[str, Field(min_length=1)]
    host: Annotated[str, Field(min_length=1)] | None = None
    port: Annotated[int, Field(ge=0, le=65535)] | None = None
    env: dict[str, str | None] = Field(default_factory=dict)


def _write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        view = view[os.write(fd, view) :]


def _run_worker(
    load: Callable[[str], App],
    serve: Callable[..., Awaitable[None]],
    request: _Reload,
    host: str,
    port: int,
    pipe_w: int,
    parent_fds: Sequence[int],
) -> NoReturn:
    signal.set_wakeup_fd(-1)
    for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGCHLD):
        signal.signal(sig, signal.SIG_DFL)
    for fd in parent_fds:
        with suppress(OSError):
            os.close(fd)
    for key, value in request.env.items():
        if value is None:
            os.environ.pop(key, None)
        else:
            os.environ[key] = value
    os.environ["HOST"] = host
    os.environ["PORT"] = str(port)
    notified = False

    def notify(payload: str) -> None:
        nonlocal notified
        if notified:
            return
        notified = True
        try:
            _write_all(pipe_w, payload.encode("utf-8"))
        finally:
            os.close(pipe_w)

    code = 1
    try:
        try:
            importlib.invalidate_caches()
            app = load(request.entry)
            asyncio.run(serve(app, on_ready=lambda bound: notify(f"ok:{bound}\n")))
        except SystemExit as error:
            code = error.code if isinstance(error.code, int) else 1
            notify(f"err:server exited with status {error.code}\n")
        else:
            notify("err:server exited before ready\n")
            code = 0
    finally:
        if (exc := sys.exception()) is not None:
            traceback.print_exception(exc)
            notify(f"err:{exc or type(exc).__name__}\n")
        sys.stdout.flush()
        sys.stderr.flush()
        os._exit(code)


class _UnixServer(socketserver.UnixStreamServer):
    allow_reuse_address = True

    def __init__(
        self,
        socket_path: str,
        handler: type[http.server.BaseHTTPRequestHandler],
    ) -> None:
        previous_umask = os.umask(0o177)
        try:
            super().__init__(socket_path, handler)
        finally:
            os.umask(previous_umask)


class _Zygote:
    def __init__(
        self,
        load: Callable[[str], App],
        serve: Callable[..., Awaitable[None]],
        drain: float,
        wake_r: int,
        wake_w: int,
    ) -> None:
        self._load = load
        self._serve = serve
        self._drain = drain
        self._wake_r = wake_r
        self._wake_w = wake_w
        self._server_fd = -1
        self._stopping = False
        self._workers: set[int] = set()
        self._active: tuple[int, int] | None = None

    def _drain_wake(self) -> None:
        with suppress(BlockingIOError):
            while os.read(self._wake_r, 4096):
                pass
        self._reap()

    def _drop(self, pid: int) -> None:
        self._workers.discard(pid)
        if self._active is not None and self._active[0] == pid:
            self._active = None

    def _reap(self) -> None:
        while True:
            try:
                pid, _ = os.waitpid(-1, os.WNOHANG)
            except ChildProcessError:
                return
            if pid == 0:
                return
            self._drop(pid)

    def _stop_pids(self, pids: set[int], *, timeout: float) -> None:
        self._reap()
        for pid in pids & self._workers:
            with suppress(ProcessLookupError):
                os.kill(pid, signal.SIGTERM)
        deadline = time.monotonic() + timeout
        with selectors.DefaultSelector() as selector:
            selector.register(self._wake_r, selectors.EVENT_READ)
            while live := (pids & self._workers):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    for pid in live:
                        with suppress(ProcessLookupError):
                            os.kill(pid, signal.SIGKILL)
                    for pid in live:
                        with suppress(ChildProcessError):
                            os.waitpid(pid, 0)
                        self._drop(pid)
                    return
                if selector.select(timeout=remaining):
                    self._drain_wake()
                else:
                    self._reap()

    def stop_active(self) -> None:
        self._reap()
        if self._active is not None:
            pid = self._active[0]
            self._active = None
            self._stop_pids({pid}, timeout=self._drain + 5)

    def _read_ready(self, pipe_r: int) -> str:
        chunks: list[bytes] = []
        with selectors.DefaultSelector() as selector:
            selector.register(pipe_r, selectors.EVENT_READ)
            selector.register(self._wake_r, selectors.EVENT_READ)
            while True:
                for key, _ in selector.select():
                    if key.fileobj == self._wake_r:
                        self._drain_wake()
                        if self._stopping:
                            return "err:zygote shutting down"
                    else:
                        chunk = os.read(pipe_r, 4096)
                        if not chunk:
                            return (
                                b"".join(chunks)
                                .decode("utf-8", errors="replace")
                                .strip()
                            )
                        chunks.append(chunk)

    def reload(self, request: _Reload, *, client_fd: int) -> tuple[int, dict[str, Any]]:
        self._reap()
        host = request.host or os.environ.get("HOST", "127.0.0.1")
        port = (
            request.port
            if request.port is not None
            else int(os.environ.get("PORT", "3000"))
        )
        if self._active is not None and port != 0 and self._active[1] == port:
            self.stop_active()
        pipe_r, pipe_w = os.pipe()
        sys.stdout.flush()
        sys.stderr.flush()
        pid = os.fork()
        if pid == 0:
            _run_worker(
                self._load,
                self._serve,
                request,
                host,
                port,
                pipe_w,
                (self._server_fd, client_fd, self._wake_r, self._wake_w, pipe_r),
            )
        os.close(pipe_w)
        self._workers.add(pid)
        try:
            outcome = self._read_ready(pipe_r)
        finally:
            os.close(pipe_r)
        if not outcome.startswith("ok:"):
            self._stop_pids({pid}, timeout=5.0)
            reason = outcome.removeprefix("err:") or "worker exited before ready"
            return 500, {"error": reason}
        bound = int(outcome.removeprefix("ok:"))
        previous = self._active[0] if self._active is not None else None
        self._active = (pid, bound)
        if previous is not None and previous in self._workers:
            with suppress(ProcessLookupError):
                os.kill(previous, signal.SIGTERM)
        return 200, {"pid": pid, "host": host, "port": bound}

    def run(self, socket_path: str) -> None:
        path = Path(socket_path)
        path.unlink(missing_ok=True)
        zygote = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def address_string(self) -> str:
                return "unix"

            def log_message(self, format: str, *args: object) -> None:
                pass

            def _reply(
                self, status: int, payload: Mapping[str, Any] | None = None
            ) -> None:
                body = b"" if payload is None else json.dumps(payload).encode("utf-8")
                self.send_response(status)
                if body:
                    self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(body)))
                self.end_headers()
                if body:
                    self.wfile.write(body)

            def do_GET(self) -> None:
                if self.path == "/health":
                    self._reply(200, {"pid": os.getpid()})
                else:
                    self._reply(404, {"error": "not found"})

            def do_POST(self) -> None:
                if self.path == "/stop":
                    zygote.stop_active()
                    self._reply(204)
                    return
                if self.path != "/reload":
                    self._reply(404, {"error": "not found"})
                    return
                raw_length = self.headers.get("content-length", "").strip()
                if not (raw_length.isascii() and raw_length.isdigit()):
                    self._reply(400, {"error": "invalid content-length"})
                    return
                length = int(raw_length)
                if length > _MAX_BODY:
                    self._reply(413, {"error": "request body too large"})
                    return
                try:
                    request = _Reload.model_validate_json(self.rfile.read(length))
                except ValidationError as error:
                    self._reply(400, {"error": str(error)})
                    return
                status, payload = zygote.reload(
                    request, client_fd=self.connection.fileno()
                )
                self._reply(status, payload)

        with _UnixServer(socket_path, Handler) as server:
            self._server_fd = server.fileno()
            try:
                with selectors.DefaultSelector() as selector:
                    selector.register(server.fileno(), selectors.EVENT_READ)
                    selector.register(self._wake_r, selectors.EVENT_READ)
                    while not self._stopping:
                        for key, _ in selector.select():
                            if key.fileobj == self._wake_r:
                                self._drain_wake()
                            elif not self._stopping:
                                server.handle_request()
                                self._reap()
            finally:
                self._stop_pids(set(self._workers), timeout=self._drain + 5)
                path.unlink(missing_ok=True)


def run(
    socket_path: str,
    *,
    load: Callable[[str], App],
    serve: Callable[..., Awaitable[None]],
    drain: float,
) -> None:
    """Pre-import the SDK and serve reload requests over ``socket_path``."""
    if sys.platform == "win32":
        raise RuntimeError("holon.serve --zygote requires a POSIX platform.")
    for name in _PREWARM:
        importlib.import_module(name)
    wake_r, wake_w = os.pipe()
    os.set_blocking(wake_r, False)
    os.set_blocking(wake_w, False)
    zygote = _Zygote(load, serve, drain, wake_r, wake_w)

    def stop(*_: object) -> None:
        zygote._stopping = True

    previous_wake = signal.set_wakeup_fd(wake_w, warn_on_full_buffer=False)
    previous_handlers = {
        signal.SIGTERM: signal.signal(signal.SIGTERM, stop),
        signal.SIGINT: signal.signal(signal.SIGINT, stop),
        signal.SIGCHLD: signal.signal(signal.SIGCHLD, lambda *_: None),
    }
    try:
        zygote.run(socket_path)
    finally:
        signal.set_wakeup_fd(previous_wake)
        for sig, handler in previous_handlers.items():
            signal.signal(sig, handler)
        os.close(wake_r)
        os.close(wake_w)
