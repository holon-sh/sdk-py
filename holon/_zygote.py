"""Pre-warmed fork server for fast ``holon.serve`` reloads."""

from __future__ import annotations

import asyncio
import http.server
import importlib
import json
import os
import select
import signal
import socket
import socketserver
import sys
import time
import traceback
from collections.abc import Callable, Coroutine, Mapping, Sequence
from contextlib import ExitStack, suppress
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, NoReturn

from pydantic import BaseModel, Field

if TYPE_CHECKING:
    from holon.serve import App

_PREWARM = (
    "holon.app",
    "uvicorn.lifespan.on",
    "uvicorn.protocols.http.auto",
    "anyio._backends._asyncio",
)
_MAX_BODY = 65536
_EnvKey = Annotated[str, Field(min_length=1, pattern=r"\A[^\x00=]+\z")]
_EnvValue = Annotated[str, Field(pattern=r"\A[^\x00]*\z")]
_Host = Annotated[str, Field(min_length=1, pattern=r"\A[^\x00]+\z")]


class _Reload(BaseModel, strict=True, extra="forbid"):
    entry: Annotated[str, Field(min_length=1)]
    host: _Host | None = None
    port: Annotated[int, Field(ge=0, le=65535)] | None = None
    env: dict[_EnvKey, _EnvValue | None] = Field(default_factory=dict)

    def resolved(self) -> tuple[str, int]:
        env = {**os.environ, **self.env}
        host = self.host or env.get("HOST") or "127.0.0.1"
        port = self.port
        if port is None:
            raw = env.get("PORT")
            port = int("3000" if raw is None else raw)
            if not 0 <= port <= 65535:
                raise ValueError("port out of range")
        return host, port


def _signal(pid: int, sig: int) -> None:
    with suppress(ProcessLookupError):
        os.kill(pid, sig)


def _run_worker(
    load: Callable[[str], App],
    serve: Callable[..., Coroutine[Any, Any, None]],
    request: _Reload,
    host: str,
    port: int,
    sock: socket.socket,
    wait_for_port: bool,
    parent_fds: Sequence[int],
) -> NoReturn:
    code = 1

    def notify(payload: str) -> None:
        if sock.fileno() != -1:
            line = payload.replace("\n", " ")
            with suppress(OSError):
                sock.sendall(f"{line}\n".encode())
            sock.close()

    try:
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
        importlib.invalidate_caches()
        app = load(request.entry)
        if wait_for_port:
            sock.sendall(b"loaded\n")
            if sock.recv(1) != b"g":
                raise SystemExit(0)
        asyncio.run(serve(app, on_ready=lambda bound: notify(f"ok:{bound}")))
    except SystemExit as error:
        code = error.code if isinstance(error.code, int) else 1
        notify(f"err:server exited with status {error.code}")
    else:
        notify("err:server exited before ready")
        code = 0
    finally:
        if (exc := sys.exception()) is not None:
            traceback.print_exception(exc)
            notify(f"err:{exc or type(exc).__name__}")
        sys.stdout.flush()
        sys.stderr.flush()
        os._exit(code)


class _Zygote:
    def __init__(
        self,
        load: Callable[[str], App],
        serve: Callable[..., Coroutine[Any, Any, None]],
        timeout: float,
        wake_r: int,
        wake_w: int,
    ) -> None:
        self._load, self._serve, self._timeout = load, serve, timeout
        self._wake_r, self._wake_w = wake_r, wake_w
        self._stopping = False
        self._workers: set[int] = set()
        self._active_pid = self._active_port = 0

    def _drop(self, pid: int) -> None:
        self._workers.discard(pid)
        if pid == self._active_pid:
            self._active_pid = self._active_port = 0

    def _reap(self) -> None:
        with suppress(ChildProcessError):
            while (pid := os.waitpid(-1, os.WNOHANG)[0]) != 0:
                self._drop(pid)

    def _wait(self, fd: int | None = None, *, timeout: float | None = None) -> bool:
        fds = [self._wake_r] if fd is None else [fd, self._wake_r]
        ready, _, _ = select.select(fds, (), (), timeout)
        if self._wake_r in ready:
            with suppress(BlockingIOError):
                while os.read(self._wake_r, 4096):
                    pass
        self._reap()
        return not self._stopping and fd in ready

    def _stop_pids(self, pids: set[int], *, timeout: float) -> None:
        self._reap()
        for pid in pids & self._workers:
            _signal(pid, signal.SIGTERM)
        deadline = time.monotonic() + timeout
        while live := (pids & self._workers):
            if (remaining := deadline - time.monotonic()) <= 0:
                for pid in live:
                    _signal(pid, signal.SIGKILL)
                    with suppress(ChildProcessError):
                        os.waitpid(pid, 0)
                    self._drop(pid)
                return
            self._wait(timeout=remaining)

    def stop_active(self) -> None:
        self._stop_pids({self._active_pid}, timeout=self._timeout)

    def _read_line(self, sock: socket.socket, deadline: float) -> str:
        buf = bytearray()
        while b"\n" not in buf:
            if self._stopping:
                return "err:zygote shutting down"
            if (remaining := deadline - time.monotonic()) <= 0:
                return "err:worker startup timed out"
            if self._wait(sock.fileno(), timeout=remaining):
                if not (chunk := sock.recv(4096)):
                    break
                buf.extend(chunk)
        return buf.decode("utf-8", errors="replace").strip()

    def reload(
        self,
        request: _Reload,
        host: str,
        port: int,
        *,
        close_fds: Sequence[int],
    ) -> tuple[int, dict[str, Any]]:
        self._reap()
        same_port = port != 0 and port == self._active_port
        parent_sock, child_sock = socket.socketpair()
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
                child_sock,
                same_port,
                (*close_fds, self._wake_r, self._wake_w, parent_sock.fileno()),
            )
        child_sock.close()
        self._workers.add(pid)
        deadline = time.monotonic() + self._timeout
        with parent_sock:
            outcome = self._read_line(parent_sock, deadline)
            if outcome == "loaded":
                self.stop_active()
                if not self._stopping:
                    with suppress(OSError):
                        parent_sock.sendall(b"g")
                outcome = self._read_line(parent_sock, deadline)
        if not outcome.startswith("ok:"):
            self._stop_pids({pid}, timeout=5.0)
            return 500, {
                "error": outcome.removeprefix("err:") or "worker exited before ready"
            }
        bound = int(outcome.removeprefix("ok:"))
        previous = self._active_pid
        self._active_pid, self._active_port = pid, bound
        if previous:
            _signal(previous, signal.SIGTERM)
        return 200, {"pid": pid, "host": host, "port": bound}


def run(
    socket_path: str,
    *,
    load: Callable[[str], App],
    serve: Callable[..., Coroutine[Any, Any, None]],
    timeout: float,
) -> None:
    """Pre-import the SDK and serve reload requests over ``socket_path``."""
    if sys.platform == "win32":
        raise RuntimeError("holon.serve --zygote requires a POSIX platform.")
    for name in _PREWARM:
        importlib.import_module(name)
    wake_r, wake_w = os.pipe()
    os.set_blocking(wake_r, False)
    os.set_blocking(wake_w, False)
    zygote = _Zygote(load, serve, timeout, wake_r, wake_w)

    def stop(*_: object) -> None:
        zygote._stopping = True

    class Handler(http.server.BaseHTTPRequestHandler):
        timeout = 5.0

        def address_string(self) -> str:
            return "unix"

        def log_message(self, format: str, *args: object) -> None:
            pass

        def _reply(self, status: int, payload: Mapping[str, Any] | None = None) -> None:
            body = b"" if payload is None else json.dumps(payload).encode()
            self.send_response(status)
            if body:
                self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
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
            try:
                length = int(self.headers.get("content-length", ""))
                if not 0 <= length <= _MAX_BODY:
                    raise ValueError("invalid content-length")
                request = _Reload.model_validate_json(self.rfile.read(length))
                host, port = request.resolved()
            except ValueError as error:
                self._reply(400, {"error": str(error)})
                return
            status, payload = zygote.reload(
                request,
                host,
                port,
                close_fds=(server.fileno(), self.connection.fileno()),
            )
            self._reply(status, payload)

    path = Path(socket_path)
    with ExitStack() as stack:
        stack.callback(os.close, wake_r)
        stack.callback(os.close, wake_w)
        stack.callback(
            signal.set_wakeup_fd,
            signal.set_wakeup_fd(wake_w, warn_on_full_buffer=False),
        )
        for sig, handler in (
            (signal.SIGTERM, stop),
            (signal.SIGINT, stop),
            (signal.SIGCHLD, lambda *_: None),
        ):
            stack.callback(signal.signal, sig, signal.signal(sig, handler))
        previous_umask = os.umask(0o177)
        try:
            server = socketserver.UnixStreamServer(socket_path, Handler)
        finally:
            os.umask(previous_umask)
        bound_inode = path.lstat().st_ino

        def cleanup_socket() -> None:
            with suppress(OSError):
                if path.lstat().st_ino == bound_inode:
                    path.unlink()

        stack.enter_context(server)
        stack.callback(cleanup_socket)
        stack.callback(lambda: zygote._stop_pids(set(zygote._workers), timeout=timeout))
        while not zygote._stopping:
            if zygote._wait(server.fileno()):
                server.handle_request()
