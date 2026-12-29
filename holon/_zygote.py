"""Pre-warmed fork server for fast ``holon.serve`` reloads."""

from __future__ import annotations

import asyncio
import errno
import http.server
import importlib
import json
import os
import select
import signal
import socketserver
import sys
import time
import traceback
from collections.abc import Callable, Coroutine, Mapping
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


class _Reload(BaseModel, strict=True, extra="forbid"):
    entry: Annotated[str, Field(min_length=1)]
    host: _EnvValue | None = None
    port: Annotated[int, Field(ge=0, le=65535)] | None = None
    env: dict[_EnvKey, _EnvValue | None] = Field(default_factory=dict)


def _killpg(pid: int, sig: int) -> int | None:
    try:
        os.killpg(pid, sig)
        return 0
    except OSError as error:
        return error.errno


def _writable(stream: Any) -> bool:
    with suppress(AttributeError, OSError, ValueError):
        fd = stream.fileno()
        poller = select.poll()
        poller.register(fd, select.POLLOUT)
        return bool(dict(poller.poll(0)).get(fd, 0) & select.POLLOUT)
    return True


def _flush(stream: Any) -> None:
    with suppress(BaseException):
        if _writable(stream):
            stream.flush()


def _log_exception(exc: BaseException) -> None:
    with suppress(BaseException):
        text = "".join(traceback.format_exception(exc))
        for offset in range(0, len(text), 128):
            if not _writable(sys.stderr):
                break
            sys.stderr.write(text[offset : offset + 128])
            sys.stderr.flush()


def _run_worker(
    load: Callable[[str], App],
    serve: Callable[..., Coroutine[Any, Any, None]],
    request: _Reload,
    pipe_w: int,
    parent_fds: tuple[int, ...],
) -> NoReturn:
    code, notified, error = 1, False, "server exited before ready"

    def notify(payload: dict[str, Any]) -> None:
        nonlocal notified
        if not notified:
            notified = True
            with suppress(OSError), os.fdopen(pipe_w, "wb") as writer:
                writer.write(json.dumps(payload).encode() + b"\n")

    try:
        try:
            os.setpgrp()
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
            if request.host is not None:
                os.environ["HOST"] = request.host
            if request.port is not None:
                os.environ["PORT"] = str(request.port)
            importlib.invalidate_caches()
            asyncio.run(
                serve(
                    load(request.entry),
                    on_ready=lambda host, port: notify({"host": host, "port": port}),
                )
            )
            code = 0
        except SystemExit as exc:
            code = exc.code if isinstance(exc.code, int) else 1
            error = f"server exited with status {exc.code}"
        except BaseException as exc:
            _log_exception(exc)
            error = str(exc) or type(exc).__name__
            raise
        finally:
            _flush(sys.stdout)
            _flush(sys.stderr)
            with suppress(BaseException):
                notify({"error": error})
    finally:
        os._exit(code)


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
    stopping = False
    workers: set[int] = set()

    def stop(*_: object) -> None:
        nonlocal stopping
        stopping = True

    def reap() -> None:
        with suppress(ChildProcessError):
            while (pid := os.waitpid(-1, os.WNOHANG)[0]) != 0:
                workers.discard(pid)

    path = Path(socket_path)
    with ExitStack() as stack:
        wake_r, wake_w = os.pipe()
        stack.callback(os.close, wake_r)
        stack.callback(os.close, wake_w)
        os.set_blocking(wake_r, False)
        os.set_blocking(wake_w, False)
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

        def wait(fd: int | None = None, *, limit: float | None = None) -> bool:
            fds = [wake_r] if fd is None else [fd, wake_r]
            ready, _, _ = select.select(fds, (), (), limit)
            with suppress(BlockingIOError):
                while os.read(wake_r, 4096):
                    pass
            reap()
            return not stopping and fd in ready

        def stop_pids(pids: set[int], grace: float) -> None:
            reap()
            groups = pids & workers
            for pid in groups:
                _killpg(pid, signal.SIGTERM)
            deadline = time.monotonic() + grace
            while (
                groups := {p for p in groups if p in workers or _killpg(p, 0) == 0}
            ) and (remaining := deadline - time.monotonic()) > 0:
                wait(limit=min(remaining, 0.05))
            for pid in groups:
                flags = os.WNOHANG if _killpg(pid, signal.SIGKILL) == errno.EPERM else 0
                if pid in workers:
                    with suppress(ChildProcessError):
                        os.waitpid(pid, flags)
                    workers.discard(pid)

        def read_ready(pipe_r: int) -> dict[str, Any]:
            deadline = time.monotonic() + timeout
            buf = bytearray()
            while b"\n" not in buf:
                if stopping:
                    return {"error": "zygote shutting down"}
                if (remaining := deadline - time.monotonic()) <= 0:
                    return {"error": "worker startup timed out"}
                if wait(pipe_r, limit=remaining):
                    if not (chunk := os.read(pipe_r, 4096)):
                        break
                    buf.extend(chunk)
            with suppress(ValueError):
                result: dict[str, Any] = json.loads(buf.split(b"\n", 1)[0])
                return result
            return {"error": "worker exited before ready"}

        def reload(request: _Reload, client_fd: int) -> tuple[int, dict[str, Any]]:
            reap()
            pipe_r, pipe_w = os.pipe()
            try:
                _flush(sys.stdout)
                _flush(sys.stderr)
                pid = os.fork()
            except BaseException:
                os.close(pipe_r)
                os.close(pipe_w)
                raise
            if pid == 0:
                _run_worker(
                    load,
                    serve,
                    request,
                    pipe_w,
                    (server.fileno(), client_fd, wake_r, wake_w, pipe_r),
                )
            os.close(pipe_w)
            try:
                with suppress(OSError):
                    os.setpgid(pid, pid)
                workers.add(pid)
                result = read_ready(pipe_r)
            finally:
                os.close(pipe_r)
            if "port" not in result:
                stop_pids({pid}, 5.0)
                return 500, {
                    "error": str(result.get("error", "worker exited before ready"))
                }
            return 200, {"pid": pid, **result}

        class Handler(http.server.BaseHTTPRequestHandler):
            timeout = 5.0

            def log_message(self, format: str, *args: object) -> None:
                pass

            def _reply(self, status: int, payload: Mapping[str, Any]) -> None:
                body = json.dumps(payload).encode()
                self.send_response(status)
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
                if self.path != "/reload":
                    self._reply(404, {"error": "not found"})
                    return
                try:
                    length = int(self.headers.get("content-length", ""))
                    if not 0 <= length <= _MAX_BODY:
                        raise ValueError("invalid content-length")
                    request = _Reload.model_validate_json(self.rfile.read(length))
                except ValueError as error:
                    self._reply(400, {"error": str(error)})
                    return
                self._reply(*reload(request, self.connection.fileno()))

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
        stack.callback(lambda: stop_pids(set(workers), timeout))
        while not stopping:
            if wait(server.fileno()):
                server.handle_request()
