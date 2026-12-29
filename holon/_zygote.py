"""Pre-warmed fork server for fast ``holon.serve`` reloads."""

from __future__ import annotations

import asyncio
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


class _Reload(BaseModel, strict=True, extra="forbid"):
    entry: Annotated[str, Field(min_length=1)]
    host: _EnvValue | None = None
    port: Annotated[int, Field(ge=0, le=65535)] | None = None
    env: dict[_EnvKey, _EnvValue | None] = Field(default_factory=dict)


def _signal_group(pid: int, sig: int) -> bool:
    try:
        os.killpg(pid, sig)
    except ProcessLookupError:
        return True
    except PermissionError:
        return False
    return True


def _group_alive(pid: int) -> bool:
    try:
        os.killpg(pid, 0)
    except (ProcessLookupError, PermissionError):
        return False
    return True


def _writable(stream: Any) -> bool:
    with suppress(AttributeError, OSError, ValueError):
        poller = select.poll()
        poller.register(stream.fileno(), select.POLLOUT)
        events = poller.poll(0)
        return bool(events and (events[0][1] & select.POLLOUT))
    return True


def _flush_if_writable(stream: Any) -> None:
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
    parent_fds: Sequence[int],
) -> NoReturn:
    code = 1
    notified = False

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
            app = load(request.entry)
            asyncio.run(
                serve(
                    app,
                    on_ready=lambda host, port: notify({"host": host, "port": port}),
                )
            )
        except SystemExit as error:
            code = error.code if isinstance(error.code, int) else 1
            _flush_if_writable(sys.stdout)
            _flush_if_writable(sys.stderr)
            notify({"error": f"server exited with status {error.code}"})
        else:
            _flush_if_writable(sys.stdout)
            _flush_if_writable(sys.stderr)
            notify({"error": "server exited before ready"})
            code = 0
        finally:
            if (exc := sys.exception()) is not None:
                _log_exception(exc)
                _flush_if_writable(sys.stdout)
                _flush_if_writable(sys.stderr)
                with suppress(BaseException):
                    notify({"error": str(exc) or type(exc).__name__})
    finally:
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
        self._children: set[int] = set()
        self._workers: set[int] = set()

    def _reap(self) -> None:
        with suppress(ChildProcessError):
            while (pid := os.waitpid(-1, os.WNOHANG)[0]) != 0:
                self._children.discard(pid)
        self._workers = {
            pid for pid in self._workers if pid in self._children or _group_alive(pid)
        }

    def _wait(self, fd: int | None = None, *, timeout: float | None = None) -> bool:
        fds = [self._wake_r] if fd is None else [fd, self._wake_r]
        ready, _, _ = select.select(fds, (), (), timeout)
        with suppress(BlockingIOError):
            while os.read(self._wake_r, 4096):
                pass
        self._reap()
        return not self._stopping and fd in ready

    def _stop_pids(self, pids: set[int], *, timeout: float) -> None:
        self._reap()
        for pid in pids & self._workers:
            _signal_group(pid, signal.SIGTERM)
        deadline = time.monotonic() + timeout
        while live := (pids & self._workers):
            if (remaining := deadline - time.monotonic()) <= 0:
                for pid in live:
                    killed = _signal_group(pid, signal.SIGKILL)
                    if pid in self._children:
                        flags = 0 if killed else os.WNOHANG
                        with suppress(ChildProcessError):
                            os.waitpid(pid, flags)
                        self._children.discard(pid)
                    self._workers.discard(pid)
                return
            wait = min(remaining, 0.05) if live - self._children else remaining
            self._wait(timeout=wait)

    def _read_ready(self, pipe_r: int) -> dict[str, Any]:
        deadline = time.monotonic() + self._timeout
        buf = bytearray()
        while b"\n" not in buf:
            if self._stopping:
                return {"error": "zygote shutting down"}
            if (remaining := deadline - time.monotonic()) <= 0:
                return {"error": "worker startup timed out"}
            if self._wait(pipe_r, timeout=remaining):
                if not (chunk := os.read(pipe_r, 4096)):
                    break
                buf.extend(chunk)
        with suppress(ValueError):
            result: dict[str, Any] = json.loads(buf.split(b"\n", 1)[0])
            return result
        return {"error": "worker exited before ready"}

    def reload(
        self, request: _Reload, *, close_fds: Sequence[int]
    ) -> tuple[int, dict[str, Any]]:
        self._reap()
        pipe_r, pipe_w = os.pipe()
        try:
            _flush_if_writable(sys.stdout)
            _flush_if_writable(sys.stderr)
            pid = os.fork()
        except BaseException:
            os.close(pipe_r)
            os.close(pipe_w)
            raise
        if pid == 0:
            _run_worker(
                self._load,
                self._serve,
                request,
                pipe_w,
                (*close_fds, self._wake_r, self._wake_w, pipe_r),
            )
        os.close(pipe_w)
        try:
            with suppress(OSError):
                os.setpgid(pid, pid)
            self._children.add(pid)
            self._workers.add(pid)
            result = self._read_ready(pipe_r)
        finally:
            os.close(pipe_r)
        if "port" not in result:
            self._stop_pids({pid}, timeout=5.0)
            return 500, {
                "error": str(result.get("error", "worker exited before ready"))
            }
        return 200, {"pid": pid, **result}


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
            status, payload = zygote.reload(
                request,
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
