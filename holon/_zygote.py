"""Pre-warmed fork server for fast ``holon.serve`` reloads."""

from __future__ import annotations

import fcntl
import importlib
import os
import select
import signal
import site
import socket
import sys
import sysconfig
import time
import traceback
from collections.abc import Callable, Iterable
from contextlib import suppress
from itertools import takewhile
from pathlib import Path
from typing import Annotated, NoReturn

from pydantic import BaseModel, Field
from pydantic_core import from_json

_PREWARM = (
    "holon.app",
    "uvicorn.lifespan.on",
    "uvicorn.protocols.http.auto",
    "anyio._backends._asyncio",
)
_STOP_SIGNALS = (signal.SIGTERM, signal.SIGINT)
_MAX_BODY = 65536
_PathStr = Annotated[str, Field(min_length=1, pattern=r"\A[^\x00]+\z")]
_EnvKey = Annotated[str, Field(min_length=1, pattern=r"\A[^\x00=]+\z")]
_EnvValue = Annotated[str, Field(pattern=r"\A[^\x00]*\z")]


class _Request(BaseModel, strict=True, extra="forbid"):
    entry: _PathStr
    cwd: _PathStr | None = None
    env: dict[_EnvKey, _EnvValue | None] | None = None


def _close_fds(fds: Iterable[int]) -> None:
    for fd in fds:
        with suppress(OSError):
            os.close(fd)


def _flush_std() -> None:
    for stream in (sys.stdout, sys.stderr):
        with suppress(AttributeError, OSError, ValueError):
            stream.flush()


def _cwd() -> str:
    with suppress(OSError):
        return os.getcwd()
    return ""


def _pythonpath(cwd: str) -> list[str]:
    if sys.flags.ignore_environment or not (raw := os.environ.get("PYTHONPATH")):
        return []
    return [os.path.abspath(p) if p else cwd for p in raw.split(os.pathsep)]


def _base_path() -> tuple[bool, list[str]]:
    cwd = _cwd()
    has_cwd = sys.path[:1] in ([""], [cwd])
    inherited = _pythonpath(cwd)
    offset = int(has_cwd)
    keys = set(inherited)
    stripped = list(
        takewhile(keys.__contains__, sys.path[offset : offset + len(inherited)])
    )
    if not stripped:
        return has_cwd, sys.path[offset:]
    dirs = [*site.getsitepackages(), *sysconfig.get_paths().values()]
    if site.ENABLE_USER_SITE and site.USER_SITE:
        dirs.append(site.USER_SITE)
    runtime_dirs = {os.path.realpath(p) for p in dirs}
    kept = [p for p in stripped if os.path.realpath(p) in runtime_dirs]
    return has_cwd, [*sys.path[offset + len(stripped) :], *kept]


def _read_request(conn: socket.socket) -> tuple[_Request, list[int]]:
    deadline = time.monotonic() + 5.0
    conn.settimeout(5.0)
    raw, fds, flags, _ = socket.recv_fds(conn, _MAX_BODY, 2)
    try:
        if flags & socket.MSG_CTRUNC:
            raise ValueError("truncated control message")
        buf = bytearray(raw)
        while True:
            try:
                parsed = from_json(buf)
                break
            except ValueError:
                from_json(buf, allow_partial="trailing-strings")
                if len(buf) >= _MAX_BODY or (rem := deadline - time.monotonic()) <= 0:
                    raise
                conn.settimeout(rem)
                if not (chunk := conn.recv(_MAX_BODY - len(buf))):
                    raise
                buf.extend(chunk)
        return _Request.model_validate(parsed), fds
    except BaseException:
        _close_fds(fds)
        raise


def run(socket_path: str, serve: Callable[[str], None]) -> None:
    """Pre-import the SDK and fork workers from requests on ``socket_path``."""
    if sys.platform == "win32":
        raise RuntimeError("holon.serve --zygote requires a POSIX platform.")
    for name in _PREWARM:
        importlib.import_module(name)
    has_cwd, base_path = _base_path()
    in_handoff = False

    def reap(*_: object) -> None:
        if not in_handoff:
            with suppress(ChildProcessError):
                while os.waitpid(-1, os.WNOHANG)[0] > 0:
                    pass

    def worker(
        req: _Request, fds: list[int], ready_fd: int, drop: tuple[int, ...]
    ) -> NoReturn:
        code = 1
        try:
            try:
                _close_fds(drop)
                os.setsid()
                os.write(ready_fd, b"\x01")
                os.close(ready_fd)
                for sig in (*_STOP_SIGNALS, signal.SIGCHLD):
                    signal.signal(sig, signal.SIG_DFL)
                signal.pthread_sigmask(signal.SIG_UNBLOCK, _STOP_SIGNALS)
                if fds[1:2] == [1]:
                    fds[1] = fcntl.fcntl(1, fcntl.F_DUPFD_CLOEXEC, 3)
                for target, (name, fd) in enumerate(zip(("stdout", "stderr"), fds), 1):
                    os.dup2(fd, target)
                    os.set_inheritable(target, True)
                    if getattr(sys, name) is None:
                        setattr(sys, name, os.fdopen(target, "w", closefd=False))
                _close_fds(set(fds) - {1, 2})
                for key, value in (req.env or {}).items():
                    if value is None:
                        os.environ.pop(key, None)
                    else:
                        os.environ[key] = value
                if req.cwd is not None:
                    os.chdir(req.cwd)
                cwd = _cwd()
                sys.path[:] = ([cwd] if has_cwd else []) + _pythonpath(cwd) + base_path
                importlib.invalidate_caches()
                serve(req.entry)
                code = 0
            except SystemExit as exc:
                code = exc.code if isinstance(exc.code, int) else 1
            except BaseException:
                traceback.print_exc()
                raise
            finally:
                _flush_std()
        finally:
            os._exit(code)

    path = Path(socket_path)
    for sig in _STOP_SIGNALS:
        signal.signal(sig, lambda *_: sys.exit(0))
    signal.signal(signal.SIGCHLD, reap)
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as server:
        old_umask = os.umask(0o177)
        try:
            server.bind(socket_path)
        finally:
            os.umask(old_umask)
        inode = path.lstat().st_ino
        server.listen(16)
        try:
            while True:
                conn, _ = server.accept()
                with conn, suppress(OSError, ValueError):
                    req, fds = _read_request(conn)
                    signal.pthread_sigmask(signal.SIG_BLOCK, _STOP_SIGNALS)
                    close_after: list[int] = []
                    try:
                        try:
                            r_fd, w_fd = os.pipe()
                            close_after.append(r_fd)
                            fds.append(w_fd)
                            in_handoff = True
                            _flush_std()
                            pid = os.fork()
                            if pid == 0:
                                drop = (server.fileno(), conn.fileno(), r_fd)
                                worker(req, fds[:-1], w_fd, drop)
                        finally:
                            _close_fds(fds)
                        acked = False
                        try:
                            poller = select.poll()
                            poller.register(r_fd, select.POLLIN)
                            if poller.poll(5000) and os.read(r_fd, 1) == b"\x01":
                                conn.settimeout(5.0)
                                conn.sendall(f"{pid}\n".encode())
                                acked = conn.recv(1) == b"\x01"
                        finally:
                            if not acked:
                                with suppress(OSError):
                                    os.killpg(pid, signal.SIGKILL)
                                with suppress(OSError):
                                    os.kill(pid, signal.SIGKILL)
                    finally:
                        _close_fds(close_after)
                        in_handoff = False
                        reap()
                        signal.pthread_sigmask(signal.SIG_UNBLOCK, _STOP_SIGNALS)
        finally:
            with suppress(OSError):
                if path.lstat().st_ino == inode:
                    path.unlink()
