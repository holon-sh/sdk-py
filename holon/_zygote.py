"""Pre-warmed fork server for fast ``holon.serve`` reloads."""

from __future__ import annotations

import importlib
import os
import signal
import site
import socket
import sys
import sysconfig
import time
from collections.abc import Iterable
from contextlib import suppress
from pathlib import Path
from typing import Annotated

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
_PathStr = Annotated[str, Field(pattern=r"\A[^\x00]+\z")]
_EnvKey = Annotated[str, Field(pattern=r"\A[^\x00=]+\z")]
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
    paths = sys.path[1:] if has_cwd else sys.path
    inherited = _pythonpath(cwd)
    dirs = [*site.getsitepackages(), *sysconfig.get_paths().values()]
    if site.ENABLE_USER_SITE and site.USER_SITE:
        dirs.append(site.USER_SITE)
    runtime_dirs = {os.path.realpath(p) for p in dirs}
    kept = [p for p in paths if p in inherited and os.path.realpath(p) in runtime_dirs]
    return has_cwd, [p for p in paths if p not in inherited] + kept


def _receive(conn: socket.socket, fds: list[int]) -> _Request:
    deadline = time.monotonic() + 5.0
    conn.settimeout(5.0)
    raw, received, flags, _ = socket.recv_fds(conn, _MAX_BODY, 2)
    fds += received
    if flags & socket.MSG_CTRUNC:
        raise ValueError("truncated control message")
    buf = bytearray(raw)
    while True:
        try:
            parsed = from_json(buf)
            break
        except ValueError:
            from_json(buf, allow_partial="trailing-strings")
            conn.settimeout(deadline - time.monotonic())
            if not (chunk := conn.recv(_MAX_BODY - len(buf))):
                raise
            buf.extend(chunk)
    return _Request.model_validate(parsed)


def _fork(server: socket.socket) -> tuple[_Request, list[int], socket.socket]:
    """Fork for each request on ``server``, and return only in the children."""
    while True:
        conn, _ = server.accept()
        fds: list[int] = []
        with suppress(OSError, ValueError):
            req = _receive(conn, fds)
            _flush_std()
            signal.pthread_sigmask(signal.SIG_BLOCK, _STOP_SIGNALS)
            if os.fork() == 0:
                return req, fds, conn
        conn.close()
        _close_fds(fds)
        signal.pthread_sigmask(signal.SIG_UNBLOCK, _STOP_SIGNALS)


def fork_workers(socket_path: str) -> str:
    """Pre-import the SDK, fork a worker for each request on ``socket_path``, and return its entry in the worker."""
    if sys.platform == "win32":
        raise RuntimeError("holon.serve --zygote requires a POSIX platform.")
    for name in _PREWARM:
        importlib.import_module(name)
    has_cwd, base_path = _base_path()
    path = Path(socket_path)
    for sig in _STOP_SIGNALS:
        signal.signal(sig, lambda *_: sys.exit(0))
    signal.signal(signal.SIGCHLD, signal.SIG_IGN)
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as server:
        old_umask = os.umask(0o177)
        try:
            server.bind(socket_path)
        finally:
            os.umask(old_umask)
        inode = path.lstat().st_ino
        server.listen(16)
        try:
            req, fds, conn = _fork(server)
        except BaseException:
            with suppress(OSError):
                if path.lstat().st_ino == inode:
                    path.unlink()
            raise

    os.setsid()
    for sig in (*_STOP_SIGNALS, signal.SIGCHLD):
        signal.signal(sig, signal.SIG_DFL)
    signal.pthread_sigmask(signal.SIG_UNBLOCK, _STOP_SIGNALS)
    acked = False
    with conn, suppress(OSError):
        conn.settimeout(5.0)
        conn.sendall(f"{os.getpid()}\n".encode())
        acked = conn.recv(1) == b"\x01"
    if not acked:
        sys.exit(1)
    for target, (name, fd) in enumerate(zip(("stdout", "stderr"), fds), 1):
        os.dup2(fd, target)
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
    return req.entry
