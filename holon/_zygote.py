"""Pre-warmed fork server for fast ``holon.serve`` reloads."""

from __future__ import annotations

import gc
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
from importlib.machinery import PathFinder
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
_SITE_HOOKS = ("sitecustomize", "usercustomize")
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


def _launch_path() -> list[str]:
    cwd = ""
    with suppress(OSError):
        cwd = os.getcwd()
    paths = [] if sys.flags.safe_path else [cwd]
    if not sys.flags.ignore_environment and (raw := os.environ.get("PYTHONPATH")):
        paths += [os.path.normpath(os.path.join(cwd, p)) for p in raw.split(os.pathsep)]
    return paths


def _base_path() -> list[str]:
    start = 0 if sys.flags.safe_path else 1
    paths, inherited = sys.path[start:], _launch_path()[start:]
    dirs = [*site.getsitepackages(), *sysconfig.get_paths().values()]
    if site.ENABLE_USER_SITE:
        dirs.append(site.getusersitepackages())
    runtime_dirs = {os.path.realpath(p) for p in dirs}
    kept = [p for p in paths if p in inherited and os.path.realpath(p) in runtime_dirs]
    return [p for p in paths if p not in inherited] + kept


def _needs_cold_start(launch_path: list[str]) -> bool:
    """Whether the app has a file that a cold start would import instead of a module that is already loaded."""
    names = {name.partition(".")[0] for name in sys.modules} - {"__main__"}
    specs = (PathFinder.find_spec(n, launch_path) for n in names.union(_SITE_HOOKS))
    return any(spec and spec.origin for spec in specs)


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
    """Fork for each request on ``server``, and return only in the children.

    A worker's connection stays open to send its wait status when it ends, because only its parent can read that.
    """
    handled = (*_STOP_SIGNALS, signal.SIGCHLD)
    workers: dict[int, socket.socket] = {}

    def reap(*_: object) -> None:
        with suppress(ChildProcessError):
            while (ended := os.waitpid(-1, os.WNOHANG))[0]:
                if conn := workers.pop(ended[0], None):
                    with conn, suppress(OSError):
                        conn.sendall(f"exit {ended[1]}\n".encode())

    signal.signal(signal.SIGCHLD, reap)
    while True:
        conn, _ = server.accept()
        fds: list[int] = []
        try:
            req = _receive(conn, fds)
            signal.pthread_sigmask(signal.SIG_BLOCK, handled)
            pid = os.fork()
        except (OSError, ValueError):
            conn.close()
        else:
            if pid == 0:
                for other in workers.values():
                    other.close()
                return req, fds, conn
            workers[pid] = conn
        _close_fds(fds)
        signal.pthread_sigmask(signal.SIG_UNBLOCK, handled)


def fork_workers(socket_path: str) -> str:
    """Pre-import the SDK, fork a worker for each request on ``socket_path``, and return its entry in the worker."""
    if sys.platform == "win32":
        raise RuntimeError("holon.serve --zygote requires a POSIX platform.")
    for name in _PREWARM:
        importlib.import_module(name)
    gc.freeze()
    for stream in (sys.stdout, sys.stderr):
        with suppress(AttributeError, OSError, ValueError):
            stream.flush()
    base_path = _base_path()
    path = Path(socket_path)
    for sig in _STOP_SIGNALS:
        signal.signal(sig, lambda *_: sys.exit(0))
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as server:
        old_umask = os.umask(0o177)
        server.bind(socket_path)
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

    os.setpgid(0, 0)
    signal.signal(signal.SIGTERM, signal.SIG_DFL)
    signal.signal(signal.SIGCHLD, signal.SIG_DFL)
    signal.signal(signal.SIGINT, signal.default_int_handler)
    signal.pthread_sigmask(signal.SIG_UNBLOCK, (*_STOP_SIGNALS, signal.SIGCHLD))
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
    importlib.invalidate_caches()
    launch_path = _launch_path()
    if _needs_cold_start(launch_path):
        # The same command, with the entry in place of `--zygote <socket>`.
        os.execv(sys.executable, [sys.executable, *sys.orig_argv[1:-2], req.entry])
    sys.path[:] = launch_path + base_path
    return req.entry
