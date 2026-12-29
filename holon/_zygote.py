"""Pre-warmed fork server for fast ``holon.serve`` reloads."""

from __future__ import annotations

import asyncio
import fcntl
import importlib
import os
import signal
import site
import socket
import sys
import sysconfig
import time
import traceback
from collections.abc import Callable, Coroutine, Iterable
from contextlib import suppress
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, NoReturn

from pydantic import BaseModel, Field
from pydantic_core import from_json

if TYPE_CHECKING:
    from holon.serve import App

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


def _pythonpath(cwd: str) -> list[str]:
    if sys.flags.ignore_environment or not (raw := os.environ.get("PYTHONPATH")):
        return []
    return [os.path.abspath(p) if p else cwd for p in raw.split(os.pathsep)]


def _read_request(conn: socket.socket) -> tuple[_Request, list[int]]:
    deadline = time.monotonic() + 5.0
    conn.settimeout(5.0)
    raw, fds, flags, _ = socket.recv_fds(conn, _MAX_BODY, 2)
    try:
        if not raw or (flags & socket.MSG_CTRUNC):
            raise ValueError("empty or truncated control message")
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


def _worker(
    load: Callable[[str], App],
    serve: Callable[[App], Coroutine[Any, Any, None]],
    req: _Request,
    fds: list[int],
    parent_fds: tuple[int, ...],
    has_cwd: bool,
    base_path: tuple[str, ...],
) -> NoReturn:
    assert sys.platform != "win32"
    code = 1
    try:
        try:
            _close_fds(parent_fds)
            os.setpgrp()
            for sig in (*_STOP_SIGNALS, signal.SIGCHLD):
                signal.signal(sig, signal.SIG_DFL)
            signal.pthread_sigmask(signal.SIG_UNBLOCK, _STOP_SIGNALS)
            if len(fds) >= 2 and fds[1] == 1:
                fds[1] = fcntl.fcntl(1, fcntl.F_DUPFD_CLOEXEC, 3)
            for target, fd in enumerate(fds[:2], 1):
                os.dup2(fd, target)
                os.set_inheritable(target, True)
            _close_fds(set(fds) - {1, 2})
            for name, target in zip(("stdout", "stderr"), range(1, len(fds) + 1)):
                if getattr(sys, name) is None:
                    setattr(sys, name, os.fdopen(target, "w", closefd=False))
            for key, value in (req.env or {}).items():
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = value
            if req.cwd is not None:
                os.chdir(req.cwd)
            cwd = ""
            with suppress(OSError):
                cwd = os.getcwd()
            sys.path[:] = (
                ([cwd] if has_cwd else []) + _pythonpath(cwd) + list(base_path)
            )
            importlib.invalidate_caches()
            asyncio.run(serve(load(req.entry)))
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


def run(
    socket_path: str,
    *,
    load: Callable[[str], App],
    serve: Callable[[App], Coroutine[Any, Any, None]],
) -> None:
    """Pre-import the SDK and fork workers from requests on ``socket_path``."""
    if sys.platform == "win32":
        raise RuntimeError("holon.serve --zygote requires a POSIX platform.")
    for name in _PREWARM:
        importlib.import_module(name)
    launch_cwd = ""
    with suppress(OSError):
        launch_cwd = os.getcwd()
    has_cwd = bool(sys.path) and sys.path[0] in ("", launch_cwd)
    inherited = _pythonpath(launch_cwd)
    offset = int(has_cwd)
    if inherited and sys.path[offset : offset + len(inherited)] == inherited:
        runtime_dirs = {
            os.path.realpath(p)
            for p in (
                *site.getsitepackages(),
                site.USER_SITE if site.ENABLE_USER_SITE else None,
                *sysconfig.get_paths().values(),
            )
            if p
        }
        kept = [p for p in inherited if os.path.realpath(p) in runtime_dirs]
        base_path: tuple[str, ...] = (*sys.path[offset + len(inherited) :], *kept)
    else:
        base_path = tuple(sys.path[offset:])
    in_handoff = False

    def reap(*_: object) -> None:
        if not in_handoff:
            with suppress(ChildProcessError):
                while os.waitpid(-1, os.WNOHANG)[0] > 0:
                    pass

    path = Path(socket_path)
    for sig in _STOP_SIGNALS:
        signal.signal(sig, lambda *_: sys.exit(0))
    signal.signal(signal.SIGCHLD, reap)
    inode: int | None = None
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as server:
            old_umask = os.umask(0o177)
            try:
                server.bind(socket_path)
            finally:
                os.umask(old_umask)
            inode = path.lstat().st_ino
            server.listen(16)
            while True:
                conn, _ = server.accept()
                with conn:
                    signal.pthread_sigmask(signal.SIG_BLOCK, _STOP_SIGNALS)
                    try:
                        with suppress(OSError, ValueError):
                            req, fds = _read_request(conn)
                            try:
                                in_handoff = True
                                _flush_std()
                                pid = os.fork()
                                if pid == 0:
                                    _worker(
                                        load,
                                        serve,
                                        req,
                                        fds,
                                        (server.fileno(), conn.fileno()),
                                        has_cwd,
                                        base_path,
                                    )
                            finally:
                                _close_fds(fds)
                            acked = False
                            try:
                                with suppress(OSError):
                                    os.setpgid(pid, pid)
                                conn.settimeout(5.0)
                                conn.sendall(f"{pid}\n".encode())
                                acked = conn.recv(1) == b"\x01"
                            finally:
                                if not acked:
                                    with suppress(OSError):
                                        os.killpg(pid, signal.SIGKILL)
                    finally:
                        in_handoff = False
                        reap()
                        signal.pthread_sigmask(signal.SIG_UNBLOCK, _STOP_SIGNALS)
    finally:
        with suppress(OSError):
            if inode is not None and path.lstat().st_ino == inode:
                path.unlink()
