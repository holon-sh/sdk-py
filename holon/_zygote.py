"""Pre-warmed fork server for fast ``holon.serve`` reloads."""

from __future__ import annotations

import asyncio
import fcntl
import importlib
import os
import signal
import socket
import sys
import traceback
from collections.abc import Callable, Coroutine
from contextlib import suppress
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
_EnvKey = Annotated[str, Field(min_length=1, pattern=r"\A[^\x00=]+\z")]
_EnvValue = Annotated[str, Field(pattern=r"\A[^\x00]*\z")]


class _Request(BaseModel, strict=True, extra="forbid"):
    entry: Annotated[str, Field(min_length=1, pattern=r"\A[^\x00]+\z")]
    env: dict[_EnvKey, _EnvValue | None] | None = None


def _flush_std() -> None:
    for stream in (sys.stdout, sys.stderr):
        with suppress(OSError, ValueError):
            stream.flush()


def _worker(
    load: Callable[[str], App],
    serve: Callable[[App], Coroutine[Any, Any, None]],
    entry: str,
    env: dict[str, str | None],
    fds: list[int],
    parent_fds: tuple[int, ...],
    stop_signals: tuple[signal.Signals, ...],
) -> NoReturn:
    assert sys.platform != "win32"
    code = 1
    try:
        try:
            for fd in parent_fds:
                with suppress(OSError):
                    os.close(fd)
            os.setpgrp()
            for sig in (*stop_signals, signal.SIGCHLD):
                signal.signal(sig, signal.SIG_DFL)
            signal.pthread_sigmask(signal.SIG_UNBLOCK, stop_signals)
            if len(fds) >= 2 and fds[1] == 1:
                fds[1] = fcntl.fcntl(1, fcntl.F_DUPFD_CLOEXEC, 3)
                os.close(1)
            for target, fd in enumerate(fds[:2], 1):
                os.dup2(fd, target)
                os.set_inheritable(target, True)
            for fd in fds:
                if fd > 2:
                    with suppress(OSError):
                        os.close(fd)
            for key, value in env.items():
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = value
            importlib.invalidate_caches()
            asyncio.run(serve(load(entry)))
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
    stop_signals = (signal.SIGTERM, signal.SIGINT)
    in_handoff = False

    def reap(*_: object) -> None:
        if not in_handoff:
            with suppress(ChildProcessError):
                while os.waitpid(-1, os.WNOHANG)[0] > 0:
                    pass

    path = Path(socket_path)
    for sig in stop_signals:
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
                    signal.pthread_sigmask(signal.SIG_BLOCK, stop_signals)
                    try:
                        with suppress(OSError, ValueError):
                            conn.settimeout(5.0)
                            raw, fds, flags, _ = socket.recv_fds(conn, 65536, 2)
                            try:
                                if not raw or (flags & socket.MSG_CTRUNC):
                                    continue
                                req = _Request.model_validate_json(raw)
                                in_handoff = True
                                _flush_std()
                                pid = os.fork()
                                if pid == 0:
                                    _worker(
                                        load,
                                        serve,
                                        req.entry,
                                        req.env or {},
                                        fds,
                                        (server.fileno(), conn.fileno()),
                                        stop_signals,
                                    )
                            finally:
                                for fd in fds:
                                    with suppress(OSError):
                                        os.close(fd)
                            acked = False
                            try:
                                with suppress(OSError):
                                    os.setpgid(pid, pid)
                                conn.sendall(f"{pid}\n".encode())
                                acked = conn.recv(1) == b"\x01"
                            finally:
                                if not acked:
                                    with suppress(OSError):
                                        os.killpg(pid, signal.SIGKILL)
                    finally:
                        in_handoff = False
                        reap()
                        signal.pthread_sigmask(signal.SIG_UNBLOCK, stop_signals)
    finally:
        with suppress(OSError):
            if inode is not None and path.lstat().st_ino == inode:
                path.unlink()
