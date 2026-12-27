"""Sends files to the targets that a server names for them.

https://github.com/modelcontextprotocol/experimental-ext-file-uploads/blob/main/specification/draft/file-uploads.md#uploads
"""

from __future__ import annotations

import contextvars
import hashlib
import ipaddress
import logging
import re
import secrets
import socket
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Annotated, Any, Literal

import anyio
import httpx2
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import InputRequiredResult, Result
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from holon._files import EXTENSION, File, b64url

_ATTEMPTS = 3
_TIMEOUT = httpx2.Timeout(60.0, connect=10.0)
_NAT64 = ipaddress.IPv6Network("64:ff9b::/96")
_TOKEN = r"[!#$%&'*+\-.^_`|~0-9A-Za-z]+"
_MEDIA_TYPE = re.compile(
    rf"{_TOKEN}/{_TOKEN}(?:[ \t]*;[ \t]*{_TOKEN}="
    rf'(?:{_TOKEN}|"(?:[\t \x21\x23-\x5b\x5d-\x7e]|\\[\t \x21-\x7e])*"))*'
)
_TIME = r"\A\d{4}-\d\d-\d\d[Tt]\d\d:\d\d:\d\d(\.\d+)?([Zz]|[+-]\d\d:\d\d)\Z"
_QUOTED = {ord('"'): "%22", ord("\r"): "%0D", ord("\n"): "%0A"}
_FORBIDDEN = frozenset(
    {"accept-charset", "accept-encoding", "authorization", "connection", "cookie"}
    | {"access-control-request-headers", "access-control-request-method"}
    | {"content-length", "cookie2", "date", "dnt", "expect", "host", "keep-alive"}
    | {"origin", "referer", "set-cookie", "te", "trailer", "transfer-encoding"}
    | {"upgrade", "via"}
)
_OVERRIDES = frozenset({"x-http-method", "x-http-method-override", "x-method-override"})
_ROUTING = _OVERRIDES | {"forwarded", "x-original-url", "x-rewrite-url"}
_FORM_SETS = frozenset(
    {"content-type", "content-encoding", "content-range", "content-digest"}
    | {"repr-digest"}
)
_INHERITED = {"accept", "accept-encoding", "connection", "host", "user-agent"}

_FormName = Annotated[str, Field(pattern=r'\A[^\x00-\x1f\x7f-\x9f"\\]+\Z')]


class _Shape(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, regex_engine="python-re")


class _FormField(_Shape):
    name: _FormName
    value: Annotated[str, Field(pattern=r"\A[^\r\n\0]*\Z")]


class _Form(_Shape):
    fields: list[_FormField]
    fileField: _FormName


class Target(_Shape):
    """https://github.com/modelcontextprotocol/experimental-ext-file-uploads/blob/main/specification/draft/file-uploads.md#upload-request"""

    fileId: str
    url: str | None = None
    path: Annotated[
        str | None, Field(pattern=r"\A(?:/(?!\.\.?(?:/|\Z))[A-Za-z0-9\-_~.]+)+\Z")
    ] = None
    method: Literal["PUT", "POST"] = "PUT"
    form: _Form | None = None
    headers: dict[
        Annotated[str, Field(pattern=rf"\A{_TOKEN}\Z")],
        Annotated[
            str,
            Field(
                pattern=r"\A(?:[\x21-\x7e\x80-\xff](?:[ \t\x21-\x7e\x80-\xff]*[\x21-\x7e\x80-\xff])?)?\Z"
            ),
        ],
    ] = {}
    credentials: Literal["omit", "include"]
    expiresAt: Annotated[str | None, Field(pattern=_TIME)] = None


class Rejected(Exception):
    pass


def _present(value: Any, key: str = "") -> Any:
    if isinstance(value, dict) and key != "headers":
        return {k: _present(v, k) for k, v in value.items() if v is not None}
    return [*map(_present, value)] if isinstance(value, list) else value


def parse_target(raw: Any) -> Target:
    """Apply the rules for targets that hold whoever sends the file.

    https://github.com/modelcontextprotocol/experimental-ext-file-uploads/blob/main/specification/draft/file-uploads.md#targets
    """
    if isinstance(raw, dict):
        raw = _present({key: value for key, value in raw.items() if key != "_meta"})
    try:
        target = Target.model_validate(raw)
    except ValidationError as error:
        first = error.errors(include_input=False)[0]
        where = ".".join(map(str, first["loc"][:1])) or "it"
        raise Rejected(f"{where}: {first['msg']}") from None
    if (target.url is None) == (target.path is None):
        raise Rejected("it needs exactly one of url and path")
    if target.url is not None:
        try:
            url = httpx2.URL(target.url)
        except httpx2.InvalidURL:
            raise Rejected("its url is not a URL") from None
        if url.scheme not in ("https", "http") or not url.host or url.userinfo:
            raise Rejected("its url is not an absolute https URL without userinfo")
    if target.expiresAt is not None:
        try:
            datetime.fromisoformat(target.expiresAt.upper())
        except ValueError:
            raise Rejected("its expiresAt is not a time") from None
    names = [name.lower() for name in target.headers]
    if len({*names}) != len(names):
        raise Rejected("it repeats a header")
    for name, value in zip(names, target.headers.values(), strict=True):
        methods = {method.strip().upper() for method in value.split(",")}
        if (
            name in _FORBIDDEN
            or name.startswith(("proxy-", "sec-"))
            or (name in _OVERRIDES and methods & {"CONNECT", "TRACE", "TRACK"})
        ):
            raise Rejected(f"it sets the forbidden header {name}")
        routes = name in _ROUTING or name.startswith("x-forwarded-")
        if routes and (target.path is not None or target.credentials == "include"):
            raise Rejected(f"it sets the routing header {name}")
    if (form := target.form) is not None:
        if target.method != "POST":
            raise Rejected("its form needs the method POST")
        if _FORM_SETS & {*names}:
            raise Rejected("its form sets a content header")
        if form.fileField in {field.name for field in form.fields}:
            raise Rejected("a field of its form has the name of the file's")
    return target


def upload_request(result: Result) -> Any | None:
    """Return the targets of an upload request, or None if ``result`` is not one.

    https://github.com/modelcontextprotocol/experimental-ext-file-uploads/blob/main/specification/draft/file-uploads.md#upload-request
    """
    if not isinstance(result, InputRequiredResult):
        return None
    ours = (result.meta or {}).get(EXTENSION)
    return ours.get("uploads") if isinstance(ours, dict) else None


_transferring = contextvars.ContextVar("holon_transferring", default=False)


class _WithoutTargets(logging.Filter):
    """https://github.com/modelcontextprotocol/experimental-ext-file-uploads/blob/main/specification/draft/file-uploads.md#security-implications"""

    def filter(self, record: logging.LogRecord) -> bool:
        if _transferring.get() and isinstance(record.args, tuple):
            record.args = tuple(
                "[target]" if isinstance(arg, httpx2.URL) else arg
                for arg in record.args
            )
        return True


logging.getLogger("httpx2").addFilter(_WithoutTargets())


def _origin(url: httpx2.URL) -> tuple[str, str, int]:
    return url.scheme, url.host, url.port or (443 if url.scheme == "https" else 80)


def _loopback(host: str) -> bool:
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return host == "localhost" or host.endswith(".localhost")


@dataclass(frozen=True)
class Transfers:
    """https://github.com/modelcontextprotocol/experimental-ext-file-uploads/blob/main/specification/draft/file-uploads.md#transfer"""

    label: str
    endpoint: httpx2.URL
    authorization: str | None
    http_client: Callable[[], httpx2.AsyncClient]
    file_origins: Sequence[str] | None

    def _refused(self, reason: str) -> ToolError:
        return ToolError(f"{self.label} did not run: {reason}")

    def _listed(self, url: httpx2.URL) -> bool:
        return _origin(url) in {
            _origin(httpx2.URL(each)) for each in self.file_origins or ()
        }

    def _allow(self, target: Target) -> None:
        """https://github.com/modelcontextprotocol/experimental-ext-file-uploads/blob/main/specification/draft/file-uploads.md#credentials"""
        if target.url is None:
            if not (
                self.endpoint.scheme == "https"
                or _loopback(self.endpoint.host)
                or self._listed(self.endpoint)
            ):
                raise Rejected("its path is under an http address")
            return
        url = httpx2.URL(target.url)
        if target.credentials == "include" and _origin(url) != _origin(self.endpoint):
            raise Rejected("it asks for credentials on another origin")
        if not self._listed(url):
            if self.file_origins is not None:
                raise Rejected("its origin is not one of file_origins")
            if url.scheme != "https":
                raise Rejected("its url is not https")

    async def _address(self, url: httpx2.URL) -> str:
        """https://github.com/modelcontextprotocol/experimental-ext-file-uploads/blob/main/specification/draft/file-uploads.md#addresses"""
        try:
            found = await anyio.getaddrinfo(
                url.raw_host.decode(), None, type=socket.SOCK_STREAM
            )
        except OSError:
            raise Rejected("its host does not resolve") from None
        for *_, address in found:
            dialed = ipaddress.ip_address(str(address[0]).split("%")[0])
            reached: ipaddress.IPv4Address | ipaddress.IPv6Address = dialed
            if isinstance(dialed, ipaddress.IPv6Address):
                if dialed.ipv4_mapped:
                    dialed = reached = dialed.ipv4_mapped
                elif dialed in _NAT64:
                    reached = ipaddress.IPv4Address(dialed.packed[12:])
            if (
                reached.is_loopback
                if url.scheme == "http"
                else self._listed(url)
                or (reached.is_global and not reached.is_multicast)
            ):
                return str(dialed)
        raise Rejected("its address is not one that is reachable by everyone")

    async def send(self, raw: Any, owed: Mapping[str, tuple[File, str | None]]) -> None:
        """Send each file to its target, and return once every one of them has arrived.

        https://github.com/modelcontextprotocol/experimental-ext-file-uploads/blob/main/specification/draft/file-uploads.md#transfer
        """
        targets: dict[str, Target] = {}
        listed = raw if isinstance(raw, list) else []
        for number, each in enumerate(listed, 1):
            try:
                target = parse_target(each)
                self._allow(target)
            except Rejected as error:
                raise self._refused(
                    f"upload target {number} was rejected: {error}"
                ) from None
            targets[target.fileId] = target
        if not owed or len(listed) != len(targets) or targets.keys() != owed.keys():
            raise self._refused(
                "the app did not ask for each file sent without its bytes exactly once"
            )
        for key, (file, digest) in owed.items():
            await self._transfer(targets[key], file, digest)

    async def _transfer(self, target: Target, file: File, digest: str | None) -> None:
        reason = ""
        for _ in range(_ATTEMPTS if target.method == "PUT" and file.rereadable else 1):
            if target.expiresAt is not None and datetime.now(
                UTC
            ) >= datetime.fromisoformat(target.expiresAt.upper()):
                reason = "its target has expired"
                break
            try:
                status, whole = await self._attempt(target, file, digest)
            except (httpx2.HTTPError, OSError) as error:
                reason = f"the transfer failed ({type(error).__name__})"
                continue
            except (ToolError, Rejected) as error:
                reason = str(error)
                break
            if httpx2.codes.is_success(status):
                if whole:
                    return
                reason = "the target answered before it had the whole file"
                continue
            reason = f"the target answered HTTP {status}"
            if status < 500 and status not in (408, 429):
                break
        raise self._refused(f"{file.name or 'a file'} was not uploaded: {reason}")

    async def _attempt(
        self, target: Target, file: File, digest: str | None
    ) -> tuple[int, bool]:
        include = target.credentials == "include"
        head, tail, content_type = b"", b"", None
        if target.form is not None:
            head, tail, content_type = _multipart(target.form, file)
        headers = [
            (name.encode(), value.encode("latin-1"))
            for name, value in target.headers.items()
        ]
        if content_type is not None:
            headers.append((b"Content-Type", content_type))
        length = len(head) + file.size + len(tail)
        headers.append((b"Content-Length", str(length).encode()))
        if include and self.authorization is not None:
            headers.append((b"Authorization", self.authorization.encode("latin-1")))
        own = {name.lower().decode() for name, _ in headers}
        extensions: dict[str, Any] = {}
        if target.url is None:
            path, query, rest = self.endpoint.raw_path.partition(b"?")
            under = path.rstrip(b"/") + (target.path or "").encode()
            url = self.endpoint.copy_with(raw_path=under + query + rest)
        else:
            named = httpx2.URL(target.url)
            url = named.copy_with(host=await self._address(named))
            headers.append((b"Host", named.netloc))
            extensions["sni_hostname"] = named.raw_host.decode()

        whole = False

        async def content() -> AsyncIterator[bytes]:
            nonlocal whole
            yield head
            sent = hashlib.sha256()
            async for chunk in file.stream():
                sent.update(chunk)
                yield chunk
            if digest is not None and b64url(sent.digest()) != digest:
                raise ToolError("it changed while it was being sent")
            yield tail
            whole = True

        ours = target.url is None or include
        quiet = _transferring.set(True)
        try:
            async with (
                self.http_client()
                if ours
                else httpx2.AsyncClient(trust_env=False, timeout=_TIMEOUT)
            ) as client:
                request = client.build_request(
                    target.method,
                    url,
                    headers=headers,
                    content=content(),
                    extensions=extensions,
                    timeout=_TIMEOUT,
                )
                for name in {*request.headers} - own - _INHERITED:
                    del request.headers[name]
                response = await client.send(
                    request, stream=True, auth=None, follow_redirects=False
                )
                await response.aclose()
                return response.status_code, whole
        finally:
            _transferring.reset(quiet)


def _multipart(form: _Form, file: File) -> tuple[bytes, bytes, bytes]:
    """https://html.spec.whatwg.org/multipage/form-control-infrastructure.html#multipart/form-data-encoding-algorithm"""
    boundary = secrets.token_hex(32)
    disposition = f"--{boundary}\r\nContent-Disposition: form-data; name="
    kind = (
        file.mime_type
        if _MEDIA_TYPE.fullmatch(file.mime_type)
        else "application/octet-stream"
    )
    parts = [
        f'{disposition}"{field.name}"\r\n\r\n{field.value}\r\n' for field in form.fields
    ]
    filename = (file.name or "file").translate(_QUOTED)
    parts.append(
        f'{disposition}"{form.fileField}"; filename="{filename}"\r\n'
        f"Content-Type: {kind}\r\n\r\n"
    )
    return (
        "".join(parts).encode(),
        f"\r\n--{boundary}--\r\n".encode(),
        f"multipart/form-data; boundary={boundary}".encode(),
    )
