"""Client side: send File arguments and fetch the files a tool returns."""

from __future__ import annotations

import base64
import contextvars
import hashlib
import io
import ipaddress
import logging
import os
import re
import secrets
import socket
import weakref
from collections.abc import AsyncGenerator, AsyncIterator, Callable, Mapping
from contextlib import AsyncExitStack, aclosing, asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, NotRequired, TypedDict
from uuid import uuid4

import anyio
import httpx2
from mcp import Client
from mcp.client.extension import advertise
from mcp.shared.exceptions import MCPError
from mcp.types import CallToolResult, DiscoverResult
from pydantic import TypeAdapter, ValidationError
from typing_extensions import TypeVar

from holon.ext.files._wire import (
    EXTENSION,
    TOKEN,
    Digest,
    DownloadTarget,
    UploadForm,
    UploadRequiredResult,
    UploadTarget,
    accept_lists,
    accepted_file,
    b64url,
    declared,
    digest_required,
    file_alternatives,
    media_type,
    walk_files,
    writing,
)

if TYPE_CHECKING:
    from holon.client import Binding

FILES = advertise(EXTENSION, {"upload": {}, "download": {}})
_CHUNK = 1 << 16
_TIMEOUT = httpx2.Timeout(60.0, connect=10.0)
_NAT64 = ipaddress.IPv6Network("64:ff9b::/96")
# Filename escapes: https://html.spec.whatwg.org/multipage/form-control-infrastructure.html#multipart-form-data
_QUOTE = {ord('"'): "%22"} | {c: f"%{c:02X}" for c in range(32)}
_MEDIA_TYPE = re.compile(
    rf"{TOKEN}/{TOKEN}(?:[ \t]*;[ \t]*{TOKEN}="
    rf'(?:{TOKEN}|"(?:[\t \x21\x23-\x5b\x5d-\x7e\x80-\xff]|\\[\t \x21-\x7e\x80-\xff])*"))*'
)
# https://fetch.spec.whatwg.org/#forbidden-request-header
_FORBIDDEN = frozenset(
    {"accept-charset", "accept-encoding", "authorization", "connection", "cookie"}
    | {"access-control-request-headers", "access-control-request-method"}
    | {"content-length", "cookie2", "date", "dnt", "expect", "host", "keep-alive"}
    | {"origin", "referer", "set-cookie", "te", "trailer", "transfer-encoding"}
    | {"upgrade", "via"}
)
_OVERRIDES = frozenset({"x-http-method", "x-http-method-override", "x-method-override"})
_ROUTING = _OVERRIDES | {"forwarded", "x-original-url", "x-rewrite-url"}
_CONTENT = ("type", "encoding", "range", "digest")
_FORM_HEADERS = {f"content-{name}" for name in _CONTENT} | {"repr-digest"}
_UPLOAD, _DOWNLOAD = TypeAdapter(UploadTarget), TypeAdapter(DownloadTarget)
_Kind = TypeVar("_Kind", UploadTarget, DownloadTarget)


class _Rejected(Exception): ...


def _absent(value: object, key: object = None) -> object:
    if isinstance(value, dict) and key != "headers":
        return {
            name: _absent(item, name)
            for name, item in value.items()
            if item is not None
        }
    return [_absent(item) for item in value] if isinstance(value, list) else value


@dataclass(frozen=True)
class _Target:
    location: httpx2.URL | str
    credentials: Literal["omit", "include"]
    headers: dict[str, str]
    expires_at: datetime | None
    method: Literal["PUT", "POST"] = "PUT"
    form: UploadForm | None = None


class FileTransferError(RuntimeError):
    """A file could not be sent or fetched. When a call raises it, the tool did not run."""


class OutcomeUnknownError(RuntimeError):
    """The call failed after its files were sent, so the tool may have run."""


class _Required(TypedDict):
    id: str
    mimeType: str
    size: int


class _FileInput(_Required):
    name: NotRequired[str]
    data: NotRequired[str]
    digest: NotRequired[Digest]


Input = TypeVar("Input", bound=_Required, default=_FileInput)


def File(
    source: str | os.PathLike[str] | bytes,
    *,
    name: str | None = None,
    mime_type: str | None = None,
) -> Input | Any:
    """A file argument, typed as the tool's input schema declares it.

    Args:
        source: A local path, or the file's bytes.
        name: Name sent to the server. Defaults to the path's base name.
        mime_type: Media type. Guessed from ``name`` by default.
    """
    if name is None and not isinstance(source, bytes):
        name = Path(source).name
    return _File(source, name, media_type(name, mime_type))


class _File:
    def __init__(
        self, source: str | os.PathLike[str] | bytes, name: str | None, mime_type: str
    ) -> None:
        self._source = source
        self.name = name
        self.mime_type = mime_type

    def __repr__(self) -> str:
        return f"File({self.name!r}, mime_type={self.mime_type!r})"

    async def _size(self) -> int:
        if isinstance(self._source, bytes):
            return len(self._source)
        return (await anyio.Path(self._source).stat()).st_size

    async def _chunks(self, size: int) -> AsyncIterator[bytes]:
        source = self._source
        async with (
            anyio.wrap_file(io.BytesIO(source))
            if isinstance(source, bytes)
            else await anyio.open_file(source, "rb")
        ) as reader:
            while size:
                chunk = await reader.read(min(_CHUNK, size))
                if not chunk:
                    raise FileTransferError("the file changed while it was sent")
                size -= len(chunk)
                yield chunk


def _file_name(name: str | None) -> str:
    base = (name or "").replace("\\", "/").rsplit("/", 1)[-1]
    return "file" if base in ("", ".", "..") else base


_quiet = contextvars.ContextVar("holon_files_quiet", default=False)


class _RedactTargets(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        if _quiet.get() and isinstance(record.args, tuple):
            record.args = tuple(
                "[target]" if isinstance(arg, httpx2.URL) else arg
                for arg in record.args
            )
        return True


logging.getLogger("httpx2").addFilter(_RedactTargets())


def _origin(url: httpx2.URL) -> tuple[str, str, int]:
    return url.scheme, url.host, url.port or (443 if url.scheme == "https" else 80)


def _loopback(host: str) -> bool:
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return host == "localhost" or host.endswith(".localhost")


class Transfers:
    endpoint: httpx2.URL
    http_client: Callable[[], httpx2.AsyncClient]
    origins: set[tuple[str, str, int]] | None

    def __init__(self, label: str) -> None:
        self.label = label
        self.authorization: str | None = None
        self.owed: dict[str, tuple[_File, dict[str, Any]]] = {}
        self.uploaded = False
        self._deferred: list[tuple[_File, dict[str, Any]]] | None = None

    def bind(
        self,
        binding: Binding,
        http: httpx2.AsyncClient,
    ) -> None:
        self.endpoint = httpx2.URL(binding["endpoint"])
        self.http_client = binding["http_client"]
        file_origins = binding.get("file_origins")
        self.origins = (
            None
            if file_origins is None
            else {_origin(httpx2.URL(origin)) for origin in file_origins}
        )

        async def capture(request: httpx2.Request) -> None:
            if request.url == self.endpoint:
                self.authorization = request.headers.get("authorization")

        hooks = http.event_hooks
        http.event_hooks = {**hooks, "request": [*hooks.get("request", []), capture]}

    def fail(self, reason: str) -> FileTransferError:
        return FileTransferError(f"{self.label} did not run: {reason}")

    def _listed(self, url: httpx2.URL) -> bool:
        return self.origins is not None and _origin(url) in self.origins

    def parse_target(
        self, raw: object, kind: TypeAdapter[_Kind]
    ) -> tuple[_Kind, _Target]:
        """Parse and validate a target against Targets rules 1-5, Credentials, and ``file_origins``."""
        try:
            checked = kind.validate_python(_absent(raw))
        except ValidationError as error:
            first = error.errors()[0]
            where = ".".join(str(part) for part in first["loc"][:1]) or "it"
            raise _Rejected(f"{where}: {first['msg']}") from None
        target: Mapping[str, Any] = checked
        if ("url" in target) == ("path" in target):
            raise _Rejected("it needs exactly one of url and path")
        deadline: datetime | None = None
        if "expiresAt" in target:
            try:
                deadline = datetime.fromisoformat(target["expiresAt"])
            except ValueError:
                raise _Rejected("its expiresAt is not an RFC 3339 time") from None
            if deadline.tzinfo is None:
                raise _Rejected("its expiresAt is not an RFC 3339 time")
        location: httpx2.URL | str
        if "url" in target:
            try:
                url = httpx2.URL(target["url"])
            except httpx2.InvalidURL:
                raise _Rejected("its url is not an absolute https URL") from None
            if url.scheme not in ("https", "http") or not url.host or url.userinfo:
                raise _Rejected("its url is not an absolute https URL without userinfo")
            if target["credentials"] == "include" and _origin(url) != _origin(
                self.endpoint
            ):
                raise _Rejected("it asks for credentials on another origin")
            if not self._listed(url) and (
                self.origins is not None or url.scheme != "https"
            ):
                raise _Rejected("its url is not an allowed https origin")
            location = url
        else:
            if not (
                self.endpoint.scheme == "https"
                or _loopback(self.endpoint.host)
                or self._listed(self.endpoint)
            ):
                raise _Rejected("its path is under a plain-http MCP address")
            location = target["path"]
        headers: dict[str, str] = target.get("headers", {})
        names: set[str] = set()
        check_routing = isinstance(location, str) or target["credentials"] == "include"
        for name, value in headers.items():
            lower = name.lower()
            if lower in names:
                raise _Rejected("it repeats a header")
            names.add(lower)
            if (
                lower in _FORBIDDEN
                or lower.startswith(("proxy-", "sec-"))
                or (
                    lower in _OVERRIDES
                    and {"CONNECT", "TRACE", "TRACK"}
                    & {method.strip().upper() for method in value.split(",")}
                )
            ):
                raise _Rejected(f"it sets the forbidden header {name}")
            if check_routing and (
                lower in _ROUTING or lower.startswith("x-forwarded-")
            ):
                raise _Rejected("it sets a routing header")
        if form := target.get("form"):
            if target.get("method") != "POST":
                raise _Rejected("its form needs method POST")
            if _FORM_HEADERS & names:
                raise _Rejected("its form sets a content header")
            if form["fileField"] in {field["name"] for field in form["fields"]}:
                raise _Rejected("a form field name is invalid")
        parsed = _Target(
            location,
            target["credentials"],
            headers,
            deadline,
            target.get("method", "PUT"),
            form,
        )
        return checked, parsed

    @asynccontextmanager
    async def exchange(
        self,
        target: _Target,
        method: str,
        headers: dict[str, str] | None = None,
        content: AsyncIterator[bytes] | None = None,
    ) -> AsyncIterator[httpx2.Response]:
        headers = target.headers if headers is None else headers
        if target.credentials == "include" and self.authorization:
            headers = {**headers, "Authorization": self.authorization}
        quiet = _quiet.set(True)
        try:
            async with AsyncExitStack() as stack:
                if isinstance(target.location, str):
                    client = await stack.enter_async_context(self.http_client())
                    path = self.endpoint.path.rstrip("/") + target.location
                    request = client.build_request(
                        method,
                        self.endpoint.copy_with(path=path),
                        headers=headers,
                        content=content,
                    )
                    listed = {name.lower() for name in headers}
                    drop: tuple[str, ...] = ("authorization", "cookie", "content-type")
                    if target.credentials == "omit":
                        drop = (
                            *drop,
                            "x-holon-context",
                            "x-holon-subject",
                            "x-holon-actor",
                        )
                    for name in drop:
                        if name not in listed:
                            request.headers.pop(name, None)
                    send_auth: httpx2.Auth | httpx2._client.UseClientDefault | None = (
                        httpx2.USE_CLIENT_DEFAULT
                        if target.credentials == "include"
                        else None
                    )
                else:
                    url = target.location
                    client = await stack.enter_async_context(
                        httpx2.AsyncClient(trust_env=False, timeout=_TIMEOUT)
                    )
                    request = client.build_request(
                        method,
                        url.copy_with(host=await self._address(url)),
                        headers={**headers, "Host": url.netloc.decode()},
                        content=content,
                        extensions={"sni_hostname": url.raw_host.decode()},
                    )
                    send_auth = None
                response = await client.send(
                    request, stream=True, auth=send_auth, follow_redirects=False
                )
                stack.push_async_callback(response.aclose)
                yield response
        finally:
            _quiet.reset(quiet)

    async def _address(self, url: httpx2.URL) -> str:
        """The Addresses rule: connect only to a globally reachable address."""
        try:
            found = await anyio.getaddrinfo(
                url.raw_host.decode(), None, type=socket.SOCK_STREAM
            )
        except OSError:
            raise _Rejected("its host does not resolve") from None
        for *_, sockaddr in found:
            raw = ipaddress.ip_address(str(sockaddr[0]).split("%")[0])
            checked: ipaddress.IPv4Address | ipaddress.IPv6Address = raw
            dial: ipaddress.IPv4Address | ipaddress.IPv6Address = raw
            if isinstance(raw, ipaddress.IPv6Address):
                if raw.ipv4_mapped:
                    checked = dial = raw.ipv4_mapped
                elif raw in _NAT64:
                    checked = ipaddress.IPv4Address(raw.packed[12:])
            if url.scheme == "http":
                usable = checked.is_loopback
            else:
                usable = self._listed(url) or (
                    checked.is_global and not checked.is_multicast
                )
            if usable:
                return str(dial)
        raise _Rejected("its address is not globally reachable")

    async def prepare(
        self,
        client: Client,
        schema: Mapping[str, Any],
        arguments: dict[str, Any],
        timeout: float | None = None,
    ) -> dict[str, Any]:
        sent: list[tuple[_File, dict[str, Any], Mapping[str, Any]]] = []

        def place(value: Any, marked: Mapping[str, Any]) -> Any:
            if not isinstance(value, _File):
                return None
            entry = {"id": uuid4().hex, "mimeType": value.mime_type}
            if value.name is not None:
                entry["name"] = value.name
            sent.append((value, entry, marked))
            return entry

        replaced: dict[str, Any] = walk_files(schema, arguments, place)
        if holds_file(replaced):
            raise ValueError(
                f"{self.label}: a File was passed where the tool takes no file"
            )
        settings: Mapping[str, Any] | None
        try:
            with anyio.fail_after(timeout):
                raw = await client.session.send_discover(client.protocol_version)
        except MCPError as error:
            if error.error.code not in (1001, 1002):
                raise
            settings = None
        else:
            advertised = declared(DiscoverResult.model_validate(raw).capabilities)
            if advertised is None:
                raise self.fail("the server does not accept file arguments")
            settings = advertised
        for file, entry, marked in sent:
            entry["size"] = size = await file._size()
            candidates = [
                candidate
                for candidate in file_alternatives(marked)
                if not (
                    isinstance(max_size := candidate["x-mcp-file"].get("maxSize"), int)
                    and size > max_size
                )
            ]
            if not candidates:
                raise self.fail(
                    f"{_file_name(file.name)!r} is larger than the tool accepts"
                )
            viable = [
                candidate
                for candidate in candidates
                if all(
                    accepted_file(accept, file.mime_type, file.name)
                    for accept in accept_lists(candidate)
                )
            ] or candidates
            if any(digest_required(candidate) for candidate in viable):
                hasher = hashlib.sha256()
                async for chunk in file._chunks(size):
                    hasher.update(chunk)
                entry["digest"] = {
                    "algorithm": "sha-256",
                    "value": b64url(hasher.digest()),
                }
        entries = [(file, entry) for file, entry, _ in sent]
        if settings is None:
            self._deferred = entries
            for file, entry in entries:
                if entry["size"]:
                    self.owed[entry["id"]] = (file, entry)
            return replaced
        await self._encode_inline(settings, entries)
        return replaced

    async def finish_deferred(
        self, client: Client, timeout: float | None = None
    ) -> None:
        if self.uploaded or self._deferred is None:
            return
        try:
            with anyio.fail_after(timeout):
                raw = await client.session.send_discover(client.protocol_version)
        except MCPError as error:
            if error.error.code in (1001, 1002):
                return
            raise
        advertised = declared(DiscoverResult.model_validate(raw).capabilities)
        if advertised is None:
            raise self.fail("the server does not accept file arguments")
        entries = self._deferred
        self._deferred = None
        self.owed.clear()
        await self._encode_inline(advertised, entries)

    async def _encode_inline(
        self,
        settings: Mapping[str, Any],
        entries: list[tuple[_File, dict[str, Any]]],
    ) -> None:
        budget = settings.get("maxInlineBytes")
        budget = budget if isinstance(budget, int) else 0
        for file, entry in sorted(entries, key=lambda item: item[1]["size"]):
            if 0 < entry["size"] <= budget:
                budget -= entry["size"]
                data = b"".join([chunk async for chunk in file._chunks(entry["size"])])
                entry["data"] = base64.b64encode(data).decode()
            elif entry["size"]:
                self.owed[entry["id"]] = (file, entry)
        if self.owed and not isinstance(settings.get("upload"), dict):
            raise self.fail("the server takes no file this large")

    async def send(self, result: UploadRequiredResult) -> str:
        if self.uploaded:
            raise OutcomeUnknownError(
                f"{self.label}: the server asked for a second upload after the call was retried"
            )
        state = result.request_state
        if not isinstance(state, str):
            raise self.fail("the upload request has no requestState")
        uploads = result.uploads if isinstance(result.uploads, list) else []
        targets: dict[str | None, _Target] = {}
        for number, raw in enumerate(uploads, 1):
            try:
                checked, parsed = self.parse_target(raw, _UPLOAD)
            except _Rejected as error:
                raise self.fail(
                    f"upload target {number} was rejected: {error}"
                ) from None
            targets[checked.get("fileId")] = parsed
        if (
            not self.owed
            or len(uploads) != len(targets)
            or targets.keys() != self.owed.keys()
        ):
            raise self.fail(
                "the upload request does not list each file sent without data exactly once"
            )
        try:
            async with anyio.create_task_group() as group:
                for file, entry in self.owed.values():
                    group.start_soon(self._transfer, targets[entry["id"]], file, entry)
        except* FileTransferError as failed:
            raise failed.exceptions[0] from None
        self.uploaded = True
        return state

    async def _transfer(
        self, target: _Target, file: _File, entry: dict[str, Any]
    ) -> None:
        reason = "it was not sent"
        for _ in range(3 if target.method == "PUT" else 1):
            if target.expires_at is not None and datetime.now(UTC) >= target.expires_at:
                reason = "its target expired before the transfer started"
                break
            try:
                async with self.exchange(
                    target, target.method, *_body(target, file, entry)
                ) as response:
                    status = response.status_code
            except (httpx2.HTTPError, OSError) as error:
                reason = f"the transfer failed ({type(error).__name__})"
                continue
            except (FileTransferError, _Rejected) as error:
                reason = str(error)
                break
            if httpx2.codes.is_success(status):
                return
            reason = f"the target answered HTTP {status}"
            if status < httpx2.codes.INTERNAL_SERVER_ERROR and status not in (
                httpx2.codes.REQUEST_TIMEOUT,
                httpx2.codes.TOO_MANY_REQUESTS,
            ):
                break
        raise self.fail(f"the upload of {_file_name(file.name)!r} failed: {reason}")


def _body(
    target: _Target, file: _File, entry: Mapping[str, Any]
) -> tuple[dict[str, str], AsyncIterator[bytes]]:
    size: int = entry["size"]
    headers = dict(target.headers)
    head = tail = b""
    if target.form is not None:
        form, boundary, mime = target.form, secrets.token_hex(16), entry["mimeType"]
        parts = [
            f'--{boundary}\r\nContent-Disposition: form-data; name="{field["name"]}"'
            f"\r\n\r\n{field['value']}\r\n"
            for field in form["fields"]
        ]
        parts.append(
            f'--{boundary}\r\nContent-Disposition: form-data; name="{form["fileField"]}";'
            f' filename="{_file_name(entry.get("name")).translate(_QUOTE)}"\r\n'
            f"Content-Type: {mime if _MEDIA_TYPE.fullmatch(mime) else 'application/octet-stream'}"
            "\r\n\r\n"
        )
        head, tail = "".join(parts).encode(), f"\r\n--{boundary}--\r\n".encode()
        headers["Content-Type"] = f"multipart/form-data; boundary={boundary}"
    headers["Content-Length"] = str(len(head) + size + len(tail))

    async def content() -> AsyncIterator[bytes]:
        yield head
        async for chunk in file._chunks(size):
            yield chunk
        yield tail

    return headers, content()


def holds_file(value: Any) -> bool:
    if isinstance(value, dict):
        value = list(value.values())
    return isinstance(value, _File) or (
        isinstance(value, list | tuple) and any(map(holds_file, value))
    )


_calls: dict[int, Transfers] = {}


def remember(result: CallToolResult, transfers: Transfers) -> None:
    if EXTENSION in (result.meta or {}):
        _calls[id(result)] = transfers
        weakref.finalize(result, _calls.pop, id(result), None)


@dataclass(frozen=True)
class Download:
    """A file a tool returned.

    Attributes:
        name: Suggested name. Untrusted.
        mime_type: Claimed media type. Untrusted.
        size: Size in bytes.
        digest: Base64url SHA-256, if given.
        expires_at: When the server may stop serving it.
    """

    name: str | None
    mime_type: str
    size: int
    digest: str | None
    expires_at: datetime | None
    _target: _Target = field(repr=False)
    _call: Transfers = field(repr=False)

    async def read(self) -> bytes:
        """Fetch the file into memory.

        Raises:
            FileTransferError: The fetch failed or the bytes failed a check.
        """
        return b"".join([chunk async for chunk in self._fetch()])

    async def save(
        self, directory: str | os.PathLike[str], *, overwrite: bool = False
    ) -> Path:
        """Fetch the file into ``directory`` under a sanitized name, and return its path.

        Raises:
            FileExistsError: The file exists and ``overwrite`` is False.
            FileTransferError: The fetch failed or the bytes failed a check.
        """
        destination = Path(directory) / _file_name(
            re.sub(r"[\x00-\x1f\x7f]", "", self.name or "")
        )
        if not overwrite and destination.exists():
            raise FileExistsError(destination)
        async with (
            writing(destination, overwrite) as partial,
            await anyio.open_file(partial, "xb") as out,
            aclosing(self._fetch()) as chunks,
        ):
            async for chunk in chunks:
                await out.write(chunk)
        return destination

    async def _fetch(self) -> AsyncGenerator[bytes]:
        label = f"the download of {_file_name(self.name)!r}"
        if self.expires_at is not None and datetime.now(UTC) >= self.expires_at:
            raise FileTransferError(f"{label} expired")
        hasher = hashlib.sha256()
        received = 0
        try:
            async with self._call.exchange(self._target, "GET") as response:
                if response.status_code != httpx2.codes.OK:
                    raise FileTransferError(
                        f"{label} failed: HTTP {response.status_code}"
                    )
                async for chunk in response.aiter_bytes():
                    received += len(chunk)
                    if received > self.size:
                        raise FileTransferError(f"{label} is larger than declared")
                    hasher.update(chunk)
                    yield chunk
        except _Rejected as error:
            raise FileTransferError(f"{label} was rejected: {error}") from None
        except (httpx2.HTTPError, OSError) as error:
            raise FileTransferError(
                f"{label} failed ({type(error).__name__})"
            ) from None
        if received != self.size:
            raise FileTransferError(f"{label} is smaller than declared")
        if self.digest is not None and b64url(hasher.digest()) != self.digest:
            raise FileTransferError(f"{label} does not match its digest")


def downloads(result: CallToolResult) -> list[Download]:
    """List the files a tool result offers for download.

    Raises:
        ValueError: A target is invalid, or the result did not come from a holon client.
    """
    meta = (result.meta or {}).get(EXTENSION)
    if meta is None:
        return []
    try:
        listed = list(meta["downloads"])
    except (TypeError, KeyError):
        raise ValueError("the result's file metadata is malformed") from None
    call = _calls.get(id(result))
    if call is None:
        raise ValueError("the result did not come from a holon client")
    found = []
    for number, raw in enumerate(listed, 1):
        try:
            target, destination = call.parse_target(raw, _DOWNLOAD)
        except _Rejected as error:
            raise ValueError(f"download {number} was rejected: {error}") from None
        digest = target["digest"]["value"] if "digest" in target else None
        found.append(
            Download(
                target.get("name"),
                target["mimeType"],
                target["size"],
                digest,
                destination.expires_at,
                destination,
                call,
            )
        )
    return found
