"""The files extension end to end: a low-level server behind Starlette, with
its storage under the MCP address, called by holon's client."""

import asyncio
import base64
import hashlib
import json
import os
import secrets
import socket
import time
from contextlib import asynccontextmanager
from pathlib import Path

import httpx2
import pytest
import uvicorn
from generated import generated
from mcp.server import MCPServer
from mcp.server.lowlevel import Server
from mcp.server.mcpserver import Context
from mcp.server.streamable_http import CONTENT_TYPE_JSON, CONTENT_TYPE_SSE
from mcp.shared.inbound import (
    MCP_METHOD_HEADER,
    MCP_NAME_HEADER,
    MCP_PROTOCOL_VERSION_HEADER,
)
from mcp.types import (
    CLIENT_CAPABILITIES_META_KEY,
    INVALID_PARAMS,
    JSONRPC_VERSION,
    LATEST_PROTOCOL_VERSION,
    MISSING_REQUIRED_CLIENT_CAPABILITY,
    PROTOCOL_VERSION_META_KEY,
    CallToolResult,
    ElicitRequest,
    ElicitRequestFormParams,
    ElicitResult,
    InputRequiredResult,
    ListToolsResult,
    TextContent,
    Tool,
)
from starlette import status
from starlette.responses import FileResponse, Response
from starlette.routing import Mount, Route, Router

from holon.client import App
from holon.ext.files import (
    EXTENSION,
    File,
    FileServer,
    FileTransferError,
    OutcomeUnknownError,
    ReceivedFile,
    downloads,
    file_input_schema,
)


class _TestStorage:
    """Minimal in-process Storage for FileServer tests."""

    def __init__(self, root: Path, *, path: str = "/files") -> None:
        self._root = root
        self._path = path.rstrip("/")
        self._uploads: dict[str, tuple[str, int]] = {}
        self._downloads: dict[str, tuple[Path, str | None, str]] = {}
        self._nonces: set[str] = set()
        self.app = Router(
            routes=[
                Route("/u/{token}", self._put, methods=["PUT"]),
                Route("/d/{token}", self._get, methods=["GET"]),
            ]
        )

    async def issue(self, key: str, size: int, mime_type: str, expires_at: float):
        token = secrets.token_urlsafe(12)
        self._uploads[token] = (key, size)
        return {
            "path": f"{self._path}/u/{token}",
            "method": "PUT",
            "credentials": "omit",
            "expiresAt": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(expires_at)),
        }

    async def confirm(self, key: str, size: int, expected: str | None) -> Path | None:
        path = self._root / "u" / key
        if not path.is_file() or path.stat().st_size != size:
            return None
        if expected is not None and expected != digest(path.read_bytes())["value"]:
            return None
        return path

    async def consume(self, nonce: str, expires_at: float) -> bool:
        if nonce in self._nonces:
            return False
        self._nonces.add(nonce)
        return True

    async def publish(
        self, source: Path | bytes, name: str | None, mime_type: str, expires_at: float
    ):
        directory = self._root / "d"
        directory.mkdir(parents=True, exist_ok=True)
        path = directory / secrets.token_hex(12)
        data = source if isinstance(source, bytes) else source.read_bytes()
        path.write_bytes(data)
        token = secrets.token_urlsafe(12)
        self._downloads[token] = (path, name, mime_type)
        target = {
            "mimeType": mime_type,
            "size": len(data),
            "digest": digest(data),
            "path": f"{self._path}/d/{token}",
            "credentials": "omit",
            "expiresAt": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(expires_at)),
        }
        if name is not None:
            target["name"] = name
        return target

    async def _put(self, request):
        entry = self._uploads.pop(request.path_params["token"], None)
        if entry is None:
            return Response(status_code=status.HTTP_404_NOT_FOUND)
        key, size = entry
        body = await request.body()
        if len(body) != size:
            return Response(status_code=status.HTTP_400_BAD_REQUEST)
        dest = self._root / "u" / key
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(body)
        return Response(status_code=status.HTTP_201_CREATED)

    async def _get(self, request):
        entry = self._downloads.get(request.path_params["token"])
        if entry is None:
            return Response(status_code=status.HTTP_404_NOT_FOUND)
        path, name, mime_type = entry
        return FileResponse(path, media_type=mime_type, filename=name)


LocalStorage = _TestStorage

ENDPOINT = "http://127.0.0.1:8000/mcp"
CSV = b"a,b\n1,2\n"
TOOLS = [
    {
        "name": "save",
        "inputSchema": {
            "type": "object",
            "properties": {
                "file": file_input_schema(max_size=4096),
                "cover": {"anyOf": [file_input_schema(), {"type": "null"}]},
                "note": {"type": "string"},
            },
            "required": ["file"],
        },
    },
    {
        "name": "check",
        "inputSchema": {
            "type": "object",
            "properties": {
                "files": {
                    "type": "array",
                    "items": file_input_schema(accept=["text/plain"], digest=True),
                }
            },
        },
        "annotations": {"idempotentHint": True},
    },
    {"name": "export", "inputSchema": {"type": "object"}},
]


def asking():
    question = ElicitRequestFormParams(
        message="Why?", requested_schema={"type": "object", "properties": {}}
    )
    return InputRequiredResult(
        input_requests={"why": ElicitRequest(params=question)},
        request_state="asked",
    )


def serve(tmp_path):
    """A server whose tools save, check and export files; returns (app, ran)."""
    storage = LocalStorage(tmp_path / "storage")
    files = FileServer(
        storage, tools={t["name"]: t for t in TOOLS}.get, max_inline_bytes=16
    )
    ran = []
    (tmp_path / "saved").mkdir()

    async def list_tools(ctx, params):
        return ListToolsResult(tools=[Tool.model_validate(tool) for tool in TOOLS])

    async def call_tool(ctx, params):
        ran.append(params.name)
        arguments = params.arguments or {}
        if params.name == "export":
            return await files.reply(ctx, CSV, name="report.csv", text="Exported.")
        if arguments.get("note") == "ask" and not params.input_responses:
            return asking()
        for value in arguments.get("files") or [arguments["file"]]:
            received = ReceivedFile(value)
            if params.name == "save":
                await received.save(tmp_path / "saved" / Path(received.name).name)
        return CallToolResult(content=[TextContent(type="text", text="ok")])

    server = Server("files", on_list_tools=list_tools, on_call_tool=call_tool)
    server.extensions[EXTENSION] = files.settings()
    server.middleware.insert(0, files)
    app = server.streamable_http_app(
        stateless_http=True,
        json_response=True,
        custom_starlette_routes=[Mount("/mcp/files", app=storage.app)],
    )
    return app, ran


def recording(app, seen):
    async def asgi(scope, receive, send):
        if scope["type"] != "http":
            return await app(scope, receive, send)
        entry = {
            "method": scope["method"],
            "path": scope["path"],
            "headers": {k.decode(): v.decode() for k, v in scope["headers"]},
            "body": b"",
        }
        seen.append(entry)

        async def tap():
            message = await receive()
            entry["body"] += message.get("body", b"")
            return message

        await app(scope, tap, send)

    return asgi


def client(app, seen, **binding):
    def http_client():
        return httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=recording(app, seen)),
            headers={"Authorization": "Bearer mcp"},
            cookies={"session": "secret"},
        )

    return App(
        {"name": "caller", "version": "1"},
        "files",
        generated(*TOOLS),
        {"files": {"endpoint": ENDPOINT, "http_client": http_client, **binding}},
    )


def tool_calls(seen):
    bodies = [json.loads(e["body"]) for e in seen if e["path"] == "/mcp"]
    return [body for body in bodies if body["method"] == "tools/call"]


def run(app, body):
    async def main():
        async with app.router.lifespan_context(app):
            await body()

    asyncio.run(asyncio.wait_for(main(), timeout=20))


async def answer(params):
    return ElicitResult(action="accept", content={})


def test_files_reach_the_tool_inline_and_out_of_band(tmp_path):
    (tmp_path / "notes.txt").write_bytes(b"x" * 100)
    app, ran = serve(tmp_path)
    seen = []
    files = client(app, seen)

    async def body():
        await files.tools.save(file=File(b"tiny", name="a.txt"), cover=None)
        [inline] = tool_calls(seen)
        assert inline["params"]["arguments"]["file"]["data"] == "dGlueQ=="
        seen.clear()

        await files.using({"elicit": answer}).save(
            file=File(tmp_path / "notes.txt"), note="ask"
        )
        first, upload_retry, _ = tool_calls(seen)
        assert "data" not in first["params"]["arguments"]["file"]
        assert upload_retry["params"]["arguments"] == first["params"]["arguments"]
        [put] = [e for e in seen if e["method"] == "PUT"]
        assert put["path"].startswith("/mcp/files/") and put["body"] == b"x" * 100
        # A path target goes through the binding's client, without its credentials.
        assert not {"authorization", "cookie", "content-type"} & put["headers"].keys()

        await files.tools.check(files=[File(b"tiny", name="a.txt")])
        [*_, checked] = tool_calls(seen)
        [signed] = checked["params"]["arguments"]["files"]
        assert signed["digest"] == digest(b"tiny")

        # The retry that answered the upload request is spent.
        [replay] = [
            e
            for e in seen
            if e["path"] == "/mcp" and json.loads(e["body"]) == upload_retry
        ]
        headers = {k: v for k, v in replay["headers"].items() if k != "content-length"}
        async with httpx2.AsyncClient(transport=httpx2.ASGITransport(app=app)) as raw:
            response = await raw.post(ENDPOINT, content=replay["body"], headers=headers)
        assert response.json()["error"]["code"] == INVALID_PARAMS

    run(app, body)
    assert (tmp_path / "saved/a.txt").read_bytes() == b"tiny"
    assert (tmp_path / "saved/notes.txt").read_bytes() == b"x" * 100
    assert ran == ["save"] * 3 + ["check"]


def test_a_declared_file_reaches_its_tool_across_an_input_request(tmp_path):
    storage, server, read = LocalStorage(tmp_path), MCPServer("files"), []

    async def save(file: ReceivedFile, ctx: Context) -> str:
        if not ctx.input_responses:
            return asking()
        read.append(await file.read())
        return "ok"

    server.add_tool(save)
    [tool] = asyncio.run(server.list_tools())
    declared = tool.model_dump(by_alias=True, exclude_none=True)
    files = FileServer(storage, tools=lambda name: declared, max_inline_bytes=16)
    server._lowlevel_server.extensions[EXTENSION] = files.settings()
    server.middleware.insert(0, files)
    app = server.streamable_http_app(stateless_http=True, json_response=True)
    app.mount("/mcp/files", storage.app)

    async def body():
        files = client(app, []).using({"elicit": answer})
        await files.save(file=File(b"x" * 100))

    run(app, body)
    assert read == [b"x" * 100]


def sink(attempts, served=None):
    """Where transfers land: records each (method, authorization), serves
    ``served`` by name, and answers 503 for ``busy``."""

    async def transfer(request):
        attempts.append((request.method, request.headers.get("authorization")))
        name = request.path_params["name"]
        if request.method == "GET":
            return Response(served[name])
        return Response(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE
            if name == "busy"
            else status.HTTP_201_CREATED
        )

    return Router(routes=[Route("/{name}", transfer, methods=["GET", "PUT", "POST"])])


def scripted(replies, transfers):
    """A server that answers tools/call from ``replies``, with ``transfers``
    under its MCP address."""

    async def call_tool(ctx, params):
        return replies.pop(0)(params.arguments)

    server = Server("scripted", on_call_tool=call_tool)
    server.extensions[EXTENSION] = {"upload": {}}
    return server.streamable_http_app(
        stateless_http=True,
        json_response=True,
        custom_starlette_routes=[Mount("/mcp/files", app=transfers)],
    )


@asynccontextmanager
async def listening(app):
    """Serves ``app`` on a loopback port, for url targets; yields its origin."""
    sock = socket.create_server(("127.0.0.1", 0))
    http = uvicorn.Server(uvicorn.Config(app, lifespan="off", log_level="warning"))
    serving = asyncio.create_task(http.serve(sockets=[sock]))
    try:
        yield f"http://127.0.0.1:{sock.getsockname()[1]}"
    finally:
        http.should_exit = True
        await serving


def upload(requestState="s", **target):
    def reply(arguments):
        file_id = arguments["file"]["id"]
        uploads = [{"fileId": file_id, "credentials": "omit", **target}]
        return {
            "resultType": "upload_required",
            "uploads": uploads,
            "requestState": requestState,
        }

    return reply


def done(arguments):
    return CallToolResult(content=[TextContent(type="text", text="ok")])


def broken(arguments):
    raise RuntimeError("lost")


def test_the_client_checks_every_upload_request_and_retries_only_after_success():
    replies, attempts, seen = [], [], []
    transfers = sink(attempts)
    app = scripted(replies, transfers)
    form = {"fields": [], "fileField": "file"}

    async def body():
        async with listening(transfers) as origin:
            listed = client(app, seen, file_origins=[origin])

            async def call(files=listed):
                return await files.tools.save(file=File(b"0123456789"))

            # Every target is reachable, so only the rule it breaks keeps the
            # bytes from it.
            for files, target in [
                (listed, {"path": "/files/ok", "headers": {"Authorization": "x"}}),
                (listed, {"path": "/files/ok", "headers": {"X-Forwarded-Host": "e"}}),
                (listed, {"path": "/files/../files/ok"}),
                (listed, {"path": "/files/ok", "url": f"{origin}/ok"}),
                (listed, {"path": "/files/ok", "size": 3}),
                (listed, {"path": "/files/ok", "form": form}),
                (listed, {"url": origin.replace("//", "//user@") + "/ok"}),
                (listed, {"url": f"{origin}/ok", "credentials": "include"}),
                (client(app, seen), {"url": f"{origin}/ok"}),  # plain http, unlisted
                (
                    client(app, seen),
                    {"url": "https://[64:ff9b::127.0.0.1]:4433/ok"},
                ),  # NAT64 private IPv4
                (listed, {"path": "/files/ok", "fileId": "another"}),
                (listed, {"path": "/files/ok", "requestState": None}),  # on the result
            ]:
                replies.append(upload(**target))
                with pytest.raises(FileTransferError):
                    await call(files)
            assert attempts == [] and len(tool_calls(seen)) == 12

            # A failed PUT is repeated a bounded number of times, a POST never; no retry.
            seen.clear()
            replies.append(upload(path="/files/busy"))
            with pytest.raises(FileTransferError):
                await call()
            replies.append(upload(path="/files/busy", method="POST", form=form))
            with pytest.raises(FileTransferError):
                await call()
            assert attempts.count(("PUT", None)) > 1
            assert attempts.count(("POST", None)) == 1
            assert len(tool_calls(seen)) == 2

            # Once the files are sent, failures leave the outcome unknown.
            attempts.clear()
            seen.clear()
            replies.extend([upload(path="/files/ok"), upload(path="/files/ok")])
            with pytest.raises(OutcomeUnknownError):
                await call()
            replies.extend([upload(path="/files/ok"), broken])
            with pytest.raises(OutcomeUnknownError):
                await call()
            assert len(attempts) == 2 and len(tool_calls(seen)) == 4

            # include attaches the credential the client sends to the MCP address.
            attempts.clear()
            replies.extend([upload(path="/files/ok", credentials="include"), done])
            await call()
            assert attempts == [("PUT", "Bearer mcp")]

    run(app, body)


def test_a_form_target_on_an_allowed_origin_gets_a_multipart_post():
    received = []

    async def receive(request):
        received.append((await request.body(), request.headers))
        return Response(status_code=status.HTTP_204_NO_CONTENT)

    replies = []
    app = scripted(replies, Router())
    fields = [{"name": "key", "value": "k"}, {"name": "policy", "value": "signed"}]
    pdf = File(b"%PDF-1.7 report", name='q3/Q3 "final".pdf')

    async def body():
        storage = Router(routes=[Route("/upload", receive, methods=["POST"])])
        async with listening(storage) as origin:
            form = {"fields": fields, "fileField": "file"}
            url = f"{origin}/upload"
            replies.extend([upload(url=url, method="POST", form=form), done])
            await client(app, [], file_origins=[origin]).tools.save(file=pdf)

    run(app, body)
    [(raw, headers)] = received
    boundary = headers["content-type"].split("boundary=")[1].encode()
    assert headers["content-length"] == str(len(raw))
    assert raw.split(b"--" + boundary)[1:] == [
        b'\r\nContent-Disposition: form-data; name="key"\r\n\r\nk\r\n',
        b'\r\nContent-Disposition: form-data; name="policy"\r\n\r\nsigned\r\n',
        (
            b'\r\nContent-Disposition: form-data; name="file"; filename="Q3 %22final%22.pdf"'
            b"\r\nContent-Type: application/pdf\r\n\r\n%PDF-1.7 report\r\n"
        ),
        b"--\r\n",
    ]
    assert "authorization" not in headers and "cookie" not in headers


def rpc(http, method, params=None, *, declare=True):
    capabilities = {"extensions": {EXTENSION: {"upload": {}, "download": {}}}}
    meta = {
        PROTOCOL_VERSION_META_KEY: LATEST_PROTOCOL_VERSION,
        CLIENT_CAPABILITIES_META_KEY: capabilities if declare else {},
    }
    params = {**(params or {}), "_meta": meta}
    headers = {
        "accept": f"{CONTENT_TYPE_JSON}, {CONTENT_TYPE_SSE}",
        MCP_PROTOCOL_VERSION_HEADER: LATEST_PROTOCOL_VERSION,
        MCP_METHOD_HEADER: method,
    }
    if "name" in params:
        headers[MCP_NAME_HEADER] = params["name"]
    body = {"jsonrpc": JSONRPC_VERSION, "id": 1, "method": method, "params": params}
    return http.post(ENDPOINT, json=body, headers=headers)


def text_file(file_id="f", data=None, **fields):
    entry = {"id": file_id, "name": "a.txt", "mimeType": "text/plain", "size": 10}
    if data is not None:
        entry |= {"data": base64.b64encode(data).decode(), "size": len(data)}
    return entry | fields


def digest(data):
    value = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).decode()
    return {"algorithm": "sha-256", "value": value.rstrip("=")}


def test_the_server_checks_metadata_bytes_and_state_before_the_tool_runs(tmp_path):
    app, ran = serve(tmp_path)
    good = b"0123456789"

    async def body():
        async with httpx2.AsyncClient(transport=httpx2.ASGITransport(app=app)) as http:

            async def call(arguments, name="save", declare=True, **extra):
                params = {"name": name, "arguments": arguments, **extra}
                return (await rpc(http, "tools/call", params, declare=declare)).json()

            listed = (await rpc(http, "tools/list", declare=False)).json()
            assert [tool["name"] for tool in listed["result"]["tools"]] == ["export"]

            missing = await call({"file": text_file()}, declare=False)
            assert missing["error"]["code"] == MISSING_REQUIRED_CLIENT_CAPABILITY
            required = missing["error"]["data"]["requiredCapabilities"]
            assert required == {"extensions": {EXTENSION: {"upload": {}}}}

            for name, arguments in [
                ("save", {"file": text_file(size=5000)}),
                ("save", {"file": text_file(data=b"0123456789abcdefg")}),
                ("save", {"file": text_file(data=good) | {"size": 9}}),
                ("save", {"file": text_file(data=good) | {"data": "not base64!"}}),
                ("save", {"file": text_file(data=good) | {"data": "é" * 16}}),
                ("save", {"file": text_file(data=good) | {"data": None}}),
                (
                    "check",
                    {
                        "files": [
                            text_file(
                                data=good, mimeType="image/png", digest=digest(good)
                            )
                        ]
                    },
                ),
                ("check", {"files": [text_file(data=good)]}),
                ("check", {"files": [text_file(data=good, digest=digest(b"x"))]}),
                ("check", {"files": [text_file(size=0, digest=digest(b"x"))]}),
                (
                    "check",
                    {"files": [text_file("same", b"0123", digest=digest(b"0123"))] * 2},
                ),
            ]:
                result = await call(arguments, name=name)
                assert result["result"]["isError"] is True, arguments
            assert ran == []

            # Bytes that do not match the declared size never reach the tool.
            arguments = {"file": text_file()}
            requested = (await call(arguments))["result"]
            [target] = requested["uploads"]
            assert target["fileId"] == "f" and target["credentials"] == "omit"
            put = await http.put(f"{ENDPOINT}{target['path']}", content=good[:9])
            assert put.status_code == status.HTTP_400_BAD_REQUEST
            state = requested["requestState"]
            result = await call(arguments, requestState=state)
            assert result["result"]["isError"] is True and ran == []
            changed = await call({**arguments, "note": "x"}, requestState=state)
            forged = await call(arguments, requestState="files.forged")
            assert changed["error"]["code"] == forged["error"]["code"] == INVALID_PARAMS

            exported = (await call({}, name="export", declare=False))["result"]
            [_, resource] = exported["content"]
            assert base64.b64decode(resource["resource"]["blob"]) == CSV
            assert EXTENSION not in exported.get("_meta", {})

    run(app, body)


def test_a_returned_file_is_fetched_checked_and_saved(tmp_path):
    app, ran = serve(tmp_path)
    seen = []
    folder = tmp_path / "downloads"
    folder.mkdir()

    async def body():
        [download] = downloads(await client(app, seen).tools.export())
        assert (download.name, download.mime_type, download.size) == (
            "report.csv",
            "text/csv",
            8,
        )
        assert await download.read() == CSV
        path = await download.save(folder)
        assert path.read_bytes() == CSV and not path.stat().st_mode & 0o111
        with pytest.raises(FileExistsError):
            await download.save(folder)
        fetches = [e for e in seen if e["method"] == "GET"]
        assert fetches and not any("authorization" in e["headers"] for e in fetches)

    run(app, body)
    assert ran == ["export"]


def offer(name, **target):
    """A tool result offering the sink's ``name`` as an 8-byte report.csv."""

    def reply(arguments):
        offered = {
            "path": f"/files/{name}",
            "name": "report.csv",
            "mimeType": "text/csv",
            "size": len(CSV),
            "credentials": "omit",
            **target,
        }
        return CallToolResult(content=[], _meta={EXTENSION: {"downloads": [offered]}})

    return reply


def test_a_fetch_whose_bytes_break_what_was_declared_keeps_nothing(tmp_path):
    served = {"tampered": b"a,b\n1,3\n", "longer": CSV + b"3,4\n", "shorter": CSV[:-1]}
    replies = [offer("tampered", digest=digest(CSV)), offer("longer"), offer("shorter")]
    app = scripted(replies, sink([], served))
    (tmp_path / "report.csv").write_bytes(b"kept")

    async def body():
        files = client(app, [])
        for _ in served:
            [download] = downloads(await files.tools.export())
            with pytest.raises(FileTransferError):
                await download.save(tmp_path, overwrite=True)

    run(app, body)
    assert os.listdir(tmp_path) == ["report.csv"]
    assert (tmp_path / "report.csv").read_bytes() == b"kept"


def test_env_bound_file_download_with_omit_drops_holon_headers(monkeypatch):
    seen_headers: list[tuple[str, dict[str, str]]] = []
    app = scripted([offer("report")], sink([], {"report": CSV}))

    async def recording_asgi(scope, receive, send):
        if scope["type"] == "http":
            seen_headers.append(
                (scope["path"], {k.decode(): v.decode() for k, v in scope["headers"]})
            )
        await app(scope, receive, send)

    async def body():
        async with listening(recording_asgi) as origin:
            monkeypatch.setenv("FILES_MCP_URL", f"{origin}/mcp")
            files = App({"name": "caller", "version": "1"}, "files", generated(*TOOLS))
            [download] = downloads(await files.act_as("bob").tools.export())
            assert await download.read() == CSV

    run(app, body)
    mcp_headers = [h for p, h in seen_headers if p == "/mcp"]
    dl_headers = [h for p, h in seen_headers if p == "/mcp/files/report"]
    assert any(h.get("x-holon-subject") == "bob" for h in mcp_headers)
    assert dl_headers and all(
        not any(k.startswith("x-holon-") for k in h) for h in dl_headers
    )


def test_explicit_binding_preserves_holon_headers_on_include_and_drops_on_omit():
    seen_headers: list[dict[str, str]] = []

    async def transfer(request):
        seen_headers.append(dict(request.headers))
        return Response(CSV)

    app = scripted(
        [
            offer("inc", credentials="include"),
            offer("om", credentials="omit"),
        ],
        Router(routes=[Route("/{name}", transfer, methods=["GET"])]),
    )

    def http_client():
        return httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=app),
            headers={"X-Holon-Context": "static-ctx"},
        )

    files = App(
        {"name": "caller", "version": "1"},
        "files",
        generated(*TOOLS),
        {"files": {"endpoint": ENDPOINT, "http_client": http_client}},
    )

    async def body():
        [inc] = downloads(await files.tools.export())
        assert await inc.read() == CSV
        [om] = downloads(await files.tools.export())
        assert await om.read() == CSV

    run(app, body)
    assert seen_headers[0].get("x-holon-context") == "static-ctx"
    assert "x-holon-context" not in seen_headers[1]


def test_nat64_address_validation_preserves_ipv6_dial_destination(monkeypatch):
    import anyio

    from holon.ext.files._client import Transfers
    from holon.ext.files._wire import Rejected

    transfers = Transfers("files.save")
    transfers.origins = None

    async def fake_resolve(addr):
        async def getaddrinfo(host, port, *, type=0):
            return [(socket.AF_INET6, socket.SOCK_STREAM, 0, "", (addr, 0, 0, 0))]

        monkeypatch.setattr(anyio, "getaddrinfo", getaddrinfo)
        return await transfers._address(httpx2.URL("https://storage.example/file"))

    assert asyncio.run(fake_resolve("64:ff9b::808:808")) == "64:ff9b::808:808"
    with pytest.raises(Rejected):
        asyncio.run(fake_resolve("64:ff9b::127.0.0.1"))


def test_union_file_and_metadata_maps_and_allof_digest_requirements(tmp_path):
    union_tool = {
        "name": "tag",
        "inputSchema": {
            "type": "object",
            "properties": {
                "labels": {
                    "anyOf": [
                        {
                            "type": "object",
                            "additionalProperties": file_input_schema(),
                        },
                        {
                            "type": "object",
                            "additionalProperties": {
                                "type": "object",
                                "properties": {"name": {"type": "string"}},
                                "required": ["name"],
                            },
                        },
                    ]
                },
                "doc": {
                    "allOf": [
                        file_input_schema(),
                        {"required": ["digest"]},
                    ]
                },
            },
        },
    }
    storage = LocalStorage(tmp_path / "storage")
    files_mw = FileServer(storage, tools={"tag": union_tool}.get, max_inline_bytes=1024)
    received_calls: list[tuple[dict, bytes | None]] = []

    async def list_tools(ctx, params):
        return ListToolsResult(tools=[Tool.model_validate(union_tool)])

    async def call_tool(ctx, params):
        args = params.arguments or {}
        doc_bytes = None
        if "doc" in args:
            doc_bytes = await ReceivedFile(args["doc"]).read()
        if "labels" in args:
            for val in args["labels"].values():
                if isinstance(val, dict) and "id" in val:
                    await ReceivedFile(val).read()
        received_calls.append((args, doc_bytes))
        return CallToolResult(content=[TextContent(type="text", text="ok")])

    server = Server("union", on_list_tools=list_tools, on_call_tool=call_tool)
    server.extensions[EXTENSION] = files_mw.settings()
    server.middleware.insert(0, files_mw)
    app = server.streamable_http_app(
        stateless_http=True,
        json_response=True,
        custom_starlette_routes=[Mount("/mcp/files", app=storage.app)],
    )
    seen: list[dict] = []

    def http_client():
        return httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=recording(app, seen))
        )

    union_client = App(
        {"name": "caller", "version": "1"},
        "union",
        generated(union_tool),
        {"union": {"endpoint": ENDPOINT, "http_client": http_client}},
    )

    async def body():
        # Metadata map branch passes through FileServer without file validation error.
        await union_client.tools.tag(labels={"region": {"name": "North"}})
        # File map branch and allOf sibling required:["digest"] both work end-to-end.
        await union_client.tools.tag(
            labels={"attach": File(b"hello", name="a.txt")},
            doc=File(b"report", name="r.txt"),
        )
        # Missing digest on wire is rejected by FileServer for allOf-composed schema.
        async with httpx2.AsyncClient(transport=httpx2.ASGITransport(app=app)) as raw:
            bad = (
                await rpc(
                    raw,
                    "tools/call",
                    {"name": "tag", "arguments": {"doc": text_file(data=b"report")}},
                )
            ).json()
        assert bad["result"]["isError"] is True

    run(app, body)
    assert received_calls[0] == ({"labels": {"region": {"name": "North"}}}, None)
    assert received_calls[1][1] == b"report"
    calls = tool_calls(seen)
    assert calls[1]["params"]["arguments"]["doc"]["digest"] == digest(b"report")


def test_draft7_union_tuples_and_allof_accept_restrictions(tmp_path):
    draft7_tool = {
        "name": "upload_pair",
        "inputSchema": {
            "$schema": "http://json-schema.org/draft-07/schema#",
            "type": "object",
            "properties": {
                "pair": {
                    "anyOf": [
                        {"type": "array", "items": [file_input_schema()]},
                        {"type": "null"},
                    ]
                },
                "image": {
                    "allOf": [
                        file_input_schema(accept=["image/*"]),
                        file_input_schema(accept=[".txt", ".png"]),
                    ]
                },
            },
        },
    }
    storage = LocalStorage(tmp_path / "storage")
    files_mw = FileServer(
        storage, tools={"upload_pair": draft7_tool}.get, max_inline_bytes=1024
    )
    received: list[bytes] = []

    async def list_tools(ctx, params):
        return ListToolsResult(tools=[Tool.model_validate(draft7_tool)])

    async def call_tool(ctx, params):
        args = params.arguments or {}
        if args.get("pair"):
            received.append(await ReceivedFile(args["pair"][0]).read())
        if "image" in args:
            received.append(await ReceivedFile(args["image"]).read())
        return CallToolResult(content=[TextContent(type="text", text="ok")])

    server = Server("d7", on_list_tools=list_tools, on_call_tool=call_tool)
    server.extensions[EXTENSION] = files_mw.settings()
    server.middleware.insert(0, files_mw)
    app = server.streamable_http_app(
        stateless_http=True,
        json_response=True,
        custom_starlette_routes=[Mount("/mcp/files", app=storage.app)],
    )

    async def body():
        async with httpx2.AsyncClient(transport=httpx2.ASGITransport(app=app)) as raw:
            ok_pair = (
                await rpc(
                    raw,
                    "tools/call",
                    {
                        "name": "upload_pair",
                        "arguments": {"pair": [text_file(data=b"abc")]},
                    },
                )
            ).json()
            assert not ok_pair["result"].get("isError")

            # note.txt matches [".txt", ".png"] but fails ["image/*"] -> rejected.
            bad_txt = (
                await rpc(
                    raw,
                    "tools/call",
                    {
                        "name": "upload_pair",
                        "arguments": {
                            "image": text_file(
                                data=b"hi", name="note.txt", mimeType="text/plain"
                            )
                        },
                    },
                )
            ).json()
            assert bad_txt["result"]["isError"] is True

            # photo.jpg matches ["image/*"] but fails [".txt", ".png"] -> rejected.
            bad_jpg = (
                await rpc(
                    raw,
                    "tools/call",
                    {
                        "name": "upload_pair",
                        "arguments": {
                            "image": text_file(
                                data=b"hi", name="photo.jpg", mimeType="image/jpeg"
                            )
                        },
                    },
                )
            ).json()
            assert bad_jpg["result"]["isError"] is True

            # photo.png matches both ["image/*"] and [".txt", ".png"] -> accepted.
            ok_png = (
                await rpc(
                    raw,
                    "tools/call",
                    {
                        "name": "upload_pair",
                        "arguments": {
                            "image": text_file(
                                data=b"png", name="photo.png", mimeType="image/png"
                            )
                        },
                    },
                )
            ).json()
            assert not ok_png["result"].get("isError")

    run(app, body)
    assert received == [b"abc", b"png"]


def test_default_annotations_do_not_switch_dialect_and_anyof_file_alternatives_fallback(
    tmp_path,
):
    tool = {
        "name": "process",
        "inputSchema": {
            "type": "object",
            "properties": {
                "options": {
                    "type": "object",
                    "default": {"items": []},
                },
                "payload": {
                    "anyOf": [
                        {"type": "array", "prefixItems": [file_input_schema()]},
                        {
                            "type": "array",
                            "prefixItems": [
                                {
                                    "type": "object",
                                    "properties": {"title": {"type": "string"}},
                                    "required": ["title"],
                                }
                            ],
                        },
                    ]
                },
                "attachment": {
                    "anyOf": [
                        {
                            "allOf": [
                                file_input_schema(accept=["image/*"]),
                                file_input_schema(accept=[".png", ".txt"]),
                            ]
                        },
                        file_input_schema(accept=["text/plain"]),
                    ]
                },
            },
        },
    }
    storage = LocalStorage(tmp_path / "storage")
    files_mw = FileServer(storage, tools={"process": tool}.get, max_inline_bytes=1024)
    seen_args: list[dict] = []

    async def list_tools(ctx, params):
        return ListToolsResult(tools=[Tool.model_validate(tool)])

    async def call_tool(ctx, params):
        args = params.arguments or {}
        if "attachment" in args:
            await ReceivedFile(args["attachment"]).read()
        seen_args.append(args)
        return CallToolResult(content=[TextContent(type="text", text="ok")])

    server = Server("mixed", on_list_tools=list_tools, on_call_tool=call_tool)
    server.extensions[EXTENSION] = files_mw.settings()
    server.middleware.insert(0, files_mw)
    app = server.streamable_http_app(
        stateless_http=True,
        json_response=True,
        custom_starlette_routes=[Mount("/mcp/files", app=storage.app)],
    )

    async def body():
        async with httpx2.AsyncClient(transport=httpx2.ASGITransport(app=app)) as raw:
            # Default annotation {"items": []} must not switch to Draft 7 and break prefixItems metadata tuple.
            meta_res = (
                await rpc(
                    raw,
                    "tools/call",
                    {
                        "name": "process",
                        "arguments": {"payload": [{"title": "Report"}]},
                    },
                )
            ).json()
            assert not meta_res["result"].get("isError")

            # Stricter first anyOf alternative fails, second accepts text/plain -> succeeds.
            txt_res = (
                await rpc(
                    raw,
                    "tools/call",
                    {
                        "name": "process",
                        "arguments": {
                            "attachment": text_file(
                                data=b"hi", name="note.txt", mimeType="text/plain"
                            )
                        },
                    },
                )
            ).json()
            assert not txt_res["result"].get("isError")

            # File matching neither anyOf alternative still fails.
            jpg_res = (
                await rpc(
                    raw,
                    "tools/call",
                    {
                        "name": "process",
                        "arguments": {
                            "attachment": text_file(
                                data=b"hi", name="photo.jpg", mimeType="image/jpeg"
                            )
                        },
                    },
                )
            ).json()
            assert jpg_res["result"]["isError"] is True

    run(app, body)
    assert seen_args[0] == {"payload": [{"title": "Report"}]}
    assert len(seen_args) == 2

    # Client narrows viable alternatives by accept rules before deciding whether to compute a digest.
    unsigned_or_signed = {
        "name": "put_doc",
        "inputSchema": {
            "type": "object",
            "properties": {
                "doc": {
                    "anyOf": [
                        {
                            "allOf": [
                                file_input_schema(accept=["text/plain"]),
                                {"not": {"required": ["digest"]}},
                            ]
                        },
                        file_input_schema(accept=["image/*"], digest=True),
                    ]
                }
            },
            "required": ["doc"],
        },
    }
    storage2 = LocalStorage(tmp_path / "storage2")
    mw2 = FileServer(
        storage2, tools={"put_doc": unsigned_or_signed}.get, max_inline_bytes=1024
    )

    async def list2(ctx, params):
        return ListToolsResult(tools=[Tool.model_validate(unsigned_or_signed)])

    async def call2(ctx, params):
        await ReceivedFile((params.arguments or {})["doc"]).read()
        return CallToolResult(content=[TextContent(type="text", text="ok")])

    srv2 = Server("dig", on_list_tools=list2, on_call_tool=call2)
    srv2.extensions[EXTENSION] = mw2.settings()
    srv2.middleware.insert(0, mw2)
    app2 = srv2.streamable_http_app(stateless_http=True, json_response=True)
    seen2: list[dict] = []

    def hc2():
        return httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=recording(app2, seen2))
        )

    c2 = App(
        {"name": "caller", "version": "1"},
        "dig",
        generated(unsigned_or_signed),
        {"dig": {"endpoint": ENDPOINT, "http_client": hc2}},
    )

    async def body2():
        await c2.tools.put_doc(doc=File(b"hi", name="note.txt", mime_type="text/plain"))
        await c2.tools.put_doc(doc=File(b"png", name="pic.png", mime_type="image/png"))

    run(app2, body2)
    calls2 = tool_calls(seen2)
    assert "digest" not in calls2[0]["params"]["arguments"]["doc"]
    assert calls2[1]["params"]["arguments"]["doc"]["digest"] == digest(b"png")
