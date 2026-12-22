"""The files extension end to end: a low-level server behind Starlette, with
its storage under the MCP address, called by holon's client."""

import base64
import hashlib
import json
import os
import secrets
import socket
from pathlib import Path

import httpx2
import pytest
from generated import generated
from helpers import (
    ENDPOINT,
    asgi_binding,
    asynchronous,
    mcp_request,
    served,
)
from mcp.server import MCPServer
from mcp.server.lowlevel import Server
from mcp.server.mcpserver import Context
from mcp.shared.exceptions import MCPError
from mcp.types import (
    INVALID_PARAMS,
    MISSING_REQUIRED_CLIENT_CAPABILITY,
    CallToolResult,
    ElicitRequest,
    ElicitRequestFormParams,
    ElicitRequestURLParams,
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

    def __init__(self, root: Path) -> None:
        self._root = root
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
            "path": f"/files/u/{token}",
            "method": "PUT",
            "credentials": "omit",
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
            "path": f"/files/d/{token}",
            "credentials": "omit",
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


def serve(tmp_path, *, middleware=None):
    """A server whose tools save, check and export files; returns (app, ran)."""
    storage = _TestStorage(tmp_path / "storage")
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
    if middleware is not None:
        server.middleware.insert(0, middleware)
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
    bound = asgi_binding(
        recording(app, seen),
        headers={"Authorization": "Bearer mcp"},
        cookies={"session": "secret"},
    )
    return App(
        {"name": "caller", "version": "1"},
        "files",
        generated(*TOOLS),
        {"files": {**bound, **binding}},
    )


def tool_calls(seen):
    bodies = [json.loads(e["body"]) for e in seen if e["path"] == "/mcp"]
    return [body for body in bodies if body["method"] == "tools/call"]


async def answer(params):
    return ElicitResult(action="accept", content={})


@asynchronous
async def test_files_reach_the_tool_inline_and_out_of_band(tmp_path):
    (tmp_path / "notes.txt").write_bytes(b"x" * 100)
    app, ran = serve(tmp_path)
    seen = []
    files = client(app, seen)

    async with app.router.lifespan_context(app):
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

    assert (tmp_path / "saved/a.txt").read_bytes() == b"tiny"
    assert (tmp_path / "saved/notes.txt").read_bytes() == b"x" * 100
    assert ran == ["save"] * 3 + ["check"]


@asynchronous
async def test_a_declared_file_reaches_its_tool_across_an_input_request(tmp_path):
    storage, server, read = _TestStorage(tmp_path), MCPServer("files"), []

    async def save(file: ReceivedFile, ctx: Context) -> str:
        if not ctx.input_responses:
            return asking()
        read.append(await file.read())
        return "ok"

    server.add_tool(save)
    [tool] = await server.list_tools()
    declared = tool.model_dump(by_alias=True, exclude_none=True)
    files = FileServer(storage, tools=lambda name: declared, max_inline_bytes=16)
    server._lowlevel_server.extensions[EXTENSION] = files.settings()
    server.middleware.insert(0, files)
    app = server.streamable_http_app(stateless_http=True, json_response=True)
    app.mount("/mcp/files", storage.app)

    async with app.router.lifespan_context(app):
        await client(app, []).using({"elicit": answer}).save(file=File(b"x" * 100))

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


@asynchronous
async def test_the_client_checks_every_upload_request_and_retries_only_after_success():
    replies, attempts, seen = [], [], []
    transfers = sink(attempts)
    app = scripted(replies, transfers)
    form = {"fields": [], "fileField": "file"}

    async with (
        app.router.lifespan_context(app),
        served(transfers, lifespan="off") as origin,
    ):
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


@asynchronous
async def test_a_form_target_on_an_allowed_origin_gets_a_multipart_post():
    received = []

    async def receive(request):
        received.append((await request.body(), request.headers))
        return Response(status_code=status.HTTP_204_NO_CONTENT)

    replies = []
    app = scripted(replies, Router())
    fields = [{"name": "key", "value": "k"}, {"name": "policy", "value": "signed"}]
    pdf = File(b"%PDF-1.7 report", name='q3/Q3 "final".pdf')
    storage = Router(routes=[Route("/upload", receive, methods=["POST"])])

    async with (
        app.router.lifespan_context(app),
        served(storage, lifespan="off") as origin,
    ):
        form = {"fields": fields, "fileField": "file"}
        url = f"{origin}/upload"
        replies.extend([upload(url=url, method="POST", form=form), done])
        await client(app, [], file_origins=[origin]).tools.save(file=pdf)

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
    capabilities = (
        {"extensions": {EXTENSION: {"upload": {}, "download": {}}}} if declare else {}
    )
    return http.post(ENDPOINT, **mcp_request(method, params, capabilities=capabilities))


def text_file(file_id="f", data=None, **fields):
    entry = {"id": file_id, "name": "a.txt", "mimeType": "text/plain", "size": 10}
    if data is not None:
        entry |= {"data": base64.b64encode(data).decode(), "size": len(data)}
    return entry | fields


def digest(data):
    value = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).decode()
    return {"algorithm": "sha-256", "value": value.rstrip("=")}


@asynchronous
async def test_the_server_checks_metadata_bytes_and_state_before_the_tool_runs(
    tmp_path,
):
    app, ran = serve(tmp_path)
    good = b"0123456789"

    async with (
        app.router.lifespan_context(app),
        httpx2.AsyncClient(transport=httpx2.ASGITransport(app=app)) as http,
    ):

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
                        text_file(data=good, mimeType="image/png", digest=digest(good))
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


@asynchronous
async def test_a_returned_file_is_fetched_checked_and_saved(tmp_path):
    app, ran = serve(tmp_path)
    seen = []
    folder = tmp_path / "downloads"
    folder.mkdir()

    async with app.router.lifespan_context(app):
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


@asynchronous
async def test_a_fetch_whose_bytes_break_what_was_declared_keeps_nothing(tmp_path):
    served_files = {
        "tampered": b"a,b\n1,3\n",
        "longer": CSV + b"3,4\n",
        "shorter": CSV[:-1],
    }
    replies = [offer("tampered", digest=digest(CSV)), offer("longer"), offer("shorter")]
    app = scripted(replies, sink([], served_files))
    (tmp_path / "report.csv").write_bytes(b"kept")

    async with app.router.lifespan_context(app):
        files = client(app, [])
        for _ in served_files:
            [download] = downloads(await files.tools.export())
            with pytest.raises(FileTransferError):
                await download.save(tmp_path, overwrite=True)

    assert os.listdir(tmp_path) == ["report.csv"]
    assert (tmp_path / "report.csv").read_bytes() == b"kept"


@asynchronous
async def test_file_download_credentials_control_holon_headers(monkeypatch):
    seen_env: list[tuple[str, dict[str, str]]] = []
    env_app = scripted([offer("report")], sink([], {"report": CSV}))

    async def recording_asgi(scope, receive, send):
        if scope["type"] == "http":
            seen_env.append(
                (scope["path"], {k.decode(): v.decode() for k, v in scope["headers"]})
            )
        await env_app(scope, receive, send)

    async with (
        env_app.router.lifespan_context(env_app),
        served(recording_asgi, lifespan="off") as origin,
    ):
        monkeypatch.setenv("FILES_MCP_URL", f"{origin}/mcp")
        files = App({"name": "caller", "version": "1"}, "files", generated(*TOOLS))
        [download] = downloads(await files.act_as("bob").tools.export())
        assert await download.read() == CSV

    assert any(h.get("x-holon-subject") == "bob" for p, h in seen_env if p == "/mcp")
    dl_headers = [h for p, h in seen_env if p == "/mcp/files/report"]
    assert dl_headers and all(
        not any(k.startswith("x-holon-") for k in h) for h in dl_headers
    )

    seen_explicit: list[dict[str, str]] = []

    async def transfer(request):
        seen_explicit.append(dict(request.headers))
        return Response(CSV)

    explicit_app = scripted(
        [offer("inc", credentials="include"), offer("om", credentials="omit")],
        Router(routes=[Route("/{name}", transfer, methods=["GET"])]),
    )
    files = App(
        {"name": "caller", "version": "1"},
        "files",
        generated(*TOOLS),
        {
            "files": {
                "endpoint": ENDPOINT,
                "http_client": lambda: httpx2.AsyncClient(
                    transport=httpx2.ASGITransport(app=explicit_app),
                    headers={"X-Holon-Context": "static-ctx"},
                ),
            }
        },
    )
    async with explicit_app.router.lifespan_context(explicit_app):
        [inc] = downloads(await files.tools.export())
        assert await inc.read() == CSV
        [om] = downloads(await files.tools.export())
        assert await om.read() == CSV
    assert seen_explicit[0].get("x-holon-context") == "static-ctx"
    assert "x-holon-context" not in seen_explicit[1]


@asynchronous
async def test_nat64_address_validation_dials_original_ipv6_address(monkeypatch):
    import anyio

    dialed: list[str] = []

    async def fake_getaddrinfo(host, port, *, type=0):
        return [
            (socket.AF_INET6, socket.SOCK_STREAM, 0, "", ("64:ff9b::808:808", 0, 0, 0))
        ]

    async def fake_send(self, request, **kwargs):
        dialed.append(request.url.host)
        return httpx2.Response(200, content=CSV, request=request)

    app = scripted(
        [
            lambda _: CallToolResult(
                content=[],
                _meta={
                    EXTENSION: {
                        "downloads": [
                            {
                                "url": "https://storage.example/file",
                                "name": "report.csv",
                                "mimeType": "text/csv",
                                "size": len(CSV),
                                "credentials": "omit",
                            }
                        ]
                    }
                },
            )
        ],
        sink([], {}),
    )
    monkeypatch.setattr(anyio, "getaddrinfo", fake_getaddrinfo)
    orig_send = httpx2.AsyncClient.send

    async def intercept_send(self, request, **kwargs):
        if request.url.host == "64:ff9b::808:808":
            return await fake_send(self, request, **kwargs)
        return await orig_send(self, request, **kwargs)

    monkeypatch.setattr(httpx2.AsyncClient, "send", intercept_send)
    async with app.router.lifespan_context(app):
        [dl] = downloads(await client(app, []).tools.export())
        assert await dl.read() == CSV
    assert dialed == ["64:ff9b::808:808"]


def _file_app(tmp_path, *tools, on_call):
    storage = _TestStorage(tmp_path / f"storage-{len(list(tmp_path.iterdir()))}")
    mw = FileServer(
        storage, tools={t["name"]: t for t in tools}.get, max_inline_bytes=1024
    )

    async def list_tools(ctx, params):
        return ListToolsResult(tools=[Tool.model_validate(t) for t in tools])

    server = Server("files", on_list_tools=list_tools, on_call_tool=on_call)
    server.extensions[EXTENSION] = mw.settings()
    server.middleware.insert(0, mw)
    app = server.streamable_http_app(
        stateless_http=True,
        json_response=True,
        custom_starlette_routes=[Mount("/mcp/files", app=storage.app)],
    )
    seen: list[dict] = []
    dep = App(
        {"name": "caller", "version": "1"},
        "files",
        generated(*tools),
        {
            "files": {
                "endpoint": ENDPOINT,
                "http_client": lambda: httpx2.AsyncClient(
                    transport=httpx2.ASGITransport(app=recording(app, seen))
                ),
            }
        },
    )
    return app, dep, seen


@asynchronous
async def test_union_draft7_and_allof_file_schemas(tmp_path):
    union_tool = {
        "name": "tag",
        "inputSchema": {
            "type": "object",
            "properties": {
                "labels": {
                    "anyOf": [
                        {"type": "object", "additionalProperties": file_input_schema()},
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
                "doc": {"allOf": [file_input_schema(), {"required": ["digest"]}]},
            },
        },
    }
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
    mixed_tool = {
        "name": "process",
        "inputSchema": {
            "type": "object",
            "properties": {
                "options": {"type": "object", "default": {"items": []}},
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
    received: list[tuple[str, dict, bytes | None]] = []

    async def on_call(ctx, params):
        args = params.arguments or {}
        content = None
        for key in ("doc", "image", "attachment"):
            if key in args:
                content = await ReceivedFile(args[key]).read()
        if "labels" in args:
            for val in args["labels"].values():
                if isinstance(val, dict) and "id" in val:
                    await ReceivedFile(val).read()
        if args.get("pair"):
            content = await ReceivedFile(args["pair"][0]).read()
        received.append((params.name, args, content))
        return CallToolResult(content=[TextContent(type="text", text="ok")])

    app, dep, seen = _file_app(
        tmp_path,
        union_tool,
        draft7_tool,
        mixed_tool,
        unsigned_or_signed,
        on_call=on_call,
    )
    async with app.router.lifespan_context(app):
        # Metadata map branch passes through FileServer; file map + allOf digest both succeed.
        await dep.tools.tag(labels={"region": {"name": "North"}})
        await dep.tools.tag(
            labels={"attach": File(b"hello", name="a.txt")},
            doc=File(b"report", name="r.txt"),
        )
        # Client narrows viable alternatives by accept before deciding whether to compute a digest.
        await dep.tools.put_doc(
            doc=File(b"hi", name="note.txt", mime_type="text/plain")
        )
        await dep.tools.put_doc(doc=File(b"png", name="pic.png", mime_type="image/png"))

        async with httpx2.AsyncClient(transport=httpx2.ASGITransport(app=app)) as raw:
            for tool_name, arguments, want_err in [
                ("tag", {"doc": text_file(data=b"report")}, True),
                ("upload_pair", {"pair": [text_file(data=b"abc")]}, False),
                (
                    "upload_pair",
                    {
                        "image": text_file(
                            data=b"hi", name="note.txt", mimeType="text/plain"
                        )
                    },
                    True,
                ),
                (
                    "upload_pair",
                    {
                        "image": text_file(
                            data=b"hi", name="photo.jpg", mimeType="image/jpeg"
                        )
                    },
                    True,
                ),
                (
                    "upload_pair",
                    {
                        "image": text_file(
                            data=b"png", name="photo.png", mimeType="image/png"
                        )
                    },
                    False,
                ),
                ("process", {"payload": [{"title": "Report"}]}, False),
                (
                    "process",
                    {
                        "attachment": text_file(
                            data=b"hi", name="note.txt", mimeType="text/plain"
                        )
                    },
                    False,
                ),
                (
                    "process",
                    {
                        "attachment": text_file(
                            data=b"hi", name="photo.jpg", mimeType="image/jpeg"
                        )
                    },
                    True,
                ),
            ]:
                reply = (
                    await rpc(
                        raw, "tools/call", {"name": tool_name, "arguments": arguments}
                    )
                ).json()
                assert bool(reply["result"].get("isError")) is want_err, (
                    tool_name,
                    arguments,
                )

    assert received[0] == ("tag", {"labels": {"region": {"name": "North"}}}, None)
    assert received[1][2] == b"report"
    calls = tool_calls(seen)
    assert calls[1]["params"]["arguments"]["doc"]["digest"] == digest(b"report")
    assert "digest" not in calls[2]["params"]["arguments"]["doc"]
    assert calls[3]["params"]["arguments"]["doc"]["digest"] == digest(b"png")


@asynchronous
async def test_file_call_defers_discovery_auth_challenges_and_preserves_bound_continuations(
    tmp_path,
):
    elicited: list[str] = []
    authorized = False
    received_data: list[str | None] = []

    async def gate(ctx, call_next):
        if ctx.method == "server/discover" and not authorized:
            raise MCPError(code=1002, message="Let caller act as you")
        return await call_next(ctx)

    async def call_tool(ctx, params):
        if not params.input_responses:
            return InputRequiredResult(
                input_requests={
                    "allow": ElicitRequest(
                        params=ElicitRequestURLParams(
                            mode="url",
                            message="Let caller act as you",
                            url="https://console.example/delegations",
                            elicitation_id="allow-1",
                        )
                    )
                },
            )
        received_data.append((params.arguments or {}).get("file", {}).get("data"))
        return CallToolResult(content=[TextContent(type="text", text="done")])

    # Stateless auth challenge (no request_state): deferred discovery encodes inline bytes after approval.
    server = Server("gated", on_call_tool=call_tool)
    server.extensions[EXTENSION] = {"maxInlineBytes": 1024}
    server.middleware.insert(0, gate)
    inline_app = server.streamable_http_app(stateless_http=True, json_response=True)

    async def approve(params):
        nonlocal authorized
        if isinstance(params, ElicitRequestURLParams):
            elicited.append(params.url)
        authorized = True
        return ElicitResult(action="accept", content={})

    async with inline_app.router.lifespan_context(inline_app):
        res = await client(inline_app, []).call_tool(
            client(inline_app, []).Tools.save,
            {"elicit": approve},
            file=File(b"hello", name="a.txt"),
        )
        assert res.result_type == "complete"
        assert res.content[0].text == "done"

    assert elicited == ["https://console.example/delegations"]
    assert received_data == [base64.b64encode(b"hello").decode()]

    # Post-upload stateful continuation (request_state present): original file args stay unchanged.
    authorized = False
    app, ran = serve(tmp_path, middleware=gate)
    seen: list[dict] = []
    dep = client(app, seen)
    async with app.router.lifespan_context(app):
        res = await dep.call_tool(
            dep.Tools.save,
            {"elicit": approve},
            file=File(b"hello", name="a.txt"),
            note="ask",
        )
        assert res.result_type == "complete"
        assert res.content[0].text == "ok"

    assert (tmp_path / "saved" / "a.txt").read_bytes() == b"hello"
    assert ran == ["save", "save"]
    assert all(
        "data" not in call["params"]["arguments"]["file"] for call in tool_calls(seen)
    )
