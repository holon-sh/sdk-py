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
from helpers import ENDPOINT, asgi_binding, asynchronous, mcp_request, served
from mcp.server import MCPServer
from mcp.server.lowlevel import Server
from mcp.server.mcpserver import Context
from mcp.shared.exceptions import MCPError
from mcp.types import (
    INVALID_PARAMS,
    MISSING_REQUIRED_CLIENT_CAPABILITY,
    CallToolResult,
    ElicitRequest,
    ElicitRequestURLParams,
    ElicitResult,
    InputRequiredResult,
    ListToolsResult,
    TextContent,
    Tool,
)
from starlette import status
from starlette.responses import Response
from starlette.routing import Mount, Route, Router
from starlette.staticfiles import StaticFiles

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

IDENTITY = {"name": "caller", "version": "1"}


def digest(data):
    value = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).decode()
    return {"algorithm": "sha-256", "value": value.rstrip("=")}


class _TestStorage:
    """A Storage in one directory, which takes a PUT of each issued key and serves every file."""

    def __init__(self, root: Path) -> None:
        root.mkdir()
        self._root = root
        self._sizes: dict[str, int] = {}
        self._nonces: set[str] = set()
        put = Route("/{key}", self._put, methods=["PUT"])
        self.app = Router(routes=[put, Mount("/", StaticFiles(directory=root))])

    async def issue(self, key, size, mime_type, expires_at):
        self._sizes[key] = size
        return {"path": f"/files/{key}", "method": "PUT", "credentials": "omit"}

    async def confirm(self, key, size, expected):
        path = self._root / key
        if not path.is_file() or path.stat().st_size != size:
            return None
        if expected is not None and expected != digest(path.read_bytes())["value"]:
            return None
        return path

    async def consume(self, nonce, expires_at):
        fresh = nonce not in self._nonces
        self._nonces.add(nonce)
        return fresh

    async def publish(self, source, name, mime_type, expires_at):
        data = source if isinstance(source, bytes) else source.read_bytes()
        key = secrets.token_hex(8)
        (self._root / key).write_bytes(data)
        return {
            "path": f"/files/{key}",
            "name": name,
            "mimeType": mime_type,
            "size": len(data),
            "digest": digest(data),
            "credentials": "omit",
        }

    async def _put(self, request):
        key, body = request.path_params["key"], await request.body()
        if len(body) != self._sizes[key]:
            return Response(status_code=status.HTTP_400_BAD_REQUEST)
        (self._root / key).write_bytes(body)
        return Response(status_code=status.HTTP_201_CREATED)


def tool(name, **properties):
    return {
        "name": name,
        "inputSchema": {"type": "object", "properties": properties},
    }


CSV = b"a,b\n1,2\n"
SIGNED_TEXT = file_input_schema(accept=["text/plain"], digest=True)
TOOLS = [
    tool(
        "save",
        file=file_input_schema(max_size=4096),
        cover={"anyOf": [file_input_schema(), {"type": "null"}]},
        note={"type": "string"},
    ),
    {
        **tool("check", files={"type": "array", "items": SIGNED_TEXT}),
        "annotations": {"idempotentHint": True},
    },
    tool("export"),
]


def asking(state=None):
    """An answer that asks the caller to approve the call first."""
    params = ElicitRequestURLParams(
        message="Allow it?", url="https://console.example/allow", elicitation_id="a"
    )
    asked = {"allow": ElicitRequest(params=params)}
    return InputRequiredResult(input_requests=asked, request_state=state)


def entries(value):
    """Every file entry within ``value``."""
    if isinstance(value, dict) and "mimeType" in value:
        return [value]
    nested = value.values() if isinstance(value, dict) else value
    if not isinstance(value, dict | list):
        return []
    return [entry for each in nested for entry in entries(each)]


def serve(tmp_path, tools=TOOLS, *, middleware=None):
    """A server whose tools read, save and export files; returns (app, ran)."""
    storage = _TestStorage(tmp_path / "storage")
    files = FileServer(
        storage, tools={t["name"]: t for t in tools}.get, max_inline_bytes=16
    )
    ran = []
    (tmp_path / "saved").mkdir()

    async def list_tools(ctx, params):
        return ListToolsResult(tools=[Tool.model_validate(tool) for tool in tools])

    async def call_tool(ctx, params):
        ran.append(params.name)
        arguments = params.arguments or {}
        if params.name == "export":
            return await files.reply(ctx, CSV, name="report.csv", text="Exported.")
        if arguments.get("note") == "ask" and params.request_state != "asked":
            return asking("asked")
        for value in entries(arguments):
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


def client(app, seen, tools=TOOLS, **binding):
    bound = asgi_binding(
        recording(app, seen),
        headers={"Authorization": "Bearer mcp", "X-Holon-Context": "static"},
        cookies={"session": "secret"},
    )
    return App(IDENTITY, "files", generated(*tools), {"files": {**bound, **binding}})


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
        assert put["body"] == b"x" * 100
        # A path target goes through the binding's client, without its credentials.
        credentials = {"authorization", "cookie", "content-type", "x-holon-context"}
        assert not credentials & put["headers"].keys()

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
    assert ran == ["save"] * 3


@asynchronous
async def test_a_declared_file_reaches_its_tool_across_an_input_request(tmp_path):
    storage = _TestStorage(tmp_path / "storage")
    server, read = MCPServer("files"), []

    async def save(file: ReceivedFile, ctx: Context) -> str:
        if not ctx.input_responses:
            return asking("asked")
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
    """Where transfers land: records each method, serves ``served`` by name, and
    answers 503 for ``busy``."""

    async def transfer(request):
        attempts.append(request.method)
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
            (listed, {"path": "/files/ok", "fileId": "another"}),
            (listed, {"path": "/files/ok", "requestState": None}),  # on the result
        ]:
            replies.append(upload(**target))
            with pytest.raises(FileTransferError):
                await call(files)
        assert attempts == [] and len(tool_calls(seen)) == 11

        # A failed PUT is repeated a bounded number of times, a POST never; no retry.
        seen.clear()
        replies.append(upload(path="/files/busy"))
        with pytest.raises(FileTransferError):
            await call()
        replies.append(upload(path="/files/busy", method="POST", form=form))
        with pytest.raises(FileTransferError):
            await call()
        assert attempts.count("PUT") > 1 and attempts.count("POST") == 1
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

        # include keeps the credentials the client sends to the MCP address.
        seen.clear()
        replies.extend([upload(path="/files/ok", credentials="include"), done])
        await call()
        [put] = [e for e in seen if e["method"] == "PUT"]
        assert put["headers"]["authorization"] == "Bearer mcp"
        assert put["headers"]["x-holon-context"] == "static"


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
            ("save", {"file": text_file(data=good) | {"data": "!MDEyMzQ1Njc4OQ=="}}),
            ("save", {"file": text_file(data=good) | {"data": None}}),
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
async def test_only_a_download_with_credentials_says_whom_the_call_acts_for(
    monkeypatch,
):
    seen, bodies = [], {"public": CSV, "private": CSV}
    replies = [offer("public"), offer("private", credentials="include")]
    app = scripted(replies, sink([], bodies))

    async with (
        app.router.lifespan_context(app),
        served(recording(app, seen), lifespan="off") as origin,
    ):
        monkeypatch.setenv("FILES_MCP_URL", f"{origin}/mcp")
        files = App(IDENTITY, "files", generated(*TOOLS)).act_as("bob")
        for _ in bodies:
            [download] = downloads(await files.tools.export())
            assert await download.read() == CSV

    subjects = {e["path"]: e["headers"].get("x-holon-subject") for e in seen}
    assert subjects == {
        "/mcp": "bob",
        "/mcp/files/public": None,
        "/mcp/files/private": "bob",
    }


@asynchronous
async def test_a_nat64_address_is_dialed_as_it_resolved_unless_it_embeds_a_private_one(
    monkeypatch,
):
    dialed = []
    resolved = iter(["64:ff9b::808:808", "64:ff9b::7f00:1"])
    send = httpx2.AsyncClient.send

    async def resolve(*_, **__):
        address = (next(resolved), 0, 0, 0)
        return [(socket.AF_INET6, socket.SOCK_STREAM, 0, "", address)]

    async def network(self, request, **options):
        if request.headers["host"] != "storage.example":
            return await send(self, request, **options)
        dialed.append(request.url.host)
        return httpx2.Response(200, content=CSV, request=request)

    monkeypatch.setattr("anyio.getaddrinfo", resolve)
    monkeypatch.setattr(httpx2.AsyncClient, "send", network)
    app = scripted(
        [offer("", path=None, url="https://storage.example/f")] * 2, Router()
    )
    async with app.router.lifespan_context(app):
        files = client(app, []).tools
        [public], [private] = [downloads(await files.export()) for _ in range(2)]
        assert await public.read() == CSV
        with pytest.raises(FileTransferError):
            await private.read()
    assert dialed == ["64:ff9b::808:808"]


ANY = file_input_schema()
IMAGE, TEXT = (file_input_schema(accept=[kind]) for kind in ("image/*", "text/plain"))
PICTURE = {"allOf": [IMAGE, file_input_schema(accept=[".txt", ".png"])]}
TITLED = {
    "type": "object",
    "properties": {"title": {"type": "string"}},
    "required": ["title"],
}
SHAPES = {
    "signed": {"allOf": [ANY, {"required": ["digest"]}]},
    "picture": PICTURE,
    "picture_or_text": {"anyOf": [PICTURE, TEXT]},
    "text_or_signed_image": {
        "anyOf": [
            {"allOf": [TEXT, {"not": {"required": ["digest"]}}]},
            file_input_schema(accept=["image/*"], digest=True),
        ]
    },
    "wide": {"allOf": [{"minLength": 0} for _ in range(1000)] + [IMAGE]},
    "map": {
        "anyOf": [
            {"type": "object", "additionalProperties": ANY},
            {"type": "object", "additionalProperties": TITLED},
        ]
    },
    "tuple": {
        "anyOf": [
            {"type": "array", "prefixItems": [ANY]},
            {"type": "array", "prefixItems": [TITLED]},
        ]
    },
    "draft_7_tuple": {"anyOf": [{"type": "array", "items": [ANY]}, {"type": "null"}]},
}


@asynchronous
async def test_a_file_is_found_and_checked_wherever_the_schema_allows_one(tmp_path):
    tools = [tool(name, value=shape) for name, shape in SHAPES.items()]
    tools[-1]["inputSchema"]["$schema"] = "http://json-schema.org/draft-07/schema#"
    app, ran = serve(tmp_path, tools)
    seen = []
    files = client(app, seen, tools)
    text, png, jpeg = (
        text_file(data=b"hi", name=name, mimeType=kind)
        for name, kind in [
            ("note.txt", "text/plain"),
            ("photo.png", "image/png"),
            ("photo.jpg", "image/jpeg"),
        ]
    )

    async with (
        app.router.lifespan_context(app),
        httpx2.AsyncClient(transport=httpx2.ASGITransport(app=app)) as http,
    ):
        for name, value, accepted in [
            ("signed", text, False),
            ("picture", text, False),
            ("picture", jpeg, False),
            ("picture", png, True),
            ("picture_or_text", text, True),
            ("picture_or_text", jpeg, False),
            ("wide", text, False),
            ("wide", png, True),
            ("map", {"north": text}, True),
            ("map", {"north": {"title": "North"}}, True),
            ("tuple", [text], True),
            ("tuple", [{"title": "Report"}], True),
            ("draft_7_tuple", [text], True),
        ]:
            ran.clear()
            params = {"name": name, "arguments": {"value": value}}
            result = (await rpc(http, "tools/call", params)).json()["result"]
            refused = result.get("isError", False)
            assert (refused, ran) == (not accepted, [name] * accepted), (name, value)

        # The client hashes a file only when each alternative that takes it needs a digest.
        for name, value, hashed in [
            ("signed", File(b"hi", name="note.txt"), True),
            ("text_or_signed_image", File(b"hi", name="note.txt"), False),
            ("text_or_signed_image", File(b"hi", name="photo.png"), True),
            ("map", {"north": File(b"hi", name="note.txt")}, False),
        ]:
            result = await files.call_tool(getattr(files.Tools, name), value=value)
            assert not result.is_error
            [sent] = entries(tool_calls(seen)[-1]["params"]["arguments"])
            assert sent.get("digest") == (digest(b"hi") if hashed else None)


@pytest.mark.parametrize(
    "gated", [{"server/discover", "tools/call"}, {"server/discover"}]
)
@asynchronous
async def test_a_file_call_waits_for_an_approval_that_discovery_needs(tmp_path, gated):
    approved, asked, seen = False, [], []

    async def gate(ctx, call_next):
        if approved or ctx.method not in gated:
            return await call_next(ctx)
        if ctx.method == "server/discover":
            raise MCPError(code=1002, message="Allow it?")
        return asking()

    async def approve(params):
        nonlocal approved
        approved = True
        asked.append(params.url)
        return ElicitResult(action="accept", content={})

    app, _ = serve(tmp_path, middleware=gate)
    async with app.router.lifespan_context(app):
        await (
            client(app, seen)
            .using({"elicit": approve})
            .save(file=File(b"hello", name="a.txt"), note="ask")
        )

    assert asked[0] == "https://console.example/allow"
    assert (tmp_path / "saved/a.txt").read_bytes() == b"hello"
    # A call that was asked for approval before its upload can still go inline.
    [*_, last] = tool_calls(seen)
    assert ("data" in last["params"]["arguments"]["file"]) is ("tools/call" in gated)
