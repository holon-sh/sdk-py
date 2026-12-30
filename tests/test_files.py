"""Files in the arguments and results of functions, sent inline."""

import asyncio
import base64
import hashlib
import os
import socket
from contextlib import asynccontextmanager, suppress
from dataclasses import InitVar
from typing import Annotated
from urllib.parse import quote

import pytest
from helpers import asynchronous, peer_apps, served, tool_def
from mcp import Client
from mcp.client.extension import advertise
from mcp.client.sse import sse_client
from mcp.shared.exceptions import MCPError
from mcp.types import (
    AudioContent,
    BlobResourceContents,
    CallToolResult,
    EmbeddedResource,
    ImageContent,
    InputRequiredResult,
    TextResourceContents,
)
from pydantic import BaseModel, Discriminator, Field, RootModel, Tag
from pydantic.dataclasses import dataclass

from holon._files import downloads
from holon.app import Accept, App, CallError, File, FnError, MaxSize, ask
from holon.serve import App as Served
from holon.serve import _asgi
from holon.testing import accept, connect

EXTENSION = "io.modelcontextprotocol/files"
Csv = Annotated[File, Accept("text/csv", ".csv"), MaxSize(16)]
Scan = Annotated[File, MaxSize(2**19)]
LAST = File(b"-")


class Report(BaseModel):
    table: Csv
    scans: tuple[Scan, Scan]


class Folder(BaseModel):
    table: Csv
    inside: "Folder | None" = None


class Note(BaseModel):
    text: str
    about: dict[str, str | int] = {}


def shop():
    return App("shop", version="1", description="A shop.")


async def chunks(*sent):
    for chunk in sent:
        yield chunk


def sha256_b64url(raw: bytes) -> str:
    return base64.urlsafe_b64encode(hashlib.sha256(raw).digest()).decode().rstrip("=")


def entry(raw=b"a,b", file_id="f", **changed):
    sent = {"id": file_id, "name": "q3.csv", "mimeType": "text/csv", "size": len(raw)}
    return {**sent, "data": base64.b64encode(raw).decode(), **changed}


def without(name):
    return {key: value for key, value in entry().items() if key != name}


@asynchronous
async def test_a_function_takes_files_and_returns_one(tmp_path):
    app = shop()

    @app.fn.read
    async def combine(report: Report, cover: Scan | None = None) -> File:
        """Combine a report's files."""
        parts = [report.table, *report.scans, *([cover] if cover else [])]
        read = b"|".join([await part.read() for part in parts])
        names = " ".join(part.name or "-" for part in parts)
        return File(read, name=f"{names} é 1.csv")

    (tmp_path / "scan.png").write_bytes(b"png")
    async with connect(app) as client:
        made = await client.call(
            combine,
            Report(
                table=File(b"a,b", name="q3.csv"),
                scans=(File(tmp_path / "scan.png"), File(b"")),
            ),
            cover=File(chunks(b"co", b"ver"), size=5),
        )

    assert (made.name, made.mime_type, made.size) == (
        "q3.csv scan.png - - é 1.csv",
        "text/csv",
        14,
    )
    assert await made.read() == b"a,b|png||cover"


@asynchronous
async def test_a_file_is_saved_whole_or_not_at_all(tmp_path):
    async def overflowing():
        yield b"abc"
        raise AssertionError("read past its size")

    path = tmp_path / "orders.csv"
    for source, size in [(chunks(b"abc"), 4), (overflowing(), 2)]:
        with pytest.raises(ValueError, match=f"than its size, {size}"):
            await File(source, size=size).save(path)
        assert os.listdir(tmp_path) == []

    await File(b"abc").save(path)
    with pytest.raises(FileExistsError):
        await File(b"xyz").save(path)
    assert path.read_bytes() == b"abc"


@asynchronous
async def test_a_file_is_refused_before_its_caller_is_asked_anything():
    app = shop()

    @app.fn.write(confirm=lambda table, more: ask(f"Import {table.name}?"))
    async def load(
        table: Csv,
        more: Annotated[dict[str, Csv], Field(max_length=2)] | dict[str, Note],
    ) -> None:
        """Import a table."""

    full = entry(b"x" * 16)
    three = {each: {**full, "id": each} for each in "abc"}
    assert app.server.extensions == {EXTENSION: {"maxInlineBytes": 3 * 16}}
    async with connect(app) as client:
        bad_tables = (
            without("data"),
            without("id"),
            entry(data=None),
            entry(data=None, size=0),
            entry(data="YSxi!"),
            entry(size=4),
            entry(b"x" * 17),
            entry(name="q3.pdf", mimeType="application/pdf"),
            entry(name=None),
            entry(digest=None),
            entry(digest={"algorithm": "sha-256"}),
            entry(digest={"algorithm": "md5", "value": "kAFQmDzST7DWlj99KOF_cg"}),
        )
        for arguments in [
            *({"table": bad, "more": {}} for bad in bad_tables),
            {"table": entry(), "more": {"a": entry()}},
            {"table": full, "more": three},
        ]:
            refused = await client.tools.call("load", arguments)
            assert refused.is_error, arguments
            assert refused.content[0].text.startswith("Invalid arguments"), arguments

        for arguments in [
            {"table": entry(mimeType="application/octet-stream"), "more": {}},
            {"table": entry(name="q3", mimeType="text/csv; charset=utf-8"), "more": {}},
            {"table": without("data") | {"size": 0}, "more": {}},
            {"table": full, "more": {k: three[k] for k in "ab"}},
            {"table": entry(), "more": {"a": {"text": "Late."}}},
            {
                "table": entry(),
                "more": {"a": {"text": "Late.", "about": without("data")}},
            },
        ]:
            asked = await client.tools.call("load", arguments)
            assert isinstance(asked, InputRequiredResult), arguments
            [question] = asked.input_requests.values()
            assert question.params.message.startswith("Import q3")


@asynchronous
async def test_a_question_can_name_a_file_and_only_the_function_can_read_it():
    app, seen = shop(), []

    @dataclass
    class Batch:
        table: InitVar[Csv]

        def __post_init__(self, table: File) -> None:
            self.first, self.whole = table, self

    async def peek(cover, batch, last):
        seen.append(batch.first.name)
        return ask(f"Import {await batch.first.read()}?")

    @app.fn.write(
        confirm=lambda cover, batch, last=LAST: ask(
            f"Merge {batch.first.name}, {batch.first.size} bytes?"
        )
    )
    async def merge(cover: Csv, batch: Batch, last: Csv = LAST) -> str:
        """Merge tables."""
        return b"".join([await p.read() for p in (cover, batch.first, last)]).decode()

    @app.fn.write(confirm=peek)
    async def pry(cover: Csv, batch: Batch, last: Csv = LAST) -> None:
        """Merge tables."""

    async with connect(app) as client:
        sent = {"cover": entry(), "batch": {"table": entry(file_id="g")}}
        sure = client.confirm("Merge q3.csv, 3 bytes?")
        assert (await sure.tools.call("merge", sent)).structured_content == {
            "result": "a,ba,b-"
        }
        with pytest.raises(MCPError, match="pry failed"):
            await client.tools.call("pry", sent)
        assert seen == ["q3.csv"]
        shared = await client.tools.call("merge", {**sent, "batch": {"table": entry()}})
        assert shared.is_error
        assert shared.content[0].text.startswith("Invalid arguments")


@asynchronous
async def test_a_returned_file_is_embedded_whatever_its_size():
    app, size = shop(), 9 * 2**20

    @app.fn.read
    async def export(size: int, name: str | None = None) -> File:
        """Export orders."""
        return File(b"x" * size, name=name, mime_type="text/csv")

    assert app.server.extensions == {}
    async with connect(app) as client:
        for name, uri in [("é 1?.csv", "%C3%A9%201%3F.csv"), (None, "file")]:
            result = await client.tools.call("export", {"size": size, "name": name})
            [text, embedded] = result.content
            assert text.text == f"{name or 'file'} (text/csv, {size} bytes)"
            assert embedded.resource.uri == f"file:///{uri}"
            assert embedded.resource.mime_type == "text/csv"
            assert result.structured_content is None


@asynchronous
async def test_a_returned_raster_image_is_sent_as_image_content():
    app = shop()

    @app.fn.read
    def render(mime: str, name: str | None = None) -> File:
        """Render an image."""
        return File(b"\x89PNG", name=name, mime_type=mime)

    async with connect(app) as client:
        for mime, expected_mime in [
            ("image/png", "image/png"),
            ("IMAGE/JPEG", "image/jpeg"),
            ("image/gif", "image/gif"),
            ("image/webp", "image/webp"),
        ]:
            named = await client.tools.call(
                "render", {"mime": mime, "name": "shot.png"}
            )
            [text, image] = named.content
            assert text.text == f"shot.png ({expected_mime}, 4 bytes)"
            assert isinstance(image, ImageContent)
            assert image.mime_type == expected_mime
            assert base64.b64decode(image.data) == b"\x89PNG"
            assert image.meta == {"sh.holon/name": "shot.png"}

            got = await client.call(render, mime=mime, name="shot.png")
            assert (got.name, got.mime_type, await got.read()) == (
                "shot.png",
                expected_mime,
                b"\x89PNG",
            )

        unnamed = await client.tools.call("render", {"mime": "image/png"})
        [text, image] = unnamed.content
        assert text.text == "file (image/png, 4 bytes)"
        assert isinstance(image, ImageContent)
        assert image.meta is None
        got_unnamed = await client.call(render, mime="image/png")
        assert (got_unnamed.name, got_unnamed.mime_type, await got_unnamed.read()) == (
            None,
            "image/png",
            b"\x89PNG",
        )

        for non_vision in ("image/svg+xml", "image/png; custom=1"):
            result = await client.tools.call(
                "render", {"mime": non_vision, "name": "diagram.svg"}
            )
            [_, embedded] = result.content
            assert isinstance(embedded, EmbeddedResource)
            assert embedded.resource.mime_type == non_vision


@asynchronous
async def test_a_received_file_has_no_folder_in_its_name():
    app = shop()

    @app.fn.read
    async def named(table: Scan) -> str:
        """Name a table."""
        return str(table.name)

    cases = [
        ("../../q3.csv", "q3.csv"),
        ("..\\..\\q3.csv", "q3.csv"),
        ("//share/q3.csv", "q3.csv"),
        ("C:D:q3.csv", "q3.csv"),
        ("a/C:..", None),
        ("a/.", None),
        ("a/", None),
        ("9:30 ..é.csv", "9:30 ..é.csv"),
    ]
    async with Client(app.server, extensions=[advertise(EXTENSION)]) as client:
        for sent, name in cases:
            arg = {"id": "t", "name": sent, "mimeType": "text/csv", "size": 0}
            result = await client.call_tool("named", {"table": arg})
            assert result.content[0].text == str(name)
            uri = f"file:///{quote(sent, safe='')}"
            blob = BlobResourceContents(uri=uri, blob="")
            embedded = EmbeddedResource(type="resource", resource=blob)
            assert downloads(CallToolResult(content=[embedded]))[0].name == name


@asynchronous
async def test_the_files_of_another_server_are_read_as_it_wrote_them():
    held = [
        EmbeddedResource(
            type="resource",
            resource=BlobResourceContents(
                uri="https://x.org/dl/q3%20a.csv?sig=a/b#c", blob="YSxi\n"
            ),
        ),
        EmbeddedResource(
            type="resource",
            resource=TextResourceContents(
                uri="note://hello.md", text="é", mime_type="text/markdown"
            ),
        ),
        EmbeddedResource(
            type="resource",
            resource=TextResourceContents(uri="note://hello", text=""),
        ),
        ImageContent(type="image", data="iVBORw==\n", mime_type="image/png"),
        ImageContent(
            type="image",
            data="iVBORw==",
            mime_type="image/webp",
            _meta={"sh.holon/name": "../../shot.webp"},
        ),
        ImageContent(
            type="image",
            data="",
            mime_type="image/gif",
            _meta={"sh.holon/name": 123},
        ),
        AudioContent(
            type="audio",
            data="SUQz",
            mime_type="audio/mpeg",
            _meta={"sh.holon/name": "clip.mp3"},
        ),
    ]
    found = downloads(CallToolResult(content=held))
    assert [(each.name, each.mime_type, await each.read()) for each in found] == [
        ("q3 a.csv", "text/csv", b"a,b"),
        ("hello.md", "text/markdown", "é".encode()),
        ("hello", "text/plain", b""),
        (None, "image/png", b"\x89PNG"),
        ("shot.webp", "image/webp", b"\x89PNG"),
        (None, "image/gif", b""),
        ("clip.mp3", "audio/mpeg", b"ID3"),
    ]
    bad = BlobResourceContents(uri="file:///q3.csv", blob="YSxi!")
    with pytest.raises(ValueError, match="base64"):
        downloads(
            CallToolResult(content=[EmbeddedResource(type="resource", resource=bad)])
        )
    with pytest.raises(ValueError, match="base64"):
        downloads(
            CallToolResult(
                content=[
                    ImageContent(type="image", data="YSxi!", mime_type="image/png")
                ]
            )
        )


@asynccontextmanager
async def running(run):
    with socket.create_server(("127.0.0.1", 0)) as free:
        port = free.getsockname()[1]
    task = asyncio.create_task(run(port=port))
    while not task.done():
        with suppress(OSError):
            _, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.close()
            break
        await asyncio.sleep(0.01)
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task


@asynchronous
async def test_an_app_takes_the_most_file_bytes_one_call_can_carry_however_it_is_served():
    app = shop()

    @app.fn.read
    async def measure(
        reports: Annotated[list[Report], Field(max_length=2)],
        covers: Annotated[list[Scan] | dict[str, Scan], Field(max_length=2)],
        note: str,
    ) -> int:
        """Measure some reports and their covers."""
        files = [*covers, *(each for r in reports for each in (r.table, *r.scans))]
        return sum(file.size for file in files) + len(note)

    @app.fn.write
    async def load(table: Csv) -> None:
        """Import a table."""

    def scans(of):
        return [entry(b"x" * 2**19, f"{of} {side}") for side in ("front", "back")]

    most, note = 2 * (16 + 2 * 2**19) + 2 * 2**19, "x" * (4 * 2**20 - 4096)
    arguments = {
        "reports": [{"table": entry(b"x" * 16, k), "scans": scans(k)} for k in "ab"],
        "covers": scans("cover"),
        "note": note,
    }
    server = app.server
    for serving, transport in [
        (served(_asgi(Served(server))), "{}/mcp".format),
        (running(server.run_streamable_http_async), "{}/mcp".format),
        (running(server.run_sse_async), lambda origin: sse_client(f"{origin}/sse")),
    ]:
        async with serving as origin, Client(transport(origin)) as client:
            offered = client.server_capabilities.extensions
            measured = await client.call_tool("measure", arguments)
        assert offered == {EXTENSION: {"maxInlineBytes": most}}
        assert measured.structured_content == {"result": most + len(note)}


def test_a_body_limit_is_kept_as_set_or_refused_if_the_files_alone_reach_it():
    app = shop()

    @app.fn.write
    async def load(table: Annotated[File, MaxSize(100_000)]) -> None:
        """Import a table."""

    for serve in (app.server.streamable_http_app, app.server.sse_app):
        with pytest.raises(ValueError, match="is 133336 bytes, .* take 133336 "):
            serve(max_request_body_size=133_336)

    app.server.streamable_http_app(max_request_body_size=1_000_000)
    assert app.server.session_manager.max_request_body_size == 1_000_000


@asynchronous
async def test_only_a_client_with_the_extension_is_shown_what_takes_a_file():
    class Sender(BaseModel):
        note: Note
        asked: "list[Sender]" = []

    class Sheet(BaseModel):
        table: Csv

    class Draft(BaseModel):
        note: Note
        sheet: Sheet

    app, blank = shop(), File(b"")

    @app.fn.write
    async def load(table: Csv) -> None:
        """Import a table."""

    @app.fn.write(title="Give feedback")
    async def feedback(
        sender: Sender,
        shot: Csv = blank,
        cover: Csv | None = None,
        pages: Annotated[tuple[Csv, ...], Field(max_length=2)] = (),
        draft: Draft | None = None,
        rating: int = 5,
    ) -> None:
        """Say what to improve."""

    @app.fn.read
    async def export(like: Sheet | None = None) -> File:
        """Export orders."""
        return blank

    async def listed(*extensions):
        async with Client(app.server, extensions=extensions) as client:
            assert client.server_capabilities.extensions == {
                EXTENSION: {"maxInlineBytes": 5 * 16}
            }
            return {tool.name: tool for tool in (await client.list_tools()).tools}

    plain, shown = await listed(), await listed(advertise(EXTENSION))
    assert [*plain] == ["feedback", "export"]
    assert [*shown] == ["load", "feedback", "export"]
    whole = shown["feedback"].input_schema
    assert whole["properties"].keys() >= {"shot", "cover", "pages", "draft"}
    schema = {
        **whole,
        "properties": {k: whole["properties"][k] for k in ("sender", "rating")},
        "$defs": {k: whole["$defs"][k] for k in ("Sender", "Note")},
    }
    assert plain["feedback"] == shown["feedback"].model_copy(
        update={"input_schema": schema}
    )
    assert plain["export"].input_schema == {
        "type": "object",
        "additionalProperties": False,
        "properties": {},
    }
    async with connect(app) as client:
        assert [tool.name for tool in await client.tools.list()] == [*shown]
    assert shown["export"].output_schema is None
    assert shown["load"].input_schema["properties"]["table"]["x-mcp-file"] == {
        "accept": ["text/csv", ".csv"],
        "maxSize": 16,
    }


LETTERS = Annotated[str, Field(pattern="^[a-z]+$")]
EITHER = Annotated[
    Annotated[Csv, Tag("one")] | Annotated[list[Csv], Tag("many")], Discriminator(str)
]


def blocking(table: Csv) -> str:
    """Import a table."""


def nested() -> list[File]:
    """Export tables."""


def taking(hint):
    async def load(tables) -> str:
        """Import tables."""

    load.__annotations__["tables"] = hint
    return load


@pytest.mark.parametrize(
    ("function", "message"),
    [
        (blocking, "blocking: write async def"),
        (nested, "nested: a File is returned only by itself"),
        (taking(Annotated[list[File], MaxSize(16)]), "MaxSize goes on File itself"),
        (taking(Annotated[File, Accept(".csv")] | None), "largest size of a File"),
        (taking(EITHER), "how many files a list or dict holds"),
        (taking(dict[LETTERS, Csv]), "how many files a list or dict holds"),
        (taking(Folder), "a type that holds itself"),
    ],
)
def test_a_function_that_cannot_carry_its_files_is_refused(function, message):
    with pytest.raises(TypeError, match=message):
        shop().fn.write(function)


def peer(received, *, settings=None, approved=True):
    """The apps of a project that calls another server, whose one tool takes a file."""
    table = {
        "type": "object",
        "x-mcp-file": {},
        "properties": {"id": {"type": "string"}},
    }
    save = tool_def("save", {"table": table})

    async def answer(ctx, call_next):
        nonlocal approved
        if ctx.method == "server/discover" and not approved:
            raise MCPError(code=1002, message="Allow it?")
        if ctx.method != "tools/call":
            return await call_next(ctx)
        received.append(ctx.params["arguments"])
        if approved:
            return {"resultType": "complete", "content": []}
        approved = True
        url = "https://console.example/allow"
        params = {"mode": "url", "message": "Allow it?", "url": url}
        asked = {"allow": {"method": "elicitation/create", "params": params}}
        return {"resultType": "input_required", "inputRequests": asked}

    extensions = None if settings is None else {EXTENSION: settings}
    return peer_apps("reports", answer, [save], extensions=extensions)


class Scans(RootModel[list[File]]):
    def __iter__(self):
        return iter(self.root)


@dataclass(slots=True)
class Memo:
    scans: Scans


@asynchronous
async def test_a_file_is_sent_wherever_the_arguments_hold_one():
    received = []
    text = File(b"hi", name="note.txt")
    note = {
        "id": "file-1",
        "name": "note.txt",
        "mimeType": "text/plain",
        "size": 2,
        "digest": {"algorithm": "sha-256", "value": sha256_b64url(b"hi")},
        "data": "aGk=",
    }
    empty = {
        "id": "file-2",
        "mimeType": "application/octet-stream",
        "size": 0,
        "digest": {"algorithm": "sha-256", "value": sha256_b64url(b"")},
    }

    async with peer(received, settings={"maxInlineBytes": 6}) as apps:
        save, memo = apps.reports.save, Memo(Scans([text]))
        for given, expected in [
            (text, note),
            ({"id": ["a"], "scan": text}, {"id": ["a"], "scan": note}),
            ((each for each in [text]), [note]),
            (memo, {"scans": [note]}),
            (
                save.prepare(table=memo),
                {"app": "reports", "name": "save"}
                | {"arguments": {"table": {"scans": [note]}}},
            ),
            ([text, File(b"")], [note, empty]),
        ]:
            await save(table=given)
            assert received.pop() == {"table": expected}
        await apps.reports.tasks.start(save.prepare(table=text))
        assert received.pop() == {"table": note}


@asynchronous
async def test_a_call_whose_file_cannot_be_sent_does_not_run():
    for settings, reason in [
        (None, "does not accept file arguments"),
        ({"upload": {}}, "over 0 bytes"),
        ({"maxInlineBytes": 1}, "over 1 bytes"),
    ]:
        received = []
        async with peer(received, settings=settings) as apps:
            with pytest.raises(FnError, match=f"reports.save did not run: .*{reason}"):
                await apps.reports.save(table=File(b"hi"))
        assert received == []


@asynchronous
async def test_a_file_is_sent_once_the_approval_its_discovery_needs_is_given():
    received, limits = [], {"maxInlineBytes": 9}
    async with peer(received, settings=limits, approved=False) as apps:
        await apps.using(elicit=accept).reports.save(table=File(b"hi"))
    assert ["data" in each["table"] for each in received] == [False, True]

    async with peer(received, settings=limits, approved=False) as apps:
        with pytest.raises(CallError, match="Allow it?.*console.example") as asked:
            await apps.reports.save(table=File(b"hi"))
    assert isinstance(asked.value.result, InputRequiredResult)
