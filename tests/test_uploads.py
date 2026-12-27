"""https://github.com/modelcontextprotocol/experimental-ext-file-uploads/blob/main/specification/draft/file-uploads.md#uploads"""

import json
import logging
import tempfile
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from email import message_from_bytes
from typing import Annotated

import httpx2
import pytest
from generated import index
from helpers import (
    IDENTITY,
    asynchronous,
    mcp_request,
    middleware_app,
    served,
    tool_def,
)
from mcp.shared.exceptions import MCPError
from starlette.applications import Starlette
from starlette.responses import RedirectResponse, Response
from starlette.routing import Route

from holon._client import Link
from holon._files import repeatable
from holon._uploads import Rejected, Transfers, parse_target
from holon.app import Accept, App, File, MaxSize, ToolCallError, ToolError, ask
from holon.testing import accept, connect

EXTENSION = "io.modelcontextprotocol/files"
BIG = b"x" * (3 << 20)
Table = Annotated[File, Accept(".csv"), MaxSize(8 << 20)]
BASE = File(BIG, name="base.csv")


class Bucket:
    def __init__(self, *, form=False):
        self.form, self.origin = form, ""
        self.requests, self.issued, self.kept, self.used = [], [], {}, set()
        self.answers = []

    async def _write(self, request):
        body = await request.body()
        self.requests.append((request, body))
        if self.answers:
            return self.answers.pop(0)
        self.kept[request.path_params.get("key") or "posted"] = body
        return Response(status_code=201)

    @asynccontextmanager
    async def open(self):
        route = Route("/{key:path}", self._write, methods=["PUT", "POST"])
        async with served(Starlette(routes=[route]), lifespan="off") as origin:
            self.origin = origin
            yield self

    async def issue(self, key, file, expires_at):
        self.issued.append((key, file, expires_at))
        url = f"{self.origin}/{key}?sig=a%2Fb"
        if self.form:
            fields = [{"name": "policy", "value": "é"}]
            form = {"fields": fields, "fileField": "file"}
            return {"url": url, "method": "POST", "form": form}
        return {"url": url, "headers": {"Content-Type": file.mime_type}}

    async def find(self, key):
        return File(self.kept[key]) if key in self.kept else None

    async def consume(self, key, expires_at):
        new = key not in self.used
        self.used.add(key)
        return new


def importing(storage, **options):
    app = App("shop", version="1", description="A shop.", storage=storage)
    ran = []

    @app.fn.write(**options)
    async def load(table: Table, other: Table | None = None, share: float = 1.0) -> str:
        """Import tables."""
        files = [table, *([other] if other else [])]
        ran.append([(each.name, await each.read()) for each in files])
        return " ".join(str(each.size) for each in files)

    return app, load, ran


@asynchronous
async def test_a_large_file_is_uploaded_and_a_small_one_goes_in_the_call(caplog):
    caplog.set_level(logging.INFO)
    async with Bucket().open() as bucket:
        app, load, ran = importing(bucket)
        assert app.server.extensions == {
            EXTENSION: {"upload": {}, "maxInlineBytes": 1 << 20}
        }
        async with connect(app, file_origins=[bucket.origin]) as client:

            async def rows():
                yield BIG

            big = File(rows(), size=len(BIG), name="big é.csv")
            small = File(b"a,b", name="small.csv")
            assert await client.call(load, big, small) == f"{len(BIG)} 3"
    assert ran == [[("big é.csv", BIG), ("small.csv", b"a,b")]]
    [(request, _)] = bucket.requests
    [(key, issued, expires_at)] = bucket.issued
    assert request.method == "PUT"
    assert request.url.path == f"/{key}"
    assert request.scope["query_string"] == b"sig=a%2Fb"
    assert request.headers["content-type"] == "text/csv"
    assert request.headers["content-length"] == str(len(BIG))
    assert "transfer-encoding" not in request.headers
    assert (issued.name, issued.size) == ("big é.csv", len(BIG))
    assert (
        timedelta(minutes=14) < expires_at - datetime.now(UTC) <= timedelta(minutes=15)
    )
    assert "[target]" in caplog.text
    assert "sig=" not in caplog.text


@asynchronous
async def test_a_form_target_gets_its_fields_and_then_the_file():
    async with Bucket(form=True).open() as bucket:
        app, load, _ = importing(bucket)
        async with connect(app, file_origins=[bucket.origin]) as client:
            with pytest.raises(ToolCallError, match="did not arrive whole"):
                await client.call(load, File(BIG, name='a"\r\né.csv'))
    [(request, body)] = bucket.requests
    kind = request.headers["content-type"]
    assert request.headers["content-length"] == str(len(body))
    sent = message_from_bytes(f"Content-Type: {kind}\r\n\r\n".encode() + body)
    policy, file = sent.get_payload()
    assert policy.get_payload(decode=True) == "é".encode()
    assert policy["Content-Type"] is None
    assert file.get_payload(decode=True) == BIG
    assert file["Content-Type"] == "text/csv"
    assert 'name="file"; filename="a%22%0D%0Aé.csv"\r\n'.encode() in body


@asynchronous
async def test_a_question_comes_after_the_upload_and_the_function_runs_once():
    async with Bucket().open() as bucket:
        app, load, ran = importing(
            bucket, confirm=lambda table: ask(f"Import {table.name}?")
        )
        async with connect(app, file_origins=[bucket.origin]) as client:
            big = File(BIG, name="q3.csv")
            sure = client.confirm("Import q3.csv?")
            assert await sure.call(load, big) == str(len(BIG))
    assert len(ran) == len(bucket.requests) == 1
    assert len(bucket.used) == 2


def described(size=3 << 20, file_id="f", **changed):
    return {
        "id": file_id,
        "name": "q3.csv",
        "mimeType": "text/csv",
        "size": size,
        **changed,
    }


class Raw:
    def __init__(self, connected, capabilities=None):
        self._connected = connected
        settings = {"upload": {}} if capabilities is None else capabilities
        self._capabilities = {"extensions": {EXTENSION: settings}}

    async def __call__(self, arguments, state=None):
        params = {"name": "load", "arguments": arguments}
        if state is not None:
            params["requestState"] = state
        request = mcp_request("tools/call", params, capabilities=self._capabilities)
        async with self._connected._http() as http:
            response = await http.post("http://app.test/mcp", **request)
        text = response.text
        if response.headers["content-type"].startswith("text/event-stream"):
            [text] = [
                line[6:] for line in text.splitlines() if line.startswith("data: {")
            ]
        return json.loads(text)


@asynchronous
async def test_the_app_checks_a_file_before_it_asks_for_the_bytes():
    async with Bucket().open() as bucket:
        app, _, ran = importing(bucket)
        async with connect(app) as connected:
            call = Raw(connected)
            for arguments, reason in [
                ({"table": described(9 << 20)}, "the most taken"),
                ({"table": described(name="q3.pdf")}, "not of a type taken"),
                ({"table": described(digest=None)}, "digest"),
                ({"table": described(data=None)}, "data"),
                ({"table": described(), "share": "x"}, "share"),
                ({"table": described(), "other": described()}, "share an id"),
                (
                    {"table": described(), "other": described(3, data="YSxi")},
                    "share an id",
                ),
                (
                    {"table": described(3 << 19, data="eHh4" * (1 << 19))},
                    "over 1048576 bytes",
                ),
            ]:
                result = (await call(arguments))["result"]
                assert result["isError"], arguments
                assert reason in result["content"][0]["text"]
            refused = await Raw(connected, {})({"table": described()})
            assert refused["error"]["code"] == -32021
            assert refused["error"]["data"] == {
                "requiredCapabilities": {"extensions": {EXTENSION: {"upload": {}}}}
            }
            empty = (await call({"table": described(0)}))["result"]
            assert empty["structuredContent"] == {"result": "0"}
    assert bucket.issued == []
    assert ran == [[("q3.csv", b"")]]


@asynchronous
async def test_the_app_runs_a_call_once_and_only_with_the_bytes_it_was_told_of(
    monkeypatch,
):
    async with Bucket().open() as bucket:
        app, _, ran = importing(bucket)
        async with connect(app) as connected:
            call = Raw(connected)
            arguments = {"table": described(), "share": 1}
            asked = (await call(arguments))["result"]
            assert asked["resultType"] == "input_required"
            assert "inputRequests" not in asked
            [target] = asked["_meta"][EXTENSION]["uploads"]
            assert target["fileId"] == "f"
            assert target["credentials"] == "omit"
            state, key = asked["requestState"], bucket.issued[0][0]

            for kept in (None, BIG[:-1]):
                if kept is not None:
                    bucket.kept[key] = kept
                early = (await call(arguments, state))["result"]
                assert early["isError"]
                assert "did not arrive whole" in early["content"][0]["text"]

            bucket.kept[key] = BIG
            for changed in ({"share": 2}, {"table": described(file_id="g")}):
                bad = await call({**arguments, **changed}, state)
                assert bad["error"]["code"] == -32602
            stranger = Raw(connected.as_({"subject": "eve"}))
            assert (await stranger(arguments, state))["error"]["code"] == -32602
            assert ran == []

            done = await call({**arguments, "share": 1.0}, state)
            assert done["result"]["structuredContent"] == {"result": str(len(BIG))}
            assert (await call(arguments, state))["error"]["code"] == -32602
            assert len(ran) == 1

            late = (await call(arguments))["result"]["requestState"]
            now = datetime.now(UTC).timestamp()
            monkeypatch.setattr("time.time", lambda: now + 1801)
            assert (await call(arguments, late))["error"]["code"] == -32602
    assert len(ran) == 1


@asynchronous
async def test_a_function_safe_to_repeat_runs_again():
    async with Bucket().open() as bucket:
        app, _, ran = importing(bucket, idempotent=True)
        async with connect(app) as connected:
            call, arguments = Raw(connected), {"table": described()}
            state = (await call(arguments))["result"]["requestState"]
            bucket.kept[bucket.issued[0][0]] = BIG
            for _ in range(2):
                assert not (await call(arguments, state))["result"].get("isError")
    assert len(ran) == 2
    assert bucket.used == set()


@asynccontextmanager
async def asking(respond, *, file_origins=None, headers=None, at="/mcp", **client):
    calls = []

    async def answer(ctx, call_next):
        if ctx.method != "tools/call":
            return await call_next(ctx)
        calls.append(dict(ctx.params))
        return respond(len(calls) - 1)

    table = {"type": "object", "x-mcp-file": {}, "properties": {}}
    app = middleware_app("shop", answer, extensions={EXTENSION: {"upload": {}}})
    paths = []

    async def under(request):
        paths.append((request, await request.body()))
        return Response(status_code=204)

    app.router.routes.append(Route("/mcp/{key:path}", under, methods=["PUT"]))

    async def moved(request):
        return RedirectResponse(f"/mcp?{request.url.query}", 307)

    app.router.routes.append(Route("/old", moved, methods=["POST"]))
    async with served(app) as origin:
        binding = {
            "endpoint": f"{origin}{at}?tenant=a%2Fb",
            "http_client": lambda: httpx2.AsyncClient(headers=headers, **client),
        }
        if file_origins is not None:
            binding["file_origins"] = file_origins
        apps = index(
            Link(IDENTITY, {"shop": binding}),
            {"shop": [tool_def("load", {"table": table})]},
        )
        yield apps.shop.load, calls, paths, origin


def request_for(*targets, **changed):
    return {
        "resultType": "input_required",
        "requestState": "s",
        "_meta": {EXTENSION: {"uploads": [*targets]}},
        **changed,
    }


DONE = {"resultType": "complete", "content": []}


@asynchronous
async def test_the_retry_repeats_the_call_with_the_state_alone():
    async with Bucket().open() as bucket:
        target = {
            "fileId": "file-1",
            "url": f"{bucket.origin}/k",
            "path": None,
            "credentials": "omit",
            "_meta": {"any": "thing"},
        }
        replies = [request_for(target, inputRequests=None), DONE]
        async with asking(replies.__getitem__, file_origins=[bucket.origin]) as (
            load,
            calls,
            _,
            _,
        ):
            await load(table=File(b"hi", name="a.txt"))
    first, retry = calls
    assert "data" not in first["arguments"]["table"]
    assert first["arguments"] == retry["arguments"]
    assert "requestState" not in first
    assert retry["requestState"] == "s"
    assert bucket.kept == {"k": b"hi"}
    assert "content-type" not in bucket.requests[0][0].headers


@asynchronous
async def test_nothing_is_retried_unless_every_file_arrived():
    async with Bucket().open() as bucket:
        good = {
            "fileId": "file-1",
            "url": f"{bucket.origin}/k",
            "credentials": "omit",
        }
        post = {**good, "method": "POST"}
        expired = {**good, "expiresAt": "2020-01-01T00:00:00Z"}
        fail, moved = Response(status_code=503), RedirectResponse(f"{bucket.origin}/z")
        for reply, answers, sent, reason in [
            (request_for(good, good), [], 0, "exactly once"),
            (request_for(), [], 0, "exactly once"),
            (request_for({**good, "fileId": "file-2"}), [], 0, "exactly once"),
            (request_for(good, inputRequests={}), [], 0, "MCP does not allow"),
            (request_for({**good, "size": 2}), [], 0, "target 1 was rejected"),
            (request_for(expired), [], 0, "expired"),
            (request_for(good), [fail] * 3, 3, "HTTP 503"),
            (request_for(post), [fail], 1, "HTTP 503"),
            (request_for(good), [Response(status_code=403)], 1, "HTTP 403"),
            (request_for(good), [moved], 1, "HTTP 307"),
        ]:
            bucket.requests, bucket.answers = [], [*answers]
            async with asking(lambda _, r=reply: r, file_origins=[bucket.origin]) as (
                load,
                calls,
                _,
                _,
            ):
                with pytest.raises(ToolError, match=f"did not run: .*{reason}") as told:
                    await load(table=File(b"hi"))
            assert bucket.origin not in str(told.value)
            assert len(calls) == 1, reason
            assert len(bucket.requests) == sent, reason


@asynchronous
async def test_a_put_that_failed_is_sent_again():
    async with Bucket().open() as bucket:
        target = {
            "fileId": "file-1",
            "url": f"{bucket.origin}/k",
            "credentials": "omit",
        }
        replies = [request_for(target), DONE]
        bucket.answers = [Response(status_code=503)]
        async with asking(replies.__getitem__, file_origins=[bucket.origin]) as (
            load,
            calls,
            _,
            _,
        ):
            await load(table=File(b"hi"))
        assert len(calls) == len(bucket.requests) == 2


@asynchronous
async def test_a_call_that_fails_after_its_upload_may_have_run():
    def broken(_):
        raise MCPError(code=-32602, message="Invalid or expired requestState")

    async with Bucket().open() as bucket:
        target = {
            "fileId": "file-1",
            "url": f"{bucket.origin}/k",
            "credentials": "omit",
        }
        for second in (broken, lambda _: request_for(target)):
            bucket.requests = []
            async with asking(
                lambda n, s=second: request_for(target) if n == 0 else s(n),
                file_origins=[bucket.origin],
            ) as (load, calls, _, _):
                with pytest.raises(ToolError, match="shop.load may have run"):
                    await load(table=File(b"hi"))
            assert len(calls) == 2
            assert len(bucket.requests) == 1


@asynchronous
async def test_a_path_is_under_the_apps_address_and_gets_credentials_only_if_asked():
    secret = {"Authorization": "Bearer t", "Cookie": "a=b", "X-Api-Key": "x"}
    for credentials, seen in [("omit", False), ("include", True)]:
        target = {"fileId": "file-1", "path": "/up/1", "credentials": credentials}
        replies = [request_for(target), DONE]
        async with asking(replies.__getitem__, headers=secret) as (
            load,
            _,
            paths,
            _,
        ):
            await load(table=File(b"hi"))
        [(request, body)] = paths
        assert body == b"hi"
        assert request.url.path == "/mcp/up/1"
        assert request.scope["query_string"] == b"tenant=a%2Fb"
        sent = [name for name in secret if name.lower() in request.headers]
        assert sent == (["Authorization"] if seen else [])


@pytest.mark.parametrize(
    "changed",
    [
        {"url": None},
        {"path": "/a"},
        {"url": "ftp://x.org/a"},
        {"url": "https://u:p@x.org/a"},
        {"url": "/a"},
        {"url": None, "path": "/a/../b"},
        {"url": None, "path": "/a%2e"},
        {"url": None, "path": "/a/"},
        {"url": None, "path": "a"},
        {"credentials": None},
        {"credentials": "same-origin"},
        {"method": "PATCH"},
        {"other": 1},
        {"expiresAt": "2026-11-04T18:30:00"},
        {"expiresAt": "2026-11-04"},
        {"expiresAt": "2026-99-04T18:30:00Z"},
        {"headers": {"Cookie": "a"}},
        {"headers": {"authorization": "a"}},
        {"headers": {"Sec-Fetch": "a"}},
        {"headers": {"X-HTTP-Method-Override": "get, trace"}},
        {"headers": {"a b": "c"}},
        {"headers": {"a": "b\r\nc: d"}},
        {"headers": {"a": "b", "A": "c"}},
        {"headers": {"a": None}},
        {"headers": {"X-Forwarded-Host": "a"}, "credentials": "include"},
        {"headers": {"Forwarded": "a"}, "url": None, "path": "/a"},
        {"form": {"fields": [], "fileField": "f"}},
        {"method": "POST", "form": {"fields": [], "fileField": ""}},
        {"method": "POST", "form": {"fields": [], "fileField": "f", "x": 1}},
        {
            "method": "POST",
            "form": {"fields": [{"name": "f", "value": ""}], "fileField": "f"},
        },
        {
            "method": "POST",
            "form": {"fields": [{"name": "a", "value": "\n"}], "fileField": "f"},
        },
        {
            "method": "POST",
            "headers": {"Content-Type": "a/b"},
            "form": {"fields": [], "fileField": "f"},
        },
    ],
)
def test_a_target_that_breaks_a_rule_is_rejected(changed):
    target = {"fileId": "f", "url": "https://x.org/a", "credentials": "omit"}
    parse_target({**target, "headers": {"X-Forwarded-For": "a"}, "method": None})
    with pytest.raises(Rejected):
        parse_target({**target, **changed})


@asynchronous
async def test_a_file_goes_only_to_public_addresses_and_allowed_origins():
    def sender(origins=None, endpoint="https://app.example/mcp"):
        url = httpx2.URL(endpoint)
        return Transfers("shop.load", url, None, httpx2.AsyncClient, origins)

    async def refused(transfers, **target):
        raw = {"fileId": "f", "credentials": "omit", **target}
        with pytest.raises(ToolError, match="did not run") as told:
            await transfers.send([raw], {"f": (File(b"hi"), None)})
        return str(told.value)

    for host in ("127.0.0.1", "10.0.0.1", "169.254.169.254", "[::1]"):
        assert "address" in await refused(sender(), url=f"https://{host}/a")
    for host in ("[::ffff:10.0.0.1]", "[64:ff9b::a00:1]", "224.0.0.1"):
        assert "address" in await refused(sender(), url=f"https://{host}/a")
    assert "not https" in await refused(sender(), url="http://x.org/a")
    assert "file_origins" in await refused(sender([]), url="https://x.org/a")
    away = {"url": "https://x.org/a", "credentials": "include"}
    assert "another origin" in await refused(sender(), **away)
    plain = sender(endpoint="http://app.example/mcp")
    assert "http address" in await refused(plain, path="/a")
    lan = sender(["http://10.0.0.1"])
    assert "address" in await refused(lan, url="http://10.0.0.1/a")


@asynchronous
async def test_a_question_that_comes_before_the_upload_is_still_answered():
    async with Bucket().open() as bucket:
        target = {
            "fileId": "file-1",
            "url": f"{bucket.origin}/k",
            "credentials": "omit",
        }
        asked = {
            "sure": {
                "method": "elicitation/create",
                "params": {
                    "mode": "form",
                    "message": "Sure?",
                    "requestedSchema": {"type": "object", "properties": {}},
                },
            }
        }
        question = {
            "resultType": "input_required",
            "inputRequests": asked,
            "requestState": "q",
        }
        replies = [question, request_for(target), DONE]
        async with asking(replies.__getitem__, file_origins=[bucket.origin]) as (
            load,
            calls,
            _,
            _,
        ):
            peer = load._peer
            options = replace(peer.link._options, elicit=accept)
            peer = replace(peer, link=replace(peer.link, _options=options))
            await peer.call_tool("load", {"table": File(b"hi")})
    assert ["inputResponses" in call for call in calls] == [False, True, False]
    assert [call.get("requestState") for call in calls] == [None, "q", "s"]


@asynchronous
async def test_a_path_is_under_the_address_that_answered():
    target = {"fileId": "file-1", "path": "/up/1", "credentials": "omit"}
    replies = [request_for(target), DONE]
    async with asking(replies.__getitem__, at="/old", max_redirects=1) as (
        load,
        _,
        paths,
        _,
    ):
        await load(table=File(b"hi"))
    assert [request.url.path for request, _ in paths] == ["/mcp/up/1"]


@asynchronous
async def test_a_caller_whom_the_question_refuses_gets_no_url():
    def confirm(table):
        raise ToolError(f"You cannot import {table.name}.")

    async with Bucket().open() as bucket:
        app, _, ran = importing(bucket, confirm=confirm)
        async with connect(app) as connected:
            refused = (await Raw(connected)({"table": described()}))["result"]
    assert refused["isError"]
    assert refused["content"][0]["text"] == "You cannot import q3.csv."
    assert bucket.issued == ran == []


@asynchronous
async def test_storage_changes_neither_defaults_nor_numbers():
    async with Bucket().open() as bucket:
        app, seen = App("shop", version="1", description="d", storage=bucket), []

        @app.fn.write
        async def load(table: Table, scale: float, base: Table = BASE) -> int:
            """Import a table onto another."""
            seen.append(str(scale))
            return table.size + base.size

        @app.fn.read
        def scaled(by: float) -> str:
            """Say a number."""
            return str(by)

        async with connect(app, file_origins=[bucket.origin]) as client:
            for size in (3, len(BIG)):
                small = File(b"x" * size, name="q3.csv")
                assert await client.call(load, small, -0.0) == size + len(BIG)
            assert await client.call(scaled, -0.0) == "-0.0"
    assert seen == ["-0.0", "-0.0"]


@asynchronous
async def test_a_state_that_expires_while_the_storage_answers_runs_nothing(monkeypatch):
    async with Bucket().open() as bucket:
        app, _, ran = importing(bucket)
        async with connect(app) as connected:
            call, arguments = Raw(connected), {"table": described()}
            state = (await call(arguments))["result"]["requestState"]
            bucket.kept[bucket.issued[0][0]] = BIG
            now = datetime.now(UTC).timestamp()

            async def slow(key, expires_at):
                monkeypatch.setattr("time.time", lambda: now + 1801)
                return True

            async def down(key):
                raise OSError("down")

            with monkeypatch.context() as patched:
                patched.setattr(bucket, "find", down)
                result = (await call(arguments, state))["result"]
                assert result["isError"]
                assert "could not be asked" in result["content"][0]["text"]
            monkeypatch.setattr(bucket, "consume", slow)
            assert (await call(arguments, state))["error"]["code"] == -32602
    assert ran == []


@asynchronous
async def test_a_success_before_the_whole_file_is_sent_does_not_count():
    sent = []

    class Early(httpx2.AsyncBaseTransport):
        async def handle_async_request(self, request):
            body = aiter(request.stream)
            sent.append(await anext(body))
            if len(sent) == 2:
                sent.extend([chunk async for chunk in body])
            return httpx2.Response(204)

    url = httpx2.URL("https://app.example/mcp")
    target = {"fileId": "f", "path": "/a", "credentials": "omit"}
    transfers = Transfers(
        "shop.load", url, None, lambda: httpx2.AsyncClient(transport=Early()), None
    )
    await transfers.send([target], {"f": (File(b"hi"), None)})
    assert b"".join(sent) == b"hi"


@asynchronous
@pytest.mark.parametrize("once", [False, True])
async def test_a_watched_file_keeps_its_first_contents_and_is_read_in_parts(
    tmp_path, once
):
    path = tmp_path / "big.csv"
    path.write_bytes(BIG)

    async def chunks():
        yield BIG

    file = File(chunks(), size=len(BIG)) if once else File(path)
    kept = repeatable({"table": file})["table"]
    for _ in range(2):
        parts = [chunk async for chunk in kept.stream()]
        assert len(parts) > 1
        assert b"".join(parts) == BIG
        path.unlink(missing_ok=True)


@asynchronous
async def test_a_watched_file_that_fails_partway_leaves_no_copy(monkeypatch):
    opened = []
    spooled = tempfile.SpooledTemporaryFile

    def opening(**settings):
        opened.append(spooled(**settings))
        return opened[-1]

    monkeypatch.setattr(tempfile, "SpooledTemporaryFile", opening)

    class Source:
        failing = True

        async def __aiter__(self):
            yield BIG
            if self.failing:
                self.failing = False
                raise TimeoutError
            yield b"end"

    kept = repeatable({"f": File(Source(), size=len(BIG) + 3)})["f"]
    with pytest.raises(TimeoutError):
        await kept.read()
    assert [copy.closed for copy in opened] == [True]
    assert await kept.read() == BIG + b"end"
    assert [copy.closed for copy in opened] == [True, False]


@asynchronous
async def test_a_file_that_changes_before_it_is_sent_fails_the_call(tmp_path):
    path = tmp_path / "a.csv"
    path.write_bytes(b"old")

    def changing(_):
        path.write_bytes(b"new")
        return request_for(target)

    async with Bucket().open() as bucket:
        target = {
            "fileId": "file-1",
            "url": f"{bucket.origin}/k",
            "credentials": "omit",
        }
        async with asking(changing, file_origins=[bucket.origin]) as (
            load,
            calls,
            _,
            _,
        ):
            with pytest.raises(ToolError, match="did not run: .*changed while"):
                await load(table=File(path))
    assert len(calls) == 1
