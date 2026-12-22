import asyncio
import json
from functools import partial

import httpx2
import pytest
from generated import generated
from helpers import asynchronous, holon_context, mcp_request, serve, served
from mcp.server import MCPServer, Server
from mcp.server.streamable_http_manager import StreamableHTTPSessionManager
from mcp.shared.exceptions import MCPError
from mcp.shared.subscriptions import SUBSCRIPTION_ID_META_KEY
from mcp.types import INTERNAL_ERROR, INVALID_PARAMS, ErrorData
from pydantic import BaseModel
from starlette.applications import Starlette
from starlette.routing import Mount

from holon.client import App as Dependency
from holon.ext.events import Events, EventType
from holon.serve import App, _asgi

IDENTITY = {"name": "watcher", "version": "1"}


class Board(BaseModel):
    board: str


class Change(BaseModel):
    board: str
    text: str


EVENTS = generated(
    *(
        {
            "name": name,
            "inputSchema": Board.model_json_schema(),
            "outputSchema": Change.model_json_schema(),
        }
        for name in ["board.changed", "board.locked"]
    )
)


def declare(events=None, **hooks) -> tuple[Events, EventType[dict[str, str], Change]]:
    events = events or Events()
    return events, events.event(
        "board.changed",
        input_schema=Board.model_json_schema(),
        payload_schema=Change.model_json_schema(),
        **hooks,
    )


# What is said is its own event id.
def say(changed, board, text, to=None):
    changed.emit(Change(board=board, text=text), event_id=text, subscription_id=to)


async def take(changes, count):
    return [(await anext(changes)).event_id for _ in range(count)]


@pytest.fixture(autouse=True)
def inside_holon(monkeypatch):
    monkeypatch.setenv("HOLON_PLATFORM", "1")


def mounted(events):
    return _asgi(App(MCPServer("boards", extensions=[events], middleware=[events])))


def client(origin, user=None, path="/mcp"):
    binding = {"endpoint": f"{origin}{path}"}
    if user:
        token = holon_context(
            principal={"iss": "https://id.example", "sub": user, "client_id": "c"}
        )
        headers = {"x-holon-context": token}
        binding["http_client"] = lambda: httpx2.AsyncClient(headers=headers)
    boards = Dependency(IDENTITY, "boards", generated(), EVENTS, {"boards": binding})
    return boards.ext.events


async def call(http, origin, method, params):
    return (await http.post(f"{origin}/mcp", **mcp_request(method, params))).json()


def changed_on(board, cursor=None):
    params = {"name": "board.changed", "arguments": {"board": board}}
    return params if cursor is None else {**params, "cursor": cursor}


@pytest.mark.parametrize("delivery", ["push", "poll"])
@asynchronous
async def test_a_subscription_hears_what_its_arguments_match_as_shaped_across_a_dropped_connection(
    delivery,
):
    events, changed = declare(
        match=lambda context, event, arguments: event.data.board == arguments["board"],
        transform=lambda context, event, arguments: {
            "board": event.data.board,
            "text": event.data.text.upper(),
        },
    )
    port, stop = await serve(mounted(events))
    async with client(f"http://127.0.0.1:{port}").subscribe(
        EVENTS.board_changed, delivery=delivery
    )(board="b1") as changes:
        say(changed, "b2", "elsewhere")
        say(changed, "b1", "one")
        assert (await anext(changes)).data == {"board": "b1", "text": "ONE"}
        await stop()
        say(changed, "b1", "two")
        port, stop = await serve(mounted(events), port)
        assert await take(changes, 1) == ["two"]
    await stop()


@pytest.mark.parametrize("user", ["ann", None])
@asynchronous
async def test_targeted_events_follow_shared_identity_but_isolate_anonymous_readers(
    user,
):
    subscribed = asyncio.Queue()
    events, changed = declare(
        on_subscribe=lambda context, arguments, id: subscribed.put_nowait(id)
    )
    async with served(mounted(events)) as origin:
        reader = client(origin, user=user)
        async with reader.subscribe(EVENTS.board_changed)(board="b1", n=1) as first:
            subscription_id = await subscribed.get()
            async with reader.subscribe(EVENTS.board_changed)(
                n=1, board="b1"
            ) as second:
                say(changed, "b1", "private", to=subscription_id)
                say(changed, "b1", "public")
                assert await take(first, 2) == ["private", "public"]
                for expected in ["private", "public"] if user else ["public"]:
                    assert (await anext(second)).event_id == expected


@asynchronous
async def test_an_event_whose_data_breaks_the_listed_schema_ends_the_subscription():
    events, changed = declare()
    async with (
        served(mounted(events)) as origin,
        client(origin).subscribe(EVENTS.board_changed)(board="b1") as changes,
    ):
        changed.emit({"board": "b1"})
        with pytest.raises(ValueError):
            await anext(changes)


@asynchronous
async def test_a_cursor_from_before_a_restart_is_a_gap():
    events, changed = declare()
    restarted, gaps = declare()[1].cursor(), []
    async with served(mounted(events)) as origin:
        for delivery in ["push", "poll"]:
            async with client(origin, user="ann").subscribe(
                EVENTS.board_changed,
                delivery=delivery,
                cursor=restarted,
                on_gap=partial(gaps.append, delivery),
            )(board=delivery) as changes:
                say(changed, delivery, "hello")
                assert await take(changes, 1) == ["hello"]
    assert gaps == ["push", "poll"]


@asynchronous
async def test_a_subscription_the_app_ends_is_sent_what_was_emitted_to_it_unless_it_lost_access():
    ids = {}

    def on_subscribe(context, arguments, id):
        ids[arguments["board"]] = id

    events, changed = declare(on_subscribe=on_subscribe)
    async with served(mounted(events)) as origin:
        boards = client(origin, user="ann")
        async with (
            boards.subscribe(EVENTS.board_changed)(board="closed") as closed,
            boards.subscribe(EVENTS.board_changed)(board="revoked") as revoked,
            boards.subscribe(EVENTS.board_changed, delivery="poll")(
                board="polled"
            ) as polled,
        ):
            for board, id in ids.items():
                say(changed, board, f"last words to {board}", to=id)
            changed.terminate(ids["closed"], ErrorData(code=-32000, message="Closed"))
            changed.terminate(ids["revoked"])
            changed.terminate(ids["polled"])
            for board in ids:
                say(changed, board, "too late")
            assert await take(closed, 1) == ["last words to closed"]
            for changes, code in [
                (closed, -32000),
                (revoked, -32024),
                (polled, -32024),
            ]:
                with pytest.raises(MCPError) as ended:
                    await anext(changes)
                assert ended.value.error.code == code


@asynchronous
async def test_the_messages_on_the_wire_are_the_sketchs():
    def shaped(context, event, arguments):
        if event.data.text == "bad":
            raise ValueError("cannot be shaped")
        return event.data

    events, changed = declare(
        transform=shaped,
        on_subscribe=lambda context, arguments, id: say(changed, "b1", "welcome"),
    )
    events.event(
        "board.locked",
        input_schema=Board.model_json_schema(),
        payload_schema=Change.model_json_schema(),
        delivery=["poll"],
        authorize=lambda context, arguments: arguments["board"] != "secret",
    )
    async with (
        served(mounted(events)) as origin,
        httpx2.AsyncClient(timeout=10) as http,
    ):
        # A poll from null has no events, and a cursor from before its setup's welcome.
        now = (await call(http, origin, "events/poll", changed_on("b1")))["result"]
        assert (now["events"], now["truncated"], now["hasMore"]) == (
            [],
            False,
            False,
        )
        for text in ["one", "bad", "two", "three"]:
            say(changed, "b1", text)
        page = await call(
            http,
            origin,
            "events/poll",
            {**changed_on("b1", now["cursor"]), "maxEvents": 2},
        )
        [welcome, one] = page["result"]["events"]
        assert (welcome["eventId"], one["eventId"], page["result"]["hasMore"]) == (
            "welcome",
            "one",
            True,
        )
        rest = await call(
            http, origin, "events/poll", changed_on("b1", page["result"]["cursor"])
        )
        assert [event["eventId"] for event in rest["result"]["events"]] == [
            "two",
            "three",
        ]

        for method, params, code in [
            ("events/poll", {"name": "board.moved"}, -32023),
            ("events/poll", {"name": "board.changed", "arguments": {}}, INVALID_PARAMS),
            ("events/poll", changed_on("b1", 1), INVALID_PARAMS),
            (
                "events/poll",
                {"name": "board.locked", "arguments": {"board": "secret"}},
                -32024,
            ),
        ]:
            assert (await call(http, origin, method, params))["error"]["code"] == code
        with pytest.raises(MCPError) as refused:
            async with client(origin).subscribe(EVENTS.board_locked, delivery="push")(
                board="b1"
            ):
                pass
        assert refused.value.error.code == -32026

        url, opened = f"{origin}/mcp", changed.cursor()
        async with http.stream(
            "POST", url, **mcp_request("events/stream", changed_on("b1"), id=7)
        ) as stream:
            frames = (
                json.loads(frame.data) async for frame in httpx2.EventSource(stream)
            )
            active = await anext(frames)
            assert (active["params"]["cursor"], active["params"]["truncated"]) == (
                opened,
                False,
            )
            assert (await anext(frames))["params"]["eventId"] == "welcome"
            say(changed, "b1", "bad")
            say(changed, "b1", "four")
            error = await anext(frames)
            assert (error["method"], error["params"]["error"]["code"]) == (
                "notifications/events/error",
                INTERNAL_ERROR,
            )
            event = (await anext(frames))["params"]
            expected = {
                "eventId": "four",
                "name": "board.changed",
                "data": {"board": "b1", "text": "four"},
                "cursor": changed.cursor(),
            }
            assert {key: event[key] for key in expected} == expected
            assert event["_meta"][SUBSCRIPTION_ID_META_KEY] == 7
            changed.terminate()
            terminated = await anext(frames)
            assert (terminated["method"], terminated["params"]["error"]["code"]) == (
                "notifications/events/terminated",
                -32024,
            )
            assert "result" in await anext(frames)


@asynchronous
async def test_a_low_level_server_serves_the_events():
    events, changed = declare()
    server = Server("boards")
    events.serve(server)
    manager = StreamableHTTPSessionManager(server, stateless=True)
    app = Starlette(
        routes=[Mount("/mcp", app=manager.handle_request)],
        lifespan=lambda app: manager.run(),
    )
    async with (
        served(app) as origin,
        client(origin, path="/mcp/").subscribe(EVENTS.board_changed)(
            board="b1"
        ) as changes,
    ):
        say(changed, "b1", "hello")
        assert await take(changes, 1) == ["hello"]
