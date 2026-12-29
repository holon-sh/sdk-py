import asyncio
import contextlib
import functools
import importlib
import json
import re
import socket
import tempfile
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from functools import partial
from operator import attrgetter, methodcaller
from pathlib import Path
from types import SimpleNamespace
from typing import Annotated, Any, Literal

import httpx2
import pytest
from generated import index
from helpers import asynchronous, mcp_request, served, txn_token
from jsonschema import validate
from mcp import Client
from mcp.server.apps import APP_MIME_TYPE
from mcp.server.mcpserver import Context as McpContext
from mcp.server.mcpserver import Resolve
from mcp.shared.exceptions import MCPError
from mcp.types import (
    INTERNAL_ERROR,
    INVALID_PARAMS,
    MISSING_REQUIRED_CLIENT_CAPABILITY,
    ElicitationCapability,
    ElicitResult,
    InputRequiredResult,
    UrlElicitationCapability,
)
from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    PlainSerializer,
    RootModel,
    computed_field,
    model_serializer,
)
from typing_extensions import TypeAliasType, TypedDict

from holon._client import App as Dependency
from holon._client import Link
from holon.app import (
    App,
    Caller,
    InputRequired,
    Principal,
    RequestContext,
    TaskId,
    TaskState,
    ToolCallError,
    ToolError,
    ask,
    context,
    get_context,
)
from holon.serve import App as Served
from holon.serve import _asgi, load
from holon.testing import accept, connect, decline

ACTOR = {"sub": "bot"}
ADA = {"subject": "ada", "actor": ACTOR}
YES = ElicitResult(action="accept", content={})


class Text(TypedDict):
    value: str


class Item(BaseModel):
    name: str
    qty: int = 1


class Row(Item):
    password: str = "SECRET"


@dataclass(frozen=True)
class Stock:
    items: list[Item]
    at: AwareDatetime
    prices: dict[str, Decimal]


@dataclass(slots=True)
class Card:
    number: str
    cvc: Annotated[str, Field(exclude=True)]


@dataclass
class Wallet:
    cards: list[Card]


class Either(RootModel[int | str]):
    pass


class Order(TypedDict):
    order_id: Annotated[str, Field(alias="orderId")]


class Hidden(BaseModel):
    id: str
    secret: str = Field(exclude=True)


class Renamed(BaseModel):
    note: str = Field("none", serialization_alias="noteText")


class Numbered(BaseModel):
    id: Annotated[int, PlainSerializer(str)]


class Rounded(BaseModel):
    cents: Annotated[int, PlainSerializer(lambda cents: str(cents // 100))]


class Square(BaseModel):
    model_config = ConfigDict(extra="forbid")
    kind: Literal["square"] = "square"
    side: int

    @computed_field
    @property
    def area(self) -> int:
        return self.side**2


class Circle(BaseModel):
    kind: Literal["circle"] = "circle"
    radius: int


def offering(**options):
    return App(
        "com.example/orders",
        version="0.1.0",
        description="Orders",
        **options,
    )


def giving(annotation=str, value=None):
    def give():
        """Give a value."""
        return value

    give.__annotations__ = {"return": annotation}
    return give


def late():
    app = offering()
    assert app.server
    app.fn.read(giving())


def returning(annotation, value=None):
    app = offering()
    return app, app.fn.read(giving(annotation, value))


def taking(annotation):
    def take(it):
        """Take a value."""
        return "taken"

    take.__annotations__ = {"it": annotation, "return": str}
    return offering().fn.read(take)


@asynchronous
async def test_a_tool_says_what_its_function_takes_returns_and_does(tmp_path):
    app = offering(page=tmp_path)

    @app.fn.read(
        page=True,
        title="Look up",
        meta={"x-team": "sales", "ui": {"visibility": ["app"]}},
    )
    def look_up(name: Annotated[str, Field(description="Whose.")], item: Item) -> Item:
        """Look an item up."""
        return item

    @app.fn(destructive=False, idempotent=True)
    def rename(name: str) -> str:
        """Rename."""
        return name

    @app.fn(confirm=lambda: ask("Clear?"))
    def clear() -> None:
        """Clear."""

    listed = {tool.name: tool for tool in await app.server.list_tools()}
    described = {
        name: tool.annotations.model_dump(exclude_none=True)
        for name, tool in listed.items()
    }
    assert described == {
        "look_up": {"read_only_hint": True},
        "rename": {
            "read_only_hint": False,
            "destructive_hint": False,
            "idempotent_hint": True,
        },
        "clear": {"read_only_hint": False, "destructive_hint": True},
    }
    assert listed["rename"].meta is None
    assert listed["clear"].output_schema["properties"] == {"result": {"type": "null"}}
    shown = listed["look_up"]
    assert (shown.title, shown.description) == ("Look up", "Look an item up.")
    assert shown.meta["ui"] == {"resourceUri": "ui://page", "visibility": ["app"]}
    assert shown.meta["x-team"] == "sales"
    assert shown.input_schema["properties"] == {
        "name": {"type": "string", "description": "Whose."},
        "item": {"$ref": "#/$defs/Item"},
    }
    assert shown.input_schema["$defs"]["Item"]["additionalProperties"] is False
    assert shown.output_schema["required"] == ["name"]
    assert listed["clear"].input_schema == {
        "type": "object",
        "properties": {},
        "additionalProperties": False,
    }


@asynchronous
async def test_a_result_carries_only_what_the_return_type_declares():
    for annotation, value, content in [
        (Item, Row(name="lamp"), {"name": "lamp", "qty": 1}),
        (Item, SimpleNamespace(name="lamp", key="SECRET"), {"name": "lamp", "qty": 1}),
        (dict[str, JsonValue], {"any": [1, None]}, {"any": [1, None]}),
        (Order, {"order_id": "1"}, {"orderId": "1"}),
        (list[Item], [Row(name="lamp")], {"result": [{"name": "lamp", "qty": 1}]}),
        (Item | None, None, {"result": None}),
        (Card, Card("4242", "SECRET"), {"number": "4242"}),
        (Either, Either(3), {"result": 3}),
        (None, None, {"result": None}),
    ]:
        app, _ = returning(annotation, value)
        async with connect(app) as client:
            result = await client.tools.call("give")
        assert not result.is_error, result
        assert "SECRET" not in result.model_dump_json()
        assert result.structured_content == content
        [tool] = await app.server.list_tools()
        validate(content, tool.output_schema)
        shown = content.get("result", content)
        assert result.content[0].text == json.dumps(shown)
    app, _ = returning(Wallet, Wallet([{"number": "4242", "secret": "SECRET"}]))
    async with connect(app) as client:
        with pytest.raises(MCPError, match="give failed"):
            await client.tools.call("give")


@asynchronous
async def test_arguments_are_what_the_schema_says_or_refused():
    received = []
    app = offering()

    @app.fn
    def order(n: int, item: Item, wrap: Literal["none", "null"] = "none") -> str:
        """Order."""
        received.append((n, item, wrap))
        return "ordered"

    sent = {"n": 7, "item": {"name": "lamp"}}
    async with connect(app) as client:
        for wrong in [
            {"n": "SECRET"},
            {"n": True},
            {"item": {"name": "lamp", "qyt": 2}},
            {"extra": "SECRET"},
        ]:
            refused = await client.tools.call("order", {**sent, **wrong})
            assert refused.is_error, wrong
            said = refused.content[0].text
            assert said.startswith(f"Invalid arguments: {next(iter(wrong))}")
            assert not re.search("SECRET|orderArguments|https://", said)
        assert received == []
        for right in [
            {"n": 1.0000000000000001e18},
            {"item": '{"name": "lamp", "qty": 1.0}'},
            {"wrap": "null"},
        ]:
            assert not (await client.tools.call("order", {**sent, **right})).is_error
    lamp = Item(name="lamp")
    assert received == [
        (10**18 + 100, lamp, "none"),
        (7, lamp, "none"),
        (7, lamp, "null"),
    ]


class Warehouse:
    def find(self, sku: str) -> Text:
        """Find a product."""
        return {"value": f"found {sku}"}


@asynchronous
async def test_a_test_calls_a_function_with_its_own_types(monkeypatch):
    opened = []

    @contextlib.asynccontextmanager
    async def lifespan(app: App):
        opened.append(app)
        yield
        opened.append("closed")

    app = offering(lifespan=lifespan)
    find = app.fn.read(Warehouse().find)
    nothing = app.fn.read(giving(None))

    @app.fn.read
    def echo(stock: Stock, item: Item | None = None) -> Stock:
        """Echo."""
        assert item is None or item.model_fields_set == {"name"}
        return stock

    @app.fn.read
    def given(
        order: Order, shape: Annotated[Square | Circle, Field(discriminator="kind")]
    ) -> str:
        """Say what was sent."""
        return f"{order['order_id']} {shape}"

    @app.fn.read
    async def shadowing(fn: str, schema: str) -> Text:
        """Take arguments named like the SDK's own."""
        return {"value": fn + schema}

    @app.fn.read
    def tenant(
        ctx: McpContext[Any, Any],
        tenant: Annotated[str, Field(json_schema_extra={"x-mcp-header": "Tenant"})],
    ) -> str:
        """Read the header sent for an argument."""
        return ctx.headers["mcp-param-tenant"]

    def calling() -> str | None:
        caller = context().caller
        return caller.app if caller else None

    @app.fn.read
    def who(caller: Annotated[str | None, Resolve(calling)] = None) -> Text:
        """Say who calls."""
        person = context().principal.subject if context().principal else None
        return {"value": f"{person} {caller}"}

    stock = Stock(
        [Item(name="lamp", qty=2)],
        datetime.fromisoformat("2026-01-01T00:00:00Z"),
        {"lamp": Decimal("4.50")},
    )

    @app.server.resource("about://me")
    def about() -> str:
        return get_context().principal.subject

    async with connect(app, principal=ADA, caller=Caller("mail", "s1")) as ada:
        async with ada.client() as client:
            [read] = (await client.read_resource("about://me")).contents
        assert read.text == "ada"
        assert await ada.call(echo, stock, item=Item(name="lamp")) == stock
        shape = Circle(radius=3)
        assert await ada.call(given, {"order_id": "1"}, shape) == f"1 {shape}"
        assert await ada.call(shadowing, fn="a", schema="b") == {"value": "ab"}
        assert await ada.call(tenant, tenant="acme") == "acme"
        assert await ada.call(find, "A1") == {"value": "found A1"}
        assert await ada.call(nothing) is None
        with pytest.raises(ToolCallError, match="valid string"):
            await ada.call(find, 1)
        with pytest.raises(TypeError, match="this app declared"):
            await ada.call(returning(None)[1])
        for client, seen in [
            (ada, "ada mail"),
            (ada.as_({"subject": "eve"}), "eve mail"),
            (ada.as_(None, caller=None), "None None"),
        ]:
            assert await client.call(who) == {"value": seen}
        shop = offering()
        eve = ada.as_({"subject": "eve"})
        identity = {"name": "shop", "version": "1"}
        orders = Dependency(Link(identity, {"orders": eve.binding}), "orders")

        @shop.fn.read
        async def relay() -> Text:
            """Ask another app who calls it."""
            asked = await orders.tools.call("who")
            return asked.structured_content

        async with connect(shop, principal={"subject": "bob"}) as bob:
            assert await bob.call(relay) == {"value": "eve mail"}
        monkeypatch.setenv("PEER_MCP_URL", "http://127.0.0.1:1/mcp")
        with pytest.raises(RuntimeError, match="outside an active request"):
            await Dependency(Link(identity), "peer").tools.call("ping")
        with pytest.raises(ValueError, match="Holon names an app"):
            await ada.as_(None, caller=Caller("com.example/mail", "s1")).call(who)
    assert opened == [app, "closed"]


@asynchronous
async def test_a_test_is_told_when_a_result_does_not_read_back():
    app, numbered = returning(Numbered, Numbered(id=7))
    async with connect(app) as client:
        assert await client.call(numbered) == Numbered(id=7)
    for value in [
        Hidden(id="1", secret="s"),
        Renamed(note="late"),
        Rounded(cents=1299),
    ]:
        app, give = returning(type(value), value)
        async with connect(app) as client:
            with pytest.raises(TypeError, match="give sent .* does not read back"):
                await client.call(give)


class Untyped(BaseModel):
    anything: Any


class Empty(TypedDict):
    pass


class Open(BaseModel):
    model_config = ConfigDict(extra="allow")
    id: str


def undocumented() -> str:
    return ""


def untyped(it):
    """Untyped."""


def größe() -> str:
    """Size."""
    return ""


class Run(BaseModel):
    run_id: TaskId
    state: TaskState


def get_run(run_id: TaskId) -> Run | None:
    """Look at a run."""


def run() -> Run:
    """Run."""


def started(app, start=run, get=get_run):
    return app.task(get=app.fn.read(get))(app.fn.write(start))


def by_text(run_id: str) -> Run | None:
    """Look at a run by a plain id."""


def insisting(run: Run, name: str) -> None:
    """Answer with what nobody can decline."""


def approving(run: Run, approved: Literal[True]) -> None:
    """Approve, whatever the person says."""


class Aliased(Run):
    run_id: TaskId = Field(serialization_alias="runId")


class Undescribed(Run):
    @model_serializer
    def told(self) -> dict[str, str]:
        return {"run_id": self.run_id}


def running(job):
    def start() -> job:
        """Run."""

    def get(run_id: TaskId) -> job | None:
        """Look at a run."""

    return start, get


def constant(_):
    class _Run:
        state: TaskState = InputRequired("Ship it?")


def spread(*it: str) -> str:
    """Spread."""
    return ""


User = TypeAliasType("User", Annotated[str, Resolve(lambda: "ada")])


def colliding(schema: str, field_schema: str) -> str:
    """Take an argument whose name the SDK's model gives to another."""
    return schema


def kept(it: str) -> str:
    """Keep something."""
    return it


def feeding(it: Annotated[str, Resolve(offering().fn.read(giving()))]) -> str:
    """Take what a declared function gives."""
    return it


def loading(it: Annotated[str, Resolve(undocumented)]) -> str:
    """Load something before running."""
    return it


def defaulted(it: str = Field("", max_length=9)) -> str:
    """Take text that a Python call would not get the default of."""
    return it


def bad_header(
    it: Annotated[str, Field(json_schema_extra={"x-mcp-header": "Bad Name"})],
) -> str:
    """Send a header with a bad name."""
    return it


@pytest.mark.parametrize(
    ("declare", "message"),
    [
        (lambda app: app.fn.write(app.fn.read(giving())), "already declared"),
        (
            lambda app: (app.fn.read(giving()), app.fn.read(giving())),
            "another function",
        ),
        (lambda _: late(), "before using app.server"),
        (lambda app: app.fn.read(undocumented), "needs a docstring"),
        (lambda app: app.fn.read(untyped), "write the type of it, return"),
        (lambda app: app.fn.read(größe), "invalid characters"),
        *(
            (lambda app, name=name: declared(app.fn.read, name, list), f"{name}: every")
            for name in ("tools", "tasks", "resources", "events")
        ),
        (lambda app: app.fn.read(spread), "arguments by name"),
        (lambda app: app.fn.read(defaulted), "Annotated"),
        (lambda app: app.fn.read(colliding), "no two share"),
        (lambda _: taking(Annotated[str, Field(validation_alias="x")]), "no two share"),
        (lambda _: taking(User | None), "callers would send the value"),
        (lambda app: app.fn.read(bad_header), "x-mcp-header"),
        (lambda app: app.fn.read(feeding), "an ordinary function"),
        (lambda _: taking(dict), r"arguments.it\[key\]: says nothing"),
        (lambda _: taking(Item | Untyped), "Untyped.anything: says nothing"),
        (lambda _: taking(tuple[int, Any]), "arguments.it: says nothing"),
        (lambda _: taking(Empty), "no members named"),
        (lambda _: taking(Open), "never extra ones"),
        (lambda _: taking(datetime), "AwareDatetime"),
        (lambda _: taking(Principal | None), "Holon identity"),
        (lambda _: taking(RequestContext), "Holon identity"),
        (lambda _: taking(dict[str, Caller]), "Holon identity"),
        (lambda _: returning(Iterable[str]), "read too late"),
        (lambda _: returning(list), r"returns.result\[\]: says nothing"),
        (lambda _: returning(Untyped), "returns.anything: says nothing"),
        (lambda _: returning(dict[str, datetime]), "AwareDatetime"),
        (
            lambda app: app.fn.write(confirm=lambda: ask("?"))(loading),
            "takes no Resolve",
        ),
        (
            lambda app: app.fn.write(confirm=lambda other: ask("?"))(kept),
            "the function's own arguments",
        ),
        (
            lambda app: app.fn.write(confirm=lambda *it: ask("?"))(kept),
            "the function's own arguments",
        ),
        (lambda app: app.fn.write(confirm=True)(giving()), "confirm must be"),
        (lambda app: app.fn.read(page=True)(giving()), "has no page="),
        (lambda app: app.task(get=app.fn.read(get_run))(run), "that this app has"),
        (lambda app: started(app, get=by_text), "takes only a TaskId"),
        (lambda app: started(app, start=giving()), "return the same type"),
        (lambda app: started(app, *running(Aliased)), "return the same type"),
        (lambda app: started(app, *running(Undescribed)), "return the same type"),
        (lambda app: started(app).update(insisting), "when the person declines"),
        (lambda app: started(app).update(approving), "when the person declines"),
        (constant, "one and the same for every job"),
    ],
)
def test_a_function_that_cannot_be_offered_is_refused_where_it_is_declared(
    declare, message
):
    with pytest.raises(TypeError, match=message):
        declare(offering())


def test_a_question_says_something():
    for blank in [lambda: ask("  "), lambda: ask("?", typed=" ")]:
        with pytest.raises(ValueError, match="non-empty"):
            blank()


ORDERS = {
    "name": "com.example/orders",
    "version": "1.2.3",
    "description": "Customer orders",
    "title": "Orders",
    "websiteUrl": "https://orders.example",
}


def test_an_app_reads_its_metadata_from_server_json(tmp_path):
    def metadata(files, given="", entry="server.py"):
        root = Path(tempfile.mkdtemp(dir=tmp_path))
        (root / entry).parent.mkdir(parents=True, exist_ok=True)
        (root / entry).write_text(f"from holon.app import App\napp = App({given})\n")
        for name, content in files.items():
            text = content if isinstance(content, str) else json.dumps(content)
            (root / name).write_text(text)
        server = load(str(root / entry)).server
        return {
            "name": server.name,
            "version": server.version,
            "description": server.description,
            "title": server.title,
            "websiteUrl": server.website_url,
        }

    untitled = {"title": None, "websiteUrl": None}
    own = {"name": "com.example/own", "version": "9", "description": "Own"}
    for files, given, entry, expected in [
        ({"server.json": ORDERS}, "", "server.py", ORDERS),
        ({"server.json": ORDERS}, "", "src/orders/core.py", ORDERS),
        (
            {"server.json": ORDERS, "src/server.json": own},
            "",
            "src/server.py",
            {**own, **untitled},
        ),
        (
            {"server.json": ORDERS},
            "'com.example/own', version='9'",
            "server.py",
            {**ORDERS, "name": "com.example/own", "version": "9"},
        ),
        (
            {"server.json": {**ORDERS, "title": " ", "websiteUrl": 123}},
            "",
            "server.py",
            {**ORDERS, **untitled},
        ),
    ]:
        assert metadata(files, given, entry) == expected
    for files, given, entry, refusal in [
        ({}, "", "server.py", "name, version, description"),
        ({"server.json": {**ORDERS, "version": ""}}, "", "server.py", "empty version,"),
        ({"server.json": ORDERS}, "version=' '", "server.py", "empty version,"),
        ({"server.json": "{"}, "", "server.py", "not valid JSON"),
        ({"server.json": "[]"}, "", "server.py", "must contain a JSON object"),
    ]:
        with pytest.raises((TypeError, ValueError), match=refusal):
            metadata(files, given, entry)


def test_an_app_that_would_miss_a_function_is_refused(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(tmp_path)
    entry = tmp_path / "src" / "entry.py"
    entry.parent.mkdir()
    app = "from holon.app import App\napp = App('a', version='1', description='A')\n"
    find = "@app.fn.read\ndef find() -> str:\n    'Find.'\n    return ''\n"
    (tmp_path / "core.py").write_text(app)
    (tmp_path / "failing.py").write_text(f"from core import app\n{find}1 / 0\n")
    for _ in range(2):
        with pytest.raises(ZeroDivisionError):
            importlib.import_module("failing")
    (tmp_path / "finding.py").write_text(f"from src.entry import app\n{find}")
    entry.write_text(f"{app}import finding\n")
    with pytest.raises(TypeError, match="loaded as both _holon_entry and src.entry"):
        load(str(entry))


def declared(declare, name, body):
    def run() -> None:
        """Run."""
        body()

    run.__name__ = name
    return declare(run)


@asynchronous
async def test_a_function_calls_only_functions_of_its_own_effect_or_weaker(caplog):
    changed, left_behind, released = [], [], asyncio.Event()
    app = offering()
    reprice = declared(app.fn.write, "reprice", lambda: changed.append("price"))
    wipe = declared(app.fn.write, "wipe", lambda: changed.append("everything"))
    price_of = declared(app.fn.read, "price_of", list)
    peek = declared(
        app.fn.read, "peek", lambda: [each() for each in (price_of, reprice)]
    )

    def in_thread(function):
        @functools.wraps(function)
        async def called():
            await asyncio.to_thread(function)

        return called

    def after(first):
        return lambda function: functools.wraps(function)(
            lambda: (first(), function())[1]
        )

    @app.fn.write(destructive=False)
    @in_thread
    def restock() -> None:
        """Restock."""
        changed.append("stock")

    @app.fn.read
    @after(price_of)
    async def browse() -> None:
        """Start a write and return at once."""
        left_behind.append(asyncio.create_task(restock()))

    @app.fn.read
    @after(reprice)
    async def look() -> None:
        """Look, once a decorator has written."""

    @app.fn.read
    def lazily() -> list[None]:
        """Return before its work is done."""
        return (each() for each in [reprice])

    @app.fn.read
    def hide() -> None:
        """Hide a refusal."""
        with contextlib.suppress(RuntimeError):
            reprice()

    @app.fn.read
    async def watch() -> None:
        """Leave a task behind."""

        async def work():
            await released.wait()
            reprice()

        left_behind.append(asyncio.create_task(work()))

    @app.fn.read
    async def visit() -> None:
        """Call a read that leaves a task behind."""
        await watch()

    @app.fn.read
    async def wait() -> None:
        """Wait for what another read left behind."""
        await watch()
        released.set()
        await left_behind.pop()

    async def confirm():
        reprice()

    @app.fn.write(confirm=confirm)
    def remove() -> None:
        """Remove."""

    @app.fn.write(destructive=False, confirm=lambda: ask("Tidy?"))
    def tidy() -> None:
        """Tidy."""
        wipe()

    retire = declared(app.fn.write, "retire", remove)
    price_changed = "is declared read and called reprice, which may be destructive"
    rows = [
        (peek, f"peek {price_changed}"),
        (hide, f"hide {price_changed}"),
        (lazily, "lazily returns an iterator; return a list instead"),
        (declared(app.fn.write, "outer", peek), f"peek {price_changed}"),
        (wait, f"wait {price_changed}"),
        (remove, f"remove's confirm {price_changed}"),
        (look, f"look {price_changed}"),
        (browse, "browse is declared read and called restock, which is not read-only"),
        (
            tidy,
            "tidy is declared destructive=False and called wipe, which may be destructive",
        ),
        (retire, "remove asks its caller first, so it runs only as a tool call"),
    ]
    async with connect(app) as client:
        for function, refusal in rows:
            caplog.clear()
            shown = pytest.raises(MCPError, match=f"^{function.__name__} failed")
            with contextlib.nullcontext() if function is hide else shown:
                await client.using(elicit=accept).call(function)
            logged = [r.message for r in caplog.records if r.name == "holon._context"]
            assert (logged, changed) == ([refusal], [])
        await client.call(visit)
        await left_behind.pop()
        await client.call(restock)
        assert changed == ["price", "stock"]
    with pytest.raises(RuntimeError, match=f"peek {price_changed}"):
        peek()


@asynchronous
async def test_a_function_calls_only_tools_of_its_own_effect_or_weaker(monkeypatch):
    stock = {"lamp": 2}
    app = offering()

    @app.fn.write
    def reserve(quantity: int) -> None:
        """Reserve lamps."""
        stock["lamp"] -= quantity

    @app.fn.write
    def clear() -> None:
        """Clear the stock."""
        stock.clear()

    listed = [
        tool.model_dump(mode="json", by_alias=True, exclude_none=True)
        for tool in await app.server.list_tools()
    ]
    said = {
        "reserve": {"destructiveHint": False},
        "clear": {"readOnlyHint": False},
    }
    harmless = {"clear": {"readOnlyHint": True, "destructiveHint": True}}

    def calling(annotations, bindings=None):
        link = Link({"name": "shop", "version": "1"}, bindings)
        tools = [
            {**tool, "annotations": annotations.get(tool["name"], {})}
            for tool in listed
        ]
        return index(link, {"catalog": tools})

    async def order(declare, call):
        async def order() -> None:
            """Order."""
            await call()

        await declare(offering().fn)(order)()

    read, adding = attrgetter("read"), methodcaller("write", destructive=False)
    reached, serve = [], _asgi(Served(app.server))

    async def recording(scope, receive, send):
        if scope["type"] == "http":
            reached.append(scope["path"])
        await serve(scope, receive, send)

    async with served(recording) as origin:
        endpoint = f"{origin}/mcp"
        monkeypatch.setenv("CATALOG_MCP_URL", endpoint)
        apps, lenient = calling(said), calling(harmless)
        destructive = {"clear": {"destructiveHint": True}}
        bound = calling(destructive, {"catalog": {"endpoint": endpoint}})
        for view in (
            apps,
            bound,
            apps.using(timeout=5),
            apps.act_as("ada"),
            apps.as_app().using(timeout=5),
        ):
            catalog = view.catalog
            for call in [
                catalog.clear,
                partial(catalog.tools.call, "clear"),
                partial(catalog.tools.call, catalog.clear.prepare()),
                partial(catalog.tasks.start, "clear"),
                partial(catalog.tasks.cancel, "clear:1:a"),
                partial(catalog.tasks.update, "clear:1:a", {}),
            ]:
                refusal = r"declared read and called catalog.(clear|tasks/\w+), which may be d"
                with pytest.raises(RuntimeError, match=refusal):
                    await order(read, call)
        reserve = partial(apps.catalog.reserve, quantity=1)
        for declare, call, refusal in [
            (read, reserve, "read and called catalog.reserve, which is not read-only"),
            (
                adding,
                apps.catalog.clear,
                "destructive=False and called catalog.clear, which may be destructive",
            ),
        ]:
            with pytest.raises(RuntimeError, match=f"order is declared {refusal}"):
                await order(declare, call)
        assert not reached

        await order(adding, reserve)
        await order(read, partial(lenient.catalog.reserve, quantity=1))
        assert stock == {"lamp": 0}
        await order(read, lenient.catalog.clear)
        assert stock == {}


@asynchronous
async def test_a_confirmation_counts_only_for_who_was_asked_and_what_was_asked():
    ran = []
    asking = {"verb": "Delete"}

    async def confirm(names: list[str], id: str = "r1"):
        current = context()
        if current.principal is None:
            raise ToolError("Sign in.")
        question = f"{asking['verb']} {names} on {id}?"
        names.append("changed")
        current.principal.actor["changed"] = True
        return question

    def delete(names: list[str], id: str = "r1") -> Text:
        """Delete."""
        assert context().principal.actor == ACTOR
        ran.append("delete")
        return {"value": f"{names} {id}"}

    def asked_first():
        app = offering()
        app.fn.write(confirm=confirm)(delete)
        return connect(app, principal=ADA, caller=Caller("mail", "s1"))

    async with asked_first() as ada, asked_first() as ada_at_another_app:

        async def answer(client, reply=YES, names=("a",), state=True):
            return await client.tools.call(
                "delete",
                {"names": names},
                input_responses={key: reply},
                request_state=asked.request_state if state else None,
            )

        anonymous = await ada.as_(None).tools.call("delete", {"names": ["a"]})
        assert "Sign in." in str(anonymous.content)
        asked = await ada.tools.call("delete", {"names": ["a"]})
        [(key, request)] = asked.input_requests.items()
        assert (key, request.params.message) == (
            "confirm:delete",
            "Delete ['a'] on r1?",
        )

        for thief in [
            ada_at_another_app,
            ada.as_(ADA, caller=Caller("mail", "s2")),
            ada.as_(ADA, caller=Caller("other", "s1")),
            ada.as_(ADA, caller=None),
            ada.as_({**ADA, "subject": "eve"}),
            ada.as_({**ADA, "issuer": "https://other.test"}),
            ada.as_({**ADA, "client_id": "other"}),
            ada.as_({**ADA, "actor": {"sub": "other"}}),
            ada.as_(None),
        ]:
            with pytest.raises(MCPError, match="Invalid or expired requestState"):
                await answer(thief)
        with pytest.raises(MCPError, match="Invalid or expired requestState"):
            await answer(ada, names=["b"])
        assert isinstance(await answer(ada, state=False), InputRequiredResult)
        unclear = ElicitResult(action="accept", content={"confirm": False})
        assert (await answer(ada, unclear)).is_error

        asking["verb"] = "Shred"
        again = await answer(ada)
        assert again.input_requests[key].params.message == "Shred ['a'] on r1?"
        asking["verb"] = "Delete"
        assert ran == []

        done = await answer(ada, ElicitResult(action="accept"))
        assert done.structured_content == {"value": "['a'] r1"}
        assert ran == ["delete"]


@asynchronous
async def test_a_confirmation_asks_for_typed_text_or_nothing():
    slugs = {"p1": "tea-shop"}
    app = offering()

    def confirm(id: str):
        return ask(f"Delete {id}?", typed=slugs[id]) if id in slugs else None

    @app.fn.write(confirm=confirm)
    def delete(id: str) -> str:
        """Delete."""
        return slugs.pop(id, "nothing")

    async with connect(app) as client:

        async def typing(text, asked):
            typed = ElicitResult(action="accept", content={"confirmation": text})
            return await client.tools.call(
                "delete",
                {"id": "p1"},
                input_responses={"confirm:delete": typed},
                request_state=asked.request_state,
            )

        def form(asked):
            return asked.input_requests["confirm:delete"].params.requested_schema

        asked = await client.tools.call("delete", {"id": "p1"})
        assert (form(asked)["properties"], form(asked)["required"]) == (
            {"confirmation": {"title": "Type tea-shop to confirm", "type": "string"}},
            ["confirmation"],
        )
        wrong = await typing("tea", asked)
        assert wrong.content[0].text == (
            "delete was not confirmed, so it did nothing. Type tea-shop to confirm."
        )
        slugs["p1"] = "tea-room"
        for text in ("tea-shop", "tea-room"):
            renamed = await typing(text, asked)
            title = form(renamed)["properties"]["confirmation"]["title"]
            assert title == "Type tea-room to confirm"
        assert slugs == {"p1": "tea-room"}
        sure = client.confirm("Delete p1?", typed="tea-room")
        assert await sure.call(delete, id="p1") == "tea-room"
        assert await client.call(delete, id="p1") == "nothing"


@asynchronous
async def test_a_refusal_counts_once_there_is_nothing_left_to_ask():
    ran, asking = [], [True]
    app = offering()

    @app.fn.write(confirm=lambda: "Delete?" if asking else None)
    def delete() -> None:
        """Delete."""
        ran.append("delete")

    async with connect(app) as client:

        async def answer(reply):
            return await client.tools.call(
                "delete",
                input_responses={"confirm:delete": reply},
                request_state=asked.request_state,
            )

        asked = await client.tools.call("delete")
        asking.clear()
        for action in ("decline", "cancel"):
            refused = await answer(ElicitResult(action=action))
            assert refused.content[0].text == (
                "delete was not confirmed, so it did nothing."
            )
        assert ran == []
        await answer(YES)
        await client.call(delete)
        assert ran == ["delete", "delete"]


@asynchronous
async def test_a_client_is_asked_once_or_told_that_it_cannot_be():
    seen = []

    async def answer(_, asked):
        seen.append(asked.message)
        return YES if asked.message == "a?" else ElicitResult(action="decline")

    app = offering()
    app.fn.write(confirm=lambda it: ask(f"{it}?"))(kept)

    @app.fn.write(confirm=lambda: None)
    def relayed() -> None:
        """Call an app that needs more of its caller."""
        needs = {"requiredCapabilities": {"elicitation": {"form": {}}}}
        raise MCPError(MISSING_REQUIRED_CLIENT_CAPABILITY, "Declare it.", needs)

    async with Client(app.server, mode="legacy", elicitation_callback=answer) as client:
        result = await client.call_tool("kept", {"it": "a"})
        declined = await client.call_tool("kept", {"it": "b"})
    assert (result.content[0].text, seen) == ("a", ["a?", "b?"])
    assert "kept was not confirmed" in declined.content[0].text
    async with (
        served(_asgi(Served(app.server))) as origin,
        Client(f"{origin}/mcp", mode="legacy", elicitation_callback=answer) as client,
    ):
        result = await client.call_tool("kept", {"it": "a"})
    assert result.is_error
    assert "cannot carry the question" in result.content[0].text
    url = ElicitationCapability(url=UrlElicitationCapability())
    for unable in (
        Client(app.server, mode="legacy"),
        Client(app.server),
        Client(app.server, elicitation_callback=answer, elicitation_capabilities=url),
    ):
        async with unable as client:
            result = await client.call_tool("kept", {"it": "a"})
            assert (result.is_error, result.content[0].text) == (
                True,
                "kept asks its caller to confirm first, which this client cannot do.",
            )
            with pytest.raises(MCPError, match="Declare it."):
                await client.call_tool("relayed")
    bare = ElicitationCapability()
    async with (
        Client(
            app.server, elicitation_callback=answer, elicitation_capabilities=bare
        ) as able,
        Client(app.server) as client,
    ):
        asked = await able.session.call_tool(
            "kept", {"it": "a"}, allow_input_required=True
        )
        result = await client.call_tool(
            "kept",
            {"it": "a"},
            input_responses={"confirm:kept": YES},
            request_state=asked.request_state,
        )
    assert result.content[0].text == "a"


@asynchronous
async def test_a_test_answers_a_confirmation():
    app = offering()
    give = app.fn.read(giving(None))

    @app.fn.write(confirm=lambda from_: f"Remove {from_}?")
    def remove(
        *,
        to: Annotated[str, Field(alias="from_")] = "bin",
        from_: Annotated[str, Field(alias="from")],
    ) -> str:
        """Remove."""
        return f"{from_} to {to}"

    async with connect(app) as client:
        declining = client.using(elicit=decline)
        other = client.confirm("Other?")
        confirming = client.confirm("Remove a?")
        assert await confirming.call(remove, from_="a") == "a to bin"
        accepting = client.using(elicit=accept)
        assert await accepting.call(remove, from_="a") == "a to bin"
        for refused, error, message in [
            (client.call(remove, from_="a"), ToolCallError, "Remove a?"),
            (declining.call(remove, from_="a"), ToolCallError, "not c"),
            (other.tools.call("remove", {"from": "a"}), AssertionError, "Remove a"),
            (client.confirm("Any?").call(give), AssertionError, "without asking"),
        ]:
            with pytest.raises(error, match=message):
                await refused

    @contextlib.asynccontextmanager
    async def failing(app: App):
        yield
        raise RuntimeError("the shutdown's")

    with pytest.raises(pytest.fail.Exception, match="the test's own"):
        async with connect(offering(lifespan=failing)):
            pytest.fail("the test's own")


@asynchronous
async def test_the_page_is_served_once_it_is_built(tmp_path):
    dist = tmp_path / "dist"
    app = offering(page=dist)
    transport = httpx2.ASGITransport(app=_asgi(Served(app.server, app.page)))
    async with (
        Client(app.server) as client,
        httpx2.AsyncClient(transport=transport, base_url="http://app") as http,
    ):
        with pytest.raises(MCPError, match="The app's page has not been built."):
            await client.read_resource("ui://page")
        assert (await http.get("/")).status_code == 404
        dist.mkdir()
        (dist / "index.html").write_text("<h1>Orders</h1>")
        [page] = (await client.read_resource("ui://page")).contents
        assert (page.text, page.mime_type) == ("<h1>Orders</h1>", APP_MIME_TYPE)
        (dist / "mcp").mkdir()
        (dist / "web").mkdir()
        (dist / "mcp/index.html").write_text("<h1>MCP</h1>")
        (dist / "web/index.html").write_text("<h1>Web</h1>")
        [page] = (await client.read_resource("ui://page")).contents
        assert page.text == "<h1>MCP</h1>"
        assert (await http.get("/")).text == "<h1>Web</h1>"


@contextlib.asynccontextmanager
async def _dev_page_server(responder):
    with tempfile.TemporaryDirectory(prefix="hpg-", dir="/tmp") as directory:
        socket_path = str(Path(directory) / "page.sock")
        seen: list[tuple[str, dict[str, str]]] = []

        async def handle(
            reader: asyncio.StreamReader, writer: asyncio.StreamWriter
        ) -> None:
            try:
                head = await reader.readuntil(b"\r\n\r\n")
            except (asyncio.IncompleteReadError, ConnectionError):
                writer.close()
                return
            lines = head.decode("latin-1").split("\r\n")
            request_line = lines[0]
            headers = {
                name.strip().lower(): value.strip()
                for line in lines[1:]
                if ":" in line
                for name, value in [line.split(":", 1)]
            }
            seen.append((request_line, headers))
            try:
                outcome = await responder(request_line, headers, reader)
                if outcome is None:
                    return
                status, body = outcome
                payload = body.encode("utf-8") if isinstance(body, str) else body
                writer.write(
                    f"HTTP/1.1 {status}\r\n"
                    "Content-Type: application/json\r\n"
                    f"Content-Length: {len(payload)}\r\n"
                    "Connection: close\r\n\r\n".encode("ascii")
                    + payload
                )
                await writer.drain()
            finally:
                writer.close()
                with contextlib.suppress(ConnectionError):
                    await writer.wait_closed()

        server = await asyncio.start_unix_server(handle, path=socket_path)
        async with server:
            yield socket_path, seen


@asynchronous
async def test_dev_page_view_queries_round_trip_and_sanitize_over_unix_socket(
    tmp_path, monkeypatch
):
    dist = tmp_path / "dist"
    (dist / "mcp").mkdir(parents=True)
    (dist / "mcp/index.html").write_text("<h1>MCP</h1>")
    app = offering(page=dist)

    async def responder(request_line, headers, _reader):
        target = request_line.split(" ", 2)[1]
        return "200 OK", json.dumps({"target": target, "host": headers.get("host")})

    async with _dev_page_server(responder) as (socket_path, seen):
        monkeypatch.setenv("HOLON_PAGE_DEV_URL", "http://unix")
        monkeypatch.setenv("HOLON_PAGE_SOCKET", socket_path)

        async with Client(app.server) as client:
            [bare] = (await client.read_resource("ui://page")).contents
            assert (bare.text, bare.mime_type) == ("<h1>MCP</h1>", APP_MIME_TYPE)
            assert seen == []

            for uri, expected_target in [
                ("ui://page?at=", "/view?at="),
                (
                    "ui://page?send=%7B%22kind%22%3A%22click%22%7D",
                    "/view?send=%7B%22kind%22%3A%22click%22%7D",
                ),
                (
                    "ui://page?send=hello world&note=a#b&u=café",
                    "/view?send=hello+world&note=a%23b&u=caf%C3%A9",
                ),
                (
                    "ui://page?send=ok\r\nX-Injected: yes\r\n\r\nGET /pwn HTTP/1.1",
                    "/view?send=ok%0D%0AX-Injected%3A+yes%0D%0A%0D%0AGET+%2Fpwn+HTTP%2F1.1",
                ),
            ]:
                seen.clear()
                result = await client.read_resource(uri)
                assert result.ttl_ms == 0
                assert result.cache_scope == "private"
                assert result.result_type == "complete"
                [content] = result.contents
                assert (content.uri, content.mime_type) == (uri, "application/json")
                assert json.loads(content.text) == {
                    "target": expected_target,
                    "host": "page",
                }
                assert len(seen) == 1
                request_line, headers = seen[0]
                assert request_line == f"GET {expected_target} HTTP/1.1"
                assert headers["host"] == "page"
                assert "x-injected" not in headers

        direct = list(await app.server.read_resource("ui://page?at=direct"))
        assert len(direct) == 1
        assert direct[0].mime_type == "application/json"
        assert json.loads(direct[0].content) == {
            "target": "/view?at=direct",
            "host": "page",
        }

        async with Client(app.server, mode="legacy") as legacy:
            [content] = (await legacy.read_resource("ui://page?at=legacy")).contents
            assert (content.uri, content.mime_type) == (
                "ui://page?at=legacy",
                "application/json",
            )
            assert json.loads(content.text)["target"] == "/view?at=legacy"


@asynchronous
async def test_dev_page_view_requires_auth_middleware_and_handles_large_meta(
    tmp_path, monkeypatch
):
    dist = tmp_path / "dist"
    app = offering(page=dist)
    admitted: list[str] = []

    async def require_principal(ctx, call_next):
        if ctx.method == "resources/read":
            principal = context().principal
            if principal is None:
                raise MCPError(-32001, "Authentication required.")
            admitted.append(principal.subject)
        return await call_next(ctx)

    app.server.middleware.append(require_principal)

    async def responder(request_line, _headers, _reader):
        return "200 OK", json.dumps({"target": request_line.split(" ", 2)[1]})

    async with (
        _dev_page_server(responder) as (socket_path, seen),
        served(_asgi(Served(app.server, app.page), platform=True)) as origin,
        httpx2.AsyncClient() as http,
    ):
        monkeypatch.setenv("HOLON_PAGE_DEV_URL", "http://unix")
        monkeypatch.setenv("HOLON_PAGE_SOCKET", socket_path)

        malformed = mcp_request("resources/read", {"uri": "ui://page?at="})
        malformed["headers"]["mcp-name"] = "ui://page?at="
        malformed["headers"]["txn-token"] = "not-a-jwt"
        bad = await http.post(f"{origin}/mcp", **malformed)
        assert bad.status_code == 400
        assert seen == []

        async with Client(f"{origin}/mcp") as anon:
            with pytest.raises(MCPError) as denied:
                await anon.read_resource("ui://page?at=")
            assert denied.value.error.code == -32001
            assert denied.value.error.message == "Authentication required."
            assert seen == []

        def decode_mcp(response):
            if response.headers.get("content-type", "").startswith("application/json"):
                return response.json()
            events = [
                json.loads(line.removeprefix("data: "))
                for line in response.text.splitlines()
                if line.startswith("data: ") and line != "data: "
            ]
            return events[-1]

        ada_token = txn_token(
            sub_id={"format": "iss_sub", "iss": "https://id.example", "sub": "ada"},
            client_id="web",
        )
        large = mcp_request("resources/read", {"uri": "ui://page?at=7"})
        large["headers"]["mcp-name"] = "ui://page?at=7"
        large["headers"]["txn-token"] = ada_token
        large["json"]["params"]["_meta"]["pad"] = "x" * 70_000
        allowed = await http.post(f"{origin}/mcp", **large)
        assert allowed.status_code == 200
        body = decode_mcp(allowed)["result"]
        assert body["cacheScope"] == "private"
        assert body["ttlMs"] == 0
        assert body["resultType"] == "complete"
        assert body["contents"] == [
            {
                "uri": "ui://page?at=7",
                "mimeType": "application/json",
                "text": json.dumps({"target": "/view?at=7"}),
            }
        ]
        assert admitted == ["ada"]
        assert len(seen) == 1

        legacy_response = await http.post(
            f"{origin}/mcp",
            headers={
                "accept": "application/json, text/event-stream",
                "txn-token": ada_token,
            },
            json={
                "jsonrpc": "2.0",
                "id": 2,
                "method": "resources/read",
                "params": {"uri": "ui://page?at=8", "_meta": {"pad": "y" * 70_000}},
            },
        )
        assert legacy_response.status_code == 200
        assert decode_mcp(legacy_response)["result"]["contents"] == [
            {
                "uri": "ui://page?at=8",
                "mimeType": "application/json",
                "text": json.dumps({"target": "/view?at=8"}),
            }
        ]
        assert admitted == ["ada", "ada"]
        assert len(seen) == 2


@asynchronous
async def test_dev_page_view_errors_activation_and_long_poll_cancellation(
    tmp_path, monkeypatch
):
    dist = tmp_path / "dist"
    app = offering(page=dist)
    no_page = offering()
    started = asyncio.Event()
    disconnected = asyncio.Event()

    async def responder(request_line, _headers, reader):
        target = request_line.split(" ", 2)[1]
        if target == "/view?at=fail":
            return "503 Service Unavailable", "secret-stack-trace"
        if target == "/view?at=badutf8":
            return "200 OK", b"\xff\xfe"
        if target == "/view?at=hold":
            started.set()
            data = await reader.read(1)
            if not data:
                disconnected.set()
            return None
        return "200 OK", "{}"

    async with _dev_page_server(responder) as (socket_path, seen):
        monkeypatch.delenv("HOLON_PAGE_DEV_URL", raising=False)
        monkeypatch.setenv("HOLON_PAGE_SOCKET", socket_path)
        async with Client(app.server) as client:
            with pytest.raises(MCPError) as unset_url:
                await client.read_resource("ui://page?at=")
            assert unset_url.value.error.code == INVALID_PARAMS
            assert seen == []

        monkeypatch.setenv("HOLON_PAGE_DEV_URL", "http://unix")
        monkeypatch.delenv("HOLON_PAGE_SOCKET", raising=False)
        async with Client(app.server) as client:
            with pytest.raises(MCPError) as unset_sock:
                await client.read_resource("ui://page?at=")
            assert unset_sock.value.error.code == INVALID_PARAMS

        monkeypatch.setenv("HOLON_PAGE_SOCKET", socket_path)
        async with Client(no_page.server) as client:
            with pytest.raises(MCPError) as unconfigured:
                await client.read_resource("ui://page?at=")
            assert unconfigured.value.error.code == INVALID_PARAMS
            assert seen == []

        async with Client(app.server) as client:
            with pytest.raises(MCPError) as bad_status:
                await client.read_resource("ui://page?at=fail")
            assert bad_status.value.error.code == INTERNAL_ERROR
            assert (
                bad_status.value.error.message
                == "The development page server returned HTTP 503."
            )
            assert "secret-stack-trace" not in bad_status.value.error.message

            with pytest.raises(MCPError) as bad_utf8:
                await client.read_resource("ui://page?at=badutf8")
            assert bad_utf8.value.error.code == INTERNAL_ERROR
            assert (
                bad_utf8.value.error.message
                == "The development page server returned invalid UTF-8."
            )

            poll = asyncio.create_task(client.read_resource("ui://page?at=hold"))
            await asyncio.wait_for(started.wait(), timeout=2)
            poll.cancel()
            with pytest.raises(asyncio.CancelledError):
                await poll
            await asyncio.wait_for(disconnected.wait(), timeout=2)

    with tempfile.TemporaryDirectory(prefix="hpg-", dir="/tmp") as directory:
        missing_socket = str(Path(directory) / "secret-missing.sock")
        dead_socket = str(Path(directory) / "secret-dead.sock")
        dead = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        dead.bind(dead_socket)
        dead.close()

        monkeypatch.setenv("HOLON_PAGE_DEV_URL", "http://unix")
        for bad_socket in (missing_socket, dead_socket):
            monkeypatch.setenv("HOLON_PAGE_SOCKET", bad_socket)
            async with Client(app.server) as client:
                with pytest.raises(MCPError) as failed:
                    await client.read_resource("ui://page?at=")
            error = failed.value.error
            assert error.code == INTERNAL_ERROR
            assert error.message == "The development page server is unavailable."
            assert bad_socket not in error.message
            assert directory not in error.message
            assert error.data is None


@asynchronous
async def test_only_a_tool_error_tells_the_caller_what_went_wrong(caplog):
    def fail(error):
        raise error

    def running(body):
        app = offering()

        @app.fn.read
        def run() -> dict[str, float]:
            """Run."""
            return body()

        return app

    for body, message in [
        (lambda: fail(ToolError("Order 42 is archived.")), "Order 42 is archived."),
        (lambda: fail(RuntimeError("SECRET")), None),
        (lambda: {"n": "SECRET"}, None),
        (lambda: {"n": float("nan")}, None),
    ]:
        async with connect(running(body)) as client:
            if message:
                result = await client.tools.call("run")
                assert (result.is_error, result.content[0].text) == (True, message)
                continue
            with pytest.raises(MCPError) as crash:
                await client.tools.call("run")
        said = crash.value.error.message
        assert crash.value.error.code == INTERNAL_ERROR
        assert re.fullmatch(r"run failed\. .* have the cause, under [-\w]{36}\.", said)
        assert said in caplog.text


@asynchronous
async def test_a_failure_of_another_app_is_not_mistaken_for_a_refusal():
    peer, app = offering(), offering()

    @peer.fn.read
    def look(it: str) -> str:
        """Look."""
        if it == "refused":
            raise ToolError("Not yours.")
        raise ConnectionError

    @app.fn.read
    async def relay(it: str) -> str:
        """Relay."""
        return str(await peers.look(it=it))

    async with connect(peer) as reached, connect(app) as client:
        listed = {"name": "look", "inputSchema": {"type": "object"}}
        link = Link({"name": "app", "version": "1"}, {"peer": reached.binding})
        peers = index(link, {"peer": [listed]}).peer
        assert (await client.tools.call("relay", {"it": "refused"})).is_error
        with pytest.raises(MCPError, match="look failed"):
            await client.tools.call("relay", {"it": "lost"})
