import asyncio
import contextlib
import functools
import json
import re
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from enum import Enum
from types import SimpleNamespace
from typing import Annotated, Any, Literal
from uuid import UUID

import httpx2
import pytest
from generated import generated
from helpers import asynchronous, served
from mcp import Client
from mcp.server.apps import APP_MIME_TYPE
from mcp.server.mcpserver import Context as McpContext
from mcp.server.mcpserver import Resolve
from mcp.shared.exceptions import MCPError
from mcp.types import ElicitResult, InputRequiredResult
from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    PlainSerializer,
    computed_field,
    model_validator,
)
from typing_extensions import TypeAliasType, TypedDict

from holon.app import App, Confirmed, Context, ToolError, ask, fn
from holon.client import App as Dependency
from holon.context import Caller, Principal, RequestContext, get_context
from holon.serve import App as Served
from holon.serve import _asgi, load
from holon.testing import ToolCallError, accept, connect, decline

ACTOR = {"sub": "bot"}
ADA = {"subject": "ada", "actor": ACTOR}
YES = ElicitResult(action="accept", content={})


class Text(TypedDict):
    value: str


class Color(Enum):
    RED = "red"


class Item(BaseModel):
    name: str
    qty: int = 1


class Row(Item):
    password: str = "SECRET"


class Window(BaseModel):
    start: date
    end: date

    @model_validator(mode="after")
    def ordered(self):
        if self.start > self.end:
            raise ValueError("start must not be after end")
        return self


@dataclass(frozen=True)
class Stock:
    items: list[Item]
    at: AwareDatetime
    prices: dict[str, Decimal]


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
    side: int

    @computed_field
    @property
    def area(self) -> int:
        return self.side**2


def offering(*functions, **options):
    return App(
        "com.example/orders",
        version="0.1.0",
        description="Orders",
        functions=functions,
        **options,
    )


def giving(annotation=str, value=None):
    def give():
        """Give a value."""
        return value

    give.__annotations__ = {"return": annotation}
    return give


def returning(annotation, value=None):
    return fn.read(giving(annotation, value))


def taking(annotation):
    def take(it):
        """Take a value."""
        return "taken"

    take.__annotations__ = {"it": annotation, "return": str}
    return fn.read(take)


@asynchronous
async def test_a_tool_says_what_its_function_takes_returns_and_does(tmp_path):
    @fn.read(
        page=True,
        title="Look up",
        meta={"x-team": "sales", "ui": {"visibility": ["app"]}},
    )
    def look_up(
        ctx: Context, name: Annotated[str, Field(description="Whose.")], item: Item
    ) -> Item:
        """Look an item up."""
        return item

    @fn.write(idempotent=True)
    def rename(name: str) -> str:
        """Rename."""
        return name

    @fn.destructive(confirm=lambda ctx: ask("Clear?"))
    def clear(confirmed: Confirmed[None]) -> None:
        """Clear."""

    app = offering(look_up, rename, clear, page=tmp_path)

    @app.tool()
    def plain(text: str) -> str:
        return text

    listed = {tool.name: tool for tool in await app.list_tools()}
    described = {
        name: (tool.meta["sh.holon/fn"], tool.annotations.model_dump(exclude_none=True))
        for name, tool in listed.items()
        if name != "plain"
    }
    assert described == {
        "look_up": (
            {"effect": "read", "output": "object", "confirm": False},
            {"read_only_hint": True},
        ),
        "rename": (
            {"effect": "write", "output": "text", "confirm": False},
            {
                "read_only_hint": False,
                "destructive_hint": False,
                "idempotent_hint": True,
            },
        ),
        "clear": (
            {"effect": "destructive", "output": "void", "confirm": True},
            {"read_only_hint": False, "destructive_hint": True},
        ),
    }
    shown = listed["look_up"]
    assert (shown.title, shown.description) == ("Look up", "Look an item up.")
    assert shown.meta["ui"] == {"resourceUri": "ui://page", "visibility": ["app"]}
    assert shown.meta["x-team"] == "sales"
    assert shown.input_schema["properties"] == {
        "name": {"type": "string", "description": "Whose."},
        "item": {"$ref": "#/$defs/Item"},
    }
    assert shown.input_schema["additionalProperties"] is False
    assert shown.input_schema["$defs"]["Item"]["additionalProperties"] is False
    assert shown.output_schema["required"] == ["name"]
    assert listed["rename"].output_schema is listed["clear"].output_schema is None
    assert listed["clear"].input_schema == {
        "type": "object",
        "properties": {},
        "additionalProperties": False,
    }


@asynchronous
async def test_a_result_carries_only_what_the_return_type_declares():
    stock = Stock(
        [Item(name="lamp")],
        datetime.fromisoformat("2026-01-01T00:00:00Z"),
        {"lamp": Decimal("4.50")},
    )
    nothing = TypeAliasType("nothing", None)
    for annotation, value, content in [
        (Item, Row(name="lamp"), {"name": "lamp", "qty": 1}),
        (Item, SimpleNamespace(name="lamp", key="SECRET"), {"name": "lamp", "qty": 1}),
        (dict[str, JsonValue], {"any": [1, None]}, {"any": [1, None]}),
        (Text, {"value": "ok", "password": "SECRET"}, {"value": "ok"}),
        (Hidden, Hidden(id="1", secret="SECRET"), {"id": "1"}),
        (Order, {"order_id": "1"}, {"orderId": "1"}),
        (dict[Annotated[str, Field(pattern="^s")], int], {"s1": 2}, {"s1": 2}),
        (Item | Text, Item(name="lamp"), {"name": "lamp", "qty": 1}),
        (
            Stock,
            stock,
            {
                "items": [{"name": "lamp", "qty": 1}],
                "at": "2026-01-01T00:00:00Z",
                "prices": {"lamp": "4.50"},
            },
        ),
        (Literal["ok", "queued"], "queued", "queued"),
        (None, "SECRET", None),
        (nothing, "SECRET", None),
    ]:
        app = offering(returning(annotation, value))
        async with connect(app) as client:
            result = await client.call_tool("give")
        assert not result.is_error, result
        assert "SECRET" not in result.model_dump_json()
        text = result.content[0].text if result.content else None
        assert (result.structured_content or text) == content
        [tool] = await app.list_tools()
        kind = tool.output_schema and tool.output_schema["type"]
        assert kind == ("object" if isinstance(content, dict) else None)


@asynchronous
async def test_arguments_are_what_the_schema_says_or_refused():
    sent = {
        "n": 7,
        "flag": True,
        "names": ["Zoë"],
        "kg": 4.35,
        "color": "red",
        "at": "2026-01-01T12:00:00Z",
        "uid": "12345678-1234-5678-1234-567812345678",
        "item": {"name": "lamp"},
        "window": {"start": "2026-05-01", "end": "2026-05-10"},
    }
    received = []

    @fn.write
    def order(
        n: int,
        flag: bool,
        names: list[Annotated[str, Field(pattern=r"^\p{L}+$")]],
        kg: Annotated[float, Field(multiple_of=0.01)],
        color: Color,
        at: AwareDatetime,
        uid: UUID,
        item: Item,
        window: Window,
        price: float = 1.5,
    ) -> str:
        """Order."""
        received.append((color, uid, item, price))
        return "ordered"

    app = offering(order)
    async with connect(app) as client:
        for wrong in [
            {"n": "7"},
            {"n": True},
            {"flag": "yes"},
            {"names": '["a"]'},
            {"at": "2026-01-01T12:00:00"},
            {"at": "-2026"},
            {"item": {"name": "lamp", "qyt": 2}},
            {"window": {"start": "2026-05-10", "end": "2026-05-01"}},
            {"window": {"start": "2026-05-01", "end": "1778371200"}},
            {"window": {"start": "2026-05-01", "end": "2026-05-10T00:00:00"}},
            {"extra": "SECRET"},
        ]:
            refused = await client.call_tool("order", {**sent, **wrong})
            assert refused.is_error, wrong
            said = refused.content[0].text
            assert said.startswith(f"Invalid arguments: {next(iter(wrong))}")
            assert not re.search("SECRET|1778371200|orderArguments|https://", said)
        with pytest.raises(ToolError):
            await app.call_tool("order", {**sent, "price": float("inf")})
        assert received == []
        for right in [{}, {"n": 7.0}]:
            assert not (await client.call_tool("order", {**sent, **right})).is_error
    assert received == [(Color.RED, UUID(sent["uid"]), Item(name="lamp"), 1.5)] * 2


class Warehouse:
    @fn.read
    def find(self, sku: str) -> Text:
        """Find a product."""
        return {"value": f"found {sku}"}


@asynchronous
async def test_a_test_calls_a_function_with_its_own_types(monkeypatch):
    @fn.read
    def echo(stock: Stock, item: Item | None = None) -> Stock:
        """Echo."""
        return stock

    @fn.read
    def given(item: Item, order: Order, square: Square) -> str:
        """Say what was sent."""
        return f"{item.model_fields_set} {order['order_id']} {square.area}"

    @fn.read
    async def shadowing(fn: str, schema: str) -> Text:
        """Take arguments named like the SDK's own."""
        return {"value": fn + schema}

    @fn.read
    def tenant(
        ctx: McpContext[Any, Any],
        tenant: Annotated[str, Field(json_schema_extra={"x-mcp-header": "Tenant"})],
    ) -> str:
        """Read the header sent for an argument."""
        return ctx.headers["mcp-param-tenant"]

    def calling(ctx: Context) -> str | None:
        return ctx.caller.app if ctx.caller else None

    @fn.read
    def who(
        ctx: Context, caller: Annotated[str | None, Resolve(calling)] = None
    ) -> Text:
        """Say who calls."""
        person = ctx.principal.subject if ctx.principal else None
        return {"value": f"{person} {caller}"}

    stock = Stock(
        [Item(name="lamp", qty=2)],
        datetime.fromisoformat("2026-01-01T00:00:00Z"),
        {"lamp": Decimal("4.50")},
    )
    opened = []

    @contextlib.asynccontextmanager
    async def lifespan(app: App):
        opened.append(app)
        yield
        opened.append("closed")

    find = Warehouse().find
    functions = [echo, given, shadowing, tenant, who, find, returning(None)]
    app = offering(*functions, lifespan=lifespan)

    @app.resource("about://me")
    def about() -> str:
        return get_context().principal.subject

    async with connect(app, principal=ADA, caller=Caller("mail", "s1")) as ada:
        async with ada.client() as client:
            [read] = (await client.read_resource("about://me")).contents
        assert read.text == "ada"
        assert await ada.call(echo, stock, item=Item(name="lamp")) == stock
        sent = Item(name="lamp"), {"order_id": "1"}, Square(side=3)
        assert await ada.call(given, *sent) == "{'name'} 1 9"
        assert await ada.call(shadowing, fn="a", schema="b") == {"value": "ab"}
        assert await ada.call(tenant, tenant="acme") == "acme"
        assert await ada.call(find, "A1") == {"value": "found A1"}
        assert await ada.call(returning(None)) is None
        with pytest.raises(ToolCallError, match="valid string"):
            await ada.call(find, 1)
        for client, seen in [
            (ada, "ada mail"),
            (ada.as_({"subject": "eve"}), "eve mail"),
            (ada.as_(None, caller=None), "None None"),
        ]:
            assert await client.call(who) == {"value": seen}
        monkeypatch.setenv("PEER_MCP_URL", "http://127.0.0.1:1/mcp")
        with pytest.raises(RuntimeError, match="outside an active request"):
            ping = {"name": "ping", "inputSchema": {"type": "object"}}
            await Dependency(
                {"name": "app", "version": "1"}, "peer", generated(ping)
            ).tools.ping()
        with pytest.raises(ValueError, match="Holon names an app"):
            await ada.as_(None, caller=Caller("com.example/mail", "s1")).call(who)
    assert opened == [app, "closed"]


@asynchronous
async def test_a_test_is_told_when_a_result_does_not_read_back():
    numbered = returning(Numbered, Numbered(id=7))
    async with connect(offering(numbered)) as client:
        assert await client.call(numbered) == Numbered(id=7)
    for value in [
        Hidden(id="1", secret="s"),
        Renamed(note="late"),
        Rounded(cents=1299),
    ]:
        give = returning(type(value), value)
        async with connect(offering(give)) as client:
            with pytest.raises(TypeError, match="give sent .* does not read back"):
                await client.call(give)


class Untyped(BaseModel):
    anything: Any


class Empty(TypedDict):
    pass


class Open(BaseModel):
    model_config = ConfigDict(extra="allow")
    id: str


class Claimed(BaseModel):
    who: list[Principal]


@fn.read
def fine() -> str:
    """Fine."""
    return "fine"


@functools.wraps(fine)
def wrapped():
    return fine()


def undocumented() -> str:
    return ""


def untyped(it):
    """Untyped."""


def größe() -> str:
    """Size."""
    return ""


def spread(*it: str) -> str:
    """Spread."""
    return ""


User = TypeAliasType("User", Annotated[str, Resolve(lambda: "ada")])


def colliding(schema: str, field_schema: str) -> str:
    """Take an argument whose name the SDK's model gives to another."""
    return schema


def unasked(confirmed: Confirmed[None]) -> str:
    """Take a proof that no question gives."""
    return ""


def proven(confirmed: Confirmed[None], it: str) -> str:
    """Take a proof."""
    return it


def feeding(it: Annotated[str, Resolve(fine)]) -> str:
    """Take what a declared function gives."""
    return it


def loading(
    confirmed: Confirmed[None], it: Annotated[str, Resolve(undocumented)]
) -> str:
    """Load something before running."""
    return it


def bad_header(
    it: Annotated[str, Field(json_schema_extra={"x-mcp-header": "Bad Name"})],
) -> str:
    """Send a header with a bad name."""
    return it


@pytest.mark.parametrize(
    ("declare", "message"),
    [
        (lambda: undocumented, "must be decorated with @fn.read"),
        (lambda: wrapped, "wrapped after being declared read"),
        (lambda: fn.write(fine), "already declared"),
        (lambda: fn.read(undocumented), "needs a docstring"),
        (lambda: fn.read(untyped), "write the type of it, return"),
        (lambda: fn.read(größe), "invalid characters"),
        (lambda: fn.read(spread), "arguments by name"),
        (lambda: fn.read(colliding), "no two share"),
        (lambda: taking(Annotated[str, Field(validation_alias="x")]), "no two share"),
        (lambda: taking(User | None), "callers would send the value"),
        (
            lambda: taking(Annotated[int, Field(json_schema_extra={"minimum": "1"})]),
            "'1' is not",
        ),
        (lambda: fn.read(bad_header), "x-mcp-header"),
        (lambda: fn.read(feeding), "an ordinary function"),
        (lambda: taking(Any), "arguments.it: says nothing"),
        (lambda: taking(dict), r"arguments.it\[key\]: says nothing"),
        (lambda: taking(list), r"arguments.it\[\]: says nothing"),
        (lambda: taking(Item | Untyped), "Untyped.anything: says nothing"),
        (lambda: taking(tuple[int, Any]), "arguments.it: says nothing"),
        (lambda: taking(Empty), "no members named"),
        (lambda: taking(Open), "never extra ones"),
        (lambda: taking(datetime), "AwareDatetime"),
        (lambda: taking(Principal | None), "Holon identity"),
        (lambda: taking(RequestContext), "Holon identity"),
        (lambda: taking(dict[str, Caller]), "Holon identity"),
        (lambda: taking(Claimed), "Holon identity"),
        (lambda: taking(Confirmed[str] | None), "only confirm gives"),
        (lambda: returning(Item | None), "an object, text"),
        (lambda: returning(list[str]), "an object, text"),
        (lambda: returning(UUID), "an object, text"),
        (lambda: returning(Untyped), "result.anything: says nothing"),
        (lambda: returning(dict[str, datetime]), "AwareDatetime"),
        (lambda: returning(Warehouse), "give: "),
        (lambda: fn.read(unasked), "one Confirmed"),
        (lambda: fn.write(confirm=lambda ctx: ask("?"))(giving()), "one Confirmed"),
        (lambda: fn.write(confirm=lambda ctx: ask("?"))(loading), "load it in confirm"),
        (lambda: fn.write(confirm=lambda it: ask("?"))(proven), "first positional"),
        (lambda: fn.write(confirm=lambda *, ctx: ask("?"))(proven), "first positional"),
        (lambda: fn.write(confirm=lambda ctx, no: ask("?"))(proven), "the function's"),
        (lambda: fn.write(confirm=lambda ctx, *it: ask("?"))(proven), "the function's"),
        (lambda: fn.write(confirm=True), "a callable or False"),
        (lambda: fn.destructive(confirm=None), "a callable or False"),
        (lambda: fn.read(titel="x")(giving()), "titel"),
        (lambda: fn.read(meta={"sh.holon/fn": {}})(giving()), "meta cannot"),
        (lambda: fn.read(page=True)(giving()), "without page="),
        (lambda: offering(page="dist"), "'str'"),
    ],
)
def test_a_function_that_cannot_be_offered_is_refused_by_the_app(declare, message):
    with pytest.raises(TypeError, match=message):
        offering(declare())


def test_an_app_lists_a_name_once_and_asks_something():
    with pytest.raises(TypeError, match="give is listed twice"):
        offering(returning(str), returning(str))
    with pytest.raises(ValueError, match="non-empty"):
        ask("  ")


def test_an_app_reads_its_metadata_from_server_json(tmp_path):
    manifest = {
        "name": "com.example/orders",
        "version": "1.2.3",
        "description": "Customer orders",
        "title": "Orders",
        "websiteUrl": "https://orders.example",
    }
    direct = tmp_path / "direct"
    direct.mkdir()
    (direct / "server.json").write_text(json.dumps(manifest), encoding="utf-8")
    (direct / "server.py").write_text(
        "from holon.app import App, fn\n"
        "@fn.read\n"
        "def ping() -> str:\n"
        "    '''Ping.'''\n"
        "    return 'pong'\n"
        "app = App(functions=[ping])\n",
        encoding="utf-8",
    )
    loaded = load(str(direct / "server.py")).server
    assert (
        loaded.name,
        loaded.version,
        loaded.description,
        loaded.title,
        loaded.website_url,
    ) == (
        "com.example/orders",
        "1.2.3",
        "Customer orders",
        "Orders",
        "https://orders.example",
    )

    nested = tmp_path / "nested"
    (nested / "src").mkdir(parents=True)
    (nested / "other").mkdir()
    (nested / "server.json").write_text(json.dumps(manifest), encoding="utf-8")
    (nested / "src/server.py").write_text(
        "from holon.app import App\napp = App()\n", encoding="utf-8"
    )
    from_src = load(str(nested / "src/server.py")).server
    assert (from_src.name, from_src.version, from_src.website_url) == (
        "com.example/orders",
        "1.2.3",
        "https://orders.example",
    )

    (nested / "src/server.json").write_text(
        json.dumps(
            {
                "name": "com.example/src-orders",
                "version": "9.0.0",
                "description": "From src",
            }
        ),
        encoding="utf-8",
    )
    from_src_local = load(str(nested / "src/server.py")).server
    assert (
        from_src_local.name,
        from_src_local.version,
        from_src_local.description,
        from_src_local.title,
        from_src_local.website_url,
    ) == ("com.example/src-orders", "9.0.0", "From src", None, None)

    (nested / "other/server.py").write_text(
        "from holon.app import App\napp = App()\n", encoding="utf-8"
    )
    with pytest.raises(
        TypeError, match=r"name, version, description.*App\(\.\.\.\).*server\.json"
    ):
        load(str(nested / "other/server.py"))

    override = tmp_path / "override"
    override.mkdir()
    (override / "server.json").write_text(json.dumps(manifest), encoding="utf-8")
    (override / "server.py").write_text(
        "from holon.app import App\n"
        "app = App('com.example/custom', version='2.0.0', title='Custom')\n",
        encoding="utf-8",
    )
    overridden = load(str(override / "server.py")).server
    assert (
        overridden.name,
        overridden.version,
        overridden.description,
        overridden.title,
        overridden.website_url,
    ) == (
        "com.example/custom",
        "2.0.0",
        "Customer orders",
        "Custom",
        "https://orders.example",
    )

    with pytest.raises(
        TypeError, match=r"name, version, description.*App\(\.\.\.\).*server\.json"
    ):
        App()
    with pytest.raises(
        TypeError, match=r"^App requires non-empty version, description;"
    ):
        App("com.example/only-name")
    with pytest.raises(TypeError, match=r"^App requires non-empty version;"):
        App("com.example/orders", version="  ", description="Orders")

    partial = tmp_path / "partial"
    partial.mkdir()
    (partial / "server.json").write_text(
        json.dumps(
            {
                "name": "com.example/orders",
                "version": "",
                "description": "Orders",
                "title": "   ",
                "websiteUrl": 123,
            }
        ),
        encoding="utf-8",
    )
    (partial / "server.py").write_text(
        "from holon.app import App\napp = App()\n", encoding="utf-8"
    )
    with pytest.raises(TypeError, match=r"^App requires non-empty version;"):
        load(str(partial / "server.py"))
    (partial / "server.py").write_text(
        "from holon.app import App\napp = App(version='0.1.0')\n", encoding="utf-8"
    )
    cleaned = load(str(partial / "server.py")).server
    assert (cleaned.name, cleaned.version, cleaned.title, cleaned.website_url) == (
        "com.example/orders",
        "0.1.0",
        None,
        None,
    )

    broken = tmp_path / "broken"
    broken.mkdir()
    (broken / "server.py").write_text(
        "from holon.app import App\napp = App()\n", encoding="utf-8"
    )
    (broken / "server.json").write_text("{", encoding="utf-8")
    with pytest.raises(ValueError, match="not valid JSON"):
        load(str(broken / "server.py"))
    (broken / "server.json").write_text("[]", encoding="utf-8")
    with pytest.raises(TypeError, match="must contain a JSON object"):
        load(str(broken / "server.py"))


def declared(declare, name, body):
    def run() -> None:
        """Run."""
        body()

    run.__name__ = name
    return declare(run)


@asynchronous
async def test_a_function_calls_only_functions_of_its_own_effect_or_weaker(caplog):
    changed, left_behind, released = [], [], asyncio.Event()
    destructive = fn.destructive(confirm=False)
    reprice = declared(fn.write, "reprice", lambda: changed.append("price"))
    wipe = declared(destructive, "wipe", lambda: changed.append("everything"))
    price_of = declared(fn.read, "price_of", list)
    peek = declared(fn.read, "peek", lambda: [each() for each in (price_of, reprice)])

    def in_thread(function):
        @functools.wraps(function)
        async def called():
            await asyncio.to_thread(function)

        return called

    def after(first):
        return lambda function: functools.wraps(function)(
            lambda: (first(), function())[1]
        )

    @fn.write
    @in_thread
    def restock() -> None:
        """Restock."""
        changed.append("stock")

    @fn.read
    @after(price_of)
    async def browse() -> None:
        """Start a write and return at once."""
        left_behind.append(asyncio.create_task(restock()))

    @fn.read
    @after(reprice)
    async def look() -> None:
        """Look, once a decorator has written."""

    @fn.read
    def hide() -> None:
        """Hide a refusal."""
        with contextlib.suppress(RuntimeError):
            reprice()

    @fn.read
    async def watch() -> None:
        """Leave a task behind."""

        async def work():
            await released.wait()
            reprice()

        left_behind.append(asyncio.create_task(work()))

    @fn.read
    async def visit() -> None:
        """Call a read that leaves a task behind."""
        await watch()

    @fn.read
    async def wait() -> None:
        """Wait for what another read left behind."""
        await watch()
        released.set()
        await left_behind.pop()

    async def confirm(ctx):
        reprice()

    @fn.destructive(confirm=confirm)
    def remove(confirmed: Confirmed[None]) -> None:
        """Remove."""

    @fn.write(confirm=lambda ctx: ask("Tidy?"))
    def tidy(confirmed: Confirmed[None]) -> None:
        """Tidy."""
        wipe()

    retire = declared(destructive, "retire", lambda: remove(Confirmed(None)))
    price_changed = "is declared read and called reprice, which is declared write"
    rows = [
        (peek, f"peek {price_changed}"),
        (hide, f"hide {price_changed}"),
        (declared(fn.write, "outer", peek), f"peek {price_changed}"),
        (wait, f"wait {price_changed}"),
        (remove, f"remove's confirm {price_changed}"),
        (look, f"look {price_changed}"),
        (browse, "browse is declared read and called restock, which is declared write"),
        (tidy, "tidy is declared write and called wipe, which is declared destructive"),
        (retire, "remove asks its caller first, so it runs only as a tool call"),
    ]
    app = offering(visit, restock, *(function for function, _ in rows))
    async with connect(app) as client:
        for function, refusal in rows:
            caplog.clear()
            result = await client.using(elicit=accept).call_tool(function.__name__)
            shown = f"{function.__name__} failed."
            assert [part.text.partition(" The")[0] for part in result.content] == (
                [] if function is hide else [shown]
            )
            logged = [each.message for each in caplog.records if "holon" in each.name]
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

    @fn.write
    def reserve(quantity: int) -> None:
        """Reserve lamps."""
        stock["lamp"] -= quantity

    @fn.destructive(confirm=False)
    def clear() -> None:
        """Clear the stock."""
        stock.clear()

    app = offering(reserve, clear)
    listed = [
        tool.model_dump(mode="json", by_alias=True, exclude_none=True)
        for tool in await app.list_tools()
    ]
    annotations = {
        "reserve": {"destructiveHint": False},
        "clear": {"readOnlyHint": False},
    }
    shop, tools = {"name": "shop", "version": "1"}, generated(*listed)
    catalog = Dependency(shop, "catalog", tools, annotations=annotations)
    harmless = {"clear": {"readOnlyHint": True, "destructiveHint": True}}
    lenient = Dependency(shop, "catalog", tools, annotations=harmless)

    async def order(declare, call):
        async def order() -> None:
            """Order."""
            await call()

        await declare(order)()

    reading = (
        "order is declared read and called catalog.reserve, which is not read-only"
    )
    writing = (
        "order is declared write and called catalog.clear, which may be destructive"
    )
    async with served(_asgi(Served(app))) as origin:
        monkeypatch.setenv("CATALOG_MCP_URL", f"{origin}/mcp")
        for declare, call, refusal in [
            (fn.read, lambda: catalog.tools.reserve(quantity=1), reading),
            (
                fn.read,
                lambda: catalog.as_app().start_task(tools.reserve, None, quantity=1),
                reading,
            ),
            (fn.write, lambda: catalog.call_tool(tools.clear), writing),
        ]:
            with pytest.raises(RuntimeError, match=refusal):
                await order(declare, call)
        assert stock == {"lamp": 2}

        await order(fn.write, lambda: catalog.tools.reserve(quantity=1))
        await order(fn.read, lambda: lenient.tools.reserve(quantity=1))
        assert stock == {"lamp": 0}
        await order(fn.read, lenient.tools.clear)
        assert stock == {}


@asynchronous
async def test_a_confirmation_counts_only_for_who_was_asked_and_what_was_asked():
    ran = []
    asking = {"verb": "Delete"}

    async def confirm(ctx: RequestContext, names: list[str], id: str = "r1"):
        if ctx.principal is None:
            raise ToolError("Sign in.")
        question = f"{asking['verb']} {names} on {id}?"
        names.append("changed")
        ctx.principal.actor["changed"] = True
        return ask(question, 7)

    @fn.destructive(confirm=confirm)
    def delete(
        confirmed: Confirmed[int], ctx: Context, names: list[str], id: str = "r1"
    ) -> Text:
        """Delete."""
        assert ctx.principal.actor == get_context().principal.actor == ACTOR
        ran.append("delete")
        return {"value": f"{names} {id} {confirmed.value}"}

    mail = {"principal": ADA, "caller": Caller("mail", "s1")}
    async with (
        connect(offering(delete), **mail) as ada,
        connect(offering(delete), **mail) as ada_at_another_app,
    ):

        async def answer(client, reply=YES, names=("a",), state=True):
            return await client.call_tool(
                "delete",
                {"names": names},
                input_responses={key: reply},
                request_state=asked.request_state if state else None,
            )

        anonymous = await ada.as_(None).call_tool("delete", {"names": ["a"]})
        assert "Sign in." in str(anonymous.content)
        asked = await ada.call_tool("delete", {"names": ["a"]})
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
        declined = await answer(ada, ElicitResult(action="decline"))
        assert "delete was not confirmed, so it did nothing." in str(declined.content)
        unclear = ElicitResult(action="accept", content={"confirm": False})
        assert (await answer(ada, unclear)).is_error

        asking["verb"] = "Shred"
        again = await answer(ada)
        assert again.input_requests[key].params.message == "Shred ['a'] on r1?"
        asking["verb"] = "Delete"
        assert ran == []

        done = await answer(ada, ElicitResult(action="accept"))
        assert done.structured_content == {"value": "['a'] r1 7"}
        assert ran == ["delete"]


@asynchronous
async def test_a_client_on_the_older_protocol_is_asked_once():
    seen = []

    async def answer(_, asked):
        seen.append(asked.message)
        return YES

    app = offering(fn.write(confirm=lambda ctx, it: ask(f"{it}?"))(proven))
    async with Client(app, mode="legacy", elicitation_callback=answer) as client:
        result = await client.call_tool("proven", {"it": "a"})
    assert (result.content[0].text, seen) == ("a", ["a?"])
    async with (
        served(_asgi(Served(app))) as origin,
        Client(f"{origin}/mcp", mode="legacy", elicitation_callback=answer) as client,
    ):
        result = await client.call_tool("proven", {"it": "a"})
    assert result.is_error
    assert "cannot carry the question" in result.content[0].text


@asynchronous
async def test_a_test_answers_a_confirmation():
    @fn.write(confirm=lambda ctx, from_: f"Remove {from_}?")
    def remove(
        confirmed: Confirmed[None],
        *,
        to: Annotated[str, Field(alias="from_")] = "bin",
        from_: Annotated[str, Field(alias="from")],
    ) -> str:
        """Remove."""
        return f"{from_} to {to}"

    async with connect(offering(remove, fine)) as client:
        declining = client.using(elicit=decline)
        other = client.confirm("Other?")
        confirming = client.confirm("Remove a?")
        assert await confirming.call(remove, from_="a") == "a to bin"
        accepting = client.using(elicit=accept)
        assert await accepting.call(remove, from_="a") == "a to bin"
        for refused, error, message in [
            (client.call(remove, from_="a"), ToolCallError, "Remove a?"),
            (declining.call(remove, from_="a"), ToolCallError, "not c"),
            (other.call_tool("remove", {"from": "a"}), AssertionError, "Remove a"),
            (client.confirm("Any?").call(fine), AssertionError, "without asking"),
        ]:
            with pytest.raises(error, match=message):
                await refused

    @contextlib.asynccontextmanager
    async def failing(app: App):
        yield
        raise RuntimeError("the shutdown's")

    with pytest.raises(pytest.fail.Exception, match="the test's own"):
        async with connect(offering(fine, lifespan=failing)):
            pytest.fail("the test's own")


@asynchronous
async def test_the_page_is_served_once_it_is_built(tmp_path):
    flat = tmp_path / "flat"
    async with Client(offering(page=flat)) as client:
        with pytest.raises(MCPError, match="The app's page has not been built."):
            await client.read_resource("ui://page")
        flat.mkdir()
        (flat / "index.html").write_text("<h1>Orders</h1>")
        [page] = (await client.read_resource("ui://page")).contents
        assert (page.text, page.mime_type) == ("<h1>Orders</h1>", APP_MIME_TYPE)

    dist = tmp_path / "dist"
    app = offering(page=dist)
    transport = httpx2.ASGITransport(app=_asgi(Served(app, app.page)))
    async with (
        Client(app) as client,
        httpx2.AsyncClient(transport=transport, base_url="http://app") as http,
    ):
        with pytest.raises(MCPError, match="The app's page has not been built."):
            await client.read_resource("ui://page")
        assert (await http.get("/")).status_code == 404
        (dist / "mcp").mkdir(parents=True)
        (dist / "web").mkdir()
        (dist / "mcp/index.html").write_text("<h1>MCP</h1>")
        (dist / "web/index.html").write_text("<h1>Web</h1>")
        (dist / "web/app.js").write_text("console.log('web')")
        [page] = (await client.read_resource("ui://page")).contents
        assert (page.text, page.mime_type) == ("<h1>MCP</h1>", APP_MIME_TYPE)
        home = await http.get("/")
        asset = await http.get("/app.js")
        assert (home.status_code, home.text) == (200, "<h1>Web</h1>")
        assert (asset.status_code, asset.text) == (200, "console.log('web')")


@asynchronous
async def test_only_a_tool_error_tells_the_caller_what_went_wrong(caplog):
    def fail(error):
        raise error

    def running(confirm, body):
        def run(confirmed: Confirmed[None]) -> dict[str, float]:
            """Run."""
            return body()

        return fn.write(confirm=confirm)(run)

    crash = RuntimeError("SECRET")
    archived = ToolError("Order 42 is archived.")
    for confirm, body, message in [
        (lambda ctx: ask("?"), lambda: fail(archived), "Order 42 is archived."),
        (lambda ctx: fail(archived), dict, "Order 42 is archived."),
        (lambda ctx: ask("?"), lambda: fail(crash), None),
        (lambda ctx: fail(crash), dict, None),
        (lambda ctx: "?", lambda: {"n": "SECRET"}, None),
        (lambda ctx: "?", lambda: {"n": float("nan")}, None),
    ]:
        async with connect(offering(running(confirm, body))) as client:
            result = await client.using(elicit=accept).call_tool("run")
        assert result.is_error
        said = result.content[0].text
        if message:
            assert said == message
        else:
            assert re.fullmatch(
                r"run failed\. .* have the cause, under [-\w]{36}\.", said
            )
            assert said in caplog.text
