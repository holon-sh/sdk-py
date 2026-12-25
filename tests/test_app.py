import asyncio
import contextlib
import enum
import functools
import importlib
import json
import math
import re
import tempfile
from collections import Counter, OrderedDict
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta, timezone
from decimal import Decimal
from operator import attrgetter, methodcaller
from pathlib import Path
from types import SimpleNamespace
from typing import Annotated, Any, Literal
from uuid import UUID

import httpx2
import pytest
from generated import generated
from helpers import asynchronous, served
from jsonschema import validate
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
    GetCoreSchemaHandler,
    JsonValue,
    PlainSerializer,
    RootModel,
    WithJsonSchema,
    computed_field,
)
from pydantic_core import core_schema
from typing_extensions import TypeAliasType, TypedDict

from holon._generated import compile_schema
from holon._generated import validate as validate_output
from holon.app import App, Context, ToolError, ask
from holon.client import App as Dependency
from holon.client import ToolCall
from holon.context import Caller, Principal, RequestContext, get_context
from holon.serve import App as Served
from holon.serve import _asgi, load
from holon.testing import ToolCallError, accept, connect, decline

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
    cents: Annotated[
        int, PlainSerializer(lambda cents: str(cents // 100), return_type=str)
    ]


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


class _TimeConstraint:
    def __init__(self, tz_constraint: Literal["aware", "naive"]) -> None:
        self.tz_constraint = tz_constraint

    def __get_pydantic_core_schema__(
        self, source: Any, handler: GetCoreSchemaHandler
    ) -> core_schema.CoreSchema:
        schema = handler(source)
        schema["tz_constraint"] = self.tz_constraint
        return schema


AwareTime = Annotated[time, _TimeConstraint("aware")]
NaiveTime = Annotated[time, _TimeConstraint("naive")]


class KeyColor(enum.Enum):
    RED = "red"
    BLUE = "blue"


class IntKey(enum.IntEnum):
    ONE = 1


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
    def look_up(
        ctx: Context, name: Annotated[str, Field(description="Whose.")], item: Item
    ) -> Item:
        """Look an item up."""
        return item

    @app.fn.write(destructive=False, idempotent=True)
    def rename(name: str) -> str:
        """Rename."""
        return name

    @app.fn(confirm=lambda ctx: ask("Clear?"))
    def clear() -> None:
        """Clear."""

    listed = {tool.name: tool for tool in await app.server.list_tools()}
    described = {
        name: (tool.meta["sh.holon/fn"], tool.annotations.model_dump(exclude_none=True))
        for name, tool in listed.items()
    }
    assert described == {
        "look_up": (
            {"effect": "read", "confirm": False},
            {"read_only_hint": True},
        ),
        "rename": (
            {"effect": "write", "confirm": False},
            {
                "read_only_hint": False,
                "destructive_hint": False,
                "idempotent_hint": True,
            },
        ),
        "clear": (
            {"effect": "destructive", "confirm": True},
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
            result = await client.call_tool("give")
        assert not result.is_error, result
        assert "SECRET" not in result.model_dump_json()
        assert result.structured_content == content
        [tool] = await app.server.list_tools()
        validate(content, tool.output_schema)
        shown = content.get("result", content)
        assert result.content[0].text == json.dumps(shown)
    app, _ = returning(Wallet, Wallet([{"number": "4242", "secret": "SECRET"}]))
    async with connect(app) as client:
        assert (await client.call_tool("give")).is_error


@asynchronous
async def test_arguments_are_what_the_schema_says_or_refused():
    received = []
    app = offering()
    uid = "12345678-1234-5678-1234-567812345678"

    default_uid = UUID(uid)
    default_at = datetime.fromisoformat("2026-01-01T12:00:00Z")
    default_day = date(2026, 1, 1)
    default_clock = time(12, 0, 0, tzinfo=UTC)

    @app.fn.write
    def order(
        n: Annotated[int, Field(le=10**18 + 100)],
        item: Item,
        tags: set[str],
        by_id: dict[UUID, str],
        tagged: dict[Annotated[str, Field(pattern=r"^k[0-9]+$")], int],
        custom_enum: dict[Annotated[str, WithJsonSchema({"enum": ["x", "y"]})], int],
        custom_const: dict[Annotated[str, WithJsonSchema({"const": "only"})], int],
        unicode_keys: Annotated[
            dict[str, Any],
            WithJsonSchema(
                {
                    "anyOf": [
                        {
                            "type": "object",
                            "properties": {
                                "config1": {
                                    "const": {"patternProperties": {r"^\p{L}+$": 1}}
                                }
                            },
                        },
                        {
                            "$schema": "https://json-schema.org/draft/2020-12/schema",
                            "type": "object",
                            "patternProperties": {r"^\p{L}+$": {"type": "integer"}},
                        },
                        {
                            "$schema": "https://example.com/custom-2020-12",
                            "type": "object",
                            "properties": {"custom1": {"type": "integer"}},
                        },
                    ],
                    "unevaluatedProperties": False,
                }
            ),
        ],
        payment: Annotated[
            dict[str, Any],
            WithJsonSchema(
                {
                    "type": "object",
                    "properties": {"amount": {"type": "number"}},
                    "if": {
                        "$schema": "https://json-schema.org/draft/2020-12/schema",
                        "properties": {"amount": {"multipleOf": 0.1}},
                    },
                    "then": {
                        "properties": {
                            "memo": {"type": "string"},
                            "currency": {"type": "string"},
                        },
                        "required": ["currency"],
                    },
                    "unevaluatedProperties": False,
                }
            ),
        ],
        scoped_items: Annotated[
            list[int],
            WithJsonSchema(
                {
                    "$id": "https://example.com/arr.json",
                    "type": "array",
                    "$defs": {"check": {"type": "string"}},
                    "if": {
                        "$id": "local.json",
                        "$defs": {"check": {"prefixItems": [{"type": "integer"}]}},
                        "$dynamicRef": "#/$defs/check",
                    },
                    "then": {"minItems": 1},
                    "else": {"prefixItems": [{"type": "integer"}]},
                    "unevaluatedItems": False,
                }
            ),
        ],
        wrap: Literal["none", "null"] = "none",
        uid: UUID = default_uid,
        at: AwareDatetime = default_at,
        day: date = default_day,
        clock: AwareTime = default_clock,
        email: Annotated[
            str, Field(json_schema_extra={"format": "email", "minLength": 10})
        ] = "alice@example.com",
        kg: Annotated[float, Field(multiple_of=0.01)] = 4.35,
        ratio: int | float = 1,  # noqa: PYI041
        label: Annotated[str, Field(pattern=r"^\p{L}+$")] = "André",
    ) -> str:
        """Order."""
        received.append((n, item, wrap, kg, ratio))
        return "ordered"

    sent = {
        "n": 7,
        "item": {"name": "lamp"},
        "tags": ["a", "b"],
        "by_id": {uid: "ok"},
        "tagged": {"k1": 1},
        "custom_enum": {"x": 1},
        "custom_const": {"only": 1},
        "unicode_keys": {"É": 1},
        "payment": {"amount": 0.35},
        "scoped_items": [1],
    }
    async with connect(app) as client:
        for wrong in [
            {"n": "SECRET"},
            {"n": True},
            {"n": 1.0000000000000002e18},
            {"item": {"name": "lamp", "qyt": 2}},
            {"extra": "SECRET"},
            {"tags": ["dup", "dup"]},
            {"tags": '["dup", "dup"]'},
            {"uid": "12345678123456781234567812345678"},
            {"uid": f"urn:uuid:{uid}"},
            {"uid": "12345678-1234-5678-1234-5678-12345678"},
            {"at": "1778371200.0e-0"},
            {"at": "2026-01-01_12:00:00Z"},
            {"at": "2026-01-01T12:00Z"},
            {"at": "2026-01-01T12:00:00"},
            {"at": "2026-02-29T12:00:00Z"},
            {"at": "2026-01-01T25:00:00Z"},
            {"day": "1778371200"},
            {"day": "2026-02-30"},
            {"clock": "12:00"},
            {"clock": "12:00:00"},
            {"clock": "12:00Z"},
            {"clock": "25:00:00Z"},
            {"email": "SECRET"},
            {"email": "a@b.c"},
            {"email": "aaaaaaaaa@"},
            {"email": "@example.com"},
            {"email": "user@bad..example.com"},
            {"email": "user@[999.0.0.1]"},
            {"email": "user@[IPv6:fe80::1%eth0]"},
            {"kg": 4.355},
            {"by_id": {"12345678123456781234567812345678": "ok"}},
            {"tagged": {"bad": 1}},
            {"custom_enum": {"z": 1}},
            {"custom_const": {"other": 1}},
            {"unicode_keys": {"123": 1}},
            {"unicode_keys": {"custom1": 1, "bad1": 2}},
            {"payment": {"amount": 0.3, "memo": "sale"}},
            {"payment": {"amount": 0.35, "memo": "sale"}},
            {"scoped_items": []},
            {"scoped_items": [1, 2]},
            {"label": "123"},
        ]:
            refused = await client.call_tool("order", {**sent, **wrong})
            assert refused.is_error, wrong
            said = refused.content[0].text
            assert said.startswith(f"Invalid arguments: {next(iter(wrong))}"), said
            assert not re.search("SECRET|orderArguments|https://", said)
        assert received == []
        for right in [
            {"n": 1.0000000000000001e18, "tags": ["a", "b"], "by_id": {uid: "ok"}},
            {"item": '{"name": "lamp", "qty": 1.0}', "tagged": {"k1": 1}},
            {
                "wrap": "null",
                "at": "2024-02-29T12:00:00.25+02:00",
                "clock": "12:00:00.25+02:00",
                "email": '"a b"@example.com',
                "kg": -0.0,
                "ratio": 1.0,
                "unicode_keys": {
                    "É": 1,
                    "config1": {"patternProperties": {r"^\p{L}+$": 1}},
                },
                "label": "Zoë",
            },
            {"email": "user@[192.0.2.1]", "custom_enum": {"x": 1}},
            {
                "email": "user@[IPv6:2001:db8::1]",
                "custom_const": {"only": 1},
                "unicode_keys": {"custom1": 1},
                "payment": {"amount": 0.3, "memo": "sale", "currency": "USD"},
            },
        ]:
            assert not (await client.call_tool("order", {**sent, **right})).is_error
    with pytest.raises(ToolError, match="Invalid arguments"):
        await app.server.call_tool("order", {**sent, "kg": float("inf")})
    lamp = Item(name="lamp")
    assert [(n, it, w) for n, it, w, _, _ in received] == [
        (10**18 + 100, lamp, "none"),
        (7, lamp, "none"),
        (7, lamp, "null"),
        (7, lamp, "none"),
        (7, lamp, "none"),
    ]
    assert math.copysign(1.0, received[2][3]) == -1.0
    assert type(received[2][4]) is float

    visits = 0

    class Node(dict[str, Any]):
        def __getitem__(self, key: str) -> Any:
            nonlocal visits
            visits += 1
            return super().__getitem__(key)

    deep: dict[str, Any] = Node({"É": 0})
    for depth in range(1, 20):
        deep = Node({"É": depth, str(depth): deep})
    recursive = compile_schema(
        {
            "type": "object",
            "patternProperties": {r"^\p{L}+$": {"type": "integer"}},
            "unevaluatedProperties": {"$ref": "#"},
        }
    )
    assert list(recursive.iter_errors(deep)) == []
    assert visits < 100
    scoped = compile_schema(
        {
            "type": "object",
            "$defs": {"test": {"required": ["missing"]}},
            "if": {
                "$id": "local",
                "$defs": {"test": {"properties": {"x": {"type": "integer"}}}},
                "$ref": "#/$defs/test",
            },
            "then": {"properties": {"ok": {"type": "boolean"}}, "required": ["ok"]},
            "else": {"properties": {"x": {"type": "integer"}}},
            "unevaluatedProperties": False,
        }
    )
    assert list(scoped.iter_errors({"x": 1, "ok": True})) == []
    assert list(scoped.iter_errors({"x": 1}))
    assert list(scoped.iter_errors({"x": 1, "ok": True, "extra": 2}))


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

    def calling(ctx: Context) -> str | None:
        return ctx.caller.app if ctx.caller else None

    @app.fn.read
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
        with pytest.raises(TypeError, match="this app's fn"):
            await ada.call(returning(None)[1])
        for client, seen in [
            (ada, "ada mail"),
            (ada.as_({"subject": "eve"}), "eve mail"),
            (ada.as_(None, caller=None), "None None"),
        ]:
            assert await client.call(who) == {"value": seen}
        shop = offering()
        eve = ada.as_({"subject": "eve"})
        orders = Dependency(
            {"name": "shop", "version": "1"}, "orders", bindings={"orders": eve.binding}
        )

        @shop.fn.read
        async def relay() -> Text:
            """Ask another app who calls it."""
            asked = await orders.call_tool(ToolCall(app="orders", name="who"))
            return asked.structured_content

        async with connect(shop, principal={"subject": "bob"}) as bob:
            assert await bob.call(relay) == {"value": "eve mail"}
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


def spread(*it: str) -> str:
    """Spread."""
    return ""


def guarded(fn):
    @print
    @fn.read
    def find() -> str:
        """Find."""
        return ""


User = TypeAliasType("User", Annotated[str, Resolve(lambda: "ada")])


def colliding(schema: str, field_schema: str) -> str:
    """Take an argument whose name the SDK's model gives to another."""
    return schema


def kept(ctx: Context, it: str) -> str:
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
        (lambda fn: fn.write(fn.read(giving())), "already declared"),
        (lambda fn: (fn.read(giving()), fn.read(giving())), "another function"),
        (lambda _: late(), "before using app.server"),
        (lambda fn: fn.read(undocumented), "needs a docstring"),
        (lambda fn: fn.read(untyped), "write the type of it, return"),
        (lambda fn: fn.read(größe), "invalid characters"),
        (lambda fn: fn.read(spread), "arguments by name"),
        (lambda fn: fn.read(defaulted), "Annotated"),
        (lambda fn: fn.read(colliding), "no two share"),
        (lambda _: taking(Annotated[str, Field(validation_alias="x")]), "no two share"),
        (lambda _: taking(User | None), "callers would send the value"),
        (
            lambda _: taking(Annotated[int, Field(json_schema_extra={"minimum": "1"})]),
            "'1' is not",
        ),
        (
            lambda _: taking(
                Annotated[str, Field(json_schema_extra={"pattern": "[unclosed"})]
            ),
            "regex",
        ),
        (
            lambda _: returning(
                Annotated[int, Field(json_schema_extra={"minimum": "1"})]
            ),
            "'1' is not",
        ),
        (lambda fn: fn.read(bad_header), "x-mcp-header"),
        (lambda fn: fn.read(feeding), "an ordinary function"),
        (lambda _: taking(dict), r"arguments.it\[key\]: says nothing"),
        (lambda _: taking(Item | Untyped), "Untyped.anything: says nothing"),
        (lambda _: taking(tuple[int, Any]), "arguments.it: says nothing"),
        (lambda _: taking(Empty), "no members named"),
        (lambda _: taking(Open), "never extra ones"),
        (lambda _: taking(datetime), "AwareDatetime"),
        (lambda _: taking(time), "timezone offset"),
        (lambda _: taking(NaiveTime), "timezone offset"),
        (lambda _: taking(dict[int, str]), "string keys"),
        (lambda _: taking(dict[IntKey, str]), "string keys"),
        (lambda _: taking(dict[str | int, str]), "string keys"),
        (lambda _: taking(dict[Any, str]), "string keys"),
        (
            lambda _: taking(
                dict[Annotated[str, WithJsonSchema({"enum": ["a", 1]})], str]
            ),
            "string keys",
        ),
        (
            lambda _: taking(dict[Annotated[str, WithJsonSchema({"enum": []})], str]),
            "string keys",
        ),
        (
            lambda _: taking(dict[Annotated[str, WithJsonSchema({"const": 1})], str]),
            "string keys",
        ),
        (lambda _: taking(OrderedDict[int, str]), "string keys"),
        (lambda _: taking(Counter[int]), "string keys"),
        (lambda _: taking(Principal | None), "Holon identity"),
        (lambda _: taking(RequestContext), "Holon identity"),
        (lambda _: taking(dict[str, Caller]), "Holon identity"),
        (lambda _: returning(Iterable[str]), "read too late"),
        (lambda _: returning(list), r"returns.result\[\]: says nothing"),
        (lambda _: returning(Untyped), "returns.anything: says nothing"),
        (lambda _: returning(dict[str, datetime]), "AwareDatetime"),
        (lambda _: returning(dict[str, time]), "timezone offset"),
        (lambda _: returning(dict[int, str]), "string keys"),
        (
            lambda fn: fn.write(confirm=lambda ctx: ask("?"))(loading),
            "takes no Resolve",
        ),
        (lambda fn: fn.write(confirm=lambda it: ask("?"))(kept), "first positional"),
        (
            lambda fn: fn.write(confirm=lambda *, ctx: ask("?"))(kept),
            "first positional",
        ),
        (
            lambda fn: fn.write(confirm=lambda ctx, *it: ask("?"))(kept),
            "the function's",
        ),
        (lambda fn: fn.write(confirm=True)(giving()), "confirm must be"),
        (guarded, "outermost"),
        (lambda fn: fn.read(meta={"sh.holon/fn": {}})(giving()), "meta cannot"),
        (lambda fn: fn.read(page=True)(giving()), "has no page="),
    ],
)
def test_a_function_that_cannot_be_offered_is_refused_where_it_is_declared(
    declare, message
):
    with pytest.raises(TypeError, match=message):
        declare(offering().fn)


@asynchronous
async def test_aware_time_and_constrained_dict_keys_emit_matching_schemas():
    for annotation, expected_names in [
        (dict[UUID, str], {"type": "string", "format": "uuid"}),
        (
            dict[Annotated[str, Field(pattern=r"^k[0-9]+$")], int],
            {"type": "string", "pattern": r"^k[0-9]+$"},
        ),
        (
            dict[Annotated[str, Field(min_length=2, max_length=5)], str],
            {"type": "string", "minLength": 2, "maxLength": 5},
        ),
        (dict[Literal["a", "b"], int], {"type": "string", "enum": ["a", "b"]}),
        (
            dict[Annotated[str, WithJsonSchema({"enum": ["x", "y"]})], int],
            {"enum": ["x", "y"]},
        ),
        (
            dict[Annotated[str, WithJsonSchema({"const": "only"})], int],
            {"const": "only"},
        ),
        (dict[KeyColor, str], {"$ref": "#/$defs/KeyColor"}),
        (dict[str, int], None),
    ]:
        prop = taking(annotation).__holon__.parameters["properties"]["it"]
        assert prop.get("propertyNames") == expected_names
        assert "patternProperties" not in prop and "additionalProperties" in prop

    app = offering()

    @app.fn.read
    def schedule(at: AwareTime) -> AwareTime:
        """Echo an offset-bearing time."""
        return at

    [tool] = await app.server.list_tools()
    assert tool.input_schema["properties"]["at"] == {"type": "string", "format": "time"}
    assert tool.output_schema["properties"]["result"] == {
        "type": "string",
        "format": "time",
    }

    noon = time(12, 30, 0, tzinfo=UTC)
    offset = time(12, 30, 0, tzinfo=timezone(timedelta(hours=2)))
    listed = tool.model_dump(mode="json", by_alias=True, exclude_none=True)
    async with connect(app) as client:
        assert await client.call(schedule, at=noon) == noon
        assert (await client.call_tool("schedule", {"at": "12:30:00"})).is_error
        peer = Dependency(
            {"name": "caller", "version": "1"},
            "sched",
            generated(listed),
            {"sched": client.binding},
        )
        for sent_at in ("12:30:00Z", offset.isoformat()):
            assert await peer.tools.schedule(at=sent_at) == {"result": sent_at}
    draft3 = generated(
        {
            "name": "legacy",
            "inputSchema": {"type": "object"},
            "outputSchema": {
                "$schema": "http://json-schema.org/draft-03/schema#",
                "type": "object",
                "properties": {
                    "at": {"type": "string", "format": "time"},
                    "ip": {"type": "string", "format": "ip-address"},
                },
            },
        }
    )
    validate_output(draft3, "legacy", {"at": "12:30:00", "ip": "127.0.0.1"}, "result")
    with pytest.raises(ValueError, match="Invalid result"):
        validate_output(draft3, "legacy", {"at": "12:30:00", "ip": "bad"}, "result")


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
    wipe = declared(app.fn, "wipe", lambda: changed.append("everything"))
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

    async def confirm(ctx):
        reprice()

    @app.fn.write(confirm=confirm)
    def remove() -> None:
        """Remove."""

    @app.fn.write(destructive=False, confirm=lambda ctx: ask("Tidy?"))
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
            result = await client.using(elicit=accept).call_tool(function.__name__)
            shown = f"{function.__name__} failed."
            assert [part.text.partition(" The")[0] for part in result.content] == (
                ["null"] if function is hide else [shown]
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
    app = offering()

    @app.fn.write
    def reserve(quantity: int) -> None:
        """Reserve lamps."""
        stock["lamp"] -= quantity

    @app.fn
    def clear() -> None:
        """Clear the stock."""
        stock.clear()

    listed = [
        tool.model_dump(mode="json", by_alias=True, exclude_none=True)
        for tool in await app.server.list_tools()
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

        await declare(offering().fn)(order)()

    read, adding = attrgetter("read"), methodcaller("write", destructive=False)
    reading = (
        "order is declared read and called catalog.reserve, which is not read-only"
    )
    writing = "order is declared destructive=False and called catalog.clear, which may be destructive"
    async with served(_asgi(Served(app.server))) as origin:
        monkeypatch.setenv("CATALOG_MCP_URL", f"{origin}/mcp")
        for declare, call, refusal in [
            (read, lambda: catalog.tools.reserve(quantity=1), reading),
            (
                read,
                lambda: catalog.as_app().start_task(tools.reserve, None, quantity=1),
                reading,
            ),
            (adding, lambda: catalog.call_tool(tools.clear), writing),
        ]:
            with pytest.raises(RuntimeError, match=refusal):
                await order(declare, call)
        assert stock == {"lamp": 2}

        await order(adding, lambda: catalog.tools.reserve(quantity=1))
        await order(read, lambda: lenient.tools.reserve(quantity=1))
        assert stock == {"lamp": 0}
        await order(read, lenient.tools.clear)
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
        return question

    def delete(ctx: Context, names: list[str], id: str = "r1") -> Text:
        """Delete."""
        assert ctx.principal.actor == ACTOR
        ran.append("delete")
        return {"value": f"{names} {id}"}

    def asked_first():
        app = offering()
        app.fn.write(confirm=confirm)(delete)
        return connect(app, principal=ADA, caller=Caller("mail", "s1"))

    async with asked_first() as ada, asked_first() as ada_at_another_app:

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
        assert done.structured_content == {"value": "['a'] r1"}
        assert ran == ["delete"]


@asynchronous
async def test_a_confirmation_asks_for_typed_text_or_nothing():
    slugs = {"p1": "tea-shop"}
    app = offering()

    def confirm(ctx: RequestContext, id: str):
        return ask(f"Delete {id}?", typed=slugs[id]) if id in slugs else None

    @app.fn(confirm=confirm)
    def delete(id: str) -> str:
        """Delete."""
        return slugs.pop(id, "nothing")

    async with connect(app) as client:

        async def typing(text, asked):
            typed = ElicitResult(action="accept", content={"confirmation": text})
            return await client.call_tool(
                "delete",
                {"id": "p1"},
                input_responses={"confirm:delete": typed},
                request_state=asked.request_state,
            )

        def form(asked):
            return asked.input_requests["confirm:delete"].params.requested_schema

        asked = await client.call_tool("delete", {"id": "p1"})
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

    @app.fn(confirm=lambda ctx: "Delete?" if asking else None)
    def delete() -> None:
        """Delete."""
        ran.append("delete")

    async with connect(app) as client:

        async def answer(reply):
            return await client.call_tool(
                "delete",
                input_responses={"confirm:delete": reply},
                request_state=asked.request_state,
            )

        asked = await client.call_tool("delete")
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
async def test_a_client_on_the_older_protocol_is_asked_once():
    seen = []

    async def answer(_, asked):
        seen.append(asked.message)
        return YES if asked.message == "a?" else ElicitResult(action="decline")

    app = offering()
    app.fn.write(confirm=lambda ctx, it: ask(f"{it}?"))(kept)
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


@asynchronous
async def test_a_test_answers_a_confirmation():
    app = offering()
    give = app.fn.read(giving(None))

    @app.fn.write(confirm=lambda ctx, from_: f"Remove {from_}?")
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
            (other.call_tool("remove", {"from": "a"}), AssertionError, "Remove a"),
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
    flat = tmp_path / "flat"
    async with Client(offering(page=flat).server) as client:
        with pytest.raises(MCPError, match="The app's page has not been built."):
            await client.read_resource("ui://page")
        flat.mkdir()
        (flat / "index.html").write_text("<h1>Orders</h1>")
        [page] = (await client.read_resource("ui://page")).contents
        assert (page.text, page.mime_type) == ("<h1>Orders</h1>", APP_MIME_TYPE)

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
    class PositiveCount(BaseModel):
        count: Annotated[int, Field(ge=1)]

    class MismatchedSerializer(BaseModel):
        value: Annotated[int, PlainSerializer(lambda v: str(v))]

    def fail(error):
        raise error

    def mutated() -> PositiveCount:
        item = PositiveCount(count=1)
        item.count = -999
        return item

    def running(body, annotation=dict[str, float]):
        app = offering()

        def run():
            """Run."""
            return body()

        run.__annotations__ = {"return": annotation}
        app.fn.read(run)
        return app

    for annotation, body, message in [
        (
            dict[str, float],
            lambda: fail(ToolError("Order 42 is archived.")),
            "Order 42 is archived.",
        ),
        (dict[str, float], lambda: fail(RuntimeError("SECRET")), None),
        (dict[str, float], lambda: {"n": "SECRET"}, None),
        (dict[str, float], lambda: {"n": float("nan")}, None),
        (PositiveCount, mutated, None),
        (PositiveCount, lambda: PositiveCount.model_construct(count=-5), None),
        (list[PositiveCount], lambda: [mutated()], None),
        (
            Annotated[str, Field(json_schema_extra={"format": "email"})],
            lambda: "SECRET",
            None,
        ),
        (MismatchedSerializer, lambda: MismatchedSerializer(value=7), None),
    ]:
        caplog.clear()
        async with connect(running(body, annotation)) as client:
            result = await client.call_tool("run")
        assert result.is_error
        assert result.structured_content is None
        said = result.content[0].text
        if message:
            assert said == message
        else:
            assert re.fullmatch(
                r"run failed\. .* have the cause, under [-\w]{36}\.", said
            )
            assert "SECRET" not in said
            assert said in caplog.text
