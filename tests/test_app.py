import asyncio
import contextlib
import functools
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from enum import Enum
from types import SimpleNamespace
from typing import Annotated, Any, Literal
from uuid import UUID

import pytest
from generated import generated
from helpers import asynchronous, served
from mcp import Client
from mcp.server.apps import APP_MIME_TYPE
from mcp.server.mcpserver import Context as McpContext
from mcp.server.mcpserver import Resolve
from mcp.shared.exceptions import MCPError
from mcp.types import ElicitResult, InputRequiredResult
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator
from typing_extensions import TypeAliasType, TypedDict

from holon.app import App, Confirmed, Context, ToolError, ask, fn
from holon.client import App as Dependency
from holon.context import Caller, Principal, RequestContext, get_context
from holon.serve import App as Served
from holon.serve import _asgi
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
    @fn.read(page=True, title="Look up", meta={"x-team": "sales"})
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
    assert shown.meta["ui"] == {"resourceUri": "ui://page"}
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
        "names": ["a"],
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
        names: list[str],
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
            {"at": "2026"},
            {"item": {"name": "lamp", "qyt": 2}},
            {"window": {"start": "2026-05-10", "end": "2026-05-01"}},
            {"extra": "SECRET"},
        ]:
            refused = await client.call_tool("order", {**sent, **wrong})
            assert refused.is_error, wrong
            assert next(iter(wrong)) in refused.content[0].text
            assert "SECRET" not in refused.content[0].text
        with pytest.raises(ToolError):
            await app.call_tool("order", {**sent, "price": float("inf")})
        assert received == []
        assert not (await client.call_tool("order", sent)).is_error
    assert received == [(Color.RED, UUID(sent["uid"]), Item(name="lamp"), 1.5)]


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
    def given(item: Item, order: Order) -> str:
        """Say what was sent."""
        return f"{item.model_fields_set} {order['order_id']}"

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
    async with connect(app, principal=ADA, caller=Caller("mail", "s1")) as ada:
        assert await ada.call(echo, stock, item=Item(name="lamp")) == stock
        assert await ada.call(given, Item(name="lamp"), {"order_id": "1"}) == (
            "{'name'} 1"
        )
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


def aliased(it: Annotated[str, Field(alias="other")]) -> str:
    """Aliased."""
    return it


def colliding(schema: str, field_schema: str) -> str:
    """Take an argument whose name the SDK's model gives to another."""
    return schema


def unasked(confirmed: Confirmed[None]) -> str:
    """Take a proof that no question gives."""
    return ""


def proven(confirmed: Confirmed[None], it: str) -> str:
    """Take a proof."""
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
        (lambda: fn.read(aliased), "a parameter's own name"),
        (lambda: fn.read(colliding), "a parameter's own name"),
        (lambda: fn.read(bad_header), "x-mcp-header"),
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

    @fn.write
    async def restock() -> None:
        """Restock."""
        changed.append("stock")

    def decorated(function):
        return functools.wraps(function)(lambda: function())

    @fn.read
    @decorated
    async def browse() -> None:
        """Start a write and return at once."""
        left_behind.append(asyncio.create_task(restock()))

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
        (remove, f"remove's confirm {price_changed}"),
        (browse, "browse is declared read and called restock, which is declared write"),
        (tidy, "tidy is declared write and called wipe, which is declared destructive"),
        (retire, "remove asks its caller first, so it runs only as a tool call"),
    ]
    async with connect(offering(watch, *(function for function, _ in rows))) as client:
        for function, refusal in rows:
            caplog.clear()
            result = await client.using(elicit=accept).call_tool(function.__name__)
            shown = f"Error executing tool {function.__name__}"
            assert [part.text for part in result.content] == (
                [] if function is hide else [shown]
            )
            logged = [each.message for each in caplog.records if "holon" in each.name]
            assert (logged, changed) == ([refusal], [])
        await client.call(watch)
        released.set()
        await left_behind[0]
        assert changed == ["price"]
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
    annotations = {tool["name"]: tool["annotations"] for tool in listed}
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
    writing = "order is declared write and called catalog.clear, which is destructive"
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
async def test_a_confirmation_expires():
    app = offering(
        fn.write(confirm=lambda ctx, it: ask(f"{it}?"))(proven), confirm_within=0.05
    )
    async with connect(app) as client:
        asked = await client.call_tool("proven", {"it": "a"})
        await asyncio.sleep(0.1)
        with pytest.raises(MCPError, match="Invalid or expired requestState"):
            await client.call_tool(
                "proven",
                {"it": "a"},
                input_responses=dict.fromkeys(asked.input_requests, YES),
                request_state=asked.request_state,
            )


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


@asynchronous
async def test_a_test_answers_a_confirmation():
    remove = fn.write(confirm=lambda ctx, it: ask(f"Remove {it}?"))(proven)
    async with connect(offering(remove, fine)) as client:
        assert await client.confirm("Remove a?").call(remove, it="a") == "a"
        assert await client.using(elicit=accept).call(remove, it="a") == "a"
        for refused, error, message in [
            (client.call(remove, it="a"), ToolCallError, "Remove a?"),
            (client.using(elicit=decline).call(remove, it="a"), ToolCallError, "not c"),
            (client.confirm("Other?").call(remove, it="a"), AssertionError, "Remove a"),
            (client.confirm("Any?").call(fine), AssertionError, "without asking"),
        ]:
            with pytest.raises(error, match=message):
                await refused
    with pytest.raises(pytest.fail.Exception, match="the test's own"):
        async with connect(offering(fine)):
            pytest.fail("the test's own")


@asynchronous
async def test_the_page_is_served_once_it_is_built(tmp_path):
    async with Client(offering(page=tmp_path)) as client:
        with pytest.raises(MCPError, match="The app's page has not been built."):
            await client.read_resource("ui://page")
        (tmp_path / "index.html").write_text("<h1>Orders</h1>")
        [page] = (await client.read_resource("ui://page")).contents
        assert (page.text, page.mime_type) == ("<h1>Orders</h1>", APP_MIME_TYPE)


@asynchronous
async def test_only_a_tool_error_tells_the_caller_what_went_wrong():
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
        (lambda ctx: ask("?"), lambda: fail(archived), "run: Order 42 is archived."),
        (lambda ctx: fail(archived), dict, "run: Order 42 is archived."),
        (lambda ctx: ask("?"), lambda: fail(crash), "run"),
        (lambda ctx: fail(crash), dict, "run"),
        (lambda ctx: ask("?"), lambda: {"n": "SECRET"}, "run"),
        (lambda ctx: ask("?"), lambda: {"n": float("nan")}, "run"),
    ]:
        async with connect(offering(running(confirm, body))) as client:
            result = await client.using(elicit=accept).call_tool("run")
        assert result.is_error
        assert result.content[0].text == f"Error executing tool {message}"
