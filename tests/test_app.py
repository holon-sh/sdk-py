from __future__ import annotations

import asyncio
import functools
import inspect
import logging
import math
import sys
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal
from enum import Enum
from pathlib import Path
from typing import (
    Annotated,
    Any,
    Generic,
    Literal,
    NotRequired,
    Required,
    TypedDict,
    TypeVar,
)
from uuid import UUID

import httpx2
import pytest
from mcp import Client
from mcp.client.session import ClientRequestContext
from mcp.server import MCPServer
from mcp.server.apps import APP_MIME_TYPE
from mcp.server.auth.middleware.auth_context import get_access_token
from mcp.server.mcpserver import Context as McpContext
from mcp.server.mcpserver import Elicit, Resolve
from mcp.server.streamable_http import CONTENT_TYPE_JSON, CONTENT_TYPE_SSE
from mcp.shared.exceptions import MCPError
from mcp.shared.inbound import (
    MCP_METHOD_HEADER,
    MCP_NAME_HEADER,
    MCP_PROTOCOL_VERSION_HEADER,
)
from mcp.types import (
    CLIENT_CAPABILITIES_META_KEY,
    JSONRPC_VERSION,
    LATEST_PROTOCOL_VERSION,
    PROTOCOL_VERSION_META_KEY,
    CallToolResult,
    ElicitRequest,
    ElicitRequestParams,
    ElicitResult,
    InputRequiredResult,
    TextResourceContents,
)
from pydantic import (
    AfterValidator,
    AliasChoices,
    AliasPath,
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Discriminator,
    Field,
    NaiveDatetime,
    PlainSerializer,
    RootModel,
    Tag,
    WithJsonSchema,
    computed_field,
    field_serializer,
    field_validator,
    model_serializer,
    model_validator,
)
from pydantic.dataclasses import dataclass as pydantic_dataclass
from typing_extensions import ReadOnly, TypeAliasType

from holon.app import (
    App,
    Confirmed,
    Context,
    Prompt,
    ToolError,
    ask,
    function,
)
from holon.context import Caller, Principal, RequestContext
from holon.serve import App as ServeApp
from holon.serve import _asgi
from holon.testing import ToolCallError, accept, connect, decline

T = TypeVar("T")


def run(coro_fn: Callable[[], Awaitable[None]]) -> None:
    asyncio.run(asyncio.wait_for(coro_fn(), timeout=20))


def _ok(res: CallToolResult | InputRequiredResult) -> CallToolResult:
    assert isinstance(res, CallToolResult)
    assert not res.is_error
    return res


def _err(res: CallToolResult | InputRequiredResult) -> CallToolResult:
    assert isinstance(res, CallToolResult)
    assert res.is_error is True
    return res


def _app(
    name: str = "com.example/test",
    *,
    description: str = "Test app",
    **kwargs: Any,
) -> App:
    return App(name, version="0.1.0", description=description, **kwargs)


class Greeting(TypedDict):
    result: str


class HealthStatus(TypedDict):
    ok: bool
    caller_app: str | None
    caller_session: str | None


class Removed(TypedDict):
    removed: str
    item: str


@dataclass(frozen=True)
class OrderView:
    id: str
    item: str
    total_cents: int
    placed_at: AwareDatetime


@dataclass
class StoredOrder:
    id: str
    owner: str
    item: str
    total_cents: int
    placed_at: datetime
    internal_secret: str


@dataclass(frozen=True)
class Page(Generic[T]):
    items: list[T]
    total: int


class FoundOrder(TypedDict):
    found: Literal[True]
    order: OrderView


class MissingOrder(TypedDict):
    found: Literal[False]
    id: str


OrderLookup = TypeAliasType("OrderLookup", FoundOrder | MissingOrder)
ScoreMap = TypeAliasType("ScoreMap", Mapping[str, int])
AliasGreeting = TypeAliasType("AliasGreeting", Greeting)
EmptyAlias = TypeAliasType("EmptyAlias", None)


class Color(Enum):
    RED = "red"
    BLUE = "blue"


class SearchFilter(BaseModel):
    model_config = ConfigDict(strict=True)
    country: Annotated[str, Field(pattern=r"^[A-Z]{2}$")] | None = None
    limit: Annotated[int, Field(ge=1, le=100)] = 20


class LooseItem(BaseModel):
    """Omits extra='forbid' to verify App closes nested inputs without mutating this class."""

    qty: int = 1


class DeliveryWindow(BaseModel):
    id: str
    from_date: date
    to_date: date

    @model_validator(mode="after")
    def check_order(self) -> DeliveryWindow:
        if self.from_date > self.to_date:
            raise ValueError("from_date must be on or before to_date")
        return self


class StrictEvent(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")
    id: str
    at: AwareDatetime
    uid: UUID
    raw: bytes
    amount: Decimal


class SerializedAliasOut(BaseModel):
    order_id: str = Field(serialization_alias="orderId")


class OrmAliasOut(BaseModel):
    order_id: str = Field(alias="orderId")


@dataclass
class OrmOrderRow:
    order_id: str
    password_hash: str


class ExcludedFieldOut(BaseModel):
    id: str
    secret: str = Field(exclude=True)


class UserPublic(BaseModel):
    id: str


class UserRow(UserPublic):
    password_hash: str


class EmptyTD(TypedDict):
    pass


class EmptyModel(BaseModel):
    pass


class OpenExtraModel(BaseModel):
    model_config = ConfigDict(extra="allow")
    x: int


class AllExcludedModel(BaseModel):
    secret: str = Field(exclude=True)


class NaiveDtModel(BaseModel):
    at: datetime


class NaiveOnlyModel(BaseModel):
    at: NaiveDatetime


class DeletedItems(TypedDict):
    deleted: list[str]
    resource: str


class EchoOut(TypedDict):
    n: int
    flag: bool
    items: list[str]
    color: Color
    at: AwareDatetime
    uid: UUID


class CustomerTD(TypedDict):
    id: str
    name: str


class PartialMetaTD(TypedDict, total=False):
    tag: Required[str]
    note: str


class NestedOrderTD(TypedDict):
    order_id: str
    customer: Annotated[CustomerTD, Field(description="Primary customer.")]
    watchers: list[CustomerTD]
    backup: NotRequired[CustomerTD | None]
    meta: PartialMetaTD


class CyclicNodeTD(TypedDict):
    id: str
    child: NotRequired[CyclicNodeTD]


class DefaultSerAliasOut(BaseModel):
    order_id: str = Field("unknown", serialization_alias="orderId")


class ValidationAliasInput(BaseModel):
    user_id: str = Field(validation_alias="userId")


class DefaultedValAliasInput(BaseModel):
    user_id: str = Field("guest", validation_alias="userId")


class CrossedAliasTransfer(BaseModel):
    source: str = Field(serialization_alias="destination")
    destination: str = Field(serialization_alias="source")


class MultiChoiceAliasInput(BaseModel):
    user_id: str = Field(
        validation_alias=AliasChoices("userId", "legacyId"),
        serialization_alias="userId",
    )


class OverlapByNameInput(BaseModel):
    model_config = ConfigDict(validate_by_name=True)
    source: str = Field(alias="destination")
    destination: str = Field(alias="target")


class NestedDetailsSym(BaseModel):
    model_config = ConfigDict(validate_by_name=True)
    identifier: int = Field(alias="id")


class NestedAliasPrecedenceInput(BaseModel):
    user_id: int = Field(
        validation_alias=AliasChoices(AliasPath("details", "id"), "userId"),
        serialization_alias="userId",
    )
    details: NestedDetailsSym


class DiscCompA(BaseModel):
    model_config = ConfigDict(extra="forbid")
    kind: Literal["a"] = "a"
    x: int

    @computed_field  # type: ignore[prop-decorator]
    @property
    def double_x(self) -> int:
        return self.x * 2


class DiscCompB(BaseModel):
    model_config = ConfigDict(extra="forbid")
    kind: Literal["b"] = "b"
    y: int


def _pick_disc_kind(v: Any) -> str:
    return (
        str(getattr(v, "kind", ""))
        if isinstance(v, BaseModel)
        else (str(v.get("kind", "")) if isinstance(v, Mapping) else "")
    )


class LabeledCompModel(BaseModel):
    model_config = ConfigDict(extra="forbid")
    label: str

    @computed_field  # type: ignore[prop-decorator]
    @property
    def label_len(self) -> int:
        return len(self.label)


def _lower_label(v: LabeledCompModel | DiscCompB) -> LabeledCompModel | DiscCompB:
    return (
        v.model_copy(update={"label": v.label.lower()})
        if isinstance(v, LabeledCompModel)
        else v
    )


def _title_label(v: LabeledCompModel | DiscCompB) -> LabeledCompModel | DiscCompB:
    return (
        v.model_copy(update={"label": v.label.capitalize()})
        if isinstance(v, LabeledCompModel)
        else v
    )


InnerHookedCompUnion = TypeAliasType(
    "InnerHookedCompUnion",
    Annotated[LabeledCompModel | DiscCompB, AfterValidator(_lower_label)],
)


class AliasedComputedOrderTD(TypedDict):
    order_id: Annotated[str, Field(alias="orderId")]
    detail: StrictComputedModel


class OtherNoteTD(TypedDict):
    note: str


class CompVariantA(BaseModel):
    model_config = ConfigDict(extra="forbid")
    x: int

    @computed_field  # type: ignore[prop-decorator]
    @property
    def y(self) -> int:
        return self.x * 2


class CompVariantB(BaseModel):
    model_config = ConfigDict(extra="forbid")
    y: int

    @computed_field  # type: ignore[prop-decorator]
    @property
    def x(self) -> int:
        return self.y // 2


class CompVariantC(BaseModel):
    model_config = ConfigDict(extra="forbid")
    y: int

    @computed_field  # type: ignore[prop-decorator]
    @property
    def x(self) -> int:
        return self.y + 100


def _neg_as_str(value: int) -> int | str:
    return str(value) if value < 0 else value


class CustomSerializedInput(BaseModel):
    tag: str

    @field_serializer("tag")
    def serialize_tag(self, value: str) -> str:
        return value.upper()


class ReversedListInput(BaseModel):
    items: list[int]

    @field_serializer("items")
    def reverse_items(self, value: list[int]) -> list[int]:
        return list(reversed(value))


class StrictComputedModel(BaseModel):
    model_config = ConfigDict(extra="forbid")
    x: int

    @computed_field  # type: ignore[prop-decorator]
    @property
    def double_x(self) -> int:
        return self.x * 2


@pydantic_dataclass(config=ConfigDict(extra="forbid"))
class StrictComputedDC:
    x: int

    @computed_field(alias="doubleX")  # type: ignore[prop-decorator]
    @property
    def double_x(self) -> int:
        return self.x * 2


class OuterComputedEnvelope(BaseModel):
    model_config = ConfigDict(extra="forbid")
    child: StrictComputedModel
    dc: StrictComputedDC


class AccountRef(BaseModel):
    id: int = Field(alias="accountId")


class WorkspaceRef(BaseModel):
    id: int = Field(alias="workspaceId")


class AliasedContact(BaseModel):
    user_id: str = Field(alias="userId")


class OptionalContactTD(TypedDict):
    primary: Required[AliasedContact]
    backup: NotRequired[AliasedContact]
    audit: NotRequired[ReadOnly[AliasedContact]]


@pydantic_dataclass
class AliasedPydanticDC:
    user_id: int = Field(alias="userId")


class RootEntry(BaseModel):
    item_id: int = Field(alias="itemId")


class RootEntryList(RootModel[list[RootEntry]]):
    pass


class RootEntryListOut(BaseModel):
    entries: RootEntryList


class AccountPayloadTD(TypedDict):
    ref: AccountRef


class WorkspacePayloadTD(TypedDict):
    ref: WorkspaceRef
    note: NotRequired[str]


class IntValOut(BaseModel):
    x: int


class StrValOut(BaseModel):
    x: str


class Base64Payload(BaseModel):
    model_config = ConfigDict(ser_json_bytes="base64", val_json_bytes="base64")
    data: bytes = Field(alias="dataB64")


class Base64Envelope(BaseModel):
    child: Base64Payload


class Utf8ChildPayload(BaseModel):
    data: bytes = Field(alias="dataUtf8")


class Base64ParentEnvelope(BaseModel):
    model_config = ConfigDict(ser_json_bytes="base64", val_json_bytes="base64")
    outer: bytes
    child: Utf8ChildPayload


class BeforeValWithDt(BaseModel):
    at: AwareDatetime

    @model_validator(mode="before")
    @classmethod
    def passthrough(cls, value: Any) -> Any:
        return value


class SetTagsOut(BaseModel):
    tags: set[str]


class AwareStrippedToNaiveOut(BaseModel):
    at: AwareDatetime

    @field_serializer("at")
    def strip_tz(self, value: AwareDatetime) -> datetime:
        return value.replace(tzinfo=None)


class NaiveSerializedToStrOut(BaseModel):
    at: datetime

    @field_serializer("at")
    def as_label(self, value: datetime) -> str:
        return value.date().isoformat()


class ReversibleDateLabelOut(BaseModel):
    at: datetime

    @field_serializer("at")
    def as_label(self, value: datetime) -> str:
        return value.date().isoformat()

    @field_validator("at", mode="before")
    @classmethod
    def from_label(cls, value: object) -> object:
        if isinstance(value, str) and len(value) == 10:
            return datetime.fromisoformat(f"{value}T09:30:00")
        return value


class PendingJobOut(BaseModel):
    status: Literal["pending"] = "pending"


class CompletedJobLossyOut(BaseModel):
    status: Literal["completed"] = "completed"
    at: datetime

    @field_serializer("at")
    def as_label(self, value: datetime) -> str:
        return value.date().isoformat()


class ExcludedLossyDefaultOut(BaseModel):
    id: str
    at: datetime = Field(
        default=datetime(2026, 6, 1, 9, 30),  # noqa: DTZ001
        exclude=True,
    )

    @field_serializer("at")
    def as_label(self, value: datetime) -> str:
        return value.date().isoformat()


def _cents_to_dollars(value: int) -> str:
    return str(value // 100)


class DollarAmountsOut(BaseModel):
    amounts: list[Annotated[int, PlainSerializer(_cents_to_dollars, return_type=str)]]


class ModelSerLossyOut(BaseModel):
    x: int

    @model_serializer
    def as_str_map(self) -> dict[str, str]:
        return {"x": str(self.x)}


class TypedExtraUUIDOut(BaseModel):
    model_config = ConfigDict(extra="allow")
    __pydantic_extra__: dict[str, UUID]
    id: str


@dataclass
class NonInitDC:
    x: int
    y: int = field(init=False, default=7)


@dataclass(frozen=True)
class FrozenNonInitDC:
    x: int
    y: int = field(init=False, default=9)


class OptionalSerializerInput(BaseModel):
    tag: str | None = None
    label: str | None = None

    @field_serializer("tag", when_used="unless-none")
    def upper_tag(self, value: str) -> str:
        return value.upper()

    @field_serializer("label", when_used="json-unless-none")
    def upper_label(self, value: str) -> str:
        return value.upper()


class _Inventory:
    def __init__(self, prefix: str) -> None:
        self._prefix = prefix

    @function.read
    def lookup(self, sku: str) -> str:
        """Look up a SKU in this inventory instance."""
        return f"{self._prefix}:{sku}"


def _resolve_user_id_header(userId: str) -> str:
    return f"resolved:{userId}"


_GUARD_EVENTS: list[str] = []


def _load_guard_resource(id: str) -> str:
    _GUARD_EVENTS.append(f"load_resource({id})")
    return f"resource:{id}"


class _ReasonForm(BaseModel):
    reason: str


_EMPTY_REASON = _ReasonForm(reason="")


def _ask_reason() -> Elicit[_ReasonForm]:
    _GUARD_EVENTS.append("ask_reason")
    return Elicit("Why are you purging this?", _ReasonForm)


def _jsonrpc_call(
    name: str,
    params: dict[str, Any],
    *,
    capabilities: dict[str, Any],
) -> tuple[dict[str, Any], dict[str, str]]:
    payload = {
        "jsonrpc": JSONRPC_VERSION,
        "id": 1,
        "method": "tools/call",
        "params": {
            "name": name,
            **params,
            "_meta": {
                PROTOCOL_VERSION_META_KEY: LATEST_PROTOCOL_VERSION,
                CLIENT_CAPABILITIES_META_KEY: capabilities,
            },
        },
    }
    headers = {
        "accept": f"{CONTENT_TYPE_JSON}, {CONTENT_TYPE_SSE}",
        MCP_PROTOCOL_VERSION_HEADER: LATEST_PROTOCOL_VERSION,
        MCP_METHOD_HEADER: "tools/call",
        MCP_NAME_HEADER: name,
    }
    return payload, headers


@function.read
def standalone_health(ctx: Context) -> HealthStatus:
    """Report service health and calling app."""
    return {
        "ok": True,
        "caller_app": ctx.caller.app if ctx.caller else None,
        "caller_session": ctx.caller.session if ctx.caller else None,
    }


def test_app_metadata_validation_and_explicit_options(tmp_path: Path) -> None:
    app = App(
        "com.example/orders",
        version="0.1.0",
        description="Customer orders service",
        page=tmp_path,
        title="Orders",
        instructions="Use these tools to manage customer orders.",
        website_url="https://example.com",
    )
    assert isinstance(app, MCPServer)
    assert app.__holon_app__ is True
    assert (app.page, app.name, app.version, app.description) == (
        tmp_path,
        "com.example/orders",
        "0.1.0",
        "Customer orders service",
    )

    invalid_values: tuple[tuple[str, dict[str, Any], str], ...] = (
        *(
            ("bad_name", {"name": v}, "App name")
            for v in ("", "no-slash", "a/b/c", "a/" + "x" * 200, "bad name/orders")
        ),
        *(
            ("bad_ver", {"version": v}, "App version")
            for v in ("", "latest", "^1.0.0", "1.x", "1.0 2.0", "v" * 256)
        ),
        *(
            ("bad_desc", {"description": v}, "App description")
            for v in ("", "   ", "x" * 101)
        ),
        *(
            ("bad_ttl", {"confirm_within": v}, "confirm_within")
            for v in (0, -5.0, math.nan, math.inf, True)
        ),
    )
    base: dict[str, Any] = {
        "name": "com.example/orders",
        "version": "0.1.0",
        "description": "Valid",
    }
    for _, override, match in invalid_values:
        with pytest.raises(ValueError, match=match):
            App(**{**base, **override})

    with pytest.raises(TypeError, match="page"):
        App("com.example/orders", version="0.1.0", description="Valid", page="dist")  # type: ignore[arg-type]

    # No **options: Any, no auth / token_verifier / request_state_security / tools overrides.
    forbidden_kwargs: tuple[dict[str, Any], ...] = (
        {"auth": object()},
        {"token_verifier": object()},
        {"request_state_security": None},
        {"tools": []},
        {"descripton": "typo"},
    )
    for forbidden in forbidden_kwargs:
        with pytest.raises(TypeError):
            App(**{**base, **forbidden})


def test_app_end_to_end_with_confirmed_value_and_raw_mcp_coexistence(
    tmp_path: Path,
) -> None:
    (tmp_path / "index.html").write_text("<h1>Orders</h1>", encoding="utf-8")
    placed = datetime(2026, 12, 22, 12, 0, tzinfo=UTC)
    store: dict[str, StoredOrder] = {
        "ada-1": StoredOrder(
            id="ada-1",
            owner="ada",
            item="a desk lamp",
            total_cents=4200,
            placed_at=placed,
            internal_secret="TOP_SECRET_ROW_COLUMN",
        )
    }
    lookups: list[str] = []

    def own(id: str, ctx: RequestContext) -> StoredOrder:
        lookups.append(id)
        order = store.get(id)
        if (
            order is None
            or ctx.principal is None
            or order.owner != ctx.principal.subject
        ):
            raise ToolError(f"You have no order {id}.")
        return order

    app = _app(
        "com.example/orders",
        description="Customer orders service",
        functions=[standalone_health],
        page=tmp_path,
    )

    @app.read(page=True, meta={"x-team": "commerce"})
    def greet(
        name: Annotated[
            str, Field(min_length=1, max_length=80, description="Who to greet.")
        ],
    ) -> Greeting:
        """Greet someone by name."""
        return {"result": f"Hello, {name}!"}

    @app.read
    def mine(
        ctx: Context, filter: SearchFilter | None = None
    ) -> dict[str, list[OrderView]]:
        """List the caller's own orders."""
        if ctx.principal is None:
            return {"orders": []}
        limit = filter.limit if filter is not None else 20
        rows = [o for o in store.values() if o.owner == ctx.principal.subject][:limit]
        return {
            "orders": [
                OrderView(o.id, o.item, o.total_cents, o.placed_at) for o in rows
            ]
        }

    @app.write(idempotent=True)
    def set_item(
        ctx: Context,
        id: Annotated[str, Field(description="The order's id.")],
        item: Annotated[str, Field(min_length=1, description="New item name.")],
    ) -> OrderView:
        """Update an order's item name."""
        order = own(id, ctx)
        order.item = item
        return OrderView(order.id, order.item, order.total_cents, order.placed_at)

    def confirm_remove(ctx: RequestContext, id: str) -> Prompt[StoredOrder]:
        order = own(id, ctx)
        return ask(f"Cancel the order for {order.item}? This cannot be undone.", order)

    @app.destructive(confirm=confirm_remove, title="Cancel order")
    async def remove(
        confirmed: Confirmed[StoredOrder],
        id: Annotated[str, Field(description="The order's id.")],
    ) -> Removed:
        """Cancel and remove one of the caller's orders."""
        assert confirmed.principal is not None
        assert confirmed.caller == Caller(app="web-checkout", session="sess-1")
        assert confirmed.request_context.principal == confirmed.principal
        # Zero lookup inside remove: confirmed.value carries the StoredOrder verified by confirm_remove.
        store.pop(confirmed.value.id, None)
        return {"removed": confirmed.value.id, "item": confirmed.value.item}

    @app.destructive(confirm=False, idempotent=True)
    def clear_cache() -> None:
        """Clear the in-memory read cache."""

    @app.read
    def status() -> str:
        """Report open order count."""
        return f"{len(store)} open"

    # Raw MCPServer tool, resource, and prompt coexist directly on `app`.
    @app.tool()
    def raw_echo(text: str) -> str:
        """Raw MCP SDK tool."""
        return text

    @app.resource("mem://version")
    def raw_version() -> str:
        return "0.1.0"

    @app.prompt()
    def raw_prompt() -> str:
        return "Hello prompt"

    # Unconfirmed functions remain directly callable; confirmed functions refuse direct Python calls.
    assert greet("Ada") == {"result": "Hello, Ada!"}
    with pytest.raises(TypeError, match="requires confirmation"):
        remove(id="ada-1")  # type: ignore[call-arg, unused-coroutine]
    with pytest.raises(TypeError, match="requires confirmation"):
        remove(RequestContext(None, None), id="ada-1")  # type: ignore[arg-type, unused-coroutine]

    # Confirmed cannot be forged externally.
    with pytest.raises(TypeError):
        Confirmed()  # type: ignore[call-arg]
    with pytest.raises(TypeError, match="only be constructed by Holon"):
        Confirmed(object(), request_context=RequestContext(None, None), value=None)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="non-empty"):
        ask("   ")

    # Reusable @function.read works across two independent App instances.
    _app("com.example/health").include(standalone_health)

    async def exercise() -> None:
        async with connect(
            app,
            principal={"subject": "ada"},
            caller=Caller(app="web-checkout", session="sess-1"),
        ) as ada:
            tools = {tool.name: tool for tool in await ada.list_tools()}
            assert set(tools) == {
                "standalone_health",
                "greet",
                "mine",
                "set_item",
                "remove",
                "clear_cache",
                "status",
                "raw_echo",
            }
            assert tools["greet"].meta == {
                "x-team": "commerce",
                "ui": {"resourceUri": "ui://page"},
                "sh.holon/fn": {"effect": "read", "output": "object", "confirm": False},
            }
            assert tools["status"].meta == {
                "sh.holon/fn": {"effect": "read", "output": "text", "confirm": False}
            }
            assert tools["status"].output_schema is None
            assert tools["clear_cache"].meta == {
                "sh.holon/fn": {
                    "effect": "destructive",
                    "output": "void",
                    "confirm": False,
                }
            }
            assert tools["clear_cache"].output_schema is None
            assert tools["clear_cache"].input_schema == {
                "type": "object",
                "properties": {},
                "additionalProperties": False,
            }
            assert tools["remove"].title == "Cancel order"
            assert tools["remove"].meta == {
                "sh.holon/fn": {
                    "effect": "destructive",
                    "output": "object",
                    "confirm": True,
                }
            }
            assert tools["remove"].annotations is not None
            assert tools["remove"].annotations.read_only_hint is False
            assert tools["remove"].annotations.destructive_hint is True

            # as_() preserves caller unless explicitly overridden.
            eve = ada.as_({"subject": "eve"})
            assert await eve.call(standalone_health) == {
                "ok": True,
                "caller_app": "web-checkout",
                "caller_session": "sess-1",
            }
            assert await ada.as_({"subject": "ada"}, caller=None).call(
                standalone_health
            ) == {"ok": True, "caller_app": None, "caller_session": None}

            # Hydrated return values match static types under mypy --strict --strict-equality.
            assert await ada.call(greet, name="Ada") == {"result": "Hello, Ada!"}
            assert await ada.call(greet, "Ada") == {"result": "Hello, Ada!"}
            assert await ada.call(status) == "1 open"
            await ada.call(clear_cache)
            cleared_raw = _ok(await ada.call_tool("clear_cache", {}))
            assert cleared_raw.content == [] and cleared_raw.structured_content is None

            listed = await ada.call(mine, filter=SearchFilter(country="US", limit=5))
            assert listed["orders"] == [OrderView("ada-1", "a desk lamp", 4200, placed)]
            updated = await ada.call(set_item, id="ada-1", item="a brass lamp")
            assert updated == OrderView("ada-1", "a brass lamp", 4200, placed)
            _ok(await ada.call_tool("raw_echo", {"text": "hi"}))

            # Eve is blocked by own() inside confirm_remove BEFORE prompting (no existence/item leak).
            with pytest.raises(ToolCallError, match=r"You have no order ada-1\."):
                await eve.call(remove, id="ada-1")
            with pytest.raises(ToolCallError, match=r"You have no order ada-1\."):
                await eve.confirm("anything").call(remove, id="ada-1")

            with pytest.raises(ToolCallError, match="a brass lamp"):
                await ada.call(remove, id="ada-1")
            with pytest.raises(AssertionError, match="Expected confirmation prompt"):
                await ada.confirm("Wrong question?").call(remove, id="ada-1")
            assert "ada-1" in store
            with pytest.raises(AssertionError, match="completed without asking"):
                await ada.confirm("Any?").call(clear_cache)

            # Correct expected question succeeds: 1 lookup per stateless HTTP round (0 inside remove body).
            lookups.clear()
            removed = await ada.confirm(
                "Cancel the order for a brass lamp? This cannot be undone."
            ).call(remove, id="ada-1")
            assert removed == {"removed": "ada-1", "item": "a brass lamp"}
            assert len(lookups) == 2 and "ada-1" not in store

    run(exercise)


def test_single_pass_output_serialization_and_field_stripping() -> None:
    """Covers Finding 12: strict models, aliases, excluded fields, and undeclared field stripping."""
    app = _app("com.example/outputs")
    sample_at = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    sample_uid = UUID("12345678-1234-5678-1234-567812345678")

    @app.read
    def get_strict_event() -> StrictEvent:
        """Return a strict BaseModel with AwareDatetime, UUID, bytes, and Decimal."""
        return StrictEvent(
            id="e1", at=sample_at, uid=sample_uid, raw=b"hello", amount=Decimal("12.50")
        )

    @app.read
    def get_ser_alias() -> SerializedAliasOut:
        """Return a BaseModel using serialization_alias."""
        return SerializedAliasOut(order_id="o-1")

    @app.read
    def get_orm_alias() -> OrmAliasOut:
        """Return an ORM row validated into an aliased BaseModel."""
        return OrmOrderRow(order_id="o-1", password_hash="SECRET")  # type: ignore[return-value]

    @app.read
    def get_excluded() -> ExcludedFieldOut:
        """Return a BaseModel with Field(exclude=True)."""
        return ExcludedFieldOut(id="1", secret="MUST_NOT_LEAK")

    @app.read
    def get_stripped_subclass() -> UserPublic:
        """Return a subclass with extra secret fields."""
        return UserRow(id="u1", password_hash="SECRET_SUBCLASS")

    @app.read
    def get_stripped_typeddict() -> Greeting:
        """Return a TypedDict with an extra undeclared key."""
        return {"result": "ok", "secret": "SECRET_TD"}  # type: ignore[typeddict-unknown-key]

    async def exercise() -> None:
        async with connect(app) as client:
            tools = {t.name: t for t in await client.list_tools()}
            assert tools["get_ser_alias"].output_schema is not None
            assert "orderId" in tools["get_ser_alias"].output_schema["properties"]
            assert tools["get_ser_alias"].output_schema["required"] == ["orderId"]
            assert tools["get_excluded"].output_schema is not None
            assert "secret" not in tools["get_excluded"].output_schema["properties"]

            assert await client.call(get_strict_event) == StrictEvent(
                id="e1",
                at=sample_at,
                uid=sample_uid,
                raw=b"hello",
                amount=Decimal("12.50"),
            )
            assert _ok(
                await client.call_tool("get_ser_alias", {})
            ).structured_content == {"orderId": "o-1"}
            with pytest.raises(TypeError, match="Cannot hydrate"):
                await client.call(get_ser_alias)
            assert await client.call(get_orm_alias) == OrmAliasOut(orderId="o-1")

            for tool_name, expected, forbidden in (
                ("get_orm_alias", {"orderId": "o-1"}, "SECRET"),
                ("get_excluded", {"id": "1"}, "MUST_NOT_LEAK"),
                ("get_stripped_subclass", {"id": "u1"}, "SECRET_SUBCLASS"),
                ("get_stripped_typeddict", {"result": "ok"}, "SECRET_TD"),
            ):
                res = _ok(await client.call_tool(tool_name, {}))
                assert res.structured_content == expected
                assert forbidden not in str(res.model_dump())
            # Asymmetric required Field(exclude=True) fails closed in typed call().
            with pytest.raises(TypeError, match="Cannot hydrate"):
                await client.call(get_excluded)

    run(exercise)


def test_strict_json_input_boundary_and_nested_models() -> None:
    """Covers Findings 15 & 18: zero-arg extra rejection, nested extra='forbid', no wire coercion."""
    app = _app("com.example/inputs")

    @app.read
    def zero_arg() -> str:
        """Accepts no arguments."""
        return "ok"

    @app.write
    def create_item(item: LooseItem) -> str:
        """Creates an item using a nested BaseModel without extra='forbid'."""
        assert item.qty >= 0
        return "ok"

    @app.read
    def echo_types(
        n: int,
        flag: bool,
        items: list[str],
        color: Color,
        at: AwareDatetime,
        uid: UUID,
    ) -> EchoOut:
        """Echoes strictly typed inputs."""
        return {
            "n": n,
            "flag": flag,
            "items": items,
            "color": color,
            "at": at,
            "uid": uid,
        }

    @app.write
    def schedule(window: DeliveryWindow) -> str:
        """Validates cross-field delivery window with @model_validator."""
        assert window.from_date <= window.to_date
        return "ok"

    @app.read
    def aliased_and_shadowed(
        user_id: Annotated[str, Field(alias="userId", description="User id.")],
        schema: Annotated[str, Field(description="Schema name.")],
    ) -> str:
        """Supports Field(alias=...) and BaseModel method name shadowing."""
        return f"{user_id}:{schema}"

    @app.write
    def custom_anyof_branches(
        payload: Annotated[
            dict[str, int],
            WithJsonSchema(
                {
                    "anyOf": [
                        {
                            "type": "object",
                            "properties": {"count": {"type": "integer"}},
                            "required": ["count"],
                        },
                        {
                            "type": "object",
                            "properties": {"amount": {"type": "integer"}},
                            "required": ["amount"],
                        },
                    ]
                }
            ),
        ],
    ) -> str:
        """Closes embedded WithJsonSchema anyOf object branches."""
        return ",".join(f"{k}={v}" for k, v in sorted(payload.items()))

    @app.write
    def custom_allof_branches(
        payload: Annotated[
            dict[str, int],
            WithJsonSchema(
                {
                    "type": "object",
                    "allOf": [
                        {
                            "type": "object",
                            "properties": {"count": {"type": "integer"}},
                            "required": ["count"],
                        },
                        {
                            "type": "object",
                            "properties": {"amount": {"type": "integer"}},
                            "required": ["amount"],
                        },
                    ],
                }
            ),
        ],
    ) -> str:
        """Closes combined allOf branches with unevaluatedProperties."""
        return f"{payload['count']}:{payload['amount']}"

    # LooseItem itself was NOT mutated in place.
    assert LooseItem.model_config.get("extra") is None
    assert LooseItem(qty=2, qyt=99).qty == 2  # type: ignore[call-arg]

    async def exercise() -> None:
        async with connect(app) as client:
            tools = {t.name: t for t in await client.list_tools()}
            assert tools["zero_arg"].input_schema == {
                "type": "object",
                "properties": {},
                "additionalProperties": False,
            }
            assert (
                tools["create_item"].input_schema["$defs"]["LooseItem"][
                    "additionalProperties"
                ]
                is False
            )

            _err(await client.call_tool("zero_arg", {"only_stale": True}))
            _err(await client.call_tool("create_item", {"item": {"qty": 1, "qyt": 99}}))
            assert await client.call(create_item, item=LooseItem(qty=3)) == "ok"

            valid_echo: dict[str, Any] = {
                "n": 7,
                "flag": True,
                "items": ["a", "b"],
                "color": "red",
                "at": "2026-01-01T12:00:00Z",
                "uid": "12345678-1234-5678-1234-567812345678",
            }
            for overrides in (
                {"n": "7"},
                {"n": True},
                {"flag": "yes"},
                {"flag": 1},
                {"items": '["a","b"]'},
                {"at": "2026-01-01T12:00:00"},
            ):
                _err(await client.call_tool("echo_types", {**valid_echo, **overrides}))
            _ok(await client.call_tool("echo_types", valid_echo))

            bad_win = _err(
                await client.call_tool(
                    "schedule",
                    {
                        "window": {
                            "id": "o1",
                            "from_date": "2026-05-10",
                            "to_date": "2026-05-01",
                        }
                    },
                )
            )
            assert "from_date must be on or before to_date" in str(bad_win.content)
            assert (
                await client.call(
                    schedule,
                    window=DeliveryWindow(
                        id="o1",
                        from_date=date(2026, 5, 1),
                        to_date=date(2026, 5, 10),
                    ),
                )
                == "ok"
            )
            assert (
                await client.call(aliased_and_shadowed, user_id="u1", schema="v2")
                == "u1:v2"
            )
            _err(
                await client.call_tool(
                    "custom_anyof_branches", {"payload": {"count": 1, "typo": 2}}
                )
            )
            assert (
                await client.call(custom_anyof_branches, payload={"count": 1})
                == "count=1"
            )
            assert (
                await client.call(
                    custom_allof_branches, payload={"count": 1, "amount": 2}
                )
                == "1:2"
            )
            _err(
                await client.call_tool(
                    "custom_allof_branches",
                    {"payload": {"count": 1, "amount": 2, "extra": 3}},
                )
            )

    run(exercise)


def _stub(
    *,
    param: tuple[str, Any] | None = None,
    ret: Any = str,
    doc: str | None = "Doc.",
) -> Callable[..., Any]:
    def fn(*_a: Any, **_kw: Any) -> Any:
        return None

    fn.__doc__ = doc
    params: list[inspect.Parameter] = []
    annotations: dict[str, Any] = {}
    if param is not None:
        pname, pann = param
        params.append(inspect.Parameter(pname, inspect.Parameter.POSITIONAL_OR_KEYWORD))
        if pann is not inspect.Parameter.empty:
            annotations[pname] = pann
    if ret is not inspect.Parameter.empty:
        annotations["return"] = ret
    fn.__annotations__ = annotations
    fn.__signature__ = inspect.Signature(params)  # type: ignore[attr-defined]
    return fn


@pytest.mark.parametrize(
    ("fn", "match"),
    [
        (_stub(doc=None), "docstring"),
        (_stub(param=("x", inspect.Parameter.empty)), "type annotation"),
        (_stub(ret=inspect.Parameter.empty), "type it returns"),
        (_stub(ret=str | None), "nullable"),
        (_stub(ret=Greeting | None), "nullable"),
        (_stub(ret=dict[int, str]), "object, text, or nothing"),
        (_stub(ret=dict), "object, text, or nothing"),
        (_stub(ret=EmptyModel), "no members named"),
        (_stub(ret=AllExcludedModel), "no members named"),
        (_stub(ret=NaiveDtModel), "AwareDatetime"),
        (_stub(ret=NaiveOnlyModel), "AwareDatetime"),
        (_stub(ret=AwareStrippedToNaiveOut), "AwareDatetime"),
        (_stub(param=("x", Any)), "says nothing"),
        (_stub(param=("x", object)), "says nothing"),
        (_stub(param=("x", dict)), "says nothing"),
        (_stub(param=("x", EmptyTD)), "no members named"),
        (_stub(param=("x", OpenExtraModel)), "says nothing"),
        (
            _stub(param=("x", Annotated[int, WithJsonSchema({"allOf": [{}]})])),
            "says nothing",
        ),
        (_stub(param=("model_extra", str)), "shadows a Pydantic BaseModel attribute"),
        (_stub(param=("model_config", str)), "shadows a Pydantic BaseModel attribute"),
        (_stub(param=("model_fields", str)), "shadows a Pydantic BaseModel attribute"),
        (_stub(param=("at", datetime)), "AwareDatetime"),
        (
            _stub(
                param=("at", Annotated[datetime, WithJsonSchema({"type": "string"})])
            ),
            "AwareDatetime",
        ),
        (_stub(param=("caller", Caller)), "Holon identity"),
        (_stub(param=("principal", Principal)), "Holon identity"),
    ],
)
def test_honesty_registration_rejections(fn: Callable[..., Any], match: str) -> None:
    with pytest.raises(TypeError, match=match):
        _app("com.example/reject").read(fn)


@pytest.mark.parametrize(
    "reserved",
    ("then", "toJSON", "constructor", "__proto__", "prototype", "valueOf", "toString"),
)
def test_js_reserved_tool_names_rejected(reserved: str) -> None:
    def _f() -> str:
        """Reserved name test."""
        return "ok"

    _f.__name__ = reserved
    with pytest.raises(TypeError, match="reserved in JavaScript"):
        _app("com.example/reject").read(_f)


def test_return_and_parameter_honesty_rules() -> None:
    """Covers Findings 15, 16, 17 & 18: return types, PEP 695 aliases, generic dataclasses, token withholding."""
    app = _app("com.example/honesty")
    placed = datetime(2026, 6, 1, 9, 30, tzinfo=UTC)

    @app.read
    def annotated_void() -> Annotated[None, "returns nothing"]:
        """Returns nothing despite accidentally yielding a string at runtime."""
        return "LEAKED_INTERNAL_STRING"  # type: ignore[return-value]

    @app.read
    def alias_void() -> EmptyAlias:
        """Returns nothing via a PEP 695 alias."""
        return "LEAKED_ALIAS_STRING"  # type: ignore[return-value]

    @app.read
    def scores() -> ScoreMap:
        """Returns a Mapping[str, int] unwrapped as an object."""
        return {"ada": 10, "bob": 20}

    @app.read
    def alias_greeting() -> AliasGreeting:
        """Returns a PEP 695 alias to a TypedDict."""
        return {"result": "hi"}

    @app.read
    def generic_page() -> Page[OrderView]:
        """Returns a generic dataclass."""
        return Page(items=[OrderView("1", "lamp", 100, placed)], total=1)

    @app.read
    def lookup(found: bool) -> OrderLookup:
        """Returns a discriminated union of objects."""
        if found:
            return {"found": True, "order": OrderView("1", "lamp", 100, placed)}
        return {"found": False, "id": "1"}

    @app.read
    def literal_status() -> Literal["ok", "queued"]:
        """Returns a string Literal."""
        return "queued"

    @app.read
    def bad_str_runtime() -> str:
        """Incorrectly returns None at runtime for a str return annotation."""
        return None  # type: ignore[return-value]

    @app.read
    def naive_serialized_label() -> NaiveSerializedToStrOut:
        """Allows a bare datetime field when its serializer projects it to str."""
        return NaiveSerializedToStrOut(at=datetime(2026, 6, 1, 9, 30))  # noqa: DTZ001

    @app.read
    def reversible_date_label() -> ReversibleDateLabelOut:
        """Hydrates a projected date label when the model defines a reverse validator."""
        return ReversibleDateLabelOut(at=datetime(2026, 6, 1, 9, 30))  # noqa: DTZ001

    @app.read
    def job_status_union(done: bool) -> CompletedJobLossyOut | PendingJobOut:
        """Return a union where only one arm carries a lossy serializer."""
        if done:
            return CompletedJobLossyOut(at=datetime(2026, 6, 1, 9, 30))  # noqa: DTZ001
        return PendingJobOut()

    @app.read
    def excluded_lossy_default() -> ExcludedLossyDefaultOut:
        """Hydrates cleanly when a lossy serializer sits only on an excluded field with a default."""
        return ExcludedLossyDefaultOut(id="j1")

    @app.read
    def dollar_amounts(empty: bool) -> DollarAmountsOut:
        """Return cents projected to truncated dollar strings inside a list."""
        return DollarAmountsOut(amounts=[] if empty else [1299])

    @app.read
    def model_ser_lossy() -> ModelSerLossyOut:
        """Rejects a lossy model_serializer that coerces fields to strings."""
        return ModelSerLossyOut(x=7)

    @app.read
    def check_token() -> str:
        """Verifies signed x-holon-context token is withheld from AccessToken.token."""
        token = get_access_token()
        return token.token if token is not None else ""

    async def exercise() -> None:
        async with connect(app, principal={"subject": "ada"}) as client:
            tools = {t.name: t for t in await client.list_tools()}
            assert tools["annotated_void"].meta == {
                "sh.holon/fn": {"effect": "read", "output": "void", "confirm": False}
            }
            assert tools["lookup"].output_schema is not None
            assert tools["lookup"].output_schema["type"] == "object"

            for void_tool in ("annotated_void", "alias_void"):
                res = _ok(await client.call_tool(void_tool, {}))
                assert res.content == [] and res.structured_content is None

            assert _ok(await client.call_tool("scores", {})).structured_content == {
                "ada": 10,
                "bob": 20,
            }
            assert await client.call(scores) == {"ada": 10, "bob": 20}
            assert await client.call(alias_greeting) == {"result": "hi"}
            assert await client.call(generic_page) == Page(
                items=[OrderView("1", "lamp", 100, placed)], total=1
            )
            assert await client.call(lookup, found=True) == {
                "found": True,
                "order": OrderView("1", "lamp", 100, placed),
            }
            assert await client.call(lookup, found=False) == {"found": False, "id": "1"}
            assert await client.call(literal_status) == "queued"

            with pytest.raises(ToolCallError, match=r"Internal error \(reference "):
                await client.call(bad_str_runtime)
            assert await client.call(check_token) == ""
            assert _ok(
                await client.call_tool("naive_serialized_label", {})
            ).structured_content == {"at": "2026-06-01"}
            with pytest.raises(TypeError, match="Cannot hydrate"):
                await client.call(naive_serialized_label)
            assert await client.call(reversible_date_label) == ReversibleDateLabelOut(
                at=datetime(2026, 6, 1, 9, 30)  # noqa: DTZ001
            )
            assert await client.call(job_status_union, done=False) == PendingJobOut()
            with pytest.raises(TypeError, match="Cannot hydrate"):
                await client.call(job_status_union, done=True)
            assert await client.call(excluded_lossy_default) == ExcludedLossyDefaultOut(
                id="j1"
            )
            assert await client.call(dollar_amounts, empty=True) == DollarAmountsOut(
                amounts=[]
            )
            assert _ok(
                await client.call_tool("dollar_amounts", {"empty": False})
            ).structured_content == {"amounts": ["12"]}
            with pytest.raises(TypeError, match="Cannot hydrate"):
                await client.call(dollar_amounts, empty=False)
            with pytest.raises(TypeError, match="Cannot hydrate"):
                await client.call(model_ser_lossy)

        if sys.version_info >= (3, 12):
            ns: dict[str, Any] = {"App": App, "Greeting": Greeting}
            exec(  # noqa: S102
                "type Pep695Greeting = Greeting\n"
                "type Pep695None = None\n"
                "pep_app = App('com.example/pep695', version='0.1.0', description='PEP 695 test')\n"
                "@pep_app.read\n"
                "def pep_greet() -> Pep695Greeting:\n"
                "    '''Return greeting via PEP 695 alias.'''\n"
                "    return {'result': 'pep695'}\n"
                "@pep_app.read\n"
                "def pep_void() -> Pep695None:\n"
                "    '''Return nothing via PEP 695 alias.'''\n"
                "    return 'LEAKED'\n",
                ns,
            )
            async with connect(ns["pep_app"]) as pep_client:
                assert _ok(
                    await pep_client.call_tool("pep_greet", {})
                ).structured_content == {"result": "pep695"}
                v = _ok(await pep_client.call_tool("pep_void", {}))
                assert v.content == [] and v.structured_content is None

    run(exercise)


def test_confirmation_security_isolation_and_wire_compatibility() -> None:
    """Covers Findings 7, 13, 14, and 18: session/app binding, Resolve order, mutation isolation, omitted content."""
    _GUARD_EVENTS.clear()
    deleted_log: list[list[str]] = []
    app = _app("com.example/guards", confirm_within=60.0)

    def confirm_delete(
        ctx: RequestContext, items: list[str], id: str = "r1"
    ) -> Prompt[None]:
        items.append("MUTATED_BY_CONFIRM")
        if ctx.principal is not None and ctx.principal.actor is not None:
            ctx.principal.actor["mutated"] = True
        return ask(f"Delete {len(items) - 1} item(s) on {id}?")

    @app.destructive(confirm=confirm_delete)
    def delete_items(
        confirmed: Confirmed[None],
        items: list[str],
        id: str = "r1",
        resource: Annotated[str, Resolve(_load_guard_resource)] = "",
    ) -> DeletedItems:
        """Delete items after confirmation."""
        assert confirmed.principal is not None
        assert confirmed.principal.actor == {"sub": "bot"}
        _GUARD_EVENTS.append(f"body({items},{resource})")
        deleted_log.append(list(items))
        return {"deleted": list(items), "resource": resource}

    async def confirm_ban(ctx: RequestContext, user_id: str) -> str:
        if ctx.principal is None:
            raise ToolError("Sign in required.")
        return f"Ban {user_id}?"

    @app.write(confirm=confirm_ban)
    def ban_user(
        confirmed: Confirmed[None],
        user_id: Annotated[str, Field(alias="userId", description="User id.")],
    ) -> str:
        """Ban a user by aliased wire parameter."""
        assert confirmed.value is None
        return f"banned:{user_id}"

    label_state = {"label": "v1"}

    @app.destructive(
        confirm=lambda ctx, id: ask(f"Remove {id} ({label_state['label']})?")
    )
    def remove_dynamic(confirmed: Confirmed[None], id: str) -> str:
        """Remove an item whose confirmation prompt can change between rounds."""
        return f"removed:{id}"

    async def exercise() -> None:
        async with connect(
            app,
            principal={"subject": "ada", "actor": {"sub": "bot"}},
            caller=Caller(app="mail", session="sess-1"),
        ) as ada_s1:
            attackers = (
                ada_s1.as_(
                    {"subject": "ada", "actor": {"sub": "bot"}},
                    caller=Caller(app="mail", session="sess-2"),
                ),
                ada_s1.as_(
                    {"subject": "ada", "actor": {"sub": "bot"}},
                    caller=Caller(app="evil-app", session="sess-1"),
                ),
                ada_s1.as_({"subject": "ada", "actor": {"sub": "bot"}}, caller=None),
                ada_s1.as_({"subject": "eve", "actor": {"sub": "bot"}}),
            )

            # Round 1: Resolve(load_resource) MUST NOT execute before confirmation!
            round1 = await ada_s1.call_tool("delete_items", {"items": ["a"]})
            assert isinstance(round1, InputRequiredResult)
            assert (
                round1.request_state is not None and round1.input_requests is not None
            )
            assert _GUARD_EVENTS == []
            confirm_key = next(iter(round1.input_requests))

            # Cross-session, cross-app, direct, cross-principal, and cross-arg replay rejected.
            for client_view, args in (
                *((att, {"items": ["a"]}) for att in attackers),
                (ada_s1, {"items": ["b"]}),
            ):
                with pytest.raises(MCPError, match="Invalid or expired requestState"):
                    await client_view.call_tool(
                        "delete_items",
                        args,
                        input_responses={confirm_key: ElicitResult(action="accept")},
                        request_state=round1.request_state,
                    )

            # Forged Round 2 without requestState is ignored and re-asks.
            forged = await ada_s1.call_tool(
                "delete_items",
                {"items": ["a"]},
                input_responses={confirm_key: ElicitResult(action="accept")},
            )
            assert isinstance(forged, InputRequiredResult) and _GUARD_EVENTS == []

            # Decline does NOT run Resolve(load_resource) or the tool body.
            declined = _err(
                await ada_s1.call_tool(
                    "delete_items",
                    {"items": ["a"]},
                    input_responses={confirm_key: ElicitResult(action="decline")},
                    request_state=round1.request_state,
                )
            )
            assert "was not confirmed" in str(declined.content) and _GUARD_EVENTS == []

            # Accept omitting content succeeds, runs Resolve once, and isolates confirm mutations.
            round2 = _ok(
                await ada_s1.call_tool(
                    "delete_items",
                    {"items": ["a"]},
                    input_responses={confirm_key: ElicitResult(action="accept")},
                    request_state=round1.request_state,
                )
            )
            assert round2.structured_content == {
                "deleted": ["a"],
                "resource": "resource:r1",
            }
            assert _GUARD_EVENTS == ["load_resource(r1)", "body(['a'],resource:r1)"]
            assert deleted_log == [["a"]]

            assert (
                await ada_s1.using(elicit=accept).call(ban_user, user_id="u-9")
                == "banned:u-9"
            )
            with pytest.raises(ToolCallError, match="was not confirmed"):
                await ada_s1.using(elicit=decline).call(ban_user, user_id="u-9")

            # Raw JSON-RPC accept omitting "content" entirely works at the HTTP boundary (Finding 18).
            asgi = _asgi(ServeApp(app), platform=True)
            async with (
                app.session_manager.run(),
                httpx2.AsyncClient(
                    transport=httpx2.ASGITransport(app=asgi), headers=ada_s1._headers
                ) as http,
            ):
                body1, hdrs1 = _jsonrpc_call(
                    "ban_user",
                    {"arguments": {"userId": "u-raw"}},
                    capabilities={"elicitation": {"form": {}}},
                )
                resp1 = (
                    await http.post("http://app.test/mcp", json=body1, headers=hdrs1)
                ).json()
                assert resp1["result"]["resultType"] == "input_required"
                body2, hdrs2 = _jsonrpc_call(
                    "ban_user",
                    {
                        "arguments": {"userId": "u-raw"},
                        "requestState": resp1["result"]["requestState"],
                        "inputResponses": {"confirm": {"action": "accept"}},
                    },
                    capabilities={"elicitation": {"form": {}}},
                )
                resp2 = (
                    await http.post("http://app.test/mcp", json=body2, headers=hdrs2)
                ).json()
                assert resp2["result"]["content"][0]["text"] == "banned:u-raw"

            # Question changing between Round 1 and Round 2 re-asks instead of consuming stale accept.
            dyn1 = await ada_s1.call_tool("remove_dynamic", {"id": "x1"})
            assert isinstance(dyn1, InputRequiredResult)
            label_state["label"] = "v2"
            dyn2 = await ada_s1.call_tool(
                "remove_dynamic",
                {"id": "x1"},
                input_responses={"confirm": ElicitResult(action="accept")},
                request_state=dyn1.request_state,
            )
            assert isinstance(dyn2, InputRequiredResult) and dyn2.input_requests
            new_req = dyn2.input_requests["confirm"]
            assert isinstance(new_req, ElicitRequest)
            assert new_req.params.message == "Remove x1 (v2)?"

    run(exercise)


def test_confirmation_expiry() -> None:
    app = _app("com.example/expiry", confirm_within=0.05)

    @app.destructive(confirm=lambda ctx: ask("Expire soon?"))
    def wipe(confirmed: Confirmed[None]) -> str:
        """Wipe data."""
        return "ok"

    async def exercise() -> None:
        async with connect(app, principal={"subject": "ada"}) as ada:
            first = await ada.call_tool("wipe", {})
            assert isinstance(first, InputRequiredResult)
            await asyncio.sleep(0.08)
            with pytest.raises(MCPError, match="Invalid or expired requestState"):
                await ada.call_tool(
                    "wipe",
                    {},
                    input_responses={"confirm": ElicitResult(action="accept")},
                    request_state=first.request_state,
                )

    run(exercise)


def test_decorator_validation_and_strict_confirm_guards() -> None:
    app = _app("com.example/dec")

    def bare() -> str:
        """Undecorated function."""
        return "ok"

    with pytest.raises(TypeError, match="must be decorated"):
        _app("com.example/bare", functions=[bare])
    with pytest.raises(TypeError, match="must be decorated"):
        app.include(bare)

    @function.read
    def once() -> str:
        """Declared once."""
        return "ok"

    with pytest.raises(TypeError, match="already declared read"):
        function.write(once)

    def wrapper(fn: Callable[..., Any]) -> Callable[..., Any]:
        @functools.wraps(fn)
        def inner(*args: Any, **kwargs: Any) -> Any:
            return fn(*args, **kwargs)

        return inner

    with pytest.raises(TypeError, match="wrapped after being declared read"):
        app.include(wrapper(once))

    # Strict confirm=False check: falsy non-bools ("", 0) and non-callables rejected (Finding 14).
    bad_confirms: tuple[Any, ...] = ("", 0, True, [], 123)
    for bad_confirm in bad_confirms:
        with pytest.raises(TypeError, match="confirm"):
            app.write(confirm=bad_confirm)
        with pytest.raises(TypeError, match="confirm"):
            app.destructive(confirm=bad_confirm)
    with pytest.raises(TypeError, match="confirm"):
        app.write(confirm="")  # type: ignore[call-overload]
    with pytest.raises(TypeError, match="confirm"):
        app.destructive(confirm=None)  # type: ignore[call-overload]

    with pytest.raises(TypeError, match="must declare a confirm callable"):

        @app.read
        def bad_read(confirmed: Confirmed[None]) -> str:
            """Read with Confirmed."""
            return "ok"

    with pytest.raises(TypeError, match="must declare a confirm callable"):

        @app.destructive(confirm=False)
        def bad_destr(confirmed: Confirmed[None]) -> str:
            """Destructive confirm=False with Confirmed."""
            return "ok"

    with pytest.raises(TypeError, match="must take a Confirmed"):

        @app.destructive(confirm=lambda ctx: ask("Sure?"))  # type: ignore[arg-type]
        def missing_confirmed() -> str:
            """Missing Confirmed param."""
            return "ok"

    with pytest.raises(TypeError, match="sh.holon/fn"):
        app.read(meta={"sh.holon/fn": {}})

    with pytest.raises(TypeError, match="without page="):

        @app.read(page=True)
        def no_page() -> str:
            """Needs a page."""
            return "ok"


def test_page_extension_and_missing_build_error(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Covers Finding 19: io.modelcontextprotocol/ui capability and ResourceError when unbuilt."""
    app = _app("com.example/paged", page=tmp_path)

    @app.read(page=True)
    def show() -> str:
        """Show the page."""
        return "ok"

    async def exercise() -> None:
        async with connect(app) as client:
            disc = await client.discover()
            assert disc.capabilities.extensions == {"io.modelcontextprotocol/ui": {}}
            assert any(
                r.uri == "ui://page" and r.mime_type == APP_MIME_TYPE
                for r in await client.list_resources()
            )
            with (
                caplog.at_level(logging.ERROR),
                pytest.raises(MCPError, match="The app's page has not been built."),
            ):
                await client.read_resource("ui://page")
            assert not any(rec.exc_info is not None for rec in caplog.records)

            (tmp_path / "index.html").write_text("<main>Built</main>", encoding="utf-8")
            read = await client.read_resource("ui://page")
            assert len(read.contents) == 1
            first = read.contents[0]
            assert isinstance(first, TextResourceContents)
            assert (first.text, first.mime_type) == (
                "<main>Built</main>",
                APP_MIME_TYPE,
            )

    run(exercise)


def test_error_redaction_and_tool_error_propagation(
    caplog: pytest.LogCaptureFixture,
) -> None:
    app = _app("com.example/errors")

    @app.read
    def expected_error() -> str:
        """Raises a caller-visible ToolError."""
        raise ToolError("Order 42 is already archived.")

    @app.read
    def unexpected_crash() -> str:
        """Raises an internal exception containing a secret."""
        raise RuntimeError("postgres://admin:SUPER_SECRET_PASSWORD@db/prod")

    def _crash_confirm() -> Prompt[None]:
        raise RuntimeError("CONFIRM_SECRET_STACK_DETAIL")

    @app.destructive(confirm=lambda ctx: _crash_confirm())
    def confirm_crash(confirmed: Confirmed[None]) -> str:
        """Crashes inside confirm."""
        return "ok"

    async def exercise() -> None:
        async with connect(app) as client:
            with pytest.raises(ToolCallError, match=r"Order 42 is already archived\."):
                await client.call(expected_error)

            with caplog.at_level(logging.ERROR):
                for fn, secret in (
                    (unexpected_crash, "SUPER_SECRET_PASSWORD"),
                    (confirm_crash, "CONFIRM_SECRET_STACK_DETAIL"),
                ):
                    with pytest.raises(
                        ToolCallError,
                        match=r"Internal error \(reference [0-9a-f]{32}\)\.",
                    ) as err:
                        await client.call(fn)
                    assert secret not in str(err.value)

    run(exercise)


def test_confirmed_tool_with_eliciting_resolver_and_legacy_protocol() -> None:
    """Confirm runs first, then an eliciting Resolve runs in a subsequent round without re-asking confirm."""
    _GUARD_EVENTS.clear()
    app = _app("com.example/multiround")

    @app.destructive(confirm=lambda ctx, id: ask(f"Purge {id}?"))
    def purge(
        confirmed: Confirmed[None],
        id: str,
        form: Annotated[_ReasonForm, Resolve(_ask_reason)] = _EMPTY_REASON,
    ) -> str:
        """Purge an entry after confirmation and reason elicitation."""
        assert confirmed.value is None
        return f"{id}:{form.reason}"

    async def exercise() -> None:
        prompts_seen: list[str] = []

        async def answer_all(params: ElicitRequestParams) -> ElicitResult:
            prompts_seen.append(params.message)
            if params.message.startswith("Purge "):
                return ElicitResult(action="accept")
            return ElicitResult(action="accept", content={"reason": "cleanup"})

        async with connect(app, principal={"subject": "ada"}) as ada:
            r1 = await ada.call_tool("purge", {"id": "p1"})
            assert isinstance(r1, InputRequiredResult) and _GUARD_EVENTS == []
            # confirm() accepts the first prompt and surfaces follow-up elicitation as ToolCallError, not mismatch.
            with pytest.raises(ToolCallError, match="Why are you purging this\\?"):
                await ada.confirm("Purge p1?").call(purge, id="p1")
            assert (
                await ada.using(elicit=answer_all).call(purge, id="p1") == "p1:cleanup"
            )
            assert prompts_seen == ["Purge p1?", "Why are you purging this?"]

        legacy_app = _app("com.example/legacy")

        @legacy_app.destructive(confirm=lambda ctx, id: ask(f"Drop {id}?"))
        def drop_legacy(confirmed: Confirmed[None], id: str) -> str:
            """Drop over legacy protocol."""
            return f"dropped:{id}"

        async def legacy_elicit(
            context: ClientRequestContext, params: ElicitRequestParams
        ) -> ElicitResult:
            _ = context
            assert params.message == "Drop leg-1?"
            return ElicitResult(action="accept")

        async with Client(
            legacy_app, mode="legacy", elicitation_callback=legacy_elicit
        ) as client:
            res = await client.call_tool("drop_legacy", {"id": "leg-1"})
            assert res.content[0].text == "dropped:leg-1"  # type: ignore[union-attr]

    run(exercise)


def test_nested_and_cyclic_stdlib_typeddict_inputs_and_outputs() -> None:
    """Regression: nested and self-referential stdlib typing.TypedDict work on Python 3.11+."""
    app = _app("com.example/nested-td")

    @app.write
    def record_order(order: NestedOrderTD) -> NestedOrderTD:
        """Accept and return a nested stdlib TypedDict."""
        return order

    @app.read
    def tree(root: CyclicNodeTD) -> CyclicNodeTD:
        """Accept and return a cyclic stdlib TypedDict."""
        return root

    sample: NestedOrderTD = {
        "order_id": "ord-1",
        "customer": {"id": "c-1", "name": "Ada"},
        "watchers": [{"id": "c-2", "name": "Bob"}],
        "backup": {"id": "c-3", "name": "Cara"},
        "meta": {"tag": "vip"},
    }
    sample_tree: CyclicNodeTD = {"id": "n1", "child": {"id": "n2"}}

    async def exercise() -> None:
        async with connect(app) as client:
            assert await client.call(record_order, order=sample) == sample
            assert await client.call(tree, root=sample_tree) == sample_tree
            bad_meta = {**sample, "meta": {"note": "missing required tag"}}
            _err(await client.call_tool("record_order", {"order": bad_meta}))

    run(exercise)


def test_tool_argument_named_fn_and_shadowed_field_collision() -> None:
    """Regressions: parameter named `fn` and `(schema, field_schema)` collision in both orders."""
    app = _app("com.example/param-names")

    @app.read
    def call_sync(fn: str) -> str:
        """Sync tool with a parameter named fn."""
        return f"sync:{fn}"

    @app.read
    async def call_async(fn: str) -> str:
        """Async tool with a parameter named fn."""
        return f"async:{fn}"

    @app.destructive(confirm=lambda ctx, fn: ask(f"Run {fn}?"))
    def call_confirmed(confirmed: Confirmed[None], fn: str) -> str:
        """Confirmed tool with a parameter named fn."""
        assert confirmed.value is None
        return f"confirmed:{fn}"

    @app.read
    def order_schema_first(schema: str, field_schema: str) -> str:
        """Shadowed BaseModel method parameter precedes field_schema."""
        return f"{schema}:{field_schema}"

    @app.read
    def order_field_first(field_schema: str, schema: str) -> str:
        """field_schema precedes shadowed BaseModel method parameter."""
        return f"{schema}:{field_schema}"

    async def exercise() -> None:
        async with connect(app) as client:
            assert await client.call(call_sync, fn="map") == "sync:map"
            assert await client.call(call_async, fn="filter") == "async:filter"
            assert (
                await client.confirm("Run drop?").call(call_confirmed, fn="drop")
                == "confirmed:drop"
            )
            tools = {t.name: t for t in await client.list_tools()}
            for name in ("order_schema_first", "order_field_first"):
                assert set(tools[name].input_schema["properties"]) == {
                    "schema",
                    "field_schema",
                }
                assert set(tools[name].input_schema["required"]) == {
                    "schema",
                    "field_schema",
                }
                _err(await client.call_tool(name, {"field_schema": "only"}))
            assert (
                await client.call(order_schema_first, schema="v1", field_schema="v2")
                == "v1:v2"
            )
            assert (
                await client.call(order_field_first, field_schema="v2", schema="v1")
                == "v1:v2"
            )

    run(exercise)


def test_x_mcp_header_validation_alias_hydration_bound_method_and_posonly_confirm() -> (
    None
):
    """Regressions: x-mcp-header, validation_alias, defaulted serialization_alias hydration, bound methods, positional-only confirm."""
    inventory = _Inventory("wh1")
    app = _app("com.example/edge-cases", functions=[inventory.lookup])

    @app.read
    def routed_query(
        ctx: McpContext[Any, Any],
        tenant: Annotated[str, Field(json_schema_extra={"x-mcp-header": "Tenant"})],
    ) -> str:
        """Read the mirrored Mcp-Param-Tenant header."""
        return f"{tenant}:{(ctx.headers or {}).get('mcp-param-tenant')}"

    @app.read
    def with_validation_alias(
        user_id: Annotated[str, Field(validation_alias="userId")],
        resolved: Annotated[str, Resolve(_resolve_user_id_header)] = "",
    ) -> str:
        """Use a validation_alias parameter and a resolver referencing the advertised wire name."""
        return f"{user_id}|{resolved}"

    @app.write
    def with_nested_validation_alias(inp: ValidationAliasInput) -> str:
        """Accept a BaseModel input whose field uses validation_alias."""
        return inp.user_id

    @app.write
    def with_defaulted_val_alias(inp: DefaultedValAliasInput) -> str:
        """Accept a BaseModel input whose defaulted field uses validation_alias."""
        return inp.user_id

    @app.read
    def get_defaulted_ser_alias() -> DefaultSerAliasOut:
        """Return a non-default value on a defaulted field with serialization_alias."""
        return DefaultSerAliasOut(order_id="o-1")

    def confirm_pos_only(ctx: RequestContext, order_id: str, /) -> Prompt[str]:
        assert ctx.principal is not None
        return ask(f"Delete positional {order_id}?", order_id)

    @app.destructive(confirm=confirm_pos_only)
    def delete_pos_only(confirmed: Confirmed[str], order_id: str) -> Removed:
        """Delete with a positional-only confirm callback."""
        return {"removed": confirmed.value, "item": order_id}

    def confirm_pos_and_kw(
        ctx: RequestContext, order_id: str, /, reason: str
    ) -> Prompt[str]:
        assert ctx.principal is not None
        return ask(f"Delete {order_id} ({reason})?", f"{order_id}:{reason}")

    @app.destructive(confirm=confirm_pos_and_kw)
    def delete_pos_and_kw(
        confirmed: Confirmed[str], order_id: str, reason: str
    ) -> Removed:
        """Delete with mixed positional-only and keyword confirm parameters."""
        return {"removed": confirmed.value, "item": order_id}

    # Unsupported non-string validation_alias forms (AliasChoices / AliasPath) are rejected.
    for bad_alias in (AliasChoices("userId", "uid"), AliasPath("user", "id")):

        def bad_alias_fn(user_id: str) -> str:
            """Bad alias."""
            return user_id

        bad_alias_fn.__annotations__["user_id"] = Annotated[
            str, Field(validation_alias=bad_alias)
        ]
        with pytest.raises(TypeError, match="AliasPath and AliasChoices"):
            _app("com.example/bad-alias").read(bad_alias_fn)

    async def exercise() -> None:
        async with connect(app, principal={"subject": "ada"}) as ada:
            assert await ada.call(routed_query, tenant="acme") == "acme:acme"
            raw_routed = _ok(await ada.call_tool("routed_query", {"tenant": "globex"}))
            assert raw_routed.content[0].text == "globex:globex"  # type: ignore[union-attr]

            tools = {t.name: t for t in await ada.list_tools()}
            assert list(tools["with_validation_alias"].input_schema["properties"]) == [
                "userId"
            ]
            raw_va = _ok(await ada.call_tool("with_validation_alias", {"userId": "u1"}))
            assert raw_va.content[0].text == "u1|resolved:u1"  # type: ignore[union-attr]
            assert (
                await ada.call(with_validation_alias, user_id="u2") == "u2|resolved:u2"
            )
            raw_nested_va = _ok(
                await ada.call_tool(
                    "with_nested_validation_alias", {"inp": {"userId": "u3"}}
                )
            )
            assert raw_nested_va.content[0].text == "u3"  # type: ignore[union-attr]
            with pytest.raises(TypeError, match="asymmetric"):
                await ada.call(
                    with_nested_validation_alias,
                    inp=ValidationAliasInput.model_validate({"userId": "u3"}),
                )
            with pytest.raises(TypeError, match="asymmetric"):
                await ada.call(
                    with_defaulted_val_alias,
                    inp=DefaultedValAliasInput.model_validate({"userId": "ada"}),
                )
            with pytest.raises(TypeError, match="asymmetric"):
                await ada.call(
                    with_defaulted_val_alias,
                    inp=DefaultedValAliasInput.model_validate({}),
                )

            assert _ok(
                await ada.call_tool("get_defaulted_ser_alias", {})
            ).structured_content == {"orderId": "o-1"}
            # Defaulted serialization_alias-only model fails closed instead of silently returning default "unknown".
            with pytest.raises(TypeError, match="Cannot hydrate"):
                await ada.call(get_defaulted_ser_alias)

            assert await ada.call(inventory.lookup, sku="A1") == "wh1:A1"
            assert await ada.call(inventory.lookup, "B2") == "wh1:B2"

            assert await ada.confirm("Delete positional ord-9?").call(
                delete_pos_only, "ord-9"
            ) == {"removed": "ord-9", "item": "ord-9"}
            assert await ada.confirm("Delete ord-10 (expired)?").call(
                delete_pos_and_kw, "ord-10", reason="expired"
            ) == {"removed": "ord-10:expired", "item": "ord-10"}

    run(exercise)


@pytest.mark.filterwarnings("ignore:.*ReadOnly.*:UserWarning")
def test_testing_client_hydration_and_input_serialization_edge_cases() -> None:
    """Regressions: symmetric alias unions, strict JSON unions, UUID dict keys, base64 bytes, sets, RootModel."""
    app = _app("com.example/testing-edge")
    sample_uid = UUID("12345678-1234-5678-1234-567812345678")
    sample_dt = datetime(2026, 6, 1, 9, 30, tzinfo=UTC)

    def ref_tag(ref: AccountRef | WorkspaceRef) -> str:
        return f"{'workspace' if isinstance(ref, WorkspaceRef) else 'account'}:{ref.id}"

    @app.write
    def accept_serialized(inp: CustomSerializedInput) -> str:
        """Receive a BaseModel input that defines a custom field_serializer."""
        return inp.tag

    @app.write
    def accept_reversed_list(inp: ReversedListInput) -> str:
        """Accept a list transformed by a non-idempotent input serializer."""
        return ",".join(str(v) for v in inp.items)

    @app.write
    def accept_crossed_transfer(transfer: CrossedAliasTransfer) -> str:
        """Transfer from source to destination (crossed serialization_alias)."""
        return f"{transfer.source}->{transfer.destination}"

    @app.write
    def accept_multi_choice_alias(inp: MultiChoiceAliasInput) -> str:
        """Accept a nested model whose serialization_alias matches its primary AliasChoices key."""
        return inp.user_id

    @app.write
    def accept_overlap_by_name(inp: OverlapByNameInput) -> str:
        """Accept validate_by_name=True when preferred aliases take precedence over fallback names."""
        return f"{inp.source}->{inp.destination}"

    @app.write
    def accept_nested_alias_precedence(inp: NestedAliasPrecedenceInput) -> str:
        """Reject inputs whose nested AliasPath would overwrite another field on the server."""
        return f"{inp.user_id}:{inp.details.identifier}"

    @app.read
    def get_aliased_computed_td_union() -> AliasedComputedOrderTD | OtherNoteTD:
        """Return an aliased TypedDict containing a strict computed model inside a union."""
        return {"order_id": "ord-7", "detail": StrictComputedModel(x=3)}

    @app.read
    def get_left_to_right_computed_union() -> Annotated[
        CompVariantA | CompVariantC, Field(union_mode="left_to_right")
    ]:
        """Hydrate a left_to_right union with a strict computed model."""
        return CompVariantA(x=3)

    @app.read
    def get_discriminated_computed_union() -> Annotated[
        Annotated[DiscCompA, Tag("a")] | Annotated[DiscCompB, Tag("b")],
        Discriminator(_pick_disc_kind),
    ]:
        """Hydrate a callable-Discriminator union with a strict computed model."""
        return DiscCompA(x=3)

    @app.read
    def get_layered_hook_computed_union() -> Annotated[
        InnerHookedCompUnion, AfterValidator(_title_label)
    ]:
        """Preserve inner-to-outer AfterValidator order when hydrating a computed union alias."""
        return LabeledCompModel(label="HELLO")

    @app.write
    def accept_abs_asymmetric(
        n: Annotated[int, AfterValidator(abs), PlainSerializer(_neg_as_str)],
    ) -> str:
        """Accept an integer with AfterValidator(abs) and a negative-only string serializer."""
        return str(n)

    @app.read
    def get_ambiguous_computed_union() -> CompVariantA | CompVariantB:
        """Return a union whose computed fields produce identical wire payloads."""
        return CompVariantB(y=6)

    @app.read
    def get_unambiguous_computed_union() -> CompVariantA | CompVariantC:
        """Return a computed-field union where only one arm reproduces the wire payload."""
        return CompVariantA(x=3)

    @app.write
    def echo_strict_computed(env: OuterComputedEnvelope) -> OuterComputedEnvelope:
        """Omit computed fields on input and hydrate extra='forbid' computed fields on output."""
        return env

    @app.write
    def accept_uuid_map(labels: dict[UUID, str]) -> str:
        """Accept a dict keyed by UUID."""
        first_key, first_val = next(iter(labels.items()))
        return f"{first_key}:{first_val}"

    @app.write
    def accept_ref_union(ref: AccountRef | WorkspaceRef) -> str:
        """Distinguish union arms sharing Python field names and differing by wire aliases."""
        return ref_tag(ref)

    @app.write
    def accept_ref_list_union(refs: list[AccountRef] | list[WorkspaceRef]) -> str:
        """Distinguish a union of homogeneous lists of alias-distinguished models."""
        return ",".join(ref_tag(r) for r in refs)

    @app.write
    def accept_td_union(payload: WorkspacePayloadTD | AccountPayloadTD) -> str:
        """Distinguish TypedDict union arms with omitted NotRequired fields."""
        return ref_tag(payload["ref"])

    @app.write
    def accept_optional_contact_td(td: OptionalContactTD) -> OptionalContactTD:
        """Round-trip a TypedDict with Required, NotRequired, and ReadOnly aliased model fields."""
        return td

    @app.write
    def accept_pydantic_dc(dc: AliasedPydanticDC) -> AliasedPydanticDC:
        """Round-trip a Pydantic dataclass with a required field alias."""
        return dc

    @app.write
    def accept_root_list(entries: RootEntryList) -> RootEntryListOut:
        """Accept a RootModel wrapping a list of aliased models and return it nested."""
        return RootEntryListOut(entries=entries)

    @app.read
    def get_same_key_union(as_str: bool) -> IntValOut | StrValOut:
        """Prefer exact string match over numeric string coercion in same-key output unions."""
        return StrValOut(x="123") if as_str else IntValOut(x=123)

    @app.write
    def echo_b64_envelope(env: Base64Envelope) -> Base64Envelope:
        """Round-trip a nested model configured with base64 JSON bytes."""
        return env

    @app.write
    def echo_b64_parent(env: Base64ParentEnvelope) -> Base64ParentEnvelope:
        """Keep UTF-8 bytes on a default child inside a base64-configured parent."""
        assert env.outer == b"outer" and env.child.data == b"hello"
        return env

    @app.write
    def echo_before_val_dt(item: BeforeValWithDt) -> BeforeValWithDt:
        """Round-trip a model with @model_validator(mode='before') and AwareDatetime."""
        return item

    @app.read
    def get_set_tags() -> SetTagsOut:
        """Hydrate an unordered set[str] field regardless of set bucket order."""
        tags = {f"k{i}" for i in range(40)}
        for i in range(0, 40, 2):
            tags.remove(f"k{i}")
        return SetTagsOut(tags=tags)

    @app.read
    def get_typed_extra_uuid() -> TypedExtraUUIDOut:
        """Return a model with typed __pydantic_extra__: dict[str, UUID]."""
        return TypedExtraUUIDOut(id="1", identifier=sample_uid)  # type: ignore[call-arg]

    @app.read
    def get_non_init_dc() -> NonInitDC:
        """Return a dataclass containing an init=False field."""
        return NonInitDC(x=1)

    @app.read
    def get_frozen_non_init_dc() -> FrozenNonInitDC:
        """Return a frozen dataclass containing an init=False field."""
        return FrozenNonInitDC(x=2)

    @app.write
    def accept_optional_ser(inp: OptionalSerializerInput) -> str:
        """Honor unless-none and json-unless-none on field serializers when fields are None."""
        return f"{inp.tag}:{inp.label}"

    async def exercise() -> None:
        async with connect(app) as client:
            contact_td: OptionalContactTD = {
                "primary": AliasedContact.model_validate({"userId": "ada"}),
                "backup": AliasedContact.model_validate({"userId": "grace"}),
                "audit": AliasedContact.model_validate({"userId": "linus"}),
            }
            got_td = await client.call(accept_optional_contact_td, td=contact_td)
            assert (
                got_td["primary"].user_id,
                got_td["backup"].user_id,
                got_td["audit"].user_id,
            ) == ("ada", "grace", "linus")
            got_pdc = await client.call(
                accept_pydantic_dc, dc=AliasedPydanticDC(userId=7)
            )
            assert got_pdc == AliasedPydanticDC(userId=7) and got_pdc.user_id == 7
            got_root = await client.call(
                accept_root_list,
                entries=RootEntryList([RootEntry.model_validate({"itemId": 7})]),
            )
            assert [e.item_id for e in got_root.entries.root] == [7]
            assert await client.call(get_same_key_union, as_str=True) == StrValOut(
                x="123"
            )
            assert await client.call(get_same_key_union, as_str=False) == IntValOut(
                x=123
            )
            b64_env = Base64Envelope(
                child=Base64Payload.model_validate({"dataB64": "aGVsbG8="})
            )
            assert (await client.call(echo_b64_envelope, env=b64_env)).child.data == (
                b"hello"
            )
            b64_parent = Base64ParentEnvelope(
                outer=b"outer",
                child=Utf8ChildPayload.model_validate({"dataUtf8": b"hello"}),
            )
            got_b64_parent = await client.call(echo_b64_parent, env=b64_parent)
            assert (got_b64_parent.outer, got_b64_parent.child.data) == (
                b"outer",
                b"hello",
            )
            assert await client.call(
                echo_before_val_dt, item=BeforeValWithDt(at=sample_dt)
            ) == BeforeValWithDt(at=sample_dt)
            comp_env = OuterComputedEnvelope(
                child=StrictComputedModel(x=3), dc=StrictComputedDC(x=4)
            )
            got_comp = await client.call(echo_strict_computed, env=comp_env)
            assert (
                got_comp == comp_env
                and got_comp.child.double_x == 6
                and got_comp.dc.double_x == 8
            )
            with pytest.raises(TypeError, match="asymmetric"):
                await client.call(
                    accept_crossed_transfer,
                    transfer=CrossedAliasTransfer(source="A", destination="B"),
                )
            with pytest.raises(TypeError, match="asymmetric"):
                await client.call(
                    accept_reversed_list,
                    inp=ReversedListInput(items=[1, 2]),
                )
            raw_rev = _ok(
                await client.call_tool(
                    "accept_reversed_list", {"inp": {"items": [2, 1]}}
                )
            )
            assert raw_rev.content[0].text == "2,1"  # type: ignore[union-attr]
            with pytest.raises(TypeError, match="asymmetric"):
                await client.call(
                    accept_nested_alias_precedence,
                    inp=NestedAliasPrecedenceInput.model_validate(
                        {"userId": 1, "details": {"identifier": 2}}
                    ),
                )
            assert (
                await client.call(
                    accept_overlap_by_name,
                    inp=OverlapByNameInput(destination="A", target="B"),
                )
                == "A->B"
            )
            assert (
                await client.call(
                    accept_multi_choice_alias,
                    inp=MultiChoiceAliasInput.model_validate({"userId": "ada"}),
                )
                == "ada"
            )
            assert await client.call(get_aliased_computed_td_union) == {
                "order_id": "ord-7",
                "detail": StrictComputedModel(x=3),
            }
            assert await client.call(get_left_to_right_computed_union) == CompVariantA(
                x=3
            )
            assert await client.call(get_discriminated_computed_union) == DiscCompA(x=3)
            assert await client.call(
                get_layered_hook_computed_union
            ) == LabeledCompModel(label="Hello")
            with pytest.raises(TypeError, match="asymmetric"):
                await client.call(accept_abs_asymmetric, n=-5)
            assert await client.call(accept_abs_asymmetric, n=5) == "5"
            with pytest.raises(TypeError, match="Cannot hydrate"):
                await client.call(get_ambiguous_computed_union)
            assert await client.call(get_unambiguous_computed_union) == CompVariantA(
                x=3
            )
            assert await client.call(get_set_tags) == SetTagsOut(
                tags={f"k{i}" for i in range(1, 40, 2)}
            )
            got_typed_extra = await client.call(get_typed_extra_uuid)
            assert got_typed_extra.model_extra == {"identifier": sample_uid}
            assert "identifier" in got_typed_extra.model_fields_set
            assert await client.call(get_non_init_dc) == NonInitDC(x=1)
            assert await client.call(get_frozen_non_init_dc) == FrozenNonInitDC(x=2)

            ws_ref = WorkspaceRef.model_validate({"workspaceId": 7})
            acc_ref = AccountRef.model_validate({"accountId": 9})

            str_cases: list[tuple[Callable[..., str], dict[str, Any], str]] = [
                (
                    accept_serialized,
                    {"inp": CustomSerializedInput(tag="hello")},
                    "HELLO",
                ),
                (
                    accept_uuid_map,
                    {"labels": {sample_uid: "primary"}},
                    f"{sample_uid}:primary",
                ),
                (accept_ref_union, {"ref": ws_ref}, "workspace:7"),
                (accept_ref_union, {"ref": acc_ref}, "account:9"),
                (
                    accept_ref_list_union,
                    {"refs": [WorkspaceRef.model_validate({"workspaceId": 11})]},
                    "workspace:11",
                ),
                (accept_td_union, {"payload": {"ref": ws_ref}}, "workspace:7"),
                (accept_td_union, {"payload": {"ref": acc_ref}}, "account:9"),
                (
                    accept_optional_ser,
                    {"inp": OptionalSerializerInput(tag=None, label=None)},
                    "None:None",
                ),
                (
                    accept_optional_ser,
                    {"inp": OptionalSerializerInput(tag="hi", label="ok")},
                    "HI:OK",
                ),
            ]
            for fn, call_kwargs, expected in str_cases:
                assert await client.call(fn, **call_kwargs) == expected

    run(exercise)


def _static_typing_negative_checks() -> None:
    """Verified by mypy --strict --strict-equality: illegal calls and mismatches are compile errors."""
    app = _app("com.example/typed")

    def confirm_str(ctx: RequestContext, id: str) -> Prompt[str]:
        return ask(f"Delete {id}?", id)

    @app.destructive(confirm=confirm_str)
    def remove_id(confirmed: Confirmed[str], id: str) -> Removed:
        """Remove by id."""
        return {"removed": confirmed.value, "item": id}

    @app.destructive(confirm=confirm_str)  # type: ignore[arg-type]
    def wrong_payload(confirmed: Confirmed[int], id: str) -> Removed:
        """Wrong Confirmed payload type."""
        return {"removed": str(confirmed.value), "item": id}

    @app.destructive(confirm=confirm_str)  # type: ignore[arg-type]
    def missing_conf_param(id: str) -> Removed:
        """Missing Confirmed parameter."""
        return {"removed": id, "item": id}

    App("com.example/orders", version="0.1.0", description="Valid", auth=object())  # type: ignore[call-arg]
    remove_id(id="1")  # type: ignore[call-arg]
    remove_id(RequestContext(None, None), id="1")  # type: ignore[arg-type]

    async def _test_call_typing(client: Any) -> None:
        async with connect(app) as ada:
            ok: Removed = await ada.call(remove_id, id="1")
            _ = ok
            await ada.call(remove_id, id=123)  # type: ignore[call-overload]
            await ada.call(remove_id, id="1", extra=True)  # type: ignore[call-overload]

            @app.read
            def get_order() -> OrderView:
                """Get order."""
                return OrderView("1", "lamp", 100, datetime(2026, 1, 1, tzinfo=UTC))

            got = await ada.call(get_order)
            assert got.id == "1"
            assert got == {"id": "1"}  # type: ignore[comparison-overlap]
            _ = client
