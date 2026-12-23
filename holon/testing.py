"""Test a Holon app over the same ASGI and streamable HTTP MCP path Holon serves.

async with connect(app, principal={"subject": "ada"}, caller="web-checkout") as ada:
    eve = ada.as_({"subject": "eve"})
    assert await ada.call(greet, name="Ada") == {"result": "Hello, Ada!"}
    removed = await ada.confirm("Cancel order ada-1?").call(remove, id="ada-1")
"""

from __future__ import annotations

import base64
import dataclasses
import inspect
import json
import typing
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Mapping,
    MutableMapping,
    Sequence,
)
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from enum import Enum
from pathlib import Path
from typing import (
    Annotated,
    Any,
    Concatenate,
    Literal,
    NotRequired,
    ParamSpec,
    TypedDict,
    TypeVar,
    cast,
    get_args,
    get_origin,
    overload,
)

import anyio
import httpx2
from mcp import Client
from mcp.client.streamable_http import streamable_http_client
from mcp.server import MCPServer
from mcp.server.mcpserver import Context as McpContext
from mcp.server.mcpserver.resolve import find_resolved_parameters
from mcp.types import (
    LATEST_PROTOCOL_VERSION,
    CallToolRequest,
    CallToolRequestParams,
    CallToolResult,
    DiscoverRequest,
    DiscoverResult,
    ElicitRequest,
    ElicitRequestParams,
    ElicitResult,
    Implementation,
    InputRequiredResult,
    InputResponses,
    PaginatedRequestParams,
    ReadResourceResult,
    Resource,
    TextContent,
    Tool,
)
from pydantic import (
    BaseModel,
    PydanticInvalidForJsonSchema,
    RootModel,
    Tag,
    TypeAdapter,
    ValidationError,
)
from pydantic.fields import FieldInfo
from starlette.types import ASGIApp

from holon._generated import _exact_validator
from holon.app import (
    _FORMAT_CHECKER,
    Confirmed,
    _close_schema_objects,
    _confirmed_type,
    _extract_declared,
    _HolonTool,
    _is_mcp_context,
    _is_request_context,
    _pydantic_type,
    _unwrap_type,
)
from holon.client import ToolCallError, _declare_elicitation
from holon.context import (
    Caller,
    RequestContext,
    _valid_app_name,
    _valid_session_name,
)
from holon.ext.files._wire import RESULT_TYPE
from holon.serve import App as ServeApp
from holon.serve import _asgi

__all__ = ["Connected", "ToolCallError", "Who", "accept", "connect", "decline"]

_REPLY: TypeAdapter[CallToolResult | InputRequiredResult] = TypeAdapter(
    Annotated[
        Annotated[CallToolResult, Tag("complete")]
        | Annotated[InputRequiredResult, Tag("input_required")],
        RESULT_TYPE,
    ]
)
Elicit = Callable[[ElicitRequestParams], Awaitable[ElicitResult]]

P = ParamSpec("P")
R = TypeVar("R")
_T = TypeVar("_T")
_Ctx = TypeVar("_Ctx", Confirmed[Any], RequestContext, McpContext[Any, Any])


class _Unset:
    pass


_UNSET = _Unset()


class Who(TypedDict):
    """Caller identity for a test request, matching what Holon admits."""

    subject: str
    issuer: NotRequired[str]
    client_id: NotRequired[str]
    scopes: NotRequired[list[str]]
    claims: NotRequired[dict[str, Any]]
    actor: NotRequired[dict[str, Any]]


async def accept(asked: ElicitRequestParams) -> ElicitResult:
    """Answer accept to any elicitation prompt."""
    return ElicitResult(action="accept", content={})


async def decline(asked: ElicitRequestParams) -> ElicitResult:
    """Answer decline to any elicitation prompt."""
    return ElicitResult(action="decline")


def _headers(principal: Who | None, caller: str | Caller | None) -> dict[str, str]:
    headers: dict[str, str] = {}
    if principal is not None:
        admitted: dict[str, Any] = {
            "iss": principal.get("issuer", "https://issuer.test"),
            "sub": principal["subject"],
            "client_id": principal.get("client_id", "holon-testing"),
            "scope": " ".join(principal.get("scopes", [])),
        }
        if "claims" in principal:
            admitted["claims"] = principal["claims"]
        if "actor" in principal:
            admitted["act"] = principal["actor"]
        encoded = base64.urlsafe_b64encode(
            json.dumps({"principal": admitted}).encode()
        ).rstrip(b"=")
        headers["x-holon-context"] = f"e30.{encoded.decode()}.test"
    if caller is not None:
        session, app_name = (
            (caller.session, caller.app)
            if isinstance(caller, Caller)
            else (caller.partition("/")[0], caller.partition("/")[2])
            if "/" in caller
            else ("test", caller)
        )
        if not _valid_session_name(session) or not _valid_app_name(app_name):
            raise ValueError(
                f"Invalid caller {caller!r}; expected 'app', 'session/app', or Caller."
            )
        headers["x-holon-caller"] = f"{session}/{app_name}"
    return headers


def _object_fields(value: Any) -> Mapping[str, Any]:
    """Map wire keys to attribute values for a hydrated model, dataclass, or mapping."""
    if isinstance(value, BaseModel):
        out: dict[str, Any] = dict(value.__pydantic_extra__ or {})
        for k, f in type(value).model_fields.items():
            out[f.serialization_alias or f.alias or k] = getattr(value, k, None)
        for k, cf in type(value).model_computed_fields.items():
            out[cf.alias or k] = getattr(value, k, None)
        return out
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        pfields = getattr(type(value), "__pydantic_fields__", None)
        out = {
            (
                (pfields[f.name].serialization_alias or pfields[f.name].alias or f.name)
                if pfields and f.name in pfields
                else f.name
            ): getattr(value, f.name, None)
            for f in dataclasses.fields(value)
        }
        decs = getattr(type(value), "__pydantic_decorators__", None)
        if decs is not None:
            for k, dec in decs.computed_fields.items():
                out[dec.info.alias or k] = getattr(value, k, None)
        return out
    if isinstance(value, Mapping):
        return {
            (k if isinstance(k, str) else str(k.value if isinstance(k, Enum) else k)): v
            for k, v in value.items()
        }
    return {}


def _wire_equal(expected: Any, actual: Any, hydrated: Any = None) -> bool:
    """Compare JSON wire payloads strictly on bool/int, allowing unordered ``set``/``frozenset`` lists."""
    if isinstance(hydrated, RootModel):
        hydrated = hydrated.root
    if isinstance(expected, bool) or isinstance(actual, bool):
        return type(expected) is type(actual) and expected == actual
    if isinstance(expected, Mapping) and isinstance(actual, Mapping):
        if expected.keys() != actual.keys():
            return False
        attrs = _object_fields(hydrated)
        return all(_wire_equal(expected[k], actual[k], attrs.get(k)) for k in expected)
    if isinstance(expected, list) and isinstance(actual, list):
        if len(expected) != len(actual):
            return False
        if isinstance(hydrated, (set, frozenset)):
            return sorted(json.dumps(x, sort_keys=True) for x in expected) == sorted(
                json.dumps(x, sort_keys=True) for x in actual
            )
        seq = hydrated if isinstance(hydrated, Sequence) else ()
        return all(
            _wire_equal(a, b, seq[i] if i < len(seq) else None)
            for i, (a, b) in enumerate(zip(expected, actual, strict=True))
        )
    return bool(expected == actual)


def _validate_json(adapter: TypeAdapter[Any], value: Any, raw_json: str) -> Any:
    """Validate wire JSON strictly, allowing lax fallback only when ``value`` matches validation JSON Schema."""
    try:
        return adapter.validate_json(raw_json, strict=True)
    except ValidationError as exc:
        try:
            schema = adapter.json_schema(mode="validation")
        except (PydanticInvalidForJsonSchema, ValueError):
            raise exc from None
        if not _exact_validator(schema, format_checker=_FORMAT_CHECKER).is_valid(value):
            raise
        return adapter.validate_json(raw_json)


def _resolve_schema(
    schema: Mapping[str, Any], defs: Mapping[str, Any]
) -> Mapping[str, Any]:
    ref = schema.get("$ref")
    if isinstance(ref, str) and ref.startswith("#/$defs/"):
        target = defs.get(ref.removeprefix("#/$defs/"))
        if isinstance(target, Mapping):
            return target
    return schema


def _as_map(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


_MAX_COMPUTED_CANDIDATES = 32


def _strip_computed_candidates(
    data: Any,
    ser: Mapping[str, Any],
    val: Mapping[str, Any],
    ser_defs: Mapping[str, Any],
    val_defs: Mapping[str, Any],
) -> list[Any]:
    """Return candidate payloads with declared ``@computed_field`` keys stripped."""
    ser = _resolve_schema(ser, ser_defs)
    val = _resolve_schema(val, val_defs)
    if isinstance(branches := ser.get("anyOf") or ser.get("oneOf"), list):
        vbranches = val.get("anyOf") or val.get("oneOf")
        out: list[Any] = []
        for i, branch in enumerate(branches):
            if not isinstance(branch, Mapping):
                continue
            full = {**branch, "$defs": dict(ser_defs)} if ser_defs else dict(branch)
            if _exact_validator(full, format_checker=_FORMAT_CHECKER).is_valid(data):
                vb = (
                    vbranches[i]
                    if isinstance(vbranches, list)
                    and i < len(vbranches)
                    and isinstance(vbranches[i], Mapping)
                    else val
                )
                for cand in _strip_computed_candidates(
                    data, branch, vb, ser_defs, val_defs
                ):
                    if cand not in out:
                        out.append(cand)
                        if len(out) > _MAX_COMPUTED_CANDIDATES:
                            return []
        return out or [data]
    if isinstance(data, list):
        if isinstance(prefix := ser.get("prefixItems"), list):
            vp: list[Any] = (
                vp_raw if isinstance(vp_raw := val.get("prefixItems"), list) else []
            )
            item_cands = [
                _strip_computed_candidates(
                    item,
                    _as_map(prefix[i]) if i < len(prefix) else {},
                    _as_map(vp[i]) if i < len(vp) else {},
                    ser_defs,
                    val_defs,
                )
                for i, item in enumerate(data)
            ]
        elif isinstance(items := ser.get("items"), Mapping):
            vi = _as_map(val.get("items"))
            item_cands = [
                _strip_computed_candidates(item, items, vi, ser_defs, val_defs)
                for item in data
            ]
        else:
            return [data]
        lists: list[list[Any]] = [[]]
        for cands in item_cands:
            lists = [acc + [c] for acc in lists for c in cands]
            if not lists or len(lists) > _MAX_COMPUTED_CANDIDATES:
                return []
        return lists
    if not isinstance(data, Mapping):
        return [data]
    sprops, vprops = _as_map(ser.get("properties")), _as_map(val.get("properties"))
    sadd, vadd = (
        _as_map(ser.get("additionalProperties")),
        _as_map(val.get("additionalProperties")),
    )
    computed = {
        k
        for k, prop in sprops.items()
        if isinstance(prop, Mapping)
        and prop.get("readOnly") is True
        and k not in vprops
    }
    if not computed and not sprops and not sadd:
        return [data]
    dicts: list[dict[str, Any]] = [{}]
    for k, v in data.items():
        if k in computed:
            continue
        cands = _strip_computed_candidates(
            v,
            _as_map(sprops.get(k)) or sadd,
            _as_map(vprops.get(k)) or vadd,
            ser_defs,
            val_defs,
        )
        dicts = [{**acc, k: c} for acc in dicts for c in cands]
        if not dicts or len(dicts) > _MAX_COMPUTED_CANDIDATES:
            return []
    return dicts


def _to_wire_input(value: Any, annotation: Any = inspect.Parameter.empty) -> Any:
    """Serialize a Python argument to JSON wire shape, failing closed on asymmetric schemas."""
    if annotation in (inspect.Parameter.empty, Any):
        return TypeAdapter(Any).dump_python(
            value,
            mode="json",
            by_alias=True,
            serialize_as_any=True,
            exclude_computed_fields=True,
        )
    target: Any = annotation
    if get_origin(annotation) is Annotated:
        inner, *extras = get_args(annotation)
        kept = [m for m in extras if not isinstance(m, FieldInfo)]
        target = Annotated[(inner, *kept)] if kept else inner
    adapter: TypeAdapter[Any] = TypeAdapter(_pydantic_type(target))
    dumped = adapter.dump_python(
        value,
        mode="json",
        by_alias=True,
        exclude_computed_fields=True,
        warnings="none",
    )
    try:
        adapter.validate_python(value)
        raw_json = json.dumps(dumped, allow_nan=False)
    except (ValidationError, TypeError, ValueError):
        return dumped
    msg = (
        f"Cannot serialize {annotation} to wire JSON because its serialization "
        "and validation schemas are asymmetric; declare symmetric Field(alias=...) "
        "or use call_tool()."
    )
    try:
        schema = _close_schema_objects(adapter.json_schema(mode="validation"))
        if not _exact_validator(schema, format_checker=_FORMAT_CHECKER).is_valid(
            dumped
        ):
            raise TypeError(msg)
        roundtripped = _validate_json(adapter, dumped, raw_json)
    except (ValidationError, PydanticInvalidForJsonSchema, ValueError) as exc:
        raise TypeError(msg) from exc
    redumped = adapter.dump_python(
        roundtripped,
        mode="json",
        by_alias=True,
        exclude_computed_fields=True,
        warnings="none",
    )
    if not _wire_equal(dumped, redumped, roundtripped):
        raise TypeError(msg)
    return dumped


def _wire_arguments(
    server: MCPServer[Any],
    fn: Callable[..., Any],
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
) -> tuple[str, dict[str, Any], Any]:
    """Bind call arguments to a tool's wire JSON payload and return ``(name, wire_args, return_annotation)``."""
    target = (
        _extract_declared(fn).fn if getattr(fn, "__holon__", None) is not None else fn
    )
    name: str = target.__name__
    hints = typing.get_type_hints(target, include_extras=True)
    sig = inspect.signature(target)
    resolved_params = find_resolved_parameters(target)

    wire_params = [
        param
        for param in sig.parameters.values()
        if param.name not in resolved_params
        and not _confirmed_type(ann := hints.get(param.name, inspect.Parameter.empty))[
            0
        ]
        and not _is_request_context(ann)
        and not _is_mcp_context(ann)
    ]
    bound = inspect.Signature(wire_params).bind(*args, **kwargs)

    tool = server._tool_manager.get_tool(name)
    param_to_wire: dict[str, str] = {}
    if isinstance(tool, _HolonTool):
        param_to_wire = tool._spec.param_to_wire
    elif tool is not None:
        for fname, finfo in tool.fn_metadata.arg_model.model_fields.items():
            wname = (
                finfo.validation_alias
                if isinstance(finfo.validation_alias, str)
                else finfo.alias
            )
            if wname:
                param_to_wire[fname] = wname

    payload = {
        param_to_wire.get(pname, pname): _to_wire_input(
            value, hints.get(pname, inspect.Parameter.empty)
        )
        for pname, value in bound.arguments.items()
    }
    return name, payload, hints.get("return", inspect.Parameter.empty)


def _hydrate_result(return_annotation: Any, result: CallToolResult) -> Any:
    """Hydrate a wire ``CallToolResult`` into the function's declared Python return type."""
    inner = _unwrap_type(return_annotation)
    if inner is None or inner is type(None):
        return None
    text = "\n".join(
        part.text for part in result.content if isinstance(part, TextContent)
    )
    if inner is str or (
        get_origin(inner) is Literal
        and all(isinstance(arg, str) for arg in get_args(inner))
    ):
        return text
    if return_annotation is inspect.Parameter.empty:
        return (
            result.structured_content
            if result.structured_content is not None
            else (text if result.content else None)
        )
    if result.structured_content is None:
        return None
    adapter: TypeAdapter[Any] = TypeAdapter(_pydantic_type(return_annotation))
    raw_json = json.dumps(result.structured_content)
    msg = (
        f"Cannot hydrate {return_annotation} from wire output; "
        "declare symmetric aliases/validators or use call_tool()."
    )
    try:
        hydrated = _validate_json(adapter, result.structured_content, raw_json)
    except ValidationError as exc:
        try:
            ser_schema = adapter.json_schema(mode="serialization")
            val_schema = adapter.json_schema(mode="validation")
        except (PydanticInvalidForJsonSchema, ValueError):
            raise TypeError(msg) from exc
        candidates = [
            c
            for c in _strip_computed_candidates(
                result.structured_content,
                ser_schema,
                val_schema,
                ser_schema.get("$defs") or {},
                val_schema.get("$defs") or {},
            )
            if c != result.structured_content
        ]
        survivors: list[Any] = []
        for cand in candidates:
            try:
                got = _validate_json(adapter, cand, json.dumps(cand))
            except ValidationError:
                continue
            redumped = adapter.dump_python(
                got, mode="json", by_alias=True, warnings="none"
            )
            if _wire_equal(result.structured_content, redumped, got) and not any(
                type(s) is type(got) and s == got for s in survivors
            ):
                survivors.append(got)
        if len(survivors) != 1:
            raise TypeError(msg) from exc
        return survivors[0]
    reserialized = adapter.dump_python(
        hydrated, mode="json", by_alias=True, warnings="none"
    )
    if not _wire_equal(result.structured_content, reserialized, hydrated):
        raise TypeError(
            f"Cannot hydrate {return_annotation} losslessly from wire output; "
            "declare symmetric aliases/validators or use call_tool()."
        )
    return hydrated


@dataclasses.dataclass(frozen=True)
class Connected:
    """A test client connected to a Holon app as one identity."""

    _app: ASGIApp = dataclasses.field(repr=False)
    _server: MCPServer[Any] = dataclasses.field(repr=False)
    _principal: Who | None = dataclasses.field(default=None, repr=False)
    _caller: str | Caller | None = dataclasses.field(default=None, repr=False)
    _elicit: Elicit | None = dataclasses.field(default=None, repr=False)
    _expected_confirm: str | None = dataclasses.field(default=None, repr=False)

    @property
    def _headers(self) -> dict[str, str]:
        return _headers(self._principal, self._caller)

    def as_(
        self,
        principal: Who | None,
        *,
        caller: str | Caller | None | _Unset = _UNSET,
    ) -> Connected:
        """Return a client view calling as ``principal``, preserving ``caller`` unless overridden."""
        next_caller = self._caller if isinstance(caller, _Unset) else caller
        return dataclasses.replace(self, _principal=principal, _caller=next_caller)

    def confirm(self, expected_question: str) -> Connected:
        """Return a client view asserting that the next call asks ``expected_question`` and accepting it."""
        return dataclasses.replace(
            self, _expected_confirm=expected_question, _elicit=None
        )

    def using(self, *, elicit: Elicit) -> Connected:
        """Return a client view answering elicitations with ``elicit``."""
        return dataclasses.replace(self, _elicit=elicit, _expected_confirm=None)

    @overload
    async def call(
        self,
        fn: Callable[Concatenate[_Ctx, P], Awaitable[R]],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> R: ...
    @overload
    async def call(
        self,
        fn: Callable[Concatenate[_Ctx, P], R],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> R: ...
    @overload
    async def call(
        self,
        fn: Callable[P, Awaitable[R]],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> R: ...
    @overload
    async def call(
        self,
        fn: Callable[P, R],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> R: ...
    async def call(
        self,
        fn: Callable[..., Any],
        /,
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        """Call a declared function over MCP HTTP and hydrate its typed return value."""
        name, payload, return_annotation = _wire_arguments(
            self._server, fn, args, kwargs
        )
        if self._expected_confirm is not None:
            expected = self._expected_confirm
            asked = False

            async def check_confirm(params: ElicitRequestParams) -> ElicitResult:
                nonlocal asked
                if params.message != expected:
                    raise AssertionError(
                        f"Expected confirmation prompt {expected!r}, "
                        f"got {params.message!r}."
                    )
                asked = True
                return ElicitResult(action="accept")

            result = await self.using(elicit=check_confirm).call_tool(
                name, payload, _max_rounds=2
            )
            if isinstance(result, InputRequiredResult) and not asked:
                raise AssertionError(
                    f"Expected confirmation prompt {expected!r}, "
                    "but the server returned no elicitation request."
                )
            if isinstance(result, CallToolResult) and not result.is_error and not asked:
                raise AssertionError(
                    f"Expected confirmation prompt {expected!r}, "
                    f"but {name} completed without asking."
                )
        else:
            result = await self.call_tool(name, payload)
        if isinstance(result, InputRequiredResult) or result.is_error:
            raise ToolCallError("app", name, result)
        return _hydrate_result(return_annotation, result)

    async def list_tools(self) -> list[Tool]:
        """List tools exposed by the app."""
        async with self._client() as client:
            return (await client.list_tools()).tools

    async def list_resources(self) -> list[Resource]:
        """List resources exposed by the app."""
        async with self._client() as client:
            return (await client.list_resources()).resources

    async def read_resource(self, uri: str) -> ReadResourceResult:
        """Read a resource by URI."""
        async with self._client() as client:
            return await client.read_resource(uri)

    async def discover(self) -> DiscoverResult:
        """Send a ``server/discover`` request and return capabilities and versions."""
        async with self._client() as client:
            return await client.session.send_request(DiscoverRequest(), DiscoverResult)

    async def call_tool(
        self,
        name: str,
        arguments: dict[str, Any] | None = None,
        *,
        input_responses: InputResponses | None = None,
        request_state: str | None = None,
        _max_rounds: int = 10,
    ) -> CallToolResult | InputRequiredResult:
        """Send a raw ``tools/call`` request and return the full MCP result."""
        async with self._client() as client:
            await _populate_tool_headers(client)
            result: CallToolResult | InputRequiredResult
            for step in range(_max_rounds):
                result = await client.session.send_request(
                    CallToolRequest(
                        params=CallToolRequestParams(
                            name=name,
                            arguments=arguments or {},
                            input_responses=input_responses,
                            request_state=request_state,
                        )
                    ),
                    _REPLY,
                )
                if (
                    step == _max_rounds - 1
                    or self._elicit is None
                    or not isinstance(result, InputRequiredResult)
                ):
                    break
                input_responses = {
                    key: await self._elicit(request.params)
                    for key, request in (result.input_requests or {}).items()
                    if isinstance(request, ElicitRequest)
                }
                if not input_responses:
                    break
                request_state = result.request_state
            return result

    @asynccontextmanager
    async def _client(self) -> AsyncIterator[Client]:
        transport = httpx2.ASGITransport(app=self._app)
        async with (
            _keep_error(
                httpx2.AsyncClient(transport=transport, headers=dict(self._headers))
            ) as http,
            _keep_error(
                Client(
                    streamable_http_client(
                        "http://app.test/mcp",
                        http_client=http,
                        max_sse_event_size=None,
                    ),
                    client_info=Implementation(name="holon-testing", version="0"),
                    mode=LATEST_PROTOCOL_VERSION,
                    elicitation_callback=_declare_elicitation,
                )
            ) as client,
        ):
            yield client


@asynccontextmanager
async def _keep_error(cm: AbstractAsyncContextManager[_T]) -> AsyncIterator[_T]:
    """Yield from ``cm`` so a body exception is not masked by teardown errors."""
    failure: Exception | None = None
    try:
        async with cm as value:
            try:
                yield value
            except Exception as error:  # noqa: BLE001
                failure = error
    except Exception:
        if failure is None:
            raise
    if failure is not None:
        raise failure


async def _populate_tool_headers(client: Client) -> None:
    """List tools once on ``client.session`` so ``x-mcp-header`` arguments emit ``Mcp-Param-*`` headers."""
    cursor: str | None = None
    seen: set[str] = set()
    for _ in range(1000):
        params = PaginatedRequestParams(cursor=cursor) if cursor is not None else None
        page = await client.session.list_tools(params=params)
        if page.next_cursor is None or page.next_cursor in seen:
            return
        seen.add(page.next_cursor)
        cursor = page.next_cursor


@asynccontextmanager
async def connect(
    server: MCPServer[Any],
    *,
    principal: Who | None = None,
    caller: str | Caller | None = None,
) -> AsyncIterator[Connected]:
    """Serve ``server`` over Holon's ASGI stack and yield a connected test client."""
    raw_page = getattr(server, "page", None) or getattr(server, "frontend", None)
    frontend = Path(raw_page) if raw_page is not None else None
    asgi_app = _asgi(ServeApp(server, frontend), platform=True)
    async with _keep_error(_lifespan(asgi_app)):
        yield Connected(asgi_app, server, _principal=principal, _caller=caller)


@asynccontextmanager
async def _lifespan(app: ASGIApp) -> AsyncIterator[None]:
    """Drive an ASGI app's lifespan startup and shutdown around a block."""
    sent, received = anyio.create_memory_object_stream[MutableMapping[str, Any]](4)
    replies_in, replies_out = anyio.create_memory_object_stream[
        MutableMapping[str, Any]
    ](4)

    async def receive() -> MutableMapping[str, Any]:
        return await received.receive()

    async def send(message: MutableMapping[str, Any]) -> None:
        await replies_in.send(message)

    async def run() -> None:
        await app({"type": "lifespan", "asgi": {"version": "3.0"}}, receive, send)

    async with anyio.create_task_group() as tasks:
        tasks.start_soon(run)
        await sent.send({"type": "lifespan.startup"})
        started = await replies_out.receive()
        if started["type"] != "lifespan.startup.complete":
            raise RuntimeError(started.get("message") or "The app failed to start")
        try:
            yield
        finally:
            await sent.send({"type": "lifespan.shutdown"})
            await replies_out.receive()
            cast(Any, sent).close()
            cast(Any, replies_in).close()
