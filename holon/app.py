"""Typed Holon applications on top of the MCP SDK's ``MCPServer``.

from typing import Annotated, TypedDict

from holon.app import App, Confirmed, Context, Prompt, ToolError, ask
from pydantic import Field

class Greeting(TypedDict):
    result: str

app = App(
    "com.example/orders",
    version="0.1.0",
    description="Customer orders service",
)

@app.read
def greet(name: Annotated[str, Field(description="Who to greet.")]) -> Greeting:
    \"\"\"Greet someone by name.\"\"\"
    return {"result": f"Hello, {name}!"}
"""

from __future__ import annotations

import copy
import dataclasses
import functools
import hashlib
import inspect
import json
import logging
import math
import os
import re
import sys
import types
import typing
import uuid
from collections.abc import Awaitable, Callable, Mapping, MutableMapping, Sequence
from contextlib import AbstractAsyncContextManager
from datetime import datetime
from pathlib import Path
from typing import (
    Annotated,
    Any,
    ClassVar,
    Concatenate,
    Generic,
    Literal,
    ParamSpec,
    TypeAlias,
    TypeVar,
    cast,
    get_args,
    get_origin,
    is_typeddict,
    overload,
)

import anyio.to_thread
import jsonschema
from jsonschema.exceptions import best_match
from jsonschema.protocols import Validator
from mcp.server import MCPServer
from mcp.server.apps import APP_MIME_TYPE, Apps
from mcp.server.context import CallNext, HandlerResult, ServerRequestContext
from mcp.server.mcpserver import Context as McpContext
from mcp.server.mcpserver import Resolve
from mcp.server.mcpserver.exceptions import InvalidSignature, ResourceError, ToolError
from mcp.server.mcpserver.resolve import (
    build_resolver_plans,
    find_resolved_parameters,
    resolve_arguments,
)
from mcp.server.mcpserver.resources import FunctionResource
from mcp.server.mcpserver.tools import Tool
from mcp.server.mcpserver.utilities.func_metadata import (
    ArgModelBase,
    FuncMetadata,
    StrictJsonSchema,
    UntitledJsonSchema,
    _inline_root_ref,
)
from mcp.server.request_state import RequestStateSecurity, compact_json
from mcp.shared.exceptions import MCPError
from mcp.shared.inbound import find_invalid_x_mcp_header
from mcp.types import (
    MISSING_REQUIRED_CLIENT_CAPABILITY,
    CallToolRequestParams,
    CallToolResult,
    ClientCapabilities,
    ElicitationCapability,
    ElicitRequest,
    ElicitRequestFormParams,
    ElicitResult,
    FormElicitationCapability,
    Icon,
    InputRequiredResult,
    MissingRequiredClientCapabilityErrorData,
    TextContent,
    ToolAnnotations,
)
from mcp_types.version import is_version_at_least
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    PrivateAttr,
    TypeAdapter,
    ValidationError,
    create_model,
)
from pydantic.fields import FieldInfo
from typing_inspection.introspection import (
    AnnotationSource,
    inspect_annotation,
    is_union_origin,
)
from typing_inspection.typing_objects import is_typealiastype

from holon._generated import _exact_validator
from holon.context import Caller, Principal, RequestContext, get_context

__all__ = [
    "App",
    "Confirmed",
    "Context",
    "Prompt",
    "ToolError",
    "ask",
    "function",
]

logger = logging.getLogger(__name__)

_PAGE_URI = "ui://page"
_CONFIRM_KEY = "confirm"
_CONFIRM_SCHEMA: dict[str, Any] = {"type": "object", "properties": {}}
_CONFIRM_STATE_VERSION = 1
_INPUT_REQUIRED_VERSION = "2026-07-28"

# MCP Registry descriptor validation rules (aligned with holon CLI).
_SERVER_NAME_RE = re.compile(r"^[a-zA-Z0-9.-]+/[a-zA-Z0-9._-]+$")
_WILDCARD_VERSION_RE = re.compile(r"(^|\.)[xX](\.|$)")
_INVALID_VERSION_CHARS = frozenset("^~<>=*| \t\r\n")
# https://modelcontextprotocol.io/specification/2026-07-28/server/tools#tool-names
_TOOL_NAME_RE = re.compile(r"[A-Za-z0-9_.-]{1,128}")
_JS_RESERVED_NAMES = frozenset(
    {
        "then",
        "toJSON",
        "constructor",
        "__proto__",
        "prototype",
        "valueOf",
        "toString",
    }
)
_PYDANTIC_RESERVED_ATTRS = frozenset(
    {
        name
        for name in dir(BaseModel)
        if not name.startswith("_") and not callable(getattr(BaseModel, name))
    }
    | {"model_config", "model_extra", "model_fields"}
)
_RFC3339_DATETIME_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}[Tt]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:[Zz]|[+-]\d{2}:\d{2})$"
)

P = ParamSpec("P")
R = TypeVar("R")
T = TypeVar("T")
T_co = TypeVar("T_co", covariant=True)
_F = TypeVar("_F", bound=Callable[..., Any])
_Effect: TypeAlias = Literal["read", "write", "destructive"]
_OutputKind: TypeAlias = Literal["object", "text", "void"]


def _check_rfc3339_datetime(value: object) -> bool:
    if not isinstance(value, str):
        return True
    if not _RFC3339_DATETIME_RE.fullmatch(value):
        return False
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return False
    return parsed.tzinfo is not None


_FORMAT_CHECKER = jsonschema.FormatChecker()
_FORMAT_CHECKER.checks("date-time")(_check_rfc3339_datetime)


def _context() -> RequestContext:
    """Return the admitted Holon caller context for the active request."""
    found = get_context()
    named = (
        found.principal is not None
        and bool(found.principal.issuer)
        and bool(found.principal.subject)
    )
    return found if named else RequestContext(None, found.caller)


Context: TypeAlias = Annotated[RequestContext, Resolve(_context)]
"""Admitted Holon identity for the active MCP request.

Annotate a tool parameter with ``Context`` to receive ``principal`` and ``caller``
without exposing them in the tool's input schema.
"""


class _ConfirmedToken:
    __slots__ = ()


_CONFIRMED_TOKEN = _ConfirmedToken()


class Confirmed(Generic[T_co]):
    """Unforgeable proof that the caller confirmed an action.

    Only Holon can construct a ``Confirmed`` value after the caller accepts the
    elicitation prompt returned by ``confirm``.
    """

    __slots__ = ("_request_context", "_value")

    def __init__(
        self,
        _token: _ConfirmedToken,
        *,
        request_context: RequestContext,
        value: T_co,
    ) -> None:
        if _token is not _CONFIRMED_TOKEN:
            raise TypeError("Confirmed can only be constructed by Holon.")
        self._request_context = request_context
        self._value = value

    @property
    def request_context(self) -> RequestContext:
        return self._request_context

    @property
    def principal(self) -> Principal | None:
        return self._request_context.principal

    @property
    def caller(self) -> Caller | None:
        return self._request_context.caller

    @property
    def value(self) -> T_co:
        return self._value


@dataclasses.dataclass(frozen=True)
class Prompt(Generic[T_co]):
    """A confirmation prompt and optional loaded value handed to ``Confirmed.value``."""

    question: str
    value: T_co

    def __post_init__(self) -> None:
        if not isinstance(self.question, str) or not self.question.strip():
            raise ValueError("Confirmation question must be a non-empty string.")


@overload
def ask(question: str) -> Prompt[None]: ...
@overload
def ask(question: str, value: T) -> Prompt[T]: ...
def ask(question: str, value: Any = None) -> Prompt[Any]:
    """Build a confirmation prompt, optionally carrying a value to ``Confirmed.value``."""
    return Prompt(question=question, value=value)


_ConfirmPrompt: TypeAlias = Callable[
    Concatenate[RequestContext, P], Prompt[T] | Awaitable[Prompt[T]]
]
_ConfirmText: TypeAlias = Callable[
    Concatenate[RequestContext, P], Prompt[None] | str | Awaitable[Prompt[None] | str]
]
_ConfirmedFn: TypeAlias = Callable[Concatenate[Confirmed[T], P], R]


@dataclasses.dataclass(frozen=True)
class _Declared:
    effect: _Effect
    fn: Callable[..., Any]
    title: str | None = None
    page: bool = False
    idempotent: bool | None = None
    confirm: Callable[..., Any] | None = None
    meta: Mapping[str, Any] | None = None
    made: Callable[..., Any] | None = None


def _unwrap_type(annotation: Any, _seen: frozenset[int] = frozenset()) -> Any:
    """Unwrap outer ``Annotated[...]`` and ``TypeAliasType`` wrappers."""
    current, seen = annotation, _seen
    while True:
        if get_origin(current) is Annotated:
            current = get_args(current)[0]
        elif is_typealiastype(current):
            if id(current) in seen:
                return current
            seen = seen | {id(current)}
            current = current.__value__
        else:
            return current


def _confirmed_type(annotation: Any) -> tuple[bool, Any]:
    """Return ``(is_confirmed, payload_type)`` for a parameter annotation."""
    unwrapped = _unwrap_type(annotation)
    if unwrapped is Confirmed:
        return True, None
    if get_origin(unwrapped) is Confirmed:
        args = get_args(unwrapped)
        return True, (args[0] if args else None)
    return False, None


def _is_request_context(annotation: Any) -> bool:
    return _unwrap_type(annotation) is RequestContext


def _is_mcp_context(annotation: Any) -> bool:
    unwrapped = _unwrap_type(annotation)
    return isinstance(unwrapped, type) and issubclass(unwrapped, McpContext)


def _is_forbidden_identity_type(annotation: Any) -> type[Any] | None:
    unwrapped = _unwrap_type(annotation)
    if unwrapped in (Caller, Principal):
        return cast(type[Any], unwrapped)
    if is_union_origin(get_origin(unwrapped)):
        for arm in get_args(unwrapped):
            if (found := _is_forbidden_identity_type(arm)) is not None:
                return found
    return None


def _extract_declared(given: Any) -> _Declared:
    declared: _Declared | None = getattr(given, "__holon__", None)
    if declared is None:
        label = getattr(given, "__name__", repr(given))
        raise TypeError(
            f"{label} must be decorated with @function.read, @function.write, or @function.destructive."
        )
    if declared.made is given:
        return declared
    if declared.made is getattr(given, "__func__", None):
        return dataclasses.replace(
            declared, fn=types.MethodType(declared.fn, given.__self__)
        )
    label = getattr(given, "__name__", repr(given))
    raise TypeError(
        f"{label} was wrapped after being declared {declared.effect}; "
        f"put @function.{declared.effect} outermost."
    )


def _validate_meta(meta: Mapping[str, Any] | None, *, page: bool) -> None:
    if meta is not None:
        if not isinstance(meta, Mapping):
            raise TypeError("meta must be a mapping.")
        if "sh.holon/fn" in meta:
            raise TypeError("meta cannot override reserved key 'sh.holon/fn'.")
        if page and "ui" in meta:
            raise TypeError("meta cannot set 'ui' when page=True.")


def _declare(
    effect: _Effect,
    fn: Callable[..., Any],
    *,
    title: str | None = None,
    page: bool = False,
    idempotent: bool | None = None,
    confirm: Callable[..., Any] | None = None,
    meta: Mapping[str, Any] | None = None,
) -> Callable[..., Any]:
    if not callable(fn):
        raise TypeError(f"{effect} takes the function it declares.")
    if (already := getattr(fn, "__holon__", None)) is not None:
        raise TypeError(
            f"{getattr(fn, '__name__', repr(fn))} is already declared {already.effect}; "
            "a function may only be declared once."
        )
    _validate_meta(meta, page=page)

    name = getattr(fn, "__name__", "<callable>")

    def _pass(*_args: Any, **_kwargs: Any) -> Any:
        raise TypeError(
            f"{name} requires confirmation and cannot be called directly; "
            "call it through the app or holon.testing."
        )

    if confirm is not None:
        made: Callable[..., Any] = functools.wraps(fn)(_pass)
    elif inspect.iscoroutinefunction(fn):

        @functools.wraps(fn)
        async def _async(*args: Any, **kwargs: Any) -> Any:
            return await fn(*args, **kwargs)

        made = _async
    else:

        @functools.wraps(fn)
        def _sync(*args: Any, **kwargs: Any) -> Any:
            return fn(*args, **kwargs)

        made = _sync

    made_any: Any = made
    made_any.__signature__ = inspect.signature(fn)
    if hasattr(made_any, "__wrapped__"):
        del made_any.__wrapped__
    made_any.__holon__ = _Declared(
        effect=effect,
        fn=fn,
        title=title,
        page=page,
        idempotent=idempotent,
        confirm=confirm,
        meta=dict(meta) if meta is not None else None,
        made=made,
    )
    return made


class _FunctionNamespace:
    """Declarative effect decorators shared by ``function`` and ``App``."""

    def _register_wrapper(self, wrapped: Callable[..., Any]) -> Callable[..., Any]:
        return wrapped

    def _make_decorator(
        self,
        effect: _Effect,
        *,
        title: str | None = None,
        page: bool = False,
        idempotent: bool | None = None,
        confirm: Callable[..., Any] | None = None,
        meta: Mapping[str, Any] | None = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        _validate_meta(meta, page=page)

        def decorate(target: Callable[..., Any]) -> Callable[..., Any]:
            return self._register_wrapper(
                _declare(
                    effect,
                    target,
                    title=title,
                    page=page,
                    idempotent=idempotent,
                    confirm=confirm,
                    meta=meta,
                )
            )

        return decorate

    @overload
    def read(self, fn: _F, /) -> _F: ...
    @overload
    def read(
        self,
        /,
        *,
        title: str | None = None,
        page: bool = False,
        meta: Mapping[str, Any] | None = None,
    ) -> Callable[[_F], _F]: ...
    def read(
        self,
        fn: Callable[..., Any] | None = None,
        /,
        *,
        title: str | None = None,
        page: bool = False,
        meta: Mapping[str, Any] | None = None,
    ) -> Any:
        """Declare a read-only function that mutates no external state."""
        decorate = self._make_decorator("read", title=title, page=page, meta=meta)
        return decorate if fn is None else decorate(fn)

    @overload
    def write(self, fn: _F, /) -> _F: ...
    @overload
    def write(  # type: ignore[overload-overlap]
        self,
        /,
        *,
        confirm: _ConfirmPrompt[P, T],
        title: str | None = None,
        page: bool = False,
        idempotent: bool | None = None,
        meta: Mapping[str, Any] | None = None,
    ) -> Callable[[_ConfirmedFn[T, P, R]], _ConfirmedFn[T, P, R]]: ...
    @overload
    def write(
        self,
        /,
        *,
        confirm: _ConfirmText[P],
        title: str | None = None,
        page: bool = False,
        idempotent: bool | None = None,
        meta: Mapping[str, Any] | None = None,
    ) -> Callable[[_ConfirmedFn[None, P, R]], _ConfirmedFn[None, P, R]]: ...
    @overload
    def write(
        self,
        /,
        *,
        title: str | None = None,
        page: bool = False,
        idempotent: bool | None = None,
        confirm: Literal[False] | None = None,
        meta: Mapping[str, Any] | None = None,
    ) -> Callable[[_F], _F]: ...
    def write(
        self,
        fn: Callable[..., Any] | None = None,
        /,
        *,
        title: str | None = None,
        page: bool = False,
        idempotent: bool | None = None,
        confirm: Callable[..., Any] | Literal[False] | None = None,
        meta: Mapping[str, Any] | None = None,
    ) -> Any:
        """Declare a non-destructive write function, optionally requiring confirmation."""
        if confirm is not None and confirm is not False and not callable(confirm):
            raise TypeError("confirm must be a callable, False, or None.")
        decorate = self._make_decorator(
            "write",
            title=title,
            page=page,
            idempotent=idempotent,
            confirm=None if (confirm is None or confirm is False) else confirm,
            meta=meta,
        )
        return decorate if fn is None else decorate(fn)

    @overload
    def destructive(  # type: ignore[overload-overlap]
        self,
        /,
        *,
        confirm: _ConfirmPrompt[P, T],
        title: str | None = None,
        page: bool = False,
        idempotent: bool | None = None,
        meta: Mapping[str, Any] | None = None,
    ) -> Callable[[_ConfirmedFn[T, P, R]], _ConfirmedFn[T, P, R]]: ...
    @overload
    def destructive(
        self,
        /,
        *,
        confirm: _ConfirmText[P],
        title: str | None = None,
        page: bool = False,
        idempotent: bool | None = None,
        meta: Mapping[str, Any] | None = None,
    ) -> Callable[[_ConfirmedFn[None, P, R]], _ConfirmedFn[None, P, R]]: ...
    @overload
    def destructive(
        self,
        /,
        *,
        confirm: Literal[False],
        title: str | None = None,
        page: bool = False,
        idempotent: bool | None = None,
        meta: Mapping[str, Any] | None = None,
    ) -> Callable[[_F], _F]: ...
    def destructive(
        self,
        /,
        *,
        confirm: Callable[..., Any] | Literal[False],
        title: str | None = None,
        page: bool = False,
        idempotent: bool | None = None,
        meta: Mapping[str, Any] | None = None,
    ) -> Any:
        """Declare a destructive function. ``confirm`` must be a callable or ``False``."""
        if confirm is not False and not callable(confirm):
            raise TypeError(
                "A destructive function must set confirm to a callable or False."
            )
        return self._make_decorator(
            "destructive",
            title=title,
            page=page,
            idempotent=idempotent,
            confirm=None if confirm is False else confirm,
            meta=meta,
        )


function = _FunctionNamespace()
"""Standalone decorator namespace for multi-file modules (``@function.read``, ``@function.write``, ``@function.destructive``)."""


def _validate_app_metadata(
    name: str,
    version: str,
    description: str,
    confirm_within: float,
    page: Path | None,
) -> None:
    if (
        not isinstance(name, str)
        or len(name) > 200
        or not _SERVER_NAME_RE.fullmatch(name)
    ):
        raise ValueError(
            "App name must have the form 'namespace/name' and be at most 200 characters."
        )
    if (
        not isinstance(version, str)
        or not version
        or len(version) > 255
        or version.lower() == "latest"
        or any(ch in _INVALID_VERSION_CHARS for ch in version)
        or _WILDCARD_VERSION_RE.search(version) is not None
    ):
        raise ValueError(
            "App version must be a non-empty exact version string without ranges or wildcards."
        )
    if (
        not isinstance(description, str)
        or not description.strip()
        or not (1 <= len(description) <= 100)
    ):
        raise ValueError("App description must contain 1 to 100 characters.")
    if (
        isinstance(confirm_within, bool)
        or not isinstance(confirm_within, (int, float))
        or not math.isfinite(confirm_within)
        or confirm_within <= 0
    ):
        raise ValueError("confirm_within must be a positive finite number of seconds.")
    if page is not None and not isinstance(page, Path):
        raise TypeError("page must be a pathlib.Path or None.")


def _who(_: Any) -> str:
    """Bind sealed confirmation state to principal identity, calling app, and session."""
    ctx = get_context()
    principal = ctx.principal
    caller = ctx.caller
    return json.dumps(
        [
            [principal.issuer, principal.subject, principal.client_id, principal.actor]
            if principal is not None
            else None,
            [caller.app, caller.session] if caller is not None else None,
        ],
        sort_keys=True,
        separators=(",", ":"),
    )


async def _normalize_accept_content(
    ctx: ServerRequestContext[Any, Any],
    call_next: CallNext,
) -> HandlerResult:
    """Normalize accepted elicitation responses that omit ``content`` at the MCP boundary."""
    if (
        ctx.method == "tools/call"
        and isinstance(ctx.params, Mapping)
        and isinstance(responses := ctx.params.get("inputResponses"), Mapping)
    ):
        normalized = {
            k: {**v, "content": {}}
            if isinstance(v, Mapping)
            and v.get("action") == "accept"
            and v.get("content") is None
            else v
            for k, v in responses.items()
        }
        if normalized != responses:
            ctx = dataclasses.replace(
                ctx, params={**ctx.params, "inputResponses": normalized}
            )
    return await call_next(ctx)


def _rebuild_typeddict_311(td_type: type[Any], memo: dict[int, Any]) -> type[Any]:
    """Recursively rebuild a ``TypedDict`` as ``typing_extensions.TypedDict`` on Python 3.11."""
    from typing import NotRequired, Required

    from typing_extensions import ReadOnly
    from typing_extensions import TypedDict as ExtTypedDict

    key = id(td_type)
    if key in memo:
        return cast(type[Any], memo[key])
    total = bool(getattr(td_type, "__total__", True))
    params: tuple[Any, ...] = getattr(td_type, "__parameters__", ())
    bases: tuple[Any, ...] = (
        (ExtTypedDict, cast(Any, typing.Generic)[params]) if params else (ExtTypedDict,)
    )
    rebuilt: Any = types.new_class(td_type.__name__, bases, {"total": total})
    for attr in ("__doc__", "__module__", "__qualname__", "__pydantic_config__"):
        if hasattr(td_type, attr):
            setattr(rebuilt, attr, getattr(td_type, attr))
    # Register in memo before recursing so self-referential and mutually recursive TypedDicts terminate.
    memo[key] = rebuilt

    hints = typing.get_type_hints(td_type, include_extras=True)
    orig_required: frozenset[str] = getattr(td_type, "__required_keys__", frozenset())
    annotations: dict[str, Any] = {}
    required_keys: set[str] = set()
    for field_name, hint in hints.items():
        field_info = inspect_annotation(
            hint, annotation_source=AnnotationSource.TYPED_DICT
        )
        norm_type = _pydantic_type(field_info.type, memo)
        item: Any = (
            Annotated[(norm_type, *field_info.metadata)]
            if field_info.metadata
            else norm_type
        )
        if "read_only" in field_info.qualifiers:
            item = ReadOnly[item]
        is_req = "not_required" not in field_info.qualifiers and (
            "required" in field_info.qualifiers or field_name in orig_required
        )
        if is_req:
            required_keys.add(field_name)
        annotations[field_name] = Required[item] if is_req else NotRequired[item]

    rebuilt.__annotations__ = annotations
    rebuilt.__required_keys__ = frozenset(required_keys)
    rebuilt.__optional_keys__ = frozenset(hints.keys() - required_keys)
    return cast(type[Any], rebuilt)


def _pydantic_type(annotation: Any, _memo: dict[int, Any] | None = None) -> Any:
    """Normalize ``typing.TypedDict`` annotations recursively on Python 3.11 so Pydantic accepts them."""
    if sys.version_info >= (3, 12):
        return annotation
    memo = {} if _memo is None else _memo
    key = id(annotation)
    if key in memo:
        return memo[key]
    if is_typealiastype(annotation):
        memo[key] = _pydantic_type(annotation.__value__, memo)
        return memo[key]
    origin = get_origin(annotation)
    if origin is Annotated:
        inner, *extras = get_args(annotation)
        norm_inner = _pydantic_type(inner, memo)
        return annotation if norm_inner is inner else Annotated[(norm_inner, *extras)]
    if is_union_origin(origin):
        args = get_args(annotation)
        norm_args = tuple(_pydantic_type(arg, memo) for arg in args)
        return annotation if norm_args == args else typing.Union[norm_args]  # noqa: UP007
    if origin is not None:
        args = get_args(annotation)
        norm_origin = (
            _rebuild_typeddict_311(origin, memo) if is_typeddict(origin) else origin
        )
        norm_args = tuple(_pydantic_type(arg, memo) for arg in args)
        if norm_origin is origin and norm_args == args:
            return annotation
        try:
            return norm_origin[norm_args[0] if len(norm_args) == 1 else norm_args]
        except TypeError:
            return annotation
    if is_typeddict(annotation):
        return _rebuild_typeddict_311(annotation, memo)
    return annotation


def _is_object_return_arm(annotation: Any) -> bool:
    inner = _unwrap_type(annotation)
    if inner is None or inner is type(None):
        return False
    origin = get_origin(inner)
    if origin in (dict, Mapping, MutableMapping):
        args = get_args(inner)
        key_type = _unwrap_type(args[0]) if len(args) == 2 else None
        return isinstance(key_type, type) and issubclass(key_type, str)
    cls = origin if isinstance(origin, type) else inner
    return isinstance(cls, type) and (
        issubclass(cls, BaseModel) or is_typeddict(cls) or dataclasses.is_dataclass(cls)
    )


def _classify_return(
    annotation: Any, name: str
) -> tuple[_OutputKind, tuple[str, ...] | None]:
    """Classify a function's return annotation into ``object``, ``text``, or ``void``."""
    if annotation is inspect.Parameter.empty:
        raise TypeError(
            f"{name} result: write the type it returns so callers know what to expect."
        )
    inner = _unwrap_type(annotation)
    if inner is None or inner is type(None):
        return "void", None
    if inner is str:
        return "text", None
    if get_origin(inner) is Literal:
        literal_args = get_args(inner)
        if literal_args and all(isinstance(arg, str) for arg in literal_args):
            return "text", tuple(literal_args)
    elif is_union_origin(get_origin(inner)):
        arms: list[Any] = []
        pending = list(get_args(inner))
        while pending:
            arm = _unwrap_type(pending.pop(0))
            if is_union_origin(get_origin(arm)):
                pending[:0] = get_args(arm)
            else:
                arms.append(arm)
        if any(arm is None or arm is type(None) for arm in arms):
            raise TypeError(
                f"{name} result: cannot be nullable; return an object with an optional field or raise ToolError."
            )
        if all(_is_object_return_arm(arm) for arm in arms):
            return "object", None
    elif _is_object_return_arm(inner):
        return "object", None
    raise TypeError(f"{name} result: a function returns an object, text, or nothing.")


def _stated(schema: Any, where: str, *, allow_empty_object: bool = False) -> None:
    """Reject untyped, vacuous, or empty object schemas recursively."""
    if not isinstance(schema, dict) or not (
        schema.keys() & {"type", "$ref", "anyOf", "oneOf", "allOf", "enum", "const"}
    ):
        raise TypeError(f"{where}: says nothing about what it holds; name its type.")

    combinators = [k for k in ("anyOf", "oneOf", "allOf") if k in schema]
    for comb in combinators:
        branches = schema[comb]
        if not isinstance(branches, list) or not branches:
            raise TypeError(f"{where}: {comb} has no branches; name the allowed types.")
        for branch in branches:
            _stated(branch, where)

    props = schema.get("properties")
    addl = schema.get("additionalProperties", False)
    if (
        schema.get("type") == "object"
        and not allow_empty_object
        and not (isinstance(props, dict) and props)
        and addl is False
        and not combinators
    ):
        raise TypeError(f"{where}: an object with no members named; name them.")

    for prop_name, member in (props or {}).items():
        _stated(member, f"{where}.{prop_name}")
    if addl is not False:
        _stated(addl, f"{where}[key]")
    if "items" in schema or (
        schema.get("type") == "array" and "prefixItems" not in schema
    ):
        _stated(schema.get("items", True), f"{where}[]")
    for item in schema.get("prefixItems", ()):
        _stated(item, where)
    for def_name, definition in schema.get("$defs", {}).items():
        _stated(definition, def_name)


def _close_schema_objects(schema: Any, *, inside_allof: bool = False) -> Any:
    """Recursively close structured input object schemas without breaking ``allOf`` branches."""
    if not isinstance(schema, dict):
        return schema
    out = {
        k: (
            {sk: _close_schema_objects(sv) for sk, sv in v.items()}
            if k
            in (
                "properties",
                "$defs",
                "definitions",
                "patternProperties",
                "dependentSchemas",
            )
            and isinstance(v, dict)
            else [_close_schema_objects(i, inside_allof=k == "allOf") for i in v]
            if k in ("anyOf", "oneOf", "allOf", "prefixItems") and isinstance(v, list)
            else _close_schema_objects(v)
            if k
            in (
                "items",
                "additionalProperties",
                "not",
                "if",
                "then",
                "else",
                "contains",
                "propertyNames",
            )
            and isinstance(v, dict)
            else v
        )
        for k, v in schema.items()
    }
    if (
        not inside_allof
        and out.get("type") == "object"
        and "properties" in out
        and "additionalProperties" not in out
    ):
        out["additionalProperties"] = False
    if (
        isinstance(branches := out.get("allOf"), list)
        and "additionalProperties" not in out
        and "unevaluatedProperties" not in out
        and any(
            isinstance(b, dict)
            and (b.get("type") == "object" or "properties" in b or "$ref" in b)
            for b in branches
        )
    ):
        out["unevaluatedProperties"] = False
    return out


def _check_aware_datetimes(
    core_schema: Any, where: str, *, skip_excluded: bool
) -> None:
    """Reject bare or naive ``datetime`` anywhere in a Pydantic core schema."""
    seen: set[int] = set()
    stack: list[Any] = [core_schema]
    while stack:
        node = stack.pop()
        if isinstance(node, (list, tuple)):
            stack.extend(node)
            continue
        if not isinstance(node, dict) or id(node) in seen:
            continue
        seen.add(id(node))
        if skip_excluded and node.get("serialization_exclude"):
            continue
        if skip_excluded:
            ser = node.get("serialization")
            if isinstance(ser, dict) and isinstance(
                ret := ser.get("return_schema"), dict
            ):
                stack.append(ret)
                continue
        if node.get("type") == "datetime":
            tz = node.get("tz_constraint")
            if tz != "aware" and not isinstance(tz, int):
                raise TypeError(
                    f"{where}: bare or naive datetime is not allowed; use pydantic.AwareDatetime "
                    "so wire date-time values always include a timezone offset."
                )
            continue
        stack.extend(
            v
            for k, v in node.items()
            if k not in ("cls", "metadata", "config", "ref", "schema_ref")
        )


def _schema_is_object(schema: Mapping[str, Any], defs: Mapping[str, Any]) -> bool:
    if schema.get("type") == "object":
        return True
    ref = schema.get("$ref")
    if isinstance(ref, str) and ref.startswith("#/$defs/"):
        target = defs.get(ref.removeprefix("#/$defs/"))
        return isinstance(target, Mapping) and _schema_is_object(target, defs)
    for key in ("anyOf", "oneOf"):
        branches = schema.get(key)
        if isinstance(branches, list) and branches:
            return all(
                isinstance(b, Mapping) and _schema_is_object(b, defs) for b in branches
            )
    return False


def _wire_input_name(field_info: FieldInfo, param_name: str, tool_name: str) -> str:
    """Return the single wire property name advertised for an input parameter."""
    val_alias = field_info.validation_alias
    if val_alias is not None:
        if not isinstance(val_alias, str):
            raise TypeError(
                f"{tool_name}({param_name}): validation_alias must be a string; "
                "AliasPath and AliasChoices are not supported."
            )
        return val_alias
    if field_info.alias is not None:
        return field_info.alias
    return param_name


def _extract_confirm_params(
    confirm: Callable[..., Any],
    tool_name: str,
    wire_param_names: Sequence[str],
) -> tuple[list[str], list[str], bool]:
    """Validate ``confirm``'s signature and return ``(positional_names, keyword_names, accepts_var_kw)``."""
    params = list(inspect.signature(confirm).parameters.values())
    if not params or params[0].kind not in (
        inspect.Parameter.POSITIONAL_ONLY,
        inspect.Parameter.POSITIONAL_OR_KEYWORD,
    ):
        raise TypeError(
            f"{tool_name}: confirm must accept RequestContext as its first positional parameter."
        )
    positional: list[str] = []
    keyword: list[str] = []
    accepts_var_kw = False
    wire_set = set(wire_param_names)
    for param in params[1:]:
        if param.kind == inspect.Parameter.VAR_KEYWORD:
            accepts_var_kw = True
        elif param.kind == inspect.Parameter.VAR_POSITIONAL:
            raise TypeError(
                f"{tool_name}: confirm cannot use *{param.name}; name the arguments it reads."
            )
        elif param.name not in wire_set:
            raise TypeError(
                f"{tool_name}: confirm asks for {param.name!r}, which is not one of the function's arguments."
            )
        elif param.kind == inspect.Parameter.POSITIONAL_ONLY:
            positional.append(param.name)
        else:
            keyword.append(param.name)
    return positional, keyword, accepts_var_kw


def _decode_confirm_state(raw: str | None) -> tuple[dict[str, Any] | None, str | None]:
    if not raw:
        return None, None
    try:
        parsed = json.loads(raw)
    except ValueError:
        return None, None
    if not isinstance(parsed, dict) or parsed.get("v") != _CONFIRM_STATE_VERSION:
        return None, None
    c, r = parsed.get("c"), parsed.get("r")
    return (c if isinstance(c, dict) else None), (r if isinstance(r, str) else None)


def _encode_confirm_state(
    confirm_state: dict[str, Any], resolver_state: str | None = None
) -> str:
    payload: dict[str, Any] = {"v": _CONFIRM_STATE_VERSION, "c": confirm_state}
    if resolver_state is not None:
        payload["r"] = resolver_state
    return compact_json(payload)


def _require_form_elicitation(context: McpContext[Any, Any], tool_name: str) -> None:
    capabilities = context.client_capabilities
    elicitation = capabilities.elicitation if capabilities is not None else None
    if elicitation is not None and (
        elicitation.form is not None or elicitation.url is None
    ):
        return
    required = ClientCapabilities(
        elicitation=ElicitationCapability(form=FormElicitationCapability())
    )
    data = MissingRequiredClientCapabilityErrorData(required_capabilities=required)
    raise MCPError(
        code=MISSING_REQUIRED_CLIENT_CAPABILITY,
        message=f"Client did not declare the form elicitation capability required to confirm {tool_name!r}",
        data=data.model_dump(by_alias=True, mode="json", exclude_none=True),
    )


async def _call_callable(
    fn: Callable[..., Any],
    /,
    *args: Any,
    **kwargs: Any,
) -> Any:
    if inspect.iscoroutinefunction(fn):
        return await fn(*args, **kwargs)
    value = await anyio.to_thread.run_sync(functools.partial(fn, *args, **kwargs))
    return await value if inspect.isawaitable(value) else value


class _StrictArgModelBase(ArgModelBase):
    model_config = ConfigDict(
        arbitrary_types_allowed=True,
        extra="forbid",
        hide_input_in_errors=True,
    )


@dataclasses.dataclass(frozen=True)
class _ConfirmPlan:
    fn: Callable[..., Any]
    param_name: str
    expects_none: bool
    positional: tuple[str, ...]
    keyword: tuple[str, ...]
    accepts_var_kw: bool


@dataclasses.dataclass(frozen=True)
class _ToolSpec:
    input_validator: Validator
    field_to_param: dict[str, str]
    param_to_wire: dict[str, str]
    output_kind: _OutputKind
    output_adapter: TypeAdapter[Any] | None = None
    text_literals: tuple[str, ...] | None = None
    confirm: _ConfirmPlan | None = None
    request_context_params: tuple[str, ...] = ()


def _check_confirm_reply(reply: Any, tool_name: str) -> None:
    if not isinstance(reply, ElicitResult):
        raise ToolError("Invalid confirmation response.")
    if reply.action == "accept":
        if reply.content is not None and reply.content != {}:
            raise ToolError("Invalid confirmation response.")
        return
    raise ToolError(f"{tool_name} was not confirmed, so it did nothing.")


class _HolonTool(Tool):
    """Tool registered by ``holon.app.App`` enforcing strict wire I/O, confirmation isolation, and error redaction."""

    _spec: _ToolSpec = PrivateAttr()

    async def run(
        self,
        arguments: dict[str, Any],
        context: McpContext[Any, Any],
        convert_result: bool = False,
    ) -> Any:
        if not isinstance(arguments, Mapping):
            raise ToolError(f"Invalid arguments for {self.name}: expected an object.")
        raw_args = dict(arguments)
        if (
            error := best_match(self._spec.input_validator.iter_errors(raw_args))
        ) is not None:
            path = ".".join(str(part) for part in error.absolute_path)
            detail = f"{path}: {error.message}" if path else error.message
            raise ToolError(f"Invalid arguments for {self.name}: {detail}")
        try:
            encoded = json.dumps(raw_args, allow_nan=False)
        except (TypeError, ValueError) as exc:
            raise ToolError(
                f"Invalid arguments for {self.name}: arguments must be valid JSON."
            ) from exc

        try:
            try:
                parsed_model = self.fn_metadata.arg_model.model_validate_json(encoded)
            except ValidationError as exc:
                raise ToolError(f"Invalid arguments for {self.name}: {exc}") from exc
            python_kwargs = {
                param_name: getattr(parsed_model, field_name)
                for field_name, param_name in self._spec.field_to_param.items()
            }
            return await self._execute(python_kwargs, context)
        except (MCPError, ToolError):
            raise
        except Exception:
            ref = uuid.uuid4().hex
            logger.exception("Tool %r failed (reference %s)", self.name, ref)
            raise ToolError(f"Internal error (reference {ref}).") from None

    async def _execute(
        self,
        python_kwargs: dict[str, Any],
        context: McpContext[Any, Any],
    ) -> CallToolResult | InputRequiredResult:
        spec = self._spec
        pass_directly: dict[str, Any] = {}
        confirm_state_accepted: dict[str, Any] | None = None
        resolver_context = context

        # Confirmation runs BEFORE any user Resolve(...) dependencies.
        if spec.confirm is not None:
            prompt = await self._run_confirm(spec.confirm, python_kwargs)
            outcome = await self._elicit_confirmation(prompt.question, context)
            if isinstance(outcome, InputRequiredResult):
                return outcome
            confirm_state_accepted, resolver_context = outcome
            pass_directly[spec.confirm.param_name] = Confirmed(
                _CONFIRMED_TOKEN,
                request_context=_context(),
                value=prompt.value,
            )

        if self.context_kwarg is not None:
            pass_directly[self.context_kwarg] = resolver_context
        for param_name in spec.request_context_params:
            pass_directly[param_name] = _context()

        if self.resolved_params:
            resolver_args = dict(python_kwargs)
            for param_name, wire_name in spec.param_to_wire.items():
                resolver_args.setdefault(wire_name, python_kwargs[param_name])
            resolved = await resolve_arguments(
                self.resolved_params,
                self.resolver_plans,
                resolver_args,
                resolver_context,
            )
            if isinstance(resolved, InputRequiredResult):
                if confirm_state_accepted is not None:
                    wrapped_state = _encode_confirm_state(
                        confirm_state_accepted, resolved.request_state
                    )
                    return resolved.model_copy(update={"request_state": wrapped_state})
                return resolved
            pass_directly |= resolved

        raw_result = await _call_callable(self.fn, **(python_kwargs | pass_directly))
        return self._serialize_result(raw_result)

    async def _run_confirm(
        self, confirm: _ConfirmPlan, python_kwargs: dict[str, Any]
    ) -> Prompt[Any]:
        # Deep copy validated args and take a fresh RequestContext snapshot so mutations in confirm stay isolated.
        copied = copy.deepcopy(python_kwargs)
        pos_args = [copied[key] for key in confirm.positional]
        if confirm.accepts_var_kw:
            pos_set = set(confirm.positional)
            confirm_kwargs = {k: v for k, v in copied.items() if k not in pos_set}
        else:
            confirm_kwargs = {key: copied[key] for key in confirm.keyword}
        raw = await _call_callable(confirm.fn, _context(), *pos_args, **confirm_kwargs)
        if confirm.expects_none and isinstance(raw, str):
            return Prompt(question=raw, value=None)
        if not isinstance(raw, Prompt):
            expected = (
                "Prompt[None] or a non-empty str"
                if confirm.expects_none
                else "a Prompt created with ask(...)"
            )
            raise TypeError(f"{self.name}: confirm must return {expected}.")
        if confirm.expects_none and raw.value is not None:
            raise TypeError(
                f"{self.name}: confirm returned a Prompt value for Confirmed[None]."
            )
        return raw

    async def _elicit_confirmation(
        self,
        question: str,
        context: McpContext[Any, Any],
    ) -> InputRequiredResult | tuple[dict[str, Any] | None, McpContext[Any, Any]]:
        protocol_version = context.protocol_version
        if protocol_version is not None and is_version_at_least(
            protocol_version, _INPUT_REQUIRED_VERSION
        ):
            digest = hashlib.sha256(question.encode()).hexdigest()[:24]
            accepted = {"a": "accepted", "q": digest}
            confirm_state, resolver_state = _decode_confirm_state(context.request_state)
            if confirm_state != accepted:
                answer = (
                    (context.input_responses or {}).get(_CONFIRM_KEY)
                    if confirm_state == {"q": digest}
                    else None
                )
                if answer is None:
                    _require_form_elicitation(context, self.name)
                    return InputRequiredResult(
                        input_requests={
                            _CONFIRM_KEY: ElicitRequest(
                                params=ElicitRequestFormParams(
                                    message=question, requested_schema=_CONFIRM_SCHEMA
                                )
                            )
                        },
                        request_state=_encode_confirm_state({"q": digest}),
                    )
                _check_confirm_reply(answer, self.name)
            return accepted, _context_for_resolvers(context, resolver_state)

        # Legacy synchronous elicitation path (<= 2025-11-25).
        try:
            session = context.session
        except ValueError:
            raise ToolError(
                f"{self.name} requires confirmation and cannot run outside an MCP session."
            ) from None
        if not session.can_send_request:
            raise ToolError(
                f"{self.name} requires confirmation, but this transport cannot elicit."
            )
        _require_form_elicitation(context, self.name)
        reply = await session.elicit_form(
            message=question,
            requested_schema=_CONFIRM_SCHEMA,
            related_request_id=context.request_id,
        )
        _check_confirm_reply(reply, self.name)
        return None, context

    def _serialize_result(self, raw_result: Any) -> CallToolResult:
        spec = self._spec
        if spec.output_kind == "void":
            return CallToolResult(content=[])
        if spec.output_kind == "text":
            if not isinstance(raw_result, str):
                raise TypeError(
                    f"{self.name} returned {type(raw_result).__name__}, expected str."
                )
            if spec.text_literals is not None and raw_result not in spec.text_literals:
                raise ValueError(
                    f"{self.name} returned text outside its declared Literal values."
                )
            return CallToolResult(content=[TextContent(type="text", text=raw_result)])

        assert spec.output_adapter is not None
        validated = spec.output_adapter.validate_python(
            raw_result,
            from_attributes=True,
            by_alias=True,
            by_name=True,
        )
        dumped = spec.output_adapter.dump_python(validated, mode="json", by_alias=True)
        if not isinstance(dumped, dict):
            raise TypeError(
                f"{self.name} serialized to {type(dumped).__name__}, expected a JSON object."
            )
        text = json.dumps(dumped, allow_nan=False)
        return CallToolResult(
            content=[TextContent(type="text", text=text)],
            structured_content=dumped,
        )


def _context_for_resolvers(
    context: McpContext[Any, Any], resolver_state: str | None
) -> McpContext[Any, Any]:
    """Build a child MCP Context carrying only the inner resolver state and non-confirm responses."""
    old = context._input_params
    if not isinstance(old, CallToolRequestParams):
        return context
    kept = {k: v for k, v in (old.input_responses or {}).items() if k != _CONFIRM_KEY}
    return McpContext(
        request_context=context._request_context,
        mcp_server=context._mcp_server,
        input_params=old.model_copy(
            update={"request_state": resolver_state, "input_responses": kept or None}
        ),
        subscriptions=context._subscriptions,
    )


def _parse_tool_params(
    fn: Callable[..., Any],
    name: str,
    hints: Mapping[str, Any],
    confirm: Callable[..., Any] | None,
) -> tuple[
    list[inspect.Parameter],
    str | None,
    tuple[str, ...],
    dict[str, tuple[Resolve, bool]],
    _ConfirmPlan | None,
]:
    """Partition ``fn``'s signature into wire, context, resolver, and confirmation parameters."""
    confirmed: list[tuple[str, Any]] = []
    mcp_ctx: str | None = None
    req_ctx: list[str] = []
    wire: list[inspect.Parameter] = []
    raw_resolved = find_resolved_parameters(fn)
    user_resolved: dict[str, tuple[Resolve, bool]] = {}

    for param in inspect.signature(fn).parameters.values():
        if param.kind not in (
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            inspect.Parameter.KEYWORD_ONLY,
        ):
            raise TypeError(
                f"{name}({param}): callers pass arguments by name; write each parameter out."
            )
        if param.name not in hints:
            raise TypeError(
                f"{name}({param.name}): needs a type annotation so callers know what to send."
            )
        ann = hints[param.name]
        is_conf, conf_payload = _confirmed_type(ann)
        if is_conf:
            confirmed.append((param.name, conf_payload))
        elif _is_request_context(ann):
            req_ctx.append(param.name)
        elif _is_mcp_context(ann):
            if mcp_ctx is not None:
                raise TypeError(
                    f"{name}: at most one MCP Context parameter is allowed."
                )
            mcp_ctx = param.name
        elif param.name in raw_resolved:
            user_resolved[param.name] = raw_resolved[param.name]
        elif (forbidden := _is_forbidden_identity_type(ann)) is not None:
            raise TypeError(
                f"{name}({param.name}): use Context to read Holon identity; "
                f"do not accept {forbidden.__name__} as a wire argument."
            )
        elif param.name.startswith("_"):
            raise TypeError(
                f"{name}({param.name}): parameter names cannot start with '_'."
            )
        elif param.name in _PYDANTIC_RESERVED_ATTRS:
            raise TypeError(
                f"{name}({param.name}): parameter name shadows a Pydantic BaseModel attribute."
            )
        else:
            wire.append(param)

    if len(confirmed) > 1:
        raise TypeError(f"{name}: at most one Confirmed parameter is allowed.")
    plan: _ConfirmPlan | None = None
    if confirm is not None:
        if not confirmed:
            raise TypeError(
                f"{name}: a function with confirm must take a Confirmed[...] parameter."
            )
        param_name, payload_type = confirmed[0]
        unwrapped_payload = _unwrap_type(payload_type)
        pos, kw, var_kw = _extract_confirm_params(confirm, name, [p.name for p in wire])
        plan = _ConfirmPlan(
            fn=confirm,
            param_name=param_name,
            expects_none=unwrapped_payload in (None, type(None)),
            positional=tuple(pos),
            keyword=tuple(kw),
            accepts_var_kw=var_kw,
        )
    elif confirmed:
        raise TypeError(
            f"{name}: a function taking Confirmed[...] must declare a confirm callable."
        )
    return wire, mcp_ctx, tuple(req_ctx), user_resolved, plan


def _build_output_spec(
    ret_ann: Any, name: str
) -> tuple[
    _OutputKind, tuple[str, ...] | None, TypeAdapter[Any] | None, dict[str, Any] | None
]:
    """Validate a tool's return annotation and build its output adapter and schema."""
    output_kind, text_literals = _classify_return(ret_ann, name)
    if output_kind != "object":
        return output_kind, text_literals, None, None
    try:
        adapter: TypeAdapter[Any] = TypeAdapter(_pydantic_type(ret_ann))
        schema = adapter.json_schema(
            by_alias=True, mode="serialization", schema_generator=StrictJsonSchema
        )
    except Exception as exc:
        raise TypeError(
            f"{name} result: return type is not JSON-serializable: {exc}"
        ) from exc
    schema = _inline_root_ref(schema)
    defs = schema.get("$defs", {})
    if schema.get("type") is None and _schema_is_object(schema, defs):
        schema = {"type": "object", **schema}
    if schema.get("type") != "object":
        raise TypeError(
            f"{name} result: a function returns an object, text, or nothing."
        )
    _stated(schema, f"{name} result")
    _check_aware_datetimes(adapter.core_schema, f"{name} result", skip_excluded=True)
    return output_kind, text_literals, adapter, schema


def _build_input_spec(
    wire_params: Sequence[inspect.Parameter],
    hints: Mapping[str, Any],
    name: str,
) -> tuple[
    type[ArgModelBase],
    dict[str, Any],
    Validator,
    dict[str, str],
    dict[str, str],
]:
    """Build a strict input model, closed JSON schema, and wire validator without mutating user models."""
    dynamic_fields: dict[str, Any] = {}
    field_to_param: dict[str, str] = {}
    used_names: set[str] = {p.name for p in wire_params}

    for param in wire_params:
        ann = _pydantic_type(hints[param.name])
        field_name = param.name
        if hasattr(BaseModel, field_name) and callable(getattr(BaseModel, field_name)):
            candidate = f"field_{field_name}"
            while candidate in used_names or candidate in _PYDANTIC_RESERVED_ATTRS:
                candidate += "_"
            field_name = candidate
            if not any(
                isinstance(m, FieldInfo)
                and (m.alias is not None or m.validation_alias is not None)
                for m in inspect_annotation(
                    ann, annotation_source=AnnotationSource.ANY
                ).metadata
            ):
                ann = Annotated[ann, Field(alias=param.name)]
        used_names.add(field_name)
        field_to_param[field_name] = param.name
        default = ... if param.default is inspect.Parameter.empty else param.default
        dynamic_fields[field_name] = (ann, default)

    arg_model = create_model(
        f"{name}Arguments", __base__=_StrictArgModelBase, **dynamic_fields
    )
    param_to_wire = {
        field_to_param[fname]: _wire_input_name(finfo, field_to_param[fname], name)
        for fname, finfo in arg_model.model_fields.items()
    }
    raw_schema = arg_model.model_json_schema(
        by_alias=True, schema_generator=UntitledJsonSchema
    )
    raw_schema.pop("title", None)
    if (reason := find_invalid_x_mcp_header(raw_schema)) is not None:
        raise InvalidSignature(
            f"Tool {name!r} has an invalid x-mcp-header annotation: {reason}"
        )
    _stated({"type": "object", **raw_schema}, name, allow_empty_object=True)
    _check_aware_datetimes(
        TypeAdapter(arg_model).core_schema, name, skip_excluded=False
    )
    closed_schema = _close_schema_objects(raw_schema)
    validator = _exact_validator(closed_schema, format_checker=_FORMAT_CHECKER)
    return arg_model, closed_schema, validator, field_to_param, param_to_wire


class App(MCPServer[Any], _FunctionNamespace):
    """A typed Holon application built directly on ``MCPServer``.

    Supports both single-file decorators (``@app.read``, ``@app.write``,
    ``@app.destructive``) and multi-file functions (``@function.read`` passed to
    ``functions=[...]`` or ``app.include(...)``), while leaving raw ``@app.tool()``,
    ``@app.resource(...)``, and ``@app.prompt()`` available beside them.
    """

    __holon_app__: ClassVar[Literal[True]] = True

    def __init__(
        self,
        name: str,
        *,
        version: str,
        description: str,
        functions: Sequence[Callable[..., Any]] = (),
        page: Path | None = None,
        confirm_within: float = 300.0,
        title: str | None = None,
        instructions: str | None = None,
        website_url: str | None = None,
        icons: list[Icon] | None = None,
        lifespan: Callable[[App], AbstractAsyncContextManager[Any]] | None = None,
    ) -> None:
        _validate_app_metadata(name, version, description, confirm_within, page)
        self._page: Path | None = page
        extensions: list[Apps] = []
        if page is not None:
            apps_ext = Apps()
            index_file = page / "index.html"

            def read_page() -> str:
                try:
                    return index_file.read_text(encoding="utf-8")
                except OSError:
                    raise ResourceError("The app's page has not been built.") from None

            apps_ext.add_resource(
                FunctionResource.from_function(
                    read_page,
                    uri=_PAGE_URI,
                    name="Page",
                    mime_type=APP_MIME_TYPE,
                )
            )
            extensions.append(apps_ext)

        super().__init__(
            name=name,
            version=version,
            description=description,
            title=title,
            instructions=instructions,
            website_url=website_url,
            icons=icons,
            lifespan=cast(Any, lifespan),
            extensions=extensions or None,
            request_state_security=RequestStateSecurity(
                keys=[os.urandom(32)],
                ttl=confirm_within,
                bind_principal=_who,
            ),
            middleware=[_normalize_accept_content],
        )
        if functions:
            self.include(*functions)

    @property
    def page(self) -> Path | None:
        """Directory containing the app's built web page, or ``None``."""
        return self._page

    def _register_wrapper(self, wrapped: Callable[..., Any]) -> Callable[..., Any]:
        self.include(wrapped)
        return wrapped

    def include(self, *functions: Callable[..., Any]) -> None:
        """Register one or more functions decorated with ``@function.*``."""
        for given in functions:
            declared = _extract_declared(given)
            self._register_declared(declared)

    def _register_declared(self, declared: _Declared) -> None:
        fn = declared.fn
        if not hasattr(fn, "__name__"):
            raise TypeError("An app's functions must be named callables.")
        name = fn.__name__
        if name == "<lambda>" or not _TOOL_NAME_RE.fullmatch(name):
            raise TypeError(
                f"Function name {name!r} must be 1 to 128 of the characters A-Z, a-z, 0-9, _, - and ."
            )
        if name in _JS_RESERVED_NAMES:
            raise TypeError(
                f"Function name {name!r} is reserved in JavaScript and cannot be used as a tool name."
            )
        if self._tool_manager.get_tool(name) is not None:
            raise TypeError(
                f"{name} is already registered on this app; tool names must be unique."
            )

        description = re.sub(
            r"[\u200b-\u200d\ufeff]", "", inspect.getdoc(fn) or ""
        ).strip()
        if not description:
            raise TypeError(
                f"{name} needs a docstring, which is what a model reads to choose it."
            )
        if declared.page and self._page is None:
            raise TypeError(
                f"{name} sets page=True, but this App was created without page=..."
            )

        try:
            hints = typing.get_type_hints(fn, include_extras=True)
        except Exception as error:
            raise TypeError(
                f"{name}: its type hints cannot be read: {error}"
            ) from error
        wire_params, mcp_ctx, req_ctx, user_resolved, confirm_plan = _parse_tool_params(
            fn, name, hints, declared.confirm
        )
        output_kind, text_literals, output_adapter, output_schema = _build_output_spec(
            hints.get("return", inspect.Parameter.empty), name
        )
        arg_model, closed_schema, input_validator, field_to_param, param_to_wire = (
            _build_input_spec(wire_params, hints, name)
        )
        tool_arg_names = set(param_to_wire) | set(param_to_wire.values())
        resolver_plans = build_resolver_plans(user_resolved, tool_arg_names)

        tool_meta: dict[str, Any] = dict(declared.meta) if declared.meta else {}
        if declared.page:
            tool_meta["ui"] = {"resourceUri": _PAGE_URI}
        tool_meta["sh.holon/fn"] = {
            "effect": declared.effect,
            "output": output_kind,
            "confirm": confirm_plan is not None,
        }
        annotations = ToolAnnotations(
            read_only_hint=declared.effect == "read",
            destructive_hint=(
                None if declared.effect == "read" else declared.effect == "destructive"
            ),
            idempotent_hint=declared.idempotent,
        )

        # Keep output_model=None on FuncMetadata so MCPServer never re-validates
        # our already-validated single-pass JSON output in Python mode.
        tool = _HolonTool(
            fn=fn,
            name=name,
            title=declared.title,
            description=description,
            parameters=closed_schema,
            fn_metadata=FuncMetadata(arg_model=arg_model, output_schema=output_schema),
            is_async=inspect.iscoroutinefunction(fn),
            context_kwarg=mcp_ctx,
            resolved_params=user_resolved,
            resolver_plans=resolver_plans,
            annotations=annotations,
            meta=tool_meta,
        )
        tool._spec = _ToolSpec(
            input_validator=input_validator,
            field_to_param=field_to_param,
            param_to_wire=param_to_wire,
            output_kind=output_kind,
            output_adapter=output_adapter,
            text_literals=text_literals,
            confirm=confirm_plan,
            request_context_params=req_ctx,
        )
        self._tool_manager._tools[name] = tool
