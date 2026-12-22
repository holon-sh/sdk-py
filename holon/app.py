"""An app from plain functions, on the MCP SDK's ``MCPServer``.

    from holon.app import define_app, destructive, read

    class Greeting(TypedDict):
        result: str

    @read
    def greet(name: Annotated[str, Field(description="Who to greet.")]) -> Greeting:
        \"\"\"Greet someone by name.\"\"\"
        return {"result": f"Hello, {name}!"}

    @destructive(
        authorize=lambda id, ctx: ctx.principal is not None and orders.is_owner(id, ctx.principal),
        confirm=lambda id: f"Remove order {id}? This cannot be undone.",
    )
    def remove(id: Annotated[str, Field(description="The order's id.")]) -> Removed:
        \"\"\"Remove an order.\"\"\"
        ...

    server = define_app("com.example/orders", version="0.1.0", functions=[greet, remove])

Each function is one ``server.add_tool`` call: its name, its docstring as the description, and its type hints as the
schemas, as the MCP SDK reads them. ``server`` is an ``MCPServer``, so ``@server.tool()`` and the rest of the SDK work
beside it. Who may call a function, and what it may reach, are set on the installation and are not said here.
"""

from __future__ import annotations

import dataclasses
import functools
import inspect
import json
import logging
import os
import re
import types
import typing
from collections.abc import Awaitable, Callable, Mapping, Sequence
from pathlib import Path
from typing import (
    Annotated,
    Any,
    Literal,
    TypeVar,
    Union,
    get_args,
    get_origin,
    overload,
)

import anyio.to_thread
from mcp.server import MCPServer
from mcp.server.apps import APP_MIME_TYPE
from mcp.server.elicitation import AcceptedElicitation, ElicitationResult
from mcp.server.mcpserver import Context as McpContext
from mcp.server.mcpserver import Elicit, Resolve
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.mcpserver.tools import Tool
from mcp.server.request_state import RequestStateSecurity
from mcp.types import ToolAnnotations
from pydantic import BaseModel, TypeAdapter
from typing_extensions import is_typeddict

from holon.context import RequestContext, get_context

__all__ = [
    "App",
    "Context",
    "ToolError",
    "add_functions",
    "define_app",
    "destructive",
    "read",
    "write",
]

logger = logging.getLogger(__name__)

_PAGE = "ui://page"
_ASKED = "holon_confirmed"
# https://modelcontextprotocol.io/specification/2026-07-28/server/tools#tool-names
_NAMED = re.compile(r"[A-Za-z0-9_.-]{1,128}")
_F = TypeVar("_F", bound=Callable[..., Any])
_Check = Callable[..., "bool | Awaitable[bool]"]
_Question = Callable[..., "str | Awaitable[str]"]


def _context() -> RequestContext:
    found = get_context()
    # A principal names who it is; one that does not is nobody.
    named = (
        found.principal is not None
        and found.principal.issuer
        and found.principal.subject
    )
    return found if named else RequestContext(None, found.caller)


Context = Annotated[RequestContext, Resolve(_context)]
"""Who a call comes from, as Holon admitted them: annotate a parameter with it to be given one.

``principal`` is who the call acts for, a person or a service, and ``caller`` the app that made it. Who may call is the
installation's decision, so either may be ``None``.
"""


@dataclasses.dataclass
class _Declared:
    effect: Literal["read", "write", "destructive"]
    fn: Callable[..., Any]
    title: str | None = None
    page: bool = False
    idempotent: bool | None = None
    authorize: _Check | None = None
    confirm: _Question | None = None
    made: Callable[..., Any] | None = None


def _declaration(given: Any) -> _Declared | None:
    declared: _Declared | None = getattr(given, "__holon__", None)
    if declared is None or declared.made is given:
        return declared
    if declared.made is getattr(given, "__func__", None):
        return dataclasses.replace(
            declared, fn=types.MethodType(declared.fn, given.__self__)
        )
    raise TypeError(
        f"{given.__name__} is wrapped after it is declared {declared.effect}, which would drop the declaration: put @{declared.effect} above the other decorators"
    )


class _Confirmed(BaseModel):
    """What a caller sends to confirm: nothing but the answer itself."""


def _declare(declared: _Declared) -> Callable[..., Any]:
    fn = declared.fn
    if not callable(fn):
        raise TypeError(f"{declared.effect} takes the function it declares")
    # A second declaration would replace the first, and with it what the first asks before the function runs.
    if (already := getattr(fn, "__holon__", None)) is not None:
        raise TypeError(
            f"A function is declared once: this one is already declared {already.effect}"
        )
    for name, check in (
        ("authorize", declared.authorize),
        ("confirm", declared.confirm),
    ):
        if check is not None and not callable(check):
            raise TypeError(
                f"{name} is a function" + (", or False" if name == "confirm" else "")
            )
    guarded = declared.authorize is not None or declared.confirm is not None

    # The function is still one, and calling it runs it, unless that would go around what it asks first.
    @functools.wraps(fn)
    def made(*args: Any, **kwargs: Any) -> Any:
        if guarded:
            raise TypeError(
                "A function with authorize or confirm runs only when the app is called, as holon.testing calls it: "
                "calling it here would skip both. Give its work a function of its own, and call that"
            )
        return fn(*args, **kwargs)

    if inspect.iscoroutinefunction(fn) and not guarded:
        called = made

        @functools.wraps(fn)
        async def made(*args: Any, **kwargs: Any) -> Any:
            return await called(*args, **kwargs)

    made.__signature__ = inspect.signature(fn)  # type: ignore[attr-defined]
    del made.__wrapped__
    declared.made = made
    made.__holon__ = declared  # type: ignore[attr-defined]
    return made


@overload
def read(fn: _F, /) -> _F: ...
@overload
def read(
    *, title: str | None = None, page: bool = False, authorize: _Check | None = None
) -> Callable[[_F], _F]: ...
def read(
    fn: Callable[..., Any] | None = None,
    /,
    *,
    title: str | None = None,
    page: bool = False,
    authorize: _Check | None = None,
) -> Any:
    """Declares that a function changes nothing outside its result.

    A function declared by none of ``read``, ``write`` and ``destructive`` says nothing, and its callers assume the
    most: that it may change or remove anything.

    Args:
        title: A name for people, where the function's own is for programs.
        page: Show the app's page with the function's result in MCP Apps hosts.
        authorize: Whether this caller may use the function with these arguments, by what only the app knows, such as
            who owns a record. It names the arguments it wants, and ``ctx`` for who is calling, and only ``True``
            allows. Who may reach the function at all is set on the installation and is not decided here.
    """

    def declare(f: Callable[..., Any]) -> Callable[..., Any]:
        return _declare(_Declared("read", f, title, page, None, authorize))

    return declare if fn is None else declare(fn)


@overload
def write(fn: _F, /) -> _F: ...
@overload
def write(
    *,
    title: str | None = None,
    page: bool = False,
    idempotent: bool | None = None,
    authorize: _Check | None = None,
    confirm: _Question | Literal[False] | None = None,
) -> Callable[[_F], _F]: ...
def write(
    fn: Callable[..., Any] | None = None,
    /,
    *,
    title: str | None = None,
    page: bool = False,
    idempotent: bool | None = None,
    authorize: _Check | None = None,
    confirm: _Question | Literal[False] | None = None,
) -> Any:
    """Declares that a function adds or updates, and removes nothing.

    Args:
        idempotent: Calling it again with the same arguments changes nothing more.
        confirm: Ask the caller before running, with the question this returns. It names the arguments it wants, and
            ``ctx`` for who is calling. The function runs only for an accept of that question about those arguments
            from that caller. An accept can be sent again until it expires, so a function that must not repeat keeps
            its own record.
    """

    def declare(f: Callable[..., Any]) -> Callable[..., Any]:
        return _declare(
            _Declared("write", f, title, page, idempotent, authorize, confirm or None)
        )

    return declare if fn is None else declare(fn)


def destructive(
    *,
    confirm: _Question | Literal[False],
    title: str | None = None,
    page: bool = False,
    idempotent: bool | None = None,
    authorize: _Check | None = None,
) -> Callable[[_F], _F]:
    """Declares that a function may remove or overwrite. It says whether it asks first: ``confirm`` is a question, or ``False``."""
    if confirm is not False and not callable(confirm):
        raise TypeError(
            "A destructive function says whether it asks first: give confirm a question, or False"
        )

    def declare(f: _F) -> _F:
        made = _declare(
            _Declared(
                "destructive", f, title, page, idempotent, authorize, confirm or None
            )
        )
        return typing.cast(_F, made)

    return declare


def _who(_: Any) -> str:
    """Everything Holon says of who is calling, which an answer to a question is bound to."""
    return json.dumps(
        [
            (p.issuer, p.subject, p.client_id, p.actor)
            if (p := get_context().principal)
            else None,
            c.app if (c := get_context().caller) else None,
        ],
        sort_keys=True,
    )


class App(MCPServer[Any]):
    """An app's ``MCPServer``, with the directory of its page's files when it has a page."""

    frontend: Path | None = None


def define_app(
    name: str,
    *,
    version: str,
    functions: Sequence[Callable[..., Any]],
    page: Path | None = None,
    **options: Any,
) -> App:
    """Defines an app from its functions. The result is the module's ``server``.

    Args:
        name: The app's name, as its ``MCPServer`` reports it.
        version: Its version.
        functions: The functions it offers, each under its own name.
        page: The directory ``holon-ui/vite`` builds the app's page into: ``Path(__file__).parent / "dist"``.
        **options: What ``MCPServer`` takes besides, such as ``description`` and ``instructions``.
    """
    for each in ("auth", "token_verifier", "auth_server_provider"):
        if each in options:
            # Stated here, it would be a rule that Holon never reads and the installation can contradict.
            raise TypeError(
                f"define_app does not take {each}: who may call an app is set on its installation, with holon access set"
            )
    options.setdefault(
        "request_state_security",
        RequestStateSecurity(keys=[os.urandom(32)], bind_principal=_who),
    )
    server = App(name, version=version, **options)
    if page is not None:
        server.frontend = page / "web"
        view = page / "mcp" / "index.html"

        def read_page() -> str:
            try:
                return view.read_text()
            except OSError:
                # Where the page would be is the app's own business.
                raise ValueError("The app's page has not been built.") from None

        server.resource(_PAGE, name="Page", mime_type=APP_MIME_TYPE)(read_page)
    add_functions(server, functions)
    return server


def add_functions(
    server: MCPServer[Any], functions: Sequence[Callable[..., Any]]
) -> None:
    """Registers functions on an ``MCPServer`` made with the MCP SDK, each with ``server.add_tool``."""
    paged = getattr(server, "frontend", None) is not None
    listed: set[str] = set()
    for given in functions:
        declared = _declaration(given)
        fn = declared.fn if declared else given
        if not callable(fn) or not hasattr(fn, "__name__"):
            raise TypeError(
                "An app's functions are functions, each with a name of its own"
            )
        name = fn.__name__
        if not _NAMED.fullmatch(name):
            raise TypeError(
                f"Function name {name!r} must be 1 to 128 of the characters A-Z, a-z, 0-9, _, - and ."
            )
        if name in listed or any(
            tool.name == name for tool in server._tool_manager.list_tools()
        ):
            raise TypeError(
                f"{name} is defined twice: an app's functions have one name each"
            )
        listed.add(name)
        description = re.sub(
            r"[\u200b-\u200d\ufeff]", "", inspect.getdoc(fn) or ""
        ).strip()
        if not description:
            raise TypeError(
                f"{name} needs a docstring, which is what a model reads to choose it"
            )
        if declared and declared.page and not paged:
            raise TypeError(
                f"{name} shows the app's page, but the app defines none: give define_app its page"
            )
        hints = _hints(fn, name)
        for parameter in inspect.signature(fn).parameters.values():
            if parameter.kind not in (
                parameter.POSITIONAL_OR_KEYWORD,
                parameter.KEYWORD_ONLY,
            ):
                raise TypeError(
                    f"{name}({parameter}): callers give arguments by name; write each one out"
                )
        arguments = [
            each
            for each in inspect.signature(fn).parameters
            if not _injected(hints.get(each))
        ]
        for each in arguments:
            if each in ("ctx", _ASKED):
                raise TypeError(
                    f"{name}: {each} is not a name for an argument; annotate a parameter with Context to be given who is calling"
                )
            if each not in hints:
                raise TypeError(
                    f"{name}({each}): needs a type, which is what callers are told to send"
                )
        effect = declared.effect if declared else None
        # Asked first: a function that does not say what it returns is refused for that, before anything is made of it.
        structured = _structured(hints.get("return", inspect.Parameter.empty), name)
        tool = Tool.from_function(
            _guarded(fn, name, arguments, hints, declared)
            if declared and (declared.authorize or declared.confirm)
            else _served(fn, hints, name),
            name=name,
            title=declared.title if declared else None,
            description=description,
            annotations=effect
            and ToolAnnotations(
                read_only_hint=effect == "read",
                destructive_hint=None if effect == "read" else effect == "destructive",
                idempotent_hint=declared.idempotent if declared else None,
            ),
            meta={"ui": {"resourceUri": _PAGE}} if declared and declared.page else None,
            structured_output=structured,
        )

        arg_model = tool.fn_metadata.arg_model
        arg_model.model_config["extra"] = "forbid"
        arg_model.model_rebuild(force=True)
        tool.parameters = arg_model.model_json_schema(by_alias=True)
        _stated({"type": "object", **tool.parameters}, name, {})
        if tool.output_schema is not None:
            if tool.output_schema.get("type") != "object":
                raise TypeError(
                    f"{name} result: a function returns an object, text or nothing"
                )
            _stated(tool.output_schema, f"{name} result", {})
        server._tool_manager._tools[name] = tool


def _hints(fn: Callable[..., Any], name: str) -> dict[str, Any]:
    try:
        return typing.get_type_hints(fn, include_extras=True)
    except Exception as error:
        raise TypeError(f"{name}: its type hints cannot be read: {error}") from error


def _injected(annotation: Any) -> bool:
    """Whether a parameter is given by the SDK and not by the caller: a context, or anything resolved."""
    if get_origin(annotation) is Annotated:
        inner, *extras = get_args(annotation)
        return any(isinstance(extra, Resolve) for extra in extras) or _injected(inner)
    return isinstance(annotation, type) and issubclass(annotation, McpContext)


def _stated(schema: Any, where: str, defs: Mapping[str, Any]) -> None:
    """Refuses a schema that says nothing somewhere, whichever way its type was spelled."""
    if (
        schema is True
        or not isinstance(schema, dict)
        or not (
            schema.keys() & {"type", "$ref", "anyOf", "oneOf", "allOf", "enum", "const"}
        )
    ):
        raise TypeError(f"{where}: says nothing about what it holds; name its type")
    if (
        schema.get("type") == "object"
        and "properties" not in schema
        and "additionalProperties" not in schema
    ):
        raise TypeError(f"{where}: an object with no members named; name them")
    for name, member in schema.get("properties", {}).items():
        _stated(member, f"{where}.{name}", defs)
    if schema.get("additionalProperties", False) is not False:
        _stated(schema["additionalProperties"], f"{where}[key]", defs)
    if (
        "items" in schema
        or schema.get("type") == "array"
        and "prefixItems" not in schema
    ):
        _stated(schema.get("items", True), f"{where}[]", defs)
    for each in [
        *schema.get("prefixItems", []),
        *schema.get("anyOf", []),
        *schema.get("oneOf", []),
    ]:
        _stated(each, where, defs)
    for name, each in schema.get("$defs", {}).items():
        _stated(each, name, defs)


def _structured(annotation: Any, name: str) -> bool:
    """Whether a function's result is an object with a schema: text and nothing are sent as they are."""
    if annotation is inspect.Parameter.empty:
        raise TypeError(
            f"{name} result: write the type it returns, so that what callers are sent is what was meant"
        )
    if get_origin(annotation) is Annotated:
        annotation = get_args(annotation)[0]
    parts = (
        [each for each in get_args(annotation)]
        if get_origin(annotation) in (Union, types.UnionType)
        else [annotation]
    )
    something = [each for each in parts if each is not type(None)]
    if all(each is str for each in something):
        return False
    if len(something) != len(parts):
        raise TypeError(
            f"{name} result: may be nothing, which its callers cannot tell from a failure; return the object every time, or raise a ToolError"
        )
    [returned] = something if len(something) == 1 else [None]
    if not (
        (
            isinstance(returned, type)
            and (
                issubclass(returned, BaseModel)
                or is_typeddict(returned)
                or dataclasses.is_dataclass(returned)
            )
        )
        or get_origin(returned) in (dict, Mapping)
    ):
        raise TypeError(f"{name} result: a function returns an object, text or nothing")
    return True


def _declares(annotation: Any, name: str) -> Callable[[Any], Any]:
    """What reduces a result to what its type declares, whatever the value carries besides."""
    if not _structured(annotation, name):
        empty = annotation is None or annotation is type(None)

        def text(value: Any) -> Any:
            if empty:
                return None
            if value is not None and not isinstance(value, str):
                raise TypeError(
                    f"{name} returned a {type(value).__name__}, and its type says text"
                )
            return value

        return text
    adapter = TypeAdapter(annotation, config=None)

    def reduced(value: Any) -> Any:
        return adapter.dump_python(
            adapter.validate_python(value, from_attributes=True),
            mode="json",
            by_alias=True,
        )

    return reduced


async def _run(fn: Callable[..., Any], given: Mapping[str, Any]) -> Any:
    """Calls a function off the event loop unless it is async, and awaits whatever it gives back."""
    if inspect.iscoroutinefunction(fn):
        return await fn(**given)
    value = await anyio.to_thread.run_sync(functools.partial(fn, **given))
    return await value if inspect.isawaitable(value) else value


def _served(
    fn: Callable[..., Any], hints: Mapping[str, Any], name: str
) -> Callable[..., Any]:
    declares = _declares(hints["return"], name)

    async def run(**given: Any) -> Any:
        return declares(await _run(fn, given))

    served: Any = run
    signature = inspect.signature(fn)
    served.__signature__ = signature.replace(
        parameters=[
            each.replace(annotation=hints[each.name])
            for each in signature.parameters.values()
        ],
        return_annotation=hints["return"],
    )
    served.__name__, served.__annotations__ = name, dict(hints)
    return run


def _named(
    check: Callable[..., Any], what: str, name: str, arguments: Sequence[str]
) -> list[str]:
    """The arguments a check asks for by name, each one of the function's own or ``ctx``."""
    wanted = list(inspect.signature(check).parameters)
    for each in wanted:
        if each != "ctx" and each not in arguments:
            raise TypeError(
                f"{name}: {what} asks for {each}, which is neither one of the function's arguments nor ctx"
            )
    return wanted


async def _asked(
    check: Callable[..., Any], wanted: Sequence[str], given: Mapping[str, Any]
) -> Any:
    return await _run(
        check, {each: _context() if each == "ctx" else given[each] for each in wanted}
    )


def _guarded(
    fn: Callable[..., Any],
    name: str,
    arguments: Sequence[str],
    hints: Mapping[str, Any],
    declared: _Declared,
) -> Callable[..., Any]:
    """The function as the MCP SDK runs it: behind a resolver that asks what the function asks first.

    The SDK seals a question to the tool, its arguments and the caller it was asked of, and counts an answer only for
    the question as it was asked: https://modelcontextprotocol.io/specification/2026-07-28/basic/patterns/mrtr
    """
    authorize, confirm = declared.authorize, declared.confirm
    allows = _named(authorize, "authorize", name, arguments) if authorize else []
    asks = _named(confirm, "confirm", name, arguments) if confirm else []

    async def guard(**given: Any) -> Any:
        if authorize is not None:
            allowed: Any = False
            try:
                allowed = await _asked(authorize, allows, given)
            except ToolError:
                raise
            except Exception:
                # A check that fails says no more than one that refuses, or its failing would tell which records exist.
                logger.exception("%s refused: its authorize failed", name)
            if allowed is not True:
                raise ToolError(f"{name} is not allowed for this caller.")
        if confirm is None:
            return _Confirmed()
        question = await _asked(confirm, asks, given)
        if not isinstance(question, str) or not question.strip():
            raise RuntimeError(f"{name}'s confirm returned no question")
        return Elicit(question, _Confirmed)

    # The resolver takes the function's arguments by name, as the SDK gives them, and is named for what it asks.
    resolver: Any = guard
    resolver.__signature__ = inspect.Signature(
        [inspect.Parameter(each, inspect.Parameter.KEYWORD_ONLY) for each in arguments]
    )
    resolver.__annotations__ = {}
    resolver.__module__, resolver.__qualname__ = "holon", f"{name}.confirm"

    @functools.wraps(fn)
    async def run(**given: Any) -> Any:
        if not isinstance(given.pop(_ASKED), AcceptedElicitation):
            raise ToolError(f"{name} was not confirmed, so it did nothing.")
        return declares(await _run(fn, given))

    declares = _declares(hints["return"], name)
    answer = Annotated[ElicitationResult[_Confirmed], Resolve(guard)]
    signature = inspect.signature(fn)
    asked = inspect.Parameter(_ASKED, inspect.Parameter.KEYWORD_ONLY, annotation=answer)
    served: Any = run
    served.__signature__ = signature.replace(
        parameters=[
            asked,  # First, so that nothing the function itself resolves runs for a caller who may not use it.
            *(
                each.replace(
                    kind=inspect.Parameter.KEYWORD_ONLY, annotation=hints[each.name]
                )
                for each in signature.parameters.values()
            ),
        ],
        return_annotation=hints["return"],
    )
    served.__annotations__ = {**hints, _ASKED: answer}
    del served.__wrapped__
    return run
