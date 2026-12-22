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
import logging
import re
import types
import typing
import weakref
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
from mcp.types import ToolAnnotations
from pydantic import BaseModel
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


@dataclasses.dataclass(frozen=True)
class _Declared:
    effect: Literal["read", "write", "destructive"]
    fn: Callable[..., Any]
    title: str | None = None
    page: bool = False
    idempotent: bool | None = None
    authorize: _Check | None = None
    confirm: _Question | None = None


_declared: weakref.WeakKeyDictionary[Callable[..., Any], _Declared] = (
    weakref.WeakKeyDictionary()
)


class _Confirmed(BaseModel):
    """What a caller sends to confirm: nothing but the answer itself."""


def _declare(declared: _Declared) -> Callable[..., Any]:
    fn = declared.fn
    if not callable(fn):
        raise TypeError(f"{declared.effect} takes the function it declares")
    # A second declaration would replace the first, and with it what the first asks before the function runs.
    if fn in _declared:
        raise TypeError(
            f"A function is declared once: this one is already declared {_declared[fn].effect}"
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

    _declared[made] = declared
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
        declared = _declared.get(given) if callable(given) else None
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
            _stated(hints.get(each, inspect.Parameter.empty), f"{name}({each})")
        effect = declared.effect if declared else None
        server.add_tool(
            _guarded(fn, name, arguments, hints, declared)
            if declared and (declared.authorize or declared.confirm)
            else fn,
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
            structured_output=_structured(
                hints.get("return", inspect.Parameter.empty), name
            ),
        )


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


def _stated(annotation: Any, where: str, seen: frozenset[Any] = frozenset()) -> None:
    """Refuses a type that says nothing about what it holds, as the reader of TypeScript types does."""
    if annotation is inspect.Parameter.empty:
        raise TypeError(
            f"{where}: needs a type, which is what callers are told to send"
        )
    if get_origin(annotation) is Annotated:
        annotation = get_args(annotation)[0]
    if annotation is Any or annotation is object:
        raise TypeError(
            f"{where}: {'Any' if annotation is Any else 'object'} says nothing; name the type"
        )
    if annotation in (dict, list, set, frozenset, tuple, Mapping, Sequence):
        raise TypeError(
            f"{where}: {annotation.__name__} says nothing about what it holds; name its members"
        )
    if annotation in seen:
        return
    origin, inner = get_origin(annotation), get_args(annotation)
    if origin in (Union, types.UnionType) or origin in (
        list,
        set,
        frozenset,
        tuple,
        Sequence,
    ):
        for each in inner:
            if each is not Ellipsis:
                _stated(each, where, seen)
    elif origin in (dict, Mapping):
        if inner[0] is not str:
            raise TypeError(f"{where}: an object's keys are strings")
        _stated(inner[1], f"{where}[key]", seen)
    elif isinstance(annotation, type) and (
        issubclass(annotation, BaseModel)
        or is_typeddict(annotation)
        or dataclasses.is_dataclass(annotation)
    ):
        for member, hint in typing.get_type_hints(
            annotation, include_extras=True
        ).items():
            if not member.startswith("_") and get_origin(hint) is not typing.ClassVar:
                _stated(hint, f"{where}.{member}", seen | {annotation})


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
    _stated(returned, f"{name} result")
    return True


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
    result = check(
        **{each: _context() if each == "ctx" else given[each] for each in wanted}
    )
    return await result if inspect.isawaitable(result) else result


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
        if inspect.iscoroutinefunction(fn):
            return await fn(**given)
        return await anyio.to_thread.run_sync(functools.partial(fn, **given))

    answer = Annotated[ElicitationResult[_Confirmed], Resolve(guard)]
    signature = inspect.signature(fn)
    asked = inspect.Parameter(_ASKED, inspect.Parameter.KEYWORD_ONLY, annotation=answer)
    served: Any = run
    served.__signature__ = signature.replace(
        parameters=[*signature.parameters.values(), asked]
    )
    served.__annotations__ = {**hints, _ASKED: answer}
    del served.__wrapped__
    return run
