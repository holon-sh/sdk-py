import asyncio
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Any, TypedDict

import pytest
from mcp.server import MCPServer
from mcp.server.apps import APP_MIME_TYPE
from mcp.server.mcpserver import Resolve
from mcp.types import ElicitResult, InputRequiredResult, ToolAnnotations
from pydantic import BaseModel, Field

from holon.app import (
    Context,
    ToolError,
    add_functions,
    define_app,
    destructive,
    read,
    write,
)
from holon.serve import load
from holon.testing import ToolCallError, accept, connect, decline


class Greeting(TypedDict):
    result: str


class Removed(BaseModel):
    removed: str


def greet(name: Annotated[str, Field(description="Who to greet.")]) -> Greeting:
    """Greet someone by name."""
    return {"result": f"Hello, {name}!"}


def run(body):
    asyncio.run(asyncio.wait_for(body(), timeout=20))


def listed(server: MCPServer[Any]) -> list[dict[str, Any]]:
    async def lists() -> list[dict[str, Any]]:
        async with connect(server) as client:
            return [tool.model_dump() for tool in await client.list_tools()]

    return asyncio.run(lists())


def test_an_app_is_the_server_its_functions_spell_out(tmp_path: Path) -> None:
    def status() -> str:
        """Says what is open."""
        return "two open"

    def clear() -> None:
        """Clears the orders."""

    app = define_app(
        "com.example/orders",
        version="0.1.0",
        functions=[read(page=True)(greet), read(status), write(idempotent=True)(clear)],
        page=tmp_path,
    )

    raw = MCPServer("com.example/orders", version="0.1.0")
    raw.resource("ui://page", name="Page", mime_type=APP_MIME_TYPE)(lambda: "")
    raw.tool(
        annotations=ToolAnnotations(read_only_hint=True),
        meta={"ui": {"resourceUri": "ui://page"}},
    )(greet)
    # Text is sent as it is, with no output schema, and so is nothing.
    raw.tool(annotations=ToolAnnotations(read_only_hint=True), structured_output=False)(
        status
    )
    hints = ToolAnnotations(
        read_only_hint=False, destructive_hint=False, idempotent_hint=True
    )
    raw.tool(annotations=hints, structured_output=False)(clear)

    # The same tools as the MCP SDK lists, but for one thing: an argument a function does not take is refused, where
    # the SDK would drop it and run.
    mine = listed(app)
    for tool in mine:
        assert tool["input_schema"].pop("additionalProperties") is False
    assert mine == listed(raw)
    assert app.frontend == tmp_path / "web"
    # A function that asks nothing first is still a function.
    assert greet("Ada") == {"result": "Hello, Ada!"}

    async def calls() -> None:
        async with connect(app) as client:
            assert await client.functions.greet(name="Ada") == {"result": "Hello, Ada!"}
            assert await client.functions.status() == "two open"
            assert await client.functions.clear() is None
            with pytest.raises(ToolCallError, match="name"):
                await client.functions.greet(name=7)
            with pytest.raises(ToolCallError, match="nme"):
                await client.functions.greet(name="Ada", nme="Ada")

    run(calls)


def test_a_function_says_what_it_does_or_says_nothing() -> None:
    def plain() -> str:
        """Plain."""
        return ""

    def look() -> str:
        """Looks."""
        return ""

    def remove() -> str:
        """Removes."""
        return ""

    app = define_app(
        "com.example/orders",
        version="0.1.0",
        functions=[plain, read(look), destructive(confirm=False)(remove)],
    )
    hints = {tool["name"]: tool["annotations"] for tool in listed(app)}
    # A function declared by none of them says nothing, which its callers read as the most it could do.
    assert hints["plain"] is None
    assert hints["look"]["read_only_hint"] is True
    assert (hints["remove"]["read_only_hint"], hints["remove"]["destructive_hint"]) == (
        False,
        True,
    )

    with pytest.raises(TypeError, match="confirm"):
        read(confirm=lambda: "Sure?")  # type: ignore[call-overload]
    with pytest.raises(TypeError, match="idempotent"):
        read(idempotent=True)  # type: ignore[call-overload]
    # A destructive function says whether it asks first.
    with pytest.raises(TypeError, match="confirm"):
        destructive()  # type: ignore[call-arg]
    with pytest.raises(TypeError, match="asks first"):
        destructive(confirm=None)  # type: ignore[arg-type]
    # Who may reach a function, and what it may reach, are the installation's to say.
    with pytest.raises(TypeError, match="signed_in"):
        read(signed_in=True)  # type: ignore[call-overload]
    with pytest.raises(TypeError, match="open_world"):
        read(open_world=False)  # type: ignore[call-overload]
    # A function is declared once, and what it asks first is a function.
    with pytest.raises(TypeError, match="declared once"):
        read(read(look))
    with pytest.raises(TypeError, match="authorize is a function"):
        write(authorize=True)(plain)  # type: ignore[arg-type]


def test_a_definition_that_cannot_work_fails_where_it_is_defined() -> None:
    def define(*functions: Any, **options: Any) -> None:
        define_app(
            "com.example/orders", version="0.1.0", functions=functions, **options
        )

    def undescribed(x: str) -> str:
        return x

    def anything(x: Any) -> str:
        """Takes anything."""
        return ""

    def loose(x: dict) -> str:  # type: ignore[type-arg]
        """Takes a mapping of who knows what."""
        return ""

    class Row(BaseModel):
        id: str
        extra: object

    def nested(row: Row) -> str:
        """Takes a row."""
        return ""

    def untyped(x) -> str:  # type: ignore[no-untyped-def]
        """Takes something."""
        return ""

    def inferred(id: str):  # type: ignore[no-untyped-def]
        """Returns whatever it returns."""
        return {"id": id}

    def maybe(id: str) -> Removed | None:
        """May return nothing."""
        return None

    def number(id: str) -> int:
        """Returns a number."""
        return 1

    with pytest.raises(TypeError, match="undescribed needs a docstring"):
        define(undescribed)
    with pytest.raises(
        TypeError, match=r"anything\.x: says nothing about what it holds"
    ):
        define(anything)
    with pytest.raises(
        TypeError, match=r"loose\.x\[key\]: says nothing about what it holds"
    ):
        define(loose)
    with pytest.raises(
        TypeError, match=r"Row\.extra: says nothing about what it holds"
    ):
        define(nested)
    with pytest.raises(TypeError, match=r"untyped\(x\): needs a type"):
        define(untyped)
    with pytest.raises(TypeError, match="inferred result: write the type it returns"):
        define(inferred)
    with pytest.raises(TypeError, match="maybe result: may be nothing"):
        define(maybe)
    with pytest.raises(
        TypeError, match="number result: a function returns an object, text or nothing"
    ):
        define(number)
    with pytest.raises(TypeError, match="greet is defined twice"):
        define(greet, read(greet))
    with pytest.raises(TypeError, match="give define_app its page"):
        define(read(page=True)(greet))
    # What a function asks first names the function's own arguments, or ctx.
    with pytest.raises(TypeError, match="authorize asks for order, which is neither"):
        define(read(authorize=lambda order: True)(greet))


def test_a_function_is_told_who_holon_admitted_and_decides_only_what_the_app_knows(
    caplog: pytest.LogCaptureFixture,
) -> None:
    asked: list[str] = []
    removed: list[str] = []

    def via(ctx: Context) -> str:
        """Names the caller."""
        who = ctx.principal.subject if ctx.principal else "nobody"
        return f"{who} via {ctx.caller.app if ctx.caller else 'nothing'}"

    def owns(id: str, ctx: Context) -> bool:
        if id == "gone":
            raise KeyError("orders_v2 has no row 'gone'")
        return ctx.principal is not None and id.startswith(ctx.principal.subject)

    def question(id: str) -> str:
        asked.append(id)
        return f"Remove order {id}? This cannot be undone."

    @destructive(authorize=owns, confirm=question)
    def remove(id: Annotated[str, Field(description="The order's id.")]) -> Removed:
        """Remove an order."""
        removed.append(id)
        return Removed(removed=id)

    @read(authorize=lambda id: {"allowed": False} if id == "truthy" else id != "eve-1")  # type: ignore[arg-type, return-value]
    def peek(id: str) -> str:
        """Looks at an order."""
        return f"saw {id}"

    app = define_app(
        "com.example/orders", version="0.1.0", functions=[via, remove, peek]
    )

    async def calls() -> None:
        async with connect(app, principal={"subject": "ada"}) as ada:
            anonymous, nameless = ada.as_(None), ada.as_({"subject": ""})
            through = ada.as_({"subject": "ada"}, caller="mail")
            assert await through.functions.via() == "ada via mail"
            # Nobody is refused for being nobody: that is the installation's rule to make.
            assert await anonymous.functions.via() == "nobody via nothing"
            assert await nameless.functions.via() == "nobody via nothing"

            # A caller who may not use the function is not asked about it, and a check that fails, or answers
            # something other than True, refuses in the same words as one that says no.
            for caller, id in [(ada, "eve-1"), (anonymous, "ada-1"), (ada, "gone")]:
                with pytest.raises(
                    ToolCallError, match=r"remove is not allowed for this caller\.$"
                ):
                    await caller.using(elicit=accept).functions.remove(id=id)
            for id in ["eve-1", "truthy"]:
                with pytest.raises(
                    ToolCallError, match=r"peek is not allowed for this caller\.$"
                ):
                    await ada.functions.peek(id=id)
            assert (asked, removed) == ([], [])

            # A function that asks first cannot be called around its asking.
            with pytest.raises(TypeError, match="runs only when the app is called"):
                remove("ada-1")

            assert await ada.using(elicit=accept).functions.remove(id="ada-1") == {
                "removed": "ada-1"
            }
            assert removed == ["ada-1"]
            assert set(asked) == {"ada-1"}
            with pytest.raises(
                ToolCallError, match=r"remove was not confirmed, so it did nothing\.$"
            ):
                await ada.using(elicit=decline).functions.remove(id="ada-2")
            with pytest.raises(
                ToolCallError, match=r"additional input required: Remove order ada-2\?"
            ):
                await ada.functions.remove(id="ada-2")

            # An answer nobody was asked for is not an answer, and nor is the answer to another question: about
            # other arguments, or of another caller.
            unasked = await ada.call_tool(
                "remove",
                {"id": "ada-3"},
                input_responses={
                    "holon:remove.confirm": ElicitResult(action="accept", content={})
                },
            )
            assert isinstance(unasked, InputRequiredResult)
            first = await ada.call_tool("remove", {"id": "ada-4"})
            assert isinstance(first, InputRequiredResult)
            [key] = first.input_requests or {}
            # The question is named for what it asks, not for where the SDK keeps it.
            assert key == "holon:remove.confirm"
            answer = {key: ElicitResult(action="accept", content={})}
            eve = ada.as_({"subject": "ada-eve"})
            # Nor is the same person's answer given through another app: an answer is bound to all Holon says of
            # who is calling.
            mail = ada.as_({"subject": "ada"}, caller="mail")
            for caller, arguments in [
                (ada, {"id": "ada-5"}),
                (eve, {"id": "ada-4"}),
                (mail, {"id": "ada-4"}),
            ]:
                with pytest.raises(Exception, match="requestState"):
                    await caller.call_tool(
                        "remove",
                        arguments,
                        input_responses=answer,
                        request_state=first.request_state,
                    )
            assert removed == ["ada-1"]
            done = await ada.call_tool(
                "remove",
                {"id": "ada-4"},
                input_responses=answer,
                request_state=first.request_state,
            )
            assert not isinstance(done, InputRequiredResult) and not done.is_error
            assert removed == ["ada-1", "ada-4"]

    with caplog.at_level(logging.ERROR, logger="holon.app"):
        run(calls)
    # Why a check failed is in the log, and nowhere a caller reads.
    assert "remove refused: its authorize failed" in caplog.text


def test_a_caller_reads_the_failures_meant_for_it_and_no_others(tmp_path: Path) -> None:
    @dataclass
    class Order:
        id: str
        total: int

    class Row(Order):
        pass

    def find(id: str) -> Order:
        """Finds an order."""
        if id == "missing":
            raise ToolError(f"There is no order {id}.")
        if id == "broken":
            raise ConnectionError("connect ECONNREFUSED 10.0.3.7:5432 password=hunter2")
        row = Row(id, 5)
        # A value with more members than its type sends the ones the type names.
        row.password_hash = "x"  # type: ignore[attr-defined]
        return row

    app = define_app(
        "com.example/orders", version="0.1.0", functions=[read(find)], page=tmp_path
    )

    async def calls() -> None:
        async with connect(app) as client:
            assert await client.functions.find(id="a1") == {"id": "a1", "total": 5}
            with pytest.raises(ToolCallError, match=r"There is no order missing\.$"):
                await client.functions.find(id="missing")
            with pytest.raises(ToolCallError) as crashed:
                await client.functions.find(id="broken")
            assert "ECONNREFUSED" not in str(crashed.value) and "hunter2" not in str(
                crashed.value
            )

    run(calls)


def test_functions_register_on_a_server_made_with_the_mcp_sdk(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    server = MCPServer("com.example/orders", version="0.1.0")

    @server.tool()
    def raw(id: str) -> str:
        """A tool written with the MCP SDK."""
        return id

    add_functions(server, [read(greet)])
    assert [tool["name"] for tool in listed(server)] == ["raw", "greet"]

    # holon.serve finds the page of an app that carries it.
    (tmp_path / "server.py").write_text(
        "from pathlib import Path\nfrom holon.app import define_app\n"
        'server = define_app("com.example/orders", version="0.1.0", functions=[], page=Path(__file__).parent / "dist")\n'
    )
    monkeypatch.chdir(tmp_path)
    assert load("server.py").frontend == tmp_path / "dist" / "web"


class User(BaseModel):
    id: str


class Row(User):
    password_hash: str


class Seen(TypedDict):
    id: str


def test_a_result_is_what_its_type_declares_and_no_more() -> None:
    def find(id: str) -> User:
        """Finds a user."""
        return Row(id=id, password_hash="x")

    def seen(id: str) -> Seen:
        """Sees a user."""
        return {"id": id, "password_hash": "x"}  # type: ignore[typeddict-unknown-key]

    def named(id: str) -> str:
        """Names a user."""
        return {"id": id, "password_hash": "x"}  # type: ignore[return-value]

    def quiet(id: str) -> None:
        """Says nothing."""
        return {"id": id, "password_hash": "x"}  # type: ignore[return-value]

    app = define_app(
        "com.example/users", version="0.1.0", functions=[find, seen, named, quiet]
    )

    async def calls() -> None:
        async with connect(app) as client:
            # A row with more columns than its type sends the ones the type names, in the text and beside it.
            for name in ("find", "seen"):
                sent = await client.call_tool(name, {"id": "u1"})
                assert not isinstance(sent, InputRequiredResult)
                assert sent.structured_content == {"id": "u1"}
                assert "password_hash" not in str(sent.model_dump())
            # Text is text, and nothing is nothing, whatever the function brought back.
            with pytest.raises(ToolCallError) as refused:
                await client.functions.named(id="u1")
            assert "password_hash" not in str(refused.value)
            assert await client.functions.quiet(id="u1") is None

    run(calls)


def test_what_a_function_says_of_itself_is_not_lost_or_overruled() -> None:
    def logged(fn: Any) -> Any:
        import functools

        @functools.wraps(fn)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            return fn(*args, **kwargs)

        return wrapper

    @destructive(confirm=False)
    def wipe() -> str:
        """Wipes."""
        return "wiped"

    # A decorator put over a declaration would hide it, and the function would be listed as if it said nothing.
    with pytest.raises(
        TypeError, match="wipe is wrapped after it is declared destructive"
    ):
        define_app("com.example/a", version="1", functions=[logged(wipe)])
    # Who may call is the installation's to say: a rule written here would be one Holon never reads.
    with pytest.raises(TypeError, match="define_app does not take auth: who may call"):
        define_app("com.example/a", version="1", functions=[], auth=object())

    loaded: list[str] = []

    def load(id: str) -> str:
        loaded.append(id)
        if id == "nope":
            raise ToolError("There is no order nope.")
        return id

    @write(authorize=lambda id, ctx: ctx.principal is not None)
    def edit(id: str, order: Annotated[str, Resolve(load)]) -> str:
        """Edits an order."""
        return f"edited {order}"

    app = define_app("com.example/orders", version="0.1.0", functions=[edit])

    async def calls() -> None:
        async with connect(app) as anonymous:
            # What a function looks up for itself is not looked up for a caller who may not use it, so a refusal
            # says nothing of which records exist.
            for id in ("ada-1", "nope"):
                with pytest.raises(
                    ToolCallError, match="edit is not allowed for this caller"
                ):
                    await anonymous.functions.edit(id=id)
            assert loaded == []
            ada = anonymous.as_({"subject": "ada"})
            assert await ada.functions.edit(id="ada-1") == "edited ada-1"

    run(calls)

    # A test's own failure is the failure it reports.
    async def fails() -> None:
        async with connect(app):
            raise AssertionError("the test's own")

    with pytest.raises(AssertionError, match="the test's own"):
        run(fails)
