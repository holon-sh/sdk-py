# Holon Python SDK

[![CI](https://github.com/holon-sh/sdk-py/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/holon-sh/sdk-py/actions/workflows/ci.yml)
[![Docs](https://img.shields.io/badge/docs-holonlabs.ai-blue)](https://holonlabs.ai/docs/)
[![PyPI](https://img.shields.io/pypi/v/holon-sh)](https://pypi.org/project/holon-sh/)
[![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/downloads/)
[![Apache 2.0 License](https://img.shields.io/badge/license-Apache--2.0-green)](LICENSE)
[![Discord](https://img.shields.io/badge/Discord-join-5865F2?logo=discord&logoColor=white)](https://discord.gg/jXExyBdy)

This repository contains the Python runtime for [`holon`](https://github.com/holon-sh/cli).

## Install

```sh
uv add --prerelease allow holon-sh
uv add --dev holon-types
```

## Create an app

```sh
uvx create-holon-app foo
```

## Invoking MCP servers

List the MCP servers your app uses under `sh.holon.requires` in a [`server.json`](https://modelcontextprotocol.io/registry/quickstart#step-4-create-server-json) next to your server. This example uses the public [Hugging Face](https://huggingface.co/docs/hub/en/hf-mcp-server) MCP server:

```json
{
  "name": "com.example/foo",
  "version": "0.1.0",
  "description": "Example Foo",
  "_meta": {
    "io.modelcontextprotocol.registry/publisher-provided": {
      "sh.holon": {
        "requires": {
          "huggingface": { "url": "https://huggingface.co/mcp" }
        }
      }
    }
  }
}
```

### Type-checking MCP invocations

```sh
uv run holon types check
```

This checks your calls against each server's tools. A misspelled tool name or a wrong argument fails the check:

```python
from holon.apps import apps

await apps.huggingface.hub_repo_search(query="llama")

await apps.huggingface.hub_repo_search(limit="3")
# error: Argument "limit" to "hub_repo_search" of "Huggingface" has incompatible type "str"; expected "float"  [arg-type]

await apps.huggingface.hub_repo_details()
# error: Missing named argument "repo_ids" for "hub_repo_details" of "Huggingface"  [call-arg]

await apps.huggingface.hub_search(query="llama")
# error: "huggingface" has no attribute "hub_search"  [attr-defined]
```

### Calling a tool by name

Beside a method per tool, the client of another app has `tools` and `tasks`:

```python
# The whole result, also of a tool that failed:
result = await apps.huggingface.tools.call("hub_repo_search", {"query": "llama"})
catalog = await apps.huggingface.tools.list()

# A result or a CreateTaskResult, as the server decides:
started = await apps.video.tasks.start("render", {"scene": scene})
task = await apps.video.tasks.get(task_id)
```

Options go on the set of apps, for every call made through it:

```python
await apps.using(timeout=20).huggingface.hub_repo_search(query="llama")
await apps.using(meta={"example.com/person": "theo"}).slack.search(query="q")
await apps.using(elicit=ask).slack.post_message(channel=channel, text=text)
```

`prepare` returns a call as data, for another app to run with `tools.call`:

```python
from holon.client import prepare

call = prepare(apps.slack.post_message, channel=channel, text=text)
```

### Starting long work

A call lasts as long as its caller waits. For work that should go on without the caller, write a function that starts the work and returns an id for it, and put `task` above `app.fn`, which says how to look it up:

```python
# reports/server.py
from typing_extensions import TypedDict

# reports' own table of exports, and the worker that does them
from exports import add_export, find_export, stop_export
from holon.app import App, Completed, Context, Failed, Working, task

app = App()


class Export(TypedDict):
    url: str


async def export_state(
    ctx: Context, id: str
) -> Working | Completed[Export] | Failed | None:
    row = await find_export(id, ctx.principal)
    if row is None:
        return None  # this caller has no such export
    if row.error:
        return Failed(row.error)
    return Completed({"url": row.url}) if row.url else Working(f"{row.done} orders")


async def cancel_export(ctx: Context, id: str) -> None:
    await stop_export(id, ctx.principal)


# cancel is optional
@task(get=export_state, cancel=cancel_export)
@app.fn.write(destructive=False)
async def export_orders(ctx: Context, store: str) -> str:
    """Export a store's orders to a file."""
    # Adds a row for the worker, and returns its random id.
    return await add_export(store, ctx.principal)
```

The task is the app's own: neither Holon nor this package keeps, retries or ends it. So the app decides who may ask about it, what a deploy does to the work, and when to forget it. MCP requires an id that nobody can guess, such as `str(uuid4())`. The request is over while the work goes on, so the work calls other apps with [`act_as(...)` or `as_app()`](#acting-on-behalf-of-a-user-or-the-app), and `await app.changed()` tells [watchers](#watching-a-read) that it has ended.

Callers see a function that returns an `Export`. They can wait for it, or `start` it and come back with the task's id, as the app `admin` does here:

```python
# admin/server.py
from holon.app import App
from holon.apps import apps  # typed clients of the apps that admin requires
from holon.client import Done, Task, start

app = App()


@app.fn.write(destructive=False)
async def export_now(store: str) -> str:
    """Export a store's orders and wait for the file."""
    # Starts it, and asks until it has ended.
    export = await apps.reports.export_orders(store=store)
    return export["url"]


@app.fn.write(destructive=False)
async def start_export(store: str) -> str:
    """Start an export, and return at once the id to collect it with."""
    run = await start(apps.reports.export_orders, store=store)
    return run.id


@app.fn.read
async def get_export(export_id: str) -> str | None:
    """The file of an export, or null while it still runs."""
    # The id is the one that start_export returned.
    run = Task(apps.reports.export_orders, export_id)
    state = await run.status()  # asks once; `await run.result()` waits for the end
    return state.value["url"] if isinstance(state, Done) else None


@app.fn.write
async def stop_export(export_id: str) -> None:
    """Stop an export."""
    await Task(apps.reports.export_orders, export_id).cancel()
```

A call, `result` and `status` raise `ToolCallError` for a task that failed, as for a function that refused, and `TaskCancelled` for one that was cancelled. An MCP client that does not support tasks cannot call such a function.

### Watching a read

Every `app.fn.read` without `task` can be watched. `watch` gives its answer at once, and again each time the answer changes. Here `orders` is a read of the app `shop` that returns a list, which arrives under `"result"` as in a plain call:

```python
from holon.apps import apps
from holon.client import watch

async for orders in watch(apps.shop.orders, store="sf"):
    print(orders["result"])
```

It reads again when a function that writes has run in that app, and at least once a minute. For a change that no function of the app made, such as a payment provider's webhook, the app calls `await app.changed()`.

### Subscribing to events

A read with `now` is an event source. It returns the rows after `since`, oldest first, and `now` returns the `id` of the newest one, where a new subscriber starts:

```python
# shop/server.py
from typing_extensions import TypedDict

from db import newest_order_id, orders_after  # shop's own database
from holon.app import App, Cursor

app = App()


class Order(TypedDict):
    id: int
    item: str


@app.fn.read(now=lambda store: newest_order_id(store))
async def order_placed(store: str, since: Cursor | None = None) -> list[Order]:
    """Orders placed in a store, oldest first."""
    return await orders_after(store, since, limit=100)  # with an id above `since`
```

Another app, `warehouse`, subscribes to the rows. Nobody else keeps its place, so it stores its own cursor and goes on from there after a restart:

```python
# warehouse/reserve.py, which warehouse runs in the background from when it starts
from db import load_cursor, reserve_stock, save_cursor  # warehouse's own database
from holon.apps import apps
from holon.client import subscribe


async def reserve_new_orders() -> None:
    cursor = await load_cursor("order_placed")  # None the first time
    shop = apps.as_app().shop
    placed = await subscribe(shop.order_placed, store="sf", since=cursor)
    await save_cursor("order_placed", placed.cursor)
    async for event in placed:
        await reserve_stock(event.data)  # an order comes again if warehouse stops here
        await save_cursor("order_placed", placed.cursor)  # the place after this order
```

A subscription waits for an app that is away and reconnects by itself. `apps.shop.events.subscribe("order_placed", {"store": "sf"}, cursor=cursor)` does the same by name.

## Acting on behalf of a user or the app

Environment-bound apps (`apps.<name>`) inherit the caller of the active MCP request automatically (valid for up to 5 minutes per request). To call another app on behalf of a specific user (RFC 8693) or as this application itself with no user principal, including from background tasks or after a request ends, say so on the set of apps:

```python
await apps.act_as(subject).agent.run(prompt=prompt)
await apps.as_app().agent.health()
```

Pass `actor="<other-app>"` to `act_as` only when acting on behalf of another app whose `mayAct` lists this app.

## Community

Ask questions and share what you're building on the [Holon Discord](https://discord.gg/jXExyBdy).
