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

A function declared with `task=True` can also be started as a task, which goes on after its caller leaves. Here the app `reports` declares one:

```python
# reports/server.py
from typing_extensions import TypedDict

from holon.app import App
from orders import all_orders, upload  # reports' own code

app = App()


class Export(TypedDict):
    url: str


@app.fn.write(destructive=False, task=True)
async def export_orders(store: str) -> Export:
    """Export a store's orders to a file."""
    return {"url": await upload(await all_orders(store))}
```

`task=True` takes nothing away: a plain call still works, and is held until the function returns. The caller picks each time, as the app `admin` does here. The id that `get_export` and `stop_export` take is the one that `start_export` returned:

```python
# admin/server.py
from holon.app import App
from holon.apps import apps  # typed clients of the apps that admin requires
from holon.client import Working, start, task

app = App()


@app.fn.write(destructive=False)
async def export_now(store: str) -> str:
    """Export a store's orders and wait for the file."""
    export = await apps.reports.export_orders(store=store)  # a plain call
    return export["url"]


@app.fn.write(destructive=False)
async def start_export(store: str) -> str:
    """Start an export, and return at once the id to collect it with."""
    run = await start(apps.reports.export_orders, store=store)
    return run.id


@app.fn.read
async def get_export(export_id: str) -> str | None:
    """The file of an export, or null while it still runs."""
    run = task(apps.reports.export_orders, export_id)
    state = await run.status()  # asks once; `await run.result()` waits for the end
    if isinstance(state, Working):
        return None
    return state.value["url"]


@app.fn.write
async def stop_export(export_id: str) -> None:
    """Stop an export."""
    await task(apps.reports.export_orders, export_id).cancel()
```

The id works for the same person through the same app, until an hour after the task ends. Holon keeps the task, so a start is refused with `NotATask` where no Holon is in front of the app, as under `python -m holon.serve` alone.

A task runs once and is never run again. `cancel` raises `asyncio.CancelledError` in the function, which can clean up in `finally` before the task ends.

`result` and `status` raise what a call of the function raises, such as a `ToolCallError` when it failed. A task that has no answer, and never will have one, raises a `TaskEnded`, and its id can be forgotten. The message says why:

- Somebody cancelled it. `cancelled` is `True` then, and `False` for the others.
- A crash, a deploy or a restart cut it, or it ran for too long. What it did before that is unknown.
- Its result is too large to keep.
- Holon has no such task for you: its result expired, or someone else started it.

A `TaskEnded` is a `ToolError`, which reaches the caller of a function that does not catch it. So `get_export` above needs no code for it: its caller reads, for example, "reports.export_orders: the task was cancelled". To do something else, catch it:

```python
# admin/server.py, continued
from holon.client import TaskEnded


@app.fn.write(destructive=False)
async def restart_export(export_id: str, store: str) -> str:
    """The id of an export, or of a new one if that one was cut."""
    try:
        await task(apps.reports.export_orders, export_id).status()
    except TaskEnded as ended:
        if ended.cancelled:
            raise
        return await start_export(store)
    return export_id
```

`start` raises a `TaskLimitError` when too many tasks are running, and a `NotATask` when the function is not a task. Nothing ran then.

### Watching a read

Every `app.fn.read` can be watched. `watch` gives its answer at once, and again each time the answer changes. Here `orders` is a read of the app `shop` that returns a list, which arrives under `"result"` as in a plain call:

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

A subscription reconnects by itself. `apps.shop.events.subscribe("order_placed", {"store": "sf"}, cursor=cursor)` does the same by name.

## Acting on behalf of a user or the app

Environment-bound apps (`apps.<name>`) inherit the caller of the active MCP request automatically (for up to 5 minutes, or in a task until it ends; a call after that raises a `ToolError` that says so). To call another app on behalf of a specific user (RFC 8693) or as this application itself with no user principal, including from background tasks or after a request ends, say so on the set of apps:

```python
await apps.act_as(subject).agent.run(prompt=prompt)
await apps.as_app().agent.health()
```

Pass `actor="<other-app>"` to `act_as` only when acting on behalf of another app whose `mayAct` lists this app.

## Community

Ask questions and share what you're building on the [Holon Discord](https://discord.gg/jXExyBdy).
