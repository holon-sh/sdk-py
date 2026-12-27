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
# error: Argument "limit" has incompatible type "str"; expected "float"  [arg-type]

await apps.huggingface.hub_repo_details()
# error: Missing named argument "repo_ids"  [call-arg]

await apps.huggingface.hub_search(query="llama")
# error: "huggingface" has no attribute "hub_search"  [attr-defined]
```

### Calling a tool by name

Beside a descriptor per tool, the client of another app has `tools`, `tasks`, and `events`:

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

`.prepare(...)` returns a call as data, for another app to run with `tools.call` or `tasks.start`:

```python
call = apps.slack.post_message.prepare(channel=channel, text=text)
```

### Taking large files

A `File` goes in the call itself, which suits small ones. Give the app a `Storage`, and callers upload what does not fit in 1 MiB to it by URL, as [MCP's files extension](https://github.com/modelcontextprotocol/experimental-ext-file-uploads/blob/main/specification/draft/file-uploads.md#uploads) describes. The function does not run until its files have arrived whole:

```python
# shop/server.py
from typing import Annotated

from bucket import Bucket
from holon.app import App, File, MaxSize

app = App(storage=Bucket())


@app.fn.write
async def import_orders(orders: Annotated[File, MaxSize(150 << 20)]) -> int:
    """Import orders from a CSV."""
    return (await orders.read()).count(b"\n")
```

`Bucket` is the app's own class, with the three methods of `holon.app.Storage`: `issue` returns a signed URL, `find` returns the file that was written, and `consume` records that a call was used. Callers pass a `File` as before.

### Starting long work

A call lasts as long as its caller waits. For work that should go on without the caller, declare `@app.task.read` or `@app.task.write` with a `status` callback (and optional `cancel`):

```python
# reports/server.py
from typing_extensions import TypedDict

from exports import add_export, find_export, stop_export
from holon.app import App, Cancelled, Completed, Failed, TaskState, Working, context

app = App()


class Export(TypedDict):
    url: str


async def export_status(task_id: str) -> TaskState[Export] | None:
    row = await find_export(task_id, context().owner)
    if row is None:
        return None
    if row.cancelled:
        return Cancelled()
    if row.error:
        return Failed(row.error)
    return Completed({"url": row.url}) if row.url else Working(f"{row.done} orders")


async def cancel_export(task_id: str) -> None:
    await stop_export(task_id)


@app.task.write(status=export_status, cancel=cancel_export, destructive=False)
async def export_orders(store: str) -> str:
    """Export a store's orders to a file."""
    return await add_export(store, context().owner)
```

The task is the app's own: neither Holon nor this package keeps, retries or ends it. So the app decides who may ask about it (via `context().owner`), what a deploy does to the work, and when to forget it. MCP requires an id that nobody can guess, such as `str(uuid4())`.

Callers see a function that returns an `Export`. `await apps.reports.export_orders(store=store)` waits for it. They can also `.start(...)` it and come back with the task's id:

```python
# admin/server.py
from holon.app import App, Completed
from holon.apps import apps

app = App()


@app.fn.write(destructive=False)
async def start_export(store: str) -> str:
    """Start an export, and return at once the id to collect it with."""
    run = await apps.reports.export_orders.start(store=store)
    return run.id


@app.fn.read
async def get_export(export_id: str) -> str | None:
    """The file of an export, or null while it still runs."""
    run = apps.reports.export_orders.task(export_id)
    state = await run.status()
    return state.value["url"] if isinstance(state, Completed) else None


@app.fn.write(destructive=False)
async def stop_export(export_id: str) -> None:
    """Stop an export."""
    await apps.reports.export_orders.task(export_id).cancel()
```

`status()` returns `TaskState[Export]` (`Working`, `Completed`, `Failed`, or `Cancelled`). A plain call or `result()` raises `ToolCallError` when the task fails or is cancelled. Callers without the MCP tasks extension hold up to 45 seconds (and release cleanly on server shutdown).

### Watching a read

Every `@app.fn.read` can be watched with `.watch(...)`, yielding the unwrapped result immediately and again whenever it changes:

```python
from holon.apps import apps

async for orders in apps.shop.orders.watch(store="sf"):
    print(orders)
```

It reads again when a write has run in that app, after `await app.changed()`, and at least once a minute.

### Subscribing to events

Declare an event source with `@app.event(now=...)`. Events appear only on `events/list` and `events/poll`, never in `tools/list`:

```python
# shop/server.py
from typing_extensions import TypedDict

from db import newest_order_id, orders_after
from holon.app import App

app = App()


class Order(TypedDict):
    id: int
    item: str


@app.event(now=newest_order_id)
async def order_placed(store: str, since: str | None = None) -> list[Order]:
    """Orders placed in a store, oldest first."""
    return await orders_after(store, since, limit=100)
```

Subscribers fetch `now(...)` once when no cursor is saved, then iterate `subscribe(...)` and persist `event.cursor` after handling `event.data`:

```python
# warehouse/reserve.py
from pathlib import Path
from holon.apps import apps


async def reserve_new_orders(store: str) -> None:
    order_placed = apps.as_app().shop.order_placed
    saved = Path(f"{store}.cursor")
    if not saved.exists():
        saved.write_text(await order_placed.now(store=store))
    async for event in order_placed.subscribe(store=store, since=saved.read_text()):
        print(f"Reserve {event.data['item']}")
        saved.write_text(event.cursor)
```

## Acting on behalf of a user or the app

Environment-bound apps (`apps.<name>`) inherit the caller of the active MCP request automatically (valid for up to 5 minutes per request). To call another app on behalf of a specific user (RFC 8693) or as this application itself with no user principal, including from background tasks or after a request ends:

```python
await apps.act_as(subject).agent.run(prompt=prompt)
await apps.as_app().agent.health()
```

Pass `actor="<other-app>"` to `act_as` only when acting on behalf of another app whose `mayAct` lists this app.

## Community

Ask questions and share what you're building on the [Holon Discord](https://discord.gg/jXExyBdy).
