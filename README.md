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

A plain call is held until the function returns, and ends when its caller leaves. A function declared with `task=True` can also be started as a task, which goes on by itself:

```python
@app.fn.write(destructive=False, idempotent=True, task=True)
async def export_orders(store: str) -> Export:
    """Export a store's orders to a file."""
    return await write_file(await db.all_orders(store))
```

```python
from holon.client import Done, Working, start, task

run = await start(apps.reports.export_orders, store="sf")
await db.exports.insert(store="sf", task_id=run.id)
report = await run.result()

run = task(apps.reports.export_orders, row.task_id)  # later, from the stored id
match await run.status():
    case Done(value=report):
        show(report["url"])
    case Working(message=message):
        show_progress(message)
await run.cancel()
```

Holon keeps the task, so a start is refused with `NotATask` where no Holon is in front of the app, as under `python -m holon.serve` alone. A task runs once and is never run again. `cancel` raises `asyncio.CancelledError` in the function, which can clean up in `finally` before the task ends. `result` and `status` raise what else became of it: `ToolCallError` when the function failed, `TaskCancelled`, `TaskInterrupted` when a crash or a deploy cut it, `TaskTimedOut`, `TaskLimitError`, or `TaskGone` when its id is unknown or has expired.

### Watching a read

Every `app.fn.read` can be watched. `watch` gives its answer at once, and again each time the answer changes:

```python
from holon.client import watch

async for orders in watch(apps.shop.orders, store="sf"):
    render(orders)
```

It reads again when a function that writes has run in that app, and at least once a minute. For a change that no function of the app made, such as a payment provider's webhook, the app calls `await app.changed()`.

### Subscribing to events

A read with `now` is an event source. It returns the rows after `since`, oldest first, and `now` returns the `id` of the newest one:

```python
from holon.app import Cursor

@app.fn.read(now=lambda store: db.newest_order_id(store))
async def order_placed(store: str, since: Cursor | None = None) -> list[Order]:
    """Orders placed in a store, oldest first."""
    return await db.orders_after(store, since, limit=100)
```

Another app subscribes to the rows, from now or from the cursor it stored:

```python
from holon.client import subscribe

placed = await subscribe(apps.as_app().shop.order_placed, store="sf", since=await saved.get())
await saved.set(placed.cursor)
async for event in placed:
    await reserve_stock(event.data)
    await saved.set(placed.cursor)
```

A subscription reconnects by itself. `apps.shop.events.subscribe("order_placed", {"store": "sf"}, cursor=...)` does the same by name.

## Acting on behalf of a user or the app

Environment-bound apps (`apps.<name>`) inherit the caller of the active MCP request automatically (valid for up to 5 minutes per request). To call another app on behalf of a specific user (RFC 8693) or as this application itself with no user principal, including from background tasks or after a request ends, say so on the set of apps:

```python
await apps.act_as(subject).agent.run(prompt=prompt)
await apps.as_app().agent.health()
```

Pass `actor="<other-app>"` to `act_as` only when acting on behalf of another app whose `mayAct` lists this app.

## Community

Ask questions and share what you're building on the [Holon Discord](https://discord.gg/jXExyBdy).
