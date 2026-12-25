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

await apps.huggingface.tools.hub_repo_search(query="llama")

await apps.huggingface.tools.hub_repo_search(limit="3")
# error: Argument "limit" to "hub_repo_search" of "Huggingface" has incompatible type "str"; expected "float"  [arg-type]

await apps.huggingface.tools.hub_repo_details()
# error: Missing named argument "repo_ids" for "hub_repo_details" of "Huggingface"  [call-arg]

await apps.huggingface.tools.hub_search(query="llama")
# error: "Huggingface" has no attribute "hub_search"; maybe "hub_repo_search"?  [attr-defined]
```

## Acting on behalf of a user or the app

Environment-bound clients (`apps.<name>`) inherit the caller of the active MCP request automatically (valid for up to 5 minutes per request). To call another app on behalf of a specific user (RFC 8693) or as this application itself with no user principal, including from background tasks or after a request ends, narrow the client view:

```python
await apps.agent.act_as(subject).tools.run(prompt=prompt)
await apps.agent.as_app().tools.health()
```

Pass `actor="<other-app>"` to `act_as` only when acting on behalf of another app whose `mayAct` lists this app.

## The caller

A function's `Context` tells it who called:

```python
from holon.app import App, Context

app = App()


@app.fn.read
def greet(ctx: Context) -> str:
    """Greet the caller."""
    return f"Hello, {ctx.principal.subject if ctx.principal else 'guest'}!"
```

`ctx.principal` is the signed-in user, or `None` when there is none. Outside a function, such as in a resource, `get_context()` from `holon.context` returns the same context.

## A page in MCP Apps hosts

An MCP Apps host can show your app's page next to a function's result. Give the app the page that [`holon-ui`](https://github.com/holon-sh/sdk-ui#building-the-page) built, and `page=True` to the functions that should open it:

```python
from pathlib import Path

app = App(page=Path(__file__).parent / "dist")


@app.fn.read(page=True)
def list_orders() -> list[Order]:
    """List the orders."""
    return orders
```

With `meta={"ui": {"visibility": ["app"]}}` as well, hosts keep the function from their model and leave it to the page. Other clients can still call it.

## Community

Ask questions and share what you're building on the [Holon Discord](https://discord.gg/jXExyBdy).
