# Holon Python SDK

[![CI](https://github.com/holon-sh/sdk-py/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/holon-sh/sdk-py/actions/workflows/ci.yml)
[![Docs](https://img.shields.io/badge/docs-holonlabs.ai-blue)](https://holonlabs.ai/docs/)
[![Reference](https://img.shields.io/badge/reference-Sphinx-blue)](https://holon-sh.github.io/sdk-py/)
[![PyPI](https://img.shields.io/pypi/v/holon-sh)](https://pypi.org/project/holon-sh/)
[![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/downloads/)
[![Apache 2.0 License](https://img.shields.io/badge/license-Apache--2.0-green)](https://github.com/holon-sh/sdk-py/blob/main/LICENSE)
[![Discord](https://img.shields.io/badge/Discord-join-5865F2?logo=discord&logoColor=white)](https://discord.gg/jXExyBdy)

**Write a function once. Agents and traditional apps can both call it.**

Holon turns a function into a tool that agents such as Claude and ChatGPT can use, and into a typed client for your web pages and other services. There's no separate API to write for either.

```python
# server.py
from holon.app import App, ToolError

app = App("com.example/shop", version="0.1.0", description="A shop")

prices = {"tea": 450}


@app.fn.read
def price_of(item: str) -> int:
    """Look up what an item costs, in cents."""
    if item not in prices:
        raise ToolError(f"{item} is not on sale.")
    return prices[item]


@app.fn
def order(item: str) -> None:
    """Order an item."""
    if item not in prices:
        raise ToolError(f"{item} is not on sale.")
    print(f"New order: {item}")
```

That is a whole app. Holon describes each function to its callers from its name, docstring and type hints, and checks what they send against those types. `@app.fn.read` declares a function that changes nothing. `@app.fn` declares one that can change something, so agents may ask the person before they call it.

## Get started

```sh
uvx create-holon-app shop
cd shop
uv run holon login https://<team>.holon.tools
uv run holon dev
```

This makes an app with one function and a web page, and runs it in the cloud. `<team>.holon.tools` is your address in Holon Cloud, which is in early access: [request yours](https://holon.tools/). An app is also a standard [MCP](https://modelcontextprotocol.io) server, so you can run it yourself with `uv run python -m holon.serve server.py`.

In a project you already have, run `uv add --prerelease allow holon-sh` and `uv add --dev holon-types`. `holon-types` is the `holon` command.

## Call it from anywhere

**An agent** needs only the app's address. For example, in Claude Code:

```sh
claude mcp add --transport http shop https://<team>.holon.tools/mcp/shop
```

**A web page** calls the same functions through [`holon-ui`](https://github.com/holon-sh/sdk-ui):

```ts
import { connect } from "#holon-ui";

const { app } = await connect();
const cents = await app.price_of({ item: "tea" });
```

**Another app or service** gets a typed client, in Python, TypeScript or Go:

```python
from holon.apps import apps

cents = await apps.shop.price_of(item="tea")
await apps.shop.order(item="tea")
```

Name the apps you call in `server.json`, and `holon check` [generates their clients](https://holonlabs.ai/docs/types/) and checks every call. A wrong function name or argument is a type error before anything runs. This works for any MCP server, not only for Holon apps. A service that runs outside Holon sets `SHOP_MCP_URL` to the app's address.

## Run it in the cloud

`holon dev` runs your app in the cloud and gives it a URL. Each save goes to the app that is already running, so there's no image to build and no deploy to wait for.

`holon deploy` puts it in production, at an address that stays the same. A deployed app keeps running, so a call doesn't wait for it to start.

## What else a function can do

- **[Know who is calling](https://holonlabs.ai/docs/identity-and-authorization/).** Holon signs people in and tells the function which person or app called. Calls to other apps are made for the same person.
- **[Ask before it runs](https://holonlabs.ai/docs/#ask-before-running).** The person confirms, in the agent or in the browser.
- **[Keep callers up to date](https://holonlabs.ai/docs/#live-updates).** Callers can watch a read or subscribe to events instead of asking again and again.
- **[Work in the background](https://holonlabs.ai/docs/#tasks).** Callers can start a long task, leave, and come back for the result.
- **[Take and return files](https://holonlabs.ai/docs/#files).**
- **[Be tested](https://holonlabs.ai/docs/#tests)** as any person or app you name, without a server.

## Learn more

- [Build an app](https://holonlabs.ai/docs/build-an-app/), a tutorial
- [Documentation](https://holonlabs.ai/docs/)
- [API reference](https://holon-sh.github.io/sdk-py/), with every function, option and type of this SDK
- [Discord](https://discord.gg/jXExyBdy), for questions and what you're building
