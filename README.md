# Holon Python SDK

[![CI](https://github.com/holon-sh/sdk-py/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/holon-sh/sdk-py/actions/workflows/ci.yml)
[![Docs](https://img.shields.io/badge/docs-holonlabs.ai-blue)](https://holonlabs.ai/docs/)
[![Reference](https://img.shields.io/badge/reference-Sphinx-blue)](https://holonlabs.ai/docs/reference/python)
[![PyPI](https://img.shields.io/pypi/v/holon-sh)](https://pypi.org/project/holon-sh/)
[![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/downloads/)
[![Apache 2.0 License](https://img.shields.io/badge/license-Apache--2.0-green)](https://github.com/holon-sh/sdk-py/blob/main/LICENSE)

Holon allows functions to be usable by both agents (e.g. Claude, ChatGPT) *and* web apps and other services.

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

That is a whole app. Holon describes each function to its callers from its name, docstring and type hints, and checks what they send against those types.

What the app needs in order to run is declared in the same place:

```python
from holon.app import App, EgressDestination, Setting

app = App(
    "com.example/shop",
    version="0.1.0",
    description="A shop",
    settings=[Setting(name="PAYMENTS_KEY", isRequired=True, isSecret=True)],
    egress=[EgressDestination(host="api.payments.example", ports=[443])],
    requires={"stock": {}},
)
```

The app reads its settings from the environment, reaches no public host but that one, and calls the app `stock`.

## Get started

```sh
uvx create-holon-app shop
cd shop
uv run holon login https://<team>.holon.tools
uv run holon dev
```

This makes an app with one function and a web page, and runs it in the cloud. `<team>.holon.tools` is your address in Holon Cloud, which is in early access: [request yours](https://holon.tools/). An app is also a standard [MCP](https://modelcontextprotocol.io) server, so you can run it yourself with `uv run python -m holon.serve server.py`.

In a project you already have, run `uv add --dev holon-types` and `uv run holon init`.

## Call it from anywhere

Holon exposes `https://<team>.holon.tools/mcp`, which any agent can use.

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

`holon check` [generates clients](https://holonlabs.ai/docs/types/) and checks every call. This works for any MCP server, not only for Holon apps.

## Run it in the cloud

`holon dev` runs your app in the cloud and gives it a URL. `holon deploy` puts it in production.

## What else a function can do

- **[Know who is calling](https://holonlabs.ai/docs/identity-and-authorization/).** Holon signs people in and tells the function which person or app called. Calls to other apps are made for the same person.
- **[Ask before it runs](https://holonlabs.ai/docs/#ask-before-running).** The person confirms, in the agent or in the browser.
- **[Keep callers up to date](https://holonlabs.ai/docs/#live-updates).** Callers can watch a read or subscribe to events instead of asking again and again.
- **[Work in the background](https://holonlabs.ai/docs/#tasks).** Callers can start a long task, leave, and come back for the result.
- **[Take and return files](https://holonlabs.ai/docs/#files).**
- **[Be tested](https://holonlabs.ai/docs/#tests)** as any person or app you name, without a server.
