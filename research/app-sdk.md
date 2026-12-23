# App SDK study: what this branch changes in the Python SDK

This branch is one of three that hold a research prototype: a way to write Holon apps as plain functions over the MCP
SDKs. It is not ready to merge. The whole record of the study, written for someone assessing it, is in the folder
`research/app-sdk/` on the same branch (`claude/dreamy-cori-yvq3mn`) of `holon-sh/sdk-ts`: the intent, the interface,
the history, what was checked, what is open, and every reviewer report. Start with its `README.md`.

## What changed here

| File | Change |
|---|---|
| `holon/app.py` | New. `read`, `write` and `destructive` decorators, `define_app`, `add_functions`, `Context` and `ToolError`, over the Python MCP SDK's `MCPServer`. |
| `holon/testing.py` | New. `connect(server, principal=...)`, a test client that calls an app the way Holon does. |
| `holon/serve.py` | Finds the page of an app that carries it, and can serve in-process for tests. |
| `tests/test_app.py` | New. Eight tests, one per contract the layer makes. |

## The interface in one example

```python
@destructive(authorize=owns, confirm=lambda id: f"Remove order {id}? This cannot be undone.")
def remove(id: Annotated[str, Field(description="The order's id.")]) -> Removed:
    """Remove an order."""
    if not orders.remove(id):
        raise ToolError(f"There is no order {id}.")
    return {"removed": id}


server = define_app("com.example/orders", version="0.1.0", description="The orders app", functions=[greet, remove])
```

Each function is one MCP SDK tool. Its description is its docstring, its schemas come from its annotations, and its
result is reduced to the type it declares before it is sent. `authorize` runs before `confirm`, which runs before the
function.

## What was run

`pytest` passes 55 of 55 with the repository's `.venv/bin` on `PATH`; `ruff check`, `ruff format` and
`mypy --strict -p holon` are clean. The example app in the sdk-ts folder passes its test, `holon types generate` and
`holon check`.

## What review found, and what is still open

An independent reviewer broke the first version of this layer in eleven ways. The serious ones are fixed and tested:
undeclared members reaching callers, an accepted confirm usable through another calling app, a function's own lookups
running before `authorize`, and declarations lost under a decorator. The fixes have not been reviewed.

Not supported: an accept with no content, as a TypeScript client sends it, since the Python MCP SDK takes an accept
with its content. Still open: `authorize=None, confirm=""` runs
with no check; the layer's own confirm key appears in two error messages; a plain `MCPServer` given `add_functions`
binds a confirm only to what its own settings bind; and the layer registers tools through a private attribute of the
MCP SDK, which has to go: the layer should use only what the SDK offers publicly. The report is `reviews/09-round-2-v3.1-python.md` in the sdk-ts folder, and each finding's status is in that
folder's `STATUS.md`.
