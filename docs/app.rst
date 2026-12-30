Apps and functions
==================

.. automodule:: holon.app
   :no-members:

.. currentmodule:: holon.app

The app
-------

.. autoclass:: App
   :members: changed, server

.. autoclass:: Setting

.. autoclass:: Requirement

Functions
---------

Each declared function is a tool that agents, pages and other apps call. Its name is the tool's name, and its docstring
is what a model reads to choose it. Callers pass its parameters by name, so each needs a type, and so does what it
returns. Limit what a parameter takes with pydantic's :func:`~pydantic.Field`, as in
``Annotated[str, Field(max_length=80)]``. A parameter whose type is the MCP SDK's
:class:`~mcp.server.mcpserver.Context` is filled in, and callers do not see it.

A function that is not ``async`` runs in a thread of its own when a caller calls it, so it may block. The app's own code
can call a declared function like any other, in the thread it is in, unless the function has a ``confirm``.

.. autodecorator:: holon.app::App.fn.read(*, title=None, page=False, meta=None)

.. autodecorator:: holon.app::App.fn.write(*, confirm=None, destructive=True, idempotent=None, title=None, page=False, meta=None)

.. autofunction:: ask

.. autoclass:: Question

.. py:exception:: ToolError(message)

   Raise it for what a caller should read, such as ``ToolError("tea is not on sale.")``. The message of any other
   exception stays in the app's logs, and the caller gets a reference to look it up by.

Bindings
--------

An app that hands out resources, such as databases, declares a function named ``bind``. It returns the environment
variables under ``env``, named in its return type, and the destinations that the bound app may reach under ``egress``.

.. autoclass:: EgressDestination
