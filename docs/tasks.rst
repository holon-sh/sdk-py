Tasks
=====

.. currentmodule:: holon.app

A task is work that goes on after the call that started it, such as an export or an agent's run. Callers see a function
that returns what ``status`` completes with, and may start it and :meth:`come back <holon.apps.apps.shop.export_orders.start>`
for the result.

.. code-block:: python

   from uuid import uuid4

   from exports import Export, add_export, find_export, stop_export
   from holon.app import App, Completed, TaskState, Working, context

   app = App("com.example/shop", version="0.1.0", description="A shop")


   async def export_status(id: str) -> TaskState[Export] | None:
       row = await find_export(id, context().owner)
       if row is None:
           return None
       return Completed({"csv": row.csv}) if row.csv else Working(f"{row.done} orders")


   @app.task.write(status=export_status, cancel=stop_export, destructive=False)
   async def export_orders() -> str:
       """Export the caller's orders as CSV."""
       id = str(uuid4())
       await add_export(id, context().owner)
       return id

A task that needs a person returns :class:`InputRequired` with what it asks, and gets the answers through ``update``. A
client without MCP's tasks cannot answer. Its call ends with the ``value`` that goes with the state, or with an error
that says what the task waits for.

The work is the app's own. Neither Holon nor this package keeps a record of it, starts it again after a deploy, or ends
it, so keep what must survive in a database.

A client that knows MCP's tasks gets the id at once. For any other client the call waits for the result, as a call of a
slow function does. For work that outlasts a call, let ``status`` return the job so far as the ``value`` of
:class:`Working`: such a client then gets it at once, and asks again through a function that the app declares.

.. autodecorator:: holon.app::App.task.read(*, status, cancel=None, update=None, title=None, page=False, meta=None)

.. autodecorator:: holon.app::App.task.write(*, status, cancel=None, update=None, confirm=None, destructive=True, idempotent=None, title=None, page=False, meta=None)

.. autoclass:: holon._app.TaskFn()
   :members: start

Where a task is
---------------

.. py:type:: TaskState
   :canonical: Working | InputRequired | Completed[Output] | Failed | Cancelled

   What the ``status`` of a task returns, and what :meth:`Task.status` gives to callers.

.. autoclass:: Working
.. autoclass:: InputRequired
.. autoclass:: Completed
.. autoclass:: Failed
.. autoclass:: Cancelled
