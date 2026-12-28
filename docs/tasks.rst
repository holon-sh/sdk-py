Tasks
=====

.. currentmodule:: holon.app

A task is work that goes on after the call that started it, such as an export or an agent's run. Wrap the function that
starts the work in ``app.task``. It returns the job at once, and ``get`` finds that job again:

.. code-block:: python

   from pydantic import BaseModel

   from holon.app import App, Cancelled, Completed, InputRequired, TaskId, TaskState
   from runs import find_run, save_run

   app = App("com.example/shop", version="0.1.0", description="A shop")


   class Run(BaseModel):
       run_id: TaskId
       workflow: str
       state: TaskState
       shipped: bool = False


   @app.fn.read
   async def get_run(run_id: TaskId) -> Run | None:
       """Look at a run."""
       return await find_run(run_id)


   @app.task(get=get_run)
   @app.fn.write
   async def run_workflow(workflow: str) -> Run:
       """Run a workflow once a person approves it."""
       run = Run(run_id=TaskId.new(), workflow=workflow, state=InputRequired("Ship it?"))
       await save_run(run)
       return run


   @run_workflow.update
   async def answer_run(run: Run, ship: bool) -> None:
       """Answer a run that waits."""
       run.shipped, run.state = ship, Completed()
       await save_run(run)


   @run_workflow.cancel
   async def cancel_run(run: Run) -> None:
       """Cancel a run."""
       run.state = Cancelled()
       await save_run(run)

A client that knows MCP's tasks starts ``run_workflow``, and the SDK answers its ``tasks/get`` with ``get_run``, its
``tasks/update`` with ``answer_run`` and its ``tasks/cancel`` with ``cancel_run``. Any other client gets the job, and
calls the same functions by their names.

The work is the app's own. Neither Holon nor this package keeps a record of it, starts it again after a deploy, or ends
it, so keep what must survive in a database. Two calls may change a job at once: save only where its ``state`` is still
the one that the function got.

A task belongs to the caller that started it. For a job that several people share, declare ordinary functions.

.. autodecorator:: holon.app::App.task(*, get)

.. autoclass:: holon._app.TaskFn()
   :members: update, cancel, result

.. autoclass:: TaskId()
   :members: new

Where a job is
--------------

.. py:type:: TaskState
   :canonical: Working | InputRequired | Completed | Failed | Cancelled

   The ``state`` of a job.

.. autoclass:: Working
.. autoclass:: InputRequired
.. autoclass:: Completed
.. autoclass:: Failed
.. autoclass:: Cancelled
