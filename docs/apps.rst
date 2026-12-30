Calling other apps
==================

.. py:module:: holon.apps

``holon types check`` writes the module ``holon.apps``, with one typed client for each app that ``server.json``
requires. The signatures here are those of an app that requires one named ``shop``.

.. code-block:: python

   from holon.app import ToolCallError
   from holon.apps import apps


   async def buy(item: str) -> str:
       try:
           await apps.shop.order(item=item)
       except ToolCallError as error:
           return str(error)  # tea is not on sale.
       return "ordered"

Who a call is for
-----------------

.. py:data:: apps
   :type: Apps

   The clients of the apps that this one requires. A call made while the app answers a request carries that request's
   caller: the called app sees the same person, and this app as its ``caller``. That lasts until the request ends, and no
   longer than its identity, which Holon issues for five minutes. After that, a call from the same work raises unless it
   says whom it is for, with :meth:`~Apps.with_subject`.

   A call made outside any request, such as in the app's ``lifespan`` or a task started there, is the app's own, for
   nobody. That includes a thread that the request's work started without its context: ``asyncio.to_thread`` carries
   the context, and a ``threading.Thread`` may not.

   Holon says where each app is in the environment, as ``<NAME>_MCP_URL``, where ``NAME`` is the app's name in capitals
   with ``_`` for ``-``. To run an app without Holon, set it yourself, with a bearer token in ``<NAME>_MCP_TOKEN`` if the
   app wants one.

.. py:class:: Apps

   .. py:method:: with_subject() -> Apps
                  with_subject(subject, /, *, actor=None) -> Apps

      Return the same apps, called for a person who need not be there, once they have allowed it.

      With no argument, they are called by this app itself, for nobody, as calls outside a request already are. Inside a
      request, use this for an answer that is the same for everyone, and for work that goes on after the request.

      :param str subject: The ``principal.subject`` that the app read from an earlier request of theirs. Never take it
         from an argument. An empty subject, or ``None``, raises :exc:`ValueError`.
      :param str actor: Another app to make the call for, one that lets this app act for it with ``mayAct`` in its
         ``server.json``. It needs a ``subject``.

   .. automethod:: holon._client::Apps.using

.. py:function:: create_apps(bindings) -> Apps

   Make clients of apps at addresses of your own, in place of the environment's.

   :param dict bindings: For each app, its ``endpoint``, and ``http_client``, a function that makes an
      ``httpx2.AsyncClient`` to call it with, if it needs one. In a test this is the
      :attr:`~holon.testing.Connected.binding` of a connected app.

Functions
---------

.. py:method:: apps.shop.price_of(**arguments)
   :async:

   Call a function of another app, or a tool of any MCP server. It returns what the app's function returned. A tool of
   any other server returns its structured output, or MCP's whole ``CallToolResult`` if it declares none. Raises :exc:`~holon.app.ToolCallError` when the function refuses.

.. py:method:: apps.shop.price_of.prepare(**arguments) -> holon.app.ToolCall

   Build the call as data, without making it, to hand to another app that makes it later. The app's own functions can be
   prepared too, as ``apps.<own name>.<function>.prepare(...)``.

   .. code-block:: python

      digest = apps.reports.send_digest.prepare(channel="C1")
      await apps.scheduler.schedule(cron="0 17 * * 1", call=digest)

.. py:method:: apps.shop.price_of.watch(**arguments) -> holon.app.WatchStream

   Watch the answer of a function that was declared with ``app.fn.read``.

   .. code-block:: python

      async for price in apps.shop.price_of.watch(item="tea"):
          print(price["cents"])

.. currentmodule:: holon.app

.. autoexception:: ToolCallError()

.. autoclass:: ToolCall()

.. autoclass:: WatchStream()
   :members: aclose

Tasks
-----

.. currentmodule:: holon.apps

A plain call of a task starts it and waits for the result. Start it to do something else while the work goes on, and
keep its id to come back for the result:

.. code-block:: python

   from holon.app import TaskCompleted
   from holon.apps import apps
   from jobs import load_job, save_job


   async def start_export() -> None:
       job = await apps.shop.export_orders.start()
       await save_job(job.id)


   # Later, in another request or process
   async def finished_export() -> str | None:
       state = await apps.shop.export_orders.task(await load_job()).status()
       return state.value["csv"] if isinstance(state, TaskCompleted) else None

.. py:method:: apps.shop.export_orders.start(**arguments) -> holon.app.Task
   :async:

   Return once the task has started, after any question of its ``confirm``. The work goes on when this caller leaves.

.. py:method:: apps.shop.export_orders.task(id) -> holon.app.Task

   The task with an id that was kept. This makes no call.

.. currentmodule:: holon.app

.. autoclass:: Task()
   :members:

.. py:type:: TaskProgress
   :canonical: Working | TaskInputRequired | TaskCompleted[Output] | Failed | Cancelled

   What :meth:`Task.status` returns.

.. autoclass:: TaskCompleted
.. autoclass:: TaskInputRequired

Events
------

.. currentmodule:: holon.apps

.. code-block:: python

   order_placed = apps.shop.order_placed
   since = load_cursor() or await order_placed.now(store="main")
   async for event in order_placed.subscribe(store="main", since=since):
       print(event.data["item"])
       save_cursor(event.cursor)

.. py:method:: apps.shop.order_placed.now(**arguments) -> str
   :async:

   Return the cursor of the newest event, where a new subscriber starts.

.. py:method:: apps.shop.order_placed.subscribe(since, **arguments) -> holon.app.Subscription

   The events after ``since``: a cursor from ``now``, or from the last event that was dealt with.

.. currentmodule:: holon.app

.. autoclass:: Subscription()
   :members: aclose

.. autoclass:: Event()

MCP's own calls
---------------

.. currentmodule:: holon.apps

Every client also has ``tools``, ``tasks`` and ``events``, which take names as the server spells them. They work for a
server without a generated contract too. These three names win over a function with the same one, which is then called
with ``tools.call``.

.. code-block:: python

   listed = await apps.huggingface.tools.list()
   result = await apps.huggingface.tools.call(
       "hub_repo_details", {"repo_ids": ["google-bert/bert-base-uncased"]}
   )

.. py:method:: apps.shop.tools.list() -> list[mcp.Tool]
   :async:

   Return every tool that the server lists now.

.. py:method:: apps.shop.tools.call(name, arguments=None, *, input_responses=None, request_state=None)
   :async:

   Call a tool and return the whole MCP result, where the tool's function would raise for a refusal. It takes a
   :class:`~holon.app.ToolCall` in place of a name and arguments. A result that asks something carries a
   ``request_state``: call again with it and the ``input_responses``.

.. py:method:: apps.shop.tasks.start(name, arguments=None, *, input_responses=None, request_state=None)
   :async:

   ``tools.call`` for a server that may `answer with a task
   <https://github.com/modelcontextprotocol/ext-tasks/blob/main/specification/2026-07-28/tasks.md#task-creation>`__
   instead of the result.

.. py:method:: apps.shop.tasks.get(task_id)
   :async:

   Ask how a task is.

.. py:method:: apps.shop.tasks.update(task_id, input_responses)
   :async:

   Answer what a task that waits for input asked.

.. py:method:: apps.shop.tasks.cancel(task_id)
   :async:

   Ask the server to stop a task.

.. py:method:: apps.shop.events.list()
   :async:

   Return every event that the server offers.

.. py:method:: apps.shop.events.now(name, arguments=None) -> str
   :async:

   Return the cursor of an event's newest occurrence.

.. py:method:: apps.shop.events.subscribe(name, arguments=None, *, cursor=None) -> holon.app.Subscription

   Subscribe to an event after ``cursor``, or else from now.
