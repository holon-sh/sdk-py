Testing
=======

.. automodule:: holon.testing
   :no-members:

.. currentmodule:: holon.testing

.. autofunction:: connect(app, *, principal=None, caller=None)

.. autoclass:: Connected()
   :members:
   :exclude-members: call

   .. py:method:: call(fn, /, *args, **kwargs)
      :async:

      Call one of the app's functions over MCP, or run one of its tasks to its end. It takes the function itself with
      its own arguments, and returns what the function returned, as it reads back from what was sent. Raises
      :exc:`~holon.app.ToolCallError` when the function refuses.

.. autoclass:: Who()
   :members:
   :undoc-members:

.. autofunction:: accept

.. autofunction:: decline

.. autofunction:: waypoint
