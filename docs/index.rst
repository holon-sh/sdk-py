Holon Python SDK
================

Every function, option and type of `holon-sh <https://pypi.org/project/holon-sh/>`_. To build your first app, start with
the `guide <https://holonlabs.ai/docs/>`_, and come here for the details.

.. code-block:: sh

   uv add --prerelease allow holon-sh

.. currentmodule:: holon.app

.. list-table::
   :header-rows: 1

   * - To
     - Use
   * - Make an app
     - :class:`App`
   * - Declare a function that callers wait for
     - :deco:`app.fn.read <App.fn.read>`, :deco:`app.fn.write <App.fn.write>`
   * - Declare work that outlives a request
     - :deco:`app.task.write <App.task.write>`
   * - Tell subscribers what happened
     - :deco:`app.event <App.event>`
   * - Say that something changed, to those who watch
     - :meth:`App.changed`
   * - Ask before a function runs
     - :func:`ask`
   * - Know who is calling
     - :func:`context`
   * - Tell the caller what went wrong
     - :exc:`ToolError`
   * - Take or return a file
     - :class:`File`
   * - Call another app, or watch it
     - :data:`holon.apps.apps`
   * - Handle a call that was refused
     - :exc:`ToolCallError`
   * - Call an app's functions in a test
     - :func:`holon.testing.connect`
   * - Run an app without Holon
     - :mod:`holon.serve`

There are references for `TypeScript <https://holon-sh.github.io/sdk-ts/>`_,
`pages <https://holon-sh.github.io/sdk-ui/>`_ and `Go <https://pkg.go.dev/github.com/holon-sh/sdk-go>`_ too.

.. toctree::
   :hidden:

   app
   tasks
   events
   caller
   files
   apps
   testing
   serve

.. toctree::
   :hidden:
   :caption: Elsewhere

   Docs <https://holonlabs.ai/docs/>
   GitHub <https://github.com/holon-sh/sdk-py>
   PyPI <https://pypi.org/project/holon-sh/>
