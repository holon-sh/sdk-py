The caller
==========

.. currentmodule:: holon.app

.. code-block:: python

   from holon.app import App, ToolError, context

   app = App("com.example/shop", version="0.1.0", description="A shop")


   @app.fn.read
   def greet() -> str:
       """Greet the caller by name."""
       principal = context().principal
       if principal is None:
           raise ToolError("Sign in first.")
       return f"Hello, {principal.claims.get('name', 'you')}!"

.. autofunction:: context

.. autoclass:: RequestContext()
   :members: owner

.. autoclass:: Principal()

.. autoclass:: Caller()
   :members: identifier

.. autoclass:: IdentityClaims()
   :members:
   :undoc-members:

.. autoclass:: AddressClaims()
   :members:
   :undoc-members:
