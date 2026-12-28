Events
======

.. currentmodule:: holon.app

.. code-block:: python

   from typing_extensions import TypedDict

   from db import newest_order_id, orders_after
   from holon.app import App

   app = App("com.example/shop", version="0.1.0", description="A shop")


   class Order(TypedDict):
       id: int
       item: str


   @app.event(now=newest_order_id)
   async def order_placed(store: str, since: str | None = None) -> list[Order]:
       """Orders placed in a store, oldest first."""
       return await orders_after(store, since)

Another app then :meth:`subscribes <holon.apps.apps.shop.order_placed.subscribe>` to it.

.. autodecorator:: holon.app::App.event(*, now)
