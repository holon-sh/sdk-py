Files
=====

.. currentmodule:: holon.app

.. code-block:: python

   from typing import Annotated

   from holon.app import Accept, App, File, MaxSize

   app = App("com.example/shop", version="0.1.0", description="A shop")

   Photo = Annotated[File, Accept("image/*"), MaxSize(5_000_000)]


   @app.fn.read
   async def anonymous(photo: Photo) -> File:
       """Return a photo without its name."""
       return File(await photo.read(), name="photo", mime_type=photo.mime_type)

A function that takes a file is ``async``, because reading one is awaited.

.. autoclass:: File
   :members: read, stream, save

.. autoclass:: Accept

.. autoclass:: MaxSize

.. autofunction:: downloads
