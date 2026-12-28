from importlib.metadata import version as installed

from holon._app import _Fn, _Task
from holon.app import App
from holon.testing import waypoint

project = "Holon Python SDK"
copyright = "Holon Labs"
version = release = installed("holon-sh")

extensions = [
    "sphinx.ext.autodoc",
    "sphinx.ext.intersphinx",
    "sphinx.ext.napoleon",
    "sphinx.ext.viewcode",
]
exclude_patterns = ["_build"]
nitpicky = True
# Type variables and types that have no page.
nitpick_ignore_regex = [
    (
        "py:class",
        r"AbstractAsyncContextManager|Output|Row|holon\.[\w.]+\.(_\w+|Out|Output|Output_co|R|Row_co)|holon\._client\.Binding",
    )
]

html_theme = "furo"
html_title = f"{project} {release}"
html_baseurl = "https://holon-sh.github.io/sdk-py/"
html_favicon = "https://holonlabs.ai/favicon.ico"
html_copy_source = html_show_sphinx = False

add_module_names = False
autodoc_member_order = "bysource"
autodoc_typehints = "description"
autodoc_typehints_description_target = "documented_params"
autodoc_typehints_format = "short"
python_use_unqualified_type_names = True
napoleon_numpy_docstring = False

intersphinx_mapping = {
    "python": ("https://docs.python.org/3", None),
    "mcp": ("https://py.sdk.modelcontextprotocol.io/v2", None),
    "pydantic": ("https://pydantic.dev/docs/validation/latest", None),
}

# These are written on an app, as in ``@app.fn.read``, and so the pages name them.
App.fn, App.task = _Fn, _Task  # type: ignore[assignment]
# The pages say in words what these return, which their annotations can't.
for unclear in (_Fn.read, _Fn.write, _Task.read, _Task.write, App.event, waypoint):
    del unclear.__annotations__["return"]
