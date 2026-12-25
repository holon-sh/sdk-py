import json
import re
import subprocess
import sys
from itertools import count
from types import ModuleType

from holon.client import App, Apps

numbers = count()


def generate(name, tools, omitted=()):
    """The module flong writes for a server's ``tools``, without the ``omitted`` methods."""
    request = {"target": "python", "name": name, "tools": tools}
    answered = subprocess.run(
        ["flong", "run"],
        input=json.dumps({"generate": request}),
        capture_output=True,
        text=True,
        check=True,
    )
    module = json.loads(answered.stdout)["__init__.py"]
    for method in omitted:
        module, removed = re.subn(
            rf"\n    async def {method}\(.*?(?=\n\n|\Z)", "", module, flags=re.DOTALL
        )
        assert removed == 1, method
    return module


def generated(*tools, omitted=()):
    """The class of the module flong writes for ``tools``."""
    module = ModuleType(f"generated_{next(numbers)}")
    sys.modules[module.__name__] = module
    exec(generate("generated", tools, omitted), module.__dict__)  # noqa: S102
    return module.Generated


def index(link, servers, omitted=()):
    """The apps that holon.apps declares for the tools of ``servers``, by name."""
    made = {}
    for name, tools in servers.items():
        listed = generated(*tools, omitted=omitted)
        client = type("Client", (App, listed), {})
        annotations = {tool["name"]: tool.get("annotations", {}) for tool in tools}
        made[name] = client, listed, annotations

    class Index(Apps):
        def __init__(self, link):
            super().__init__(link)
            for name, (client, listed, annotations) in made.items():
                held = client(link, name, listed, annotations)
                setattr(self, name.replace("-", "_"), held)

        def act_as(self, subject, *, actor=None):
            return Index(self._link.act_as(subject, actor))

        def as_app(self):
            return Index(self._link.as_app())

    return Index(link)
