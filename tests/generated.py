import json
import subprocess
import sys
from itertools import count
from types import ModuleType

numbers = count()


def generate(name, tools):
    """The module flong writes for a server's ``tools``."""
    request = {"target": "python", "name": name, "tools": tools}
    answered = subprocess.run(
        ["flong", "run"],
        input=json.dumps({"generate": request}),
        capture_output=True,
        text=True,
        check=True,
    )
    return json.loads(answered.stdout)["__init__.py"]


def generated(*tools):
    """The class of the module flong writes for ``tools``."""
    module = ModuleType(f"generated_{next(numbers)}")
    sys.modules[module.__name__] = module
    exec(generate("generated", tools), module.__dict__)  # noqa: S102
    return module.Generated
