import json
import subprocess
import sys
from itertools import count
from types import ModuleType

from mcp import Client
from mcp.types import LATEST_PROTOCOL_VERSION, PaginatedRequestParams

from holon._client import App, Apps
from holon._events import EventsListRequest, EventsPage
from holon._generated import RESERVED, methods
from holon.testing import connect

numbers = count()


def generate(name, tools):
    """The files that the CLI has flong write for a server's ``tools``, by name."""
    request = {
        "target": "python",
        "name": name,
        "tools": tools,
        "reserved": RESERVED,
        "structured": True,
        "fileModule": "holon.app",
    }
    answered = subprocess.run(
        ["flong", "run"],
        input=json.dumps({"generate": request}),
        capture_output=True,
        text=True,
        check=True,
    )
    return json.loads(answered.stdout)


async def contract(app):
    """The app's tools and events as the CLI reads them from ``tools/list`` and ``events/list``."""
    async with connect(app) as client:
        listed = await client.tools.list()
    tools = []
    for each in listed:
        tool = each.model_dump(by_alias=True, exclude_none=True)
        told = tool.pop("_meta")["sh.holon/fn"]
        marks = {key: told[key] for key in ("output", "task") if key in told}
        if tool["annotations"]["readOnlyHint"]:
            marks["effect"] = "read"
        tool["annotations"]["sh.holon/fn"] = marks
        tools.append(tool)
    events = []
    if app._events:
        async with Client(app.server, mode=LATEST_PROTOCOL_VERSION) as client:
            page = await client.session.send_request(
                EventsListRequest(params=PaginatedRequestParams()), EventsPage
            )
            events = [
                event.model_dump(by_alias=True, exclude_none=True)
                for event in page.events
            ]
    return {"tools": tools, "events": events}


def generated(*tools):
    """The class of the module flong writes for ``tools``."""
    module = ModuleType(f"generated_{next(numbers)}")
    sys.modules[module.__name__] = module
    exec(generate("generated", tools)["__init__.py"], module.__dict__)  # noqa: S102
    return module.Generated


def named(events):
    """``events`` by the method that flong names after each, as the CLI passes them."""
    if not events:
        return None
    asked = [{"name": e["name"], "inputSchema": {"type": "object"}} for e in events]
    names = methods(generated(*asked))
    return {names[each["name"]]: each for each in events}


def index(link, servers):
    """The apps that ``holon.apps`` declares for the tools and events of ``servers``, by name."""
    made = {}
    for name, spec in servers.items():
        spec = spec if isinstance(spec, dict) else {"tools": spec}
        tools, events = spec["tools"], spec.get("events", ())
        listed = generated(*tools) if tools else None
        client = type("Client", (App, listed), {}) if listed else App
        annotations = {tool["name"]: tool.get("annotations", {}) for tool in tools}
        made[name] = client, listed, annotations, named(events)

    class Index(Apps):
        def __init__(self, link):
            super().__init__(link)
            for name, (client, listed, annotations, events) in made.items():
                held = client(link, name, listed, annotations, events)
                setattr(self, name.replace("-", "_"), held)

        def act_as(self, subject, *, actor=None):
            return Index(self._link.act_as(subject, actor))

        def as_app(self):
            return Index(self._link.as_app())

    return Index(link)
