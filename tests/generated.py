import json
import subprocess
import sys
from itertools import count
from types import ModuleType

from mcp import Client
from mcp.types import LATEST_PROTOCOL_VERSION, PaginatedRequestParams

from holon._events import EVENTS, EventsListRequest, EventsPage
from holon._generated import RESERVED
from holon.client import App, Apps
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
        "fileModule": "holon.ext.files",
    }
    answered = subprocess.run(
        ["flong", "run"],
        input=json.dumps({"generate": request}),
        capture_output=True,
        text=True,
        check=True,
    )
    return json.loads(answered.stdout)


async def listed_events(app):
    async with Client(app.server, mode=LATEST_PROTOCOL_VERSION) as client:
        asked = EventsListRequest(params=PaginatedRequestParams())
        return (await client.session.send_request(asked, EventsPage)).events


async def contract(app):
    """The app's tools as the CLI writes them, with what ``app.fn`` says of each beside its annotations."""
    async with connect(app) as client:
        listed = await client.tools.list()
    offers = EVENTS in app.server.extensions
    events = {each.name for each in await listed_events(app)} if offers else ()
    tools = []
    for each in listed:
        tool = each.model_dump(by_alias=True, exclude_none=True)
        told = tool.pop("_meta")["sh.holon/fn"]
        if told["effect"] == "read" or "task" in told:
            marks = {key: told[key] for key in ("effect", "task") if key in told}
            marks |= {"now": True} if each.name in events else {}
            tool["annotations"]["sh.holon/fn"] = marks
        tools.append(tool)
    return tools


def generated(*tools):
    """The class of the module flong writes for ``tools``."""
    module = ModuleType(f"generated_{next(numbers)}")
    sys.modules[module.__name__] = module
    exec(generate("generated", tools)["__init__.py"], module.__dict__)  # noqa: S102
    return module.Generated


def index(link, servers):
    """The apps that holon.apps declares for the tools of ``servers``, by name."""
    made = {}
    for name, tools in servers.items():
        listed = generated(*tools)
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
