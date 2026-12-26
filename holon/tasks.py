"""Work that goes on without its caller: what the app that does it declares, and what other apps call it with."""

from __future__ import annotations

import typing
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass
from typing import Any, Concatenate, Generic, TypeAlias, TypeVar, get_args

from holon._errors import TaskCancelled
from holon._tasks import STARTED, TASKS, CreateTaskResult
from holon.client import Arguments, Output, Output_co, TaskMark, _Remote, _Tasks
from holon.context import RequestContext
from holon.files._client import FILES

__all__ = [
    "Cancelled",
    "Completed",
    "Failed",
    "Task",
    "TaskCancelled",
    "Working",
    "start",
    "task",
]


@dataclass(frozen=True)
class Working:
    """The task is still running. ``message`` says how far it is."""

    message: str | None = None


@dataclass(frozen=True)
class Completed(Generic[Output_co]):
    """The task has finished, and ``value`` is what its callers get."""

    value: Output_co


@dataclass(frozen=True)
class Failed:
    """The task has ended without a value. Its callers get ``message``, as from a function that raises ``ToolError``."""

    message: str


@dataclass(frozen=True)
class Cancelled:
    """The task was cancelled."""


_State: TypeAlias = Working | Completed[Any] | Failed | Cancelled | None
_Get: TypeAlias = Callable[[RequestContext, str], _State | Awaitable[_State]]
_Cancel: TypeAlias = Callable[[RequestContext, str], Awaitable[None] | None]
_Starts = TypeVar("_Starts", bound=Callable[..., str | Awaitable[str]])


def _values(states: Any) -> list[Any]:
    """The type in each ``Completed[...]`` of what ``get`` returns, also inside ``type`` aliases."""
    states = getattr(states, "__value__", states)
    if typing.get_origin(states) is Completed:
        return [*get_args(states)]
    return [value for part in get_args(states) for value in _values(part)]


def task(*, get: _Get, cancel: _Cancel | None = None) -> Callable[[_Starts], _Starts]:
    """Declare that a function of ``app.fn`` starts work, and returns an id for it that nobody can guess::

        @task(get=export_state, cancel=cancel_export)
        @app.fn.write(destructive=False)
        async def export_orders(store: str) -> str: ...

    The app does that work and keeps its state itself. ``get`` takes the ``Context`` and an id, and returns
    how that work is, or ``None`` when this caller has no such task. ``cancel`` takes the same, and stops
    the work. What callers get of the function is the value of the completed task, whose type the return
    type of ``get`` names, as in ``Working | Completed[Export] | Failed | None``. ``get`` runs as a read
    function, and ``cancel`` as one that may destroy something.
    """
    values = _values(typing.get_type_hints(get, include_extras=True).get("return"))
    if not values:
        raise TypeError("task: get needs a return type with Completed[...] in it.")

    def decorate(function: _Starts) -> _Starts:
        name = function.__name__
        tool = getattr(function, "__holon__", None)
        inner = getattr(function, "__wrapped__", None)
        if tool is None or hasattr(inner, "__holon__"):
            raise TypeError(f"{name}: put task right above app.fn, which declares it.")
        if typing.get_type_hints(function)["return"] is not str:
            raise TypeError(f"{name}: with task, return the id, an unguessable str.")
        declared = tool.fn_metadata
        output = declared.gives(function, typing.Union[tuple(values)])  # noqa: UP007
        declared.get, declared.cancel = get, cancel
        tool.meta["sh.holon/fn"] |= {"output": output, "task": True}
        return function

    return decorate


class Task(Generic[Output]):
    """A task that another app's function started, from :func:`start`.

    The work goes on without this object. ``id`` is safe to store, and with the function it makes the same
    task again, which asks nothing: ``Task(apps.reports.export_orders, id)``.

    ``result`` and ``status`` raise :class:`ToolCallError` for a task that failed, :class:`TaskCancelled`
    for one that was cancelled, and ``MCPError`` for one that the app does not know.
    """

    def __init__(
        self,
        function: Callable[Concatenate[TaskMark, ...], Coroutine[Any, Any, Output]],
        id: str,
        /,
    ) -> None:
        self.id = id
        self._remote, _ = _Remote.of("Task", None, function)

    async def result(self) -> Output:
        """Wait for the task to end, and return what it came to. Cancelling this ends only the wait."""
        remote = self._remote
        return await remote.decode(await remote.peer.finished(remote.name, self.id))

    async def status(self) -> Completed[Output] | Working:
        """Ask once how the task is."""
        peer = self._remote.peer
        task = await _Tasks(peer).get(self.id)
        if result := peer.ended(self._remote.name, task):
            return Completed(await self._remote.decode(result))
        return Working(task.status_message)

    async def cancel(self) -> None:
        """Ask the app to stop the work. It may end otherwise all the same."""
        await _Tasks(self._remote.peer).cancel(self.id)


async def start(
    function: Callable[Concatenate[TaskMark, Arguments], Coroutine[Any, Any, Output]],
    /,
    *args: Arguments.args,
    **arguments: Arguments.kwargs,
) -> Task[Output]:
    """Call another app's function, declared with ``task``, and return without waiting for the task to end.

    The work goes on if this app or its caller goes away::

        run = await start(apps.reports.export_orders, store="sf")
        report = await run.result()

    Raises:
        ToolCallError: The function refused, or asks its caller something first. Answer it with
            ``apps.using(elicit=...)``.
    """
    remote, sent = _Remote.of("start", "task", function, *args, **arguments)
    peer, name = remote.peer, remote.name
    started = await peer.call(name, sent, [FILES, TASKS], STARTED)
    if isinstance(started, CreateTaskResult):
        return Task(function, started.task_id)
    peer.succeeded(name, started)
    raise RuntimeError(f"{remote.label} ran, but not as a task.")
