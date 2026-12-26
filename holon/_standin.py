"""Stands in for Holon in a test: keeps an app's tasks and serves its events, which an app alone cannot."""

from __future__ import annotations

import asyncio
import base64
import json
from collections.abc import AsyncIterator, Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

from mcp.server.subscriptions import SUBSCRIPTION_ID_META_KEY
from mcp.types import INTERNAL_ERROR, INVALID_PARAMS
from starlette.datastructures import MutableHeaders
from starlette.requests import Request
from starlette.responses import JSONResponse, Response, StreamingResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from holon._errors import FAILED
from holon._events import STREAM
from holon._serving import BEGAN, NOW, RUN
from holon._started import NOT_A_TASK, TASK
from holon.serve import _admit

_POLL = 0.02
_START = "start"
"""The cursor of a subscriber to a source without rows."""
_FORBIDDEN = -32024

_Object = dict[str, Any]


def context_of(principal: Mapping[str, Any]) -> str:
    """The header that tells an app of a principal."""
    payload = json.dumps({"principal": principal}).encode()
    encoded = base64.urlsafe_b64encode(payload).rstrip(b"=")
    return f"e30.{encoded.decode()}.test"


def _now() -> str:
    return datetime.now(UTC).isoformat()


@dataclass
class _Kept:
    began: str
    running: asyncio.Task[_Object]
    cancelled: bool = False


class StandIn:
    """Serves ``app`` as Holon does, and leaves to it every request that Holon only passes on."""

    def __init__(self, app: ASGIApp) -> None:
        self._app = app
        self._kept: dict[tuple[str | None, str], _Kept] = {}

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope["method"] != "POST":
            await self._app(scope, receive, send)
            return
        body = await Request(scope, receive).body()
        headers = MutableHeaders(scope=scope)
        if subject := headers.get("x-holon-subject"):
            principal = {"iss": "https://issuer.test", "sub": subject}
            headers["x-holon-context"] = context_of(principal)
        asked = json.loads(body)
        answer = await self._answer(asked, scope, receive)
        if answer is None:
            await self._app(scope, _sending(body, receive), send)
            return
        if isinstance(answer, dict):
            answer = JSONResponse({"jsonrpc": "2.0", "id": asked["id"], **answer})
        await answer(scope, receive, send)

    def close(self) -> None:
        """Stop the tasks that still run."""
        for kept in self._kept.values():
            kept.running.cancel()

    async def _answer(
        self, asked: _Object, scope: Scope, receive: Receive
    ) -> _Object | Response | None:
        method, params = asked.get("method"), asked.get("params") or {}
        name, meta = params.get("name"), params.get("_meta") or {}
        if method == "tools/call" and TASK in meta:
            if name not in await self._marked("task", scope, meta):
                refused = {"code": INVALID_PARAMS, "message": f"{name} is not a task"}
                return {"error": {**refused, "data": {"reason": NOT_A_TASK}}}
            del meta[TASK]
            return await self._start(scope, params, receive)
        if method in ("tasks/get", "tasks/cancel"):
            run = params["taskId"]
            if (kept := self._kept.get((_person(scope), run))) is None:
                gone = {"code": INVALID_PARAMS, "message": "Task not found"}
                return {"error": gone}
            if method == "tasks/get":
                return {"result": {**_state(run, kept), "resultType": "complete"}}
            kept.cancelled = True
            await self._ask(scope, method, params)
            return {"result": {"resultType": "complete"}}
        if method == STREAM and name in await self._marked("now", scope, meta):
            return await self._subscribe(scope, asked["id"], params)
        return None

    async def _marked(self, mark: str, scope: Scope, meta: _Object) -> list[str]:
        listed = await self._ask(scope, "tools/list", {"_meta": meta})
        return [
            tool["name"]
            for tool in listed.get("result", {}).get("tools", [])
            if tool.get("_meta", {}).get("sh.holon/fn", {}).get(mark)
        ]

    async def _start(self, scope: Scope, params: _Object, receive: Receive) -> _Object:
        run, began, left = uuid4().hex, asyncio.Event(), asyncio.Event()
        marks = {**params["_meta"], RUN: run, "progressToken": run}

        def noticed(notice: _Object) -> None:
            if (notice["params"].get("_meta") or {}).get(BEGAN):
                began.set()

        asking = self._ask(
            scope, "tools/call", {**params, "_meta": marks}, left, noticed
        )
        running = asyncio.create_task(asking)
        waits = [asyncio.create_task(wait) for wait in (began.wait(), _gone(receive))]
        await asyncio.wait([running, *waits], return_when=asyncio.FIRST_COMPLETED)
        for wait in waits:
            wait.cancel()
        if not began.is_set():
            left.set()
            return await running
        kept = self._kept[_person(scope), run] = _Kept(_now(), running)
        return {"result": {**_state(run, kept), "resultType": "task"}}

    async def _subscribe(
        self, scope: Scope, request: object, params: _Object
    ) -> _Object | Response:
        name = params["name"]

        async def read(since: str, **marks: object) -> tuple[_Object, _Object | None]:
            arguments = params.get("arguments") or {}
            if since != _START:
                arguments = {**arguments, "since": since}
            meta = {**params["_meta"], **marks}
            call = {"name": name, "arguments": arguments, "_meta": meta}
            answer = await self._ask(scope, "tools/call", call)
            return answer.get("result", {}), _refusal(answer)

        cursor = params.get("cursor")
        if not cursor:
            now, refused = await read(_START, **{NOW: True})
            if refused:
                return {"error": refused}
            cursor = now["_meta"][NOW].get("position") or _START

        def told(event: str, **fields: object) -> str:
            sent = {
                "jsonrpc": "2.0",
                "method": f"notifications/events/{event}",
                "params": {**fields, "_meta": {SUBSCRIPTION_ID_META_KEY: request}},
            }
            return f"data: {json.dumps(sent)}\n\n"

        async def events() -> AsyncIterator[str]:
            since: str = cursor
            yield told("active", cursor=since, truncated=False, heartbeatMs=3_600_000)
            while True:
                page, refused = await read(since)
                if refused and refused["code"] != INTERNAL_ERROR:
                    yield told("terminated", error=refused)
                    return
                for rows in (page.get("structuredContent") or {}).values():
                    for row in rows if isinstance(rows, list) else []:
                        since = str(row["id"])
                        at = {"eventId": since, "timestamp": _now(), "cursor": since}
                        yield told("event", name=name, data=row, **at)
                await asyncio.sleep(_POLL)

        return StreamingResponse(events(), media_type="text/event-stream")

    async def _ask(
        self,
        scope: Scope,
        method: str,
        params: _Object,
        left: asyncio.Event | None = None,
        noticed: Callable[[_Object], None] = lambda notice: None,
    ) -> _Object:
        """Ask the app itself, as the sender of the request in ``scope``, until ``left``."""
        asked = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
        body, rest = json.dumps(asked).encode(), b""
        scope = {**scope, "headers": list(scope["headers"])}
        headers = MutableHeaders(scope=scope)
        headers["content-length"], headers["mcp-method"] = str(len(body)), method
        if method == "tools/list":
            del headers["mcp-name"]
        answer: _Object = {
            "error": {
                "code": INTERNAL_ERROR,
                "message": "The app went away",
                "data": {"reason": "interrupted"},
            }
        }

        async def leaving() -> Message:
            await (left or asyncio.Event()).wait()
            return {"type": "http.disconnect"}

        async def send(part: Message) -> None:
            nonlocal rest, answer
            *lines, rest = (rest + part.get("body", b"")).split(b"\n")
            for line in lines if part.get("more_body") else [*lines, rest]:
                if line.startswith((b"data:", b"{")):
                    message = json.loads(line.removeprefix(b"data:"))
                    if "method" in message:
                        noticed(message)
                    else:
                        answer = message

        await self._app(scope, _sending(body, leaving), send)
        return {key: answer[key] for key in ("result", "error") if key in answer}


def _sending(body: bytes, following: Receive) -> Receive:
    """Receives ``body``, and then what ``following`` does."""
    sent = False

    async def receive() -> Message:
        nonlocal sent
        if sent:
            return await following()
        sent = True
        return {"type": "http.request", "body": body, "more_body": False}

    return receive


async def _gone(receive: Receive) -> None:
    while (await receive())["type"] != "http.disconnect":
        pass


def _person(scope: Scope) -> str | None:
    _, admitted, _ = _admit(scope["headers"])
    return admitted.subject if admitted else None


def _state(run: str, kept: _Kept) -> _Object:
    at = {"createdAt": kept.began, "lastUpdatedAt": kept.began, "ttlMs": None}
    state = {"taskId": run, **at, "pollIntervalMs": int(_POLL * 1000)}
    if not kept.running.done():
        return {**state, "status": "working"}
    answer = kept.running.result()
    if kept.cancelled and _refusal(answer):
        return {**state, "status": "cancelled"}
    return {**state, "status": "failed" if "error" in answer else "completed", **answer}


def _refusal(answer: _Object) -> _Object | None:
    """Why the app answered without a value: its function's refusal or crash, or its own error."""
    result = answer.get("result", {})
    if "error" in answer or not result.get("isError"):
        return answer.get("error")
    crashed = (result.get("_meta") or {}).get(FAILED)
    text = "".join(part.get("text", "") for part in result.get("content", []))
    return {"code": INTERNAL_ERROR if crashed else _FORBIDDEN, "message": text}
