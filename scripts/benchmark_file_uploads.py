"""Sweep the number of disk-backed files in a tool call.

Run with `uv run python scripts/benchmark_file_uploads.py [8 32 128 256]`.
The local ASGI sink holds each received chunk for a controlled delay, then
verifies the streamed bytes by digest. The buffer peak counts payload bytes
held by these delayed receives. The clock includes client and server setup,
file and target preparation, streaming, the MCP retry, and shutdown.
"""

import argparse
import asyncio
import hashlib
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

import httpx2
from mcp.server.lowlevel import Server
from mcp.types import CallToolResult
from starlette.responses import Response
from starlette.routing import Mount, Route, Router

from holon.client import Apps
from holon.ext.files import EXTENSION, File, file_input_schema

_ENDPOINT = "http://127.0.0.1:8000/mcp"
_FILE_SIZE = 256 * 1024
_TOOL = {
    "name": "upload",
    "inputSchema": {
        "type": "object",
        "properties": {"files": {"type": "array", "items": file_input_schema()}},
    },
}


class Sink:
    def __init__(self, delay):
        self.delay = delay
        self.active = self.peak_active = 0
        self.buffered = self.peak_buffered = 0
        self.received = {}

    async def put(self, request):
        name = request.path_params["name"]
        digest = hashlib.sha256()
        self.active += 1
        self.peak_active = max(self.peak_active, self.active)
        try:
            async for chunk in request.stream():
                if chunk:
                    self.buffered += len(chunk)
                    self.peak_buffered = max(self.peak_buffered, self.buffered)
                    try:
                        await asyncio.sleep(self.delay)
                        digest.update(chunk)
                    finally:
                        self.buffered -= len(chunk)
            assert name not in self.received
            self.received[name] = digest.digest()
            return Response(status_code=204)
        finally:
            self.active -= 1


async def upload(paths, expected, delay):
    sink = Sink(delay)
    calls = []

    async def call_tool(ctx, params):
        entries = params.arguments["files"]
        calls.append((params.request_state, entries))
        if params.request_state is None:
            return {
                "resultType": "upload_required",
                "requestState": "uploaded",
                "uploads": [
                    {
                        "fileId": entry["id"],
                        "path": f"/files/{entry['name']}",
                        "credentials": "omit",
                    }
                    for entry in reversed(entries)
                ],
            }
        assert sink.received == expected
        return CallToolResult(
            content=[],
            structured_content={"files": [entry["name"] for entry in entries]},
        )

    server = Server("upload-benchmark", on_call_tool=call_tool)
    server.extensions[EXTENSION] = {"upload": {}}
    storage = Router(routes=[Route("/{name}", sink.put, methods=["PUT"])])
    app = server.streamable_http_app(
        stateless_http=True,
        json_response=True,
        custom_starlette_routes=[Mount("/mcp/files", app=storage)],
    )

    def http_client():
        return httpx2.AsyncClient(transport=httpx2.ASGITransport(app=app))

    apps = Apps(
        {"name": "caller", "version": "1", "requires": {}},
        {"sink": {"tools": [_TOOL]}},
        {"sink": {"endpoint": _ENDPOINT, "http_client": http_client}},
    )
    async with app.router.lifespan_context(app):
        result = await apps.sink.call_tool(
            "upload", files=[File(path) for path in paths]
        )
    assert not result.is_error
    assert result.structured_content == {"files": list(expected)}
    first, retry = calls
    assert first[0] is None and retry == ("uploaded", first[1])
    assert sink.active == sink.buffered == 0
    return sink


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("counts", nargs="*", type=int, default=[8, 32, 128, 256])
    parser.add_argument("--delay-ms", type=float, default=1.0)
    args = parser.parse_args()
    if min(args.counts) < 1 or args.delay_ms < 0:
        parser.error("file counts must be positive and delay must be nonnegative")

    with TemporaryDirectory() as directory:
        paths, digests = [], []
        for index in range(max(args.counts)):
            path = Path(directory) / f"{index:06d}.bin"
            data = index.to_bytes(8, "little") * (_FILE_SIZE // 8)
            path.write_bytes(data)
            paths.append(path)
            digests.append(hashlib.sha256(data).digest())

        print("files\tseconds\tMiB/s\tpeak_active\tpeak_buffered_bytes", flush=True)
        for count in args.counts:
            selected = paths[:count]
            expected = {path.name: digest for path, digest in zip(selected, digests)}
            start = perf_counter()
            sink = asyncio.run(upload(selected, expected, args.delay_ms / 1000))
            seconds = perf_counter() - start
            rate = count * _FILE_SIZE / (1024**2 * seconds)
            print(
                f"{count}\t{seconds:.6f}\t{rate:.2f}\t{sink.peak_active}"
                f"\t{sink.peak_buffered}",
                flush=True,
            )


if __name__ == "__main__":
    main()
