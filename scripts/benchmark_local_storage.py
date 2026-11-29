"""Compare LocalStorage with a Git revision in the same process and environment.

Run from the repository root with
`uv run python scripts/benchmark_local_storage.py --baseline REVISION`.
Sizes count files, with eight nonces per file. The partial sweep expires one
quarter of each. Peak traces measure allocations during the first issue call.
Use `--cpu-time` to exclude time waiting on I/O and other processes.
"""

import argparse
import asyncio
import json
import random
import subprocess
import time
import tracemalloc
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from types import ModuleType, SimpleNamespace
from typing import NamedTuple
from unittest.mock import patch

from holon.ext.files import _server

START = 1_800_000_000
FOLLOW_UPS = 128
NONCES_PER_FILE = 8
PAYLOAD = b"benchmark file\n"
MEDIA_TYPE = "text/plain"


class Sample(NamedTuple):
    init_ms: float
    first_ms: float
    follow_ups_ms: float
    peak_kib: float


def load_baseline(revision):
    source = subprocess.check_output(
        ["git", "show", f"{revision}:holon/ext/files/_server.py"], text=True
    )
    module = ModuleType("holon.ext.files._benchmark_baseline")
    exec(  # noqa: S102 - load the requested local Git revision for comparison.
        compile(source, f"{revision}:holon/ext/files/_server.py", "exec"), vars(module)
    )
    return module


def claims(storage, target):
    return json.loads(storage._codec.unseal(target["path"].rsplit("/", 1)[1]))


async def measure(module, size, expired, timer, *, trace=False):
    rng = random.Random(0)
    file_offsets = rng.sample(
        range(NONCES_PER_FILE, size * NONCES_PER_FILE + 1, NONCES_PER_FILE), size
    )
    nonce_count = size * NONCES_PER_FILE
    nonce_offsets = rng.sample(range(1, nonce_count + 1), nonce_count)
    cutoff = expired * NONCES_PER_FILE
    clock = SimpleNamespace(now=START, strftime=time.strftime, gmtime=time.gmtime)
    clock.time = lambda: clock.now
    with TemporaryDirectory() as directory, patch.object(module, "time", clock):
        root = Path(directory)
        start = timer()
        storage = module.LocalStorage(root)
        downloads = []
        for index, offset in enumerate(file_offsets):
            downloads.append(
                await storage.publish(PAYLOAD, str(index), MEDIA_TYPE, START + offset)
            )
        for index, offset in enumerate(nonce_offsets):
            accepted = await storage.consume(str(index), START + offset)
            assert accepted
        initialized = timer()

        clock.now = START + cutoff
        deadline = clock.now + 60
        if trace:
            tracemalloc.start()
        try:
            first_start = timer()
            first = await storage.issue("probe", len(PAYLOAD), MEDIA_TYPE, deadline)
            first_end = timer()
            peak = tracemalloc.get_traced_memory()[1] if trace else 0
        finally:
            if trace:
                tracemalloc.stop()

        follow_start = timer()
        following = [
            await storage.issue("probe", len(PAYLOAD), MEDIA_TYPE, deadline)
            for _ in range(FOLLOW_UPS)
        ]
        follow_end = timer()

        for target in [first, *following]:
            assert target["method"] == "PUT" and target["credentials"] == "omit"
            assert claims(storage, target) == [
                "u",
                clock.now + 30,
                "probe",
                len(PAYLOAD),
                deadline,
            ]
        live_files = set()
        for index, (offset, target) in enumerate(
            zip(file_offsets, downloads, strict=True)
        ):
            kind, until, filename, name, mime_type = claims(storage, target)
            assert (kind, until, name, mime_type, target["size"]) == (
                "d",
                START + offset,
                str(index),
                MEDIA_TYPE,
                len(PAYLOAD),
            )
            if offset > cutoff:
                live_files.add(filename)
        live_nonces = {
            str(index) for index, offset in enumerate(nonce_offsets) if offset > cutoff
        }
        assert set(storage._nonces) == live_nonces
        assert {path.name for path in (root / "d").iterdir()} == live_files
        if live_files:
            assert (root / "d" / next(iter(live_files))).read_bytes() == PAYLOAD

    return Sample(
        (initialized - start) / 1e6,
        (first_end - first_start) / 1e6,
        (follow_end - follow_start) / 1e6,
        peak / 1024,
    )


def timing(samples):
    return f"{median(samples):.3f} [{min(samples):.3f}–{max(samples):.3f}]"


async def compare(baseline, sizes, repeats, cpu_time):
    timer = time.process_time_ns if cpu_time else time.perf_counter_ns
    variants = {"baseline": baseline, "change": _server}
    for module in variants.values():
        await measure(module, 16, 4, timer)
    timing_basis = "process CPU" if cpu_time else "wall"
    print(
        f"{repeats} runs per side, median [min–max], {timing_basis} time, {FOLLOW_UPS} follow-up issues"
    )
    print(
        "size | expiry | version | init ms | first issue ms | follow-ups ms | first peak KiB"
    )
    for size in sizes:
        for case, expired in (("none", 0), ("partial", size // 4), ("full", size)):
            samples = {name: [] for name in variants}
            for repeat in range(repeats):
                order = list(variants) if repeat % 2 == 0 else list(reversed(variants))
                for name in order:
                    samples[name].append(
                        await measure(variants[name], size, expired, timer)
                    )
            for name, module in variants.items():
                traced = await measure(module, size, expired, timer, trace=True)
                init, first, following, _ = zip(*samples[name], strict=True)
                print(
                    f"{size} | {case} | {name} | {timing(init)} | {timing(first)} | "
                    f"{timing(following)} | {traced.peak_kib:.1f}",
                    flush=True,
                )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", required=True)
    parser.add_argument("--sizes", type=int, nargs="+", default=[16, 64, 128])
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--cpu-time", action="store_true")
    args = parser.parse_args()
    if min(args.sizes) < 4 or args.repeats < 1:
        parser.error("sizes must be at least 4 and repeats must be positive")
    asyncio.run(
        compare(load_baseline(args.baseline), args.sizes, args.repeats, args.cpu_time)
    )
