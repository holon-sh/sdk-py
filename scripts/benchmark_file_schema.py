"""Compare two revisions of the file argument walk, including resolver setup.

Run from the repository root with
`uv run python scripts/benchmark_file_schema.py <baseline-git-ref>`.
"""

import argparse
import gc
import platform
import runpy
import subprocess
import tracemalloc
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import process_time_ns

from holon.ext.files import File, file_input_schema
from holon.ext.files._wire import walk_files


def load_baseline(ref):
    source = subprocess.check_output(
        ["git", "cat-file", "blob", f"{ref}:holon/ext/files/_wire.py"]
    )
    with TemporaryDirectory() as directory:
        path = Path(directory) / "_wire.py"
        path.write_bytes(source)
        return runpy.run_path(str(path))["walk_files"]


def ref_chain(size):
    defs = {
        f"Attachment{i}": {"$ref": f"#/$defs/Attachment{i + 1}"}
        for i in range(size - 1)
    }
    defs[f"Attachment{size - 1}"] = file_input_schema(max_size=4096)
    schema = {
        "type": "object",
        "$defs": defs,
        "properties": {
            "attachment": {"$ref": "#/$defs/Attachment0"},
            "description": {"type": "string"},
        },
    }
    arguments = {
        "attachment": File(b"report", name="report.txt"),
        "description": "Quarterly report",
    }
    expected = {**arguments, "attachment": {"name": "report.txt", "maxSize": 4096}}
    return schema, arguments, expected


def wide_alternatives(size):
    alternatives = []
    arguments = {}
    expected = {}
    for index in range(size):
        key = f"attachment_{index}"
        limit = 4096 + index
        alternatives.append(
            {
                "type": "object",
                "properties": {key: file_input_schema(max_size=limit)},
                "required": [key],
            }
        )
        arguments[key] = File(b"report", name=f"{key}.txt")
        expected[key] = {"name": f"{key}.txt", "maxSize": limit}
    return {"anyOf": alternatives}, arguments, expected


def sparse_object(size):
    properties = {f"field_{index}": {"type": "string"} for index in range(size)}
    properties["attachment"] = file_input_schema(max_size=4096)
    arguments = {"attachment": File(b"report", name="report.txt"), "field_0": "Report"}
    expected = {**arguments, "attachment": {"name": "report.txt", "maxSize": 4096}}
    return {"type": "object", "properties": properties}, arguments, expected


def replace(value, marked):
    if isinstance(value, File):
        return {"name": value.name, "maxSize": marked["x-mcp-file"]["maxSize"]}
    return None


def check(result, expected):
    if result != expected or list(result) != list(expected):
        raise AssertionError("File replacements or argument order differed")


def sample(walk, schema, arguments, expected, calls):
    gc.collect()
    elapsed = 0
    for _ in range(calls):
        start = process_time_ns()
        result = walk(schema, arguments, replace)
        elapsed += process_time_ns() - start
        check(result, expected)
        del result
    return elapsed / calls / 1_000


def peak_kib(walk, schema, arguments, expected):
    gc.collect()
    tracemalloc.start()
    try:
        result = walk(schema, arguments, replace)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    check(result, expected)
    return peak / 1024


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", help="Git revision containing the baseline walker")
    args = parser.parse_args()
    walkers = [load_baseline(args.baseline), walk_files]
    print(f"Python {platform.python_version()} on {platform.machine()}")
    print("Seven interleaved samples per side. Every call checks output after timing.")
    print("                                  baseline           checkout    peak KiB")
    print("workload            size    median [range] in CPU µs per call    base / new")
    for build in (ref_chain, wide_alternatives, sparse_object):
        for size, calls in ((4, 200), (16, 80), (64, 30), (256, 8)):
            case = build(size)
            timings = [[], []]
            for repeat in range(7):
                for side in (repeat % 2, 1 - repeat % 2):
                    timings[side].append(sample(walkers[side], *case, calls))
            base, new = (
                f"{median(values):.1f} [{min(values):.1f}, {max(values):.1f}]"
                for values in timings
            )
            base_peak, new_peak = (peak_kib(walk, *case) for walk in walkers)
            print(
                f"{build.__name__:18} {size:5}  {base:>19}  {new:>19}"
                f"  {base_peak:5.1f} / {new_peak:.1f}"
            )


if __name__ == "__main__":
    main()
