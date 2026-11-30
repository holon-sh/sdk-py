"""Install and test each built distribution in an isolated uv environment."""

import subprocess
import sys
from importlib.metadata import version
from pathlib import Path

root = Path(__file__).resolve().parents[1]
wheels = list(root.glob("dist/holon_sh-*.whl"))
sdists = list(root.glob("dist/holon_sh-*.tar.gz"))
if len(wheels) != 1 or len(sdists) != 1:
    raise RuntimeError("Build exactly one wheel and one sdist before verification.")
test_dependencies = [
    f"--with={name}=={version(name)}" for name in ("pytest", "mypy", "wasmtime")
]
for artifact in wheels + sdists:
    subprocess.run(
        [
            "uv",
            "run",
            "--isolated",
            "--no-project",
            "--no-config",
            "--python",
            sys.executable,
            "--with",
            str(artifact),
            *test_dependencies,
            "python",
            "-m",
            "pytest",
            str(root / "tests/test_package.py"),
        ],
        cwd=root / "dist",
        check=True,
    )
