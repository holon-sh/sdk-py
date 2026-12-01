import hashlib
import urllib.request
from pathlib import Path

VERSION = "v0.0.5"
SHA256 = "5453a9f9552a87328927efa3a623750d8bf99dc9fa6d50c4592fa87f0814f387"
MODULE = Path(__file__).with_name("typ.wasm")

if __name__ == "__main__":
    url = f"https://github.com/holon-sh/typ/releases/download/{VERSION}/typ.wasm"
    with urllib.request.urlopen(url) as response:
        module = response.read()
    if hashlib.sha256(module).hexdigest() != SHA256:
        raise SystemExit(f"{url} is not the pinned typ {VERSION}")
    MODULE.write_bytes(module)
