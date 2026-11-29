"""Compile ``libjobring`` next to the C sources.

Redis / SQL installs do not need this. PackedRingBackend does.

    python -m pyjobkit.native
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path


def lib_name() -> str:
    if sys.platform == "win32":
        return "jobring.dll"
    if sys.platform == "darwin":
        return "libjobring.dylib"
    return "libjobring.so"


def lib_path() -> Path:
    return Path(__file__).resolve().parent / lib_name()


def build(*, cc: str | None = None) -> Path:
    here = Path(__file__).resolve().parent
    src = here / "job_ring.c"
    dest = lib_path()
    compiler = cc or os.environ.get("CC") or "cc"
    cmd = [
        compiler,
        "-shared",
        "-O3",
        "-std=c11",
        "-I",
        str(here),
        "-o",
        str(dest),
        str(src),
    ]
    if sys.platform != "win32":
        cmd.insert(2, "-fPIC")
    subprocess.check_call(cmd)
    return dest


def main(argv: list[str] | None = None) -> int:
    del argv
    path = build()
    print(path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
