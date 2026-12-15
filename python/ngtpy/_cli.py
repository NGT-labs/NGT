"""Console-script entry points for the ngt/qbg command line tools.

The Linux wheels bundle self-contained ``ngt`` and ``qbg`` binaries under
``ngtpy/bin/`` together with the BLAS/LAPACK/OpenMP libraries they need.
On an x86_64 fat wheel the binaries exist once per SIMD variant
(``ngt_avx512``, ``ngt_avx2`` and the portable ``ngt``); the best one for
this CPU runs. The macOS wheels bundle no CLI.
"""

from __future__ import annotations

import os
import sys

from ngtpy import _cpu

_BIN_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "bin")


def _run(binary_name: str) -> None:
    candidates = []
    if _cpu.machine() in ("x86_64", "amd64"):
        if _cpu.has_avx512():
            candidates.append(binary_name + "_avx512")
        if _cpu.has_avx2():
            candidates.append(binary_name + "_avx2")
    # The portable baseline has no suffix; it is also the only candidate of
    # the single-variant (aarch64) wheels.
    candidates.append(binary_name)
    for candidate in candidates:
        path = os.path.join(_BIN_DIR, candidate)
        if os.path.isfile(path):
            os.execv(path, [path] + sys.argv[1:])
    raise SystemExit(
        f"ngtpy: no {binary_name} command is bundled in this installation "
        f"(looked for {', '.join(candidates)} under {_BIN_DIR}); "
        "the command line tools ship in the Linux wheels only"
    )


def ngt() -> None:
    """Entry point of the `ngt` console script."""
    _run("ngt")


def qbg() -> None:
    """Entry point of the `qbg` console script."""
    _run("qbg")
