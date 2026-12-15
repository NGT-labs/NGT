"""NGT (Neighborhood Graph and Tree) Python bindings.

``import ngtpy`` loads this facade package. On x86_64 the release wheel
bundles three compiled extensions - ``_ngtpy_avx512``, ``_ngtpy_avx2`` and
the portable ``_ngtpy_base`` - and this module imports the best one for the
current CPU (probed from /proc/cpuinfo; see the ``_cpu`` module). Every
other build (aarch64 and macOS wheels, source installs, development trees)
ships the plain ``_ngtpy`` module, which is also the final fallback below.

The Linux wheels also bundle the ``ngt`` and ``qbg`` command line tools
(see the ``_cli`` module and the ``ngt``/``qbg`` console scripts).
"""

from __future__ import annotations

import importlib

from ngtpy import _cpu


def _load_impl_module():
    """Imports the compiled extension that fits this machine."""
    candidates = []
    if _cpu.machine() in ("x86_64", "amd64"):
        if _cpu.has_avx512():
            candidates.append("ngtpy._ngtpy_avx512")
        if _cpu.has_avx2():
            candidates.append("ngtpy._ngtpy_avx2")
        candidates.append("ngtpy._ngtpy_base")
    candidates.append("ngtpy._ngtpy")
    errors = []
    last_error = None
    for name in candidates:
        try:
            return importlib.import_module(name)
        except ImportError as exc:
            errors.append(f"{name}: {exc}")
            last_error = exc
    raise ImportError(
        "ngtpy: no compiled extension found (tried "
        + ", ".join(candidates)
        + ")\n  "
        + "\n  ".join(errors)
    ) from last_error


_impl = _load_impl_module()

# Re-export the extension's public API. The names are copied into this
# namespace so `from ngtpy import Index`, `ngtpy.Index` and code written
# against the old single-module wheel all keep working unchanged.
for _name in dir(_impl):
    if not _name.startswith("_"):
        globals()[_name] = getattr(_impl, _name)

__version__ = getattr(_impl, "__version__", None)

__all__ = [name for name in dir(_impl) if not name.startswith("_")]
__all__.append("__version__")

del _name
