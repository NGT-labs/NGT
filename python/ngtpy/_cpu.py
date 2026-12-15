"""CPU feature probing for the SIMD variant selection.

The probes read /proc/cpuinfo directly so the choice can be made before any
compiled extension is imported: NGT's AVX2 build rejects CPUs without AVX2
at run time instead of dispatching per instruction set, so importing the
wrong variant would abort the process instead of degrading gracefully.
"""

from __future__ import annotations

import platform


def machine() -> str:
    """The machine architecture, lower case (e.g. 'x86_64', 'arm64')."""
    try:
        return platform.machine().lower()
    except Exception:  # pragma: no cover - platform.machine() is total in practice
        return ""


def _first_flags() -> frozenset:
    """Flags supported by every advertised processor, or an empty set."""
    try:
        with open("/proc/cpuinfo", encoding="utf-8", errors="ignore") as cpuinfo:
            flags = None
            for line in cpuinfo:
                key, separator, value = line.partition(":")
                if separator and key.strip() == "flags":
                    current = frozenset(value.split())
                    flags = current if flags is None else flags & current
            return flags if flags is not None else frozenset()
    except OSError:
        pass
    return frozenset()


# -march=haswell enables more than AVX2. In particular VMs can advertise
# AVX2 while masking FMA or BMI2, so testing only the AVX2 flag is unsafe.
_HASWELL_FLAGS = frozenset((
    "avx", "avx2", "fma", "f16c", "bmi1", "bmi2", "abm", "movbe",
    "popcnt", "pni", "ssse3", "sse4_1", "sse4_2", "cx16", "lahf_lm",
    "aes", "pclmulqdq", "rdrand", "fsgsbase", "xsave", "xsaveopt",
))


def has_avx2() -> bool:
    """True when the CPU supports the Haswell build's instruction sets."""
    return _HASWELL_FLAGS <= _first_flags()


# The instruction sets -march=x86-64-v4 (the AVX-512 baseline) may emit.
# avx512f alone is not enough: a CPU with a partial AVX-512 implementation
# would crash on instructions from the subsets it lacks.
_X86_64_V4_FLAGS = ("avx512f", "avx512cd", "avx512bw", "avx512dq", "avx512vl")


def has_avx512() -> bool:
    """True when the CPU covers the whole x86-64-v4 set (AVX-512F plus the
    BW/CD/DQ/VL extensions)."""
    flags = _first_flags()
    return _HASWELL_FLAGS <= flags and all(flag in flags for flag in _X86_64_V4_FLAGS)
