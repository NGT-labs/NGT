#!/usr/bin/env python3
"""Merges per-variant ngt wheels into one fat wheel per interpreter tag.

The x86_64 release pipeline builds the base, AVX2, and AVX-512 variants as
separate wheels with identical content apart from the compiled module and
the CLI binaries: `ngtpy/_ngtpy_base*.so` plus `ngtpy/bin/ngt`/`qbg`,
`ngtpy/_ngtpy_avx2*.so` plus `ngtpy/bin/ngt_avx2`/`qbg_avx2`, and
`ngtpy/_ngtpy_avx512*.so` plus `ngtpy/bin/ngt_avx512`/`qbg_avx512`. This
script pairs the wheels by interpreter/ABI/platform tag, copies the variant
modules and binaries of the extra wheels into the base wheels, and rewrites
each RECORD so pip can install the merged wheel as-is. The vendored
libraries under ngtpy/lib/ are taken from the base wheel only.

Usage:
    merge_fat_wheel.py BASE_DIR EXTRA_DIR [EXTRA_DIR ...] OUT_DIR

All extras are merged into the base wheel in a single pass, so adding a
variant only needs another EXTRA_DIR.
"""

from __future__ import annotations

import argparse
import base64
import csv
import hashlib
import io
import pathlib
import re
import zipfile

WHEEL_NAME_RE = re.compile(
    r"^(?P<distribution>.+)-(?P<version>[^-]+)"
    r"-(?P<python>[^-]+)-(?P<abi>[^-]+)-(?P<platform>[^-]+)\.whl$"
)
# Compiled extension modules and CLI binaries of the package; new variants
# are picked up automatically because they follow the same naming.
MODULE_RE = re.compile(r"^ngtpy/(_ngtpy[^/]*\.so|bin/(?:ngt|qbg)(?:_[^/]+)?)$")


def parse_wheel_name(path: pathlib.Path) -> tuple[str, str, str]:
    match = WHEEL_NAME_RE.match(path.name)
    if match is None:
        raise SystemExit(f"unexpected wheel file name: {path.name}")
    return match.group("python"), match.group("abi"), match.group("platform")


def find_wheels(directory: pathlib.Path) -> dict[tuple[str, str, str], pathlib.Path]:
    wheels: dict[tuple[str, str, str], pathlib.Path] = {}
    for path in sorted(directory.glob("*.whl")):
        key = parse_wheel_name(path)
        if key in wheels:
            raise SystemExit(f"duplicate wheel for {key} in {directory}")
        wheels[key] = path
    if not wheels:
        raise SystemExit(f"no wheels found in {directory}")
    return wheels


def record_row(name: str, data: bytes) -> list[str]:
    digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=")
    return [name, f"sha256={digest.decode('ascii')}", str(len(data))]


def read_record(base: zipfile.ZipFile) -> tuple[str, list[list[str]]]:
    record_name = next(
        name for name in base.namelist() if name.endswith(".dist-info/RECORD")
    )
    text = io.TextIOWrapper(base.open(record_name), encoding="utf-8", newline="")
    rows = list(csv.reader(text))
    text.close()
    return record_name, rows


def write_record(
    merged: zipfile.ZipFile,
    record_name: str,
    rows: list[list[str]],
    compress_type: int,
) -> None:
    # RECORD lists itself with an empty digest; the original rows already
    # contain it, the additions are appended after the base rows.
    body = io.StringIO()
    csv.writer(body, lineterminator="\n").writerows(rows)
    merged.writestr(record_name, body.getvalue().encode("utf-8"), compress_type=compress_type)


def merge_all(base_path: pathlib.Path, extra_paths: list[pathlib.Path],
              out_path: pathlib.Path) -> None:
    """Writes base_path plus every extra wheel's compiled modules to out_path.

    Every input is read to the end before the output is opened, so the merge
    is a single pass and never re-reads a file it has already (re)written.
    """
    with zipfile.ZipFile(base_path) as base:
        record_name, rows = read_record(base)
        record_info = base.getinfo(record_name)
        existing = {row[0] for row in rows if row}
        additions: list[tuple[zipfile.ZipInfo, bytes]] = []
        for extra_path in extra_paths:
            if extra_path.name != base_path.name:
                raise SystemExit(f"wheel names do not match: {base_path.name}, {extra_path.name}")
            with zipfile.ZipFile(extra_path) as extra:
                added_module = False
                for name in extra.namelist():
                    if name.startswith("ngtpy/lib/"):
                        if name not in base.namelist() or extra.read(name) != base.read(name):
                            raise SystemExit(f"vendored library differs between variants: {name}")
                    if name in existing or not MODULE_RE.match(name):
                        continue
                    additions.append((extra.getinfo(name), extra.read(name)))
                    existing.add(name)
                    added_module |= name.startswith("ngtpy/_ngtpy")
                if not added_module:
                    raise SystemExit(f"{extra_path.name} adds no extension module")
        entries = [
            (base.getinfo(name), base.read(name))
            for name in base.namelist() if name != record_name
        ]
    if not additions:
        names = ", ".join(path.name for path in extra_paths)
        raise SystemExit(f"{names} add no compiled module to {base_path.name}")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(out_path, "w", zipfile.ZIP_DEFLATED) as merged:
        for info, data in entries:
            merged.writestr(info, data)
        for info, data in additions:
            # Keep executable modes, especially for ngt_avx2/qbg_avx512.
            merged.writestr(info, data)
            rows.append(record_row(info.filename, data))
        write_record(merged, record_name, rows, record_info.compress_type)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("base", type=pathlib.Path, help="directory with base wheels")
    parser.add_argument("extra", type=pathlib.Path, nargs="+",
                        help="directories with the other variant wheels")
    parser.add_argument("out", type=pathlib.Path, help="output directory")
    args = parser.parse_args()

    base_wheels = find_wheels(args.base)
    extra_wheels = [find_wheels(directory) for directory in args.extra]
    for directory, wheels in zip(args.extra, extra_wheels):
        if wheels.keys() != base_wheels.keys():
            raise SystemExit(f"wheel tags do not match the base wheels: {directory}")
    for key, base_path in base_wheels.items():
        extra_paths = []
        for directory, wheels in zip(args.extra, extra_wheels):
            if key not in wheels:
                raise SystemExit(f"missing {key} wheel in {directory}")
            extra_paths.append(wheels[key])
        merge_all(base_path, extra_paths, args.out / base_path.name)
        print(f"merged {base_path.name}")


if __name__ == "__main__":
    main()
