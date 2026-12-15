#!/usr/bin/env python3
"""Vendors shared libraries, then validates and tags the manylinux wheel.

The Linux wheels bundle the ``_ngtpy*`` extension modules and the ``ngt``/
``qbg`` CLI binaries. All of them link the reference BLAS/LAPACK and libgomp
of the manylinux build image, which are outside the manylinux baseline and
must ship inside the wheel. This script unpacks the wheel, collects the
libraries every ELF file in the ngtpy package needs (with ldd), copies
everything outside the manylinux whitelist into ``ngtpy/lib/``, points each
ELF file at the copies with an $ORIGIN-relative RUNPATH, and repacks the
wheel with a regenerated RECORD. The extension modules and the CLI binaries
share one copy of each library.

Usage:
    vendor_libs.py WHEEL DEST_DIR
"""

from __future__ import annotations

import base64
import csv
import hashlib
import io
import pathlib
import subprocess
import sys
import tempfile
import zipfile

# Libraries every manylinux_2_28 system provides (the manylinux policy
# whitelist, matched by soname prefix). Everything else that ldd reports is
# vendored.
WHITELIST_SONAMES = (
    "linux-vdso",
    "ld-linux",
    "libc.so",
    "libm.so",
    "libmvec.so",
    "libdl.so",
    "libpthread.so",
    "librt.so",
    "libgcc_s.so",
    "libstdc++.so",
)

PACKAGE = "ngtpy"
LIB_DIR = f"{PACKAGE}/lib"


def is_elf(path: pathlib.Path) -> bool:
    try:
        with open(path, "rb") as elf:
            return elf.read(4) == b"\x7fELF"
    except OSError:
        return False


def is_whitelisted(soname: str) -> bool:
    return soname.startswith(WHITELIST_SONAMES)


def needed_libraries(elf: pathlib.Path) -> list[tuple[str, pathlib.Path]]:
    """Returns the (soname, path) pairs ldd resolves for elf (transitively)."""
    result = subprocess.run(
        ["ldd", str(elf)], capture_output=True, text=True, check=True
    )
    libraries = []
    for line in result.stdout.splitlines():
        line = line.strip()
        if " => " not in line:
            continue  # the vdso and the dynamic loader have no file path
        soname, _, resolved = line.partition(" => ")
        resolved = resolved.partition(" (")[0].strip()
        if resolved == "not found":
            raise SystemExit(
                f"vendor_libs.py: {elf} needs {soname.strip()} but it is not found"
            )
        libraries.append((soname.strip(), pathlib.Path(resolved)))
    return libraries


def elf_rpath(archive_path: str) -> str:
    """The $ORIGIN-relative RUNPATH pointing at ngtpy/lib from archive_path."""
    prefix = PACKAGE + "/"
    if not archive_path.startswith(prefix):
        raise SystemExit(f"vendor_libs.py: unexpected wheel entry {archive_path}")
    depth = archive_path.count("/")  # ngtpy/x.so -> 1, ngtpy/bin/ngt -> 2
    return "$ORIGIN/" + "../" * (depth - 1) + "lib"


def patch_rpath(path: pathlib.Path, rpath: str) -> None:
    subprocess.run(
        ["patchelf", "--set-rpath", rpath, str(path)], check=True
    )


def collect_and_vendor(extract_dir: pathlib.Path) -> list[str]:
    """Vendors the needed libraries of every ELF file under ngtpy/.

    Returns the archive paths of the added files. Every ELF file gets an
    $ORIGIN-relative RUNPATH; every vendored library is copied once under
    ngtpy/lib/ with its soname as the file name and an $ORIGIN RUNPATH so
    its own dependencies resolve inside the wheel as well.
    """
    package_dir = extract_dir / PACKAGE
    elf_paths = [
        path for path in sorted(package_dir.rglob("*"))
        if path.is_file() and is_elf(path)
    ]
    if not elf_paths:
        raise SystemExit("vendor_libs.py: no ELF files found in the wheel")

    libraries: dict[str, pathlib.Path] = {}
    for elf in elf_paths:
        for soname, path in needed_libraries(elf):
            if not is_whitelisted(soname):
                libraries[soname] = path

    lib_dir = extract_dir / LIB_DIR
    lib_dir.mkdir(parents=True, exist_ok=True)
    added = []
    for soname, source in sorted(libraries.items()):
        target = lib_dir / soname
        if not target.exists():
            target.write_bytes(source.read_bytes())
            patch_rpath(target, "$ORIGIN")
            added.append(f"{LIB_DIR}/{soname}")
    for elf in elf_paths:
        patch_rpath(elf, elf_rpath(str(elf.relative_to(extract_dir))))
    return added


def regenerate_record(names: list[str], extract_dir: pathlib.Path) -> bytes:
    """Builds a fresh RECORD for the final archive contents."""
    record_name = next(name for name in names if name.endswith(".dist-info/RECORD"))
    rows = []
    for name in names:
        if name == record_name:
            rows.append([name, "", ""])
            continue
        data = (extract_dir / name).read_bytes()
        digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=")
        rows.append([name, "sha256=" + digest.decode("ascii"), str(len(data))])
    buffer = io.StringIO()
    csv.writer(buffer, lineterminator="\n").writerows(rows)
    return buffer.getvalue().encode("utf-8")


def main() -> None:
    if len(sys.argv) != 3:
        raise SystemExit(__doc__)
    wheel_path = pathlib.Path(sys.argv[1])
    dest_dir = pathlib.Path(sys.argv[2])

    with tempfile.TemporaryDirectory() as tmp:
        extract_dir = pathlib.Path(tmp) / "wheel"
        with zipfile.ZipFile(wheel_path) as archive:
            names = archive.namelist()
            for name in names:
                target = extract_dir / name
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(archive.read(name))
                # Restore the executable bit from the archive so pip keeps
                # the CLI binaries executable after the repack.
                if (archive.getinfo(name).external_attr >> 16) & 0o111:
                    target.chmod(0o755)

        added = collect_and_vendor(extract_dir)
        if not added:
            print(f"vendor_libs.py: {wheel_path.name} needed no vendored library")

        final_names = names + added
        record_name = next(
            name for name in final_names if name.endswith(".dist-info/RECORD")
        )
        # Stage the wheel before auditwheel validates the symbol versions and
        # updates both the filename and WHEEL metadata to manylinux_2_28.
        # Merely copying libraries leaves an unpublishable linux_* wheel.
        out_path = pathlib.Path(tmp) / wheel_path.name
        with zipfile.ZipFile(out_path, "w", zipfile.ZIP_DEFLATED) as out:
            for name in final_names:
                if name == record_name:
                    continue
                out.write(extract_dir / name, arcname=name)
            out.writestr(
                record_name, regenerate_record(final_names, extract_dir)
            )
        platform_tag = wheel_path.stem.rsplit("-", 1)[-1]
        architecture = next(
            (arch for arch in ("x86_64", "aarch64") if platform_tag.endswith("_" + arch)),
            None,
        )
        if architecture is None:
            raise SystemExit(f"unsupported Linux wheel platform: {platform_tag}")
        subprocess.run([
            "auditwheel", "repair", "--plat", f"manylinux_2_28_{architecture}",
            "--only-plat", "--disable-isa-ext-check",
            "--wheel-dir", str(dest_dir.resolve()), str(out_path),
        ], check=True)
    print(f"vendor_libs.py: wrote a manylinux wheel to {dest_dir}")


if __name__ == "__main__":
    main()
