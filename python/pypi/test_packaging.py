"""Offline regression tests for fat-wheel packaging (no native build needed).

Run with: python python/pypi/test_packaging.py
"""

import ast
import csv
import importlib.util
import io
import os
from pathlib import Path
import runpy
import sys
import tempfile
import types
import unittest
from unittest import mock
import zipfile


PYTHON_DIR = Path(__file__).resolve().parents[1]


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


cpu = load("ngt_test_cpu", PYTHON_DIR / "ngtpy/_cpu.py")
merge = load("ngt_test_merge", PYTHON_DIR / "pypi/merge_fat_wheel.py")
vendor = load("ngt_test_vendor", PYTHON_DIR / "pypi/vendor_libs.py")


class CpuTests(unittest.TestCase):
    def test_variant_test_does_not_import_two_extensions(self):
        # Execute just the test script's import/setup section, without numpy
        # or the native index operations. Pure-Python stand-ins track which
        # extension names the facade actually imports.
        tree = ast.parse((PYTHON_DIR / "pypi/test_wheels.py").read_text())
        header = []
        for node in tree.body:
            if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == "rng" for t in node.targets):
                break
            if isinstance(node, ast.Import) and any(alias.name == "numpy" for alias in node.names):
                continue
            header.append(node)
        code = compile(ast.Module(body=header, type_ignores=[]), "test_wheels.py", "exec")
        with tempfile.TemporaryDirectory() as tmp:
            package = Path(tmp) / "ngtpy"
            package.mkdir()
            (package / "__init__.py").write_text((PYTHON_DIR / "ngtpy/__init__.py").read_text())
            (package / "_cpu.py").write_text('def machine(): return "x86_64"\ndef has_avx512(): return False\ndef has_avx2(): return True\n')
            for variant in ("base", "avx2"):
                (package / ("_ngtpy_" + variant + ".py")).write_text('Index = "test"\n')
            for variant in ("base", "avx2"):
                with self.subTest(variant=variant), mock.patch.dict(sys.modules), mock.patch.object(sys, "path", [tmp, *sys.path]), mock.patch.dict(os.environ, {"NGT_TEST_VARIANT": variant}):
                    for name in list(sys.modules):
                        if name == "ngtpy" or name.startswith("ngtpy."):
                            del sys.modules[name]
                    namespace = {}
                    exec(code, namespace)
                    other = "avx2" if variant == "base" else "base"
                    self.assertNotIn("ngtpy._ngtpy_" + other, sys.modules)
                    self.assertEqual(namespace["ngtpy"]._impl.__name__, "ngtpy._ngtpy_" + variant)

    def test_incomplete_haswell_is_not_selected(self):
        for missing in cpu._HASWELL_FLAGS:
            flags = cpu._HASWELL_FLAGS - {missing}
            with self.subTest(missing=missing), mock.patch.object(cpu, "_first_flags", return_value=flags):
                self.assertFalse(cpu.has_avx2())
                self.assertFalse(cpu.has_avx512())

    def test_avx512_requires_all_subsets_and_haswell(self):
        flags = cpu._HASWELL_FLAGS | set(cpu._X86_64_V4_FLAGS)
        with mock.patch.object(cpu, "_first_flags", return_value=flags):
            self.assertTrue(cpu.has_avx2())
            self.assertTrue(cpu.has_avx512())
        for missing in cpu._X86_64_V4_FLAGS:
            with mock.patch.object(cpu, "_first_flags", return_value=flags - {missing}):
                self.assertTrue(cpu.has_avx2())
                self.assertFalse(cpu.has_avx512())

    def test_flags_are_intersected_across_processors(self):
        text = "processor : 0\nflags : avx avx2 fma\n\nprocessor : 1\nflags : avx avx2\n"
        with mock.patch("builtins.open", mock.mock_open(read_data=text)):
            self.assertEqual(cpu._first_flags(), {"avx", "avx2"})

    def test_unavailable_cpuinfo_is_safe(self):
        with mock.patch("builtins.open", side_effect=OSError):
            self.assertFalse(cpu.has_avx2())
            self.assertFalse(cpu.has_avx512())

    def test_facade_selects_best_available_safe_module(self):
        for avx512, avx2, available, expected in (
            (True, True, {"avx512", "avx2", "base"}, "avx512"),
            (False, True, {"avx512", "avx2", "base"}, "avx2"),
            (False, False, {"avx512", "avx2", "base"}, "base"),
            (True, True, {"base"}, "base"),
            (False, False, {"single"}, "single"),
        ):
            fake_cpu = types.SimpleNamespace(machine=lambda: "x86_64", has_avx512=lambda: avx512, has_avx2=lambda: avx2)
            package = types.ModuleType("ngtpy")
            package._cpu = fake_cpu
            def importer(name):
                variant = name.removeprefix("ngtpy._ngtpy_") if name != "ngtpy._ngtpy" else "single"
                if variant not in available:
                    raise ModuleNotFoundError(name)
                return types.SimpleNamespace(Index=variant, __version__="test")
            with self.subTest(expected=expected), mock.patch.dict("sys.modules", {"ngtpy": package}), mock.patch("importlib.import_module", side_effect=importer):
                facade = runpy.run_path(str(PYTHON_DIR / "ngtpy/__init__.py"))
                self.assertEqual(facade["Index"], expected)


class MergeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.filename = "ngt-1.0-cp314-cp314t-manylinux_2_28_x86_64.whl"

    def wheel(self, directory, variant, library=b"same library"):
        path = self.root / directory / self.filename
        path.parent.mkdir()
        suffix = "" if variant == "base" else "_" + variant
        files = {
            f"ngtpy/_ngtpy_{variant}.cpython-314t-x86_64-linux-gnu.so": b"extension",
            f"ngtpy/bin/ngt{suffix}": b"#!/bin/sh\nexit 0\n",
            f"ngtpy/bin/qbg{suffix}": b"#!/bin/sh\nexit 0\n",
            "ngtpy/lib/libgomp.so.1": library,
            "ngt-1.0.dist-info/WHEEL": b"Wheel-Version: 1.0\n",
        }
        record = "ngt-1.0.dist-info/RECORD"
        rows = [merge.record_row(name, data) for name, data in files.items()]
        rows.append([record, "", ""])
        with zipfile.ZipFile(path, "w") as archive:
            for name, data in files.items():
                info = zipfile.ZipInfo(name)
                info.external_attr = (0o100755 if "/bin/" in name else 0o100644) << 16
                archive.writestr(info, data)
            merge.write_record(archive, record, rows, zipfile.ZIP_DEFLATED)
        return path

    def test_merge_preserves_modes_and_record(self):
        base = self.wheel("base", "base")
        extras = [self.wheel(variant, variant) for variant in ("avx2", "avx512")]
        out = self.root / "out" / self.filename
        merge.merge_all(base, extras, out)
        with zipfile.ZipFile(out) as archive:
            names = archive.namelist()
            self.assertEqual(len(names), len(set(names)))
            for variant in ("", "_avx2", "_avx512"):
                for binary in ("ngt", "qbg"):
                    name = f"ngtpy/bin/{binary}{variant}"
                    self.assertTrue((archive.getinfo(name).external_attr >> 16) & 0o111)
            record, rows = merge.read_record(archive)
            self.assertEqual(set(names), {row[0] for row in rows})
            for row in rows:
                if row[0] != record:
                    self.assertEqual(row, merge.record_row(row[0], archive.read(row[0])))

    def test_mismatched_library_is_rejected(self):
        base = self.wheel("base", "base")
        extra = self.wheel("avx2", "avx2", b"different library")
        with self.assertRaisesRegex(SystemExit, "vendored library differs"):
            merge.merge_all(base, [extra], self.root / "out.whl")

    def test_missing_extra_module_is_rejected(self):
        base = self.wheel("base", "base")
        extra = self.wheel("duplicate", "base")
        with self.assertRaisesRegex(SystemExit, "adds no extension module"):
            merge.merge_all(base, [extra], self.root / "out.whl")

    def test_different_versions_are_rejected(self):
        base = self.wheel("base", "base")
        extra = self.wheel("avx2", "avx2")
        renamed = extra.with_name(extra.name.replace("ngt-1.0-", "ngt-2.0-"))
        extra.rename(renamed)
        with self.assertRaisesRegex(SystemExit, "wheel names do not match"):
            merge.merge_all(base, [renamed], self.root / "out.whl")


class BuildHookTests(unittest.TestCase):
    def test_local_library_keeps_local_headers(self):
        # This option is development-only and removed from release exports.
        if "local_library_option" not in (PYTHON_DIR / "setup.py").read_text():
            self.skipTest("local-library is not part of the release export")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "VERSION").write_text("1.0\n")
            (root / "README.md").write_text("test\n")
            old_cwd = Path.cwd()
            try:
                os.chdir(root)
                with mock.patch("sys.argv", ["setup.py", "--local-library"]):
                    setup = runpy.run_path(str(PYTHON_DIR / "setup.py"))
                includes = setup["args"]["ext_modules"][0].include_dirs
                self.assertEqual(includes[:2], ["../build/lib", "../lib"])
            finally:
                os.chdir(old_cwd)

    def test_x86_flags_do_not_depend_on_platform_processor(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "VERSION").write_text("1.0\n")
            (root / "README.md").write_text("test\n")
            old_cwd = Path.cwd()
            try:
                os.chdir(root)
                for variant, march in (("base", "-march=x86-64"), ("avx2", "-march=haswell"), ("avx512", "-march=haswell")):
                    with self.subTest(variant=variant), mock.patch.dict(os.environ, {"NGT_SIMD_VARIANT": variant}), mock.patch("platform.machine", return_value="x86_64"), mock.patch("platform.processor", return_value=""):
                        setup = runpy.run_path(str(PYTHON_DIR / "setup.py"))
                        flags = setup["args"]["ext_modules"][0].extra_compile_args
                        self.assertIn(march, flags)
                        if variant == "avx512":
                            self.assertIn("-mavx512f", flags)
            finally:
                os.chdir(old_cwd)

    def test_cli_is_copied_into_build_lib_not_source_tree(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "VERSION").write_text("1.0\n")
            (root / "README.md").write_text("test\n")
            for name in ("ngt", "qbg"):
                source = root / "native/bin" / name / name
                source.parent.mkdir(parents=True)
                source.write_text("#!/bin/sh\nexit 0\n")
            old_cwd = Path.cwd()
            try:
                os.chdir(root)
                with mock.patch.dict(os.environ, {"NGT_SIMD_VARIANT": "avx2", "NGT_CLI_BUILD_DIR": str(root / "native")}):
                    setup = runpy.run_path(str(PYTHON_DIR / "setup.py"))
                    command = setup["BuildExtWithCli"](setup["setuptools"].Distribution())
                    command.build_lib = str(root / "built")
                    command.inplace = False
                    command.bundle_cli_binaries()
                self.assertFalse((root / "ngtpy").exists())
                for name in ("ngt", "qbg"):
                    target = root / "built/ngtpy/bin" / (name + "_avx2")
                    self.assertTrue(target.is_file())
                    self.assertTrue(os.access(target, os.X_OK))
            finally:
                os.chdir(old_cwd)


class VendorTests(unittest.TestCase):
    def test_runpaths(self):
        self.assertEqual(vendor.elf_rpath("ngtpy/_ngtpy.so"), "$ORIGIN/lib")
        self.assertEqual(vendor.elf_rpath("ngtpy/bin/ngt_avx2"), "$ORIGIN/../lib")

    def test_final_wheel_is_validated_and_tagged(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            wheel = root / "ngt-1.0-cp312-cp312-linux_aarch64.whl"
            record = "ngt-1.0.dist-info/RECORD"
            with zipfile.ZipFile(wheel, "w") as archive:
                archive.writestr("ngtpy/_ngtpy.so", b"test")
                archive.writestr(record, b"")
            def auditwheel(command, **kwargs):
                self.assertEqual(command[:4], ["auditwheel", "repair", "--plat", "manylinux_2_28_aarch64"])
                self.assertIn("--only-plat", command)
                self.assertIn("--disable-isa-ext-check", command)
                with zipfile.ZipFile(command[-1]) as archive:
                    rows = list(csv.reader(io.StringIO(archive.read(record).decode())))
                    self.assertEqual(rows[0], merge.record_row("ngtpy/_ngtpy.so", b"test"))
            with mock.patch("sys.argv", ["vendor_libs.py", str(wheel), str(root / "out")]), mock.patch.object(vendor, "collect_and_vendor", return_value=[]), mock.patch.object(vendor.subprocess, "run", side_effect=auditwheel) as run:
                vendor.main()
                run.assert_called_once()


if __name__ == "__main__":
    unittest.main()
