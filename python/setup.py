#!/usr/bin/env python
import os
import sys
import json
import shutil
import glob
import setuptools
import pybind11
import platform

if pybind11.version_info < (2, 12, 0):
    raise RuntimeError("pybind11 >= 2.12.0 is required to build ngtpy")

static_library_option = '--static-library'
static_library_native_option = '--static-library-native'
static_library_avx2_option = '--static-library-avx2'
included_library_option = '--included-library'
shared_library_without_avx_option = '--shared-library-without-avx'
shared_library_option = '--shared-library'
shared_library_avx2_option = '--shared-library-avx2'
version_file = 'VERSION'
package = 'ngt'
module = 'ngtpy'

# NGT_SIMD_VARIANT selects the instruction set of this build: 'single' is
# the default single-module build, while 'base', 'avx2' and 'avx512' build
# the variant modules of the x86_64 fat wheel (_ngtpy_base, _ngtpy_avx2,
# _ngtpy_avx512). The facade in ngtpy/__init__.py picks one of them at run
# time by probing /proc/cpuinfo, because NGT rejects CPUs without the
# required instruction set at run time instead of dispatching per call.
simd_variant = os.environ.get('NGT_SIMD_VARIANT', 'single').lower()
if simd_variant not in ('single', 'base', 'avx2', 'avx512'):
    raise RuntimeError('NGT_SIMD_VARIANT must be one of single, base, avx2, avx512')

# The legacy avx2 options below keep their pre-package top-level module
# layout (package ngt_avx2, module ngtpy_avx2).
legacy_avx2 = False

static_library = False
if static_library_option in sys.argv:
    print('use the NGT static library')
    sys.argv.remove(static_library_option)
    static_library = True
if os.environ.get('NGT_BUILD_STATIC') == '1':
    static_library = True

static_library_native = False
if static_library_native_option in sys.argv:
    print('use the NGT static library with native')
    sys.argv.remove(static_library_native_option)
    static_library_native = True

static_library_avx2 = False
if static_library_avx2_option in sys.argv:
    print('use the NGT static library with avx2')
    sys.argv.remove(static_library_avx2_option)
    static_library_avx2 = True
    legacy_avx2 = True

included_library = False
if included_library_option in sys.argv:
    print('use the NGT included library')
    sys.argv.remove(included_library_option)
    included_library = True

shared_library_without_avx = False
if shared_library_without_avx_option in sys.argv:
    print('use the shared library without avx')
    sys.argv.remove(shared_library_without_avx_option)
    shared_library_without_avx = True

shared_library = False
if shared_library_option in sys.argv:
    print('use the shared library')
    sys.argv.remove(shared_library_option)
    shared_library = True

shared_library_avx2 = False
if shared_library_avx2_option in sys.argv:
    print('use the shared library with avx2')
    sys.argv.remove(shared_library_avx2_option)
    shared_library_avx2 = True
    legacy_avx2 = True

if legacy_avx2:
    package = 'ngt_avx2'
    module = 'ngtpy_avx2'
elif simd_variant == 'single':
    # The extension lives inside the ngtpy package next to the facade;
    # NGT_PYTHON_MODULE_NAME below must match its base name.
    module = 'ngtpy._ngtpy'
else:
    module = 'ngtpy._ngtpy_' + simd_variant

if sys.version_info.major >= 3:
    from setuptools import Extension
    from setuptools.command.build_ext import build_ext as _build_ext


    class BuildExtWithCli(_build_ext):
        """build_ext that bundles the prebuilt ngt/qbg CLI binaries.

        The Linux wheel build (NGT_BUILD_CLI=1) compiles the CLI in the
        same CMake tree as libngt.a (python/pypi/build_ngt.sh) and copies
        the self-contained binaries into ngtpy/bin/, where they ship as
        package data next to the BLAS/LAPACK/OpenMP libraries vendored by
        python/pypi/vendor_libs.py. The avx2/avx512 variants are suffixed
        so the fat wheel carries one binary per variant; ngtpy/_cli.py
        picks one at run time.
        """

        def run(self):
            super().run()
            if os.environ.get('NGT_BUILD_CLI') == '1' and platform.system() == 'Linux':
                self.bundle_cli_binaries()

        def bundle_cli_binaries(self):
            build_dir = os.environ.get('NGT_CLI_BUILD_DIR', 'build-ci')
            suffix = '' if simd_variant in ('single', 'base') else '_' + simd_variant
            for name in ('ngt', 'qbg'):
                source = os.path.join(build_dir, 'bin', name, name)
                if not os.path.isfile(source):
                    raise RuntimeError('the CLI binary is missing: ' + source)
                # build_py has already run before build_ext in a wheel build.
                # Write into the built package, not back into the source tree.
                package_dir = '.' if self.inplace else self.build_lib
                destination_dir = os.path.join(package_dir, 'ngtpy', 'bin')
                destination = os.path.join(destination_dir, name + suffix)
                os.makedirs(destination_dir, exist_ok=True)
                shutil.copyfile(source, destination)
                os.chmod(destination, 0o755)
                print('bundled the CLI binary: ' + destination)

if os.path.isfile('../' + version_file):
    shutil.copyfile('../' + version_file, version_file)

with open(version_file, 'r') as fh:
    version = fh.read().rstrip('\n')

basedir = os.path.abspath(os.path.dirname(__file__))

gcc_compiler = True
if platform.system() == 'Darwin':
    gcc_compiler = False
    if 'CC' in os.environ:
        if 'gcc' in os.environ['CC']:
            gcc_compiler = True

if gcc_compiler:
    openmplib = 'gomp'
else:
    openmplib = 'omp'

openmp_root = None
if 'OpenMP_ROOT' in os.environ:
    openmp_root = os.environ['OpenMP_ROOT']

with open('README.md', 'r', encoding='utf-8') as fh:
    long_description = fh.read()

args = {
    'name': package,
    'version': version,
    'author': 'Masajiro Iwasaki',
    'author_email': 'masajiro.iwasaki@gmail.com',
    'url': 'https://github.com/NGT-labs/NGT',
    'description': 'python NGT',
    'long_description': long_description,
    'long_description_content_type': 'text/markdown',
    'license': 'Apache License Version 2.0',
    'install_requires': ['numpy']
}

if package == 'ngt':
    # The facade package plus the CLI binaries bundled by the build hook.
    args['packages'] = ['ngtpy']
    args['package_data'] = {'ngtpy': ['bin/ngt*', 'bin/qbg*']}

if package == 'ngt' and os.environ.get('NGT_BUILD_CLI') == '1' and platform.system() == 'Linux':
    args['entry_points'] = {
        'console_scripts': [
            'ngt = ngtpy._cli:ngt',
            'qbg = ngtpy._cli:qbg',
        ]
    }

if sys.version_info.major >= 3:
    ngt_src_dir = os.environ.get('NGT_SRC_DIR')
    default_include = os.path.join(ngt_src_dir, 'lib') if ngt_src_dir else '/usr/local/include'
    ngt_include_dir = os.environ.get('NGT_INCLUDE_DIR', default_include)
    params = {
        'include_dirs': [ngt_include_dir,
                         pybind11.get_include(True),
                         pybind11.get_include(False)],
        'sources': ['src/ngtpy.cpp'],
        'define_macros': [('NGT_PYTHON_MODULE_NAME', module.split('.')[-1])]
    }
    if simd_variant == 'single' and not legacy_avx2 and not (
            static_library or included_library or shared_library_without_avx):
        params['extra_compile_args'] = ['-std=c++17', '-Ofast', '-march=native', '-DNDEBUG', '-fvisibility-inlines-hidden', '-flto']
    else:
        # The portable and SIMD-variant builds (the CI wheels and the
        # explicit options). The SIMD work is in libngt.a; the arch flag
        # only keeps the extension itself consistent with it.
        extra_compile_args = ['-std=c++17', '-Ofast']
        if legacy_avx2 or simd_variant == 'avx2':
            if platform.machine().lower() in ('x86_64', 'amd64'):
                extra_compile_args.append('-march=haswell')
        elif simd_variant == 'avx512':
            if platform.machine().lower() in ('x86_64', 'amd64'):
                extra_compile_args.append('-march=haswell')
                extra_compile_args.extend(['-mavx512f', '-mavx512bw', '-mavx512cd', '-mavx512dq', '-mavx512vl'])
        elif platform.machine().lower() in ('x86_64', 'amd64'):
            extra_compile_args.append('-march=x86-64')
        extra_compile_args.append('-DNDEBUG')
        params['extra_compile_args'] = extra_compile_args
    if gcc_compiler:
        params['extra_compile_args'].append('-fopenmp')
        params['extra_compile_args'].append('-lrt')
    else:
        params['extra_compile_args'].append('-Xpreprocessor')
        params['extra_compile_args'].append('-fopenmp')
    # drop empty args (e.g. the platform-dependent -march flag) which g++ rejects
    params['extra_compile_args'] = [arg for arg in params['extra_compile_args'] if arg]

    shared_lib_params = {
        'library_dirs': ['/usr/local/lib', '/usr/local/lib64'],
        'libraries': ['ngt', openmplib, 'blas', 'lapack'],
        'extra_link_args': ['-flto']
    }
    included_lib_params = {
        'library_dirs': ['/usr/local/lib', '/usr/local/lib64'],
        'libraries': ['ngt', openmplib, 'blas', 'lapack'],
        'extra_link_args': ['-static-libstdc++']
    }
    static_lib_path = os.environ.get('NGT_STATIC_LIBRARY_PATH', '../build-ngtpy-release/lib/NGT/libngt.a')
    static_lib_params = {
        'library_dirs': ['/usr/local/lib', '/usr/local/lib64'],
        'extra_objects': [static_lib_path],
        'libraries': [openmplib, 'blas', 'lapack'],
    }
    if static_library or static_library_native or static_library_avx2:
        params.update(static_lib_params)
    elif included_library:
        params.update(included_lib_params)
    else:
        params.update(shared_lib_params)

    if openmp_root:
        params['include_dirs'].append(openmp_root + '/include')
        params['library_dirs'].append(openmp_root + '/lib')

    module1 = Extension(module, **params)
    args['ext_modules'] = [module1]
    args['cmdclass'] = {'build_ext': BuildExtWithCli}

setup_arguments = args

if os.path.isdir('scripts'):
    setup_arguments['scripts'] = [
        os.path.join('scripts', f) for f in os.listdir('scripts')
    ]

if __name__ == '__main__':
    setuptools.setup(**setup_arguments)
