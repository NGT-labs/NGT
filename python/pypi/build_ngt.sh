#!/bin/bash
# Builds the NGT static library (and, on Linux, the ngt/qbg CLI binaries)
# for the Python wheel build. Used as the cibuildwheel before-all step; the
# working directory is the package directory (python/) and NGT_SRC_DIR
# points at the NGT source root (the checkout root in CI).
#
# NGT_SIMD_VARIANT selects the instruction set of the build:
#   single  the default portable build (-O2, no -march=native); used for
#           the aarch64 and macOS wheels and for plain source builds
#   base    the portable x86_64 baseline of the fat wheel (same flags as
#           single; only the module/binary names differ)
#   avx2    the NGT_AVX2 build (-O3 -ffast-math -march=haswell)
#   avx512  avx2 plus the x86-64-v4 AVX-512 flags, which rely on compiler
#           auto-vectorization (NGT has no hand-written AVX-512 kernels)
#
# Outputs (relative to the package directory):
#   libngt.a                        the static library for the extension
#   build-ci/lib/NGT/libngt.a       the same library (kept in the build tree)
#   build-ci/bin/{ngt,qbg}/{ngt,qbg}  the CLI binaries (Linux only)
# and the generated defines.h / version_defs.h are copied into
# $NGT_SRC_DIR/lib/NGT for the extension compile.

set -eu

cd "$(dirname "$0")/.."

VARIANT="${NGT_SIMD_VARIANT:-single}"
SRC_DIR="${NGT_SRC_DIR:-..}"

case "$VARIANT" in
  single|base)
    CMAKE_FLAGS="-DNGT_AVX_DISABLED=ON -DNGT_MARCH_NATIVE_DISABLED=ON"
    ;;
  avx2)
    CMAKE_FLAGS="-DNGT_AVX2=ON"
    ;;
  avx512)
    CMAKE_FLAGS="-DNGT_AVX2=ON"
    CXXFLAGS="-mavx512f -mavx512bw -mavx512cd -mavx512dq -mavx512vl ${CXXFLAGS:-}"
    export CXXFLAGS
    ;;
  *)
    echo "build_ngt.sh: unknown NGT_SIMD_VARIANT '$VARIANT' (single|base|avx2|avx512)" >&2
    exit 1
    ;;
esac

# The CLI binaries are built from the same CMake tree as the library. The
# static-link option (NGT_CLI_STATIC) makes them self-contained; the
# setup.py build hook copies them into ngtpy/bin/ when NGT_BUILD_CLI=1.
CLI_FLAGS=""
if [ "${NGT_BUILD_CLI:-0}" = "1" ]; then
  CLI_FLAGS="-DNGT_CLI_STATIC=ON"
fi

# Template compilation and LTO can exhaust runner memory at nproc jobs.
CORES="${NGT_BUILD_JOBS:-2}"

cmake -S "$SRC_DIR" -B build-ci -DCMAKE_BUILD_TYPE=Release $CMAKE_FLAGS $CLI_FLAGS
cmake --build build-ci --parallel "$CORES"

cp build-ci/lib/NGT/libngt.a .
# The generated headers must sit next to the checked-out sources because
# the extension compile points NGT_INCLUDE_DIR at $NGT_SRC_DIR/lib.
cp build-ci/lib/NGT/defines.h build-ci/lib/NGT/version_defs.h "$SRC_DIR/lib/NGT/"
