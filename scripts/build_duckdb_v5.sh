#!/usr/bin/env bash
# Builds the unified DuckDB V5/V6 release binary (profiling compiled out) and
# unified profiler binary from upstream DuckDB commit bdceff3c1f + archived patches.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
WORK_DIR="${1:-$ROOT/build_duckdb_v5}"
JOBS="${JOBS:-$(nproc 2>/dev/null || sysctl -n hw.ncpu 2>/dev/null || echo 8)}"

mkdir -p "$WORK_DIR"
if [[ ! -d "$WORK_DIR/duckdb" ]]; then
  git clone https://github.com/duckdb/duckdb.git "$WORK_DIR/duckdb"
fi

cd "$WORK_DIR/duckdb"
git fetch --all --tags
git checkout -f bdceff3c1f

# 1. Apply scan/filter deferral + expression-cache switch patch
git apply "$ROOT/patches/duckdb_rev2.patch"

# 2. Stage on-demand expression memoization probe
cp "$ROOT/patches/demand.inc" src/execution/expression_executor/demand.inc
git apply "$ROOT/patches/demand.patch"

echo "=== Building unified release binary (profiling compiled out) ==="
cmake -S . -B "$WORK_DIR/rel" -G Ninja \
  -DCMAKE_BUILD_TYPE=Release \
  -DENABLE_JEMALLOC=ON
cmake --build "$WORK_DIR/rel" --target duckdb -j "$JOBS"

echo "=== Building unified profiler binary (-DDUCKDB_REV2_PROF=1 -DP09_TRACE=1) ==="
cmake -S . -B "$WORK_DIR/prof" -G Ninja \
  -DCMAKE_BUILD_TYPE=Release \
  -DENABLE_JEMALLOC=ON \
  -DCMAKE_CXX_FLAGS="-DDUCKDB_REV2_PROF=1 -DP09_TRACE=1"
cmake --build "$WORK_DIR/prof" --target duckdb -j "$JOBS"

echo "Built unified release binary : $WORK_DIR/rel/duckdb"
echo "Built unified profiler binary: $WORK_DIR/prof/duckdb"
