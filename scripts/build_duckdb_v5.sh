#!/usr/bin/env bash
# Build the upstream CLI, the timed intervention CLI, and the instrumented CLI.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
WORK_DIR="${1:-$ROOT/build_duckdb_v5}"
BIN_DIR="${2:-$WORK_DIR/bin}"
MODE="${3:-v5}"
JOBS="${JOBS:-$(nproc 2>/dev/null || sysctl -n hw.ncpu 2>/dev/null || echo 8)}"
UPSTREAM_COMMIT=bdceff3c1f15dae2dff269d4fb7fcc41e09ab206
C_FLAGS="${CFLAGS:--march=native}"
CXX_FLAGS="${CXXFLAGS:--march=native -Wno-c++11-narrowing}"

mkdir -p "$WORK_DIR" "$BIN_DIR"
WORK_DIR="$(cd "$WORK_DIR" && pwd)"
BIN_DIR="$(cd "$BIN_DIR" && pwd)"
UPSTREAM="$WORK_DIR/duckdb"
PATCHED="$WORK_DIR/duckdb-intervention"
patches=(duckdb_rev2.patch demand.patch e1_profiler.patch)
patch_files=("${patches[@]}" demand.inc)
case "$MODE" in
  v5) ;;
  historical)
    PATCHED="$WORK_DIR/duckdb-historical"
    patches=(duckdb_rev2.patch)
    patch_files=("${patches[@]}")
    ;;
  *) echo "Unknown build mode: $MODE (expected v5 or historical)" >&2; exit 2 ;;
esac
if [[ ! -d "$UPSTREAM/.git" ]]; then
  git init -q "$UPSTREAM"
fi
if ! git -C "$UPSTREAM" rev-parse --verify HEAD >/dev/null 2>&1; then
  git -C "$UPSTREAM" fetch --depth 1 https://github.com/duckdb/duckdb.git "$UPSTREAM_COMMIT"
  git -C "$UPSTREAM" checkout --detach FETCH_HEAD
fi
if [[ "$(git -C "$UPSTREAM" rev-parse HEAD)" != "$UPSTREAM_COMMIT" ]] ||
   [[ -n "$(git -C "$UPSTREAM" status --porcelain)" ]]; then
  echo "Expected an unmodified checkout of the pinned DuckDB commit in $UPSTREAM. Use a new build directory." >&2
  exit 1
fi
patch_id="$(cd "$ROOT/patches" && git hash-object "${patch_files[@]}" | git hash-object --stdin)"
patch_stamp="$WORK_DIR/$MODE-patches"
if [[ ! -e "$PATCHED/.git" ]]; then
  git -C "$UPSTREAM" worktree add --detach "$PATCHED" "$UPSTREAM_COMMIT"
  trap 'git -C "$UPSTREAM" worktree remove --force "$PATCHED"' EXIT
  for patch in "${patches[@]}"; do
    git -C "$PATCHED" apply --index "$ROOT/patches/$patch"
  done
  if [[ "$MODE" == "v5" ]]; then
    cp "$ROOT/patches/demand.inc" "$PATCHED/src/execution/expression_executor/demand.inc"
    git -C "$PATCHED" add src/execution/expression_executor/demand.inc
  fi
  patch_tree="$(git -C "$PATCHED" write-tree)"
  printf '%s %s\n' "$patch_id" "$patch_tree" > "$patch_stamp"
  trap - EXIT
fi
patch_tree="$(git -C "$PATCHED" write-tree)"
if [[ "$(git -C "$PATCHED" rev-parse HEAD)" != "$UPSTREAM_COMMIT" ]] ||
   [[ ! -f "$patch_stamp" ]] ||
   [[ "$(cat "$patch_stamp")" != "$patch_id $patch_tree" ]] ||
   ! git -C "$PATCHED" diff --quiet; then
  echo "The intervention source differs from the recorded patches. Use a new build directory." >&2
  exit 1
fi

build_cli() {
  local src="$1"
  local build="$2"
  local name="$3"
  local extra_flags="${4:-}"
  cmake -S "$src" -B "$build" -G Ninja \
    -DCMAKE_BUILD_TYPE=Release -DENABLE_JEMALLOC=ON -DBUILD_UNITTESTS=OFF -DBUILD_SHELL=ON \
    -DCMAKE_EXPORT_COMPILE_COMMANDS=ON \
    "-DBUILD_EXTENSIONS=tpch;parquet" -DLINK_CORE_EXTENSIONS=ON \
    -DCMAKE_C_FLAGS="$C_FLAGS" -DCMAKE_CXX_FLAGS="$CXX_FLAGS $extra_flags" \
    -DCMAKE_CXX_FLAGS_RELEASE="-O3 -DNDEBUG -Wno-error=thread-safety"
  cmake --build "$build" --target shell --parallel "$JOBS"
  "$build/duckdb" -batch -bail -noheader -csv -c \
    "SELECT CASE WHEN count(*) = 22 THEN 22 ELSE error('TPC-H extension validation failed') END FROM tpch_queries();" >/dev/null
  install -m 0755 "$build/duckdb" "$BIN_DIR/$name"
}

if [[ "$MODE" == "historical" ]]; then
  build_cli "$PATCHED" "$WORK_DIR/historical-rel" duckdb_historical_rel
  build_cli "$PATCHED" "$WORK_DIR/historical-prof" duckdb_historical_prof "-DDUCKDB_REV2_PROF=1"
else
  build_cli "$UPSTREAM" "$WORK_DIR/upstream" duckdb_upstream
  build_cli "$PATCHED" "$WORK_DIR/rel" duckdb_v5_rel
  build_cli "$PATCHED" "$WORK_DIR/prof" duckdb_v5_prof "-DDUCKDB_REV2_PROF=1 -DP09_TRACE=1"
fi
printf 'Built the %s DuckDB CLI binaries in %s\n' "$MODE" "$BIN_DIR"
