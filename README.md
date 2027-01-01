# Reproducibility Package — PVLDB Vol. 20 (VLDB 2027) EA&B

**Paper**: *When Do Dictionary Optimizations Backfire? Hidden Cost Couplings in Compressed String Execution [Experiment, Analysis \& Benchmark]*

This repository contains the archived measurements, claim checks, figure generators, and experiment drivers for the paper.

---

## Directory Layout

```text
.
├── README.md                     # This 3-tier reproducibility guide & traceability matrix
├── SHA256SUMS                    # Cryptographic SHA-256 manifest of archived data, patches & scripts
├── reproduce_tier1.sh            # One-command Tier-1 claim verification & figure regeneration (~15s)
├── patches/
│   ├── duckdb_rev2.patch         # Unified scan/filter deferral & expression-cache runtime switches
│   ├── demand.patch              # On-demand dictionary expression memoization switch (P09_MODE)
│   └── demand.inc                # Dense-slot unseen-ID gather/eval/scatter memoizer implementation
├── scripts/
│   ├── verify_claims.py          # Checks headline values, Tables 2–4 and Figure 7
│   ├── build_duckdb_v5.sh        # Builds upstream, timed release, and profiler CLIs
│   ├── prepare_benchmark_inputs.py # Imports the pinned IMDb and ClickBench inputs
│   ├── prepare_e05_control.py    # Generates the E1 fixed-(31,33) control
│   ├── prepare_s3_input.py       # Restores and verifies the original S3 database
│   ├── prepare_tpch_input.py     # Generates the TPC-H SF30 database
│   ├── generate_fig1.py          # Deterministic generator for Figure 1 architecture schematic
│   ├── generate_v5_figures_v3.py # Base Matplotlib publication plotting routines (Figs. 2 & 4)
│   ├── generate_v5_figures_v4.py # Master vector figure generator (Figs. 2-7 + plotted_values_audit.json)
│   └── build_master_evidence.py  # Consolidates per-experiment JSON/CSV outputs into V5_MASTER_EVIDENCE.json
├── experiments/
│   ├── historical/              # Original historical protocols and replay inputs
│   ├── run_historical.py        # Runs the protocols in separate workspaces
│   ├── run_e1_duckdb_v5_attribution.py   # F1/E1: 113-query JOB 64c/8c census & N=10 64c attribution
│   ├── run_e2_duckdb_demand_2d.py        # F2: U x c_e 2D grid (strlen, instr, levenshtein) & CB Q27/Q28
│   ├── run_e3_clickhouse_2d_phase.py     # F3: ClickHouse 50-cell D_in x D_out MergeTree phase grid & stacks
│   ├── run_s1_eq2_out_of_sample.py       # F2: Zero-demand-refit OOS validation of Eq. (2) & hash-arrival test
│   ├── run_s2_ch_natural_url_phase.py    # F3: Real ClickBench hits.URL phase reversal at 1c and 64c
│   ├── run_s3_groupby_topology_perf.py   # F2: 8c single-CCD vs 8-CCD spread vs 64c GroupBy + Zen 4 PMU counters
│   └── run_s4_ch_hits_proj_attribution.py# F3: 100M-row ClickBench hits_proj layout Pareto & CAST attribution
└── data/
    ├── job_inputs/               # 113 JOB queries and upstream result digests
    ├── V5_MASTER_EVIDENCE.json   # Consolidated machine-readable evidence index
    ├── v5_runs/                  # Sealed JSON results for E1-E3 and S1-S4
    ├── r2_frozen/                # Sealed CSV/JSON tables for F1 dual ablation, F2 window & 178Q factorial
    ├── r2_inputs/                # Sealed dual-ablation, factorial & ClickHouse single-factor reports
    └── job_traces/               # Per-state (P04-01) and per-call outer-select (P06-02) JOB traces
```

---

## Pinned Engine & Hardware Provenance

- **Server**: Dual-socket AMD EPYC 9554 (128 physical cores, 16 × 32 MiB L3 CCDs, 512 GiB DDR5), Ubuntu 20.04.6 LTS (Linux `5.15.0-139`), socket-0 `tmpfs`, `numactl` CPU/memory binding across `64c` (cores `0-63`), `8c` (single CCD `0-7` + `8c_spread` across 8 CCDs), and `1c` (core `0`).
- **DuckDB**: Post-`v2.0.1` mainline commit `bdceff3c1f` (`v69` `DICT_FSST` storage; includes PR `#29035` and PR `#29153`), compiled with Clang 12.0.0 (`-O3`, `ENABLE_JEMALLOC=ON`).
  - Unmodified upstream binary SHA-256: `b8a9a8f33144bd703aad4d75e60fe728c94f544ee609b816b9aa60ddbd2be879`
  - Unified switch release binary (`duckdb_v5_rel`, profiling compiled out) SHA-256: `b0cdedc29e0ae0bf3e83a600f79183e5ab994123b53bf4e6561b4fc6f8f705c6`
  - Unified profiler binary (`duckdb_v5_prof`, non-timed counter/census runs only) SHA-256: `6c1c5955d463b1f938da289a0884a1984fe7f3f94895337da104afa6720ab4e1`
- **ClickHouse**: Unmodified official release `v26.11.18.10-stable` (`MergeTree`, `65,536`-row blocks), SHA-256: `ceeaac74138a8fc3e01a5960ced3566b35f2d484d989ca68d372983e2a2bbdea`.

---

## Tier 1: One-Command Claim Audit & Figure Regeneration (~15s, Any Laptop)

**Prerequisites**: Python 3.10+ (`matplotlib`, `numpy`). Optional: `librsvg` (`rsvg-convert`) to rasterize `fig1_pipeline_mismatch.svg` into PDF/PNG.

```bash
chmod +x reproduce_tier1.sh
./reproduce_tier1.sh
```

This script:
1. Verifies `SHA256SUMS` across all archived data, C++ patches, and scripts.
2. Runs `python3 scripts/verify_claims.py` to check the paper's headline results, Tables 2–4, and Figure 7 against the archived measurements.
3. Regenerates the Figure 1 SVG and Figures 2–7, plus `v4_plotted_values_audit.json`. With `rsvg-convert`, it also exports Figure 1 as PDF and PNG.

---

## Tier 2: Building the DuckDB CLIs (Linux x86-64)

Install Git, CMake, Ninja, the C/C++ toolchain, and `numactl`. The reference build used CMake 3.28.3 and Clang 12. The build compiles three binaries from the pinned source and deposits them where the Tier 3 drivers look for them.

```bash
export VLDB_ARTIFACT_ROOT="$PWD/run-workspace"
export CC=clang-12 CXX=clang++-12
./scripts/build_duckdb_v5.sh "$VLDB_ARTIFACT_ROOT/build" "$VLDB_ARTIFACT_ROOT/v5_runs/bin"
export VLDB_DUCKDB_UPSTREAM_BIN="$VLDB_ARTIFACT_ROOT/v5_runs/bin/duckdb_upstream"
```

The profiler includes the E1 trace hooks. E1's gate checks the hooks against the fixed-(31,33) control database. Binary SHA-256 values listed above identify the original timed and profiler binaries, and rebuilt files can have different hashes.

Runtime environment switches compiled into `duckdb_v5_rel`:
- `REV2_POLICY` in `{native, always_sparse, always_build, cutoff, segment_aware}` (`REV2_SPARSE_CUTOFF`, `REV2_SEG_ALPHA`)
- Path selectors: `REV2_FILTER_NATIVE=1` (`Select-only`), `REV2_SELECT_NATIVE=1` (`Filter-only`), neither (`All-path`)
- `REV2_FEW_ROWS_CUTOFF` (`32` default; `0` or `2049` for orthogonal `few_rows` ablation)
- `REV2_DISABLE_EXPR_DICT_OPT=1` (disables `TryExecuteDictionaryExpression` for causal cache ON/OFF sweep)
- `P09_MODE` in `{demand, full_flat}` (on-demand unseen-ID memoization vs. eager flat-output control)

---

## Tier 3: Full Dual-Engine Benchmark Reproduction (Multicore Linux Server)

Use a dedicated results directory and a dedicated tmpfs directory. The commands below use the original core and socket placements. S3 additionally needs working Zen 4 performance counters via `perf stat`.

| Environment variable | Input |
|---|---|
| `VLDB_ARTIFACT_ROOT` | Results workspace. Driver outputs go under `v5_runs/`. |
| `VLDB_ARTIFACT_SHM` | Dedicated scratch directory, under tmpfs for the reported methodology. |
| `VLDB_DUCKDB_UPSTREAM_BIN` | Unmodified CLI from Tier 2. |
| `VLDB_CLICKHOUSE_BIN` | Official ClickHouse v26.11.18.10 CLI with the recorded SHA-256. |
| `VLDB_JOB_DB` | Prepared IMDb/JOB DuckDB v69 database. |
| `VLDB_CONTROL_DB` | Fixed-(31,33) controlled DuckDB database for the E1 profiler gate. |
| `VLDB_CLEAN_SWEEP_DB` | Prepared e05 clean-sweep DuckDB database for S3. |
| `VLDB_CLICKBENCH_DB` | Prepared ClickBench DuckDB v69 database for natural URL extraction. |
| `VLDB_HITS_PARQUET` | ClickBench `hits.parquet` for S4. |
| `VLDB_CLICKBENCH_SQL` | ClickBench `clickhouse/queries.sql` at commit `cba7e519a5d81d74d35a85736a759b0793b70831`. |

Prepare the inputs below after setting the Tier 2 variables. The import script validates the original input checksums and table row counts. Allocate disk space for the original archives, extracted IMDb CSVs, and build outputs. The databases and ClickHouse layouts also require tmpfs space. Run the campaigns serially on an otherwise idle server.

```bash
mkdir -p "$VLDB_ARTIFACT_ROOT/inputs"
cd "$VLDB_ARTIFACT_ROOT/inputs"
curl -fLO https://event.cwi.nl/da/job/imdb.tgz
curl -fLO https://datasets.clickhouse.com/hits_compatible/hits.parquet
git clone https://github.com/ClickHouse/ClickBench.git
git -C ClickBench checkout --detach cba7e519a5d81d74d35a85736a759b0793b70831
cd - # return to the artifact checkout

export VLDB_ARTIFACT_SHM="$(mktemp -d /dev/shm/vldb-artifact.XXXXXXXX)"
export VLDB_JOB_DB="$VLDB_ARTIFACT_SHM/imdb_v69.duckdb"
export VLDB_CLICKBENCH_DB="$VLDB_ARTIFACT_SHM/clickbench_v69.duckdb"
export VLDB_CONTROL_DB="$VLDB_ARTIFACT_SHM/e05_ctrl.duckdb"
export VLDB_CLEAN_SWEEP_DB="$VLDB_ARTIFACT_SHM/e05_clean_sweep.duckdb"
export VLDB_HITS_PARQUET="$VLDB_ARTIFACT_ROOT/inputs/hits.parquet"
export VLDB_CLICKBENCH_SQL="$VLDB_ARTIFACT_ROOT/inputs/ClickBench/clickhouse/queries.sql"

numactl --physcpubind=0 --membind=0 python3 scripts/prepare_benchmark_inputs.py \
  --duckdb "$VLDB_DUCKDB_UPSTREAM_BIN" --output "$VLDB_JOB_DB" \
  imdb --archive "$VLDB_ARTIFACT_ROOT/inputs/imdb.tgz"
numactl --physcpubind=0 --membind=0 python3 scripts/prepare_benchmark_inputs.py \
  --duckdb "$VLDB_DUCKDB_UPSTREAM_BIN" --output "$VLDB_CLICKBENCH_DB" \
  clickbench --parquet "$VLDB_HITS_PARQUET" --schema "$VLDB_ARTIFACT_ROOT/inputs/ClickBench/duckdb/create.sql"
numactl --physcpubind=0 --membind=0 python3 scripts/prepare_e05_control.py \
  --duckdb "$VLDB_DUCKDB_UPSTREAM_BIN" --output "$VLDB_CONTROL_DB"
numactl --physcpubind=0 --membind=0 python3 scripts/prepare_s3_input.py --output "$VLDB_CLEAN_SWEEP_DB"
```

Download and extract the pinned x86-64 ClickHouse release without installing a system service.

```bash
mkdir -p "$VLDB_ARTIFACT_ROOT/inputs/clickhouse"
cd "$VLDB_ARTIFACT_ROOT/inputs/clickhouse"
curl -fLO https://github.com/ClickHouse/ClickHouse/releases/download/v26.11.18.10-stable/clickhouse-common-static-26.11.18.10-amd64.tgz
tar -xzf clickhouse-common-static-26.11.18.10-amd64.tgz
export VLDB_CLICKHOUSE_BIN="$PWD/clickhouse-common-static-26.11.18.10/usr/bin/clickhouse"
cd -
```

The S3 input is the original 777,269,248-byte DuckDB file. The preparation script checks the SHA-256 of the release asset and of the restored database. For an offline run, pass `--archive /path/to/e05_clean_sweep.duckdb.gz` to the same script.

E2 and S1 generate their synthetic tables directly. S1 loads the E2 calibration from the same results workspace.

```bash
python3 experiments/run_e1_duckdb_v5_attribution.py all
python3 experiments/run_e2_duckdb_demand_2d.py all
python3 experiments/run_s1_eq2_out_of_sample.py
python3 experiments/run_s3_groupby_topology_perf.py
python3 experiments/run_e3_clickhouse_2d_phase.py all
python3 experiments/run_s2_ch_natural_url_phase.py
python3 experiments/run_s4_ch_hits_proj_attribution.py
```

To collect Figure 5c by itself, run `python3 experiments/run_e3_clickhouse_2d_phase.py stacks`. Both `partB` and `all` use the same 64-core, 500,000 ns CPU sampling protocol, with 512 blocks per table, 25 profiled queries per arm, and the top 24 frames. The output records the sampling configuration. The timed 64-core validation uses separate queries with sampling disabled.

### Historical experiments

The fixed-row-ID controls, occupancy and reuse-window sweeps, 178-query policy factorial, fixed-fill memoization comparison, and ClickHouse single-factor controls have separate experiment drivers. [Historical replay guide](experiments/historical/README.md)

### Compare fresh V5 measurements

```bash
python3 scripts/compare_fresh_measurements.py --workspace "$VLDB_ARTIFACT_ROOT"
```

The comparison prints the archived and fresh paired ratios with their intervals, flags changes in measured direction, and checks the run structure and Figure 5c sampling settings. Use `--experiment S3` to inspect one completed experiment before the others finish.

---

## Paper-to-Artifact Traceability Matrix

| Paper Element | Generating / Experiment Script | Archived Data File(s) |
|---|---|---|
| **Table 1 & Fig. 1** (3 cost couplings & pipeline) | `scripts/generate_fig1.py` | `patches/duckdb_rev2.patch`, `patches/demand.inc` |
| **Fig. 2a–b** (`(32,32)->(31,33)` fixed-RID cliff & `EnsureDictionary` breakdown) | `experiments/run_historical.py fixed-rids` | `data/r2_inputs/rev2_vldb/reports/p0_1_dual_ablation_summary.json`, `data/r2_frozen/P01.csv` |
| **Fig. 2c** (JOB `9,637` builds, `49.9%` waste, `72.3%` non-crossing) | `experiments/run_e1_duckdb_v5_attribution.py` | `data/v5_runs/e1_census_64c_summary.json`, `data/v5_runs/e1_census_8c_summary.json` |
| **Fig. 3 & §4.2** (`k=1,024->1,025` gate, `33/34` trap, Zen 4 `GroupBy` reversal) | `experiments/run_historical.py duckdb`, `experiments/run_s3_groupby_topology_perf.py` | `data/r2_inputs/rev2_vldb/reports/rev4_duckdb_w2_w3_w6_summary.json`, `data/r2_frozen/window.csv`, `data/v5_runs/s3_groupby_topology_perf.json` |
| **Table 2, Fig. 4 & §4.2** (`U x c_e` grid, Eq. 3 OOS, `U=2,048` `0.975x vs 1.050x` arrival reversal) | `experiments/run_historical.py demand`, `experiments/run_e2_duckdb_demand_2d.py`, `experiments/run_s1_eq2_out_of_sample.py` | `data/v5_runs/e2_timed_1c_2d_grid.json`, `data/v5_runs/e2_timed_64c_instr_check.json`, `data/v5_runs/s1_eq2_out_of_sample.json`, `data/r2_frozen/comparisons.csv`, `data/r2_frozen/standard.csv` |
| **Table 3, Fig. 5 & §4.3** (ClickHouse 50-cell `D_in x D_out` phase diagram, stacks, real `hits.URL`) | `experiments/run_e3_clickhouse_2d_phase.py`, `experiments/run_s2_ch_natural_url_phase.py` | `data/v5_runs/e3_partA_1c_2d_phase.json`, `data/v5_runs/e3_partB_stacks_and_64c.json`, `data/v5_runs/s2_ch_natural_url_phase.json` |
| **Table 4, Fig. 6 & §5.1–5.2** (178-query factorial, JOB attribution, `0.791`/`0.685` `Seg(1.0D)` window) | `experiments/run_historical.py duckdb`, `experiments/run_e1_duckdb_v5_attribution.py` | `data/r2_inputs/rev2_vldb/reports/rev4_duckdb_w2_w3_w6_summary.json`, `data/r2_frozen/job_always_build.json`, `data/v5_runs/e1_timed_64c_10blocks.json`, `data/job_traces/` |
| **Fig. 7 & §5.3** (100M `hits_proj` Pareto, `Str-ZSTD(1)` vs `Zone-I Selective LC-ZSTD(1)`) | `experiments/run_s4_ch_hits_proj_attribution.py` | `data/v5_runs/s4_ch_hits_proj_attribution.json` |

For Figure 7, each latency ratio uses its own batch’s String-LZ4 baseline. The 8K and 1M batches use 103.0 ms, and the ZSTD batch uses 102.0 ms. Table 4’s Always Build evidence is an excerpt of the original counterfactual summary with its five paired block ratios and per-query significance results.
