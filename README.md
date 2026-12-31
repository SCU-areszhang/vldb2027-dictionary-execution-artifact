# Reproducibility Package — PVLDB Vol. 20 (VLDB 2027) EA&B

**Paper**: *When Do Dictionary Optimizations Backfire? Hidden Cost Couplings in Compressed String Execution [Experiment, Analysis \& Benchmark]*

This standalone reproducibility repository contains the complete engine source patches, unified build scripts, dual-engine experimental drivers, raw and aggregated measurement artifacts, claim-verification checks, and figure plotting scripts for the main experiments.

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
│   ├── verify_claims.py          # Cross-checks 25+ headline paper numbers against raw JSON/CSV data
│   ├── build_duckdb_v5.sh        # Clones DuckDB bdceff3c1f, applies patches, builds release + profiler
│   ├── generate_fig1.py          # Deterministic generator for Figure 1 architecture schematic
│   ├── generate_v5_figures_v3.py # Base Matplotlib publication plotting routines (Figs. 2 & 4)
│   ├── generate_v5_figures_v4.py # Master vector figure generator (Figs. 2-7 + plotted_values_audit.json)
│   └── build_master_evidence.py  # Consolidates per-experiment JSON/CSV outputs into V5_MASTER_EVIDENCE.json
├── experiments/
│   ├── run_e1_duckdb_v5_attribution.py   # F1/E1: 113-query JOB 64c/8c census & N=10 64c attribution
│   ├── run_e2_duckdb_demand_2d.py        # F2: U x c_e 2D grid (strlen, instr, levenshtein) & CB Q27/Q28
│   ├── run_e3_clickhouse_2d_phase.py     # F3: ClickHouse 50-cell D_in x D_out MergeTree phase grid & stacks
│   ├── run_s1_eq2_out_of_sample.py       # F2: Zero-demand-refit OOS validation of Eq. (2) & hash-arrival test
│   ├── run_s2_ch_natural_url_phase.py    # F3: Real ClickBench hits.URL phase reversal at 1c and 64c
│   ├── run_s3_groupby_topology_perf.py   # F2: 8c single-CCD vs 8-CCD spread vs 64c GroupBy + Zen 4 PMU counters
│   └── run_s4_ch_hits_proj_attribution.py# F3: 100M-row ClickBench hits_proj layout Pareto & CAST attribution
└── data/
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
2. Runs `python3 scripts/verify_claims.py` to verify 25+ headline quantitative claims directly against raw JSON/CSV measurements.
3. Regenerates all 7 experiment figures (`figures/fig1..fig7.*`) and `v4_plotted_values_audit.json`.

---

## Tier 2: Building Unified DuckDB Binaries & Verification Gates (Linux x86-64)

```bash
chmod +x scripts/build_duckdb_v5.sh
./scripts/build_duckdb_v5.sh ./build_duckdb_v5
```

Runtime environment switches compiled into `duckdb_v5_rel`:
- `REV2_POLICY` in `{native, always_sparse, always_build, cutoff, segment_aware}` (`REV2_SPARSE_CUTOFF`, `REV2_SEG_ALPHA`)
- Path selectors: `REV2_FILTER_NATIVE=1` (`Select-only`), `REV2_SELECT_NATIVE=1` (`Filter-only`), neither (`All-path`)
- `REV2_FEW_ROWS_CUTOFF` (`32` default; `0` or `2049` for orthogonal `few_rows` ablation)
- `REV2_DISABLE_EXPR_DICT_OPT=1` (disables `TryExecuteDictionaryExpression` for causal cache ON/OFF sweep)
- `P09_MODE` in `{demand, full_flat}` (on-demand unseen-ID memoization vs. eager flat-output control)

---

## Tier 3: Full Dual-Engine Benchmark Reproduction (Multicore Linux Server)

Set `VLDB_ARTIFACT_ROOT` to your server workspace containing the prepared `v69` DuckDB databases (IMDb/JOB, ClickBench, TPC-H SF30) and official ClickHouse `v26.11.18.10-stable` binary, then execute:

```bash
export VLDB_ARTIFACT_ROOT=/path/to/vldb_workspace
python3 experiments/run_e1_duckdb_v5_attribution.py all
python3 experiments/run_e2_duckdb_demand_2d.py all
python3 experiments/run_s1_eq2_out_of_sample.py
python3 experiments/run_s3_groupby_topology_perf.py
python3 experiments/run_e3_clickhouse_2d_phase.py all
python3 experiments/run_s2_ch_natural_url_phase.py
python3 experiments/run_s4_ch_hits_proj_attribution.py
```

---

## Paper-to-Artifact Traceability Matrix

| Paper Element | Generating / Experiment Script | Archived Data File(s) |
|---|---|---|
| **Table 1 & Fig. 1** (3 cost couplings & pipeline) | `scripts/generate_fig1.py` | `patches/duckdb_rev2.patch`, `patches/demand.inc` |
| **Fig. 2a–b** (`(32,32)->(31,33)` fixed-RID cliff & `EnsureDictionary` breakdown) | `scripts/generate_v5_figures_v4.py` | `data/r2_inputs/rev2_vldb/reports/p0_1_dual_ablation_summary.json`, `data/r2_frozen/P01.csv` |
| **Fig. 2c** (JOB `9,637` builds, `49.9%` waste, `72.3%` non-crossing) | `experiments/run_e1_duckdb_v5_attribution.py` | `data/v5_runs/e1_census_64c_summary.json`, `data/v5_runs/e1_census_8c_summary.json` |
| **Fig. 3 & §5.1** (`k=1,024->1,025` gate, `33/34` trap, Zen 4 `GroupBy` reversal) | `experiments/run_s3_groupby_topology_perf.py` | `data/r2_inputs/rev2_vldb/reports/rev4_duckdb_w2_w3_w6_summary.json`, `data/r2_frozen/window.csv`, `data/v5_runs/s3_groupby_topology_perf.json` |
| **Table 2, Fig. 4 & §5.2** (`U x c_e` grid, Eq. 2 OOS, `U=2,048` `0.975x vs 1.050x` arrival reversal) | `experiments/run_e2_duckdb_demand_2d.py`, `experiments/run_s1_eq2_out_of_sample.py` | `data/v5_runs/e2_timed_1c_2d_grid.json`, `data/v5_runs/s1_eq2_out_of_sample.json`, `data/r2_frozen/comparisons.csv` |
| **Table 3, Fig. 5 & §6** (ClickHouse 50-cell `D_in x D_out` phase diagram, stacks, real `hits.URL`) | `experiments/run_e3_clickhouse_2d_phase.py`, `experiments/run_s2_ch_natural_url_phase.py` | `data/v5_runs/e3_partA_1c_2d_phase.json`, `data/v5_runs/e3_partB_stacks_and_64c.json`, `data/v5_runs/s2_ch_natural_url_phase.json` |
| **Table 4, Fig. 6 & §7.1–7.2** (178-query factorial, JOB attribution, `0.791`/`0.685` `Seg(1.0D)` window) | `experiments/run_e1_duckdb_v5_attribution.py` | `data/v5_runs/e1_timed_64c_10blocks.json`, `data/job_traces/P04-01/*.csv`, `data/job_traces/P06-02/s2_*.csv` |
| **Fig. 7, Table 5 & §7.3** (100M `hits_proj` Pareto, `Str-ZSTD(1)` vs `Zone-I Selective LC-ZSTD(1)`) | `experiments/run_s4_ch_hits_proj_attribution.py` | `data/v5_runs/s4_ch_hits_proj_attribution.json` |
